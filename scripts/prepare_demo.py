"""adaptateur spark des fichiers dly de demonstration vers le contrat commun."""

import argparse
import sys
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", default="data/demo/raw")
    parser.add_argument("--output", default="data/demo/curated")
    parser.add_argument("--start-year", type=int, default=2023)
    parser.add_argument("--end-year", type=int, default=2025)
    args = parser.parse_args()
    spark = (SparkSession.builder.appName("noaa-demo-prepare").config("spark.sql.ansi.enabled", "false")
             .config("spark.sql.shuffle.partitions", "4").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    try:
        # le format dly comporte un bloc fixe de huit caracteres par jour du mois
        raw = spark.read.text(args.input.rstrip("/") + "/*.dly")
        monthly = raw.select(F.substring("value", 1, 11).alias("station_id"),
            F.substring("value", 12, 4).cast("int").alias("year"),
            F.substring("value", 16, 2).cast("int").alias("month"),
            F.substring("value", 18, 4).alias("element"), "value").filter(
                F.col("year").between(args.start_year, args.end_year) & F.col("element").isin("TMIN", "TMAX", "PRCP"))
        daily = monthly.withColumn("day", F.explode(F.sequence(F.lit(1), F.lit(31))))
        daily = (daily.withColumn("date", F.expr("make_date(year, month, day)"))
            .withColumn("amount", F.expr("substring(value, 22 + (day - 1) * 8, 5)").cast("double"))
            .withColumn("quality", F.expr("substring(value, 28 + (day - 1) * 8, 1)"))
            .withColumn("measurement", F.expr("substring(value, 27 + (day - 1) * 8, 1)"))
            .filter(F.col("date").isNotNull()))
        # un drapeau qualite non vide exclut seulement la variable concernee
        # les valeurs presumees nulles de pluie sont traitees comme manquantes
        usable = (F.col("amount") != -9999) & (F.trim("quality") == "")
        usable = usable & ~((F.col("element") == "PRCP") & F.col("measurement").isin("P", "I"))
        daily = daily.withColumn("amount", F.when(usable, F.col("amount") / 10))
        # les traces restent a zero dans lunite du fichier et sont documentees comme telles
        wide = daily.groupBy("station_id", "date").pivot("element", ["TMIN", "TMAX", "PRCP"]).agg(F.first("amount"))
        stations = spark.read.text(args.input.rstrip("/") + "/ghcnd-stations.txt").select(
            F.substring("value", 1, 11).alias("station_id"), F.substring("value", 13, 8).cast("double").alias("latitude"),
            F.substring("value", 22, 9).cast("double").alias("longitude"),
            F.trim(F.substring("value", 42, 30)).alias("station_name"), F.substring("value", 1, 2).alias("country_code"))
        countries = spark.read.text(args.input.rstrip("/") + "/ghcnd-countries.txt").select(
            F.substring("value", 1, 2).alias("country_code"), F.trim(F.substring("value", 4, 100)).alias("country"))
        result = (wide.join(stations, "station_id").join(countries, "country_code")
            .select("station_id", "date", "station_name", "country", "latitude", "longitude",
                    F.col("TMIN").alias("temperature_min"), F.col("TMAX").alias("temperature_max"),
                    F.col("PRCP").alias("precipitation")))
        result.write.mode("overwrite").parquet(args.output)
        print("Observations de demonstration :", result.count())
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
