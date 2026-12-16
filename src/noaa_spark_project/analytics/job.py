"""job spark qui lit le jeu prepare et publie les agregats."""

import argparse
import json
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

from pyspark.sql import SparkSession, functions as F
from .tables import build_tables, prepare


def compute(spark, args):
    generation = "runs/" + uuid4().hex
    # les chemins acceptent un volume local ou une uri hdfs fournie par le collaborateur
    reader = spark.read.option("header", True) if args.format == "csv" else spark.read
    source = reader.csv(args.input) if args.format == "csv" else reader.parquet(args.input)
    input_rows = source.count()
    data = prepare(source)
    if args.country:
        data = data.filter(F.col("country") == args.country)
    if args.start_year is not None:
        data = data.filter(F.col("year") >= args.start_year)
    if args.end_year is not None:
        data = data.filter(F.col("year") <= args.end_year)
    data = data.cache()
    count = data.count()
    if not count:
        raise ValueError("Aucune observation pour les filtres demandes")
    bounds = data.agg(F.min("year"), F.max("year")).first()
    start = args.start_year if args.start_year is not None else bounds[0]
    end = args.end_year if args.end_year is not None else bounds[1]
    if start > end:
        raise ValueError("La premiere annee depasse la derniere")
    tables = build_tables(data, start, end)
    sizes = {}
    for name, table in tables.items():
        # le catalogue reste non partitionne et les series sont partitionnees pour la lecture ciblee
        table = table.cache()
        sizes[name] = table.count()
        keys = [] if name in ("stations", "countries") else ["country_key"]
        if name.startswith("station_"):
            keys.append("station_id")
        if "year" in table.columns and keys:
            keys.append("year")
        output = table.write.mode("overwrite")
        web = table.write.mode("overwrite")
        if keys:
            # le parquet regroupe les stations pour limiter les petits fichiers sur hdfs
            parquet_keys = [key for key in keys if key != "station_id"]
            output, web = output.partitionBy(*parquet_keys), web.partitionBy(*keys)
        output.parquet(args.output.rstrip("/") + "/" + name)
        # spark ecrit directement les petits fichiers de restitution sans collect global sur le driver
        # file:// force le disque local : sans schema, spark resoudrait le chemin dans hdfs (fs.defaultFS du cluster)
        web.json(Path(args.web_output).resolve().as_uri() + "/" + generation + "/" + name)
        table.unpersist()
        print("Table calculee :", name, sizes[name], flush=True)
    manifest = {"schema_version": 1, "dataset_kind": args.dataset_kind,
        "generated_at": datetime.now(timezone.utc).isoformat(), "source": "NOAA / NCEI GHCN-Daily",
        "input": args.input, "input_rows": input_rows, "selected_rows": count,
        "start_year": start, "end_year": end, "country_filter": args.country,
        "station_count": sizes["stations"], "tables": sizes,
        "temperature_method": "daily_midpoint_of_tmin_and_tmax",
        "country_method": "equal_station_weight", "missing_values": "null",
        "source_documentation": "https://www.ncei.noaa.gov/pub/data/ghcn/daily/readme.txt",
        "export_subdir": generation}
    if args.source_manifest:
        manifest["demo_provenance"] = json.loads(Path(args.source_manifest).read_text(encoding="utf-8"))
    # ce petit manifeste est local au volume partage avec le serveur du tableau de bord
    root = Path(args.web_output)
    root.mkdir(parents=True, exist_ok=True)
    temporary = root / ("manifest-" + uuid4().hex + ".tmp")
    temporary.write_text(json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    # le serveur ne bascule vers la nouvelle generation que lorsque tous les fichiers sont prets
    temporary.replace(root / "manifest.json")
    data.unpersist()
    print("Observations analysees :", count)
    return manifest


def parser():
    result = argparse.ArgumentParser(description="Calcul des analyses NOAA avec Spark")
    result.add_argument("--input", required=True)
    result.add_argument("--format", choices=["parquet", "csv"], default="parquet")
    result.add_argument("--output", required=True)
    result.add_argument("--web-output", required=True, help="Dossier local partage avec le tableau de bord")
    result.add_argument("--start-year", type=int)
    result.add_argument("--end-year", type=int)
    result.add_argument("--country")
    result.add_argument("--dataset-kind", choices=["demo", "project"], default="project")
    result.add_argument("--source-manifest")
    return result


def main():
    args = parser().parse_args()
    if "://" in args.web_output:
        raise ValueError("web-output doit etre un dossier local monte dans les deux conteneurs")
    # le master est fourni par spark submit pour fonctionner en local comme sur le cluster
    spark = (SparkSession.builder.appName("noaa-analytics")
        .config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.ansi.enabled", "false").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    try:
        compute(spark, args)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
