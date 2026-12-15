"""validation du contrat et calcul des tables analytiques avec spark."""

from pyspark.sql import Window, functions as F

KEYS = ["country", "country_key", "station_id", "station_name", "latitude", "longitude"]
REQUIRED = ["station_id", "date", "country", "latitude", "longitude",
            "temperature_min", "temperature_max", "precipitation"]


def prepare(frame):
    # le job analytique attend les unites deja normalisees par la personne un
    absent = sorted(set(REQUIRED) - set(frame.columns))
    if absent:
        raise ValueError("Colonnes absentes : " + ", ".join(absent))
    if "station_name" not in frame.columns:
        frame = frame.withColumn("station_name", F.col("station_id"))
    data = frame.select(
        F.trim("station_id").alias("station_id"), F.to_date("date").alias("date"),
        F.trim("country").alias("country"), F.coalesce("station_name", "station_id").alias("station_name"),
        *[F.col(c).cast("double").alias(c) for c in
          ("latitude", "longitude", "temperature_min", "temperature_max", "precipitation")])
    valid = (F.col("station_id").rlike("^[A-Za-z0-9_-]{1,64}$")
             & (F.length("country") > 0) & F.col("date").isNotNull()
             & F.col("latitude").between(-90, 90) & F.col("longitude").between(-180, 180))
    if data.filter(~F.coalesce(valid, F.lit(False))).limit(1).count():
        raise ValueError("Identifiant, date, pays ou coordonnees invalides dans le jeu prepare")
    # une copie identique peut etre rejouee mais deux valeurs contradictoires sont refusees
    data = data.dropDuplicates()
    if data.groupBy("station_id", "date").count().filter("count > 1").limit(1).count():
        raise ValueError("Plusieurs observations contradictoires pour une station et une date")
    if data.select("station_id", "country", "station_name", "latitude", "longitude").distinct().groupBy(
            "station_id").count().filter("count > 1").limit(1).count():
        raise ValueError("Metadonnees contradictoires pour une station")
    # une valeur invalide devient manquante sans effacer les autres mesures de la journee
    for field in ("temperature_min", "temperature_max"):
        data = data.withColumn(field, F.when(F.col(field).between(-100, 70), F.col(field)))
    data = data.withColumn("precipitation", F.when(F.col("precipitation").between(0, 3000), F.col("precipitation")))
    inverted = F.col("temperature_min") > F.col("temperature_max")
    data = data.withColumn("inverted", F.coalesce(inverted, F.lit(False)))
    for field in ("temperature_min", "temperature_max"):
        data = data.withColumn(field, F.when(~F.col("inverted"), F.col(field)))
    return (data.drop("inverted").withColumn("country_key", F.sha2("country", 256))
            .withColumn("temperature_midpoint", (F.col("temperature_min") + F.col("temperature_max")) / 2)
            .withColumn("year", F.year("date")).withColumn("month", F.month("date")))


def measures():
    # sum renvoie null si toute la colonne est manquante et conserve un vrai zero de pluie
    return [F.count("*").alias("observed_days"), F.count("temperature_midpoint").alias("temperature_days"),
            F.count("precipitation").alias("precipitation_days"),
            F.avg("temperature_midpoint").alias("temperature_mean"),
            F.min("temperature_min").alias("temperature_min"), F.max("temperature_max").alias("temperature_max"),
            F.sum("precipitation").alias("precipitation_total")]


def coverage(frame):
    for field in ("observed_days", "temperature_days", "precipitation_days"):
        frame = frame.withColumn(field, F.coalesce(F.col(field), F.lit(0)))
    return (frame.withColumn("temperature_coverage", F.col("temperature_days") / F.col("expected_days"))
            .withColumn("precipitation_coverage", F.col("precipitation_days") / F.col("expected_days")))


def regional(stations, period):
    # chaque station pese autant dans la moyenne regionale et la pluie nest pas additionnee entre stations
    return (stations.groupBy("country", "country_key", *period).agg(
        F.count("*").alias("station_count"), F.count("temperature_mean").alias("temperature_stations"),
        F.count("precipitation_total").alias("precipitation_stations"),
        F.avg("temperature_mean").alias("temperature_mean"),
        F.min("temperature_min").alias("temperature_min"), F.max("temperature_max").alias("temperature_max"),
        F.avg("precipitation_total").alias("precipitation_total"),
        F.sum("observed_days").alias("observed_days"), F.sum("temperature_days").alias("temperature_days"),
        F.sum("precipitation_days").alias("precipitation_days"), F.sum("expected_days").alias("expected_days"))
        .transform(coverage))


def build_tables(data, start_year, end_year):
    spark = data.sparkSession
    stations = data.select(*KEYS).distinct()
    # une grille complete fait apparaitre un mois entier sans mesure avec des indicateurs nuls
    months = spark.range(1).select(F.explode(F.sequence(
        F.lit(str(start_year) + "-01-01").cast("date"),
        F.lit(str(end_year) + "-12-01").cast("date"), F.expr("interval 1 month"))).alias("period"))
    grid = (stations.crossJoin(months).withColumn("year", F.year("period"))
            .withColumn("month", F.month("period")).withColumn("expected_days", F.dayofmonth(F.last_day("period"))))
    monthly = coverage(grid.join(data.groupBy(*KEYS, "year", "month").agg(*measures()),
                                 KEYS + ["year", "month"], "left"))
    years = spark.range(start_year, end_year + 1).select(F.col("id").cast("int").alias("year"))
    yearly_grid = stations.crossJoin(years).withColumn("expected_days", F.dayofyear(
        F.to_date(F.concat_ws("-", "year", F.lit("12"), F.lit("31")))))
    yearly = coverage(yearly_grid.join(data.groupBy(*KEYS, "year").agg(*measures()), KEYS + ["year"], "left"))

    # djf designe decembre de lannee precedente puis janvier et fevrier de lannee affichee
    seasonal_data = (data.withColumn("season", F.when(F.col("month").isin(12, 1, 2), "DJF")
        .when(F.col("month").between(3, 5), "MAM").when(F.col("month").between(6, 8), "JJA").otherwise("SON"))
        .withColumn("year", F.when(F.col("month") == 12, F.col("year") + 1).otherwise(F.col("year"))))
    seasons = spark.createDataFrame([("DJF",), ("MAM",), ("JJA",), ("SON",)], ["season"])
    seasonal_grid = (yearly_grid.drop("expected_days").crossJoin(seasons)
        .withColumn("season_start", F.to_date(F.concat_ws("-",
            F.when(F.col("season") == "DJF", F.col("year") - 1).otherwise(F.col("year")),
            F.when(F.col("season") == "DJF", "12").when(F.col("season") == "MAM", "03")
             .when(F.col("season") == "JJA", "06").otherwise("09"), F.lit("01"))))
        .withColumn("expected_days", F.datediff(F.add_months("season_start", 3), "season_start")))
    seasonal = coverage(seasonal_grid.join(seasonal_data.groupBy(*KEYS, "year", "season").agg(*measures()),
                                         KEYS + ["year", "season"], "left"))

    # les records sont calcules par annee pour que le filtre du tableau de bord soit exact
    records = []
    for name, field, ascending in (("hottest_day", "temperature_max", False),
                                    ("coldest_day", "temperature_min", True),
                                    ("wettest_day", "precipitation", False)):
        order = F.asc(field) if ascending else F.desc(field)
        for scope in ("station", "country"):
            keys = ["country", "year"] + (["station_id"] if scope == "station" else [])
            rank = Window.partitionBy(*keys).orderBy(order, "date", "station_id")
            frame = (data.filter(F.col(field).isNotNull()).withColumn("rank", F.row_number().over(rank))
                .filter("rank = 1").select(*KEYS, "year", "date", F.col(field).alias("value"))
                .withColumn("record", F.lit(name)).withColumn("scope", F.lit(scope))
                .withColumn("unit", F.lit("mm" if field == "precipitation" else "C")))
            records.append(frame)
    combined = records[0]
    for frame in records[1:]:
        combined = combined.unionByName(frame)
    catalog = data.groupBy(*KEYS).agg(F.min("date").alias("first_date"), F.max("date").alias("last_date"),
                                    F.count("*").alias("observed_days"))
    countries = data.groupBy("country", "country_key").agg(F.countDistinct("station_id").alias("station_count"),
                     F.sort_array(F.collect_set("year")).alias("years"))
    return {"station_monthly": monthly, "station_yearly": yearly, "station_seasonal": seasonal,
            "country_monthly": regional(monthly, ["year", "month", "period"]),
            "country_yearly": regional(yearly, ["year"]),
            "country_seasonal": regional(seasonal, ["year", "season", "season_start"]),
            "station_records": combined.filter("scope = 'station'").drop("scope"),
            "country_records": combined.filter("scope = 'country'").drop("scope"),
            "stations": catalog, "countries": countries}
