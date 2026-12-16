"""Job Spark de préparation des données NOAA GHCN-Daily.

    spark-submit src/noaa_spark_project/processing/prepare.py [--root /noaa] [--years 2014-2025]
    (ou : bash scripts/run_processing.sh)

Entrées (HDFS, déposées par l'ingestion) :
    {root}/raw/ghcnd/by_year/{année}/{année}.csv.gz      observations brutes
    {root}/raw/reference/ghcnd-*.txt                      stations, pays, états
    {root}/metadata/ingestion/{run_id}/manifest.json      manifeste de l'ingestion
Sorties :
    {root}/curated/observations/year=AAAA/   observations validées et converties (Parquet)
    {root}/curated/stations/                 stations enrichies du nom de pays et d'état (Parquet)
    {root}/rejected/observations/run_id=…/   lignes écartées, avec le motif du rejet (Parquet)
    {root}/metadata/quality/{run_id}/quality_report.json   bilan chiffré de la préparation
"""
import argparse
import json
import os
import sys
import time
from datetime import datetime, timezone

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

try:
    from noaa_spark_project.processing import rules
except ImportError:  # lancé par chemin de fichier sans PYTHONPATH
    sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))
    from noaa_spark_project.processing import rules

RAW_SCHEMA = T.StructType([T.StructField(c, T.StringType(), True) for c in rules.RAW_COLUMNS])


def blank_to_null(c):
    return F.when(F.trim(c) == "", None).otherwise(F.trim(c))


# --------------------------------------------------------------------------- lecture

def read_raw_observations(spark, path):
    """CSV brut, tout en texte : aucune ligne n'est perdue à la lecture, les contrôles se font ensuite."""
    return (spark.read.schema(RAW_SCHEMA).option("header", False).option("mode", "PERMISSIVE")
            .csv(path)
            .withColumn("source_file", F.input_file_name()))


def parse_fixed_width(df_text, fields):
    cols = []
    for name, start, length, *kind in fields:
        c = blank_to_null(F.substring("value", start, length))
        if kind and kind[0] == "double":
            c = c.cast("double")
        cols.append(c.alias(name))
    return df_text.select(*cols)


def read_stations(spark, reference_dir):
    stations = parse_fixed_width(spark.read.text(f"{reference_dir}/ghcnd-stations.txt"), rules.STATION_FIELDS)
    countries = parse_fixed_width(spark.read.text(f"{reference_dir}/ghcnd-countries.txt"),
                                  rules.CODE_NAME_FIELDS).toDF("country_code", "country_name")
    states = parse_fixed_width(spark.read.text(f"{reference_dir}/ghcnd-states.txt"),
                               rules.CODE_NAME_FIELDS).toDF("state_code", "state_name")
    return (stations
            .withColumn("elevation_m", F.when(F.col("elevation_m") == rules.ELEVATION_MISSING, None)
                        .otherwise(F.col("elevation_m")))
            .withColumn("country_code", F.substring("station_id", 1, 2))
            .join(F.broadcast(countries), "country_code", "left")
            .join(F.broadcast(states), "state_code", "left")
            .select("station_id", "station_name", "country_code", "country_name", "state_code", "state_name",
                    "latitude", "longitude", "elevation_m", "gsn_flag", "hcn_crn_flag", "wmo_id"))


# --------------------------------------------------------------------------- contrôles

def _scaled_value():
    expr = None
    for element, (factor, *_rest) in rules.ELEMENTS.items():
        branch = F.col("value_int") * F.lit(factor)
        expr = F.when(F.col("element") == element, branch) if expr is None else expr.when(
            F.col("element") == element, branch)
    return F.round(expr, 1)


def _unit():
    expr = None
    for element, (_f, unit, *_rest) in rules.ELEMENTS.items():
        expr = F.when(F.col("element") == element, unit) if expr is None else expr.when(
            F.col("element") == element, unit)
    return expr


def _in_bounds():
    expr = None
    for element, (_f, _u, low, high, _l) in rules.ELEMENTS.items():
        cond = F.col("value").between(low, high)
        expr = F.when(F.col("element") == element, cond) if expr is None else expr.when(
            F.col("element") == element, cond)
    return expr


def qualify(raw: DataFrame, station_ids: DataFrame) -> DataFrame:
    """Ajoute à chaque observation d'un élément retenu sa valeur convertie et, s'il y a lieu,
    le motif de rejet (premier motif applicable de rules.REJECT_REASONS).

    raw : colonnes rules.RAW_COLUMNS (+ source_file) ; station_ids : une colonne station_id.
    """
    known = station_ids.select("station_id").distinct().withColumn("station_known", F.lit(True))
    df = (raw
          .withColumn("element", F.upper(F.trim("element")))
          .filter(F.col("element").isin(rules.CORE_ELEMENTS))
          .withColumn("station_id", F.trim("station_id"))
          .withColumn("value_raw", F.trim("value_raw"))
          .withColumn("m_flag", blank_to_null(F.col("m_flag")))
          .withColumn("q_flag", blank_to_null(F.col("q_flag")))
          .withColumn("s_flag", blank_to_null(F.col("s_flag")))
          .withColumn("obs_time", blank_to_null(F.col("obs_time")))
          .withColumn("date", F.to_date("date_raw", "yyyyMMdd"))
          .withColumn("value_int", F.when(F.col("value_raw").rlike(r"^-?\d{1,6}$"),
                                          F.col("value_raw").cast("int")))
          .withColumn("value", _scaled_value())
          .withColumn("unit", _unit())
          .join(F.broadcast(known), "station_id", "left"))

    reason = (F.when(F.col("station_id").isNull() | ~F.col("station_id").rlike(rules.STATION_ID_PATTERN),
                     "id_invalide")
              .when(F.col("date").isNull() | ~F.col("date_raw").rlike(r"^\d{8}$"), "date_invalide")
              .when(F.col("value_int").isNull(), "valeur_invalide")
              .when(F.col("value_int") == rules.MISSING_VALUE, "valeur_manquante")
              .when(F.col("q_flag").isNotNull(), "controle_qualite_noaa")
              .when(~_in_bounds(), "valeur_hors_bornes")
              .when(F.col("station_known").isNull(), "station_inconnue"))
    df = df.withColumn("reject_reason", reason)

    # Doublons : parmi les lignes valides d'une même clé station + date + élément, on garde la première
    # (ordre stable : source la mieux renseignée puis fichier/heure), les suivantes sont rejetées.
    w = Window.partitionBy("station_id", "date", "element").orderBy(
        F.col("reject_reason").isNotNull(), F.col("s_flag").asc_nulls_last(),
        F.col("source_file"), F.col("obs_time").asc_nulls_last(), F.col("value_int"))
    df = df.withColumn("_rn", F.row_number().over(w))
    df = df.withColumn("reject_reason", F.coalesce(
        F.col("reject_reason"), F.when(F.col("_rn") > 1, F.lit("doublon"))))
    return df.drop("_rn", "station_known")


def curated_view(qualified: DataFrame, stations: DataFrame) -> DataFrame:
    geo = stations.select("station_id", "country_code", "country_name", "latitude", "longitude", "elevation_m")
    return (qualified.filter(F.col("reject_reason").isNull())
            .join(F.broadcast(geo), "station_id", "left")
            .select("station_id", "date",
                    F.year("date").alias("year"), F.month("date").alias("month"),
                    "element", "value", "unit", "m_flag", "s_flag", "obs_time",
                    "country_code", "country_name", "latitude", "longitude", "elevation_m"))


def daily_view(observations: DataFrame, stations: DataFrame) -> DataFrame:
    """Table large du contrat de données (docs/data_contract.md) : une ligne par station et par jour.

    observations : sortie curated (une ligne par station, jour et élément, valeurs déjà converties) ;
    une mesure absente ou rejetée reste null, elle n'est jamais remplacée par zéro.
    """
    wide = (observations.filter(F.col("element").isin(list(rules.DAILY_CONTRACT_COLUMNS)))
            .groupBy("station_id", "date")
            .pivot("element", list(rules.DAILY_CONTRACT_COLUMNS))
            .agg(F.first("value")))
    for element, column in rules.DAILY_CONTRACT_COLUMNS.items():
        wide = wide.withColumnRenamed(element, column)
    meta = stations.select(
        "station_id", F.coalesce("station_name", "station_id").alias("station_name"),
        # nom du pays (référentiel NOAA, codes FIPS) ; le code sert de repli s'il manque au référentiel
        F.coalesce("country_name", "country_code").alias("country"), "latitude", "longitude")
    return (wide.join(F.broadcast(meta), "station_id", "inner")
            .select("station_id", "date", "country", "station_name", "latitude", "longitude",
                    "temperature_min", "temperature_max", "precipitation",
                    F.year("date").alias("year")))


def write_daily(spark, paths, years=None, log=print):
    t = time.time()
    observations = spark.read.parquet(paths["curated_observations"])
    if years:
        observations = observations.filter(F.col("year").isin(years))
    stations = spark.read.parquet(paths["curated_stations"])
    (daily_view(observations, stations)
     .repartition("year").sortWithinPartitions("station_id", "date")
     .write.mode("overwrite").partitionBy("year").parquet(paths["curated_daily"]))
    seconds = round(time.time() - t, 1)
    daily = spark.read.parquet(paths["curated_daily"])
    if years:
        daily = daily.filter(F.col("year").isin(years))
    rows = daily.count()
    log(f"[prepare] table journalière (contrat) : {rows:,} lignes dans {paths['curated_daily']} ({seconds} s)")
    return rows, seconds


def rejected_view(qualified: DataFrame) -> DataFrame:
    return (qualified.filter(F.col("reject_reason").isNotNull())
            .select("reject_reason", "station_id", "date_raw", "element", "value_raw",
                    "m_flag", "q_flag", "s_flag", "obs_time", "source_file"))


# --------------------------------------------------------------------------- HDFS utilitaires

def _fs(spark, path):
    jvm = spark.sparkContext._jvm
    p = jvm.org.apache.hadoop.fs.Path(path)
    return p.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration()), p


def latest_ingestion_run(spark, metadata_dir):
    fs, p = _fs(spark, metadata_dir)
    runs = sorted(st.getPath().getName() for st in fs.listStatus(p) if st.isDirectory())
    runs = [r for r in runs if fs.exists(spark.sparkContext._jvm.org.apache.hadoop.fs.Path(
        f"{metadata_dir}/{r}/manifest.json"))]
    if not runs:
        raise SystemExit(f"aucun manifeste d'ingestion dans {metadata_dir} : lancer d'abord l'ingestion")
    return runs[-1]


def read_hdfs_text(spark, path):
    return "\n".join(r.value for r in spark.read.text(path, wholetext=True).collect())


def write_hdfs_text(spark, path, text):
    fs, p = _fs(spark, path)
    out = fs.create(p, True)
    out.write(bytearray(text.encode("utf-8")))
    out.close()


# --------------------------------------------------------------------------- job

def run(spark, root, years=None, local_report_dir=None, log=print):
    paths = rules.hdfs_paths(root)
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    t0 = time.time()
    timings = {}

    ingestion_run = latest_ingestion_run(spark, paths["ingestion_metadata"])
    manifest = json.loads(read_hdfs_text(spark, f"{paths['ingestion_metadata']}/{ingestion_run}/manifest.json"))
    log(f"[prepare] run {run_id} — manifeste d'ingestion {ingestion_run} "
        f"({manifest['totals']['observation_lines']:,} lignes brutes annoncées)")

    stations = read_stations(spark, paths["raw_reference"]).cache()
    n_stations = stations.count()
    stations.write.mode("overwrite").parquet(paths["curated_stations"])
    log(f"[prepare] {n_stations:,} stations écrites dans {paths['curated_stations']}")

    if years:
        raw_paths = [f"{root}/raw/ghcnd/by_year/{y}/{y}.csv.gz" for y in years]
    else:
        raw_paths = [paths["raw_observations"]]
    raw = read_raw_observations(spark, raw_paths)

    qualified = qualify(raw, stations.select("station_id")).persist(StorageLevel.DISK_ONLY)

    t = time.time()
    (curated_view(qualified, stations)
     .sortWithinPartitions("year", "station_id", "element", "date")
     .write.mode("overwrite").partitionBy("year").parquet(paths["curated_observations"]))
    timings["curated_seconds"] = round(time.time() - t, 1)
    log(f"[prepare] observations validées écrites ({timings['curated_seconds']} s)")

    t = time.time()
    rejected_dir = f"{paths['rejected_observations']}/run_id={run_id}"
    rejected_view(qualified).coalesce(8).write.mode("overwrite").parquet(rejected_dir)
    timings["rejected_seconds"] = round(time.time() - t, 1)
    qualified.unpersist()
    log(f"[prepare] lignes rejetées écrites dans {rejected_dir} ({timings['rejected_seconds']} s)")

    daily_rows, timings["daily_seconds"] = write_daily(spark, paths, years, log)

    # ---- bilan, calculé sur les sorties écrites (lecture Parquet colonnaire, peu coûteuse)
    curated = spark.read.parquet(paths["curated_observations"])
    if years:
        curated = curated.filter(F.col("year").isin(years))
    by_year_element = (curated.groupBy("year", "element").count().orderBy("year", "element").collect())
    stations_with_data = curated.select("station_id").distinct().count()
    rejected = spark.read.parquet(rejected_dir)
    by_reason = rejected.groupBy("reject_reason", "element").count().collect()

    n_curated = sum(r["count"] for r in by_year_element)
    n_rejected = sum(r["count"] for r in by_reason)
    files = [f for f in manifest["files"] if f["kind"] == "observations" and (not years or f["year"] in years)]
    n_raw = sum(f["lines"] or 0 for f in files)
    reasons = {code: 0 for code, _ in rules.REJECT_REASONS}
    for r in by_reason:
        reasons[r["reject_reason"]] = reasons.get(r["reject_reason"], 0) + r["count"]

    report = {
        "run_id": run_id,
        "ingestion_run_id": ingestion_run,
        "created_at": datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z"),
        "years": sorted({r["year"] for r in by_year_element}),
        "core_elements": {e: {"unit": v[1], "label": v[4], "bounds": [v[2], v[3]]}
                          for e, v in rules.ELEMENTS.items()},
        "counts": {
            "raw_lines": n_raw,
            "core_element_lines": n_curated + n_rejected,
            "other_element_lines": n_raw - n_curated - n_rejected if n_raw else None,
            "curated": n_curated,
            "rejected": n_rejected,
            "rejected_rate": round(n_rejected / max(n_curated + n_rejected, 1), 6),
            "stations_reference": n_stations,
            "stations_with_observations": stations_with_data,
            "daily_rows": daily_rows,
        },
        "rejected_by_reason": reasons,
        "reject_reason_labels": dict(rules.REJECT_REASONS),
        "rejected_by_reason_and_element": sorted(
            ({"reason": r["reject_reason"], "element": r["element"], "count": r["count"]} for r in by_reason),
            key=lambda d: (d["reason"], d["element"])),
        "curated_by_year_element": [
            {"year": r["year"], "element": r["element"], "count": r["count"]} for r in by_year_element],
        "outputs": {
            "curated_observations": paths["curated_observations"],
            "curated_stations": paths["curated_stations"],
            "curated_daily": paths["curated_daily"],
            "rejected_observations": rejected_dir,
        },
        "timings": {**timings, "total_seconds": round(time.time() - t0, 1)},
    }
    text = json.dumps(report, indent=2, ensure_ascii=False)
    report_path = f"{paths['quality_metadata']}/{run_id}/quality_report.json"
    write_hdfs_text(spark, report_path, text)
    if local_report_dir:
        os.makedirs(local_report_dir, exist_ok=True)
        with open(os.path.join(local_report_dir, f"quality_report_{run_id}.json"), "w", encoding="utf-8") as f:
            f.write(text)

    c = report["counts"]
    log(f"[prepare] lignes brutes {c['raw_lines']:,} | éléments retenus {c['core_element_lines']:,} | "
        f"validées {c['curated']:,} | rejetées {c['rejected']:,} ({c['rejected_rate']:.3%})")
    for code, n in reasons.items():
        log(f"            {code:<22} {n:>12,}")
    log(f"[prepare] rapport qualité : {report_path} ({report['timings']['total_seconds']} s au total)")
    return report


def main(argv=None):
    p = argparse.ArgumentParser(description="Préparation Spark des données NOAA GHCN-Daily")
    p.add_argument("--root", default=os.environ.get("HDFS_ROOT", "/noaa"), help="racine du projet dans HDFS")
    p.add_argument("--years", default=None, help="sous-ensemble d'années, ex. 2023 ou 2020-2022 (défaut : tout)")
    p.add_argument("--local-report-dir", default="outputs/quality", help="copie locale du rapport qualité")
    p.add_argument("--step", choices=["all", "daily"], default="all",
                   help="daily : reconstruit seulement la table journalière à partir des observations validées")
    args = p.parse_args(argv)
    years = None
    if args.years:
        from noaa_spark_project.ingestion.config import parse_years
        years = parse_years(args.years)
    spark = SparkSession.builder.appName(f"noaa-prepare-{args.step}").getOrCreate()
    try:
        if args.step == "daily":
            write_daily(spark, rules.hdfs_paths(args.root), years)
        else:
            run(spark, args.root, years, args.local_report_dir)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
