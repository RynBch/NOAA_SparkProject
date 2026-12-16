"""Contrôles de la préparation sur quelques lignes écrites à la main (Spark local)."""
import pytest

pyspark = pytest.importorskip("pyspark")

from pyspark.sql import SparkSession  # noqa: E402

from noaa_spark_project.processing.prepare import RAW_SCHEMA, curated_view, qualify  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    s = (SparkSession.builder.master("local[2]").appName("tests")
         .config("spark.sql.shuffle.partitions", 2).config("spark.ui.enabled", False)
         .config("spark.eventLog.enabled", False).getOrCreate())
    yield s
    s.stop()


ROWS = [
    # (ligne brute, motif attendu)
    (("USW00094728", "20230101", "TMAX", "122", "", "", "W", "2400"), None),
    (("USW00094728", "20230101", "TMAX", "130", "", "", "X", ""), "doublon"),
    (("USW00094728", "20230101", "PRCP", "-9999", "", "", "W", ""), "valeur_manquante"),
    (("USW00094728", "20230102", "TMIN", "-2000", "", "", "W", ""), "valeur_hors_bornes"),
    (("USW00094728", "20230102", "SNOW", "12", "", "I", "W", ""), "controle_qualite_noaa"),
    (("USW00094728", "20230231", "TMAX", "50", "", "", "W", ""), "date_invalide"),
    (("USW00094728", "20230103", "PRCP", "abc", "", "", "W", ""), "valeur_invalide"),
    (("bad", "20230103", "PRCP", "3", "", "", "W", ""), "id_invalide"),
    (("US10red_01 ", "20230103", "PRCP", "3", "", "", "W", ""), "id_invalide"),  # 10 caractères après nettoyage
    (("US1Jeff4049", "20230103", "PRCP", "3", "", "", "W", ""), "station_inconnue"),  # format NOAA valide
    (("US10red_019", "20230103", "PRCP", "3", "", "", "W", ""), "station_inconnue"),  # format NOAA valide
    (("ZZZ00000001", "20230103", "PRCP", "3", "", "", "W", ""), "station_inconnue"),
    (("USW00094728", "20230103", "WESD", "3", "", "", "W", ""), "ignore"),  # élément non retenu
]


def test_qualify_assigns_expected_reasons(spark):
    raw = spark.createDataFrame([r for r, _ in ROWS], RAW_SCHEMA).withColumn("source_file", pyspark.sql.functions.lit("f"))
    ids = spark.createDataFrame([("USW00094728",)], ["station_id"])
    out = qualify(raw, ids).collect()
    got = sorted((r["reject_reason"] or "ok") for r in out)
    expected = sorted((reason or "ok") for _, reason in ROWS if reason != "ignore")
    assert got == expected

    kept = [r for r in out if r["reject_reason"] is None]
    assert len(kept) == 1 and kept[0]["value"] == 12.2 and kept[0]["unit"] == "degC"
    assert kept[0]["s_flag"] == "W"  # la source renseignée la mieux classée est conservée


def test_curated_view_adds_year_and_country(spark):
    raw = spark.createDataFrame([ROWS[0][0]], RAW_SCHEMA).withColumn("source_file", pyspark.sql.functions.lit("f"))
    stations = spark.createDataFrame(
        [("USW00094728", "US", "United States", 40.78, -73.97, 39.6)],
        ["station_id", "country_code", "country_name", "latitude", "longitude", "elevation_m"])
    row = curated_view(qualify(raw, stations.select("station_id")), stations).collect()[0]
    assert (row["year"], row["month"], row["country_name"]) == (2023, 1, "United States")
