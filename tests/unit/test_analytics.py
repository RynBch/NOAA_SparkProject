"""controles des calculs spark sur des resultats attendus connus."""

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))
from pyspark.sql import SparkSession
from noaa_spark_project.analytics.tables import prepare, build_tables


class AnalyticsTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master("local[2]").appName("tests-noaa-analytics")
            .config("spark.sql.shuffle.partitions", "2").config("spark.sql.ansi.enabled", "false").getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")
        cls.schema = "station_id string, date string, country string, latitude double, longitude double, temperature_min double, temperature_max double, precipitation double"
        rows = [("A", "2024-02-01", "France", 48.0, 2.0, 0.0, 10.0, 0.0),
                ("A", "2024-02-02", "France", 48.0, 2.0, None, None, None),
                ("A", "2024-02-03", "France", 48.0, 2.0, -10.0, 0.0, 10.0),
                ("A", "2024-12-31", "France", 48.0, 2.0, 4.0, 6.0, 2.0),
                ("A", "2025-01-01", "France", 48.0, 2.0, 2.0, 4.0, 3.0),
                ("A", "2025-02-01", "France", 48.0, 2.0, 0.0, 2.0, 4.0),
                ("B", "2024-02-01", "France", 49.0, 3.0, 10.0, 20.0, 20.0)]
        cls.source = cls.spark.createDataFrame(rows + [rows[0]], cls.schema)
        cls.data = prepare(cls.source).cache()
        cls.tables = build_tables(cls.data, 2024, 2025)

    @classmethod
    def tearDownClass(cls):
        cls.data.unpersist()
        cls.spark.stop()

    def test_exact_duplicate_does_not_change_results(self):
        self.assertEqual(self.data.count(), 7)

    def test_monthly_mean_missing_values_and_real_zero(self):
        row = self.tables["station_monthly"].filter("station_id = 'A' and year = 2024 and month = 2").first()
        self.assertEqual(row.temperature_mean, 0)
        self.assertEqual(row.precipitation_total, 10)
        self.assertEqual(row.temperature_days, 2)
        self.assertEqual(row.precipitation_days, 2)
        self.assertEqual(row.observed_days, 3)
        self.assertAlmostEqual(row.precipitation_coverage, 2 / 29)

    def test_missing_month_is_present_without_fake_zero(self):
        rows = self.tables["station_monthly"].filter("station_id = 'A' and year = 2024").collect()
        self.assertEqual(len(rows), 12)
        january = next(r for r in rows if r.month == 1)
        self.assertIsNone(january.precipitation_total)
        self.assertIsNone(january.temperature_mean)
        self.assertEqual(january.temperature_coverage, 0)

    def test_country_does_not_sum_rain_across_stations(self):
        row = self.tables["country_monthly"].filter("year = 2024 and month = 2").first()
        self.assertEqual(row.temperature_mean, 7.5)
        self.assertEqual(row.precipitation_total, 15)
        self.assertEqual(row.expected_days, 58)

    def test_leap_year_and_season_crossing_year_boundary(self):
        annual = self.tables["station_yearly"].filter("station_id = 'A' and year = 2024").first()
        self.assertEqual(annual.expected_days, 366)
        winter = self.tables["station_seasonal"].filter("station_id = 'A' and year = 2025 and season = 'DJF'").first()
        self.assertEqual(winter.precipitation_total, 9)
        self.assertEqual(winter.expected_days, 90)

    def test_records_include_the_correct_station_date_and_value(self):
        record = self.tables["country_records"].filter("year = 2024 and record = 'coldest_day'").first()
        self.assertEqual(record.station_id, "A")
        self.assertEqual(str(record.date), "2024-02-03")
        self.assertEqual(record.value, -10)

    def test_conflicting_duplicates_are_rejected(self):
        extra = self.spark.createDataFrame([("A", "2024-02-01", "France", 48.0, 2.0, 1.0, 10.0, 0.0)], self.schema)
        with self.assertRaisesRegex(ValueError, "contradictoires"):
            prepare(self.source.unionByName(extra))

    def test_invalid_key_or_missing_column_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "Colonnes absentes"):
            prepare(self.source.drop("country"))
        invalid = self.spark.createDataFrame([("../x", "2024-02-01", "France", 48.0, 2.0, 1.0, 10.0, 0.0)], self.schema)
        with self.assertRaisesRegex(ValueError, "invalides"):
            prepare(invalid)

    def test_invalid_variables_do_not_erase_other_measurements(self):
        rows = [("X", "2024-01-01", "France", 48.0, 2.0, 20.0, 10.0, 5.0),
                ("Y", "2024-01-01", "France", 48.0, 2.0, -9999.0, float("nan"), -1.0)]
        rows = {r.station_id:r for r in prepare(self.spark.createDataFrame(rows, self.schema)).collect()}
        self.assertIsNone(rows["X"].temperature_min)
        self.assertIsNone(rows["X"].temperature_max)
        self.assertEqual(rows["X"].precipitation, 5)
        self.assertIsNone(rows["Y"].temperature_min)
        self.assertIsNone(rows["Y"].temperature_max)
        self.assertIsNone(rows["Y"].precipitation)


if __name__ == "__main__":
    unittest.main(verbosity=2)
