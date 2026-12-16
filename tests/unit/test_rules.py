from noaa_spark_project.processing import rules

# Ligne construite selon la mise en page de readme.txt (colonnes 1-11, 13-20, 22-30, 32-37, 39-40, 42-71, ...)
STATION_LINE = "{:<11} {:>8} {:>9} {:>6} {:<2} {:<30} {:<3} {:<3} {:<5}".format(
    "USW00094728", "40.7789", "-73.9692", "39.6", "NY", "NEW YORK CNTRL PK TWR", "", "HCN", "72506")


def test_conversions():
    assert rules.convert("TMAX", "-123") == -12.3
    assert rules.convert("PRCP", "254") == 25.4
    assert rules.convert("SNWD", "150") == 150.0
    assert rules.convert("WSFG", "10") is None


def test_bounds():
    assert rules.in_bounds("TMAX", 56.7)
    assert not rules.in_bounds("TMIN", -95.0)
    assert not rules.in_bounds("PRCP", -0.1)


def test_station_fixed_width():
    s = rules.parse_fixed_width(STATION_LINE, rules.STATION_FIELDS)
    assert s["station_id"] == "USW00094728"
    assert s["latitude"] == 40.7789 and s["longitude"] == -73.9692 and s["elevation_m"] == 39.6
    assert s["state_code"] == "NY"
    assert s["station_name"] == "NEW YORK CNTRL PK TWR"
    assert s["gsn_flag"] is None and s["hcn_crn_flag"] == "HCN" and s["wmo_id"] == "72506"


def test_reject_reasons_are_unique():
    codes = [c for c, _ in rules.REJECT_REASONS]
    assert len(codes) == len(set(codes)) and codes[-1] == "doublon"


def test_hdfs_paths():
    p = rules.hdfs_paths("/noaa/")
    assert p["curated_observations"] == "/noaa/curated/observations"
    assert p["raw_observations"] == "/noaa/raw/ghcnd/by_year/*/*.csv.gz"
