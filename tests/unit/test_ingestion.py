import gzip
import os

import pytest

pytest.importorskip("requests")

from noaa_spark_project.ingestion.config import Settings, parse_years
from noaa_spark_project.ingestion.download import describe, gzip_stats
from noaa_spark_project.ingestion.sources import all_sources, yearly_source


def test_parse_years_range_and_list():
    assert parse_years("2014-2016") == [2014, 2015, 2016]
    assert parse_years("2020, 2014-2015,2020") == [2014, 2015, 2020]


@pytest.mark.parametrize("bad", ["", "2016-2014", "abc"])
def test_parse_years_rejects_bad_input(bad):
    with pytest.raises(ValueError):
        parse_years(bad)


def make_settings(**env):
    base = {"NOAA_YEARS": "2023-2024", "NOAA_REFERENCE_FILES": "ghcnd-stations.txt,by_year/readme-by_year.txt",
            "LANDING_DIR": "/data/landing", "HDFS_ROOT": "/noaa/"}
    base.update(env)
    return Settings.from_env(base)


def test_paths_follow_hdfs_layout():
    s = make_settings()
    src = yearly_source(s, 2023)
    assert src.url == "https://www.ncei.noaa.gov/pub/data/ghcn/daily/by_year/2023.csv.gz"
    assert src.hdfs_path == "/noaa/raw/ghcnd/by_year/2023/2023.csv.gz"
    assert src.landing_path == "/data/landing/ghcnd/by_year/2023.csv.gz"
    refs = [x for x in all_sources(s) if x.kind == "reference"]
    assert [r.hdfs_path for r in refs] == ["/noaa/raw/reference/ghcnd-stations.txt",
                                          "/noaa/raw/reference/readme-by_year.txt"]
    assert refs[1].url.endswith("/daily/by_year/readme-by_year.txt")


def test_default_volume_threshold_is_2_gb():
    assert make_settings().min_source_bytes == 2_000_000_000


def test_gzip_stats_and_describe(tmp_path):
    path = os.path.join(tmp_path, "2023.csv.gz")
    lines = b"USW00094728,20230101,TMAX,122,,,W,2400\nUSW00094728,20230101,PRCP,5,,,W,2400\n"
    with gzip.open(path, "wb") as f:
        f.write(lines)
    assert gzip_stats(path) == (len(lines), 2)
    meta = describe(path, "http://exemple/2023.csv.gz")
    assert meta["bytes"] == os.path.getsize(path)
    assert meta["lines"] == 2 and len(meta["sha256"]) == 64
    assert os.path.exists(path + ".meta.json")
