"""Réglages de l'ingestion, lus dans les variables d'environnement (config/ingestion/ingestion.env)."""
import os
from dataclasses import dataclass


def parse_years(spec):
    """'2014-2016' -> [2014, 2015, 2016] ; '2014,2020' -> [2014, 2020] ; mélange accepté."""
    years = set()
    for part in str(spec).replace(" ", "").split(","):
        if not part:
            continue
        if "-" in part:
            debut, fin = (int(x) for x in part.split("-", 1))
            if debut > fin:
                raise ValueError(f"intervalle d'années inversé : {part}")
            years.update(range(debut, fin + 1))
        else:
            years.add(int(part))
    if not years:
        raise ValueError("aucune année sélectionnée")
    return sorted(years)


@dataclass(frozen=True)
class Settings:
    years: list
    min_source_bytes: int
    base_url: str
    reference_files: list
    landing_dir: str
    webhdfs_url: str
    hdfs_user: str
    hdfs_root: str

    @classmethod
    def from_env(cls, env=None):
        env = os.environ if env is None else env
        return cls(
            years=parse_years(env.get("NOAA_YEARS", "2014-2025")),
            min_source_bytes=int(env.get("NOAA_MIN_SOURCE_BYTES", 2_000_000_000)),
            base_url=env.get("NOAA_BASE_URL", "https://www.ncei.noaa.gov/pub/data/ghcn/daily").rstrip("/"),
            reference_files=[f for f in env.get("NOAA_REFERENCE_FILES", "ghcnd-stations.txt,ghcnd-countries.txt")
                             .split(",") if f.strip()],
            landing_dir=env.get("LANDING_DIR", "/data/landing"),
            webhdfs_url=env.get("WEBHDFS_URL", "http://namenode:9870").rstrip("/"),
            hdfs_user=env.get("HDFS_USER", "root"),
            hdfs_root=env.get("HDFS_ROOT", "/noaa").rstrip("/"),
        )
