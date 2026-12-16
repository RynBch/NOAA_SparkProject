"""Liste des fichiers à récupérer et emplacements locaux et HDFS correspondants.

Organisation HDFS (docs/architecture.md) :
    {root}/raw/ghcnd/by_year/{year}/{year}.csv.gz
    {root}/raw/reference/{fichier}
"""
import posixpath
from dataclasses import dataclass


@dataclass(frozen=True)
class Source:
    kind: str            # "observations" ou "reference"
    url: str
    landing_path: str    # chemin local dans le volume de téléchargement
    hdfs_path: str       # chemin de l'original dans HDFS
    year: int = None


def yearly_source(settings, year):
    nom = f"{year}.csv.gz"
    return Source(
        kind="observations",
        url=f"{settings.base_url}/by_year/{nom}",
        landing_path=posixpath.join(settings.landing_dir, "ghcnd", "by_year", nom),
        hdfs_path=f"{settings.hdfs_root}/raw/ghcnd/by_year/{year}/{nom}",
        year=year,
    )


def reference_source(settings, relative):
    nom = posixpath.basename(relative)
    return Source(
        kind="reference",
        url=f"{settings.base_url}/{relative}",
        landing_path=posixpath.join(settings.landing_dir, "reference", nom),
        hdfs_path=f"{settings.hdfs_root}/raw/reference/{nom}",
    )


def all_sources(settings):
    return ([yearly_source(settings, y) for y in settings.years]
            + [reference_source(settings, r) for r in settings.reference_files])
