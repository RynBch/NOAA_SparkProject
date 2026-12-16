"""Téléchargement des sources NOAA dans le volume local, sans double chargement.

Un fichier déjà présent dont la taille égale celle annoncée par le serveur n'est pas
retéléchargé. Le téléchargement passe par un fichier .part, renommé à la fin : un
fichier interrompu n'est jamais pris pour un fichier complet.
Pour chaque fichier on mesure : taille, empreinte SHA-256 et, pour les .gz, taille
décompressée et nombre de lignes (taille logique des données).
"""
import gzip
import hashlib
import json
import os
import time
from datetime import datetime, timezone

import requests

BLOC = 1 << 20
USER_AGENT = "NOAA_SparkProject/1.0 (projet pedagogique Big Data)"


def now_utc():
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def remote_size(url, session):
    r = session.head(url, timeout=60, allow_redirects=True)
    r.raise_for_status()
    taille = r.headers.get("Content-Length")
    return int(taille) if taille is not None else None


def sha256_of(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for bloc in iter(lambda: f.read(BLOC), b""):
            h.update(bloc)
    return h.hexdigest()


def gzip_stats(path):
    """Taille décompressée et nombre de lignes d'un .gz (lecture en flux)."""
    octets, lignes = 0, 0
    with gzip.open(path, "rb") as f:
        for bloc in iter(lambda: f.read(8 * BLOC), b""):
            octets += len(bloc)
            lignes += bloc.count(b"\n")
    return octets, lignes


def _meta_path(path):
    return path + ".meta.json"


def describe(path, url):
    """Mesures d'un fichier local, mises en cache dans {fichier}.meta.json."""
    stat = os.stat(path)
    meta_path = _meta_path(path)
    if os.path.exists(meta_path):
        with open(meta_path, encoding="utf-8") as f:
            meta = json.load(f)
        if meta.get("bytes") == stat.st_size and meta.get("mtime") == int(stat.st_mtime):
            return meta
    meta = {"url": url, "bytes": stat.st_size, "mtime": int(stat.st_mtime), "sha256": sha256_of(path)}
    if path.endswith(".gz"):
        meta["uncompressed_bytes"], meta["lines"] = gzip_stats(path)
    with open(meta_path, "w", encoding="utf-8") as f:
        json.dump(meta, f, indent=2)
    return meta


def download(source, session=None, retries=4, log=print):
    """Télécharge `source` si besoin. Renvoie l'entrée du manifeste."""
    session = session or requests.Session()
    session.headers.setdefault("User-Agent", USER_AGENT)
    os.makedirs(os.path.dirname(source.landing_path), exist_ok=True)
    attendu = remote_size(source.url, session)

    if os.path.exists(source.landing_path) and (attendu is None or os.path.getsize(source.landing_path) == attendu):
        statut, duree, recupere = "deja_present", 0.0, None
    else:
        tmp = source.landing_path + ".part"
        for essai in range(1, retries + 1):
            try:
                t0 = time.time()
                with session.get(source.url, stream=True, timeout=(30, 300)) as r, open(tmp, "wb") as f:
                    r.raise_for_status()
                    for bloc in r.iter_content(BLOC):
                        f.write(bloc)
                if attendu is not None and os.path.getsize(tmp) != attendu:
                    raise IOError(f"taille reçue {os.path.getsize(tmp)} au lieu de {attendu}")
                os.replace(tmp, source.landing_path)
                statut, duree, recupere = "telecharge", time.time() - t0, now_utc()
                break
            except (requests.RequestException, IOError) as e:
                if os.path.exists(tmp):
                    os.remove(tmp)
                if essai == retries:
                    raise
                log(f"    échec ({e}), nouvel essai {essai + 1}/{retries}")
                time.sleep(10 * essai)

    meta = describe(source.landing_path, source.url)
    if recupere:
        meta["retrieved_at"] = recupere
        with open(_meta_path(source.landing_path), "w", encoding="utf-8") as f:
            json.dump(meta, f, indent=2)
    return {
        "kind": source.kind,
        "year": source.year,
        "url": source.url,
        "landing_path": source.landing_path,
        "hdfs_path": source.hdfs_path,
        "bytes": meta["bytes"],
        "remote_bytes": attendu,
        "sha256": meta["sha256"],
        "uncompressed_bytes": meta.get("uncompressed_bytes"),
        "lines": meta.get("lines"),
        "retrieved_at": meta.get("retrieved_at"),
        "download_status": statut,
        "download_seconds": round(duree, 1),
    }
