"""Ingestion NOAA : python -m noaa_spark_project.ingestion {download|upload|verify|all}

  download : récupère les fichiers NOAA dans le volume local et écrit le manifeste local
  upload   : copie les fichiers bruts dans HDFS (sans recopier ceux déjà présents à la bonne taille)
             et dépose le manifeste dans {root}/metadata/ingestion/{run_id}/manifest.json
  verify   : contrôle que chaque fichier est dans HDFS à la bonne taille et que le volume dépasse 2 Go
  all      : les trois à la suite
"""
import argparse
import json
import os
import sys
from datetime import datetime, timezone

import requests

from .config import Settings
from .download import download, now_utc
from .sources import all_sources
from .webhdfs import WebHDFS


def log(msg):
    print(msg, flush=True)


def human(n):
    for unite in ("o", "Ko", "Mo", "Go", "To"):
        if abs(n) < 1000 or unite == "To":
            return f"{n:,.2f} {unite}".replace(",", " ")
        n /= 1000


def local_manifest_path(settings):
    return os.path.join(settings.landing_dir, "manifest.json")


def load_manifest(settings):
    with open(local_manifest_path(settings), encoding="utf-8") as f:
        return json.load(f)


def save_manifest(settings, manifest):
    with open(local_manifest_path(settings), "w", encoding="utf-8") as f:
        json.dump(manifest, f, indent=2, ensure_ascii=False)


def cmd_download(settings):
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    session = requests.Session()
    entries = []
    sources = all_sources(settings)
    log(f"[download] {len(sources)} fichiers (années {settings.years[0]}-{settings.years[-1]} + référentiels)")
    for i, src in enumerate(sources, 1):
        log(f"  [{i:2}/{len(sources)}] {src.url}")
        e = download(src, session=session, log=log)
        log(f"         {e['download_status']:<13} {human(e['bytes']):>12}  sha256={e['sha256'][:16]}…")
        entries.append(e)
    obs = [e for e in entries if e["kind"] == "observations"]
    manifest = {
        "run_id": run_id,
        "created_at": now_utc(),
        "source": settings.base_url,
        "dataset": "GHCN-Daily by_year",
        "years": settings.years,
        "min_source_bytes": settings.min_source_bytes,
        "totals": {
            "files": len(entries),
            "bytes": sum(e["bytes"] for e in entries),
            "observation_bytes": sum(e["bytes"] for e in obs),
            "observation_uncompressed_bytes": sum(e["uncompressed_bytes"] or 0 for e in obs),
            "observation_lines": sum(e["lines"] or 0 for e in obs),
        },
        "files": entries,
    }
    save_manifest(settings, manifest)
    t = manifest["totals"]
    log(f"[download] total {human(t['bytes'])} ; observations {human(t['observation_bytes'])} compressées, "
        f"{human(t['observation_uncompressed_bytes'])} décompressées, {t['observation_lines']:,} lignes")
    if t["observation_bytes"] < settings.min_source_bytes:
        log(f"[download] ATTENTION : moins de {human(settings.min_source_bytes)} de données brutes, "
            f"élargir NOAA_YEARS")
    return manifest


def hdfs_client(settings):
    return WebHDFS(settings.webhdfs_url, settings.hdfs_user)


def cmd_upload(settings):
    manifest = load_manifest(settings)
    hdfs = hdfs_client(settings)
    for d in ("raw/ghcnd/by_year", "raw/reference", "metadata/ingestion", "metadata/quality",
              "curated", "rejected", "analytics"):
        hdfs.mkdirs(f"{settings.hdfs_root}/{d}")
    log(f"[upload] {len(manifest['files'])} fichiers vers HDFS {settings.hdfs_root}/raw")
    for i, e in enumerate(manifest["files"], 1):
        st = hdfs.status(e["hdfs_path"])
        if st is not None and st["length"] == e["bytes"]:
            e["upload_status"] = "deja_present"
        else:
            hdfs.mkdirs(os.path.dirname(e["hdfs_path"]).replace("\\", "/"))
            hdfs.upload(e["landing_path"], e["hdfs_path"], overwrite=True)
            e["upload_status"] = "copie"
            e["uploaded_at"] = now_utc()
        log(f"  [{i:2}/{len(manifest['files'])}] {e['upload_status']:<13} {e['hdfs_path']}")
    save_manifest(settings, manifest)
    cible = f"{settings.hdfs_root}/metadata/ingestion/{manifest['run_id']}/manifest.json"
    hdfs.mkdirs(os.path.dirname(cible).replace("\\", "/"))
    hdfs.write_text(cible, json.dumps(manifest, indent=2, ensure_ascii=False))
    log(f"[upload] manifeste écrit dans {cible}")
    return manifest


def cmd_verify(settings):
    manifest = load_manifest(settings)
    hdfs = hdfs_client(settings)
    erreurs = []
    for e in manifest["files"]:
        st = hdfs.status(e["hdfs_path"])
        if st is None:
            erreurs.append(f"absent de HDFS : {e['hdfs_path']}")
        elif st["length"] != e["bytes"]:
            erreurs.append(f"taille différente : {e['hdfs_path']} ({st['length']} != {e['bytes']})")

    raw = hdfs.content_summary(f"{settings.hdfs_root}/raw")
    obs = hdfs.content_summary(f"{settings.hdfs_root}/raw/ghcnd")
    rapport = {
        "run_id": manifest["run_id"],
        "checked_at": now_utc(),
        "hdfs_raw_files": raw["fileCount"],
        "hdfs_raw_bytes": raw["length"],
        "hdfs_raw_space_consumed": raw["spaceConsumed"],
        "hdfs_observation_bytes": obs["length"],
        "observation_uncompressed_bytes": manifest["totals"]["observation_uncompressed_bytes"],
        "observation_lines": manifest["totals"]["observation_lines"],
        "min_source_bytes": settings.min_source_bytes,
        "volume_ok": obs["length"] >= settings.min_source_bytes,
        "files_ok": not erreurs,
        "errors": erreurs,
    }
    log("[verify] contenu de HDFS " + settings.hdfs_root + "/raw")
    log(f"  fichiers                        : {raw['fileCount']}")
    log(f"  taille logique (brut)           : {human(raw['length'])}")
    log(f"  dont observations GHCN-Daily    : {human(obs['length'])}  (seuil {human(settings.min_source_bytes)})")
    log(f"  espace disque HDFS (réplicas)   : {human(raw['spaceConsumed'])}")
    log(f"  observations décompressées      : {human(rapport['observation_uncompressed_bytes'])}, "
        f"{rapport['observation_lines']:,} lignes")
    for err in erreurs:
        log("  ERREUR " + err)
    cible = f"{settings.hdfs_root}/metadata/ingestion/{manifest['run_id']}/volume_check.json"
    hdfs.write_text(cible, json.dumps(rapport, indent=2, ensure_ascii=False))
    ok = rapport["volume_ok"] and rapport["files_ok"]
    log(f"[verify] {'OK' if ok else 'ÉCHEC'} : rapport écrit dans {cible}")
    return ok


def main(argv=None):
    p = argparse.ArgumentParser(prog="python -m noaa_spark_project.ingestion", description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("step", choices=["download", "upload", "verify", "all"])
    args = p.parse_args(argv)
    settings = Settings.from_env()
    if args.step in ("download", "all"):
        cmd_download(settings)
    if args.step in ("upload", "all"):
        cmd_upload(settings)
    if args.step in ("verify", "all"):
        return 0 if cmd_verify(settings) else 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
