"""petit echantillon officiel pour developper les analyses sans attendre le cluster."""

import argparse
import hashlib
import json
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

BASE = "https://www.ncei.noaa.gov/pub/data/ghcn/daily/"
STATIONS = ["FRM00007156", "USW00094728", "USW00023183"]


def download(url, path):
    # les originaux restent intacts dans un cache local qui nest pas versionne
    if not path.exists():
        path.parent.mkdir(parents=True, exist_ok=True)
        for attempt in range(3):
            try:
                request = urllib.request.Request(url, headers={"User-Agent": "NOAA-SparkProject-demo/1.0"})
                with urllib.request.urlopen(request, timeout=120) as response:
                    payload = response.read()
                path.write_bytes(payload)
                break
            except Exception:
                if attempt == 2:
                    raise
                time.sleep(2 * (attempt + 1))
    payload = path.read_bytes()
    return {"url": url, "file": str(path), "bytes": len(payload), "sha256": hashlib.sha256(payload).hexdigest()}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", default="data/demo/raw")
    args = parser.parse_args()
    root = Path(args.output)
    root.mkdir(parents=True, exist_ok=True)
    sources = []
    for station in STATIONS:
        sources.append(download(BASE + "all/" + station + ".dly", root / (station + ".dly")))
        print("Station telechargee :", station)
    for name in ("ghcnd-stations.txt", "ghcnd-countries.txt"):
        sources.append(download(BASE + name, root / name))
    manifest = {"dataset_kind": "demo", "retrieved_at": datetime.now(timezone.utc).isoformat(),
                "stations": STATIONS, "files": sources, "raw_bytes": sum(s["bytes"] for s in sources),
                "notice": "Echantillon de developpement, ne valide pas le minimum de 2 Go du projet"}
    (root / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    print("Echantillon disponible dans", root)


if __name__ == "__main__":
    main()
