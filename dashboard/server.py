"""serveur du tableau de bord qui lit uniquement les resultats calcules par spark."""

import argparse
import json
import mimetypes
import re
import os
from functools import lru_cache
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, unquote, urlparse

WEB = Path(__file__).resolve().parent
TABLES = {"stations", "countries", "station_monthly", "station_yearly", "station_seasonal",
          "country_monthly", "country_yearly", "country_seasonal", "station_records", "country_records"}


def local_path(value):
    # les partitions spark peuvent depasser la limite historique des chemins windows
    absolute = os.path.abspath(value)
    if os.name == "nt" and not absolute.startswith("\\\\?\\"):
        absolute = "\\\\?\\UNC\\" + absolute[2:] if absolute.startswith("\\\\") else "\\\\?\\" + absolute
    return Path(absolute)


def spark_rows(path):
    path = local_path(path)
    # les colonnes de partition sont dans les chemins et ne sont pas repetees dans les json spark
    rows = []
    for file in sorted(path.rglob("part-*.json")):
        partitions = {}
        for folder in file.relative_to(path).parts[:-1]:
            if "=" in folder:
                key, value = folder.split("=", 1)
                partitions[key] = int(value) if key == "year" else unquote(value)
        for line in file.read_text(encoding="utf-8").splitlines():
            if line.strip():
                rows.append({**json.loads(line), **partitions})
    return rows


class Store:
    def __init__(self, data_dir=None, demo_file=None):
        self.root = local_path(data_dir) if data_dir else None
        self.demo = json.loads(Path(demo_file or WEB / "demo.json").read_text(encoding="utf-8")) if not self.root else None

    def manifest(self):
        return json.loads((self.root / "manifest.json").read_text(encoding="utf-8")) if self.root else self.demo["manifest"]

    @lru_cache(maxsize=4)
    def metadata(self, name, generation):
        # le catalogue reste en cache pour eviter de relire toutes les stations a chaque filtre
        return tuple(self.rows(name, {"export_subdir": generation}))

    def rows(self, name, manifest, country=None, station=None, year=None):
        if name not in TABLES:
            raise ValueError("Table inconnue")
        if self.demo:
            rows = self.demo["tables"][name]
        else:
            # le pointeur de generation est controle pour rester dans le volume autorise
            generation = manifest.get("export_subdir", "")
            if not re.fullmatch(r"runs/[0-9a-f]{32}", generation):
                raise ValueError("Generation de donnees invalide")
            path = self.root / generation / name
            if country:
                path /= "country_key=" + country
            if station:
                path /= "station_id=" + station
            if year is not None:
                path /= "year=" + str(year)
            rows = spark_rows(path)
            # les partitions deja selectionnees ne sont plus visibles depuis le sous dossier lu
            rows = [{**r, **({"country_key": country} if country else {}),
                     **({"station_id": station} if station else {}), **({"year": year} if year is not None else {})} for r in rows]
        return [r for r in rows if (country is None or r.get("country_key") == country)
                and (station is None or r.get("station_id") == station)
                and (year is None or r.get("year") == year)]

    def catalog(self, country=None, query="", page=1):
        manifest = self.manifest()
        countries = sorted(self.metadata("countries", manifest.get("export_subdir")), key=lambda r: r["country"])
        selected = next((r for r in countries if r["country"] == country), None)
        if country and not selected:
            raise ValueError("Pays inconnu")
        stations = list(self.metadata("stations", manifest.get("export_subdir")))
        if country:
            stations = [r for r in stations if r["country"] == country]
        if query:
            query = query.casefold()
            stations = [r for r in stations if query in (r["station_id"] + " " + r["station_name"]).casefold()]
        stations.sort(key=lambda r: (r["station_name"], r["station_id"]))
        # le catalogue est pagine et les observations quotidiennes ne sont jamais chargees par le serveur
        start = (page - 1) * 100
        return {"manifest": manifest, "countries": countries, "stations": stations[start:start + 100],
                "total_stations": len(stations), "page": page}

    def series(self, country, station, year):
        manifest = self.manifest()
        selected = next((r for r in self.metadata("countries", manifest.get("export_subdir")) if r["country"] == country), None)
        if not selected or year not in selected["years"]:
            raise ValueError("Pays ou annee inconnue")
        key = selected["country_key"]
        scope = "country" if station == "all" else "station"
        if scope == "station":
            # seule une station effectivement presente dans ce pays peut choisir une partition
            if not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", station) or not any(
                    r["station_id"] == station and r["country"] == country for r in self.metadata("stations", manifest.get("export_subdir"))):
                raise ValueError("Station inconnue dans ce pays")
        station_key = station if scope == "station" else None
        return {"manifest": manifest, "country": country, "station": station, "year": year,
                "monthly": sorted(self.rows(scope + "_monthly", manifest, key, station_key, year), key=lambda r: r["month"]),
                "yearly": self.rows(scope + "_yearly", manifest, key, station_key, year),
                "seasonal": sorted(self.rows(scope + "_seasonal", manifest, key, station_key, year), key=lambda r: r["season"]),
                "records": sorted(self.rows(scope + "_records", manifest, key, station_key, year), key=lambda r: r["record"])}


def handler(store):
    class Handler(BaseHTTPRequestHandler):
        def respond(self, status, value):
            payload = json.dumps(value, ensure_ascii=False, allow_nan=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def do_GET(self):
            url = urlparse(self.path)
            params = parse_qs(url.query)
            get = lambda key, default="": params.get(key, [default])[0]
            try:
                if url.path == "/api/catalog":
                    page = int(get("page", "1"))
                    if page < 1:
                        raise ValueError("Page invalide")
                    return self.respond(200, store.catalog(get("country") or None, get("q"), page))
                if url.path == "/api/series":
                    return self.respond(200, store.series(get("country"), get("station", "all"), int(get("year"))))
                # les seuls fichiers servis sont ceux de linterface et non les donnees du volume
                files = {"/": "index.html", "/index.html": "index.html", "/style.css": "style.css", "/app.js": "app.js", "/weather.js": "weather.js"}
                if url.path not in files:
                    return self.respond(404, {"error": "Page inconnue"})
                file = WEB / files[url.path]
                payload = file.read_bytes()
                self.send_response(200)
                self.send_header("Content-Type", (mimetypes.guess_type(str(file))[0] or "text/plain") + "; charset=utf-8")
                self.send_header("Content-Length", str(len(payload)))
                self.send_header("Cache-Control", "no-cache")
                self.end_headers()
                self.wfile.write(payload)
            except ValueError as error:
                self.respond(400, {"error": str(error)})
            except (OSError, KeyError) as error:
                self.respond(503, {"error": "Resultats indisponibles : " + str(error)})

    return Handler


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8060)
    parser.add_argument("--data-dir")
    args = parser.parse_args()
    store = Store(data_dir=args.data_dir)
    server = ThreadingHTTPServer((args.host, args.port), handler(store))
    print("Tableau de bord : http://" + args.host + ":" + str(args.port), flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("Serveur arrete")
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
