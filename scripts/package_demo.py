"""copie bornee des petits resultats de demonstration pour une ouverture sans spark."""

import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "dashboard"))
from server import TABLES, spark_rows, local_path


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", default="outputs/dashboard")
    parser.add_argument("--output", default="dashboard/demo.json")
    args = parser.parse_args()
    root = Path(args.input)
    manifest = json.loads((root / "manifest.json").read_text(encoding="utf-8"))
    if manifest["dataset_kind"] != "demo" or manifest["station_count"] > 10 or manifest["selected_rows"] > 100000:
        raise ValueError("Seul un petit echantillon de demonstration peut etre embarque")
    folder = local_path(root / manifest["export_subdir"])
    if sum(f.stat().st_size for f in folder.rglob("part-*.json")) > 20_000_000:
        raise ValueError("Export trop volumineux pour la demonstration embarquee")
    # les resultats sont copies sans recalcul et leur provenance reste dans le manifeste
    manifest = dict(manifest, export_subdir=None)
    result = {"manifest": manifest, "tables": {name: spark_rows(folder / name) for name in sorted(TABLES)}}
    Path(args.output).write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print("Demonstration preparee :", args.output)


if __name__ == "__main__":
    main()
