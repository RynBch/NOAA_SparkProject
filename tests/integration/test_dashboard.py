"""verification des exports spark et de lapi sans dependance externe."""

import json
import sys
import threading
import unittest
from http.server import ThreadingHTTPServer
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import urlopen

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "dashboard"))
from server import Store, handler


class DashboardTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.store = Store()
        cls.server = ThreadingHTTPServer(("127.0.0.1", 0), handler(cls.store))
        cls.thread = threading.Thread(target=cls.server.serve_forever, daemon=True)
        cls.thread.start()
        cls.base = "http://127.0.0.1:" + str(cls.server.server_port)

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()
        cls.thread.join()

    def test_demo_has_real_provenance(self):
        manifest = self.store.manifest()
        self.assertEqual(manifest["dataset_kind"], "demo")
        self.assertEqual(manifest["station_count"], 3)
        self.assertGreater(manifest["selected_rows"], 2000)
        self.assertTrue(all(f["url"].startswith("https://www.ncei.noaa.gov/") and len(f["sha256"]) == 64
                            for f in manifest["demo_provenance"]["files"]))

    def test_year_and_station_filters(self):
        data = self.store.series("United States", "USW00094728", 2024)
        self.assertEqual(len(data["monthly"]), 12)
        self.assertTrue(all(r["year"] == 2024 and r["station_id"] == "USW00094728" for r in data["monthly"]))
        self.assertTrue(all(r["date"].startswith("2024-") for r in data["records"]))

    def test_api_and_unknown_station(self):
        with urlopen(self.base + "/api/catalog?" + urlencode({"country":"France"})) as response:
            result = json.load(response)
        self.assertEqual(result["total_stations"], 1)
        with self.assertRaises(HTTPError) as error:
            urlopen(self.base + "/api/series?" + urlencode({"country":"France","station":"../bad","year":2024}))
        self.assertEqual(error.exception.code, 400)
        error.exception.close()

    def test_static_files_do_not_expose_project_data(self):
        for path in ("/demo.json", "/../README.md", "/server.py"):
            with self.assertRaises(HTTPError) as error:
                urlopen(self.base + path)
            self.assertEqual(error.exception.code, 404)
            error.exception.close()

    def test_partitioned_export_matches_embedded_demo(self):
        root = ROOT / "outputs/dashboard"
        if not (root / "manifest.json").exists():
            self.skipTest("Export local absent : executer le job de demonstration")
        data = Store(data_dir=root).series("United States", "USW00094728", 2024)
        demo = self.store.series("United States", "USW00094728", 2024)
        for table in ("monthly", "yearly", "seasonal", "records"):
            self.assertEqual(data[table], demo[table])


if __name__ == "__main__":
    unittest.main(verbosity=2)
