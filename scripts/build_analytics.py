"""point dentree spark submit pour les analyses."""

import sys
from pathlib import Path

# le paquet peut aussi etre distribue aux executors avec loption py files de spark submit
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from noaa_spark_project.analytics.job import main

if __name__ == "__main__":
    main()
