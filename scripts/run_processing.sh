#!/usr/bin/env bash
# Préparation Spark des données NOAA, à lancer dans le conteneur spark-submit :
#   docker compose exec spark-submit bash scripts/run_processing.sh            # toutes les années
#   docker compose exec spark-submit bash scripts/run_processing.sh --years 2024
# Suivi : http://localhost:8080 (cluster), http://localhost:4040 (job en cours), http://localhost:18080 (historique)
set -euo pipefail
cd "$(dirname "$0")/.."

/opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --name noaa-prepare \
  src/noaa_spark_project/processing/prepare.py "$@"
