#!/usr/bin/env bash
# Initialisation des données : lancé par le conteneur "ingestion"
#   docker compose run --rm ingestion
# 1. attend que HDFS accepte les écritures
# 2. crée /spark-events (journaux Spark lus par l'History Server)
# 3. télécharge les fichiers NOAA, les copie dans HDFS, vérifie le volume (>= 2 Go)
set -euo pipefail
cd "$(dirname "$0")/.."

WEBHDFS_URL="${WEBHDFS_URL:-http://namenode:9870}"
HDFS_USER="${HDFS_USER:-root}"

echo "[init] attente de HDFS ($WEBHDFS_URL)..."
for i in $(seq 1 60); do
  # le NameNode doit répondre et être sorti du safe mode avec au moins un DataNode
  if python - <<'EOF'
import os, sys, requests
url = os.environ.get("WEBHDFS_URL", "http://namenode:9870")
try:
    r = requests.get(url + "/jmx", params={"qry": "Hadoop:service=NameNode,name=FSNamesystemState"}, timeout=5)
    b = r.json()["beans"][0]
    sys.exit(0 if b["NumLiveDataNodes"] >= 1 and b["FSState"] == "Operational" else 1)
except Exception:
    sys.exit(1)
EOF
  then break; fi
  [ "$i" -eq 60 ] && { echo "[init] HDFS indisponible"; exit 1; }
  sleep 5
done
python - <<'EOF'
import os
from noaa_spark_project.ingestion.webhdfs import WebHDFS
h = WebHDFS(os.environ.get("WEBHDFS_URL", "http://namenode:9870"), os.environ.get("HDFS_USER", "root"))
h.mkdirs("/spark-events")
print("[init] HDFS prêt, /spark-events créé")
EOF

python -m noaa_spark_project.ingestion all
