# Conteneur d'ingestion : télécharge les archives NOAA dans le volume data/landing/,
# écrit le manifeste, copie les fichiers dans HDFS (WebHDFS) et vérifie le volume.
FROM python:3.12-slim

RUN pip install --no-cache-dir requests==2.32.3 pytest==8.3.5

ENV PYTHONPATH=/opt/project/src PYTHONUNBUFFERED=1
WORKDIR /opt/project
CMD ["bash", "scripts/init.sh"]
