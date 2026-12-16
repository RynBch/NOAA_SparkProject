# Image commune : Spark master, workers, History Server et conteneur de soumission.
# Même Spark (3.5.7) et même Python partout, ce qu'exige PySpark entre driver et executors.
FROM apache/spark:3.5.7-python3

USER root
ENV LANG=C.UTF-8 LC_ALL=C.UTF-8
RUN pip3 install --no-cache-dir pytest==8.3.5 \
 && mkdir -p /opt/project /home/spark && chown -R spark:spark /opt/project /home/spark

# Le code du projet est monté dans /opt/project ; le paquet est importable partout.
ENV PYTHONPATH=/opt/project/src:/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip \
    HOME=/home/spark PYSPARK_PYTHON=python3 PYSPARK_DRIVER_PYTHON=python3
USER spark
WORKDIR /opt/project
