# NOAA_SparkProject

Projet de groupe Big Data sur les donnees meteorologiques NOAA.

Ce depot contient uniquement l'architecture initiale : arborescence, roles des composants et organisation des donnees. Le telechargement, les traitements, les conteneurs et le tableau de bord restent a implementer.

## Architecture cible

```mermaid
flowchart LR
    NOAA[Archives NOAA GHCN-Daily] --> INIT[Conteneur ingestion / init.sh]
    INIT --> VOLUME[Volume de telechargement]
    VOLUME --> RAW[HDFS raw : fichiers originaux]
    RAW --> SPARK[Spark : controle et normalisation]
    SPARK --> CURATED[HDFS curated : Parquet]
    SPARK --> REJECTS[HDFS rejected : lignes invalides]
    CURATED --> AGG[Spark : agregations]
    AGG --> GOLD[HDFS analytics : Parquet]
    GOLD --> APP[Tableau de bord]
    LIVE[Source temps reel eventuelle] -.-> KAFKA[Kafka]
    KAFKA -.-> STREAM[Spark Structured Streaming]
    STREAM -.-> RAW
    CURATED -.-> ML[Spark MLlib si groupe de quatre]
```

Le socle est une analyse batch des archives. La branche Kafka sera activee si une source temps reel est ajoutee. Rejouer des archives via Kafka constituerait une simulation, pas une source temps reel NOAA.

## Organisation

```text
NOAA_SparkProject/
  README.md
  members.md
  docs/
    architecture.md
  config/
    hadoop/
    spark/
    kafka/
  docker/
    ingestion/
    spark/
    dashboard/
  scripts/
  src/
    noaa_spark_project/
      ingestion/
      processing/
      analytics/
      streaming/
      ml/
  dashboard/
  notebooks/
  tests/
    unit/
    integration/
  data/
    landing/
  outputs/
```

Les dossiers reserves contiennent un `.gitkeep` pour apparaitre dans Git. Aucun service ni job n'est executable pour le moment.

## Perimetre prevu

- Source proposee : [NOAA / NCEI GHCN-Daily](https://www.ncei.noaa.gov/products/land-based-station/global-historical-climatology-network-daily), avec [archives CSV annuelles compressees](https://www.ncei.noaa.gov/pub/data/ghcn/daily/by_year/).
- Volume : choisir plusieurs annees et un perimetre de stations permettant de depasser 2 Go de donnees sources. Le volume reel sera mesure et consigne lors de l'ingestion ; aucune taille n'est encore validee.
- Stockage distribue : HDFS pour les originaux, donnees nettoyees, rejets et agregats.
- Calcul : Spark pour les transformations et agregations ; Spark Structured Streaming si un flux est ajoute.
- Restitution : tableau de bord interactif sur les agregats produits par Spark.
- Machine learning : branche reservee si le groupe compte quatre personnes, conformement au sujet.

Les details des flux, chemins et responsabilites sont dans [docs/architecture.md](docs/architecture.md). Les membres du groupe seront renseignes dans [members.md](members.md).
