# NOAA_SparkProject

Projet de groupe Big Data sur les donnees meteorologiques NOAA.

La partie analyses et visualisation est implementee : agregations Spark, tableau de bord et tests sur un petit echantillon NOAA reel. Le stockage distribue, la collecte Big Data et la preparation du jeu complet restent a realiser par la personne 1.

## Ouvrir le tableau de bord

```powershell
python dashboard/server.py
```

Ouvrir http://localhost:8060. La demonstration embarquee montre les resultats Spark de trois stations sur 2023 a 2025, avec filtres par pays, station et annee. Elle ne remplace pas le volume complet du projet.

L'interface liquid glass adapte son ciel aux moyennes de la selection : soleil, nuages, pluie ou neige. Le filtre Periode permet de passer de la moyenne annuelle a un mois. Les regles visuelles et les controles d'animation sont decrits dans [weather_ui.md](docs/weather_ui.md).

- [Lancement, reproduction des calculs et tests](docs/analytics.md)
- [Contrat de donnees a transmettre au collaborateur](docs/data_contract.md)
- [Architecture du projet](docs/architecture.md)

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

Les dossiers encore reserves contiennent un `.gitkeep` pour apparaitre dans Git. `compose.analytics.yaml` fournit un environnement local pour developper et tester la partie analytique.

## Perimetre prevu

- Source proposee : [NOAA / NCEI GHCN-Daily](https://www.ncei.noaa.gov/products/land-based-station/global-historical-climatology-network-daily), avec [archives CSV annuelles compressees](https://www.ncei.noaa.gov/pub/data/ghcn/daily/by_year/).
- Volume : choisir plusieurs annees et un perimetre de stations permettant de depasser 2 Go de donnees sources. Le volume reel sera mesure et consigne lors de l'ingestion ; aucune taille n'est encore validee.
- Stockage distribue : HDFS pour les originaux, donnees nettoyees, rejets et agregats.
- Calcul : Spark pour les transformations et agregations ; Spark Structured Streaming si un flux est ajoute.
- Restitution : tableau de bord interactif sur les agregats produits par Spark.
- Machine learning : non requis pour le groupe de deux ; le dossier reste reserve dans l'architecture.

Les details des flux, chemins et responsabilites sont dans [docs/architecture.md](docs/architecture.md).
