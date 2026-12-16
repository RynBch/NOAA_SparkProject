# NOAA_SparkProject

Projet de groupe Big Data sur les donnees meteorologiques NOAA.

- Partie 1 (personne 1) : infrastructure HDFS + Spark sous Docker, ingestion des archives NOAA 2014-2025 dans HDFS (2,09 Go) et preparation Spark du jeu complet. Voir [Demarrage](#demarrage-partie-1--infrastructure-ingestion-preparation).
- Partie 2 (personne 2) : agregations Spark, tableau de bord et tests sur un petit echantillon NOAA reel.
- Raccordement : la preparation fournit `/noaa/curated/daily` au format de [docs/data_contract.md](docs/data_contract.md) ; les analyses tournent sur le cluster a partir de cette table.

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

## Demarrage (partie 1 : infrastructure, ingestion, preparation)

Prerequis : Docker Desktop (8 Go de RAM alloues conseilles), environ 10 Go de disque libre.

```bash
# 1. Cluster : 1 NameNode + 2 DataNodes HDFS, 1 master + 2 workers Spark, History Server, conteneur de soumission
docker compose up -d --build

# 2. Ingestion : telechargement NOAA, copie des originaux dans HDFS, manifeste, controle du volume (>= 2 Go)
docker compose run --rm ingestion

# 3. Preparation Spark : controles, conversions, Parquet propre + rejets + rapport qualite
docker compose exec spark-submit bash scripts/run_processing.sh            # toutes les annees
docker compose exec spark-submit bash scripts/run_processing.sh --years 2024   # essai rapide sur une annee

# Tests unitaires
docker compose exec spark-submit python3 -m pytest -q tests/unit
docker compose run --rm --no-deps ingestion python -m pytest -q tests/unit

# Arret (les volumes HDFS sont conserves ; ajouter -v pour tout effacer)
docker compose down
```

Interfaces : HDFS http://localhost:9870 · Spark master http://localhost:8080 · job en cours http://localhost:4040 · historique Spark http://localhost:18080

Les deux etapes sont rejouables : un fichier deja telecharge (meme taille que sur le serveur NOAA) ou deja present dans HDFS (meme taille) n'est pas recopie ; la preparation reecrit ses sorties.

### Ingestion (`src/noaa_spark_project/ingestion/`, `scripts/init.sh`)

Parametres dans `config/ingestion/ingestion.env` : annees (`NOAA_YEARS=2014-2025`), seuil de volume (`NOAA_MIN_SOURCE_BYTES`), fichiers de reference.

| Etape | Commande | Effet |
|---|---|---|
| download | `python -m noaa_spark_project.ingestion download` | fichiers dans `data/landing/` (volume local), SHA-256, taille decompressee et nombre de lignes, `data/landing/manifest.json` |
| upload | `... upload` | originaux dans `/noaa/raw/...` via WebHDFS, manifeste copie dans `/noaa/metadata/ingestion/{run_id}/manifest.json` |
| verify | `... verify` | chaque fichier present dans HDFS a la bonne taille, volume brut >= 2 Go, rapport `volume_check.json` |

### Donnees preparees : ce que la partie 2 peut lire

`/noaa/curated/observations/` (Parquet, partitionne par `year`), une ligne par station, jour et element :

| colonne | type | contenu |
|---|---|---|
| station_id | string | identifiant GHCN (11 caracteres, les 2 premiers = pays) |
| date | date | jour de la mesure |
| year, month | int | annee (partition), mois |
| element | string | TMAX, TMIN, TAVG (degC) ; PRCP, SNOW, SNWD (mm) |
| value | double | valeur convertie dans l'unite de `unit` |
| unit | string | `degC` ou `mm` |
| m_flag, s_flag, obs_time | string | indicateurs NOAA d'origine (mesure, source, heure) |
| country_code, country_name | string | pays de la station |
| latitude, longitude, elevation_m | double | position de la station |

`/noaa/curated/stations/` : une ligne par station (nom, pays, etat, coordonnees, altitude, codes GSN/HCN/WMO).

`/noaa/curated/daily/` (Parquet, partitionne par `year`) : **entree du job d'analyse**, au format de [docs/data_contract.md](docs/data_contract.md). Une ligne par station et par jour : `station_id`, `date`, `country`, `station_name`, `latitude`, `longitude`, `temperature_min`, `temperature_max` (degC), `precipitation` (mm). Une mesure absente ou rejetee vaut `null`, jamais 0. Elle est construite a la fin de la preparation, ou seule a partir des observations validees :

```bash
docker compose exec spark-submit bash scripts/run_processing.sh --step daily
```

Analyses de la partie 2 sur le cluster (exemple sur la France) :

```bash
docker compose exec spark-submit /opt/spark/bin/spark-submit --master spark://spark-master:7077 \
  scripts/build_analytics.py --input hdfs://namenode:9000/noaa/curated/daily \
  --output hdfs://namenode:9000/noaa/analytics --web-output /opt/project/outputs/dashboard \
  --country France --start-year 2014 --end-year 2025 --dataset-kind project
python dashboard/server.py --data-dir outputs/dashboard     # http://localhost:8060
```

Regles appliquees (`src/noaa_spark_project/processing/rules.py`) : seuls les six elements ci-dessus sont conserves ; une ligne est rejetee si identifiant ou date invalides, valeur non numerique ou manquante (-9999), Q-FLAG NOAA renseigne, valeur physiquement impossible, station inconnue, ou doublon (station + date + element). Les rejets sont gardes avec leur motif dans `/noaa/rejected/observations/run_id=.../` et le bilan chiffre est dans `/noaa/metadata/quality/{run_id}/quality_report.json` (copie locale dans `outputs/quality/`).

Lecture depuis un job ou un notebook Spark :

```python
obs = spark.read.parquet("hdfs://namenode:9000/noaa/curated/observations")
tmax_2024 = obs.filter((obs.year == 2024) & (obs.element == "TMAX"))
```

## Perimetre prevu

- Source proposee : [NOAA / NCEI GHCN-Daily](https://www.ncei.noaa.gov/products/land-based-station/global-historical-climatology-network-daily), avec [archives CSV annuelles compressees](https://www.ncei.noaa.gov/pub/data/ghcn/daily/by_year/).
- Volume retenu : archives annuelles 2014 a 2025, toutes stations. Mesure a l'ingestion : 2,09 Go de fichiers `.csv.gz` d'observations (2,14 Go avec les referentiels), soit 16,1 Go decompresses et 448,6 millions de lignes ; 4,27 Go occupes dans HDFS avec la replication 2. Le detail est dans le manifeste (`/noaa/metadata/ingestion/{run_id}/`).
- Stockage distribue : HDFS pour les originaux, donnees nettoyees, rejets et agregats.
- Calcul : Spark pour les transformations et agregations ; Spark Structured Streaming si un flux est ajoute.
- Restitution : tableau de bord interactif sur les agregats produits par Spark.
- Machine learning : non requis pour le groupe de deux ; le dossier reste reserve dans l'architecture.

Les details des flux, chemins et responsabilites sont dans [docs/architecture.md](docs/architecture.md).
