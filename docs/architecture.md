# Architecture initiale

## Contraintes du sujet

| Attendu | Reponse prevue |
| --- | --- |
| Jeu de donnees d'au moins 2 Go | Plusieurs annees et stations NOAA, avec controle du volume source |
| Stockage distribue des originaux | Conservation exacte des fichiers telecharges dans HDFS raw |
| Transformation et agregation avec Spark | Jobs distincts de preparation et d'analyse |
| Kafka pour toute donnee temps reel | Branche Kafka et Structured Streaming reservee a cette extension |
| Tableau de bord ou graphiques | Tableau de bord utilisant les agregats Spark |
| Recuperation par script dans un conteneur | Futur `scripts/init.sh`, execute par le conteneur ingestion |
| Liste des membres | `members.md` |
| Modele pour un groupe de quatre | Module `ml/` reserve, a activer selon la taille du groupe |

Les choix ci-dessous decrivent l'architecture cible. La partie analytique et le tableau de bord sont implementes, avec un environnement local de demonstration. Le cluster et la collecte Big Data restent a construire.

## Source et ingestion

La source proposee est NOAA GHCN-Daily : observations quotidiennes de stations, notamment temperatures et precipitations. Les fichiers annuels `.csv.gz` sont disponibles dans le [repertoire officiel NOAA / NCEI](https://www.ncei.noaa.gov/pub/data/ghcn/daily/by_year/). Le format devra etre interprete selon son [fichier de description](https://www.ncei.noaa.gov/pub/data/ghcn/daily/by_year/readme-by_year.txt).

La periode et les stations seront configurees avant l'implementation. La collecte devra obtenir au moins 2 Go de fichiers sources uniques. Le controle distinguera taille compressee, taille logique et stockage physique HDFS, sans compter la replication comme des donnees supplementaires.

Le futur conteneur ingestion executera `scripts/init.sh` : telechargement dans un volume monte sur `data/landing/`, verification des fichiers, puis copie dans HDFS. Les archives, CSV et referentiels seront conserves tels que recuperes, avant normalisation. Un manifeste enregistrera URL, date de recuperation, taille et empreinte pour assurer la tracabilite et eviter les doubles chargements.

## Infrastructure distribuee cible

| Composant | Role |
| --- | --- |
| Conteneur ingestion | Recuperer les sources et les copier dans HDFS |
| HDFS NameNode | Gerer les metadonnees du stockage |
| Deux HDFS DataNodes | Stocker les blocs sur des volumes distincts |
| Spark master | Repartir les traitements |
| Deux Spark workers | Executer les transformations et agregations |
| Conteneur de soumission Spark | Soumettre les jobs du dossier `src/` |
| Tableau de bord | Lire les agregats et exposer les visualisations |
| Kafka, optionnel | Recevoir toute source temps reel si cette branche est retenue |

La configuration Docker Compose du cluster sera ajoutee plus tard. Le fichier separe `compose.analytics.yaml` permet deja de verifier les analyses avec Spark en local. Deux DataNodes permettront une replication cible de deux pour le developpement. Plusieurs conteneurs sur un seul ordinateur simulent une distribution locale ; ils n'assurent pas une tolerance a la panne de cet ordinateur.

## Organisation HDFS proposee

```text
/noaa/
  raw/
    ghcnd/by_year/{year}/{source_file}.csv.gz
    reference/{source_file}
  metadata/
    ingestion/{run_id}/manifest.json
    quality/{run_id}/
  curated/
    observations/year={year}/
    stations/
  rejected/
    observations/run_id={run_id}/
  analytics/
    station_monthly/
    country_yearly/
    extreme_events/
    coverage/
  streaming/
    raw/
    curated/
    checkpoints/
  models/
```

Les originaux restent dans leur format source. Les jeux `curated` et `analytics` seront ecrits en Parquet pour les lectures Spark. Le partitionnement initial par annee sera ajuste selon les volumes ; une partition par station ne sera pas imposee pour eviter une multiplication excessive des petits fichiers.

## Responsabilites des modules

| Emplacement | Responsabilite future |
| --- | --- |
| `scripts/` | Script `init.sh` et commandes de lancement |
| `src/noaa_spark_project/ingestion/` | Selection, telechargement, manifeste et copie HDFS |
| `src/noaa_spark_project/processing/` | Schema, lecture Spark, controles, normalisation et deduplication |
| `src/noaa_spark_project/analytics/` | Agregations et tables destinees aux visualisations |
| `src/noaa_spark_project/streaming/` | Producteur Kafka et traitement Spark d'un eventuel flux |
| `src/noaa_spark_project/ml/` | Preparation, entrainement et evaluation si la partie ML s'applique |
| `dashboard/` | Interface et acces aux resultats agreges |
| `config/` | Configuration des composants et des executions |
| `docker/` | Definition des images de l'ingestion, de Spark et du tableau de bord |
| `notebooks/` | Exploration et demonstration, avec calculs distribues soumis a Spark |
| `tests/unit/` | Tests des regles et fonctions de preparation |
| `tests/integration/` | Verification de la chaine et des fichiers HDFS |
| `data/landing/` | Volume local temporaire de telechargement |
| `outputs/` | Exports et captures de demonstration, hors Git par defaut |

## Traitement et restitution

Le job de preparation lira les sources dans HDFS, appliquera un schema explicite, controlera les indicateurs de qualite et les valeurs manquantes, convertira les unites selon la documentation NOAA et joindra le referentiel des stations. Les lignes rejetees seront conservees avec leur motif. Les cles de deduplication seront definies a partir de la station, de la date, de la variable et des attributs necessaires du format NOAA.

Le job d'analyse produira les evolutions mensuelles de temperature et de precipitation, les comparaisons par pays et annee, les extremes et la couverture des observations. La couverture sera affichee pour distinguer une absence de donnees d'une valeur meteorologique nulle. Ces indicateurs seront calcules par Spark ; l'interface se limitera a la selection et a l'affichage des resultats.

Si une source temps reel est retenue, son producteur publiera dans Kafka, puis Spark Structured Streaming sauvegardera le flux brut et les mesures preparees dans HDFS. Les timestamps, checkpoints, cles de message et regles de reprise seront definis avec le format de cette source. Les archives GHCN-Daily ne sont pas presentees comme un flux temps reel.

## Etat du developpement

La personne 2 dispose des jobs Spark, du tableau de bord, des tests et d'un petit echantillon officiel dont les resultats sont reproductibles. Les tables analytiques et leur lecture sont decrites dans [analytics.md](analytics.md), et l'entree attendue de la personne 1 dans [data_contract.md](data_contract.md).

Le stockage HDFS, le cluster complet, le telechargement de plus de 2 Go et la preparation du jeu complet restent a integrer avec la personne 1. La branche Kafka reste conditionnelle a l'ajout d'une source temps reel. Aucun modele ML n'est requis pour le groupe de deux.
