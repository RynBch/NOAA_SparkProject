# Analyses et tableau de bord

## Ouvrir la demonstration

Depuis la racine du depot, sans dependance Python supplementaire :

```powershell
python dashboard/server.py
```

Ouvrir http://localhost:8060. Le fichier `dashboard/demo.json` contient des resultats Spark issus de trois stations NOAA : Orly, New York Central Park et Phoenix. Les annees selectionnees sont 2023 a 2025. Ces resultats sont fournis pour travailler sur l'interface sans attendre l'infrastructure ; ils ne remplissent pas l'exigence des 2 Go de sources du projet.

L'interface propose les filtres pays, station et annee, une recherche de station avec pagination, les courbes mensuelles, les records annuels, les cumuls saisonniers et la couverture. Le bouton CSV exporte les indicateurs mensuels de la selection. Les calculs ont lieu dans Spark ; le serveur et JavaScript selectionnent et affichent les resultats.

## Reproduire les calculs avec Docker

Le fichier `compose.analytics.yaml` est un environnement de developpement autonome. Il n'installe pas le cluster HDFS de la personne 1. Spark y fonctionne en `local[2]` pour les essais.

```powershell
docker compose -f compose.analytics.yaml run --rm demo-download
docker compose -f compose.analytics.yaml run --rm demo-prepare
docker compose -f compose.analytics.yaml run --rm analytics
docker compose -f compose.analytics.yaml run --rm demo-package
docker compose -f compose.analytics.yaml up -d dashboard
```

Executer les commandes dans cet ordre et s'arreter si une etape echoue. La derniere commande expose le tableau de bord sur http://localhost:8060 ; arreter un eventuel serveur Python deja ouvert sur ce port. Les fichiers bruts sont mis en cache et conserves dans `data/demo/raw/`. Le manifeste enregistre les URL, tailles, empreintes SHA-256 et la date de recuperation. Les jeux prepares sont dans `data/demo/curated/` et les resultats locaux dans `outputs/` ; ces dossiers ne sont pas versions.

L'adaptateur `scripts/prepare_demo.py` est limite aux fichiers `.dly` du petit echantillon. Il utilise Spark, les referentiels officiels et les drapeaux de qualite. Les valeurs qualifiees de pluie presumee nulle (`P`) ou absente (`I`) sont traitees comme manquantes. Les traces (`T`) restent a la valeur nulle indiquee dans le fichier, a sa resolution. Cet adaptateur ne remplace pas le collecteur Big Data attendu de la personne 1.

## Brancher le jeu prepare du collaborateur

Le format est defini dans [data_contract.md](data_contract.md). Dans l'environnement Spark du cluster, avec le depot disponible sur le driver :

```bash
spark-submit --master spark://spark-master:7077 \
  scripts/build_analytics.py \
  --input hdfs://namenode:9000/noaa/curated/observations \
  --output hdfs://namenode:9000/noaa/analytics \
  --web-output /shared/noaa-dashboard \
  --start-year 2010 --end-year 2025 \
  --dataset-kind project
```

Les noms `spark-master`, `namenode` et le volume `/shared/noaa-dashboard` sont a adapter au cluster effectivement construit. Le chemin de sortie analytique doit etre distinct de l'entree. Le job peut aussi lire un CSV de developpement avec `--format csv`, ou se limiter a un pays avec `--country France`.

Le job ecrit les tables Parquet dans HDFS et des exports JSON partitionnes dans le volume partage. Le volume `--web-output` doit etre local au driver et monte dans le conteneur du tableau de bord. Pour afficher ces exports :

```bash
python dashboard/server.py --host 0.0.0.0 --data-dir /shared/noaa-dashboard
```

Le serveur ne lit pas les observations brutes. Il charge le petit catalogue, puis uniquement les partitions du pays, de la station et de l'annee demandes. Les exports sont ecrits directement par Spark, sans rapatrier toutes les tables avec `collect()` sur le driver. Une nouvelle generation d'export est publiee seulement lorsque toutes ses tables sont pretes ; `manifest.json` devient alors le pointeur de lecture. Les anciens sous-dossiers `runs/` peuvent etre archives apres verification qu'aucun serveur ne les utilise plus.

Les tables Parquet sont partitionnees par pays et annee ; les stations restent regroupees pour limiter les petits fichiers HDFS. Les JSON de restitution sont plus fins, par station et annee, pour les lectures de l'interface. Sur un grand perimetre, selectionner les pays et annees utiles avec les options du job avant de generer ces exports.

L'ecriture Parquet utilise le mode `overwrite` dans le repertoire analytique fourni. Une publication atomique des tables HDFS pour d'autres consommateurs reste a definir avec la personne 1. Le tableau de bord, lui, s'appuie sur les generations completes du volume JSON.

## Tests

```powershell
docker compose -f compose.analytics.yaml run --rm tests-spark
docker compose -f compose.analytics.yaml run --rm tests-dashboard
```

Les tests Spark couvrent les moyennes connues, le zero de pluie, les valeurs manquantes, les mois absents, les annees bissextiles, DJF a cheval sur deux annees, les records et les doublons contradictoires. Les tests du serveur verifient les filtres et la correspondance entre les exports et la copie embarquee. Ce dernier controle est ignore si aucun export local n'a encore ete calcule.

Les resultats de la verification initiale sont dans [validation.md](validation.md).

Sur un poste avec Spark 3.5.7 et un Python compatible avec cette version :

```text
spark-submit --master local[2] tests/unit/test_analytics.py
python -m unittest discover -s tests/integration -v
```

## A terminer ensemble

La personne 1 doit fournir le stockage distribue, le telechargement d'au moins 2 Go de sources uniques et la preparation au format convenu. Les analyses doivent ensuite etre executees sur ces donnees completes et sur le cluster. Les essais locaux fournis ici verifient la partie analytique sur un echantillon ; ils ne constituent pas une validation du volume Big Data ou du deploiement distribue.
