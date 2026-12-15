# Contrat des donnees preparees

Ce contrat relie la preparation de la personne 1 aux analyses de la personne 2. Le job lit un repertoire Parquet, local ou HDFS. Un CSV avec en-tete est accepte pour le developpement avec `--format csv`.

## Une ligne par station et par jour

| Colonne | Type attendu | Regle |
| --- | --- | --- |
| `station_id` | string | Identifiant stable de 1 a 64 caracteres alphanumeriques, `_` ou `-` |
| `date` | date ou string ISO `YYYY-MM-DD` | Date quotidienne de la source, sans conversion arbitraire en date UTC |
| `country` | string | Nom du pays, obligatoire et coherent pour une station |
| `station_name` | string, facultatif | Nom lisible ; l'identifiant sert de valeur de remplacement |
| `latitude` | double | De -90 a 90 |
| `longitude` | double | De -180 a 180 |
| `temperature_min` | double nullable | Minimum quotidien, deja converti en degres Celsius |
| `temperature_max` | double nullable | Maximum quotidien, deja converti en degres Celsius |
| `precipitation` | double nullable | Precipitations quotidiennes, deja converties en millimetres |

Exemple :

```csv
station_id,date,country,station_name,latitude,longitude,temperature_min,temperature_max,precipitation
FRM00007156,2024-01-01,France,ORLY,48.7167,2.3833,5.0,10.0,0.0
FRM00007156,2024-01-02,France,ORLY,48.7167,2.3833,,,3.5
```

L'exemple illustre le format, pas des observations reelles. `0.0` de pluie signifie une mesure nulle ; un champ absent ou `null` signifie une mesure manquante. Les fichiers sources doivent rester intacts dans HDFS, independamment de ces tables preparees.

## Responsabilites de la preparation

- Interpreter le format brut choisi, ses unites et ses drapeaux de qualite selon [la documentation NOAA](https://www.ncei.noaa.gov/pub/data/ghcn/daily/readme.txt).
- Pour `TMIN`, `TMAX` et `PRCP` au format GHCN-Daily brut, convertir les dixiemes en unites physiques. Ne pas diviser une seconde fois des donnees deja normalisees.
- Transformer la sentinelle `-9999` et les valeurs refusees par les controles de qualite en `null` pour la variable concernee.
- Joindre les referentiels des stations et pays. Les codes pays des stations GHCN sont des codes FIPS ; ils ne sont pas automatiquement des codes ISO.
- Resoudre les versions contradictoires d'une observation avant l'ecriture. La cle du contrat large est `(station_id, date)`.
- Fournir des metadonnees stables par station. Une station dont le nom ou la localisation change necessite une decision explicite de normalisation en amont.

## Verifications faites par les analyses

Le job refuse une colonne obligatoire absente, une cle invalide, une date invalide, des coordonnees invalides, des metadonnees contradictoires ou deux lignes differentes pour la meme cle. Deux lignes identiques sont dedupliquees.

Les temperatures hors de [-100, 70] et les precipitations hors de [0, 3000] sont mises a `null`. Ces bornes larges servent a detecter des erreurs techniques ; ce ne sont pas des seuils d'alerte meteorologique. Si Tmin depasse Tmax, les deux temperatures sont mises a `null`, tout en conservant la pluie. Les valeurs non finies sont aussi exclues des calculs.

## Tables produites

Les dix repertoires Parquet sous la sortie analytique sont :

- `station_monthly`, `station_yearly`, `station_seasonal` ;
- `country_monthly`, `country_yearly`, `country_seasonal` ;
- `station_records`, `country_records` ;
- `stations` et `countries` pour le catalogue et les filtres.

Les mesures agregees comprennent `temperature_mean`, `temperature_min`, `temperature_max`, `precipitation_total`, `observed_days`, `temperature_days`, `precipitation_days`, `expected_days`, `temperature_coverage` et `precipitation_coverage`.

`temperature_mean` est la moyenne des milieux quotidiens `(Tmin + Tmax) / 2`, quand les deux valeurs sont disponibles. Elle est clairement presentee comme une estimation et n'est pas assimilee a la variable TAVG.

Les cumuls de pluie ignorent les jours manquants sans les transformer en zero. Si aucune pluie n'est disponible pour une periode, le resultat reste `null`. Le taux de couverture accompagne toujours le cumul.

Une grille complete cree douze mois par an et par station du perimetre selectionne, meme sans observation. La couverture utilise les jours calendaires complets : fevrier compte 29 jours en annee bissextile. Les annees limites sont considerees completes pour ce calcul et les mois absents sont visibles. La cohorte comprend toutes les stations observees au moins une fois dans le perimetre analyse ; ce choix doit etre garde a l'esprit pour les stations ouvertes ou fermees pendant la periode.

Dans la vue pays, chaque station contribue au meme poids pour les moyennes. `precipitation_total` y designe la moyenne des cumuls disponibles par station, jamais la somme entre stations. Le nombre de stations ayant effectivement une valeur est aussi exporte. La couverture est un rapport de jours-stations et les agregats ne constituent pas une estimation surfacique du climat national.

Les saisons sont DJF, MAM, JJA et SON. DJF de l'annee N inclut decembre N-1 et janvier-fevrier N. Ce sont des regroupements de mois, sans inversion automatique dans l'hemisphere sud. Un hiver incomplet reste indique comme tel par sa couverture.

Les records sont calcules par annee : maximum de Tmax, minimum de Tmin et maximum de pluie quotidienne. Ils conservent la station et la date. La premiere date puis l'identifiant de station departagent les egalites.
