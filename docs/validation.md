# Verification de la partie analytique

## Donnees utilisees

Le telechargement de demonstration a recupere les fichiers officiels NOAA GHCN-Daily des stations `FRM00007156`, `USW00094728` et `USW00023183`, ainsi que les referentiels des stations et pays. Les URL et empreintes des fichiers sont conservees dans le manifeste embarque de `dashboard/demo.json`.

La preparation Spark des annees 2023 a 2025 produit 2 954 observations quotidiennes. Les jours absents et les variables manquantes ne sont pas inventes. Orly presente notamment des periodes incompletes, visibles dans les taux de couverture.

## Execution verifiee

Les calculs ont ete executes avec Spark 3.5.7, Java 11 et Python 3.8 dans Docker, en mode `local[2]`. Le job produit dix tables :

| Table | Lignes |
| --- | ---: |
| station_monthly | 108 |
| station_yearly | 9 |
| station_seasonal | 36 |
| country_monthly | 72 |
| country_yearly | 6 |
| country_seasonal | 24 |
| station_records | 26 |
| country_records | 17 |
| stations | 3 |
| countries | 2 |

Un record manquant, notamment sans pluie disponible, ne devient pas un record a zero.

## Controles

- Neuf tests Spark reussis : valeurs attendues des moyennes, deduplication, pluie nulle et absente, mois absent, annee bissextile, hiver a cheval sur deux annees, records, rejets des contrats invalides et conservation des autres variables valides.
- Cinq tests du serveur reussis, y compris la comparaison des exports partitionnes a la demonstration embarquee, les filtres et le refus des chemins arbitraires.
- Syntaxe JavaScript et Python verifiee, configuration Compose validee.
- Tableau de bord ouvert dans le navigateur : rendu des indicateurs, courbes et records ; changement de l'annee 2025 vers 2024 verifie.

Ces controles portent sur la partie de la personne 2 et sur un petit echantillon. Le fonctionnement sur le cluster HDFS complet et sur au moins 2 Go de sources devra etre valide apres integration du travail de la personne 1.
