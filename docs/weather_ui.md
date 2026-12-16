# Interface liquid glass

L'interface utilise des cartes translucides, des reflets, des contours lumineux et un flou de fond. Le ciel et les particules sont dessines localement, sans images externes ni bibliotheque graphique.

## Selection de la periode

Le filtre Periode permet de choisir l'annee entiere ou un mois. La grande temperature, les precipitations, la couverture et le decor utilisent exactement la ligne Spark correspondant a cette selection. Les graphiques mensuels, les records et les saisons gardent le contexte annuel, indique dans leurs titres. Le CSV contient le mois choisi ou les douze mois de l'annee.

## Regles du decor

| Condition, dans cet ordre | Ambiance |
| --- | --- |
| Temperature moyenne inferieure ou egale a 2 degres | Ciel hivernal et neige |
| Precipitations moyennes au moins egales a 6 mm par jour observe | Ciel tres sombre et pluie soutenue |
| Precipitations moyennes au moins egales a 3 mm par jour observe | Ciel sombre et pluie |
| Temperature au moins egale a 24 degres, pluie inferieure a 1,5 mm par jour ou inconnue | Ciel bleu, soleil et peu de nuages |
| Autre temperature disponible | Ciel nuageux |
| Donnees insuffisantes | Ciel neutre |

L'intensite visuelle utilise le cumul divise par le nombre de jours de pluie mesures, et non le cumul annuel brut. Ici, "jours de pluie mesures" signifie jours avec une mesure de precipitation disponible, y compris zero. Dans la vue pays, le nombre de jours est ramene aux stations ayant une mesure pour rester coherent avec le cumul moyen par station.

Ces seuils sont des choix de presentation. Ils ne constituent pas une classification meteorologique ni une prevision. Les tables actuelles ne mesurent ni l'humidite ni les orages, et le decor neigeux ne prouve pas une observation de neige. Cette interpretation est expliquee dans la section Methode et provenance de l'interface.

## Animations et accessibilite

Les nuages derivent lentement. La pluie et la neige utilisent un canvas limite a trente images par seconde et suspendu quand la page est masquee. Le bouton de pause arrete les mouvements. La preference systeme de mouvement reduit est respectee, avec des particules statiques. Les couches decoratives sont ignorees par les lecteurs d'ecran et n'interceptent pas les controles.

Les cartes utilisent un fond opaque de remplacement si le navigateur ne prend pas en charge le flou. Les controles s'organisent en une colonne principale sur tablette et mobile.

## Verification

```text
node tests/unit/test_weather.js
python -m unittest discover -s tests/integration -v
```

Les tests JavaScript couvrent les valeurs absentes, zero degre, les seuils, la normalisation des jours-stations et des cas reels de Phoenix en ete et New York en hiver. Les transitions ciel bleu, nuages, neige et fortes precipitations ont aussi ete controlees dans le navigateur, ainsi que la pause.
