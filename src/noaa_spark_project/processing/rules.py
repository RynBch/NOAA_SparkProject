"""Règles de préparation des données GHCN-Daily, sans dépendance à Spark (testables seules).

Format d'une ligne by_year (CSV sans en-tête, documentation readme-by_year.txt) :
    ID, DATE (AAAAMMJJ), ELEMENT, DATA VALUE, M-FLAG, Q-FLAG, S-FLAG, OBS-TIME
"""

RAW_COLUMNS = ["station_id", "date_raw", "element", "value_raw", "m_flag", "q_flag", "s_flag", "obs_time"]

MISSING_VALUE = -9999

# élément -> (facteur vers l'unité cible, unité cible, borne basse, borne haute, libellé)
# Les bornes écartent les valeurs physiquement impossibles (records mondiaux avec marge).
ELEMENTS = {
    "TMAX": (0.1, "degC", -90.0, 60.0, "température maximale"),
    "TMIN": (0.1, "degC", -90.0, 60.0, "température minimale"),
    "TAVG": (0.1, "degC", -90.0, 60.0, "température moyenne"),
    "PRCP": (0.1, "mm", 0.0, 2000.0, "précipitations"),
    "SNOW": (1.0, "mm", 0.0, 2000.0, "chute de neige"),
    "SNWD": (1.0, "mm", 0.0, 15000.0, "épaisseur de neige au sol"),
}
CORE_ELEMENTS = sorted(ELEMENTS)

# Table journalière du contrat de données de la partie analyses (docs/data_contract.md)
DAILY_CONTRACT_COLUMNS = {"TMIN": "temperature_min", "TMAX": "temperature_max", "PRCP": "precipitation"}

# Motifs de rejet, dans l'ordre où ils sont testés (le premier qui s'applique est retenu).
REJECT_REASONS = [
    ("id_invalide", "identifiant de station absent ou mal formé (11 caractères : lettres, chiffres, tiret, souligné)"),
    ("date_invalide", "date absente ou impossible (AAAAMMJJ)"),
    ("valeur_invalide", "valeur non entière"),
    ("valeur_manquante", "valeur -9999 (absence de mesure chez NOAA)"),
    ("controle_qualite_noaa", "Q-FLAG renseigné : la mesure a échoué à un contrôle qualité NOAA"),
    ("valeur_hors_bornes", "valeur physiquement impossible après conversion"),
    ("station_inconnue", "station absente de ghcnd-stations.txt"),
    ("doublon", "même station, même date, même élément déjà présent"),
]

# 11 caractères ; NOAA utilise aussi des minuscules (réseau CoCoRaHS, ex. US1Jeff4049), des tirets
# (BR00E2-0220) et des soulignés (US10red_019) : la liste des stations reste le contrôle de référence.
STATION_ID_PATTERN = r"^[A-Za-z0-9_-]{11}$"

# Positions (début en base 1, longueur) des colonnes à largeur fixe de ghcnd-stations.txt
STATION_FIELDS = [
    ("station_id", 1, 11, "string"),
    ("latitude", 13, 8, "double"),
    ("longitude", 22, 9, "double"),
    ("elevation_m", 32, 6, "double"),
    ("state_code", 39, 2, "string"),
    ("station_name", 42, 30, "string"),
    ("gsn_flag", 73, 3, "string"),
    ("hcn_crn_flag", 77, 3, "string"),
    ("wmo_id", 81, 5, "string"),
]
# ghcnd-countries.txt et ghcnd-states.txt : code sur 2 caractères, puis le nom à partir de la colonne 4
CODE_NAME_FIELDS = [("code", 1, 2), ("name", 4, 60)]

ELEVATION_MISSING = -999.9


def convert(element, raw_value):
    """Valeur NOAA (entier en dixièmes ou en mm) -> valeur dans l'unité cible, ou None si élément ignoré."""
    if element not in ELEMENTS:
        return None
    return round(int(raw_value) * ELEMENTS[element][0], 1)


def in_bounds(element, value):
    _, _, low, high, _ = ELEMENTS[element]
    return low <= value <= high


def parse_fixed_width(line, fields):
    """Découpe une ligne à largeur fixe ; les champs vides deviennent None."""
    out = {}
    for name, start, length, *kind in fields:
        txt = line[start - 1:start - 1 + length].strip()
        if not txt:
            out[name] = None
        elif kind and kind[0] == "double":
            out[name] = float(txt)
        else:
            out[name] = txt
    return out


def hdfs_paths(root):
    root = root.rstrip("/")
    return {
        "raw_observations": f"{root}/raw/ghcnd/by_year/*/*.csv.gz",
        "raw_reference": f"{root}/raw/reference",
        "ingestion_metadata": f"{root}/metadata/ingestion",
        "quality_metadata": f"{root}/metadata/quality",
        "curated_observations": f"{root}/curated/observations",
        "curated_stations": f"{root}/curated/stations",
        "curated_daily": f"{root}/curated/daily",
        "rejected_observations": f"{root}/rejected/observations",
    }
