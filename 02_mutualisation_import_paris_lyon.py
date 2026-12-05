"""Étape 2 (Partie 3 - Slide 11) : Mutualisation Paris & Lyon dans MongoDB.

Importe les annonces Airbnb de Paris (95 885) et de Lyon (9 973) depuis le
dossier `data/` dans la collection unique `noscites.logements` en ajoutant le
champ discriminant `ville` ("Paris" | "Lyon").
"""

import argparse
import os
from pathlib import Path
import pandas as pd
from pymongo import MongoClient

# Sélecteur : "SOLO" (port 27017 ou mongos) ou "REPLICASET" (auto-failover 27018/27019)
DEFAULT_MODE = os.getenv("NOSCITES_MODE", "SOLO").upper()
URIS = {
    "SOLO": "mongodb://127.0.0.1:27017/",
    "REPLICASET": "mongodb://127.0.0.1:27018,127.0.0.1:27019/?replicaSet=rs0",
}

ROOT_DIR = Path(__file__).resolve().parent
DATA_DIR = ROOT_DIR / "data"
TAILLE_LOT = 10_000


def trouver_csv(nom_fichier: str) -> Path:
    """Résout le chemin du CSV dans `data/`."""
    candidat = DATA_DIR / nom_fichier
    if candidat.exists():
        return candidat
    raise FileNotFoundError(
        f"Fichier introuvable : '{nom_fichier}' attendu dans {DATA_DIR}"
    )


def importer_ville(
    collection, chemin_csv: Path, ville: str, taille_lot: int = TAILLE_LOT
) -> int:
    """Charge un CSV, ajoute le champ `ville` et insère par lots dans MongoDB."""
    print(f"-> Lecture de {chemin_csv.name} ({ville})...")
    df = pd.read_csv(chemin_csv, low_memory=False)
    df["ville"] = ville
    # astype(object) garantit la conversion de tous les NaN (y compris float64) en None (null BSON).
    df = df.astype(object).where(pd.notnull(df), None)

    documents = df.to_dict(orient="records")
    for i in range(0, len(documents), taille_lot):
        collection.insert_many(documents[i : i + taille_lot], ordered=False)

    print(f"✓ {len(documents)} annonces insérées pour {ville}.")
    return len(documents)


def main() -> None:
    """Réinitialise `noscites.logements` puis importe Paris et Lyon."""
    parser = argparse.ArgumentParser(description="Import unifié Paris + Lyon")
    parser.add_argument(
        "--mode",
        choices=["SOLO", "REPLICASET"],
        default=DEFAULT_MODE if DEFAULT_MODE in URIS else "SOLO",
        help="Mode de connexion MongoDB (SOLO = 27017, REPLICASET = rs0).",
    )
    mode = parser.parse_args().mode

    client = MongoClient(URIS[mode], serverSelectionTimeoutMS=5000)
    collection = client["noscites"]["logements"]

    print(f"--- 1. RÉINITIALISATION [{mode}] ---")
    collection.drop()
    print("✓ Ancienne collection 'noscites.logements' supprimée.")

    print("\n--- 2. IMPORTATION & MUTUALISATION ---")
    importer_ville(collection, trouver_csv("listings_Paris.csv"), "Paris")
    importer_ville(collection, trouver_csv("listings_Lyon.csv"), "Lyon")

    total = collection.count_documents({})
    paris = collection.count_documents({"ville": "Paris"})
    lyon = collection.count_documents({"ville": "Lyon"})

    print("\n" + "=" * 55)
    print(f"BILAN FINAL [{mode}] - COLLECTION 'noscites.logements'")
    print("=" * 55)
    print(f"Total logements : {total}")
    print(f" - Dont Paris   : {paris}")
    print(f" - Dont Lyon    : {lyon}")


if __name__ == "__main__":
    main()

