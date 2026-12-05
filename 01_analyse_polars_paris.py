"""Étape 1 (Partie 2 - Slides 7–9) : Analyses statistiques avancées avec PyMongo & Polars.

Sépare le stockage opérationnel (MongoDB) du calcul analytique en mémoire
(Polars) via une projection ciblée sur les 10 colonnes utiles :
1. Taux de réservation moyen par mois par type de logement
2. Médiane des avis sur l'ensemble du parc
3. Médiane des avis par statut d'hôte (Superhost vs Standard)
4. Densité de logements par quartier de Paris (Top 5)
5. Quartiers présentant la plus forte tension locative mensuelle (Top 5)
"""

import argparse
import os
from pathlib import Path
import polars as pl
from pymongo import MongoClient

ROOT_DIR = Path(__file__).resolve().parent
DATA_DIR = ROOT_DIR / "data"

DEFAULT_MODE = os.getenv("NOSCITES_MODE", "SOLO").upper()
URIS = {
    "SOLO": "mongodb://127.0.0.1:27017/",
    "REPLICASET": "mongodb://127.0.0.1:27018,127.0.0.1:27019/?replicaSet=rs0",
}

COLONNES_UTILES = [
    "id",
    "ville",
    "room_type",
    "neighbourhood_cleansed",
    "availability_30",
    "availability_365",
    "number_of_reviews",
    "host_id",
    "host_name",
    "host_is_superhost",
]


def charger_depuis_mongodb(mode: str) -> pl.DataFrame | None:
    """Extrait les 10 colonnes utiles de Paris via PyMongo si MongoDB est actif."""
    if mode not in URIS:
        return None
    try:
        client = MongoClient(URIS[mode], serverSelectionTimeoutMS=2500)
        client.admin.command("ping")
        col = client["noscites"]["logements"]
        filtre = {"$or": [{"ville": "Paris"}, {"ville": {"$exists": False}}]}
        projection = {"_id": 0, **{c: 1 for c in COLONNES_UTILES}}
        docs = list(col.find(filtre, projection))
        if not docs:
            return None
        print(f"✓ Données extraites depuis MongoDB [{mode}] ({len(docs)} documents).")
        return pl.DataFrame(docs, infer_schema_length=None)
    except Exception:
        return None


def charger_depuis_csv() -> pl.DataFrame:
    """Charge uniquement les colonnes utiles depuis `data/listings_Paris.csv`."""
    chemin = DATA_DIR / "listings_Paris.csv"
    if not chemin.exists():
        raise FileNotFoundError(
            f"listings_Paris.csv introuvable dans {DATA_DIR}."
        )
    cols_csv = [c for c in COLONNES_UTILES if c != "ville"]
    df = pl.read_csv(
        chemin,
        columns=cols_csv,
        infer_schema_length=10_000,
    ).with_columns(pl.lit("Paris").alias("ville"))
    print(f"✓ Données chargées depuis {chemin.name} ({df.height} lignes).")
    return df


def preparer_dataframe(df: pl.DataFrame) -> pl.DataFrame:
    """Normalise les types et calcule le taux d'occupation mensuel estimé."""
    superhost_expr = (
        pl.col("host_is_superhost")
        .cast(pl.String)
        .str.to_lowercase()
        .is_in(["t", "true", "1"])
        .fill_null(False)
    )
    return df.with_columns(
        pl.col("availability_30").cast(pl.Float64, strict=False),
        pl.col("availability_365").cast(pl.Int64, strict=False),
        pl.col("number_of_reviews").cast(pl.Float64, strict=False),
        superhost_expr.alias("est_superhost"),
        ((30.0 - pl.col("availability_30").cast(pl.Float64, strict=False)) / 30.0 * 100.0)
        .alias("taux_reservation_mois_pct"),
    )


def executer_analyses(df: pl.DataFrame) -> None:
    """Calcule et affiche l'ensemble des indicateurs présentés aux slides 7–9."""
    total = df.height
    actifs = df.filter(pl.col("availability_365") > 0).height
    print(f"\n=== VOLUMÉTRIE PARIS ===\nTotal : {total} | Actifs (dispo > 0) : {actifs}")

    # 1. Taux de réservation moyen par mois par type de logement (Slide 8)
    par_type = (
        df.group_by("room_type")
        .agg(
            pl.len().alias("nb_annonces"),
            (pl.len() / total * 100.0).round(1).alias("part_pct"),
            pl.col("taux_reservation_mois_pct").mean().round(1).alias("taux_resa_moy_pct"),
        )
        .sort("nb_annonces", descending=True)
    )
    print("\n=== 1. TAUX DE RÉSERVATION MENSUEL PAR TYPE DE LOGEMENT ===")
    print(par_type)

    # 2. Médiane des avis globale (Slide 8)
    mediane_avis = df.select(pl.col("number_of_reviews").median()).item()
    moyenne_avis = df.select(pl.col("number_of_reviews").mean()).item()
    print(
        f"\n=== 2. ROTATION DES SÉJOURS (AVIS) ===\n"
        f"Médiane globale : {mediane_avis:.0f} avis | Moyenne brute : {moyenne_avis:.1f} avis"
    )

    # 3. Médiane des avis par catégorie d'hôte (Slide 8)
    par_statut = (
        df.group_by("est_superhost")
        .agg(
            pl.len().alias("nb_annonces"),
            pl.col("number_of_reviews").median().alias("mediane_avis"),
        )
        .sort("est_superhost", descending=True)
    )
    print("\n=== 3. MÉDIANE DES AVIS : SUPERHOST VS STANDARD ===")
    print(par_statut)

    # 4. Densité de logements par quartier (Slide 9)
    densite_quartiers = (
        df.group_by("neighbourhood_cleansed")
        .agg(
            pl.len().alias("nb_annonces"),
            (pl.len() / total * 100.0).round(1).alias("part_pct"),
        )
        .sort("nb_annonces", descending=True)
        .head(5)
    )
    print("\n=== 4. TOP 5 QUARTIERS PAR DENSITÉ DE LOGEMENTS ===")
    print(densite_quartiers)

    # 5. Quartiers avec le plus fort taux de réservation par mois (Slide 9)
    tension_quartiers = (
        df.group_by("neighbourhood_cleansed")
        .agg(
            pl.len().alias("nb_annonces"),
            pl.col("taux_reservation_mois_pct").mean().round(1).alias("taux_resa_moy_pct"),
        )
        .sort("taux_resa_moy_pct", descending=True)
        .head(5)
    )
    print("\n=== 5. TOP 5 QUARTIERS PAR TAUX DE RÉSERVATION MENSUEL ===")
    print(tension_quartiers)

    # Bonus Slide 7 : multipropriété & acteurs industriels
    df_hotes = df.drop_nulls("host_id")
    nb_hotes = df_hotes.select(pl.col("host_id").n_unique()).item()
    nb_superhotes = (
        df_hotes.filter(pl.col("est_superhost"))
        .select(pl.col("host_id").n_unique())
        .item()
    )
    top_gestionnaires = (
        df_hotes.group_by("host_id")
        .agg(
            pl.col("host_name").first().alias("host_name"),
            pl.len().alias("nb_biens"),
        )
        .filter(pl.col("nb_biens") > 100)
        .sort("nb_biens", descending=True)
    )
    print(
        f"\n=== 6. STRUCTURE DES HÔTES (SLIDE 7) ===\n"
        f"Hôtes distincts : {nb_hotes} | Superhôtes : {nb_superhotes} "
        f"({nb_superhotes / nb_hotes * 100:.1f} %) | Acteurs > 100 biens : {top_gestionnaires.height}"
    )
    print(top_gestionnaires.head(5))


def main() -> None:
    """Exécute le pipeline analytique PyMongo -> Polars (repli CSV si hors ligne)."""
    parser = argparse.ArgumentParser(description="Analyses Polars NosCités (Paris)")
    parser.add_argument(
        "--source",
        choices=["auto", "mongo", "csv"],
        default="auto",
        help="Source des données (auto = MongoDB puis CSV si indisponible).",
    )
    parser.add_argument(
        "--mode",
        choices=["SOLO", "REPLICASET"],
        default=DEFAULT_MODE if DEFAULT_MODE in URIS else "SOLO",
        help="Mode de connexion MongoDB (SOLO = 27017, REPLICASET = rs0).",
    )
    args = parser.parse_args()

    df_brut = None
    if args.source in ("auto", "mongo"):
        df_brut = charger_depuis_mongodb(args.mode)
        if df_brut is None and args.source == "mongo":
            raise RuntimeError(
                f"Impossible de lire noscites.logements depuis MongoDB [{args.mode}]."
            )

    if df_brut is None:
        if args.source == "auto":
            print("ℹ MongoDB indisponible ou vide -> bascule sur le CSV de data/.")
        df_brut = charger_depuis_csv()

    df = preparer_dataframe(df_brut)
    executer_analyses(df)


if __name__ == "__main__":
    main()

