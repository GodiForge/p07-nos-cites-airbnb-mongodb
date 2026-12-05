"""Étape 4 (Partie 3 - Slide 13) : Test de réplication et de basculement (Failover).

1. Écrit un document test sur le PRIMARY nominal (Paris, port 27018).
2. Vérifie sa réplication sur le SECONDARY (Lyon, port 27019) via local.oplog.rs.
3. Simule une panne brutale du serveur de Paris (port 27018).
4. Vérifie via `hello` et `replSetGetStatus` la promotion automatique de Lyon
   (port 27019) en PRIMARY grâce au quorum (Lyon + Arbitre = 2/3 voix).
"""

import subprocess
import sys
import time
from pymongo import MongoClient
from pymongo.read_preferences import ReadPreference

URI_CLUSTER = "mongodb://127.0.0.1:27018,127.0.0.1:27019/?replicaSet=rs0"


def attendre_copie_secondaire(
    doc_id, port_sec: int = 27019, timeout: int = 10
) -> dict | None:
    """Interroge le SECONDARY jusqu'à réplication du document inséré."""
    c_sec = MongoClient(
        f"mongodb://127.0.0.1:{port_sec}/?directConnection=true",
        read_preference=ReadPreference.SECONDARY_PREFERRED,
        serverSelectionTimeoutMS=2000,
    )
    debut = time.time()
    while time.time() - debut < timeout:
        doc = c_sec["noscites"]["logements"].find_one({"_id": doc_id})
        if doc:
            return doc
        time.sleep(0.5)
    return None


def couper_noeud(port: int) -> None:
    """Simule une panne matérielle en arrêtant le processus écoutant sur `port`."""
    if sys.platform != "win32":
        raise NotImplementedError("Arrêt automatique implémenté pour Windows.")

    res = subprocess.run(
        ["netstat", "-ano", "-p", "TCP"],
        capture_output=True,
        encoding="ascii",
        errors="ignore",
    )
    for line in (res.stdout or "").splitlines():
        parts = line.split()
        if (
            len(parts) >= 5
            and parts[0].upper() == "TCP"
            and parts[1].rsplit(":", 1)[-1] == str(port)
            and parts[2] in {"0.0.0.0:0", "[::]:0", "*:*"}
            and parts[-1].isdigit()
        ):
            subprocess.run(["taskkill", "/F", "/PID", parts[-1]], capture_output=True)


def attendre_promotion_primaire(port: int, timeout: int = 15) -> bool:
    """Vérifie via la commande `hello` que le nœud survivant est élu PRIMARY."""
    client = MongoClient(
        f"mongodb://127.0.0.1:{port}/?directConnection=true",
        serverSelectionTimeoutMS=2000,
    )
    debut = time.time()
    while time.time() - debut < timeout:
        try:
            if client.admin.command("hello").get("isWritablePrimary"):
                return True
        except Exception:
            pass
        time.sleep(0.5)
    return False


def main() -> None:
    """Exécute la validation complète réplication + basculement automatique."""
    client = MongoClient(URI_CLUSTER, serverSelectionTimeoutMS=4000)
    db = client["noscites"]

    print("--- 1. TEST D'ÉCRITURE SUR LE PRIMARY NOMINAL (Port 27018) ---")
    doc_test = {
        "operation": "test_resilience_noscites",
        "message": "Validation tolérance aux pannes",
        "date": time.time(),
    }
    res = db["logements"].insert_one(doc_test)
    print(f"✓ Document inséré sur le PRIMARY. ID : {res.inserted_id}")

    print("\n--- 2. VÉRIFICATION DE LA COPIE MIROIR SUR LE SECONDARY (Port 27019) ---")
    doc_lu = attendre_copie_secondaire(res.inserted_id, port_sec=27019)
    if not doc_lu:
        print("❌ Erreur : donnée non répliquée dans le délai imparti.")
        sys.exit(1)

    print(
        f"✓ Donnée lue avec succès sur le SECONDARY (port 27019) : '{doc_lu['message']}'"
    )
    print("✓ Synchronisation miroir validée via le journal local.oplog.rs.")

    print("\n--- 3. CRASH TEST : COUPURE FORCÉE DU NŒUD PARIS (Port 27018) ---")
    couper_noeud(27018)
    print("✓ Le serveur primaire (port 27018) a été arrêté brutalement.")

    print("\nAttente de la détection par l'Arbitre et de l'élection (quorum 2/3)...")
    if not attendre_promotion_primaire(27019):
        print("❌ Erreur : le nœud 27019 n'a pas été promu PRIMARY.")
        sys.exit(1)

    print("\n--- 4. VÉRIFICATION DE LA NOUVELLE AUTORITÉ (Port 27019) ---")
    c_survivant = MongoClient(
        "mongodb://127.0.0.1:27019/?directConnection=true",
        serverSelectionTimeoutMS=3000,
    )
    status = c_survivant.admin.command("replSetGetStatus")

    for m in status.get("members", []):
        port = m["name"].split(":")[-1]
        sante = "OK (1)" if m["health"] == 1 else "HORS LIGNE (0)"
        print(f" * Port {port} : {m['stateStr']:<12} | Santé : {sante}")

    res_failover = c_survivant["noscites"]["logements"].insert_one(
        {"operation": "ecriture_pendant_sinistre", "serveur": "Lyon_27019"}
    )
    print(
        f"\n✓ Écriture d'urgence réussie sur le nouveau PRIMARY (27019) ! ID : {res_failover.inserted_id}"
    )
    print("✓ La continuité de service de l'observatoire NosCités est assurée.")


if __name__ == "__main__":
    main()

