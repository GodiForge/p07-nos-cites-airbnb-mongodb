"""Étape 3 (Partie 3 - Slides 12–13) : Initialisation du ReplicaSet `rs0`.

Déploie localement les 3 instances décrites dans la présentation :
- Paris (PRIMARY, port 27018, priorité 2) -> servers/serveur_paris_27018
- Lyon (SECONDARY, port 27019, priorité 1) -> servers/serveur_lyon_27019
- Arbitre neutre (ARBITER, port 30000, 0 Mo de données) -> servers/arbitre_site_neutre_30000
"""

import argparse
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path
from pymongo import MongoClient
from pymongo.errors import OperationFailure

ROOT_DIR = Path(__file__).resolve().parent
SERVERS_DIR = ROOT_DIR / "servers"
MONGOD_LOCAL = Path(r"C:\Appz\01_Data\MongoDB-windows\bin\mongod.exe")

NODES = [
    {
        "_id": 0,
        "name": "Paris_Primary",
        "port": 27018,
        "dir": SERVERS_DIR / "serveur_paris_27018",
        "priority": 2,
    },
    {
        "_id": 1,
        "name": "Lyon_Secondary",
        "port": 27019,
        "dir": SERVERS_DIR / "serveur_lyon_27019",
        "priority": 1,
    },
    {
        "_id": 2,
        "name": "Arbitre_Neutre",
        "port": 30000,
        "dir": SERVERS_DIR / "arbitre_site_neutre_30000",
        "arbiterOnly": True,
    },
]


def trouver_mongod() -> str:
    """Localise `mongod.exe` (`MONGODB_BIN_DIR`, version portable locale ou PATH)."""
    env_dir = os.getenv("MONGODB_BIN_DIR")
    if env_dir:
        candidat = Path(env_dir) / "mongod.exe"
        if candidat.exists():
            return str(candidat)
    if MONGOD_LOCAL.exists():
        return str(MONGOD_LOCAL)
    dans_path = shutil.which("mongod")
    if dans_path:
        return dans_path
    raise FileNotFoundError(
        f"Binaire mongod introuvable ({MONGOD_LOCAL}, MONGODB_BIN_DIR ou PATH)."
    )


def liberer_port(port: int) -> None:
    """Arrête proprement (ou force si bloqué) toute instance écoutant sur `port`."""
    try:
        MongoClient(
            f"mongodb://127.0.0.1:{port}/?directConnection=true",
            serverSelectionTimeoutMS=500,
        ).admin.command("shutdown", force=True)
        time.sleep(0.5)
    except Exception:
        pass

    if sys.platform != "win32":
        return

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


def attendre_port(port: int, timeout: int = 20) -> None:
    """Attend qu'une instance MongoDB réponde au ping sur `port`."""
    debut = time.time()
    while time.time() - debut < timeout:
        try:
            client = MongoClient(
                f"mongodb://127.0.0.1:{port}/?directConnection=true",
                serverSelectionTimeoutMS=1000,
            )
            client.admin.command("ping")
            return
        except Exception:
            time.sleep(0.5)
    raise TimeoutError(f"Le nœud sur le port {port} n'a pas répondu sous {timeout}s.")


def attendre_primaire(port: int, timeout: int = 20) -> None:
    """Attend la fin de l'élection du nœud `PRIMARY`."""
    debut = time.time()
    client = MongoClient(
        f"mongodb://127.0.0.1:{port}/?directConnection=true",
        serverSelectionTimeoutMS=2000,
    )
    while time.time() - debut < timeout:
        try:
            if client.admin.command("hello").get("isWritablePrimary"):
                return
        except Exception:
            pass
        time.sleep(0.5)
    raise TimeoutError(f"Aucun PRIMARY élu sur le port {port} sous {timeout}s.")


def main() -> None:
    """Démarre les 3 nœuds et initialise le ReplicaSet `rs0` (ou les arrête)."""
    parser = argparse.ArgumentParser(description="Initialisation du ReplicaSet rs0")
    parser.add_argument(
        "--stop",
        action="store_true",
        help="Arrête les 3 nœuds du ReplicaSet (ports 27018, 27019, 30000).",
    )
    if parser.parse_args().stop:
        for n in NODES:
            liberer_port(n["port"])
        print("✓ Instances du ReplicaSet arrêtées.")
        return

    mongod_bin = trouver_mongod()
    flags = subprocess.CREATE_NEW_PROCESS_GROUP if sys.platform == "win32" else 0

    print("--- 1. LIBÉRATION DES PORTS ET DÉMARRAGE DES SERVEURS ---")
    for n in NODES:
        liberer_port(n["port"])
        n["dir"].mkdir(parents=True, exist_ok=True)
        cmd = [
            mongod_bin,
            "--replSet",
            "rs0",
            "--port",
            str(n["port"]),
            "--dbpath",
            str(n["dir"]),
            "--bind_ip",
            "127.0.0.1",
        ]
        subprocess.Popen(
            cmd,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            creationflags=flags,
        )
        print(
            f"✓ Instance lancée : {n['name']} (Port {n['port']}, Dossier : {n['dir'].name})"
        )

    for n in NODES:
        attendre_port(n["port"])
    print("✓ Les 3 instances répondent.")

    print("\n--- 2. INITIALISATION DU QUORUM (replSetInitiate) ---")
    c_admin = MongoClient(
        "mongodb://127.0.0.1:27018/?directConnection=true",
        serverSelectionTimeoutMS=3000,
    )
    membres = []
    for n in NODES:
        membre = {"_id": n["_id"], "host": f"127.0.0.1:{n['port']}"}
        if n.get("arbiterOnly"):
            membre["arbiterOnly"] = True
        else:
            membre["priority"] = n["priority"]
        membres.append(membre)

    try:
        c_admin.admin.command("replSetInitiate", {"_id": "rs0", "members": membres})
        print("✓ Configuration du ReplicaSet 'rs0' acceptée.")
    except OperationFailure as e:
        if e.code == 23:  # AlreadyInitialized
            print("ℹ ReplicaSet 'rs0' déjà initialisé sur ces données.")
        else:
            raise

    attendre_primaire(27018)
    status = c_admin.admin.command("replSetGetStatus")

    print("\n" + "=" * 55)
    print(f"TOPOLOGIE VALIDÉE DU REPLICASET : {status.get('set')}")
    print("=" * 55)
    for m in status.get("members", []):
        port = m["name"].split(":")[-1]
        print(f" * Port {port} | Rôle : {m['stateStr']:<10} | Santé : {m['health']}")

    print(
        "\n-> Laisse les nœuds actifs et exécute maintenant : "
        "python 04_replicaset_test_replication_failover.py"
    )


if __name__ == "__main__":
    main()

