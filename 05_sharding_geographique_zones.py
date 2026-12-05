"""Étape 5 (Partie 3 - Slides 14–16) : Sharding géographique par zone.

Déploie et configure un cluster fragmenté (Sharded Cluster) local :
- Config Server (`cfgRS`, port 27019)
- Shard 1 Paris (`shParis`, port 27031) -> Tag `ZONE_PARIS`
- Shard 2 Lyon (`shLyon`, port 27032) -> Tag `ZONE_LYON`
- Routeur unique `mongos` (port standard 27017)

La clé de shard composite `{"ville": 1, "_id": 1}` route les requêtes locales
vers Paris ou Lyon sans diffusion générale (scatter-gather) tout en évitant les
jumbo chunks.
"""

import argparse
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path
from bson.max_key import MaxKey
from bson.min_key import MinKey
from pymongo import MongoClient
from pymongo.errors import OperationFailure

ROOT_DIR = Path(__file__).resolve().parent
SERVERS_SHARDING = ROOT_DIR / "servers" / "sharding"
BIN_LOCAL = Path(r"C:\Appz\01_Data\MongoDB-windows\bin")

PORTS_SHARDING = [27019, 27031, 27032, 27017]


def trouver_binaire(nom: str) -> str:
    """Localise un binaire MongoDB (`MONGODB_BIN_DIR`, portable locale ou PATH)."""
    env_dir = os.getenv("MONGODB_BIN_DIR")
    if env_dir:
        candidat = Path(env_dir) / f"{nom}.exe"
        if candidat.exists():
            return str(candidat)
    local_exe = BIN_LOCAL / f"{nom}.exe"
    if local_exe.exists():
        return str(local_exe)
    dans_path = shutil.which(nom)
    if dans_path:
        return dans_path
    raise FileNotFoundError(
        f"Binaire '{nom}' introuvable ({local_exe}, MONGODB_BIN_DIR ou PATH)."
    )


def liberer_ports() -> None:
    """Arrête proprement (ou force si bloqué) les instances du cluster de sharding."""
    for port in PORTS_SHARDING:
        try:
            MongoClient(
                f"mongodb://127.0.0.1:{port}/?directConnection=true",
                serverSelectionTimeoutMS=500,
            ).admin.command("shutdown", force=True)
            time.sleep(0.3)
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
    ports_str = {str(p) for p in PORTS_SHARDING}
    for line in (res.stdout or "").splitlines():
        parts = line.split()
        if (
            len(parts) >= 5
            and parts[0].upper() == "TCP"
            and parts[1].rsplit(":", 1)[-1] in ports_str
            and parts[2] in {"0.0.0.0:0", "[::]:0", "*:*"}
            and parts[-1].isdigit()
        ):
            subprocess.run(["taskkill", "/F", "/PID", parts[-1]], capture_output=True)


def demarrer_processus(cmd: list[str]) -> subprocess.Popen:
    """Lance un démon MongoDB en arrière-plan."""
    flags = subprocess.CREATE_NEW_PROCESS_GROUP if sys.platform == "win32" else 0
    return subprocess.Popen(
        cmd,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        creationflags=flags,
    )


def attendre_port(port: int, timeout: int = 20) -> None:
    """Attend que l'instance réponde au ping sur `port`."""
    debut = time.time()
    while time.time() - debut < timeout:
        try:
            MongoClient(
                f"mongodb://127.0.0.1:{port}/?directConnection=true",
                serverSelectionTimeoutMS=1000,
            ).admin.command("ping")
            return
        except Exception:
            time.sleep(0.5)
    raise TimeoutError(f"Le port {port} ne répond pas sous {timeout}s.")


def init_replicaset_si_besoin(port: int, config: dict) -> None:
    """Initialise un ReplicaSet à un nœud et attend l'élection PRIMARY."""
    client = MongoClient(
        f"mongodb://127.0.0.1:{port}/?directConnection=true",
        serverSelectionTimeoutMS=3000,
    )
    try:
        client.admin.command("replSetInitiate", config)
    except OperationFailure as e:
        if e.code != 23:  # AlreadyInitialized
            raise

    debut = time.time()
    while time.time() - debut < 20:
        if client.admin.command("hello").get("isWritablePrimary"):
            return
        time.sleep(0.5)
    raise TimeoutError(f"ReplicaSet sur port {port} non élu PRIMARY.")


def main() -> None:
    """Déploie le Config Server, les 2 Shards, le routeur mongos et les zones."""
    parser = argparse.ArgumentParser(description="Cluster Sharding géographique NosCités")
    parser.add_argument(
        "--stop",
        action="store_true",
        help="Arrête le routeur mongos, le Config Server et les 2 shards.",
    )
    if parser.parse_args().stop:
        liberer_ports()
        print("✓ Cluster de sharding arrêté.")
        return

    mongod_bin = trouver_binaire("mongod")
    mongos_bin = trouver_binaire("mongos")

    print("--- 1. DÉPLOIEMENT DU CLUSTER DE SHARDING ---")
    liberer_ports()

    instances = [
        ("cfgRS", 27019, SERVERS_SHARDING / "config", ["--configsvr"]),
        ("shParis", 27031, SERVERS_SHARDING / "sh_paris", ["--shardsvr"]),
        ("shLyon", 27032, SERVERS_SHARDING / "sh_lyon", ["--shardsvr"]),
    ]

    for rs_name, port, dossier, extra_args in instances:
        dossier.mkdir(parents=True, exist_ok=True)
        demarrer_processus(
            [
                mongod_bin,
                *extra_args,
                "--replSet",
                rs_name,
                "--port",
                str(port),
                "--dbpath",
                str(dossier),
                "--bind_ip",
                "127.0.0.1",
            ]
        )
        attendre_port(port)

    init_replicaset_si_besoin(
        27019,
        {
            "_id": "cfgRS",
            "configsvr": True,
            "members": [{"_id": 0, "host": "127.0.0.1:27019"}],
        },
    )
    init_replicaset_si_besoin(
        27031,
        {"_id": "shParis", "members": [{"_id": 0, "host": "127.0.0.1:27031"}]},
    )
    init_replicaset_si_besoin(
        27032,
        {"_id": "shLyon", "members": [{"_id": 0, "host": "127.0.0.1:27032"}]},
    )
    print("✓ Config Server (27019) et Shards Paris (27031) / Lyon (27032) actifs.")

    print("Démarrage du routeur mongos sur le port 27017...")
    demarrer_processus(
        [
            mongos_bin,
            "--configdb",
            "cfgRS/127.0.0.1:27019",
            "--port",
            "27017",
            "--bind_ip",
            "127.0.0.1",
        ]
    )
    attendre_port(27017)

    print("\n--- 2. STRATÉGIE DE DISTRIBUTION GÉOGRAPHIQUE PAR ZONE ---")
    c_mongos = MongoClient("mongodb://127.0.0.1:27017/", serverSelectionTimeoutMS=5000)
    admin = c_mongos.admin

    shards_existants = {s["_id"] for s in c_mongos["config"]["shards"].find({}, {"_id": 1})}
    for shard_id, host in [
        ("shParis", "shParis/127.0.0.1:27031"),
        ("shLyon", "shLyon/127.0.0.1:27032"),
    ]:
        if shard_id not in shards_existants:
            admin.command("addShard", host)
    print("✓ Shards déclarés au routeur mongos.")

    try:
        admin.command("enableSharding", "noscites")
    except OperationFailure as e:
        if e.code != 23:
            raise

    # Commandes natives MongoDB équivalentes à sh.addShardTag() / sh.addTagRange()
    admin.command("addShardToZone", "shParis", zone="ZONE_PARIS")
    admin.command("addShardToZone", "shLyon", zone="ZONE_LYON")
    print("✓ Zones géographiques affectées : ZONE_PARIS et ZONE_LYON.")

    db_noscites = c_mongos["noscites"]
    db_noscites["logements"].create_index([("ville", 1), ("_id", 1)])
    try:
        admin.command(
            "shardCollection", "noscites.logements", key={"ville": 1, "_id": 1}
        )
    except OperationFailure as e:
        if e.code != 20:  # Already sharded
            raise

    # Bornes MinKey/MaxKey : couvrent tous les _id (ObjectId, int, str) d'une ville donnée.
    admin.command(
        "updateZoneKeyRange",
        "noscites.logements",
        min={"ville": "Paris", "_id": MinKey()},
        max={"ville": "Paris", "_id": MaxKey()},
        zone="ZONE_PARIS",
    )
    admin.command(
        "updateZoneKeyRange",
        "noscites.logements",
        min={"ville": "Lyon", "_id": MinKey()},
        max={"ville": "Lyon", "_id": MaxKey()},
        zone="ZONE_LYON",
    )
    print("✓ Règles de routage par zone géographique enregistrées.")

    print("\n" + "=" * 55)
    print("BILAN DU SHARDING (ROUTAGE GÉOGRAPHIQUE ACTIF)")
    print("=" * 55)
    print(
        "• Point d'entrée BI & Python : 127.0.0.1:27017 (mongos)\n"
        "• Données 'Paris' routées vers : shParis (port 27031, ZONE_PARIS)\n"
        "• Données 'Lyon'  routées vers : shLyon  (port 27032, ZONE_LYON)\n"
        "• Clé de shard composite       : {'ville': 1, '_id': 1}"
    )


if __name__ == "__main__":
    main()

