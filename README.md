# NosCités — Conception, Analyse et Architecture NoSQL Hautement Disponible (MongoDB)

> **Projet Data Engineer :** Restauration d'urgence, analyse statistique (**mongosh**, **PyMongo**, **Polars**, **Power BI**) et refonte d'infrastructure **on-premise** (**ReplicaSet** & **Sharding géographique**) pour l'observatoire citoyen **NosCités** (Paris & Lyon — effet Jeux Olympiques 2024).  
> **Auteur :** Mikael Godinho

---

## Table des matières

1. [Contexte, Crise & Enjeux Métier](#1-contexte-crise--enjeux-métier)
2. [Pourquoi MongoDB (NoSQL) face au SQL ?](#2-pourquoi-mongodb-nosql-face-au-sql-)
3. [Partie 1 — Restauration, Intégrité & Modèle Document (Paris)](#3-partie-1--restauration-intégrité--modèle-document-paris)
4. [Partie 2 — Analyse du Parc Parisien (mongosh, Polars & Power BI)](#4-partie-2--analyse-du-parc-parisien-mongosh-polars--power-bi)
5. [Partie 3 — Architecture Distribuée On-Premise (Mutualisation, ReplicaSet & Sharding)](#5-partie-3--architecture-distribuée-on-premise-mutualisation-replicaset--sharding)
6. [Bilan & Perspectives d'Évolution](#6-bilan--perspectives-dévolution)
7. [Structure du Dépôt](#7-structure-du-dépôt)
8. [Guide Complet pas-à-pas (Commandes de A à Z)](#8-guide-complet-pas-à-pas-commandes-de-a-à-z)

---

## 1. Contexte, Crise & Enjeux Métier

### L'association NosCités
**NosCités** est un observatoire citoyen indépendant qui suit les plateformes de location courte durée (type Airbnb) à **Paris** et **Lyon** afin de mesurer leur impact sur l'offre de logements résidentiels et d'éclairer le débat public.

### Contrainte d'infrastructure : 100 % On-Premise
Pour garantir l'indépendance et la confidentialité de ses données, l'association refuse tout hébergement sur le cloud public et exploite ses propres serveurs physiques internes répartis entre les bureaux de **Paris** et de **Lyon**.

### L'incident critique & l'urgence Jeux Olympiques 2024
- **Crash total du serveur de production parisien :** défaut de configuration antérieure et suspicion d'attaque sur une instance isolée, sans aucune réplication ni plan de secours.
- **Urgence métier :** restaurer immédiatement les données de l'été 2024 afin de produire un rapport d'évaluation de l'effet **« Jeux Olympiques 2024 »** à destination des pouvoirs publics.
- **Refonte pérenne :** concevoir une architecture multi-sites tolérante aux pannes et performante localement pour éviter toute nouvelle paralysie.

---

## 2. Pourquoi MongoDB (NoSQL) face au SQL ?

| Axe d'analyse | Limites d'une base SQL traditionnelle | Bénéfices de MongoDB (BSON / JSON) |
| :--- | :--- | :--- |
| **Structure des annonces** | **75 colonnes hétérogènes** : champs optionnels générant des masses de valeurs `NULL`. | **Schéma flexible** : chaque annonce ne stocke que ses attributs pertinents. |
| **Données imbriquées** | Les listes comme `amenities` (`["Wifi", "Kitchen", "Heating"]`) imposent plusieurs tables et des jointures coûteuses. | **Tableaux et objets natifs** : 1 document JSON = 1 logement complet, lecture directe sans jointure. |
| **Évolution multi-villes** | Modification de schéma rigide (`ALTER TABLE`) et risque de régression. | Ajout immédiat du champ discriminant `ville: "Paris" \| "Lyon"` sur la collection unique. |

---

## 3. Partie 1 — Restauration, Intégrité & Modèle Document (Paris)

### Contrôles à l'ingestion (`noscites.logements`)
- **Volume importé (Paris) :** `95 885` documents validés en base (concordance exacte à 100 % avec le CSV brut).
- **Périmètre d'activité :** `76 747` logements actifs disposant d'une disponibilité annuelle non nulle (`availability_365 > 0`).

### Cartographie des types BSON observés
Extrait représentatif d'un document (`id: 80260`, *"Nice studio in Jourdain's village"*) :

| Champ | Type BSON | Usage analytique |
| :--- | :--- | :--- |
| `_id` | `ObjectId` | Clé primaire unique d'indexation interne |
| `id`, `host_id` | `Int64` / `Int32` | Identifiants numériques uniques (logement & propriétaire) |
| `name`, `room_type`, `neighbourhood_cleansed` | `String` | Segmentation territoriale et typologique |
| `latitude`, `longitude` | `Double` | Positionnement géospatial |
| `price`, `availability_30`, `availability_365` | `Int32` / `Double` | Métriques financières et calcul de tension locative |
| `instant_bookable`, `host_is_superhost` | `Boolean` / `String` | Flexibilité de réservation et statut de qualité |
| `amenities` | `Array` | Liste dénormalisée d'équipements sans table de liaison |

---

## 4. Partie 2 — Analyse du Parc Parisien (`mongosh`, Polars & Power BI)

### Architecture analytique : séparation MongoDB / Polars
Le calcul de médianes exactes sur près de `96 000` documents par pipeline d'agrégation sollicite fortement la mémoire du serveur de base de données. L'architecture sépare donc le stockage du calcul statistique via une projection ciblée **PyMongo** :

```mermaid
flowchart LR
    DB["MongoDB (noscites.logements)<br/>95 885 documents × 75 colonnes"]
    PYM["PyMongo — Passerelle ciblée<br/>Projection sur les 10 colonnes utiles<br/>(Volume réseau transféré ÷ 7)"]
    POL["Polars — Moteur analytique Python<br/>Médianes, agrégations & classements en RAM<br/>(Zéro saturation du serveur BDD)"]
    RES["Indicateurs clés & Rapport JO 2024"]

    DB --> PYM --> POL --> RES
```

### Enseignements clés sur le marché parisien

#### A. Disparition des logements résidentiels (offre para-hôtelière)
- **Type de logement :** `89,4 %` (`85 733`) sont des **logements entiers** (*Entire home/apt*), contre `9,4 %` (`8 975`) de chambres privées, `0,8 %` (`776`) de chambres d'hôtel et `0,4 %` (`401`) de chambres partagées.
- **Mode de réservation :** `23,0 %` (`22 094` annonces) activent la **réservation instantanée**, levier d'automatisation pour maximiser le taux de remplissage pendant les JO.
- **Biens à rotation extrême (proxy par nombre d'avis) :**
  1. *Sweet & cosy room next to Canal Saint Martin* (`3 067` avis)
  2. *Double/Twin Room, close to Opera and the Louvre* (`2 620` avis)
  3. *Bed in Dorm of 8 Beds "The Big One" in Paris* (`2 294` avis)

#### B. Professionnalisation & concentration des hôtes
- **Multipropriété :** `71 979` hôtes distincts gèrent `95 885` annonces (moyenne de `1,33` bien par profil, soit près de `24 000` biens d'écart).
- **Gestion industrielle :** `24` acteurs gèrent plus de `100` logements chacun (dont *Blueground* : `730`, *Veeve* : `497`, *Pierre De WeHost* : `426`, *Sébastien* : `307`, *Cédric De ClickYourFlat* : `274`).
- **Label Superhôte :** `10 027` Superhôtes (`13,9 %` des hôtes) pour `14 776` annonces.

#### C. Activité mensuelle & médianes (Polars)
Le taux de réservation mensuel estimé est calculé par `(30 - availability_30) / 30` :

| Type de logement | Annonces | Part | Taux de réservation / mois |
| :--- | :---: | :---: | :---: |
| **Entire home/apt** | `85 733` | `89,4 %` | **`71,3 %`** |
| **Private room** | `8 975` | `9,4 %` | **`70,3 %`** |
| **Shared room** | `401` | `0,4 %` | **`60,7 %`** |
| **Hotel room** | `776` | `0,8 %` | **`53,5 %`** |

- **Médiane globale des avis :** **`3` avis** (50 % du parc parisien a 3 avis ou moins ; la moyenne est tirée vers le haut par les très gros biens).
- **Superhost vs Hôte Standard :** médiane de **`24` avis** pour un bien *Superhost* contre **`2` avis** pour un hôte standard — soit une activité **`12×` supérieure**.

#### D. Géographie & surchauffe du nord-est parisien (JO 2024)

| Top 5 — Densité de stock | Annonces (Part) | Top 5 — Taux de réservation mensuel | Tension (Biens) |
| :--- | :---: | :--- | :---: |
| 1. **Buttes-Montmartre (18ᵉ)** | `10 555` (`11,0 %`) | 1. **Ménilmontant (20ᵉ)** | **`75,4 %`** (`5 271`) |
| 2. **Popincourt (11ᵉ)** | `8 430` (`8,8 %`) | 2. **Entrepôt (10ᵉ)** | **`74,8 %`** (`6 558`) |
| 3. **Vaugirard (15ᵉ)** | `7 802` (`8,1 %`) | 3. **Popincourt (11ᵉ)** | **`74,8 %`** (`8 430`) |
| 4. **Batignolles-Monceau (17ᵉ)** | `6 857` (`7,2 %`) | 4. **Buttes-Chaumont (19ᵉ)** | **`74,1 %`** (`5 465`) |
| 5. **Entrepôt (10ᵉ)** | `6 558` (`6,8 %`) | 5. **Panthéon (5ᵉ)** | **`73,1 %`** (`3 010`) |

### Restitution décisionnelle : Power BI Desktop (`NosCités.pbix`)
- **Connexion directe :** script Python (`pymongo` + `pandas`) embarqué dans Power Query avec projection stricte des colonnes utiles.
- **Résilience intégrée :** paramètre `Mode = "SOLO"` (`mongodb://127.0.0.1:27017/`) ou `Mode = "REPLICASET"` (`mongodb://127.0.0.1:27018,127.0.0.1:27019/?replicaSet=rs0`) permettant de basculer sans réécrire les rapports.

---

## 5. Partie 3 — Architecture Distribuée On-Premise (Mutualisation, ReplicaSet & Sharding)

### Étape 3.1 — Mutualisation Paris & Lyon dans une collection unique
Plutôt que de dupliquer les pipelines Python et les tableaux de bord Power BI, les données de Paris et Lyon sont fusionnées dans `noscites.logements` avec ajout du champ pivot `ville` :

```mermaid
flowchart LR
    P["data/listings_Paris.csv<br/>95 885 biens"] -->|"ville: Paris"| S["02_mutualisation_import_paris_lyon.py<br/>Insertion par lots (10 000)"]
    L["data/listings_Lyon.csv<br/>9 973 biens"] -->|"ville: Lyon"| S
    S --> COL["Collection unique : noscites.logements<br/>105 858 documents"]
    COL --> PBI["Power BI Desktop<br/>Filtrage en 1 clic"]
    COL --> SHD["Clé de Sharding<br/>Partitionnement régional"]
```

---

### Étape 3.2 — Haute Disponibilité : ReplicaSet `rs0` & Quorum Impair

```mermaid
flowchart TD
    PRI["PRIMARY : PARIS<br/>Port 27018 (priorité 2)<br/>Écritures & Lectures"]
    SEC["SECONDARY : LYON<br/>Port 27019 (priorité 1)<br/>Copie miroir (local.oplog.rs)"]
    ARB["ARBITRE : SITE NEUTRE<br/>Port 30000 (arbiterOnly: true)<br/>Vote d'élection seul (0 Mo)"]

    PRI -->|"Réplication asynchrone"| SEC
    PRI <-->|"Heartbeat"| SEC
    PRI <-->|"Heartbeat & Vote"| ARB
    SEC <-->|"Heartbeat & Vote"| ARB
```

#### Processus de Réplication & Tolérance aux Pannes
| Phase | Action technique réalisée | Justification technique | Bénéfice métier (NosCités) |
| :--- | :--- | :--- | :--- |
| **1. Architecture & Topologie** | Déploiement de 3 instances locales : Paris (`27018`), Lyon (`27019`) et Arbitre neutre (`30000`). | Respect du quorum impair strict (`> 50 %` des voix). Évite le *split-brain*. | Protection matérielle entre les 2 bureaux régionaux sans coût d'un 3ᵉ serveur de stockage. |
| **2. Rôle de l'Arbitre** | Membre `arbiterOnly: true` sur `127.0.0.1:30000` avec `--dbpath` isolé. | Possède une voix délibérative au vote mais **0 Mo** de documents métier. | Économie budgétaire tout en garantissant le consensus démocratique d'élection. |
| **3. Synchronisation** | Écriture sur le Primaire répliquée en continu via `local.oplog.rs`. | Le réplica de Lyon rejoue de manière asynchrone chaque opération validée à Paris. | Sauvegarde miroir temps réel des `105 858` annonces, zéro perte de données. |
| **4. Basculement (Failover)** | Coupure de Paris (`27018`) et vérification via `hello` / `replSetGetStatus`. | Lyon + Arbitre = `2 voix / 3` (`66,7 %`) : promotion immédiate de Lyon en `PRIMARY` (`< 3 s`). | Continuité de service absolue pour l'observatoire. |

#### Séquence de basculement automatique (Failover)

```mermaid
sequenceDiagram
    participant App as Client / Power BI (URI ReplicaSet)
    participant Paris as Paris PRIMARY (27018)
    participant Lyon as Lyon SECONDARY (27019)
    participant Arb as Arbitre Neutre (30000)

    App->>Paris: Écriture / Lecture nominale
    Paris-->>Lyon: Réplication via local.oplog.rs
    Note over Paris: Coupure matérielle / arrêt du processus (27018)
    Arb--xParis: Échec du heartbeat
    Lyon->>Arb: Déclenchement élection (Quorum 2/3)
    Arb-->>Lyon: Accord de vote (Majorité 66,7 %)
    Note over Lyon: Lyon promu PRIMARY en moins de 3 s
    App->>Lyon: Reprise transparente des écritures & lectures
```

---

### Étape 3.3 — Distribution : Sharding Géographique par Zone

#### Topologie implémentée par le script `05_sharding_geographique_zones.py`

```mermaid
flowchart TD
    CLI["Clients & Outils<br/>Power BI Desktop & Python / Polars"]
    MONGOS["Routeur unique mongos (Port 27017)<br/>Aiguillage ciblé en mémoire (0 Mo de données)"]
    CFG["Config Server cfgRS (Port 27019)<br/>Annuaire des chunks & métadonnées"]
    SHP["Shard 1 : Paris (shParis — Port 27031)<br/>Tag ZONE_PARIS — 95 885 biens"]
    SHL["Shard 2 : Lyon (shLyon — Port 27032)<br/>Tag ZONE_LYON — 9 973 biens"]

    CLI -->|"Connexion unique"| MONGOS
    MONGOS <-->|"Consultation table ville"| CFG
    MONGOS -->|"Route Zone Paris"| SHP
    MONGOS -->|"Route Zone Lyon"| SHL
```

| Composant | Action technique | Justification technique | Bénéfice métier (NosCités) |
| :--- | :--- | :--- | :--- |
| **1. Clé de Shard** | Clé composite `{"ville": 1, "_id": 1}` | Le préfixe `ville` partitionne par métropole ; le suffixe unique `_id` évite les *jumbo chunks*. | Les requêtes locales ciblent le serveur régional sans solliciter le réseau distant. |
| **2. Zones & Tags** | `addShardToZone` + `updateZoneKeyRange` (`MinKey` → `MaxKey`) | Affecte `ville: "Paris"` à `shParis` (`ZONE_PARIS`) et `ville: "Lyon"` à `shLyon` (`ZONE_LYON`). | Souveraineté régionale : chaque équipe héberge et interroge ses données sur place. |
| **3. Config Servers** | ReplicaSet dédié (`cfgRS`, port `27019`) | Garantit la cohérence et l'annuaire de routage des *chunks*. | Intégrité globale de la topologie du cluster. |
| **4. Routeur `mongos`** | Point d'entrée unique sur le port `27017` | Consulte les Config Servers et route sans *scatter-gather*. | Transparence totale pour Power BI et les analystes. |

---

### Architecture Cible Optimisée (Production Multi-Sites : Sharding + PRA Croisé)

En production (présentée en soutenance), chaque Shard régional est lui-même un ReplicaSet répliqué sur l'autre datacenter avec un arbitre en site neutre :

```mermaid
flowchart TD
    subgraph APP["Couche Applicative & Décisionnelle"]
        direction LR
        PY["Python & Polars<br/>(Calculs statistiques)"]
        PBI["Power BI Desktop<br/>(Rapports & Visualisation)"]
    end

    MONGOS["Routeur unique mongos (Port 27017)<br/>Porte d'entrée unique : aiguillage selon la ville"]
    CFG["Config Server (Port 27019)<br/>Carnet d'adresses des serveurs (Data : 0 Mo)"]

    subgraph INFRA["Infrastructure On-Premise Multi-Sites"]
        direction LR
        subgraph DC_PARIS["Datacenter Paris (Zone Paris)"]
            direction TB
            P_PRIM["Shard 1 : Principal Paris (27018)<br/>95 885 logements — R/W local"]
            P_SEC["Shard 2 : Copie Secours Lyon (27042)<br/>Sauvegarde miroir"]
        end

        subgraph SITE_NEUTRE["Site Neutre (Quorum)"]
            direction TB
            ARB_P["Arbitre Paris (Port 30000)<br/>0 Mo — Vote d'élection"]
            ARB_L["Arbitre Lyon (Port 30001)<br/>0 Mo — Vote d'élection"]
        end

        subgraph DC_LYON["Datacenter Lyon (Zone Lyon)"]
            direction TB
            L_PRIM["Shard 2 : Principal Lyon (27032)<br/>9 973 logements — R/W local"]
            L_SEC["Shard 1 : Copie Secours Paris (27028)<br/>Sauvegarde miroir"]
        end
    end

    PY --> MONGOS
    PBI --> MONGOS
    MONGOS <--> CFG
    MONGOS -->|"Requêtes Paris direct"| P_PRIM
    MONGOS -->|"Requêtes Lyon direct"| L_PRIM

    P_PRIM -.->|"Sauvegarde croisée"| L_SEC
    L_PRIM -.->|"Sauvegarde croisée"| P_SEC
    P_PRIM ---|"Vote"| ARB_P
    L_PRIM ---|"Vote"| ARB_L
```

---

## 6. Bilan & Perspectives d'Évolution

### Acquis du projet
- **`105 858` logements sauvés et unifiés :** zéro perte de données entre Paris et Lyon.
- **Décisionnel opérationnel :** dashboard Power BI interactif (`NosCités.pbix`) et analyses rapides en mémoire avec `Polars`.
- **Tolérance aux pannes absolue :** basculement automatique du ReplicaSet en `< 3 s` sans coupure de service.
- **Souveraineté On-Premise :** chaque ville écrit et lit sur ses disques locaux grâce au Sharding par zone.

### Perspectives d'évolution
- **Automatisation ETL :** orchestration planifiée des imports périodiques.
- **Extension nationale :** intégration de nouvelles villes (Marseille, Bordeaux, Nice...) par simple ajout de shards et de zones.
- **Supervision continue :** alertes proactives sur la latence de réplication (`oplog` lag) et l'état des nœuds.

---

## 7. Structure du Dépôt

```text
p07-nos-cites-airbnb-mongodb/
├── 01_analyse_polars_paris.py                  # Partie 2 : PyMongo (10 colonnes) + Polars (KPIs Paris)
├── 02_mutualisation_import_paris_lyon.py       # Partie 3.1 : Import unifié Paris + Lyon (105 858 docs)
├── 03_replicaset_initialisation_quorum.py      # Partie 3.2 : Démarrage & init ReplicaSet rs0 (27018/27019/30000)
├── 04_replicaset_test_replication_failover.py  # Partie 3.2 : Validation oplog.rs & crash test failover
├── 05_sharding_geographique_zones.py           # Partie 3.3 : Cluster sharded (mongos 27017, ZONE_PARIS/LYON)
├── NosCités.pbix                               # Dashboard Power BI connecté via Python (SOLO / REPLICASET)
├── README.md                                   # Documentation complète du projet
├── .gitignore                                  # Exclut docs/, servers/, data/*.csv, .venv/, logs
├── data/                                       # CSV sources à placer localement (ignorés par Git)
│   ├── listings_Paris.csv                      # Export brut Paris (95 885 annonces)
│   └── listings_Lyon.csv                       # Export brut Lyon (9 973 annonces)
└── servers/                                    # Instances & journaux MongoDB locaux (ignorés par Git)
    ├── serveur_paris_27018/                    # Données nœud Paris (PRIMARY, port 27018)
    ├── serveur_lyon_27019/                     # Données nœud Lyon (SECONDARY, port 27019)
    └── arbitre_site_neutre_30000/              # Données Arbitre (ARBITER, port 30000)
```

---

## 8. Guide Complet pas-à-pas (Commandes de A à Z)

### A. Prérequis & Installation de l'environnement

- **Python 3.11+**
- **MongoDB Community Server** (`mongod`, `mongos`), **MongoDB Shell** (`mongosh`) et **Database Tools** (`mongoimport`) :
  - **Installation normale :** installez MongoDB Community Server (MSI) + Database Tools + `mongosh` et assurez-vous que leur dossier `bin` est présent dans le `PATH` système.
  - **Version portable (ZIP, utilisée ici) :** si MongoDB n'est pas installé sur votre poste, téléchargez la **version portable (ZIP)** de MongoDB Community Server (ainsi que `mongosh` et *Database Tools*) sur le site officiel de MongoDB et extrayez-la dans un dossier dédié (ici : `C:\Appz\01_Data\MongoDB-windows\bin`). Les scripts `03_` et `05_` détectent automatiquement `C:\Appz\01_Data\MongoDB-windows\bin`, la variable d'environnement `MONGODB_BIN_DIR` ou le `PATH` système.

```bash
# 1. Cloner le dépôt et entrer dans le dossier
git clone <url-du-repo>
cd p07-nos-cites-airbnb-mongodb

# 2. Créer l'environnement virtuel et installer les dépendances Python
python -m venv .venv
.venv\Scripts\python -m pip install pymongo pandas polars
```

*(Sous Linux/macOS, utilisez `.venv/bin/python` ; sinon activez d'abord `.venv` avec `.venv\Scripts\activate` sous Windows ou `source .venv/bin/activate` sous Linux/macOS pour lancer directement `python`.)*

---

### B. Téléchargement des données sources (OpenClassrooms)

Les fichiers bruts (`> 100 Mo`) ne sont pas versionnés sur GitHub. Télécharge-les via les liens officiels et place les deux CSV dans `data/` sous les noms `listings_Paris.csv` et `listings_Lyon.csv` :

| Ressource | Chemin local attendu | Lien officiel |
| :--- | :--- | :--- |
| **Annonces Paris (Été 2024)** | `data/listings_Paris.csv` | [listings_Paris (1).csv](<https://s3.eu-west-1.amazonaws.com/course.oc-static.com/projects/922_Data+Engineer/922_P7/listings_Paris+(1).csv>) |
| **Annonces Lyon** | `data/listings_Lyon.csv` | [listings_Lyon (1).csv](<https://s3.eu-west-1.amazonaws.com/course.oc-static.com/projects/922_Data+Engineer/922_P7/listings_Lyon+(1).csv>) |
| **Dictionnaire des données** | *(documentation)* | [Data Dictionary (1).xlsx](<https://s3.eu-west-1.amazonaws.com/course.oc-static.com/projects/922_Data+Engineer/922_P7/Data+Dictionary+(1).xlsx>) |

**Téléchargement direct en Python :**

```bash
python -c "import urllib.request; urllib.request.urlretrieve('https://s3.eu-west-1.amazonaws.com/course.oc-static.com/projects/922_Data+Engineer/922_P7/listings_Paris+(1).csv', 'data/listings_Paris.csv'); urllib.request.urlretrieve('https://s3.eu-west-1.amazonaws.com/course.oc-static.com/projects/922_Data+Engineer/922_P7/listings_Lyon+(1).csv', 'data/listings_Lyon.csv')"
```

---

### C. Partie 1 & 2.1 — Nœud MongoDB Solo, Import Paris & Requêtes `mongosh`

*(Optionnel si tu souhaites uniquement tester Polars sur CSV : passe directement à l'étape D.)*

```bash
# 1. Créer le dossier de travail et démarrer un serveur MongoDB solo sur le port 27017
python -c "from pathlib import Path; Path('servers/solo_27017').mkdir(parents=True, exist_ok=True)"
C:\Appz\01_Data\MongoDB-windows\bin\mongod.exe --port 27017 --dbpath servers/solo_27017 --bind_ip 127.0.0.1
```

Dans un **second terminal** *(remplace le chemin complet par `mongoimport` / `mongosh` si MongoDB est dans ton `PATH`)* :

```bash
# 2. Importer uniquement Paris (Partie 1) via mongoimport
C:\Appz\01_Data\MongoDB-windows\bin\mongoimport.exe --host 127.0.0.1:27017 --db noscites --collection logements --type csv --headerline --file data/listings_Paris.csv

# 3. Ouvrir le shell mongosh pour les contrôles et requêtes simples
mongosh "mongodb://127.0.0.1:27017/noscites"
```

Requêtes `mongosh` à exécuter (Parties 1 & 2.1) :

```javascript
// Contrôles d'intégrité (Partie 1)
db.logements.findOne()
db.logements.countDocuments()                                    // 95 885
db.logements.countDocuments({ availability_365: { $gt: 0 } })    // 76 747

// Requêtes métier (Partie 2.1)
db.logements.aggregate([
  { $group: { _id: "$room_type", total: { $sum: 1 } } },
  { $sort: { total: -1 } }
])

db.logements.find({}, { _id: 0, name: 1, number_of_reviews: 1 })
  .sort({ number_of_reviews: -1 })
  .limit(5)

db.logements.distinct("host_id").length                                    // 71 979 hôtes
db.logements.countDocuments({ instant_bookable: { $in: ["t", true] } })    // 22 094 (23,0 %)

db.logements.aggregate([
  { $group: { _id: "$host_id", host_name: { $first: "$host_name" }, biens: { $sum: 1 } } },
  { $match: { biens: { $gt: 100 } } },
  { $sort: { biens: -1 } }
])

db.logements.distinct("host_id", { host_is_superhost: { $in: ["t", true] } }).length  // 10 027 superhôtes
```

---

### D. Partie 2.2 — Analyse Statistique en Mémoire avec PyMongo & Polars

```bash
# Mode automatique : interroge MongoDB si disponible, sinon lit data/listings_Paris.csv
python 01_analyse_polars_paris.py

# Forcer une source ou un mode de connexion précis :
python 01_analyse_polars_paris.py --source mongo --mode SOLO
python 01_analyse_polars_paris.py --source mongo --mode REPLICASET
python 01_analyse_polars_paris.py --source csv
```

---

### E. Partie 3.1 & 3.2 — Mutualisation Paris + Lyon, ReplicaSet `rs0` & Failover

```bash
# 1. Démarrer les 3 instances (27018, 27019, 30000) dans servers/ et initialiser le quorum rs0
python 03_replicaset_initialisation_quorum.py

# 2. Importer et unifier Paris (95 885) + Lyon (9 973) sur le ReplicaSet
python 02_mutualisation_import_paris_lyon.py --mode REPLICASET

# 3. Tester l'écriture PRIMARY -> lecture SECONDARY (oplog.rs) puis simuler la panne du nœud 27018
python 04_replicaset_test_replication_failover.py
```

**Vérification manuelle dans `mongosh` après basculement sur Lyon (`27019`) :**

```bash
mongosh "mongodb://127.0.0.1:27019/?directConnection=true"
```

```javascript
db.hello().isWritablePrimary                          // true (Lyon est devenu PRIMARY)
rs.status()                                           // 27018 hors ligne, 27019 PRIMARY, 30000 ARBITER
db.getSiblingDB("local").oplog.rs.countDocuments()    // Vérifie le journal des opérations répliquées
```

*(Pour arrêter proprement les instances du ReplicaSet avant de passer au Sharding :)*

```bash
python 03_replicaset_initialisation_quorum.py --stop
```

---

### F. Partie 3.3 — Sharding Géographique par Zone (`mongos` + `ZONE_PARIS` / `ZONE_LYON`)

```bash
# 1. Déployer Config Server (27019), Shard Paris (27031), Shard Lyon (27032) et mongos (27017)
python 05_sharding_geographique_zones.py

# 2. Charger les 105 858 documents à travers le routeur mongos (port 27017)
python 02_mutualisation_import_paris_lyon.py --mode SOLO

# 3. Vérifier l'état des shards et le routage ciblé dans mongosh
mongosh "mongodb://127.0.0.1:27017/noscites"
```

```javascript
sh.status()   // Vérifie shParis (ZONE_PARIS), shLyon (ZONE_LYON) et les plages MinKey..MaxKey

// Vérifie qu'une requête sur Lyon ne sollicite QUE le shard de Lyon (pas de scatter-gather)
db.logements.find({ ville: "Lyon" }).explain("executionStats")
```

*(Pour arrêter proprement le cluster de sharding en fin de démonstration :)*

```bash
python 05_sharding_geographique_zones.py --stop
```

---

### G. Visualisation Décisionnelle — Power BI Desktop

1. Ouvrir [NosCités.pbix](NosCités.pbix) dans **Power BI Desktop**.
2. Vérifier que le moteur Python de Power BI pointe vers `.venv\Scripts\python.exe` (*Fichier → Options et paramètres → Options → Scripts Python*).
3. Dans l'éditeur avancé Power Query de la requête `logements`, choisir :
   - `Mode = "SOLO"` pour interroger `127.0.0.1:27017` (`mongod` solo ou routeur `mongos`) ;
   - `Mode = "REPLICASET"` pour interroger le cluster haute disponibilité `27018,27019/?replicaSet=rs0`.
4. Cliquer sur **Actualiser** pour rafraîchir les indicateurs depuis MongoDB.
