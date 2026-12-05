# NosCités — Base de Données NoSQL Hautement Disponible & Distribuée (MongoDB)

> **Conception, analyse analytique et architecture distribuée on-premise pour l'observatoire citoyen NosCités (Paris & Lyon — effet Jeux Olympiques 2024).**  
> **Auteur :** Mikael Godinho — Data Engineer

---

## 1. Contexte & Enjeux

L'association **NosCités** mesure l'impact des plateformes de location courte durée (Airbnb) sur l'offre de logements à **Paris** et **Lyon**.  
À la suite d'un crash complet du serveur parisien (absence de réplication ni de plan de reprise), le projet répond à trois objectifs critiques sous contrainte **100 % on-premise** (souveraineté des données, sans cloud public) :

1. **Restaurer & vérifier l'intégrité** des données parisiennes de l'été 2024 (`95 885` annonces).
2. **Analyser la tension locative** liée aux **Jeux Olympiques 2024** avec `mongosh`, **Polars** et **Power BI**.
3. **Pérenniser l'infrastructure** en unifiant Paris et Lyon (`105 858` annonces) avec **ReplicaSet** (tolérance aux pannes) et **Sharding géographique par zone** (performance locale).

---

## 2. Pourquoi MongoDB (NoSQL) face au SQL ?

| Critère | Limite SQL relationnel | Atout MongoDB (BSON / JSON) |
| :--- | :--- | :--- |
| **Schéma hétérogène** | 75 colonnes hétérogènes générant de nombreuses valeurs `NULL` | Schéma flexible : 1 document JSON = 1 logement complet |
| **Listes & attributs** | Jointures lourdes pour les équipements (`amenities`) ou hôtes | Tableaux natifs embarqués dans le document, zéro jointure |
| **Évolutivité** | Migrations rigides lors de l'ajout de nouveaux champs | Ajout direct du discriminant `ville` sans altérer l'existant |

---

## 3. Architecture Technique (Haute Disponibilité & Sharding)

Le système sépare le **stockage opérationnel / analytique léger** du **traitement statistique lourd en mémoire (Polars)** et expose un point d'entrée unique pour **Power BI Desktop** :

```mermaid
flowchart TD
    subgraph APP["Couche Applicative & Décisionnelle"]
        PY["Python & Polars (Analyses statistiques)"]
        PBI["Power BI Desktop (NosCités.pbix)"]
    end

    MONGOS["Routeur unique mongos (Port 27017)"]
    CFG["Config Server cfgRS (Port 27019)"]

    subgraph PARIS["Zone Paris — Shard 1 (ZONE_PARIS)"]
        SHP["shParis (Port 27031 — 95 885 biens)"]
    end

    subgraph LYON["Zone Lyon — Shard 2 (ZONE_LYON)"]
        SHL["shLyon (Port 27032 — 9 973 biens)"]
    end

    ARB["Arbitre ReplicaSet rs0 (Port 30000 - Vote uniquement, 0 Mo)"]

    PY --> MONGOS
    PBI --> MONGOS
    MONGOS <--> CFG
    MONGOS -->|"ville: Paris"| SHP
    MONGOS -->|"ville: Lyon"| SHL
    SHP <-.->|"Réplication croisée / PRA"| SHL
    SHP --- ARB
    SHL --- ARB
```

### Choix d'architecture clés
- **Mutualisation (`noscites.logements`) :** regroupement des `95 885` annonces de Paris et `9 973` annonces de Lyon (`105 858` documents) dans une collection unique grâce au champ discriminant `ville: "Paris" | "Lyon"`.
- **ReplicaSet `rs0` & Quorum Impair :**
  - **Paris (`PRIMARY`, port `27018`, priorité `2`)** — écritures et lectures locales.
  - **Lyon (`SECONDARY`, port `27019`, priorité `1`)** — copie miroir temps réel via `local.oplog.rs`.
  - **Arbitre neutre (`ARBITER`, port `30000`, `arbiterOnly: true`)** — voix d'élection sans stockage de documents (`0 Mo`), évitant le *split-brain* tout en garantissant le basculement automatique en `< 3 s` (`2 voix / 3 = 66,7 %`).
- **Sharding Géographique par Zone :**
  - Clé de shard composite `{"ville": 1, "_id": 1}` : le préfixe `ville` isole les requêtes régionales sur le shard local sans *scatter-gather*, tandis que `_id` empêche la formation de *jumbo chunks*.
  - Zones `ZONE_PARIS` et `ZONE_LYON` configurées via `addShardToZone` et `updateZoneKeyRange` (`MinKey` → `MaxKey`).

---

## 4. Résultats Clés de l'Analyse (Paris — Été 2024)

Les analyses exécutées par projection ciblée (`PyMongo` sur 10 colonnes utiles → `Polars`) mettent en évidence une forte pression touristique sur le parc résidentiel parisien :

- **Volumétrie & activité :** `95 885` annonces à Paris, dont `76 747` logements actifs (`availability_365 > 0`).
- **Dominance des logements entiers :** `89,4 %` (`85 733`) d'appartements/maisons entiers contre `9,4 %` (`8 975`) de chambres privées ; `23,0 %` (`22 094`) en réservation instantanée.
- **Professionnalisation des hôtes :** `71 979` hôtes distincts (`1,33` bien/hôte), dont `10 027` Superhôtes (`13,9 %`) et `24` acteurs professionnels détenant plus de `100` biens (ex. *Blueground* : `730`, *Veeve* : `497`, *Cédric De ClickYourFlat* : `274`).
- **Taux de réservation mensuel estimé :** `71,3 %` pour les logements entiers, `70,3 %` pour les chambres privées, `60,7 %` pour les chambres partagées et `53,5 %` pour les chambres d'hôtel.
- **Rotation des séjours (médiane des avis) :** médiane globale de `3` avis, mais `24` avis pour les biens *Superhost* contre `2` pour les hôtes standards (`12×` supérieure).
- **Disparités territoriales (JO 2024) :**
  - **Plus forte densité :** Buttes-Montmartre 18ᵉ (`10 555` biens, `11,0 %`), Popincourt 11ᵉ (`8 430`), Vaugirard 15ᵉ (`7 802`), Batignolles-Monceau 17ᵉ (`6 857`), Entrepôt 10ᵉ (`6 558`).
  - **Plus forte tension locative mensuelle :** Ménilmontant 20ᵉ (`75,4 %`), Entrepôt 10ᵉ (`74,8 %`), Popincourt 11ᵉ (`74,8 %`), Buttes-Chaumont 19ᵉ (`74,1 %`), Panthéon 5ᵉ (`73,1 %`).

---

## 5. Organisation du Dépôt

```text
p07-nos-cites-airbnb-mongodb/
├── 01_analyse_polars_paris.py                  # Partie 2 : PyMongo (10 colonnes) + Polars (KPIs Paris)
├── 02_mutualisation_import_paris_lyon.py       # Partie 3.1 : Import unifié Paris + Lyon (105 858 docs)
├── 03_replicaset_initialisation_quorum.py      # Partie 3.2 : Démarrage & init ReplicaSet rs0 (27018/27019/30000)
├── 04_replicaset_test_replication_failover.py  # Partie 3.2 : Validation oplog.rs & crash test failover
├── 05_sharding_geographique_zones.py           # Partie 3.3 : Cluster sharded (mongos 27017, ZONE_PARIS/LYON)
├── NosCités.pbix                               # Tableau de bord Power BI connecté via Python (SOLO / REPLICASET)
├── data/                                       # CSV sources à placer localement (ignorés par Git)
│   ├── listings_Paris.csv                      # Export brut Paris (95 885 annonces)
│   └── listings_Lyon.csv                       # Export brut Lyon (9 973 annonces)
└── servers/                                    # Instances & journaux MongoDB locaux (ignorés par Git)
    ├── serveur_paris_27018/                    # Données nœud Paris (PRIMARY, port 27018)
    ├── serveur_lyon_27019/                     # Données nœud Lyon (SECONDARY, port 27019)
    └── arbitre_site_neutre_30000/              # Données Arbitre (ARBITER, port 30000)
```

---

## 6. Sources des Données, Prérequis & Exécution

### Téléchargement des données sources
Les fichiers CSV bruts (et les serveurs MongoDB locaux `servers/`) sont exclus du dépôt Git via `.gitignore` (taille supérieure à la limite de 100 Mo). Téléchargez les fichiers officiels ci-dessous et placez les deux CSV dans `data/` en les renommant sans le suffixe `+(1)` :

| Ressource | Fichier attendu en local | Lien source |
| :--- | :--- | :--- |
| **Annonces Paris (Été 2024)** | `data/listings_Paris.csv` | [listings_Paris (1).csv](<https://s3.eu-west-1.amazonaws.com/course.oc-static.com/projects/922_Data+Engineer/922_P7/listings_Paris+(1).csv>) |
| **Annonces Lyon** | `data/listings_Lyon.csv` | [listings_Lyon (1).csv](<https://s3.eu-west-1.amazonaws.com/course.oc-static.com/projects/922_Data+Engineer/922_P7/listings_Lyon+(1).csv>) |
| **Dictionnaire des données** | *(référence)* | [Data Dictionary (1).xlsx](<https://s3.eu-west-1.amazonaws.com/course.oc-static.com/projects/922_Data+Engineer/922_P7/Data+Dictionary+(1).xlsx>) |

### Environnement Python
- **Python 3.11+** avec environnement virtuel `.venv`
- **Dépendances :** `pymongo`, `pandas`, `polars`
- **MongoDB Community Server** (`mongod` et `mongos`, via `PATH` ou `C:\Appz\01_Data_et_Dev\MongoDB-windows\bin`)

```powershell
# Activer l'environnement virtuel (Windows)
.\.venv\Scripts\Activate.ps1

# Installer les dépendances si nécessaire
pip install pymongo pandas polars
```

### Ordre d'exécution des scripts

1. **Analyse statistique Polars (Partie 2) :**
   ```powershell
   # Lit MongoDB si actif, sinon bascule automatiquement sur data/listings_Paris.csv
   python 01_analyse_polars_paris.py
   ```
2. **Démarrage & initialisation du ReplicaSet `rs0` (Partie 3 — Terminal 1) :**
   ```powershell
   python 03_replicaset_initialisation_quorum.py
   ```
3. **Import unifié Paris + Lyon (Partie 3 — mode `SOLO` 27017 ou `REPLICASET` 27018/27019) :**
   ```powershell
   $env:NOSCITES_MODE = "REPLICASET"
   python 02_mutualisation_import_paris_lyon.py
   ```
4. **Test de réplication & basculement automatique (Partie 3 — Terminal 2) :**
   ```powershell
   python 04_replicaset_test_replication_failover.py
   ```
5. **Déploiement du Sharding géographique par zone :**
   ```powershell
   python 05_sharding_geographique_zones.py
   ```
6. **Visualisation Power BI :** ouvrir [NosCités.pbix](NosCités.pbix) avec **Power BI Desktop** (le script Power Query intégré permet de basculer entre `Mode = "SOLO"` et `Mode = "REPLICASET"`).
