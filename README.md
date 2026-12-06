# Smart Parking — Big Data

Projet academique Big Data : parking intelligent de 100 places
(4 zones A, B, C, D, 25 places par zone), de la simulation IoT
jusqu'au dashboard, avec prediction de l'occupation sur 24 h.

**Statut de cette version** : version finale corrigee (voir
`CHANGELOG.md` et `docs/CHANGES.md`). Les tests realisables sans
Docker sont passes (voir `docs/TEST_REPORT.md`). Les tests
necessitant Docker (build des images, pipeline complet, test
isole) restent a executer sur la machine de demonstration :
ils sont prepares (`scripts/test-pipeline.sh`,
`scripts/test-isolated-install.sh`) et documentes
(`docs/LOCAL_ACTIONS.md`). Aucun resultat Docker n'est invente.

## 1. Contexte et problematique

Un parking de 100 places genere en continu des evenements
d'occupation (arrivees / departs). Comment collecter ces
evenements, les traiter a grande echelle, en deduire des
statistiques fiables et predire l'occupation des 24 prochaines
heures, le tout de maniere reproductible et presentable ?

## 2. Objectifs

- Simuler 100 places de parking en temps quasi reel (MQTT).
- Ingerer les evenements via Kafka.
- Stocker les donnees brutes, nettoyees et agregees dans un
  Data Lake MinIO (architecture Medallion Bronze / Silver / Gold).
- Calculer des statistiques par zone et par heure.
- Predire les places libres sur 24 h (96 predictions).
- Exporter les resultats vers PostgreSQL et les visualiser
  dans Grafana (8 panels).
- Orchestrer le tout avec Airflow, toutes les 15 minutes.
- Livrer un projet securise, reproductible et documente.

## 3. Architecture

```
Simulateur IoT (100 places)
  -> MQTT (Mosquitto, topic parking/places)
  -> Passerelle MQTT -> Kafka (topic places)
  -> Spark Streaming (availableNow) -> MinIO Bronze (donnees brutes)
  -> Spark -> MinIO Silver (donnees nettoyees, Hudi)
  -> Spark -> MinIO Gold (statistiques par zone, Hudi)
  -> Spark (depuis Bronze, report d'etat) -> MinIO Gold (statistiques horaires, Hudi)
  -> Spark ML (RandomForest, donnees pipeline si suffisantes, sinon synthetique)
       -> MinIO Gold (predictions 24 h, Hudi)
  -> PostgreSQL (3 tables, swap transactionnel) -> Grafana (8 panels, compte grafana_reader)
Airflow orchestre les 6 etapes toutes les 15 minutes.
```

Schema detaille : [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).

**Traitement periodique, pas du temps reel strict** : Airflow
declenche le pipeline toutes les 15 minutes, Spark Streaming
tourne en mode `availableNow` (traite les messages disponibles
puis s'arrete), Grafana rafraichit toutes les minutes. Une
execution peut depasser l'intervalle de 15 minutes : avec
`max_active_runs=1`, le run suivant attend (pas d'actualisation
exacte toutes les 15 minutes garantie).

## 4. Technologies et versions

| Brique | Version |
| --- | --- |
| Docker / Docker Compose | v2, 7 services permanents + 1 ponctuel |
| Mosquitto MQTT | 2.0 |
| Apache Kafka (KRaft) | 3.9.1 |
| Apache Spark | 3.5.3 (Python 3.11 dans l'image) |
| Apache Hudi | 0.15.0 |
| Hadoop-AWS | 3.3.4 |
| MinIO (Data Lake Bronze / Silver / Gold) | latest (Chainguard) |
| PostgreSQL | 16-alpine |
| Apache Airflow | 2.10.5 |
| Grafana | 12.3.0 |
| Python (hote) | 3.11+ (paho-mqtt 2.2.0, confluent-kafka 2.16.2) |

Aucune technologie principale supplementaire n'est prevue : les
fonctionnalites sont operationnelles. Les versions sont figees
sauf incompatibilite demontree (voir `docs/ARCHITECTURE.md`).

## 5. Prerequis materiels et logiciels

- Docker et Docker Compose (v2), mode conteneurs Linux.
- Python 3.11+ (uniquement pour le simulateur et la passerelle, sur l'hote).
- Git (et Git Bash sous Windows, pour les scripts `.sh`).
- 4 Go de RAM libres minimum (Spark 2 Go + Airflow 1,5 Go + le reste).
- Ports libres sur localhost : 1883, 3000, 8080, 9000, 9001, 9092.
  PostgreSQL **n'a pas de port publie** : il est joignable uniquement
  depuis le reseau Docker (`postgres:5432`) ou via `docker exec`.
  Tous les ports sont parametrables dans `.env` (voir section 7).

## 6. Installation sur Windows

Guide complet : [docs/WINDOWS_INSTALLATION.md](docs/WINDOWS_INSTALLATION.md).
Resume (Git Bash, dossier `C:\Users\pc\smart-parking-bigdata`) :

```bash
cp .env.example .env
# Editer .env : remplacer les 4 placeholders CHANGE_ME_... (voir section 7)
bash scripts/check-env.sh
bash scripts/backup.sh        # AVANT toute recreation, si une installation existe
docker compose up -d --build
docker compose ps              # 7 services running, minio-init exited (0)
python -m venv .venv
source .venv/Scripts/activate  # Git Bash ; CMD : .venv\Scripts\activate
pip install -r requirements.txt
```

## 7. Installation sur Linux / macOS

```bash
git clone <url-du-depot>
cd smart-parking-bigdata
cp .env.example .env
# Editer .env : remplacer les 4 placeholders CHANGE_ME_...
bash scripts/check-env.sh
docker compose up -d --build
docker compose ps
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

## 8. Configuration des variables d'environnement

Fichier `.env` (a creer depuis `.env.example`, jamais committe) :

| Variable | Role |
| --- | --- |
| `PARKING_DB_PASSWORD` | PostgreSQL (parkingadmin) + export JDBC |
| `MINIO_ROOT_USER` | MinIO (defaut : parkingadmin) |
| `MINIO_ROOT_PASSWORD` | MinIO (S3 + console) |
| `GRAFANA_READER_PASSWORD` | Compte de lecture Grafana (grafana_reader) |
| `GRAFANA_ADMIN_PASSWORD` | Admin Grafana (1re initialisation uniquement) |
| `COMPOSE_PROJECT_NAME` | Nom du projet (defaut : smart-parking-bigdata) |
| `MQTT_PORT`, `KAFKA_PORT`, `MINIO_API_PORT`, `MINIO_CONSOLE_PORT`, `AIRFLOW_PORT`, `GRAFANA_PORT` | Ports publies (127.0.0.1) |
| `MQTT_HOST`, `MQTT_TOPIC`, `KAFKA_BROKER`, `KAFKA_TOPIC` | Scripts Python sur l'hote |

Regles : les 4 mots de passe sont obligatoires (Compose refuse
de demarrer sans eux), differents, >= 12 caracteres, sans
caracteres `$`, `` ` ``, guillemets ni espaces si possible.
`bash scripts/check-env.sh` verifie tout cela sans afficher
les secrets. Sur une installation existante, ne pas generer de
nouveaux mots de passe sans tenir compte de ceux enregistres
dans les services (voir `SECURITY_ROTATION.md`).

## 9. Construction des images

```bash
docker compose up -d --build
```

Images personnalisees (construites localement) :
- **Spark** (`parking-spark:local`, `spark/Dockerfile`) : NumPy
  1.24.4 fige, dependances Maven pre-telechargees (Hudi 0.15.0,
  Hadoop-AWS 3.3.4, connecteur Kafka 3.5.3, pilote PostgreSQL
  42.7.5). Les erreurs de build ne sont pas masquees.
- **Airflow** (`parking-airflow:local`, `airflow/Dockerfile`) :
  Docker CLI inclus. L'entrypoint ajoute l'utilisateur airflow
  au groupe du socket Docker, puis redescend en non-root
  (jamais `chmod 777`).

## 10. Demarrage des services

```bash
docker compose up -d
docker compose ps
```

7 services permanents + 1 ponctuel (`minio-init`, qui cree les
buckets bronze / silver / gold puis s'arrete). Healthchecks :
Mosquitto, Kafka, PostgreSQL, Airflow, Grafana. MinIO n'a pas
de healthcheck (image Chainguard distroless, sans shell ni
curl) : sa disponibilite est verifiee par `minio-init`
(30 tentatives) et par `scripts/test-pipeline.sh`.

Arret sans perte de donnees : `docker compose stop`
(ne jamais faire `docker compose down -v` sur l'installation
de reference).

## 11. Lancement de la passerelle

```bash
# Terminal 1 — passerelle MQTT -> Kafka
python kafka/mqtt_to_kafka.py
```

Parametres : `--mqtt-host`, `--mqtt-port`, `--mqtt-topic`,
`--kafka-broker`, `--kafka-topic` (ou variables d'environnement).
La passerelle valide chaque message (champs obligatoires, zone,
place P001-P100, occupied 0/1) et abandonne les messages
invalides. Fiabilite : au moins une fois (at-least-once) —
les doublons eventuels sont elimines en Silver (event_id).

## 12. Lancement du simulateur

```bash
# Terminal 2 — simulateur IoT (100 places, 1 evenement toutes les 2 s)
python simulator/parking_simulator.py
```

Parametres : `--host`, `--port`, `--topic`, `--client-id`,
`--seed` et `--events N` pour un test reproductible
(ex : `--seed 42 --events 120`).

## 13. Execution du pipeline

Le pipeline est orchestre par Airflow (toutes les 15 minutes) :

1. `kafka_to_bronze` — Kafka -> MinIO Bronze (streaming, `availableNow`)
2. `bronze_to_silver` — nettoyage + deduplication, table Hudi `parking_places`
3. `silver_to_gold` — statistiques par zone, table Hudi `parking_statistics`
4. `parking_hourly` — statistiques horaires **lues depuis Bronze**,
   avec report du dernier etat connu, table Hudi `parking_hourly`
5. `parking_prediction` — RandomForest, 96 predictions (une par heure
   et par zone sur 24 h), table Hudi `parking_predictions`
6. `export_to_postgres` — Gold -> PostgreSQL (3 tables, swap transactionnel)

Durees maximales : 20 minutes par tache, 30 minutes par run.
Activer le DAG `smart_parking_pipeline` dans Airflow :
http://localhost:8080.

## 14. Utilisation de MinIO

Console : http://localhost:9001 (identifiants du `.env`).
Buckets : `bronze` (evenements bruts + checkpoints Spark),
`silver` (dernier etat par place), `gold` (statistiques,
horaires, predictions, metriques ML).

## 15. Utilisation d'Airflow

http://localhost:8080. DAG `smart_parking_pipeline`, 6 taches
sequentielles, `max_active_runs=1`. Chaque tache verifie que le
conteneur Spark tourne, puis lance `spark-submit` via
`docker exec`. Les logs de chaque tache sont dans l'interface
Airflow (a ne pas publier s'ils contiennent des secrets).

## 16. Utilisation de PostgreSQL

Pas de port publie. Acces via le reseau Docker
(`jdbc:postgresql://postgres:5432/smart_parking`) ou :

```bash
docker exec -it smart-parking-bigdata-postgres psql -U parkingadmin -d smart_parking -c "\dt"
```

Tables : `parking_statistics`, `parking_hourly`,
`parking_predictions` (+ tables `_staging` temporaires pendant
l'export). L'export ecrit d'abord les 3 stagings (verifies :
lignes, colonnes, types), puis echange les 3 tables en **une
seule transaction** (DROP ancienne + RENAME staging + GRANT
SELECT `grafana_reader` par table) : les 3 tables publiees
proviennent du meme run, et un echec annule le swap (anciennes
tables conservees). Limite honnete : un refresh Grafana a
cheval sur le commit peut encore melanger ancien/nouveau entre
panels — le test reel de cette propriete reste a faire.

## 17. Utilisation de Grafana

http://localhost:3000. Dashboard "Smart Parking — Monitoring &
Prediction" (8 panels, rafraichissement 1 minute) :
total, libres, occupees, taux global, taux par zone,
libres/occupees par zone, evolution horaire (filtre
couverture >= 80 %), predictions 24 h (lot courant).

Le dashboard original doit etre exporte depuis l'ancienne
installation (`bash scripts/backup.sh` ou export manuel) et
depose dans `grafana/dashboards/smart-parking.json`.
Un **modele** de secours, nomme explicitement comme tel, est
fourni : `grafana/dashboards-modele/smart-parking.MODELE.json`
(dossier **non surveille** par le provisioning — il n'est donc
pas charge automatiquement avec l'original ; activation
explicite uniquement, voir `grafana/dashboards/README.md` ;
ne pas le presenter comme le dashboard original). Le panel
des predictions affiche le dernier lot **complet** (96 lignes).

Grafana lit PostgreSQL avec le compte **lecture seule**
`grafana_reader` (source provisionnee, UID `postgres-smart-parking`).

## 18. Fonctionnement du Machine Learning

Modele RandomForestRegressor (Spark MLlib), features zone,
heure, jour. Strategie hybride :

- **Source prioritaire** : statistiques horaires du pipeline
  (`parking_hourly`), si l'historique est suffisant **pour chaque
  zone** (>= 336 heures distinctes retenues, >= 80 % des lignes
  avec couverture >= 80 %, heures incompletes exclues, train et
  test >= 50 lignes chacun).
- **Secours** : historique synthetique de 30 jours genere dans
  le code (seed 42), clairement identifie (`source_donnees =
  "synthetic"` dans les predictions et les metriques).
- Les deux sources ne sont jamais melangees silencieusement.
- Separation chronologique train/test (80/20), metriques RMSE,
  MAE, R2 (None si indefini — jamais de NaN affiche) et
  comparaison a une reference simple (moyenne par zone).
- Horizon glissant de 24 h : premiere prediction = prochaine
  heure entiere, 96 predictions par lot, identifiees par un
  `batch_id` **unique par run** (`YYYYMMDDHHMMSS-<8 hex>`, ou
  `PREDICTION_BATCH_ID` pour un retry idempotent). Les anciens
  lots sont conserves dans Hudi (cle = `prediction_id`, qui
  inclut le batch_id) ; Grafana n'affiche que le dernier lot
  **complet**.

**Limite honnete** : tant que l'historique du pipeline est
insuffisant, les predictions et les metriques portent sur des
donnees synthetiques et ne doivent pas etre presentees comme
des performances sur donnees reelles.

## 19. Limites de la solution

- Les predictions sont synthetiques tant que l'historique du
  pipeline est insuffisant (voir section 18).
- Les statistiques horaires lisent Bronze (pas Silver) et
  generent une serie horaire continue (60 derniers jours
  maximum) avec report du dernier etat connu : les heures
  partielles (heure en cours) et les couvertures < 80 % sont
  signalees, pas masquees. Le seuil de 80 % est un choix de
  projet, pas une garantie scientifique de representativite.
  Trois indicateurs distincts : observees, connues, inconnues.
- Le traitement est periodique (Airflow toutes les 15 minutes),
  pas du temps reel strict.
- MQTT anonyme en local uniquement (demonstration locale).
- Le montage `/var/run/docker.sock` dans Airflow est privilegie
  (demonstration locale, pas de production).
- La reproductibilite sur une machine neuve est preparee
  (`scripts/test-isolated-install.sh`) mais doit etre validee
  par un test reel sur la machine de demonstration.

## 20. Sauvegardes

```bash
bash scripts/backup.sh
```

pg_dump logique PostgreSQL + archives des 5 volumes + export
du dashboard + sommes SHA-256 + rapport. Voir
[docs/BACKUP_RESTORE.md](docs/BACKUP_RESTORE.md) (restauration
des volumes, de PostgreSQL, du dashboard, migration Kafka).

## 21. Rotation des secrets

```bash
bash scripts/rotate-passwords.sh
```

Procedure non destructive (jamais `down -v`). Voir
[SECURITY_ROTATION.md](SECURITY_ROTATION.md) (PostgreSQL en base,
MinIO via la methode officielle — `.env` + recreation controlee,
volume conserve — Grafana admin vs grafana_reader, Airflow).

## 22. Tests

```bash
python3 -m unittest discover -s tests -v  # tests unitaires (50 tests)
bash scripts/test-pipeline.sh            # test fonctionnel complet (8 tests)
bash scripts/test-isolated-install.sh    # installation isolee, volumes neufs
bash scripts/check-env.sh                # configuration locale
bash scripts/verify-no-secrets.sh        # secrets dans les fichiers publiables
bash scripts/publish-github.sh --check-only  # regles de publication, sans commit ni push
```

Resultats : voir [docs/TEST_REPORT.md](docs/TEST_REPORT.md).
Aucun test non execute n'est presente comme reussi.

## 23. Depannage

| Symptome | Piste |
| --- | --- |
| Compose refuse de demarrer (secret manquant) | `bash scripts/check-env.sh`, puis completer `.env` |
| `minio-init` en echec | Verifier MinIO (`docker compose logs minio`), identifiants `.env` |
| DAG en `queued` | Verifier le Scheduler Airflow et que le conteneur Spark tourne |
| Tables PostgreSQL vides | Verifier que le simulateur + la passerelle tournent, puis relancer le DAG |
| Predictions `synthetic` | Historique horaire insuffisant (< 14 jours) : normal au demarrage, laisser tourner le pipeline |
| Grafana vide | Exporter le dashboard (voir section 17) ou utiliser le modele |
| `permission denied` docker.sock | Verifier l'entrypoint Airflow (`docker compose logs airflow`), jamais `chmod 777` |
| Echec de build Maven | Verifier la connexion Internet, relancer (l'erreur n'est pas masquee) |

## 24. Procedure de demonstration

Voir [docs/CHECKLIST_LIVRAISON.md](docs/CHECKLIST_LIVRAISON.md)
et [docs/LOCAL_ACTIONS.md](docs/LOCAL_ACTIONS.md) (etapes 9 a 21
sur la machine de demonstration, avec les resultats attendus).

## 25. Procedure d'arret sans perte de donnees

```bash
docker compose stop        # arrete, conserve les volumes
# NE JAMAIS : docker compose down -v
#             docker system prune --volumes
#             docker volume prune
```

## 26. Documentation complementaire

- [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) — schema et flux detailles
- [docs/BACKUP_RESTORE.md](docs/BACKUP_RESTORE.md) — sauvegarde / restauration
- [docs/WINDOWS_INSTALLATION.md](docs/WINDOWS_INSTALLATION.md) — installation Windows
- [docs/LOCAL_ACTIONS.md](docs/LOCAL_ACTIONS.md) — recuperation sur la machine
- [docs/CHECKLIST_LIVRAISON.md](docs/CHECKLIST_LIVRAISON.md) — checklist de livraison
- [docs/TEST_REPORT.md](docs/TEST_REPORT.md) — rapport de tests
- [docs/CHANGES.md](docs/CHANGES.md) — liste des modifications
- [CHANGELOG.md](CHANGELOG.md) — historique des versions
- [SECURITY_ROTATION.md](SECURITY_ROTATION.md) — rotation des secrets
