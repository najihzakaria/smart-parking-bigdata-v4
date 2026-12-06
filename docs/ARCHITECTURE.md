# Architecture — Smart Parking Big Data

## Schema

```mermaid
flowchart LR
    SIM[Simulateur IoT<br/>100 places, zones A-D] -->|MQTT<br/>parking/places| MQTT[Mosquitto<br/>:1883]
    MQTT -->|MQTT| BRIDGE[Passerelle<br/>mqtt_to_kafka.py]
    BRIDGE -->|Kafka<br/>topic places| KAFKA[Kafka 3.9.1<br/>:9092, 3 partitions]
    KAFKA -->|Spark Streaming<br/>availableNow| BRONZE[(MinIO Bronze<br/>parking_events)]
    BRONZE -->|nettoyage, dedup| SILVER[(MinIO Silver<br/>parking_places, Hudi)]
    SILVER -->|agregats / zone| GOLD[(MinIO Gold<br/>parking_statistics, Hudi)]
    BRONZE -->|agregats / heure<br/>report d'etat| HOURLY[(MinIO Gold<br/>parking_hourly, Hudi)]
    HOURLY -->|si historique suffisant| ML[RandomForest<br/>donnees pipeline]
    SYNTH[Historique synthetique<br/>30 jours, dans le code] -->|sinon (secours)| ML
    ML -->|96 predictions / lot| PRED[(MinIO Gold<br/>parking_predictions, Hudi)]
    GOLD --> PG[(PostgreSQL<br/>3 tables)]
    HOURLY --> PG
    PRED --> PG
    PG -->|grafana_reader<br/>lecture seule| GRAF[Grafana<br/>8 panels]
    AIR[Airflow<br/>toutes les 15 min] -.->|orchestre 6 taches| KAFKA
    AIR -.-> BRONZE
    AIR -.-> SILVER
    AIR -.-> GOLD
    AIR -.-> HOURLY
    AIR -.-> PRED
    AIR -.-> PG
```

## Flux de donnees

1. **Simulation** — `simulator/parking_simulator.py` : 100 places
   (P001–P100, 25 par zone), etat initial puis un changement d'etat
   toutes les 2 secondes, publie en MQTT QoS 1.
2. **Ingestion** — `kafka/mqtt_to_kafka.py` : abonne au topic MQTT,
   produit dans Kafka (`places`, cle = `place_id`, acks=all,
   idempotence activee).
3. **Bronze** — `spark/kafka_to_bronze.py` : streaming Kafka
   (`availableNow`, donc periodique, pas du temps reel strict)
   vers `s3a://bronze/parking_events/` (texte brut, checkpoint
   dans Bronze).
4. **Silver** — `spark/bronze_to_silver.py` : parse JSON, convertit le
   timestamp, filtre zones A–D et `occupied` 0/1, dedup sur `event_id`,
   garde le dernier etat par place ; ecriture Hudi upsert
   (`parking_places`, cle `place_id`).
5. **Gold (zones)** — `spark/silver_to_gold.py` : total / occupees /
   libres / taux d'occupation par zone, Hudi `parking_statistics`.
6. **Gold (horaire)** — `spark/parking_hourly.py` : **lit les
   evenements Bronze** (pas la table Silver), reapplique le
   nettoyage, garde le dernier etat par place et par heure.
   Serie horaire **continue** de la premiere a la derniere heure
   observee (plafonnee aux 60 derniers jours pour eviter
   l'explosion du nombre de lignes) : les heures sans evenement
   sont incluses par report du dernier etat connu, sans jamais
   inventer l'etat d'une place avant sa premiere observation.
   Colonnes de couverture : `places_connues`,
   `places_inconnues` (= 25 − `places_connues`),
   `heure_complete` (vraie si les 25 places sont connues),
   `couverture_pct`. Hudi `parking_hourly` (colonnes additives,
   evolution de schema activee).
7. **ML (hybride)** — `spark/parking_prediction.py` : lit d'abord
   les statistiques horaires du pipeline (`parking_hourly`) si
   l'historique est suffisant **par zone** (chaque zone : >= 336
   heures distinctes retenues, >= 80 % de ses lignes avec
   couverture >= 80 %, heures incompletes exclues, train et test
   >= 50 lignes chacun). Sinon, repli synthetique (historique de
   30 jours genere dans le code, seed 42), clairement
   identifie (`source_donnees = "synthetic"`), avec la raison
   journalisee par zone. RandomForestRegressor
   (features : zone, heure, jour), separation chronologique 80/20,
   metriques RMSE / MAE / R2 + reference simple (R2 = `None`,
   jamais NaN, quand il est indefini). Horizon glissant
   de 24 h a partir de la prochaine heure entiere : 96 predictions,
   une par heure et par zone, bornees
   a [0, 25] places occupees, Hudi `parking_predictions`.
   Chaque lot logique a un `batch_id` reellement unique
   (`YYYYMMDDHHMMSS-<8 hex>`, ou `PREDICTION_BATCH_ID` pour un
   retry idempotent) ; cle Hudi `prediction_id =
   zone_date_batch_id`. Les anciens lots sont conserves (jamais
   ecrasés) et Grafana selectionne uniquement le **dernier lot
   complet** (exactement 96 lignes). Le DAG recalcule ces
   predictions toutes les 15 minutes.
8. **Export** — `spark/export_to_postgres.py` : les 3 tables Gold
   vers PostgreSQL (`smart_parking`), en JDBC avec le compte
   `parkingadmin`. Methode transactionnelle : ecriture dans une
   table de staging, puis swap (DROP + RENAME + GRANT SELECT a
   `grafana_reader`) dans une seule transaction — une table n'est
   jamais absente ou partielle, et les droits du compte
   de lecture survivent a chaque export. Limite honnete : un
   rafraichissement Grafana a cheval sur le commit peut encore
   melanger ancien et nouveau lot entre deux panels ; la
   coherence entre les trois tables n'est donc pas garantie
   a l'instant du refresh (test reel requis).
9. **Visualisation** — Grafana lit PostgreSQL avec le compte
   **lecture seule** `grafana_reader` (source provisionnee, UID
   `postgres-smart-parking`), 8 panels, rafraichissement 1 minute.

## Orchestration

DAG Airflow `smart_parking_pipeline`, toutes les 15 minutes
(`*/15 * * * *`), `max_active_runs=1`, `max_active_tasks=1`,
`execution_timeout` 20 minutes par tache, `dagrun_timeout`
30 minutes, 1 retry apres 2 minutes, ordre strict :

```
kafka_to_bronze >> bronze_to_silver >> silver_to_gold
  >> parking_hourly >> parking_prediction >> export_to_postgres
```

Chaque tache est un `docker exec parking-spark timeout 1200
spark-submit` (le `timeout` de 20 minutes est applique **dans**
le conteneur Spark, pour eviter les processus Spark orphelins
en cas d'interruption)
avec les paquets Hudi 0.15.0, Hadoop-AWS 3.3.4, connecteur Kafka
3.5.3 et pilote PostgreSQL 42.7.5. Le conteneur Airflow embarque
le Docker CLI (voir `airflow/Dockerfile`) et monte
`/var/run/docker.sock` : acces privilegie, reserve a la
demonstration locale. Le conteneur demarre en `USER root`
uniquement pour configurer le socket (lecture dynamique du GID
du socket, creation d'un groupe dedie, `usermod -aG` puis
verification reelle `gosu airflow docker ps`) avant de basculer
sur l'utilisateur `airflow` via `gosu` pour l'entrypoint
officiel ; jamais `chmod 777`, jamais `USER airflow` en fin de
Dockerfile (l'entrypoint a besoin de root au demarrage).

## Services

7 services permanents + 1 ponctuel (`minio-init`, qui cree les
buckets bronze / silver / gold puis s'arrete). PostgreSQL n'a
pas de port publie : acces interne (`postgres:5432`) ou
`docker exec`. Les noms de conteneurs sont derives du nom de
projet Compose (`${COMPOSE_PROJECT_NAME:-smart-parking-bigdata}-<service>`)
: une installation de test (`parking-test-...`) ne peut pas
entrer en conflit avec l'installation de reference.
Healthchecks : Mosquitto, Kafka, PostgreSQL, Airflow, Grafana.
MinIO n'a pas de healthcheck (image Chainguard distroless).

## Compatibilite des dependances Maven

| Dependance | Version | Compatibilite |
| --- | --- | --- |
| Spark | 3.5.3 (Scala 2.12) | base |
| Hudi bundle Spark 3.5 | 0.15.0 | Hudi 0.15 supporte Spark 3.5 |
| hadoop-aws | 3.3.4 | Hadoop 3.3.x, S3A |
| spark-sql-kafka-0-10 | 3.5.3 | meme version que Spark |
| postgresql (JDBC) | 42.7.5 | PostgreSQL 16 |

Les memes versions sont utilisees dans `spark/Dockerfile`
(pre-telechargement) et dans le DAG (`spark-submit --packages`).
Le cache Ivy est conserve dans l'image : les jobs du DAG ne
re-telechargent pas les JARs a chaque execution (meme conteneur
Spark, qui tourne en continu).

## Stockage

| Zone | Contenu | Format |
| --- | --- | --- |
| Bronze | Evenements bruts Kafka | Texte / JSON |
| Silver | Dernier etat nettoye par place | Hudi (COPY_ON_WRITE) |
| Gold | Statistiques zone, horaires, predictions | Hudi (COPY_ON_WRITE) |
| PostgreSQL | `parking_statistics`, `parking_hourly`, `parking_predictions` | Tables relationnelles |

Volumes Docker a preserver : `minio_data`, `postgres_data`,
`grafana_data`, `airflow_data`, `kafka_data` (ajoute : l'ancienne
installation n'avait pas de volume Kafka, ses donnees vivaient
dans le conteneur / un volume anonyme — voir
`docs/BACKUP_RESTORE.md` pour la migration). Ne jamais faire
`docker compose down -v` sur l'installation de reference
sans sauvegarde (`scripts/backup.sh`).

## Securite et reseau

- Tous les services exposes sont lies a `127.0.0.1`.
- Secrets uniquement dans `.env` (jamais committe), lus par
  `docker-compose.yml` et par les scripts via `os.environ`.
  Grafana utilise `grafana_reader` (SELECT uniquement).
- MQTT anonyme en local uniquement (`allow_anonymous true` dans
  `mqtt/mosquitto.conf`) : acceptable pour une demonstration locale,
  a ne pas exposer sur Internet.
- Rotation des identifiants : procedure non destructive dans
  `SECURITY_ROTATION.md` (changer le role en base, pas seulement
  le `.env`).
