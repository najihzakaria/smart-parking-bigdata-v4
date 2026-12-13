
# Smart Parking V5 — Spark Structured Streaming

## 1. Informations générales

- Projet : Smart Parking Big Data — ISSE-07
- Responsable de cette contribution : Zakaria Najih
- Branche : feature/spark-streaming
- Date de validation : 13 décembre 2026

## 2. Objectif

La version V4 utilisait des traitements Spark périodiques,
orchestrés par Apache Airflow toutes les 15 minutes.

Cette contribution V5 introduit un traitement permanent
avec Spark Structured Streaming, permettant de recevoir
et de traiter les événements Kafka sans redémarrer Spark.

## 3. Architecture

Kafka (topic places)
    |
    v
Spark Structured Streaming
    |
    v
Bronze : stockage des événements bruts
    |
    v
Silver : nettoyage et mise à jour Apache Hudi
    |
    v
Gold : statistiques calculées avec Spark SQL

Un checkpoint stocké dans MinIO permet de reprendre
la consommation Kafka après un redémarrage.

## 4. Modifications réalisées

### Nouveau fichier

spark/parking_realtime.py

Fonctionnalités :

- Lecture permanente des événements Kafka.
- Traitement par micro-lots avec foreachBatch.
- Intervalle de déclenchement de 10 secondes.
- Maximum de 500 offsets Kafka par micro-lot.
- Conservation des événements bruts dans Bronze.
- Validation des identifiants et des zones.
- Déduplication des événements dans chaque micro-lot.
- Sélection du dernier état de chaque place.
- Protection contre les événements anciens.
- Mise à jour Silver avec Hudi Upsert.
- Calcul des statistiques avec Spark SQL.
- Reprise après redémarrage grâce au checkpoint.

### Fichier corrigé

spark/silver_to_gold.py

Ajout de l'import du module sys, nécessaire
pour l'affichage des erreurs avec sys.stderr.

## 5. Technologies utilisées

| Technologie | Version |
|---|---|
| Apache Spark | 3.5.3 |
| Apache Kafka | 3.9.1 |
| Apache Hudi | 0.15.0 |
| Hadoop AWS | 3.3.4 |
| Java | 11 |
| MinIO | Stockage objet S3 |
| Docker Compose | Déploiement |

## 6. Isolation des données

Les tests ont été effectués dans un environnement
Docker indépendant nommé parking-v5-test.

Les anciens conteneurs et volumes V4 ont été conservés.

Chemins utilisés :

- Bronze : s3a://bronze/realtime/parking_events/
- Silver : s3a://silver/realtime/parking_places/
- Gold : s3a://gold/realtime/parking_statistics/
- Checkpoint : s3a://bronze/checkpoints/parking_realtime_v5/

Les scripts historiques de la V4 restent disponibles.

## 7. Démarrage de l'environnement de test

Depuis CMD sous Windows, dans le dossier du projet,
avec Docker Desktop démarré et un fichier .env valide.

Vérifier que les ports nécessaires sont disponibles
et que les anciens services V4 sont arrêtés.

```cmd
set "COMPOSE_PROJECT_NAME=parking-v5-test"
docker compose config | findstr /C:"container_name:"
docker compose -p parking-v5-test up -d minio minio-init mosquitto kafka spark
docker compose -p parking-v5-test ps -a
```

Vérifier que les noms des conteneurs commencent
par parking-v5-test.

Créer le topic Kafka :

```cmd
docker exec parking-v5-test-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --create --if-not-exists --topic places --partitions 3 --replication-factor 1
```

Vérifier les partitions :

```cmd
docker exec parking-v5-test-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --describe --topic places
```

## 8. Lancement du streaming

Dans CMD :

```cmd
docker exec parking-v5-test-spark /opt/spark/bin/spark-submit --master local[2] --driver-memory 1g --conf spark.executor.heartbeatInterval=60s --conf spark.network.timeout=300s --conf spark.files.fetchTimeout=300s --conf spark.sql.shuffle.partitions=4 --conf spark.serializer=org.apache.spark.serializer.KryoSerializer --conf spark.sql.extensions=org.apache.spark.sql.hudi.HoodieSparkSessionExtension --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.hudi.catalog.HoodieCatalog --packages org.apache.hudi:hudi-spark3.5-bundle_2.12:0.15.0,org.apache.hadoop:hadoop-aws:3.3.4,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,org.postgresql:postgresql:42.7.5 --repositories https://repo.maven.apache.org/maven2 /opt/spark/jobs/parking_realtime.py
```

Le programme reste actif afin de consommer
continuellement les nouveaux événements.

Les paramètres heartbeat et timeout ont été adaptés
après des difficultés d'initialisation du BlockManager.

Deux démarrages réussis ont ensuite été observés.
La cause interne exacte de l'erreur initiale
n'a cependant pas été démontrée.

## 9. Envoi des événements de test

Dans un deuxième terminal CMD :

```cmd
docker exec -it parking-v5-test-kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:29092 --topic places
```

Exemple d'événement :

```json
{"event_id":"demo-001","place_id":"P001","zone":"A","occupied":1,"timestamp":"2026-12-13T15:00:00Z"}
```

Utiliser des identifiants et des timestamps adaptés
aux données déjà présentes dans l'environnement.

## 10. Résultats des tests fonctionnels

Tests réalisés le 13 décembre 2026.

| Micro-lot | Scénario | Résultat |
|---|---|---|
| 1 | Occupation de P001 | Taux de 100 % |
| 2 | Libération de P001 | Taux de 0 % |
| 3 | Place invalide P999 | Événement rejeté de Silver |
| 4 | Événement ancien pour P001 | État récent conservé |
| 5 | Reprise après redémarrage et occupation de P026 | Succès |
| 6 | Événement supplémentaire | Indicateurs inchangés |

Le contenu exact de l'événement du micro-lot 6
n'a pas été vérifié.

Les six micro-lots observés se sont terminés
sans erreur bloquante.

## 11. Résultats finaux

| Zone | Places connues | Occupées | Libres | Taux |
|---|---|---|---|---|
| A | 1 | 0 | 1 | 0 % |
| B | 1 | 1 | 0 | 100 % |
| Total | 2 | 1 | 1 | 50 % |

Ces résultats concernent uniquement les places
connues pendant le test, et non les 100 places
du parking complet.

## 12. Reprise avec checkpoint

Après le traitement du micro-lot 4, le conteneur
Spark a été redémarré sans supprimer les volumes
ni le checkpoint.

Le programme a repris au micro-lot 5.

Les anciens résultats de la zone A ont été conservés
et le nouvel événement de la zone B a été traité.

Aucun retraitement des quatre anciens micro-lots
n'a été observé dans les logs de reprise.

## 13. Performances observées

| Micro-lot | Durée |
|---|---|
| 1 | 73,076 secondes |
| 2 | 28,241 secondes |
| 4 | 11,294 secondes |
| 5 | 72,247 secondes |
| 6 | 14,467 secondes |

Le traitement fonctionne en streaming permanent.

Cependant, les durées observées dépassent parfois
l'intervalle de déclenchement de 10 secondes.

Une latence maximale de 10 secondes ne peut donc
pas être garantie.

## 14. Limites et perspectives

- Optimiser les écritures Hudi et les micro-lots.
- Tester les performances sur les 100 places.
- Ajouter des tests automatisés spécifiques au streaming.
- Tester les doublons et les interruptions en cours
  d'écriture.
- Améliorer la fiabilité des écritures Bronze sur S3.
- Ne pas considérer Bronze, Silver et Gold comme
  une transaction atomique unique.
- Intégrer les nouvelles tables avec PostgreSQL
  et Grafana.
- Coordonner le streaming permanent avec Airflow.
- Automatiser le démarrage du service streaming.
- Éviter plusieurs écritures concurrentes dans
  les mêmes tables Hudi ou le même checkpoint.

## 15. Arrêt de l'environnement de test

Arrêter le producteur Kafka avec Ctrl+C.

Puis arrêter les services de test :

```cmd
docker compose -p parking-v5-test stop
```

Ne pas supprimer les volumes si une reprise
avec checkpoint est nécessaire.

## 16. Conclusion

Cette contribution introduit un traitement Spark
permanent par micro-lots dans Smart Parking V5.

Les tests fonctionnels ont confirmé la réception
continue des événements Kafka, le nettoyage,
les mises à jour Hudi, le calcul des indicateurs
avec Spark SQL et la reprise après redémarrage.

La V4 a été conservée comme version de référence.

L'intégration collective et l'optimisation des
performances constituent les prochaines étapes.
