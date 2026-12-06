"""Kafka -> MinIO Bronze (Spark Structured Streaming, mode availableNow).

Traitement PERIODIQUE, pas du streaming permanent en temps reel :
le DAG Airflow declenche ce job toutes les 15 minutes ; chaque
execution traite les messages disponibles puis s'arrete.

Offsets / checkpoints : lecture avec startingOffsets=earliest, mais
la reprise effective utilise le checkpoint conserve dans
s3a://bronze/checkpoints/kafka_to_bronze/. Ne JAMAIS supprimer ce
checkpoint : sa suppression ferait repartir la lecture depuis
earliest et dupliquerait les evenements Bronze (la deduplication
en aval, sur event_id, limiterait les degats en Silver, mais les
fichiers Bronze contiendraient des doublons). Si les donnees Kafka
sont perdues (ancien volume sans persistance), les offsets du
checkpoint ne correspondent plus au topic : il faut alors verifier
la coherence (voir docs/BACKUP_RESTORE.md) avant de relancer.
"""
import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

# Initialisation de Spark
spark = SparkSession.builder \
    .appName("SmartParking-Kafka-Bronze") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# Configuration MinIO (identifiants obligatoires, via variables
# d'environnement ; un message clair si elles sont absentes).
for _var in ("MINIO_ROOT_USER", "MINIO_ROOT_PASSWORD"):
    if not os.environ.get(_var):
        print(f"ERREUR : variable d'environnement {_var} absente.", file=sys.stderr)
        raise SystemExit(1)

hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()

hadoop_conf.set("fs.s3a.endpoint", "http://minio:9000")
hadoop_conf.set("fs.s3a.access.key", os.environ["MINIO_ROOT_USER"])
hadoop_conf.set("fs.s3a.secret.key", os.environ["MINIO_ROOT_PASSWORD"])
hadoop_conf.set("fs.s3a.path.style.access", "true")
hadoop_conf.set("fs.s3a.connection.ssl.enabled", "false")
hadoop_conf.set(
    "fs.s3a.impl",
    "org.apache.hadoop.fs.s3a.S3AFileSystem"
)

# Lecture des messages Kafka en continu
kafka_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:29092") \
    .option("subscribe", "places") \
    .option("startingOffsets", "earliest") \
    .load()

# Recuperation des donnees brutes
bronze_df = kafka_df.select(
    col("value").cast("string").alias("value")
)

# Stockage dans la zone Bronze de MinIO
query = bronze_df.writeStream \
    .format("text") \
    .outputMode("append") \
    .option("path", "s3a://bronze/parking_events/") \
    .option(
        "checkpointLocation",
        "s3a://bronze/checkpoints/kafka_to_bronze/"
    ) \
    .trigger(availableNow=True) \
    .start()

print("Streaming Kafka vers MinIO Bronze demarre")

query.awaitTermination()