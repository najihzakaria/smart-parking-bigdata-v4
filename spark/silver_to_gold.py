import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, count, sum, round, current_timestamp, lit
)

# Initialisation de Spark
spark = SparkSession.builder \
    .appName("SmartParking-Silver-Gold") \
    .config(
        "spark.serializer",
        "org.apache.spark.serializer.KryoSerializer"
    ) \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# Configuration MinIO
hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()

hadoop_conf.set("fs.s3a.endpoint", "http://minio:9000")
hadoop_conf.set("fs.s3a.access.key", os.environ["MINIO_ROOT_USER"])
hadoop_conf.set("fs.s3a.secret.key", os.environ["MINIO_ROOT_PASSWORD"])
hadoop_conf.set("fs.s3a.path.style.access", "true")
hadoop_conf.set("fs.s3a.connection.ssl.enabled", "false")

# Lecture de la table Silver
silver_df = spark.read \
    .format("hudi") \
    .load("s3a://silver/parking_places/")

# Calcul des indicateurs par zone
gold_df = silver_df.groupBy("zone").agg(
    count("place_id").alias("total_places"),
    sum("occupied").alias("places_occupees")
)

gold_df = gold_df.withColumn(
    "places_libres",
    col("total_places") - col("places_occupees")
).withColumn(
    "taux_occupation",
    round(
        col("places_occupees") / col("total_places") * 100,
        2
    )
).withColumn(
    "timestamp", current_timestamp()
)

# Configuration Apache Hudi
hudi_options = {
    "hoodie.table.name": "parking_statistics",
    "hoodie.datasource.write.recordkey.field": "zone",
    "hoodie.datasource.write.precombine.field": "timestamp",
    "hoodie.datasource.write.operation": "upsert",
    "hoodie.datasource.write.table.type": "COPY_ON_WRITE",
    "hoodie.datasource.write.keygenerator.class":
        "org.apache.hudi.keygen.NonpartitionedKeyGenerator",
    "hoodie.datasource.write.partitionpath.field": "",
    "hoodie.insert.shuffle.parallelism": "2",
    "hoodie.upsert.shuffle.parallelism": "2",
    "hoodie.metadata.enable": "false"
}

# Stockage des statistiques dans Gold
gold_df.write \
    .format("hudi") \
    .options(**hudi_options) \
    .mode("append") \
    .save("s3a://gold/parking_statistics/")

# Verifications de coherence (sans changer les indicateurs) :
# 4 zones, total <= 25 par zone, sommes et taux 0-100 %.
# total_places = places CONNUES, pas forcement 25 : une zone avec
# moins de 25 places connues est INCOMPLETE, ses places manquantes
# ne sont PAS des places libres.
zones = [r["zone"] for r in gold_df.select("zone").collect()]
if sorted(zones) != ["A", "B", "C", "D"]:
    print(f"ATTENTION : zones presentes {sorted(zones)} (attendu A, B, C, D).", file=sys.stderr)
for r in gold_df.collect():
    if not (0 <= r["places_occupees"] <= r["total_places"] <= 25):
        print(f"ERREUR : zone {r['zone']} incoherente : {r.asDict()}", file=sys.stderr)
        raise SystemExit(1)
    if r["places_occupees"] + r["places_libres"] != r["total_places"]:
        print(f"ERREUR : zone {r['zone']} : occupees + libres != total.", file=sys.stderr)
        raise SystemExit(1)
    if not (0 <= r["taux_occupation"] <= 100):
        print(f"ERREUR : zone {r['zone']} : taux hors [0, 100].", file=sys.stderr)
        raise SystemExit(1)
    if r["total_places"] < 25:
        print(f"ATTENTION : zone {r['zone']} incomplete ({r['total_places']}/25 places connues).", file=sys.stderr)

print("Zone Gold alimentee avec succes")

# Affichage des statistiques par zone
print("STATISTIQUES PAR ZONE")

gold_df.orderBy("zone").show(truncate=False)

# Calcul des statistiques globales
global_df = gold_df.agg(
    sum("total_places").alias("total_places"),
    sum("places_occupees").alias("places_occupees"),
    sum("places_libres").alias("places_libres")
).withColumn(
    "taux_occupation",
    round(
        col("places_occupees") / col("total_places") * 100,
        2
    )
)

print("STATISTIQUES GLOBALES")

global_df.show(truncate=False)

spark.stop()