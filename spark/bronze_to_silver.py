"""Bronze -> Silver : nettoyage, deduplication, dernier etat par place.

Validations ajoutees (sans changer la structure Hudi) :
- place_id doit etre P001 a P100 ;
- la zone doit correspondre au numero de place (1-25 A, 26-50 B,
  51-75 C, 76-100 D) ;
- occupied est 0 ou 1, champs essentiels non nuls, timestamps UTC.
Les evenements invalides sont comptes et abandonnes (jamais ecrits
en Silver) ; le nombre de places distinctes est journalise, avec
un avertissement si les 100 places ne sont pas toutes connues.
"""
import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_timestamp, row_number, when
from pyspark.sql.window import Window

# Initialisation de Spark
spark = SparkSession.builder \
    .appName("SmartParking-Bronze-Silver") \
    .config(
        "spark.serializer",
        "org.apache.spark.serializer.KryoSerializer"
    ) \
    .config("spark.sql.session.timeZone", "UTC") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# Configuration MinIO
hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()

hadoop_conf.set("fs.s3a.endpoint", "http://minio:9000")
hadoop_conf.set("fs.s3a.access.key", os.environ["MINIO_ROOT_USER"])
hadoop_conf.set("fs.s3a.secret.key", os.environ["MINIO_ROOT_PASSWORD"])
hadoop_conf.set("fs.s3a.path.style.access", "true")
hadoop_conf.set("fs.s3a.connection.ssl.enabled", "false")

# Lecture des donnees Bronze
schema = """
    event_id STRING,
    place_id STRING,
    zone STRING,
    occupied INT,
    timestamp STRING
"""

bronze_df = spark.read \
    .schema(schema) \
    .json("s3a://bronze/parking_events/")

# Nettoyage des donnees
brut = bronze_df.count()
print("Evenements Bronze lus :", brut)

clean_df = bronze_df \
    .withColumn("timestamp", to_timestamp("timestamp")) \
    .withColumn("numero_place", col("place_id").substr(2, 3).cast("int")) \
    .withColumn(
        "zone_attendue",
        when(col("numero_place").between(1, 25), "A")
        .when(col("numero_place").between(26, 50), "B")
        .when(col("numero_place").between(51, 75), "C")
        .when(col("numero_place").between(76, 100), "D")
    ) \
    .filter(
        col("event_id").isNotNull() &
        col("place_id").isNotNull() &
        col("timestamp").isNotNull() &
        col("zone").isin("A", "B", "C", "D") &
        col("occupied").isin(0, 1) &
        col("numero_place").between(1, 100) &
        (col("zone") == col("zone_attendue"))
    ) \
    .drop("numero_place", "zone_attendue") \
    .dropDuplicates(["event_id"])

valides = clean_df.count()
print("Evenements valides apres nettoyage :", valides)
if valides < brut:
    print(f"ATTENTION : {brut - valides} evenement(s) invalide(s) abandonne(s).", file=sys.stderr)

# Recuperation du dernier etat de chaque place
window = Window.partitionBy("place_id") \
    .orderBy(col("timestamp").desc(), col("event_id").desc())

silver_df = clean_df \
    .withColumn("rn", row_number().over(window)) \
    .filter(col("rn") == 1) \
    .drop("rn")

# Configuration Apache Hudi
hudi_options = {
    "hoodie.table.name": "parking_places",
    "hoodie.datasource.write.recordkey.field": "place_id",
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

# Ecriture dans Silver
silver_df.write \
    .format("hudi") \
    .options(**hudi_options) \
    .mode("append") \
    .save("s3a://silver/parking_places/")

print("Zone Silver alimentee avec succes")

# Verification de la table Hudi
resultat = spark.read \
    .format("hudi") \
    .load("s3a://silver/parking_places/")

resultat.select(
    "place_id", "zone", "occupied", "timestamp"
).orderBy("place_id").show(20, truncate=False)

nb_places = resultat.count()
print("Nombre de places :", nb_places)
if nb_places != 100:
    print(f"ATTENTION : {nb_places} place(s) connue(s) sur 100 attendues "
          "(donnees initiales incompletes ou simulation en cours).", file=sys.stderr)
# Une seule ligne par place dans l'etat courant.
doublons = resultat.groupBy("place_id").count().filter(col("count") > 1).count()
if doublons:
    print(f"ERREUR : {doublons} place(s) avec plusieurs lignes en Silver.", file=sys.stderr)
    raise SystemExit(1)

spark.stop()