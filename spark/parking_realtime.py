
"""Smart Parking V5 - Traitement continu Kafka, Bronze, Silver et Gold."""

import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window


# ==========================================
# 1. CONFIGURATION
# ==========================================

KAFKA_SERVER = os.getenv("KAFKA_INTERNAL_SERVER", "kafka:29092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "places")

# Chemins isoles pour proteger la V4
BRONZE_PATH = "s3a://bronze/realtime/parking_events/"
SILVER_PATH = "s3a://silver/realtime/parking_places/"
GOLD_PATH = "s3a://gold/realtime/parking_statistics/"

CHECKPOINT_PATH = (
    "s3a://bronze/checkpoints/parking_realtime_v5/"
)

SCHEMA = """
    event_id STRING,
    place_id STRING,
    zone STRING,
    occupied INT,
    timestamp STRING
"""


# ==========================================
# 2. INITIALISATION SPARK
# ==========================================

spark = (
    SparkSession.builder
    .appName("SmartParking-Realtime-V5")
    .config(
        "spark.serializer",
        "org.apache.spark.serializer.KryoSerializer"
    )
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


# ==========================================
# 3. CONFIGURATION MINIO
# ==========================================

hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()

hadoop_conf.set(
    "fs.s3a.endpoint",
    "http://minio:9000"
)

hadoop_conf.set(
    "fs.s3a.access.key",
    os.environ["MINIO_ROOT_USER"]
)

hadoop_conf.set(
    "fs.s3a.secret.key",
    os.environ["MINIO_ROOT_PASSWORD"]
)

hadoop_conf.set("fs.s3a.path.style.access", "true")
hadoop_conf.set("fs.s3a.connection.ssl.enabled", "false")


# ==========================================
# 4. CONFIGURATION HUDI
# ==========================================

def hudi_options(table_name, record_key):

    return {
        "hoodie.table.name": table_name,

        "hoodie.datasource.write.recordkey.field":
            record_key,

        "hoodie.datasource.write.precombine.field":
            "timestamp",

        "hoodie.datasource.write.operation":
            "upsert",

        "hoodie.datasource.write.table.type":
            "COPY_ON_WRITE",

        "hoodie.datasource.write.keygenerator.class":
            "org.apache.hudi.keygen.NonpartitionedKeyGenerator",

        "hoodie.datasource.write.partitionpath.field":
            "",

        "hoodie.insert.shuffle.parallelism": "2",

        "hoodie.upsert.shuffle.parallelism": "2",

        "hoodie.metadata.enable": "false"
    }


def hudi_exists(path):

    jpath = spark._jvm.org.apache.hadoop.fs.Path(
        path.rstrip("/") + "/.hoodie"
    )

    filesystem = jpath.getFileSystem(hadoop_conf)

    return filesystem.exists(jpath)


# ==========================================
# 5. NETTOYAGE DES EVENEMENTS
# ==========================================

def clean_events(batch_df):

    events = (
        batch_df
        .select(
            F.from_json(
                F.col("value"),
                SCHEMA
            ).alias("event")
        )
        .select("event.*")
        .withColumn(
            "timestamp",
            F.to_timestamp("timestamp")
        )
        .withColumn(
            "numero_place",
            F.col("place_id").substr(2, 3).cast("int")
        )
        .withColumn(
            "zone_attendue",
            F.when(
                F.col("numero_place").between(1, 25), "A"
            )
            .when(
                F.col("numero_place").between(26, 50), "B"
            )
            .when(
                F.col("numero_place").between(51, 75), "C"
            )
            .when(
                F.col("numero_place").between(76, 100), "D"
            )
        )
        .filter(
            F.col("event_id").isNotNull()
            & (F.length(F.trim("event_id")) > 0)
            & F.col("place_id").rlike("^P[0-9]{3}$")
            & F.col("timestamp").isNotNull()
            & F.col("occupied").isin(0, 1)
            & F.col("numero_place").between(1, 100)
            & (F.col("zone") == F.col("zone_attendue"))
        )
        .drop("numero_place", "zone_attendue")
        .dropDuplicates(["event_id"])
    )

    return events


# ==========================================
# 6. DERNIER ETAT PAR PLACE
# ==========================================

def latest_state(events):

    window = (
        Window.partitionBy("place_id")
        .orderBy(
            F.col("timestamp").desc(),
            F.col("event_id").desc()
        )
    )

    return (
        events
        .withColumn("rn", F.row_number().over(window))
        .filter(F.col("rn") == 1)
        .drop("rn")
    )


# ==========================================
# 7. MISE A JOUR DE SILVER
# ==========================================

def update_silver(events):

    latest = latest_state(events)

    # Eviter qu'un ancien evenement remplace
    # un etat plus recent deja present dans Hudi.

    if hudi_exists(SILVER_PATH):

        previous = (
            spark.read.format("hudi")
            .load(SILVER_PATH)
            .select("place_id", "timestamp", "event_id")
        )

        latest = (
            latest.alias("n")
            .join(
                previous.alias("p"),
                F.col("n.place_id") == F.col("p.place_id"),
                "left"
            )
            .filter(
                F.col("p.place_id").isNull()
                | (
                    F.col("n.timestamp")
                    > F.col("p.timestamp")
                )
                | (
                    (
                        F.col("n.timestamp")
                        == F.col("p.timestamp")
                    )
                    & (
                        F.col("n.event_id")
                        > F.col("p.event_id")
                    )
                )
            )
            .select("n.*")
        )

    latest = latest.cache()

    try:

        if latest.count() > 0:

            (
                latest.write
                .format("hudi")
                .options(
                    **hudi_options(
                        "parking_places_realtime",
                        "place_id"
                    )
                )
                .mode("append")
                .save(SILVER_PATH)
            )

    finally:
        latest.unpersist()


# ==========================================
# 8. STATISTIQUES GOLD AVEC SPARK SQL
# ==========================================

def update_gold():

    silver = (
        spark.read
        .format("hudi")
        .load(SILVER_PATH)
    )

    silver.createOrReplaceTempView("parking_current")

    gold = spark.sql("""
        SELECT
            zone,
            COUNT(place_id) AS total_places,
            SUM(occupied) AS places_occupees,
            COUNT(place_id) - SUM(occupied)
                AS places_libres,
            ROUND(
                SUM(occupied) * 100.0 / COUNT(place_id),
                2
            ) AS taux_occupation,
            CURRENT_TIMESTAMP() AS timestamp
        FROM parking_current
        GROUP BY zone
    """)

    gold = gold.cache()

    try:

        (
            gold.write
            .format("hudi")
            .options(
                **hudi_options(
                    "parking_statistics_realtime",
                    "zone"
                )
            )
            .mode("append")
            .save(GOLD_PATH)
        )

        print("STATISTIQUES ACTUALISEES")

        gold.orderBy("zone").show(truncate=False)

    finally:
        gold.unpersist()


# ==========================================
# 9. TRAITEMENT DE CHAQUE MICRO-LOT
# ==========================================

def process_batch(batch_df, batch_id):

    batch_df = batch_df.cache()

    try:

        total = batch_df.count()

        if total == 0:
            return

        print(
            f"Micro-lot {batch_id} : "
            f"{total} evenement(s)"
        )

        # BRONZE : conserver les messages bruts.
        # Un repertoire par micro-lot permet de
        # rejouer le meme lot sans ajouter une copie.

        batch_path = (
            f"{BRONZE_PATH}batch_{batch_id}/"
        )

        (
            batch_df.select("value")
            .write
            .mode("overwrite")
            .text(batch_path)
        )

        # SILVER : nettoyage et mise a jour.

        clean = clean_events(batch_df).cache()

        try:

            valid = clean.count()

            print(f"Evenements valides : {valid}")

            print(
                f"Invalides ou doublons : "
                f"{total - valid}"
            )

            if valid > 0:
                update_silver(clean)

        finally:
            clean.unpersist()

        # GOLD : recalcul des statistiques courantes.

        if hudi_exists(SILVER_PATH):
            update_gold()

        print(f"Micro-lot {batch_id} termine")

    finally:
        batch_df.unpersist()


# ==========================================
# 10. LECTURE CONTINUE DE KAFKA
# ==========================================

kafka_stream = (
    spark.readStream
    .format("kafka")
    .option(
        "kafka.bootstrap.servers",
        KAFKA_SERVER
    )
    .option("subscribe", KAFKA_TOPIC)
    .option("startingOffsets", "earliest")
    .option("maxOffsetsPerTrigger", "500")
    .load()
)

messages = kafka_stream.select(
    F.col("value").cast("string").alias("value")
)


# ==========================================
# 11. DEMARRAGE DU STREAMING PERMANENT
# ==========================================

print("Demarrage Smart Parking Realtime V5")

try:

    query = (
        messages.writeStream
        .outputMode("append")
        .foreachBatch(process_batch)
        .option(
            "checkpointLocation",
            CHECKPOINT_PATH
        )
        .trigger(processingTime="10 seconds")
        .start()
    )

    query.awaitTermination()

finally:
    spark.stop()
