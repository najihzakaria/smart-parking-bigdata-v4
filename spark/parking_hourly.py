"""Statistiques horaires — Smart Parking Big Data.

Lecture historique depuis Bronze (et NON depuis Silver) : ce script
reapplique le nettoyage sur les evenements bruts.

Serie horaire CONTINUE (correction V4) : la V3 ne creait des lignes
que pour les heures contenant au moins un evenement. Une heure sans
aucun evenement disparaissait donc des statistiques. Ce script
genere maintenant toutes les heures de la periode pertinente, de
l'heure minimale observee a l'heure maximale observee, et reporte
le dernier etat connu de chaque place dans chaque heure.

- Pour chaque heure de la plage et chaque place DEJA observee au
  moins une fois, on retient le DERNIER ETAT CONNU a la fin de
  cette heure (dernier evenement <= fin d'heure).
- Une place n'est JAMAIS inventee avant sa premiere observation :
  avant cela, elle est absente de l'heure (pas comptee comme libre).
- Un etat FUTUR n'est jamais reporte dans une heure PASSEE : la
  grille s'arrete a l'heure maximale observee (max_heure) ; aucune
  heure posterieure n'est generee.
- CAP DE PROTECTION : la serie est bornee aux 60 derniers jours.
  La premiere heure retenue est max(min_heure, max_heure - 60 jours).
  Sans ce cap, un historique tres long (ou une erreur d'horodatage
  tres ancienne) ferait exploser le nombre de lignes
  (places x heures) et le temps de calcul. Le cap est journalise
  quand il s'applique.

Indicateurs (par heure et par zone, 25 places par zone) :
- total_places_observees : places ayant emis un evenement PENDANT
  cette heure (numerateur de couverture_pct) ;
- places_connues : places dont le dernier etat est connu a la fin
  de l'heure (denominateur du taux d'occupation) ;
- places_inconnues : 25 - places_connues, places dont l'etat reste
  inconnu a la fin de l'heure (jamais observees jusque-la) ;
- couverture_pct = total_places_observees / 25 * 100 (definition
  conservee, pour compatibilite avec le dashboard) ;
- heure_complete : vraie si l'heure est entierement ecoulee
  (heure < heure courante), fausse pour l'heure en cours
  (donnees partielles).
Le filtre de couverture a 80 % dans Grafana reste un CHOIX DE
PROJET, pas une garantie scientifique de representativite.

Fuseau horaire : UTC partout (spark.sql.session.timeZone=UTC,
timestamps des evenements convertis en UTC).

Compatibilite / migration (non destructive) : les colonnes
places_connues, places_inconnues et heure_complete sont ADDITIVES.
Les lignes Hudi anciennes gardent des valeurs NULL pour ces
colonnes jusqu'a leur prochaine re-ecriture (chaque run re-ecrit
les heures concernees, avec precombine sur timestamp ; la cle
Hudi statistic_id = zone_heure est inchangee). L'export
PostgreSQL recree les tables avec les nouvelles colonnes
(staging + swap, voir export_to_postgres.py). Aucune ancienne
ligne n'est supprimee par ce script.
"""
import os
import sys
from datetime import timedelta
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, to_timestamp, date_trunc,
    row_number, count, sum, round,
    concat_ws, current_timestamp, lit,
    last, when,
)
from pyspark.sql.window import Window

# Cap de la serie horaire : 60 jours maximum (protection contre
# l'explosion du nombre de lignes places x heures).
CAP_JOURS = 60

# Initialisation de Spark
spark = SparkSession.builder \
    .appName("SmartParking-Hourly-Statistics") \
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

# Schema des donnees Bronze
schema = """
    event_id STRING,
    place_id STRING,
    zone STRING,
    occupied INT,
    timestamp STRING
"""

# Lecture des evenements historiques (Bronze)
bronze_df = spark.read \
    .schema(schema) \
    .json("s3a://bronze/parking_events/")

# Nettoyage des donnees (memes regles que bronze_to_silver)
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

nb_evenements = clean_df.count()
print("Evenements Bronze valides :", nb_evenements)
if nb_evenements == 0:
    print("ATTENTION : aucun evenement valide dans Bronze, rien a calculer.", file=sys.stderr)
    spark.stop()
    raise SystemExit(0)

# Dernier etat observe de chaque place pendant chaque heure
hourly_df = clean_df.withColumn("heure", date_trunc("hour", col("timestamp")))
window_obs = Window.partitionBy("heure", "place_id").orderBy(
    col("timestamp").desc(), col("event_id").desc()
)
observed_df = hourly_df \
    .withColumn("rn", row_number().over(window_obs)) \
    .filter(col("rn") == 1) \
    .drop("rn") \
    .withColumn("observee", lit(1))

# Serie horaire CONTINUE : de l'heure minimale observee a l'heure
# maximale observee, bornee aux CAP_JOURS derniers jours.
# La grille s'arrete a max_heure : aucun etat futur n'est reporte
# dans une heure passee, et aucune heure future n'est inventee.
bornes = hourly_df.agg({"heure": "min"}).collect()[0][0], \
    hourly_df.agg({"heure": "max"}).collect()[0][0]
min_heure, max_heure = bornes
debut_serie = max(min_heure, max_heure - timedelta(days=CAP_JOURS))
if debut_serie > min_heure:
    print(f"Serie bornee aux {CAP_JOURS} derniers jours : "
          f"heures avant {debut_serie} ignorees "
          f"(min observee : {min_heure}).", file=sys.stderr)
nb_heures = int((max_heure - debut_serie).total_seconds() // 3600) + 1
print(f"Serie horaire continue : {nb_heures} heure(s), "
      f"de {debut_serie} a {max_heure} (UTC).")
heures_df = spark.createDataFrame(
    [(debut_serie + timedelta(hours=i),) for i in range(nb_heures)],
    ["heure"],
)

# Grille complete : toutes les heures de la serie x toutes les
# places deja observees au moins une fois.
places_df = clean_df.select("place_id", "zone").distinct()
grille_df = places_df.crossJoin(heures_df)

# Report d'etat : dernier etat connu a la fin de chaque heure.
# La fenetre ne porte que sur les heures de la grille (<= max_heure),
# donc aucun etat futur ne peut etre reporte dans une heure passee.
window_ff = Window.partitionBy("place_id").orderBy("heure") \
    .rowsBetween(Window.unboundedPreceding, Window.currentRow)
etat_df = grille_df \
    .join(observed_df, ["place_id", "zone", "heure"], "left") \
    .withColumn("occupied_connu", last(col("occupied"), ignorenulls=True).over(window_ff)) \
    .filter(col("occupied_connu").isNotNull()) \
    .withColumn("observee", when(col("observee").isNull(), lit(0)).otherwise(col("observee")))

# Statistiques par heure et par zone
statistics = etat_df.groupBy("heure", "zone").agg(
    count("place_id").alias("places_connues"),
    sum("occupied_connu").alias("places_occupees"),
    sum("observee").alias("total_places_observees"),
)
statistics = statistics \
    .withColumn(
        "places_inconnues",
        lit(25) - col("places_connues"),
    ) \
    .withColumn("places_libres", col("places_connues") - col("places_occupees")) \
    .withColumn(
        "taux_occupation",
        round(col("places_occupees") / col("places_connues") * 100, 2),
    ) \
    .withColumn(
        "couverture_pct",
        round(col("total_places_observees") / 25 * 100, 2),
    ) \
    .withColumn(
        "heure_complete",
        col("heure") < date_trunc("hour", current_timestamp()),
    ) \
    .withColumn(
        "statistic_id",
        concat_ws("_", col("zone"), col("heure").cast("string")),
    ) \
    .withColumn("timestamp", current_timestamp())

# Verifications : taux 0-100, sommes coherentes, heures partielles signalees.
for r in statistics.collect():
    if not (0 <= r["taux_occupation"] <= 100):
        print(f"ERREUR : taux hors [0, 100] pour {r['zone']} / {r['heure']}.", file=sys.stderr)
        raise SystemExit(1)
    if r["places_occupees"] + r["places_libres"] != r["places_connues"]:
        print(f"ERREUR : sommes incoherentes pour {r['zone']} / {r['heure']}.", file=sys.stderr)
        raise SystemExit(1)
    if r["places_connues"] + r["places_inconnues"] != 25:
        print(f"ERREUR : connues + inconnues != 25 pour {r['zone']} / {r['heure']}.", file=sys.stderr)
        raise SystemExit(1)
    if r["couverture_pct"] < 80:
        print(f"ATTENTION : couverture {r['couverture_pct']} % (< 80 %) pour "
              f"{r['zone']} / {r['heure']} (heure {'complete' if r['heure_complete'] else 'en cours / partielle'}).",
              file=sys.stderr)
# Compatibilite avec le schema Hudi historique
from pyspark.sql.functions import when, lit

for nom in ["places_connues", "places_inconnues"]:
    statistics = statistics.withColumn(
        nom,
        when(col(nom).isNotNull(), col(nom))
        .otherwise(lit(None).cast("long"))
    )

# Conserver l'ordre historique des colonnes
statistics = statistics.select(
    "heure",
    "zone",
    "total_places_observees",
    "places_occupees",
    "places_libres",
    "taux_occupation",
    "statistic_id",
    "couverture_pct",
    "timestamp",
    "places_connues",
    "places_inconnues",
    "heure_complete"
)

statistics.printSchema()

# Configuration Apache Hudi
hudi_options = {
    "hoodie.table.name": "parking_hourly",
    "hoodie.datasource.write.recordkey.field": "statistic_id",
    "hoodie.datasource.write.precombine.field": "timestamp",
    # Evolution de schema explicite : les colonnes V4 (places_connues,
    # places_inconnues, heure_complete) sont ADDITIVES. Les anciennes
    # lignes gardent NULL pour ces colonnes jusqu'a leur reecriture.
    "hoodie.datasource.write.schema.evolution.enable": "true",
    "hoodie.datasource.write.operation": "upsert",
    "hoodie.datasource.write.table.type": "COPY_ON_WRITE",
    "hoodie.datasource.write.keygenerator.class":
        "org.apache.hudi.keygen.NonpartitionedKeyGenerator",
    "hoodie.datasource.write.partitionpath.field": "",
    "hoodie.insert.shuffle.parallelism": "2",
    "hoodie.upsert.shuffle.parallelism": "2",
    "hoodie.metadata.enable": "false"
}

# Stockage des statistiques horaires dans Gold
statistics.write \
    .format("hudi") \
    .options(**hudi_options) \
    .mode("append") \
    .save("s3a://gold/parking_hourly/")

print("Statistiques horaires enregistrees avec succes")

# Affichage des resultats
statistics.orderBy("heure", "zone").show(50, truncate=False)

print("Nombre de statistiques :", statistics.count())

spark.stop()
