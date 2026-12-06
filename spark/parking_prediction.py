"""Prediction de l'occupation — Smart Parking Big Data.

Strategie HYBRIDE (audit) :
- Source PRIORITAIRE : les statistiques horaires collectees par le
  pipeline (table Hudi parking_hourly, Gold), SI l'historique est
  suffisamment riche et de qualite suffisante (criteres ci-dessous).
- SECOURS : historique synthetique de 30 jours genere dans le code
  (seed 42), CLAIREMENT identifie comme tel.
- Les deux sources ne sont JAMAIS melangees silencieusement : la
  colonne source_donnees vaut "pipeline" ou "synthetic", les logs
  et les metriques indiquent la source utilisee.
- Les metriques obtenues sur donnees synthetiques ne sont JAMAIS
  presentees comme des performances sur donnees reelles.

Identification des lots (contrat V4) :
- batch_id = YYYYMMDDHHMMSS-<8 caracteres hex>, unique par run
  (horodatage a la seconde + alea). Deux runs dans la meme heure
  ne partagent donc plus jamais un identifiant.
- Si la variable d'environnement PREDICTION_BATCH_ID est definie,
  elle est utilisee telle quelle : un retry du meme run (Airflow)
  reproduit alors exactement le meme lot (idempotent).
- prediction_id = "<zone>_<date>_<batch_id>" ; la cle Hudi est
  prediction_id. Un retry du meme batch ecrase exactement ses
  propres lignes ; un nouveau run cree un nouveau lot sans
  ecraser les anciens.
- Politique de conservation : TOUS les lots sont conserves dans
  Hudi (historique d'evaluation). Grafana et les tests ne
  selectionnent que le DERNIER LOT COMPLET :
  batch_id = (SELECT batch_id FROM parking_predictions
              GROUP BY batch_id HAVING COUNT(*) = 96
              ORDER BY MAX(timestamp) DESC LIMIT 1).
- Migration (non destructive) : les lignes V3 ont un prediction_id
  de l'ancien format ("<zone>_<date>", sans batch_id) et un
  batch_id au format YYYYMMDDHHMM. Elles restent valides et
  consultables par batch_id, ne sont jamais ecrasees par les runs
  V4, et ne sont plus selectionnees par le filtre "dernier lot
  complet" des qu'un lot V4 complet existe (son MAX(timestamp)
  est plus recent). Aucune ancienne ligne n'est supprimee.

Qualite des donnees d'entrainement (controle PAR ZONE) :
- Seules les heures COMPLETES (heure_complete = true) et bien
  couvertes (couverture_pct >= 80) sont retenues.
- Chaque zone doit avoir >= 336 heures distinctes retenues
  (14 jours) ET >= 80 % de ses lignes (heures completes) avec
  couverture_pct >= 80. Sinon, repli synthetique, avec la raison
  journalisee pour chaque zone en echec.
- Continuite : si un trou > 24 h existe dans l'historique retenu,
  un avertissement explicite est journalise (le modele reste
  entraine, mais la lacune est signalee).
- Train et test doivent contenir chacun >= 50 lignes, sinon repli
  synthetique.

Metriques : RMSE, MAE, R2 et comparaison a une reference simple
(moyenne des places libres par zone sur le train). R2 n'est
calcule que si la variance des labels du test est non nulle ;
sinon r2 = None et le log indique "R2 non defini (variance
nulle)". Un R2 NaN n'est jamais affiche comme preuve de
performance.

Modele : RandomForestRegressor (Spark MLlib), features zone_id,
heure (0-23), jour (lundi=0 .. dimanche=6, coherent entre les
donnees d'entrainement et les dates futures). Separation
chronologique train/test (80 % / 20 % les plus recents, sans fuite).

Horizon glissant de 24 h (UTC) : premiere prediction = prochaine
heure entiere, derniere = 24e heure suivante, une prediction par
heure et par zone, soit exactement 96 predictions par lot.
"""
import math
import os
import random
import secrets
import sys
from datetime import datetime, timedelta, timezone

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, round, current_timestamp,
    greatest, least, lit, concat_ws,
    hour, dayofweek, countDistinct, avg, when,
)
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import RandomForestRegressor
from pyspark.ml.evaluation import RegressionEvaluator

# Initialisation de Spark
spark = SparkSession.builder \
    .appName("SmartParking-Prediction") \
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

maintenant = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)

# Identifiant de lot unique par run (contrat V4). PREDICTION_BATCH_ID
# permet un retry idempotent du meme run (meme lot, memes prediction_id).
_batch_env = os.environ.get("PREDICTION_BATCH_ID", "").strip()
if _batch_env:
    batch_id = _batch_env
    print(f"batch_id fourni par PREDICTION_BATCH_ID : {batch_id} (retry idempotent)")
else:
    batch_id = datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S") + "-" + secrets.token_hex(4)
zones = ["A", "B", "C", "D"]
zone_id_map = {"A": 0, "B": 1, "C": 2, "D": 3}

# ------------------------------------------------------------------
# 1. Chargement de l'historique : pipeline si possible, sinon synthetique
# ------------------------------------------------------------------
def charger_historique_pipeline():
    """Retourne (df, raison) ou (None, raison) si insuffisant.

    Controles PAR ZONE, sur les heures completes uniquement :
    - >= 336 heures distinctes retenues par zone (14 jours) ;
    - >= 80 % des lignes completes de la zone avec couverture >= 80.
    Les heures incompletes et les lignes de couverture < 80 % sont
    exclues de l'entrainement. La continuite est verifiee
    (avertissement si un trou > 24 h).
    """
    try:
        hourly = spark.read.format("hudi").load("s3a://gold/parking_hourly/")
    except Exception as exc:  # noqa: BLE001 - table absente ou illisible
        return None, f"table parking_hourly illisible : {exc}"
    for colonne in ("heure", "zone", "places_libres", "couverture_pct", "heure_complete"):
        if colonne not in hourly.columns:
            return None, (f"colonne manquante dans parking_hourly : {colonne} "
                          f"(table anterieure a la V4 ? relancer parking_hourly)")

    # Heures completes uniquement : les heures incompletes (heure en
    # cours) et les lignes NULL sont exclues de l'entrainement.
    completes = hourly.filter(col("heure_complete") == True)  # noqa: E712 - comparaison Spark
    if completes.count() == 0:
        return None, "aucune heure complete dans parking_hourly"

    # Controles par zone : heures distinctes ET part de lignes bien couvertes.
    par_zone = completes.groupBy("zone").agg(
        countDistinct("heure").alias("nb_heures"),
        avg(when(col("couverture_pct") >= 80, lit(1)).otherwise(lit(0))).alias("part_couverture_ok"),
    ).collect()
    zones_vues = {r["zone"] for r in par_zone}
    raisons = []
    for zone in zones:
        ligne = next((r for r in par_zone if r["zone"] == zone), None)
        if ligne is None:
            raisons.append(f"zone {zone} : aucune heure complete")
            continue
        if ligne["nb_heures"] < 336:
            raisons.append(f"zone {zone} : {ligne['nb_heures']} heures distinctes (< 336, soit 14 jours)")
        part = ligne["part_couverture_ok"]
        if part is None or part < 0.8:
            raisons.append(f"zone {zone} : couverture ok {part} (< 0.8)")
    if zones_vues != set(zones):
        raisons.append(f"zones presentes : {sorted(zones_vues)} (attendu A, B, C, D)")
    if raisons:
        return None, "qualite insuffisante par zone — " + " ; ".join(raisons)

    retenu = completes.filter(
        (col("couverture_pct") >= 80) &
        col("places_libres").isNotNull()
    )
    nb_retenu = retenu.count()
    if nb_retenu == 0:
        return None, "aucune ligne retenue apres filtrage couverture >= 80 %"

    # Continuite : avertissement si un trou > 24 h dans l'historique retenu.
    heures_triees = sorted(
        r[0] for r in retenu.select("heure").distinct().collect()
    )
    plus_gros_trou_h = 0
    for prec, suiv in zip(heures_triees, heures_triees[1:]):
        trou_h = (suiv - prec).total_seconds() / 3600
        plus_gros_trou_h = max(plus_gros_trou_h, trou_h)
    if plus_gros_trou_h > 24:
        print(f"ATTENTION : trou de {plus_gros_trou_h:.0f} h (> 24 h) dans "
              f"l'historique retenu (de {heures_triees[0]} a {heures_triees[-1]}).",
              file=sys.stderr)
    else:
        print(f"Continuite de l'historique retenu OK "
              f"(plus gros trou : {plus_gros_trou_h:.0f} h).")

    # zone_id numerique (A=0, B=1, C=2, D=3) ; jour lundi=0..dimanche=6
    # (conversion du dayofweek Spark, dimanche=1..samedi=7).
    df = retenu \
        .withColumn("date", col("heure")) \
        .withColumn(
            "zone_id",
            when(col("zone") == "A", lit(0))
            .when(col("zone") == "B", lit(1))
            .when(col("zone") == "C", lit(2))
            .otherwise(lit(3)),
        ) \
        .withColumn("heure", hour(col("date"))) \
        .withColumn("jour", ((dayofweek(col("date")) + 5) % 7)) \
        .select("date", "zone", "zone_id", "heure", "jour", "places_libres")
    return df, (f"pipeline OK ({nb_retenu} lignes retenues, "
                f"{len(heures_triees)} heures, 4 zones, "
                f"heures completes et couverture >= 80 %)")


def generer_historique_synthetique():
    """Historique synthetique de 30 jours (seed 42) — SECOURS uniquement."""
    random.seed(42)
    debut = maintenant - timedelta(days=30)
    historique = []
    for i in range(30 * 24):
        date = debut + timedelta(hours=i)
        heure = date.hour
        jour = date.weekday()
        for zone_id, zone in enumerate(zones):
            if 8 <= heure <= 10 or 17 <= heure <= 19:
                taux = 0.85
            elif 11 <= heure <= 16:
                taux = 0.65
            elif 20 <= heure <= 22:
                taux = 0.40
            else:
                taux = 0.20
            if jour >= 5:
                taux *= 0.75
            taux += zone_id * 0.02
            taux += random.uniform(-0.10, 0.10)
            taux = max(0, min(1, taux))
            occupees = int(taux * 25)
            historique.append((date, zone, zone_id, heure, jour, 25 - occupees))
    return spark.createDataFrame(
        historique, ["date", "zone", "zone_id", "heure", "jour", "places_libres"]
    )


def preparer_jeu(df):
    """Separation chronologique 80/20. Retourne (train, test, limite)
    ou (None, None, raison) si train ou test a moins de 50 lignes."""
    date_min = df.agg({"date": "min"}).collect()[0][0]
    date_max = df.agg({"date": "max"}).collect()[0][0]
    limite = date_min + (date_max - date_min) * 0.8
    dataset = assembler.transform(df)
    train = dataset.filter(col("date") < lit(limite))
    test = dataset.filter(col("date") >= lit(limite))
    nb_train = train.count()
    nb_test = test.count()
    print(f"Historique : {date_min} -> {date_max} ; limite train/test : {limite}")
    print(f"Train : {nb_train} lignes ; test : {nb_test} lignes.")
    if nb_train < 50 or nb_test < 50:
        return None, None, (f"train ({nb_train} lignes) ou test ({nb_test} lignes) "
                            f"insuffisant (minimum 50 lignes chacun)")
    return train, test, limite


df, info_pipeline = charger_historique_pipeline()
if df is not None:
    source_donnees = "pipeline"
    print(f"Source des donnees : PIPELINE — {info_pipeline}")
else:
    source_donnees = "synthetic"
    print(f"Source des donnees : SYNTHETIQUE (secours) — {info_pipeline}", file=sys.stderr)
    print("ATTENTION : les predictions et les metriques ci-dessous portent "
          "sur des donnees SYNTHETIQUES, pas sur des donnees reelles.", file=sys.stderr)
    df = generer_historique_synthetique()

print("Nombre de donnees historiques :", df.count())

# ------------------------------------------------------------------
# 2. Entrainement / evaluation (separation chronologique, sans fuite)
# ------------------------------------------------------------------
assembler = VectorAssembler(
    inputCols=["zone_id", "heure", "jour"],
    outputCol="features"
)
train, test, _limite = preparer_jeu(df)
if train is None:
    # Train ou test insuffisant : repli synthetique (sauf si deja synthetique).
    if source_donnees == "pipeline":
        print(f"Repli synthetique : {_limite}", file=sys.stderr)
        source_donnees = "synthetic"
        df = generer_historique_synthetique()
        print("Nombre de donnees historiques (synthetiques) :", df.count())
        train, test, _limite = preparer_jeu(df)
    if train is None:
        print(f"ERREUR : impossible de preparer train/test : {_limite}", file=sys.stderr)
        raise SystemExit(1)

rf = RandomForestRegressor(
    featuresCol="features",
    labelCol="places_libres",
    predictionCol="prediction",
    numTrees=20,
    maxDepth=6,
    seed=42,
)
model = rf.fit(train)

predictions = model.transform(test)
evaluator_rmse = RegressionEvaluator(labelCol="places_libres", predictionCol="prediction", metricName="rmse")
evaluator_mae = RegressionEvaluator(labelCol="places_libres", predictionCol="prediction", metricName="mae")
evaluator_r2 = RegressionEvaluator(labelCol="places_libres", predictionCol="prediction", metricName="r2")
rmse = evaluator_rmse.evaluate(predictions)
mae = evaluator_mae.evaluate(predictions)
# R2 : defini uniquement si la variance des labels du test est non nulle.
# Un R2 NaN ou indefini n'est jamais affiche comme preuve de performance.
variance_test = test.agg({"places_libres": "variance"}).collect()[0][0]
r2 = None
if variance_test is None or variance_test == 0:
    print("R2 non defini (variance nulle)", file=sys.stderr)
else:
    try:
        r2_calcule = evaluator_r2.evaluate(predictions)
    except Exception:
        r2_calcule = None
    if r2_calcule is None or (isinstance(r2_calcule, float) and math.isnan(r2_calcule)):
        print("R2 non defini (valeur NaN)", file=sys.stderr)
        r2 = None
    else:
        r2 = r2_calcule
# Reference simple : moyenne des places libres par zone sur le train.
baseline = train.groupBy("zone").agg(avg("places_libres").alias("baseline_pred"))
test_base = test.join(baseline, "zone")
baseline_rmse = evaluator_rmse.evaluate(
    test_base.withColumnRenamed("baseline_pred", "prediction")
)
print(f"Metriques (source={source_donnees}) : RMSE={rmse:.3f} ; MAE={mae:.3f} ; "
      f"R2={'non defini' if r2 is None else format(r2, '.3f')} ; "
      f"RMSE reference (moyenne par zone)={baseline_rmse:.3f}")
if rmse > baseline_rmse:
    print("ATTENTION : le RandomForest est moins bon que la reference simple sur le test.", file=sys.stderr)

# ------------------------------------------------------------------
# 3. Predictions pour les prochaines 24 heures (exactement 96)
# ------------------------------------------------------------------
futur = []
# Horizon glissant 24 h : la premiere prediction est la prochaine
# heure ENTIERE apres le debut du run (pas maintenant + 1 h, qui
# garderait les minutes/secondes du lancement). 24 dates, une par
# heure, de prochaine_heure a prochaine_heure + 23 h.
prochaine_heure = maintenant.replace(minute=0, second=0, microsecond=0) + timedelta(hours=1)
for i in range(24):
    date = prochaine_heure + timedelta(hours=i)
    for zone_id, zone in enumerate(zones):
        futur.append((date, zone, zone_id, date.hour, date.weekday()))

future_df = spark.createDataFrame(futur, ["date", "zone", "zone_id", "heure", "jour"])
future_predictions = model.transform(assembler.transform(future_df))

resultat = future_predictions.withColumn(
    "places_libres_predites",
    greatest(lit(0), least(lit(25), round(col("prediction"), 0))).cast("int")
).withColumn(
    "places_occupees_predites",
    lit(25) - col("places_libres_predites")
).withColumn(
    "taux_occupation_predit",
    round(col("places_occupees_predites") / 25 * 100, 2)
).withColumn(
    "prediction_id",
    concat_ws("_", col("zone"), col("date").cast("string"), lit(batch_id))
).withColumn("batch_id", lit(batch_id)) \
 .withColumn("source_donnees", lit(source_donnees)) \
 .withColumn("timestamp", current_timestamp()) \
 .select(
    "prediction_id", "date", "zone", "heure",
    "places_libres_predites", "places_occupees_predites",
    "taux_occupation_predit", "batch_id", "source_donnees", "timestamp"
)

# Verifications du lot courant : exactement 96, 24 dates par zone,
# unicite (zone, date), bornes, libres + occupees = 25, taux 0-100.
nb = resultat.count()
if nb != 96:
    print(f"ERREUR : lot courant = {nb} predictions (attendu : 96).", file=sys.stderr)
    raise SystemExit(1)
for zone in zones:
    nb_dates = resultat.filter(col("zone") == zone).select("date").distinct().count()
    if nb_dates != 24:
        print(f"ERREUR : zone {zone} : {nb_dates} dates distinctes (attendu : 24).", file=sys.stderr)
        raise SystemExit(1)
doublons = resultat.groupBy("zone", "date").count().filter(col("count") > 1).count()
if doublons:
    print(f"ERREUR : {doublons} couple(s) (zone, date) en double dans le lot.", file=sys.stderr)
    raise SystemExit(1)
incoherents = resultat.filter(
    (col("places_libres_predites") + col("places_occupees_predites") != 25) |
    (col("taux_occupation_predit") < 0) | (col("taux_occupation_predit") > 100)
).count()
if incoherents:
    print(f"ERREUR : {incoherents} prediction(s) incoherente(s) (bornes / somme).", file=sys.stderr)
    raise SystemExit(1)
print(f"Lot courant OK : 96 predictions, batch_id={batch_id}, source={source_donnees}")

# Compatibilite avec le schema Hudi historique
from pyspark.sql.functions import when, lit

for nom in ["batch_id", "source_donnees"]:
    resultat = resultat.withColumn(
        nom,
        when(col(nom).isNotNull(), col(nom))
        .otherwise(lit(None).cast("string"))
    )

# Conserver l'ordre historique des colonnes
resultat = resultat.select(
    "prediction_id",
    "date",
    "zone",
    "heure",
    "places_libres_predites",
    "places_occupees_predites",
    "taux_occupation_predit",
    "timestamp",
    "batch_id",
    "source_donnees"
)

resultat.printSchema()

# Configuration Apache Hudi
hudi_options = {
    "hoodie.table.name": "parking_predictions",
    "hoodie.datasource.write.recordkey.field": "prediction_id",
    "hoodie.datasource.write.precombine.field": "timestamp",
    # Evolution de schema explicite (colonnes additives de V4 :
    # batch_id, source_donnees). Les lignes V3 gardent NULL pour
    # ces colonnes ; elles restent consultables par batch_id.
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

# Stockage des predictions dans Gold (tous les lots sont conserves :
# upsert par prediction_id, qui inclut le batch_id ; un retry du
# meme batch ecrase exactement ses propres lignes, un nouveau run
# cree un nouveau lot sans ecraser les anciens).
resultat.write \
    .format("hudi") \
    .options(**hudi_options) \
    .mode("append") \
    .save("s3a://gold/parking_predictions/")

# Metriques du lot (JSON, pour le rapport / le test).
metriques = spark.createDataFrame(
    [(batch_id, source_donnees, float(rmse), float(mae),
      None if r2 is None else float(r2), float(baseline_rmse),
      int(train.count()), int(test.count()))],
    ["batch_id", "source_donnees", "rmse", "mae", "r2",
     "baseline_rmse", "nb_train", "nb_test"],
)
metriques.write.format("json").mode("overwrite") \
    .save(f"s3a://gold/parking_prediction_metrics/batch_id={batch_id}/")

print("Predictions enregistrees avec succes")
resultat.orderBy("date", "zone").show(20, truncate=False)
print("Nombre de predictions :", resultat.count())

spark.stop()
