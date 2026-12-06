import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

# Conteneur Spark cible : parametre par la variable d'environnement
# SPARK_CONTAINER (definie dans docker-compose.yml a partir du nom
# de projet). Pour l'installation de reference :
#   smart-parking-bigdata-spark
# Pour une installation de test isolee (parking-test) :
#   parking-test-spark
# Les anciens scripts utilisaient le nom fige `parking-spark` :
# il ne doit plus apparaitre nulle part dans le DAG.
SPARK_CONTAINER = os.environ.get("SPARK_CONTAINER", "parking-spark")
if not SPARK_CONTAINER:
    # Echec explicite au chargement du DAG : sans conteneur Spark
    # cible, chaque tache echouerait de toute facon (docker exec
    # vers un conteneur vide). Mieux vaut un DAG en erreur visible
    # qu'un DAG qui semble valide et echoue tache par tache.
    raise ValueError(
        "SPARK_CONTAINER est vide : definir la variable d'environnement "
        "SPARK_CONTAINER (docker-compose.yml la derive du nom de projet)."
    )
print(f"DAG smart_parking_pipeline : conteneur Spark cible = {SPARK_CONTAINER}")

# Configuration generale du DAG
default_args = {
    "owner": "smart_parking",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
    # Duree max par tache : evite qu un spark-submit bloque reste coince.
    "execution_timeout": timedelta(minutes=20)
}

# Commande Spark commune.
# Preflight : verifie que le conteneur Spark tourne avant chaque
# tache (echec explicite sinon). `set -o pipefail` : une erreur
# spark-submit echoue la tache Airflow.
# `timeout 1200` (20 minutes, comme execution_timeout) est applique
# DANS le conteneur Spark, autour de spark-submit : en cas
# d'interruption (tache annulee, execution_timeout Airflow atteint),
# le processus Spark est tue apres 1200 s au plus tard au lieu de
# rester orphelin dans le conteneur Spark. `timeout` fait partie
# de coreutils, present dans l'image apache/spark:3.5.3-python3 ;
# s'il etait absent, docker exec echouerait (code 127), donc
# visiblement, jamais silencieusement.
# Les paquets Maven sont ceux de spark/Dockerfile.
spark_command = (
    f"set -o pipefail; "
    f"docker inspect -f '{{% raw %}}{{{{.State.Running}}}}{{% endraw %}}' {SPARK_CONTAINER} | grep -q true "
    f"|| {{ echo 'Conteneur Spark {SPARK_CONTAINER} non demarre'; exit 1; }}; "
    f"docker exec {SPARK_CONTAINER} timeout 1200 "
    "/opt/spark/bin/spark-submit "
    "--master local[2] "
    "--driver-memory 1g "
    "--conf spark.sql.shuffle.partitions=4 "
    "--conf spark.serializer=org.apache.spark.serializer.KryoSerializer "
    "--conf spark.sql.extensions=org.apache.spark.sql.hudi.HoodieSparkSessionExtension "
    "--conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.hudi.catalog.HoodieCatalog "
    "--packages org.apache.hudi:hudi-spark3.5-bundle_2.12:0.15.0,"
    "org.apache.hadoop:hadoop-aws:3.3.4,"
    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,"
    "org.postgresql:postgresql:42.7.5 "
    "--repositories https://repo.maven.apache.org/maven2 "
    "/opt/spark/jobs/"
)

# Creation du DAG
with DAG(
    dag_id="smart_parking_pipeline",
    description="Pipeline Big Data du parking intelligent",
    default_args=default_args,
    start_date=datetime(2026, 12, 1),
    schedule="*/15 * * * *",
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    # Duree max d un run complet (6 taches x 20 min max, en pratique ~5-10 min).
    dagrun_timeout=timedelta(minutes=60),
    tags=["smart-parking", "bigdata", "spark", "hudi"]
) as dag:

    # Tache 1 : Kafka vers Bronze
    bronze = BashOperator(
        task_id="kafka_to_bronze",
        bash_command=spark_command + "kafka_to_bronze.py"
    )

    # Tache 2 : Bronze vers Silver
    silver = BashOperator(
        task_id="bronze_to_silver",
        bash_command=spark_command + "bronze_to_silver.py"
    )

    # Tache 3 : Silver vers Gold
    gold = BashOperator(
        task_id="silver_to_gold",
        bash_command=spark_command + "silver_to_gold.py"
    )

    # Tache 4 : Statistiques horaires
    hourly = BashOperator(
        task_id="parking_hourly",
        bash_command=spark_command + "parking_hourly.py"
    )

    # Tache 5 : Machine Learning
    prediction = BashOperator(
        task_id="parking_prediction",
        bash_command=spark_command + "parking_prediction.py"
    )

    # Tache 6 : Exportation vers PostgreSQL
    export = BashOperator(
        task_id="export_to_postgres",
        bash_command=spark_command + "export_to_postgres.py"
    )
    

    # Ordre d'execution des taches
    bronze >> silver >> gold >> hourly >> prediction >> export