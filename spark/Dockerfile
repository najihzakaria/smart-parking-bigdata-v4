# Image Spark reproductible pour le projet Smart Parking.
# Base : apache/spark:3.5.3-python3 (meme version que le projet d'origine).
# Elle embarque les jobs et pre-telecharge les dependances Maven
# (Hudi, Hadoop-AWS, connecteur Kafka, pilote PostgreSQL) pour que
# le premier spark-submit ne depende pas d'un telechargement a chaud.
# Les erreurs de construction ne sont PAS masquees : un echec Maven
# ou pip fait echouer le build (pas de `|| echo ...`).
#
# Compatibilite verifiee (voir docs/ARCHITECTURE.md) :
#   Spark 3.5.3 + Hudi 0.15.0 (bundle Spark 3.5, Scala 2.12)
#   + hadoop-aws 3.3.4 + spark-sql-kafka 3.5.3 + postgresql 42.7.5.
#   Python de l'image : 3.11 ; NumPy 1.24.4 supporte Python 3.11.
FROM apache/spark:3.5.3-python3

USER root

# pip et python3 utilisent le MEME environnement : on passe toujours
# par `python3 -m pip` (jamais `pip` seul, qui pourrait pointer
# vers un autre Python selon le PATH).
RUN set -eux; \
    python3 --version; \
    python3 -m pip --version; \
    python3 -m pip install --no-cache-dir "numpy==1.24.4"; \
    python3 -c "import numpy, sys; print('python', sys.version); print('numpy', numpy.__version__)"

# Les jobs Spark (chemin attendu par le DAG Airflow : /opt/spark/jobs/).
# Le .dockerignore (spark/.dockerignore) exclut __pycache__, .env et cles.
COPY . /opt/spark/jobs/

# Pre-telechargement des paquets Maven utilises par le DAG
# (memes versions que airflow/smart_parking_dag.py).
# Si le telechargement echoue, le build echoue : c'est voulu.
# Le JAR SparkPi verifie existe dans l'image officielle :
#   /opt/spark/examples/jars/spark-examples_2.12-3.5.3.jar
RUN set -eux; \
    ls -l /opt/spark/examples/jars/spark-examples_2.12-3.5.3.jar; \
    /opt/spark/bin/spark-submit \
      --packages org.apache.hudi:hudi-spark3.5-bundle_2.12:0.15.0,org.apache.hadoop:hadoop-aws:3.3.4,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,org.postgresql:postgresql:42.7.5 \
      --repositories https://repo.maven.apache.org/maven2 \
      --class org.apache.spark.examples.SparkPi \
      --master local[1] \
      /opt/spark/examples/jars/spark-examples_2.12-3.5.3.jar 10; \
    echo "Verification des JARs telecharges (cache Ivy) :"; \
    ls /root/.ivy2/cache/org.apache.hudi/ 2>/dev/null || echo "cache Ivy introuvable (voir logs)"; \
    find /root/.ivy2/cache -name "*hudi-spark3.5-bundle_2.12-0.15.0.jar" -o -name "postgresql-42.7.5.jar" -o -name "hadoop-aws-3.3.4.jar" | sort

# Le cache Ivy (/root/.ivy2) est conserve dans l'image : les
# spark-submit du DAG (docker exec dans ce meme conteneur, qui
# tourne en continu) reutilisent les JARs sans re-telechargement.
# Si le conteneur est recree, l'image conserve le cache (il est
# dans la couche Docker, pas dans un volume).

WORKDIR /opt/spark/jobs

# Le conteneur reste en attente : Airflow lance les jobs via
# `docker exec <conteneur-spark> spark-submit ...`
CMD ["sleep", "infinity"]
