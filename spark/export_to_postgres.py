"""Export Gold -> PostgreSQL (3 tables).

Strategie staging + swap UNIQUE (V4) :
1. Les 3 tables Gold sont d'abord ecrites dans 3 tables de staging,
   puis le contenu de CHAQUE staging est verifie AVANT publication :
   nombre de lignes == nombre de lignes Gold lues, colonnes
   attendues presentes, types verifies via information_schema
   (journalises). Aucune ancienne table n'est touchee a ce stade.
2. UNE SEULE transaction echange ensuite les 3 tables :
   DROP ancienne + RENAME staging + GRANT SELECT a grafana_reader
   (et REVOKE des droits d'ecriture) pour chaque table. La
   publication des 3 tables d'un meme run est donc coherente :
   Grafana voit soit les 3 anciennes tables, soit les 3 nouvelles.
3. En cas d'echec du swap, la transaction est ANNULEE (ROLLBACK
   explicite) : les anciennes tables restent disponibles. Le
   script verifie apres l'echec que les anciennes tables existent
   toujours, puis echoue (exit 1) pour qu'Airflow signale l'erreur.
   Aucune donnee partielle n'est publiee.

Nom des stagings : "<table>_staging_<run_id>" ou run_id vient de
la variable d'environnement EXPORT_RUN_ID si elle est definie,
sinon de l'horodatage (minute courante, UTC). Le nom est nettoye
(caracteres [A-Za-z0-9_] uniquement) pour eviter toute injection
SQL via le nom de table. Les executions concurrentes du DAG sont
empechees par max_active_runs=1 ; le run_id unique ajoute une
defense contre les collisions entre stagings de runs differents.
Les stagings d'un run echoue restent en base (diagnostic) : ils
peuvent etre supprimes manuellement une fois le probleme compris
(DROP TABLE "<table>_staging_<run_id>").

Limite de coherence restante (a lire honnetement) : le swap unique
reduit la fenetre d'incoherence a UNE transaction — une requete
Grafana demarree avant le commit voit les 3 anciennes tables,
une requete demarree apres voit les 3 nouvelles. Mais une
actualisation de dashboard qui chevauche le commit peut encore
melanger anciennes et nouvelles donnees ENTRE panels (chaque panel
est une requete separee). Cette propriete n'a pas ete testee avec
un vrai serveur PostgreSQL : un test reel reste necessaire avant
de l'affirmer. Voir docs/TEST_REPORT.md.

Les noms des tables utilisees par Grafana ne changent pas.
Les identifiants restent dans les variables d'environnement.
"""
import os
import re
import sys
from datetime import datetime, timezone

from pyspark.sql import SparkSession

# Initialisation de Spark
spark = SparkSession.builder \
    .appName("SmartParking-Export-PostgreSQL") \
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

# Configuration PostgreSQL
jdbc_url = "jdbc:postgresql://postgres:5432/smart_parking"
jdbc_properties = {
    "user": "parkingadmin",
    "password": os.environ["PARKING_DB_PASSWORD"],
    "driver": "org.postgresql.Driver",
}

# Tables Gold a exporter, avec leurs colonnes attendues (sans les
# colonnes techniques Hudi, supprimees avant ecriture).
tables = {
    "parking_statistics": {
        "path": "s3a://gold/parking_statistics/",
        "colonnes": ["zone", "total_places", "places_occupees",
                     "places_libres", "taux_occupation", "timestamp"],
    },
    "parking_hourly": {
        "path": "s3a://gold/parking_hourly/",
        "colonnes": ["heure", "zone", "total_places_observees",
                     "places_occupees", "places_libres", "taux_occupation",
                     "statistic_id", "couverture_pct", "timestamp",
                     "places_connues", "places_inconnues", "heure_complete"],
    },
    "parking_predictions": {
        "path": "s3a://gold/parking_predictions/",
        "colonnes": ["prediction_id", "date", "zone", "heure",
                     "places_libres_predites", "places_occupees_predites",
                     "taux_occupation_predit", "batch_id",
                     "source_donnees", "timestamp"],
    },
}

# Identifiant de run pour les noms de staging (voir docstring).
_run_brut = os.environ.get("EXPORT_RUN_ID", "").strip()
if _run_brut:
    RUN_ID = re.sub(r"[^A-Za-z0-9_]", "_", _run_brut)
else:
    RUN_ID = datetime.now(timezone.utc).strftime("%Y%m%d%H%M")


def connexion_jdbc():
    """Nouvelle connexion JDBC PostgreSQL via la JVM Spark."""
    jvm = spark._jvm

    props = jvm.java.util.Properties()
    props.setProperty("user", jdbc_properties["user"])
    props.setProperty("password", jdbc_properties["password"])

    driver = jvm.org.postgresql.Driver()
    return driver.connect(jdbc_url, props)


def colonnes_staging(conn, table_staging):
    """Colonnes et types d'une table, via information_schema."""
    sql = ("SELECT column_name, data_type FROM information_schema.columns "
           f"WHERE table_name = '{table_staging}' ORDER BY ordinal_position")
    stmt = conn.createStatement()
    try:
        rs = stmt.executeQuery(sql)
        try:
            resultats = []
            while rs.next():
                resultats.append((rs.getString(1), rs.getString(2)))
            return resultats
        finally:
            rs.close()
    finally:
        stmt.close()


def verifier_staging(conn, table_name, table_staging, nb_gold, colonnes_attendues):
    """Verifie une staging AVANT publication : lignes, colonnes, types."""
    infos = colonnes_staging(conn, table_staging)
    noms = [c for c, _ in infos]
    print(f"  Staging {table_staging} : colonnes et types :")
    for nom_col, type_col in infos:
        print(f"    - {nom_col} : {type_col}")
    manquantes = [c for c in colonnes_attendues if c not in noms]
    if manquantes:
        print(f"ERREUR : colonnes manquantes dans {table_staging} : {manquantes}",
              file=sys.stderr)
        raise SystemExit(1)
    if any(c.startswith("_hoodie_") for c in noms):
        print(f"ERREUR : colonnes techniques Hudi presentes dans {table_staging}.",
              file=sys.stderr)
        raise SystemExit(1)
    df = spark.read.jdbc(url=jdbc_url, table=table_staging, properties=jdbc_properties)
    nb = df.count()
    print(f"  Staging {table_staging} : {nb} lignes (Gold lues : {nb_gold}).")
    if nb != nb_gold:
        print(f"ERREUR : {table_staging} contient {nb} lignes, "
              f"Gold en contenait {nb_gold} : publication annulee.",
              file=sys.stderr)
        raise SystemExit(1)
        # Verification des types selon la table
    for nom_col in ("timestamp", "heure", "date"):
        if nom_col in noms:
            type_col = dict(infos)[nom_col]

            if table_name == "parking_predictions" and nom_col == "heure":
                type_valide = type_col in ("smallint", "integer", "bigint")
                type_attendu = "entier"
            else:
                type_valide = "timestamp" in type_col
                type_attendu = "timestamp"

            if not type_valide:
                print(f"ERREUR : colonne {nom_col} de type {type_col} "
                      f"({type_attendu} attendu) dans {table_staging}.",
                      file=sys.stderr)
                raise SystemExit(1)
    return nb


def tables_existantes():
    """Verifie (en lecture) que les 3 tables finales existent."""
    existantes = {}
    for table_name in tables:
        try:
            df = spark.read.jdbc(url=jdbc_url, table=table_name, properties=jdbc_properties)
            existantes[table_name] = df.count() >= 0
        except Exception:
            existantes[table_name] = False
    return existantes


def echanger_toutes_tables(stagings):
    """UN SEUL swap transactionnel pour les 3 tables.

    Retourne True si le commit a reussi. En cas d'echec, ROLLBACK
    explicite, verification que les anciennes tables existent
    toujours, puis False.
    """
    conn = connexion_jdbc()
    try:
        conn.setAutoCommit(False)
        stmt = conn.createStatement()
        try:
            for table_name, table_staging in stagings.items():
                stmt.execute(f'DROP TABLE IF EXISTS "{table_name}"')
                stmt.execute(f'ALTER TABLE "{table_staging}" RENAME TO "{table_name}"')
                stmt.execute(f'GRANT SELECT ON "{table_name}" TO grafana_reader')
                stmt.execute(f'REVOKE INSERT, UPDATE, DELETE, TRUNCATE '
                             f'ON "{table_name}" FROM grafana_reader')
            conn.commit()
            print("Swap transactionnel des 3 tables : COMMIT.")
            return True
        except Exception as exc:
            print(f"ERREUR pendant le swap : {exc} — ROLLBACK.", file=sys.stderr)
            try:
                conn.rollback()
                print("ROLLBACK effectue : les anciennes tables sont conservees.")
            except Exception as exc_rollback:
                print(f"ERREUR pendant le ROLLBACK : {exc_rollback}", file=sys.stderr)
            return False
        finally:
            stmt.close()
    finally:
        conn.close()


def verifier_table(table_name):
    """Verifie la table finale apres export : non vide, colonnes presentes."""
    df = spark.read.jdbc(url=jdbc_url, table=table_name, properties=jdbc_properties)
    nb = df.count()
    print(f"Table {table_name} : {nb} lignes ; colonnes : {df.columns}")
    if nb == 0:
        print(f"ERREUR : table {table_name} vide apres export.", file=sys.stderr)
        raise SystemExit(1)
    return nb


try:
    print(f"Export PostgreSQL — run_id de staging : {RUN_ID}")
    stagings = {}
    try:
        conn = connexion_jdbc()
        try:
            # Phase 1 : ecrire les 3 stagings, puis verifier chacune
            # AVANT toute publication. Aucune ancienne table n'est
            # touchee a ce stade.
            for table_name, spec in tables.items():
                print(f"Exportation de {table_name}...")
                df = spark.read.format("hudi").load(spec["path"])
                columns = [c for c in df.columns if not c.startswith("_hoodie_")]
                df = df.select(*columns)
                nb_gold = df.count()
                print(f"  Lignes Gold lues : {nb_gold}")
                if nb_gold == 0:
                    print(f"ERREUR : aucune ligne Gold pour {table_name}, export annule.",
                          file=sys.stderr)
                    raise SystemExit(1)
                table_staging = f"{table_name}_staging_{RUN_ID}"
                stagings[table_name] = table_staging
                # Retry idempotent du meme run : supprimer une staging
                # restante du meme run_id (jamais la table finale).
                stmt = conn.createStatement()
                try:
                    stmt.execute(f'DROP TABLE IF EXISTS "{table_staging}"')
                finally:
                    stmt.close()
                df.coalesce(1).write.jdbc(
                    url=jdbc_url,
                    table=table_staging,
                    mode="overwrite",
                    properties=jdbc_properties,
                )
                verifier_staging(conn, table_name, table_staging,
                                 nb_gold, spec["colonnes"])
                print(f"  Staging {table_staging} verifiee.")
        finally:
            conn.close()

        # Phase 2 : UN SEUL swap transactionnel pour les 3 tables.
        if not echanger_toutes_tables(stagings):
            avant = tables_existantes()
            print(f"Verification apres echec du swap : tables finales "
                  f"existantes : {avant}", file=sys.stderr)
            if not all(avant.values()):
                print("ERREUR CRITIQUE : une table finale a disparu apres "
                      "l'echec du swap — restaurer depuis la sauvegarde "
                      "(docs/BACKUP_RESTORE.md).", file=sys.stderr)
            raise SystemExit(1)

        # Phase 3 : verification des 3 tables finales.
        for table_name in tables:
            verifier_table(table_name)
            print(f"Table {table_name} exportee avec succes")
    except SystemExit:
        raise
    except Exception as exc:
        print(f"ERREUR pendant l'export : {exc}", file=sys.stderr)
        raise SystemExit(1)
finally:
    spark.stop()

print("Toutes les tables Gold ont ete exportees avec succes")
