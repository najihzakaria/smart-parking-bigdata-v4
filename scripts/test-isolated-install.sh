#!/usr/bin/env bash
# Test d'une installation ISOLEE (volumes neufs), sans toucher a
# l'installation de reference.
# Isolation garantie par :
#   - nom de projet Compose unique (parking-test-<horodatage>) ;
#   - volumes, reseau et conteneurs distincts (derives du nom) ;
#   - ports differents de l'installation de reference ;
#   - tags d'images de test distincts (jamais les images de reference) ;
#   - mots de passe temporaires generes (jamais ceux de .env) ;
#   - copie par LISTE EXPLICITE des fichiers autorises uniquement.
# Le script construit les images, demarre les services, attend
# leur disponibilite reelle (healthchecks), lance passerelle +
# simulateur de test (120 evenements, seed 42), verifie la reception
# complete des 100 etats initiaux, declenche le DAG, attend sa
# reussite, verifie les 3 tables et les 96 predictions courantes,
# puis produit un rapport.
# REGLE D'ARRET : `set -euo pipefail` — tout echec d'une operation
# obligatoire (build, demarrage, healthcheck, ingestion, DAG,
# verification) arrete immediatement le test. Les seuls `|| true`
# concernent des compteurs non bloquants, marques explicitement.
# En cas d'echec, les logs sont conserves et le dossier de test
# N'EST PAS supprime (diagnostic).
# Le nettoyage (down -v) ne porte QUE sur les ressources du projet
# de test, apres verification des labels Docker et confirmation
# stricte (taper exactement DELETE_TEST).
# Usage : bash scripts/test-isolated-install.sh
# Pre-requis : Docker, ports de test libres (voir ci-dessous).
set -euo pipefail
SRC="$(cd "$(dirname "$0")/.." && pwd)"
STAMP=$(date +%Y%m%d%H%M%S)
TEST_PROJECT="parking-test-${STAMP}"
TMP="/tmp/smart-parking-test-${STAMP}"
REPORT="$TMP/TEST_REPORT_ISOLE.md"
SPARK_TEST_IMAGE="parking-spark:test-${STAMP}"
AIRFLOW_TEST_IMAGE="parking-airflow:test-${STAMP}"

# --- Detection de l'OS (interpreteur Python) ---
# Git Bash sous Windows : OSTYPE=msys (ou MINGW/MSYS dans `uname -s`).
# Le venv Windows utilise .venv-test/Scripts/python.exe, Linux/macOS
# utilise .venv-test/bin/python.
if case "${OSTYPE:-}" in msys|mingw*|cygwin*) true;; *) false;; esac \
   || uname -s 2>/dev/null | grep -qiE 'MINGW|MSYS|CYGWIN'; then
  IS_WINDOWS=1
  PYBIN="$TMP/.venv-test/Scripts/python.exe"
else
  IS_WINDOWS=0
  PYBIN="$TMP/.venv-test/bin/python"
fi
if python3 --version >/dev/null 2>&1; then
    PYCMD="python3"
elif python --version >/dev/null 2>&1; then
    PYCMD="python"
else
    echo "ERREUR : Python introuvable."
    exit 1
fi
echo "Projet de test : $TEST_PROJECT"
echo "OS detecte : $([ "$IS_WINDOWS" = 1 ] && echo 'Windows (Git Bash)' || echo 'Linux/macOS') ; interpreteur venv : $PYBIN"

# --- Copie par LISTE EXPLICITE des fichiers autorises uniquement ---
# Jamais copies : .env, backups/, ROTATION-*.txt, rotation-state-*.txt,
# .venv/, venv/, cles privees (*.pem, *.key, *.p12), .git/, caches.
AUTORISES=(
  simulator kafka spark airflow mqtt init grafana scripts docs
  README.md docker-compose.yml .env.example requirements.txt
  .gitignore .gitattributes CHANGELOG.md SECURITY_ROTATION.md
)
echo "Copie vers $TMP (liste explicite, sans fichiers sensibles) ..."
mkdir -p "$TMP"
for entree in "${AUTORISES[@]}"; do
  if [ -e "$SRC/$entree" ]; then
    cp -r "$SRC/$entree" "$TMP/"
  else
    echo "AVERTISSEMENT : entree autorisee absente de la source : $entree"
  fi
done
# Verification : aucun fichier sensible n'a ete copie.
for interdit in .env backups ROTATION-*.txt rotation-state-*.txt .venv venv .git; do
  if [ -e "$TMP/$interdit" ]; then
    echo "ERREUR : fichier sensible copie par erreur : $interdit. Abandon."
    exit 1
  fi
done
cd "$TMP"

# --- Volumes historiques de reference (integrite, avant / apres) ---
echo "Volumes historiques de reference avant le test :"
for vol in smart-parking-bigdata_minio_data smart-parking-bigdata_postgres_data smart-parking-bigdata_grafana_data smart-parking-bigdata_airflow_data; do
  if docker volume inspect "$vol" >/dev/null 2>&1; then echo "  present : $vol"; else echo "  absent  : $vol"; fi
done

# --- .env de test : TOUTES les variables obligatoires ---
# MINIO_ROOT_USER etait absent de la version precedente : il est
# desormais genere explicitement (parkingadmin). Les 4 mots de passe
# sont generes, forts (24 caracteres) et tous differents.
cat > .env << ENVEOF
COMPOSE_PROJECT_NAME=${TEST_PROJECT}
MINIO_ROOT_USER=parkingadmin
MQTT_PORT=1884
KAFKA_PORT=9093
MINIO_API_PORT=9002
MINIO_CONSOLE_PORT=9003
AIRFLOW_PORT=8081
GRAFANA_PORT=3001
MQTT_HOST=localhost
MQTT_TOPIC=parking/places
KAFKA_BROKER=localhost:9093
KAFKA_TOPIC=places
SPARK_IMAGE=${SPARK_TEST_IMAGE}
AIRFLOW_IMAGE=${AIRFLOW_TEST_IMAGE}
ENVEOF
"$PYCMD" - << 'PYEOF'
import secrets, string, pathlib
a = string.ascii_letters + string.digits
def pw():
    return ''.join(secrets.choice(a) for _ in range(24))
p = pathlib.Path(".env")
t = p.read_text()
mots = {k: pw() for k in ["PARKING_DB_PASSWORD", "MINIO_ROOT_PASSWORD", "GRAFANA_READER_PASSWORD", "GRAFANA_ADMIN_PASSWORD"]}
assert len(set(mots.values())) == 4, "les mots de passe generes doivent etre distincts"
for k, v in mots.items():
    t += f"{k}={v}\n"
p.write_text(t)
print("Mots de passe temporaires generes dans le .env de test (4, distincts).")
PYEOF
export COMPOSE_PROJECT_NAME="$TEST_PROJECT"
export SPARK_IMAGE="$SPARK_TEST_IMAGE"
export AIRFLOW_IMAGE="$AIRFLOW_TEST_IMAGE"

{
  echo "# Rapport de test isole — $STAMP"
  echo ""
  echo "Projet de test : $TEST_PROJECT"
  echo "Dossier : $TMP"
  echo "Images de test : $SPARK_TEST_IMAGE / $AIRFLOW_TEST_IMAGE"
  echo ""
} > "$REPORT"

# Fonction d'echec : conserve les logs et le dossier de test, puis sort.
# (set -e arrete le script ; ce piege enregistre le diagnostic avant.)
sauver_logs_echec() {
  echo ""
  echo "ECHEC du test isole. Logs conserves dans $TMP (dossier NON supprime) :"
  docker compose logs > "$TMP/docker-compose.log" 2>&1 || true
  echo "  - $REPORT"
  echo "  - $TMP/bridge.log"
  echo "  - $TMP/docker-compose.log"
  echo "  - $TMP/test-pipeline.log"
}
trap sauver_logs_echec ERR

echo "== Verification : l'installation de reference est-elle en cours ? =="
if docker ps --format '{{.Names}}' | grep -q "^smart-parking-bigdata-"; then
  echo "ATTENTION : des conteneurs de reference tournent. Leurs ports (1883, 9092, ...) sont differents des ports de test, mais verifiez qu'aucun conflit ne subsiste."
fi

echo "== Build + demarrage (volumes neufs, images de test) =="
docker compose up -d --build 2>&1 | tee -a "$REPORT"

echo "== Attente de la disponibilite reelle (healthchecks, max 5 min) =="
# Services avec healthcheck : mosquitto, kafka, postgres, airflow, grafana = 5.
# minio-init doit en plus se terminer avec le code 0.
SAINS_OK=0
for i in $(seq 1 30); do
  # `|| true` ici : c'est un compteur non bloquant, pas une operation obligatoire.
  SAINS=$(docker compose ps --format '{{.Health}}' 2>/dev/null | grep -c healthy || true)
  echo "  services sains : $SAINS / 5 (tentative $i/30)"
  if [ "$SAINS" -ge 5 ]; then SAINS_OK=1; break; fi
  sleep 10
done
[ "$SAINS_OK" = 1 ] || { echo "ERREUR : services non sains apres 5 min."; sauver_logs_echec; exit 1; }
CODE_INIT=$(docker inspect -f '{{.State.ExitCode}}' "${TEST_PROJECT}-minio-init" 2>/dev/null || echo "absent")
[ "$CODE_INIT" = "0" ] || { echo "ERREUR : minio-init ne s'est pas termine avec le code 0 (code : $CODE_INIT)."; sauver_logs_echec; exit 1; }
echo "OK : 5 services sains, minio-init termine (code 0)."
docker compose ps | tee -a "$REPORT"

echo "== Passerelle + simulateur de test (120 evenements, seed 42) =="
# Les scripts Python lisent les ports de TEST depuis le .env de test.
eval "$("$PYCMD" scripts/load-env.py)"
"$PYCMD" -m venv "$TMP/.venv-test"
"$PYBIN" -m pip install -q -r requirements.txt
"$PYBIN" -u kafka/mqtt_to_kafka.py > "$TMP/bridge.log" 2>&1 &
BRIDGE_PID=$!
trap 'kill "$BRIDGE_PID" 2>/dev/null || true; wait "$BRIDGE_PID" 2>/dev/null || true' EXIT
sleep 3
"$PYBIN" simulator/parking_simulator.py --seed 42 --events 120 --host localhost --port 1884
sleep 5

# Reception complete des 100 etats initiaux : 120 evenements emis
# (100 initiaux + 20 changements) doivent avoir ete transmis.
TRANSMIS=$(grep -c "Message transmis" "$TMP/bridge.log" 2>/dev/null || echo 0)
echo "Messages transmis par la passerelle : $TRANSMIS (attendu : >= 120)" | tee -a "$REPORT"
[ "$TRANSMIS" -ge 120 ] || { echo "ERREUR : seulement $TRANSMIS messages transmis (< 120) : les 100 etats initiaux n'ont pas ete recus."; sauver_logs_echec; exit 1; }
# Verification complementaire par les offsets Kafka du topic places.
OFFSETS=$(docker exec "${TEST_PROJECT}-kafka" /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:29092 --topic places --time -1 | awk -F: '{s+=$3} END {print s+0}')
echo "Offsets Kafka (topic places) : $OFFSETS (attendu : >= 120)" | tee -a "$REPORT"
[ "$OFFSETS" -ge 120 ] || { echo "ERREUR : offsets Kafka $OFFSETS (< 120)."; sauver_logs_echec; exit 1; }
echo "OK : reception complete des 100 etats initiaux verifiee (passerelle + offsets Kafka)."

echo "== Declenchement du DAG de test =="
if bash scripts/test-pipeline.sh 2>&1 | tee "$TMP/test-pipeline.log"; then
    TEST_RC=0
else
    TEST_RC=1
fi

kill "$BRIDGE_PID" 2>/dev/null || true
wait "$BRIDGE_PID" 2>/dev/null || true
tee -a "$REPORT" < "$TMP/test-pipeline.log" >/dev/null
echo "" >> "$REPORT"
echo "Resultat de scripts/test-pipeline.sh : $TEST_RC (0 = reussi)" >> "$REPORT"
[ "$TEST_RC" = 0 ] || { echo "ERREUR : test-pipeline.sh en echec (code $TEST_RC). Logs conserves dans $TMP."; sauver_logs_echec; exit "$TEST_RC"; }

echo "== Verification de l'integrite de l'installation de reference =="
for vol in smart-parking-bigdata_minio_data smart-parking-bigdata_postgres_data smart-parking-bigdata_grafana_data smart-parking-bigdata_airflow_data; do
  if docker volume inspect "$vol" >/dev/null 2>&1; then echo "  volume de reference intact : $vol"; else echo "  volume de reference ABSENT (etait-il present avant le test ?) : $vol"; fi
done

echo ""
echo "== Ressources exactes du projet de test (AVANT nettoyage) =="
echo "Conteneurs du projet $TEST_PROJECT :"
docker compose -p "$TEST_PROJECT" ps -q | while read -r cid; do
  docker inspect --format '{{.Name}} (projet : {{index .Config.Labels "com.docker.compose.project"}})' "$cid"
done | tee -a "$REPORT"
echo "Volumes du projet $TEST_PROJECT :"
docker volume ls --filter "label=com.docker.compose.project=$TEST_PROJECT" | tee -a "$REPORT"

echo ""
echo "ATTENTION : le nettoyage suivant ne concerne QUE le projet $TEST_PROJECT."
echo "Aucune ressource de reference ne doit etre supprimee."
read -r -p "Pour confirmer la suppression des ressources de test, taper exactement DELETE_TEST : " confirmation
if [ "$confirmation" != "DELETE_TEST" ]; then
  echo "Nettoyage annule (confirmation non tapee). Installation de test conservee dans $TMP (projet $TEST_PROJECT). Rapport : $REPORT"
  trap - ERR
  exit 0
fi
# Verification stricte AVANT toute suppression : chaque conteneur
# liste doit appartenir au projet de test (label Docker), et aucun
# nom ne doit contenir "smart-parking-bigdata".
while read -r cid; do
  [ -n "$cid" ] || continue
  PROJET_CONT=$(docker inspect --format '{{index .Config.Labels "com.docker.compose.project"}}' "$cid" 2>/dev/null || echo "?")
  NOM_CONT=$(docker inspect --format '{{.Name}}' "$cid" 2>/dev/null || echo "?")
  if [ "$PROJET_CONT" != "$TEST_PROJECT" ] || case "$NOM_CONT" in *smart-parking-bigdata*) true;; *) false;; esac; then
    echo "ERREUR : ressource non conforme detectee ($NOM_CONT, projet : $PROJET_CONT). Nettoyage INTERDIT."
    exit 1
  fi
done << EOF
$(docker compose -p "$TEST_PROJECT" ps -q)
EOF
docker compose -p "$TEST_PROJECT" down -v
cd / && rm -rf "$TMP"
echo "Installation de test nettoyee. L'installation de reference n'a pas ete touchee."
trap - ERR
exit 0
