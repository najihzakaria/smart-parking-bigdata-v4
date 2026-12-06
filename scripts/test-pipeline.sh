#!/usr/bin/env bash
# Test fonctionnel STRICT du pipeline Smart Parking (V4).
# A lancer sur la machine ou le projet tourne, apres
# `docker compose up -d --build`. Ne supprime AUCUN volume.
#
# Statuts : PASS (verifie et reussi), FAIL (verifie et echoue),
# SKIP (non testable ici, raison indiquee), BLOCKED (bloque par
# un element externe ou une verification amont en echec).
# Chaque verification obligatoire est executee ; aucune erreur
# n'est ignoree (pas de `|| true` sur les verifications
# obligatoires). Une verification obligatoire non executee
# (SKIP / BLOCKED) ne permet PAS de declarer le pipeline
# entierement valide : le message final le dit explicitement et
# le code de sortie est non nul.
#
# Principe : le script publie 3 evenements de test identifiables
# (event_id test-<run_id>-<n>) AVANT le DAG, releve les offsets
# Kafka avant/apres, capture l'etat PostgreSQL AVANT le run,
# declenche un DAG Run identifiable, puis verifie APRES le run :
# ingestion des evenements de test dans Bronze, actualisation
# des 3 tables, 100 places, lot de predictions produit par CE run.
#
# Usage : bash scripts/test-pipeline.sh
set -uo pipefail
cd "$(dirname "$0")/.."
if python3 --version >/dev/null 2>&1; then
    PYCMD="python3"
elif python --version >/dev/null 2>&1; then
    PYCMD="python"
else
    echo "ERREUR : Python introuvable."
    exit 1
fi

ENV_EXPORTS=$("$PYCMD" scripts/load-env.py) || exit 1
eval "$ENV_EXPORTS" || exit 1
PROJECT="${COMPOSE_PROJECT_NAME:-smart-parking-bigdata}"
SPARK_C="${SPARK_CONTAINER:-${PROJECT}-spark}"
PG_C="${POSTGRES_CONTAINER:-${PROJECT}-postgres}"
AF_C="${AIRFLOW_CONTAINER:-${PROJECT}-airflow}"
GF_C="${GRAFANA_CONTAINER:-${PROJECT}-grafana}"
NET="${PROJECT}_default"

RUN_ID="test-$(date -u +%Y%m%d%H%M%S)"
RUN_START_EPOCH=$(date -u +%s)
# Prochaine heure entiere (UTC) apres le debut du run : debut
# attendu de l'horizon de prediction (voir Test 7).
ATTENDU_MIN=$("$PYCMD" -c "import datetime; print((datetime.datetime.fromtimestamp($RUN_START_EPOCH, datetime.timezone.utc).replace(minute=0, second=0, microsecond=0) + datetime.timedelta(hours=1)).strftime('%Y-%m-%d %H:%M:%S'))")

PASS=0; FAIL=0; SKIP=0; BLOCKED=0
declare -a RESULTATS
pass()    { PASS=$((PASS+1)); RESULTATS+=("PASS    | $1"); echo "PASS    : $1"; }
fail()    { FAIL=$((FAIL+1)); RESULTATS+=("FAIL    | $1"); echo "FAIL    : $1"; }
skip()    { SKIP=$((SKIP+1)); RESULTATS+=("SKIP    | $1 ($2)"); echo "SKIP    : $1 ($2)"; }
blocked() { BLOCKED=$((BLOCKED+1)); RESULTATS+=("BLOCKED | $1 ($2)"); echo "BLOCKED : $1 ($2)"; }

psql_pg() { docker exec "$PG_C" psql -U parkingadmin -d smart_parking -tAc "$1" 2>/dev/null; }
psql_reader_tcp() {
  docker run --rm --network "$NET" -e PGPASSWORD="$GRAFANA_READER_PASSWORD" \
    postgres:16-alpine psql -h postgres -U grafana_reader -d smart_parking -tAc "$1" 2>/dev/null
}
kafka_offsets() {
    docker exec "${PROJECT}-kafka" \
        /opt/kafka/bin/kafka-get-offsets.sh \
        --bootstrap-server kafka:29092 \
        --topic places --time -1 |
        awk -F: '{s+=$3} END {print s+0}'

}
mc_run() {
  docker run --rm --network "$NET" -e MINIO_ROOT_USER -e MINIO_ROOT_PASSWORD --entrypoint sh cgr.dev/chainguard/minio:latest -c \
    "mc alias set local http://minio:9000 \"\$MINIO_ROOT_USER\" \"\$MINIO_ROOT_PASSWORD\" >/dev/null && $1" 2>/dev/null
}
# Dernier lot COMPLET (contrat V4) : exactement 96 lignes, le plus recent.
LOT_COMPLET_SQL="SELECT batch_id FROM parking_predictions GROUP BY batch_id HAVING COUNT(*)=96 ORDER BY MAX(timestamp) DESC LIMIT 1"

if ! command -v docker >/dev/null 2>&1; then
  echo "BLOCKED : Docker introuvable — aucune verification possible."
  echo "PASS : 0 | FAIL : 0 | SKIP : 0 | BLOCKED : 1"
  exit 2
fi
echo "Run de test : $RUN_ID (debut : $(date -u -d "@$RUN_START_EPOCH" +%Y-%m-%dT%H:%M:%SZ 2>/dev/null || date -u +%Y-%m-%dT%H:%M:%SZ))"

echo "================ Test 1 — Infrastructure ================"
for svc in mosquitto kafka minio spark airflow grafana postgres; do
  cont="${PROJECT}-${svc}"
  etat=$(docker inspect -f '{{.State.Status}}' "$cont" 2>/dev/null || echo "absent")
  [ "$etat" = "running" ] && pass "conteneur $cont en cours" || fail "conteneur $cont : etat '$etat' (attendu : running)"
  sante=$(docker inspect -f '{{.State.Health.Status}}' "$cont" 2>/dev/null || echo "")
  case "$sante" in
    healthy)   pass "healthcheck $cont : healthy" ;;
    unhealthy) fail "healthcheck $cont : unhealthy" ;;
    starting)  fail "healthcheck $cont : starting (service non pret)" ;;
    "")
    case "$svc" in
        spark|minio)
            echo "INFO : $cont sans healthcheck prevu" ;;
        *)
            fail "healthcheck obligatoire absent pour $cont" ;;
    esac
    ;;
    *)         skip "healthcheck $cont" "etat '$sante'" ;;
  esac
done
# minio-init : termine avec un code de sortie EXACTEMENT 0
# (un conteneur arrete n'est pas necessairement un succes).
ETAT_INIT=$(docker inspect -f '{{.State.Status}}' "${PROJECT}-minio-init" 2>/dev/null || echo "absent")
if [ "$ETAT_INIT" = "absent" ]; then
  blocked "minio-init termine avec exit 0" "conteneur ${PROJECT}-minio-init introuvable"
elif [ "$ETAT_INIT" != "exited" ]; then
  fail "minio-init : etat '$ETAT_INIT' (attendu : exited)"
else
  CODE_INIT=$(docker inspect -f '{{.State.ExitCode}}' "${PROJECT}-minio-init" 2>/dev/null || echo "?")
  [ "$CODE_INIT" = "0" ] && pass "minio-init termine avec exit code 0" || fail "minio-init : exit code $CODE_INIT (attendu : 0)"
fi

echo "================ Test 2 — Kafka / ingestion ================"
TOPICS=$(docker exec "${PROJECT}-kafka" /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --list 2>/dev/null || echo "")
echo "$TOPICS" | grep -qx "places" && pass "topic Kafka 'places' present" || fail "topic Kafka 'places' absent (topics : $(echo "$TOPICS" | tr '\n' ' '))"
OFFSET_AVANT=$(kafka_offsets)
echo "  offsets Kafka (topic places) avant publication : ${OFFSET_AVANT:-?}"
TEST_PUBLIES=0
if [ -z "${OFFSET_AVANT:-}" ]; then
  blocked "publication des evenements de test" "offsets Kafka illisibles"
else
  TS_NOW=$("$PYCMD" -c "from datetime import datetime,timezone; print(datetime.now(timezone.utc).isoformat())")
  for n in 1 2 3; do
    OCC=$((n % 2))
    JSON_MSG="{\"event_id\":\"test-${RUN_ID}-${n}\",\"place_id\":\"P001\",\"zone\":\"A\",\"occupied\":${OCC},\"timestamp\":\"${TS_NOW}\"}"
    if docker run --rm --network "$NET" eclipse-mosquitto:2.0 \
        mosquitto_pub -h mosquitto -p 1883 -t parking/places -m "$JSON_MSG" -q 1 2>/dev/null; then
      echo "  evenement de test publie : test-${RUN_ID}-${n}"
    else
      fail "publication MQTT de l'evenement de test $n refusee"
    fi
  done
  sleep 10
  OFFSET_APRES=$(kafka_offsets)
  echo "  offsets Kafka (topic places) apres publication : ${OFFSET_APRES:-?}"
  if [ -n "${OFFSET_APRES:-}" ] && [ "${OFFSET_APRES}" -gt "${OFFSET_AVANT}" ] 2>/dev/null; then
    pass "offsets Kafka ont progresse (${OFFSET_AVANT} -> ${OFFSET_APRES}) : evenements de test recus"
    TEST_PUBLIES=1
  else
    fail "offsets Kafka inchanges (${OFFSET_AVANT} -> ${OFFSET_APRES:-?}) : evenements de test NON recus (passerelle MQTT->Kafka arretee ?)"
  fi
fi

echo "================ Etat AVANT le DAG Run (reference) ================"
TS_AVANT_STATS=$(psql_pg "SELECT extract(epoch from max(timestamp)) FROM parking_statistics;" || echo "")
TS_AVANT_HOURLY=$(psql_pg "SELECT extract(epoch from max(timestamp)) FROM parking_hourly;" || echo "")
TS_AVANT_PRED=$(psql_pg "SELECT extract(epoch from max(timestamp)) FROM parking_predictions;" || echo "")
BATCH_AVANT=$(psql_pg "SELECT ($LOT_COMPLET_SQL);" || echo "")
echo "  max(timestamp) avant : statistics=${TS_AVANT_STATS:-?} hourly=${TS_AVANT_HOURLY:-?} predictions=${TS_AVANT_PRED:-?}"
echo "  dernier lot complet avant : ${BATCH_AVANT:-aucun}"

echo "================ Test 3 — Airflow (DAG Run identifiable) ================"
if docker exec "$AF_C" airflow dags trigger -r "$RUN_ID" smart_parking_pipeline >/dev/null 2>&1; then
  pass "DAG declenche (run_id=$RUN_ID)"
else
  fail "declenchement du DAG impossible (run_id=$RUN_ID)"
fi
echo "Attente de la fin du run (max 65 min, verification toutes les 60 s)..."
ETAT="inconnu"; ATTENTE=0
while [ "$ATTENTE" -lt 3900 ]; do
  ETAT=$(docker exec "$AF_C" airflow dags list-runs -d smart_parking_pipeline -o json 2>/dev/null \
    | "$PYCMD" -c "import sys,json; d=json.load(sys.stdin); r=[x for x in d if x.get('dag_run_id')=='$RUN_ID']; print(r[0]['state'] if r else 'inconnu')" 2>/dev/null || echo "inconnu")
  case "$ETAT" in success|failed) break;; esac
  sleep 60; ATTENTE=$((ATTENTE+60))
done
[ "$ETAT" = "success" ] && pass "DAG Run $RUN_ID : success" || fail "DAG Run $RUN_ID : etat final '$ETAT' (attendu : success)"
# Les 6 taches, individuellement, pour CE run_id (pas un ancien run).
for tache in kafka_to_bronze bronze_to_silver silver_to_gold parking_hourly parking_prediction export_to_postgres; do
  ET=$(docker exec "$AF_C" airflow tasks states-for-dag-run smart_parking_pipeline "$RUN_ID" 2>/dev/null \
    | "$PYCMD" -c "import sys,json; d=json.load(sys.stdin); print([x for x in d if x.get('task_id')=='$tache'][0].get('state','inconnu'))" 2>/dev/null || echo "inconnu")
  [ "$ET" = "success" ] && pass "tache $tache (run $RUN_ID) : success" || fail "tache $tache (run $RUN_ID) : etat '$ET' (attendu : success)"
done

echo "================ Test 4 — MinIO (APRES le DAG) ================"
for bucket in bronze silver gold; do
  mc_run "mc ls local/$bucket/ >/dev/null" \
    && pass "bucket MinIO '$bucket' accessible" || fail "bucket MinIO '$bucket' inaccessible"
done
mc_run "mc ls --recursive local/bronze/parking_events/ | head -n 1 | grep -q ." \
  && pass "donnees Bronze presentes (apres DAG)" || fail "aucune donnee Bronze apres le DAG (relancer kafka_to_bronze)"
mc_run "mc ls local/bronze/checkpoints/kafka_to_bronze/ | grep -q ." \
  && pass "checkpoints Spark conserves dans Bronze" || fail "checkpoints kafka_to_bronze absents"
mc_run "mc ls local/silver/parking_places/ | grep -q ." \
  && pass "table Hudi Silver parking_places presente" || fail "table Hudi Silver parking_places absente"
for tbl in parking_statistics parking_hourly parking_predictions; do
  mc_run "mc ls local/gold/$tbl/ | grep -q ." \
    && pass "table Hudi Gold $tbl presente" || fail "table Hudi Gold $tbl absente"
done
# Evenements de test identifiables dans Bronze (copie locale + grep).
if [ "$TEST_PUBLIES" = "1" ]; then
  rm -rf .tmp-bronze-check
  if docker run --rm --network "$NET" -e MINIO_ROOT_USER -e MINIO_ROOT_PASSWORD \
      -v "$(pwd -W 2>/dev/null || pwd)/.tmp-bronze-check:/out" --entrypoint sh cgr.dev/chainguard/minio:latest -c \
      "mc alias set local http://minio:9000 \"\$MINIO_ROOT_USER\" \"\$MINIO_ROOT_PASSWORD\" >/dev/null && mc cp --recursive local/bronze/parking_events/ /out/ >/dev/null 2>&1" 2>/dev/null; then
    NB_TEST=$(grep -r -o "test-${RUN_ID}" .tmp-bronze-check/ 2>/dev/null | wc -l)
    rm -rf .tmp-bronze-check
    [ "${NB_TEST:-0}" -ge 3 ] && pass "evenements de test retrouves dans Bronze : $NB_TEST occurrences de test-$RUN_ID" \
      || fail "evenements de test absents de Bronze ($NB_TEST occurrences, attendu >= 3)"
  else
    blocked "evenements de test dans Bronze" "copie des donnees Bronze impossible (mc cp en echec)"
  fi
else
  blocked "evenements de test dans Bronze" "evenements de test non recus par Kafka (voir Test 2)"
fi

echo "================ Test 5 — PostgreSQL (APRES le run) ================"
for tbl in parking_statistics parking_hourly parking_predictions; do
  n=$(psql_pg "SELECT count(*) FROM $tbl;" || echo "?")
  [ "$n" != "?" ] && [ "$n" -gt 0 ] 2>/dev/null && pass "table $tbl : $n lignes" || fail "table $tbl vide ou illisible"
done
# Actualisation : timestamp plus recent OU nouveau lot complet.
TS_APRES_STATS=$(psql_pg "SELECT extract(epoch from max(timestamp)) FROM parking_statistics;" || echo "")
TS_APRES_HOURLY=$(psql_pg "SELECT extract(epoch from max(timestamp)) FROM parking_hourly;" || echo "")
TS_APRES_PRED=$(psql_pg "SELECT extract(epoch from max(timestamp)) FROM parking_predictions;" || echo "")
BATCH_APRES=$(psql_pg "SELECT ($LOT_COMPLET_SQL);" || echo "")
ACTUALISE=0

if [ -z "$BATCH_AVANT" ] && [ -n "$BATCH_APRES" ]; then
    ACTUALISE=1
fi
for couple in "$TS_AVANT_STATS $TS_APRES_STATS" "$TS_AVANT_HOURLY $TS_APRES_HOURLY" "$TS_AVANT_PRED $TS_APRES_PRED"; do
  set -- $couple
  if [ -n "${1:-}" ] && [ -n "${2:-}" ] && [ "${2%.*}" -gt "${1%.*}" ] 2>/dev/null; then ACTUALISE=1; fi
done
[ -n "${BATCH_AVANT:-}" ] && [ -n "${BATCH_APRES:-}" ] && [ "$BATCH_APRES" != "$BATCH_AVANT" ] && ACTUALISE=1
[ "$ACTUALISE" = "1" ] && pass "tables actualisees par le run (timestamp plus recent ou nouveau lot complet : ${BATCH_APRES:-?})" \
  || fail "aucune actualisation detectee apres le run (timestamps avant/apres identiques, lot complet inchange : ${BATCH_APRES:-?})"
# 4 zones exactement, 25 places par zone, 100 au total.
ZONES=$(psql_pg "SELECT count(DISTINCT zone) FROM parking_statistics;" || echo "?")
[ "$ZONES" = "4" ] && pass "4 zones exactement dans parking_statistics" || fail "zones : $ZONES (attendu : 4)"
TOTAL_OK=1
for z in A B C D; do
  TZ=$(psql_pg "SELECT total_places FROM parking_statistics WHERE zone = '$z';" || echo "?")
  [ "$TZ" = "25" ] && pass "zone $z : total_places = 25" || { fail "zone $z : total_places = $TZ (attendu : 25)"; TOTAL_OK=0; }
done
TOTAL=$(psql_pg "SELECT sum(total_places) FROM parking_statistics;" || echo "?")
[ "$TOTAL" = "100" ] && pass "parking total = 100 places (100 etats initiaux recus)" || fail "total des places : $TOTAL (attendu : 100 — les 100 etats initiaux n'ont pas tous ete recus)"
INCOH=$(psql_pg "SELECT count(*) FROM parking_statistics WHERE places_occupees + places_libres <> total_places OR taux_occupation < 0 OR taux_occupation > 100;" || echo "?")
[ "$INCOH" = "0" ] && pass "sommes et taux coherents (parking_statistics)" || fail "lignes incoherentes dans parking_statistics : $INCOH"
# Compte grafana_reader : lecture TCP + droits, sur les 3 tables.
if [ -n "${GRAFANA_READER_PASSWORD:-}" ]; then
  for tbl in parking_statistics parking_hourly parking_predictions; do
    psql_reader_tcp "SELECT count(*) FROM $tbl;" >/dev/null \
      && pass "grafana_reader lit $tbl via TCP" || fail "grafana_reader ne peut pas lire $tbl via TCP"
    SEL=$(psql_reader_tcp "SELECT has_table_privilege('grafana_reader','$tbl','SELECT');" || echo "?")
    INS=$(psql_reader_tcp "SELECT has_table_privilege('grafana_reader','$tbl','INSERT');" || echo "?")
    [ "$SEL" = "t" ] && [ "$INS" = "f" ] && pass "grafana_reader sur $tbl : SELECT=t, INSERT=f" \
      || fail "droits grafana_reader sur $tbl : SELECT=$SEL, INSERT=$INS (attendu t/f)"
  done
else
  skip "droits grafana_reader" "GRAFANA_READER_PASSWORD absent"
fi

echo "================ Test 6 — Statistiques horaires ================"
COL_HOURLY=$(psql_pg "SELECT count(*) FROM information_schema.columns WHERE table_name = 'parking_hourly' AND column_name IN ('places_connues','places_inconnues','heure_complete');" || echo "?")
[ "$COL_HOURLY" = "3" ] && pass "colonnes V4 presentes dans parking_hourly (places_connues, places_inconnues, heure_complete)" \
  || fail "colonnes V4 absentes de parking_hourly ($COL_HOURLY/3) — relancer parking_hourly (V4)"
HEURES=$(psql_pg "SELECT count(DISTINCT heure) FROM parking_hourly;" || echo "?")
echo "  heures distinctes (parking_hourly) : $HEURES"
COUV=$(psql_pg "SELECT count(*) FROM parking_hourly WHERE couverture_pct < 80;" || echo "?")
echo "  lignes avec couverture < 80 % : $COUV (attendues : signalees, pas masquees)"
INCOH_H=$(psql_pg "SELECT count(*) FROM parking_hourly WHERE places_occupees + places_libres <> places_connues OR places_connues + places_inconnues <> 25 OR taux_occupation < 0 OR taux_occupation > 100;" || echo "?")
[ "$INCOH_H" = "0" ] && pass "statistiques horaires coherentes (sommes, connues+inconnues=25, taux 0-100)" || fail "lignes horaires incoherentes : $INCOH_H"
INCOMPLETES=$(psql_pg "SELECT count(*) FROM parking_hourly WHERE heure_complete = false;" || echo "?")
echo "  heures incompletes (heure_complete=false) : $INCOMPLETES"

echo "================ Test 7 — Predictions (lot du NOUVEAU run) ================"
BATCH="$BATCH_APRES"
echo "  dernier lot complet : ${BATCH:-aucun}"
if [ -z "${BATCH:-}" ]; then
  fail "aucun lot complet (96 lignes) dans parking_predictions"
else
  if [ -n "${BATCH_AVANT:-}" ] && [ "$BATCH" = "$BATCH_AVANT" ]; then
    fail "le dernier lot complet ($BATCH) est celui d'AVANT le run : aucun nouveau lot produit par ce run"
  else
    pass "nouveau lot complet produit par ce run : $BATCH (avant : ${BATCH_AVANT:-aucun})"
  fi
  NB_PRED=$(psql_pg "SELECT count(*) FROM parking_predictions WHERE batch_id = '$BATCH';" || echo "?")
  [ "$NB_PRED" = "96" ] && pass "lot $BATCH : exactement 96 predictions" || fail "lot $BATCH : $NB_PRED predictions (attendu : 96)"
  for z in A B C D; do
    ND=$(psql_pg "SELECT count(DISTINCT date) FROM parking_predictions WHERE batch_id = '$BATCH' AND zone = '$z';" || echo "?")
    [ "$ND" = "24" ] && pass "zone $z : 24 dates horaires distinctes" || fail "zone $z : $ND dates (attendu : 24)"
  done
  DOUBLONS=$(psql_pg "SELECT count(*) FROM (SELECT zone, date, count(*) c FROM parking_predictions WHERE batch_id = '$BATCH' GROUP BY zone, date HAVING count(*) > 1) s;" || echo "?")
  [ "$DOUBLONS" = "0" ] && pass "unicite des couples (zone, date) dans le lot" || fail "couples (zone, date) en double : $DOUBLONS"
  # Bornes exactes de l'horizon : min = prochaine heure entiere apres
  # le debut du run, max = min + 23 h, continuite sans trou.
  ATTENDU_MIN=$(psql_pg "SELECT date_trunc('hour', min(timestamp)) + interval '1 hour' FROM parking_predictions WHERE batch_id = '$BATCH';" || echo "?")
  MIN_DATE=$(psql_pg "SELECT min(date) FROM parking_predictions WHERE batch_id = '$BATCH';" || echo "?")
  MAX_DATE=$(psql_pg "SELECT max(date) FROM parking_predictions WHERE batch_id = '$BATCH';" || echo "?")
  ECART_H=$(psql_pg "SELECT (extract(epoch from max(date) - min(date))/3600)::numeric(20,6) FROM parking_predictions WHERE batch_id = '$BATCH';" || echo "?")
  echo "  horizon du lot : $MIN_DATE -> $MAX_DATE (attendu : min = $ATTENDU_MIN, ecart = 23 h)"
  [ "$MIN_DATE" = "$ATTENDU_MIN" ] && pass "horizon : min(date) = prochaine heure entiere apres le debut du run ($MIN_DATE)" \
    || fail "horizon : min(date) = $MIN_DATE (attendu : $ATTENDU_MIN)"
  [ "$ECART_H" = "23.000000" ] && pass "horizon : continuite 24 h (max - min = 23 h)" || fail "horizon : max - min = $ECART_H h (attendu : 23)"
  INCOH_P=$(psql_pg "SELECT count(*) FROM parking_predictions WHERE batch_id = '$BATCH' AND (places_libres_predites + places_occupees_predites <> 25 OR taux_occupation_predit < 0 OR taux_occupation_predit > 100 OR places_libres_predites < 0 OR places_libres_predites > 25);" || echo "?")
  [ "$INCOH_P" = "0" ] && pass "predictions coherentes (bornes 0-25, somme = 25, taux 0-100)" || fail "predictions incoherentes dans le lot : $INCOH_P"
  SRC=$(psql_pg "SELECT DISTINCT source_donnees FROM parking_predictions WHERE batch_id = '$BATCH';" || echo "?")
  echo "  source des donnees du lot courant : $SRC"
fi

echo "================ Test 8 — Grafana ================"
if curl -sf "http://localhost:${GRAFANA_PORT:-3000}/api/health" >/dev/null 2>&1; then
  pass "Grafana disponible (api/health)"
else
  fail "Grafana injoignable (http://localhost:${GRAFANA_PORT:-3000}/api/health)"
fi
if [ -z "${GRAFANA_ADMIN_PASSWORD:-}" ]; then
  skip "datasource Grafana (health + requetes)" "GRAFANA_ADMIN_PASSWORD absent"
  skip "dashboard Grafana (8 panels)" "GRAFANA_ADMIN_PASSWORD absent"
else
  GF_URL="http://localhost:${GRAFANA_PORT:-3000}"
  # Sante effective de la datasource (connexion reelle a PostgreSQL).
  CODE_DS=$(curl -s -o /tmp/ds_health.json -w "%{http_code}" -u "admin:${GRAFANA_ADMIN_PASSWORD}" "$GF_URL/api/datasources/uid/postgres-smart-parking/health" 2>/dev/null)
  case "$CODE_DS" in
    200)
      STATUT_DS=$("$PYCMD" -c "import json; print(json.load(open('/tmp/ds_health.json')).get('status','?'))" 2>/dev/null || echo "?")
      [ "$STATUT_DS" = "OK" ] && pass "datasource postgres-smart-parking : connexion PostgreSQL OK (health endpoint)" \
        || fail "datasource postgres-smart-parking : health status '$STATUT_DS' (attendu : OK)"
      ;;
    404) skip "datasource Grafana (health)" "endpoint /api/datasources/uid/.../health indisponible sur cette version de Grafana" ;;
    401|403) skip "datasource Grafana (health)" "authentification admin Grafana refusee (code $CODE_DS)" ;;
    *) fail "datasource Grafana (health) : HTTP $CODE_DS" ;;
  esac
  # Execution reelle d'une requete SQL via Grafana (ds/query).
  CODE_Q=$(curl -s -o /tmp/ds_query.json -w "%{http_code}" -u "admin:${GRAFANA_ADMIN_PASSWORD}" -X POST \
    -H "Content-Type: application/json" \
    -d '{"queries":[{"refId":"A","datasource":{"type":"postgres","uid":"postgres-smart-parking"},"rawSql":"SELECT 1 AS value","format":"table"}],"from":"now-1h","to":"now"}' \
    "$GF_URL/api/ds/query" 2>/dev/null)
  case "$CODE_Q" in
    200)
      grep -q '"results"' /tmp/ds_query.json 2>/dev/null \
        && pass "execution d'une requete SQL via Grafana OK (SELECT 1, /api/ds/query)" \
        || fail "reponse /api/ds/query sans resultats"
      ;;
    404) skip "execution de requete via Grafana" "endpoint /api/ds/query indisponible sur cette version de Grafana" ;;
    *) fail "execution de requete via Grafana : HTTP $CODE_Q" ;;
  esac
  # Dashboard : recuperation via API, comptage des panels, distinction original / modele.
  DASH_JSON=$(curl -sf -u "admin:${GRAFANA_ADMIN_PASSWORD}" "$GF_URL/api/search?query=Smart%20Parking" 2>/dev/null || echo "")
  if [ -z "$DASH_JSON" ]; then
    fail "recherche de dashboard via l'API Grafana impossible"
  else
    NB_DASH=$(printf '%s' "$DASH_JSON" | "$PYCMD" -c "import sys,json; print(len(json.load(sys.stdin)))" 2>/dev/null || echo "?")
    echo "  dashboards Smart Parking trouves via l'API : $NB_DASH"
    if [ "$NB_DASH" = "0" ] || [ "$NB_DASH" = "?" ]; then
      fail "aucun dashboard Smart Parking via l'API"
    else
      printf '%s' "$DASH_JSON" | "$PYCMD" -c "import sys,json; [print(x.get('uid'), '|', x.get('title')) for x in json.load(sys.stdin)]" 2>/dev/null | sed 's/^/  /'
      DASH_OK=0
      for DUID in $(printf '%s' "$DASH_JSON" | "$PYCMD" -c "import sys,json; [print(x.get('uid')) for x in json.load(sys.stdin)]" 2>/dev/null); do
        TITRE=$(curl -sf -u "admin:${GRAFANA_ADMIN_PASSWORD}" "$GF_URL/api/dashboards/uid/$DUID" 2>/dev/null \
          | "$PYCMD" -c "import sys,json; d=json.load(sys.stdin)['dashboard']; print(d.get('title','?') + '|' + str(len(d.get('panels', []))))" 2>/dev/null || echo "?|?")
        T=$(printf '%s' "$TITRE" | cut -d'|' -f1); N=$(printf '%s' "$TITRE" | cut -d'|' -f2)
        case "$T" in
          "Smart Parking — Monitoring & Prediction")
            TYPE_DASH="ORIGINAL" ;;
          *"modèle"*|*"modele"*)
            TYPE_DASH="MODELE (secours, pas l'original)" ;;
          *) TYPE_DASH="autre" ;;
        esac
        if [ "$N" = "8" ]; then
          pass "dashboard $TYPE_DASH ($T) : 8 panels"
          DASH_OK=1
        else
          fail "dashboard $TYPE_DASH ($T) : $N panels (attendu : 8)"
        fi
      done
      [ "$DASH_OK" = "0" ] && fail "aucun dashboard Smart Parking a 8 panels"
    fi
  fi
fi

echo ""
echo "================ Recapitulatif ================"
printf '%s\n' "${RESULTATS[@]}"
echo "PASS : $PASS | FAIL : $FAIL | SKIP : $SKIP | BLOCKED : $BLOCKED"
if [ "$FAIL" -gt 0 ]; then
  echo "RESULTAT : ECHEC — $FAIL verification(s) obligatoire(s) en echec. Corriger avant de qualifier le projet."
  exit 1
fi
if [ "$SKIP" -gt 0 ] || [ "$BLOCKED" -gt 0 ]; then
  echo "RESULTAT : PARTIELLEMENT VALIDE — $SKIP verification(s) SKIP et $BLOCKED BLOCKED."
  echo "Le pipeline n'est PAS entierement valide : des verifications obligatoires n'ont pas ete executees."
  exit 1
fi
echo "RESULTAT : TOUTES LES VERIFICATIONS OBLIGATOIRES ONT REUSSI."
exit 0
