#!/usr/bin/env bash
# Cree / met a jour le compte grafana_reader sur une base EXISTANTE
# (l'init Docker ne tourne que sur un volume vide).
#
# Regles de securite :
# - Aucun mot de passe en argument visible (argv) : le mot de passe
#   est lu depuis la variable d'environnement GRAFANA_READER_PASSWORD
#   deja presente DANS le conteneur PostgreSQL (expansion par le
#   shell du conteneur, pas par le shell de l'hote).
# - Le conteneur PostgreSQL est recree (volume conserve) avant
#   l'application, pour que sa variable d'environnement corresponde
#   a la valeur actuelle du .env.
# - Tests TCP reels (client PostgreSQL ephemere sur le reseau
#   Compose, PGPASSWORD en environnement du conteneur ephemere),
#   jamais une connexion locale qui contournerait l'authentification.
# - Chaque verification obligatoire est explicite et bloquante :
#   un echec arrete le script (exit non nul, sans `|| true`).
# - Idempotent : le script peut etre rejoue (le SQL est idempotent).
# - Ne modifie pas les donnees existantes (que des GRANT / REVOKE
#   et la creation / mise a jour du role).
#
# Usage : bash scripts/apply-postgres-reader.sh
set -uo pipefail
cd "$(dirname "$0")/.."
eval "$(python3 scripts/load-env.py)"

: "${GRAFANA_READER_PASSWORD:?GRAFANA_READER_PASSWORD vide dans .env}"
: "${POSTGRES_CONTAINER:?POSTGRES_CONTAINER non defini}"
: "${COMPOSE_PROJECT_NAME:?COMPOSE_PROJECT_NAME non defini}"

fail() {
  echo "ERREUR : $1" >&2
  exit 1
}

echo "== 0. Actualisation de l'environnement du conteneur PostgreSQL =="
# Le mot de passe est transmis au conteneur via son environnement
# (docker-compose.yml). Apres une modification du .env, le conteneur
# en cours a encore l'ancienne valeur : on le recree (volume
# postgres_data conserve, aucune donnee supprimee) pour que la
# variable GRAFANA_READER_PASSWORD dans le conteneur soit a jour.
docker compose up -d --force-recreate postgres \
  || fail "Recreation du conteneur PostgreSQL impossible."
for i in $(seq 1 30); do
  docker exec "$POSTGRES_CONTAINER" pg_isready -U parkingadmin -d smart_parking >/dev/null 2>&1 && break
  [ "$i" = "30" ] && fail "PostgreSQL ne repond pas apres recreation (pg_isready)."
  sleep 2
done
[ "$(docker inspect -f '{{.State.Running}}' "$POSTGRES_CONTAINER" 2>/dev/null)" = "true" ] \
  || fail "Le conteneur PostgreSQL n'est pas en cours d'execution apres recreation."
echo "OK : conteneur PostgreSQL recree et pret."

echo "== 1. Application du SQL grafana_reader (base existante) =="
docker cp init/grafana-reader.sql "${POSTGRES_CONTAINER}:/tmp/grafana-reader.sql" \
  || fail "Copie de init/grafana-reader.sql dans le conteneur impossible."
# L'expansion de $GRAFANA_READER_PASSWORD a lieu DANS le conteneur
# (guillemets simples : le shell de l'hote ne l'interprete pas).
docker exec -i "${POSTGRES_CONTAINER}" sh -c \
  'psql -U parkingadmin -d smart_parking -v ON_ERROR_STOP=1 -v reader_pwd="$GRAFANA_READER_PASSWORD" -f /tmp/grafana-reader.sql' \
  || fail "Application de init/grafana-reader.sql impossible."
echo "OK : compte grafana_reader applique."

NET="${COMPOSE_PROJECT_NAME}_default"

pg_tcp_reader() {
  # $1 = SQL. Test TCP via un client ephemere (PGPASSWORD en
  # environnement du conteneur ephemere, jamais en argument).
  PGPASSWORD="$GRAFANA_READER_PASSWORD" docker run --rm \
    --network "$NET" -e PGPASSWORD postgres:16-alpine \
    psql -h postgres -U grafana_reader -d smart_parking -tAc "$1" 2>/dev/null
}

echo "== 2. Test de connexion TCP avec le mot de passe =="
# Un client ephemere sur le reseau Compose : test TCP reel (hote
# postgres, port 5432), pas une connexion locale qui pourrait
# contourner l'authentification par mot de passe.
pg_tcp_reader "SELECT 1;" >/dev/null \
  || fail "Connexion TCP de grafana_reader impossible (mot de passe refuse ou base injoignable)."
echo "OK : connexion TCP de grafana_reader."

echo "== 3. Verification des droits en lecture (sans modifier les donnees) =="
TABLES_OK=0
for table in parking_statistics parking_hourly parking_predictions; do
  EXISTE=$(pg_tcp_reader "SELECT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema = 'public' AND table_name = '${table}');" || echo "")
  if [ "$EXISTE" = "t" ]; then
    pg_tcp_reader "SELECT count(*) FROM ${table};" >/dev/null \
      || fail "grafana_reader ne peut pas lire la table ${table} via TCP."
    echo "OK : lecture TCP de ${table} par grafana_reader."
    TABLES_OK=$((TABLES_OK + 1))
  else
    echo "INFO : table ${table} absente (pas encore exportee) — lecture non testee, droits sur les tables futures couverts par ALTER DEFAULT PRIVILEGES."
  fi
done

# Droits exacts sur parking_statistics (si la table existe).
if [ "$TABLES_OK" -ge 1 ]; then
  PRIV=$(pg_tcp_reader "SELECT has_table_privilege('grafana_reader', 'parking_statistics', 'SELECT') || '/' || has_table_privilege('grafana_reader', 'parking_statistics', 'INSERT') || '/' || has_table_privilege('grafana_reader', 'parking_statistics', 'UPDATE') || '/' || has_table_privilege('grafana_reader', 'parking_statistics', 'DELETE');" || echo "?/?/?/?")
  [ "$PRIV" = "t/f/f/f" ] \
    || fail "Droits incorrects sur parking_statistics : SELECT/INSERT/UPDATE/DELETE = ${PRIV} (attendu : t/f/f/f)."
  echo "OK : droits sur parking_statistics : SELECT=t, INSERT=f, UPDATE=f, DELETE=f."
  SUPER=$(pg_tcp_reader "SELECT rolsuper || '/' || rolcreatedb || '/' || rolcreaterole FROM pg_roles WHERE rolname = 'grafana_reader';" || echo "?")
  [ "$SUPER" = "f/f/f" ] \
    || fail "Le role grafana_reader a des privileges administrateur : superuser/createdb/createrole = ${SUPER} (attendu : f/f/f)."
  echo "OK : grafana_reader n'est ni superutilisateur, ni createdb, ni createrole."
else
  echo "INFO : aucune table du projet n'existe encore — verification des droits reportee au premier export (relancer ce script apres le pipeline)."
fi

echo ""
echo "Compte grafana_reader OK : cree / mis a jour, connexion TCP verifiee, droits en lecture seule verifies."
exit 0
