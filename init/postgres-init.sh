#!/bin/sh
# Execute au premier demarrage de PostgreSQL (volume vide uniquement).
# Sur une base EXISTANTE, ce script ne tourne pas : utiliser alors
# scripts/apply-postgres-reader.sh (meme SQL, via docker exec).
# Fins de ligne LF (.gitattributes).
set -eu

if [ -z "${GRAFANA_READER_PASSWORD:-}" ]; then
  echo "GRAFANA_READER_PASSWORD non defini : compte grafana_reader non cree."
  echo "Definir le mot de passe dans .env, puis relancer apply-postgres-reader.sh."
  exit 0
fi

# Note : ce script est execute PAR l'entrypoint PostgreSQL, DANS le
# conteneur. L'expansion de $GRAFANA_READER_PASSWORD a donc lieu
# dans le conteneur (variable d'environnement du conteneur, definie
# par docker-compose.yml) : le mot de passe n'apparait jamais dans
# les arguments d'une commande de l'hote.
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
  -v reader_pwd="$GRAFANA_READER_PASSWORD" \
  -f /init/grafana-reader.sql

echo "Compte grafana_reader cree / mis a jour."
