#!/bin/sh
# Cree les buckets Bronze / Silver / Gold dans MinIO au premier demarrage.
# Execute par le service `minio-init` de docker-compose.yml (image minio/mc).
# Les variables MINIO_ROOT_USER / MINIO_ROOT_PASSWORD sont OBLIGATOIRES
# (compose les declare avec :? ; ce script echoue aussi sans elles).
# Idempotent : `mc mb --ignore-existing` ne fait rien si le bucket existe.
# Ne supprime AUCUN bucket existant. Fins de ligne LF (.gitattributes).
set -eu

: "${MINIO_ROOT_USER:?MINIO_ROOT_USER est obligatoire}"
: "${MINIO_ROOT_PASSWORD:?MINIO_ROOT_PASSWORD est obligatoire}"

TRIES=0
until mc alias set local http://minio:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null 2>&1; do
  TRIES=$((TRIES + 1))
  if [ "$TRIES" -ge 30 ]; then
    echo "ERREUR : MinIO injoignable apres 60 s, abandon."
    exit 1
  fi
  echo "En attente de MinIO... ($TRIES/30)"
  sleep 2
done

for bucket in bronze silver gold; do
  mc mb --ignore-existing "local/$bucket"
  echo "Bucket OK : $bucket"
done

# Verification : les trois buckets existent effectivement.
for bucket in bronze silver gold; do
  mc ls "local/$bucket" >/dev/null || { echo "ERREUR : bucket $bucket introuvable apres creation."; exit 1; }
done

echo "Initialisation MinIO terminee : bronze, silver, gold presents."
