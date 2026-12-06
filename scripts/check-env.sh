#!/usr/bin/env bash
# Verifie la configuration locale SANS afficher les secrets
# (seules la presence, la longueur et les erreurs sont affichees).
# Toutes les erreurs sont collectees : le script ne s'arrete pas
# a la premiere (pas de `set -e` sur les verifications).
# Usage : bash scripts/check-env.sh
# Dependance PyYAML : optionnelle. Elle n'est utilisee que comme
# repli si `docker compose config --quiet` n'est pas disponible ;
# sans PyYAML, la validation YAML est ignoree avec un avertissement.
cd "$(dirname "$0")/.."
FAIL=0
err() { echo "ERREUR : $1"; FAIL=1; }
ok()  { echo "OK   : $1"; }

[ -f .env ] || { echo "ERREUR : .env absent. Faire : cp .env.example .env"; exit 1; }

# Chargement sur (sans expansion shell, via scripts/load-env.py).
eval "$(python3 scripts/load-env.py)"

for key in PARKING_DB_PASSWORD MINIO_ROOT_USER MINIO_ROOT_PASSWORD GRAFANA_READER_PASSWORD GRAFANA_ADMIN_PASSWORD; do
  val="${!key:-}"
  if [ -z "$val" ]; then err "$key vide ou absent dans .env"; continue; fi
  case "$key" in
    *PASSWORD*)
      echo "$val" | grep -q "CHANGE_ME" && { err "$key contient encore un placeholder CHANGE_ME"; continue; }
      [ "${#val}" -ge 12 ] || { err "$key trop court (${#val} caracteres, minimum 12)"; continue; }
      if printf '%s' "$val" | grep -qF '$' || printf '%s' "$val" | grep -qF '`' || printf '%s' "$val" | grep -qF '"' || printf '%s' "$val" | grep -qF "'" || printf '%s' "$val" | grep -qF ' '; then
        echo "AVERTISSEMENT : $key contient un caractere special (dollar, accent grave, guillemet ou espace) : eviter pour rester compatible avec tous les scripts."
      fi
      ok "$key present (${#val} caracteres)"
      ;;
    *) ok "$key present" ;;
  esac
done

# Les 4 mots de passe doivent etre tous differents (6 comparaisons).
for pair in "PARKING_DB_PASSWORD MINIO_ROOT_PASSWORD" "PARKING_DB_PASSWORD GRAFANA_READER_PASSWORD" "PARKING_DB_PASSWORD GRAFANA_ADMIN_PASSWORD" "MINIO_ROOT_PASSWORD GRAFANA_READER_PASSWORD" "MINIO_ROOT_PASSWORD GRAFANA_ADMIN_PASSWORD" "GRAFANA_READER_PASSWORD GRAFANA_ADMIN_PASSWORD"; do
  set -- $pair; a="${!1:-}"; b="${!2:-}"
  [ -n "$a" ] && [ -n "$b" ] && [ "$a" = "$b" ] && err "les mots de passe $1 et $2 sont identiques"
done

# Coherence .env / .env.example et integrite des valeurs.
# - Chaque variable *PASSWORD* du .env doit exister comme placeholder
#   dans .env.example (sinon le .env.example est incomplet).
# - Aucun retour a la ligne dans les valeurs : les fichiers .env et
#   .env.example doivent etre en fins de ligne LF (pas de CRLF), sans
#   cle en double (une valeur coupee sur deux lignes serait lue comme
#   deux cles differentes et casserait le chargement).
python3 - << 'PYEOF_CHECK'
import pathlib, sys
env = pathlib.Path(".env")
ex = pathlib.Path(".env.example")
erreurs = []
for nom, chemin in ((".env", env), (".env.example", ex)):
    contenu = chemin.read_bytes()
    if b"\r" in contenu:
        erreurs.append(f"{nom} contient des retours chariot (CRLF) : convertir en LF")
cles_env = {}
for ligne in env.read_text(encoding="utf-8").splitlines():
    ligne = ligne.strip()
    if not ligne or ligne.startswith("#") or "=" not in ligne:
        continue
    cle, val = ligne.split("=", 1)
    cle = cle.strip()
    if cle in cles_env:
        erreurs.append(f".env : cle en double : {cle}")
    cles_env[cle] = val
placeholders = {}
for ligne in ex.read_text(encoding="utf-8").splitlines():
    ligne = ligne.strip()
    if not ligne or ligne.startswith("#") or "=" not in ligne:
        continue
    cle, val = ligne.split("=", 1)
    placeholders[cle.strip()] = val.strip()
for cle in sorted(cles_env):
    if "PASSWORD" in cle:
        if cle not in placeholders:
            erreurs.append(f"{cle} present dans .env mais absent de .env.example")
        elif "CHANGE_ME" not in placeholders[cle]:
            erreurs.append(f"{cle} n'est pas un placeholder dans .env.example")
for e in erreurs:
    print(f"ERREUR : {e}")
sys.exit(1 if erreurs else 0)
PYEOF_CHECK
[ $? -eq 0 ] || FAIL=1

# Variables optionnelles d'images : si definies, non vides.
for img in SPARK_IMAGE AIRFLOW_IMAGE; do
  v="${!img:-}"
  [ -n "$v" ] && ok "$img = $v" || echo "INFO : $img non defini (defaut : parking-spark:local / parking-airflow:local)"
done

# Nom de projet et ports valides.
case "${COMPOSE_PROJECT_NAME:-}" in ""|*[!a-z0-9_-]*) err "COMPOSE_PROJECT_NAME invalide (lettres minuscules, chiffres, - et _ uniquement)";; *) ok "COMPOSE_PROJECT_NAME = ${COMPOSE_PROJECT_NAME}";; esac
for p in MQTT_PORT KAFKA_PORT MINIO_API_PORT MINIO_CONSOLE_PORT AIRFLOW_PORT GRAFANA_PORT; do
  v="${!p:-}"
  case "$v" in ''|*[!0-9]*) err "$p invalide : '$v' (entier 1-65535 attendu)";; *) [ "$v" -ge 1 ] && [ "$v" -le 65535 ] && ok "$p = $v" || err "$p hors plage : $v";; esac
done

# Validation docker-compose.yml : docker compose si disponible, sinon YAML.
if command -v docker >/dev/null 2>&1 && docker compose version >/dev/null 2>&1; then
  docker compose config --quiet && ok "docker compose config --quiet OK" || err "docker compose config --quiet a echoue"
elif python3 -c "import yaml" 2>/dev/null; then
  python3 -c "import yaml; yaml.safe_load(open('docker-compose.yml'))" && ok "docker-compose.yml est du YAML valide (repli PyYAML)" || err "docker-compose.yml invalide"
else
  echo "AVERTISSEMENT : ni Docker Compose ni PyYAML disponibles : validation YAML ignoree."
fi

bash scripts/verify-no-secrets.sh || FAIL=1

if [ "$FAIL" = 0 ]; then echo "Configuration locale OK."; exit 0;
else echo "Configuration locale INVALIDE : corriger les erreurs ci-dessus."; exit 1; fi
