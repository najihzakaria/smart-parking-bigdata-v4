#!/usr/bin/env bash
# Rotation interactive et NON DESTRUCTIVE des mots de passe.
# Ne supprime AUCUN volume (pas de `docker compose down -v`).
#
# Regles de securite appliquees par ce script :
# - Anciens et nouveaux identifiants dans des variables DISTINCTES
#   (OLD_* / NEW_*) ; aucune variable n'est reutilisee.
# - Les variables d'environnement sont RECHARGEES (load-env.py)
#   apres chaque modification du .env ; aucune variable ne conserve
#   une ancienne valeur apres mise a jour.
# - Aucun mot de passe n'est affiche (ni en clair, ni en partie,
#   ni encode) et aucun ne transite par les arguments visibles
#   d'une commande (argv) :
#   * PostgreSQL : SQL genere par Python (echappement %L) et envoye
#     via stdin pipe vers `docker exec -i <postgres> psql`.
#   * grafana_reader : variable d'environnement GRAFANA_READER_PASSWORD
#     deja presente DANS le conteneur PostgreSQL (expansion dans le
#     conteneur, pas sur l'hote) — voir scripts/apply-postgres-reader.sh.
#   * Grafana : requetes API en Python (urllib + json.dumps), mots de
#     passe en variables d'environnement du processus Python.
#   * Verifications TCP : PGPASSWORD / MINIO_ROOT_PASSWORD transmis
#     par l'environnement des conteneurs ephemeres (-e SANS valeur),
#     jamais en argument.
# - Chaque etape obligatoire est verifiee explicitement ; un echec
#   arrete immediatement la procedure (exit non nul, sans `|| true`).
# - Un fichier d'etat (backups/rotation-state-<date>.txt, jamais
#   commite, SANS mot de passe) indique pour chaque etape :
#   FAIT / ECHOUÉ / NON FAIT, avec une section RECUPERATION.
# - L'ancien .env est sauvegarde avant toute modification dans
#   backups/.env.avant-rotation-<date> (chmod 600) ; il est
#   SUPPRIME apres une rotation reussie (les anciens mots de passe
#   sont exposes, ils ne doivent pas trainer sur le disque).
# - Le script ne pretend pas avoir effectue la rotation sur une
#   machine distante : il tourne sur la machine locale.
#
# Methodes (voir SECURITY_ROTATION.md pour le detail) :
# - PostgreSQL : modification du role EN BASE, verification TCP
#   nouveau mot de passe OK / ancien mot de passe refuse.
# - MinIO : methode officielle (docs.min.io, "Rotate root
#   credentials") : on garde MINIO_ROOT_USER, on ne tourne que
#   MINIO_ROOT_PASSWORD, nouvelle valeur dans le .env, recreation
#   CONTROLEE du conteneur (volume conserve), verification ensuite.
#   Le changement via la console n'est PAS une procedure validee
#   ici : il n'est pas utilise par ce script.
# - Grafana : admin via l'API ; grafana_reader via la base.
# - Airflow : manuel uniquement (documente, non automatise ici).
#
# Usage : bash scripts/rotate-passwords.sh
set -uo pipefail
cd "$(dirname "$0")/.."

# ---------- Preconditions ----------
command -v python3 >/dev/null 2>&1 || { echo "ERREUR : python3 introuvable." >&2; exit 1; }
command -v docker >/dev/null 2>&1 || { echo "ERREUR : docker introuvable." >&2; exit 1; }
command -v openssl >/dev/null 2>&1 || { echo "ERREUR : openssl introuvable." >&2; exit 1; }
docker compose version >/dev/null 2>&1 || { echo "ERREUR : docker compose introuvable." >&2; exit 1; }
[ -f .env ] || { echo "ERREUR : .env absent. Creer le fichier avant la rotation (voir docs/LOCAL_ACTIONS.md)." >&2; exit 1; }

# ---------- Fichier d'etat ----------
STAMP=$(date +%Y%m%d-%H%M%S)
mkdir -p backups
STATE_FILE="backups/rotation-state-${STAMP}.txt"
OLD_ENV_BACKUP="backups/.env.avant-rotation-${STAMP}"
{
  echo "Rotation des identifiants — ${STAMP}"
  echo "Ce fichier ne contient AUCUN mot de passe."
  echo ""
  echo "=== RECUPERATION (en cas de rotation partielle) ==="
  echo "Ne pas relancer les services au hasard. Identifier d'abord"
  echo "l'etape ECHOUEE ci-dessous, puis appliquer la procedure"
  echo "correspondante."
  echo ""
  echo "L'ancien .env (avant rotation) est conserve dans :"
  echo "  ${OLD_ENV_BACKUP}"
  echo "(permissions 600 ; supprime apres une rotation reussie ;"
  echo "il contient les ANCIENS mots de passe.)"
  echo ""
  echo "Pour revenir a l'ancien etat d'un service :"
  echo "  1. Restaurer l'ancien .env :"
  echo "       cp ${OLD_ENV_BACKUP} .env"
  echo "  2. PostgreSQL : remettre l'ancien mot de passe du role en base"
  echo "     (voir SECURITY_ROTATION.md, section 1, avec l'ancienne"
  echo "     valeur lue dans le fichier ci-dessus), puis recreer spark :"
  echo "       docker compose up -d --force-recreate spark"
  echo "  3. MinIO : restaurer l'ancien .env puis :"
  echo "       docker compose up -d --force-recreate minio spark"
  echo "  4. grafana_reader : relancer bash scripts/apply-postgres-reader.sh"
  echo "     (apres restauration de l'ancien .env), puis recreer grafana :"
  echo "       docker compose up -d --force-recreate grafana"
  echo "  5. Admin Grafana : le changer via l'interface (admin > Change"
  echo "     password) ou via l'API, puis mettre a jour le .env."
  echo "Apres recuperation, verifier avec bash scripts/check-env.sh puis"
  echo "bash scripts/test-pipeline.sh avant toute nouvelle tentative."
  echo "En cas de doute, restaurer les volumes depuis la sauvegarde"
  echo "creee a l'etape 0 (voir docs/BACKUP_RESTORE.md)."
  echo ""
  echo "=== ETAPES ==="
} > "$STATE_FILE"

# ---------- Helpers d'etat ----------
step_ok() { # $1 = message, $2 = nom de l'etape
  echo "OK   : $1"
  echo "ETAPE: $2 — ETAT: FAIT" >> "$STATE_FILE"
}
step_fail() { # $1 = message, $2 = nom de l'etape
  echo "ERREUR : $1" >&2
  echo "ETAPE: $2 — ETAT: ECHOUE — $1" >> "$STATE_FILE"
  echo ""
  echo "ROTATION INCOMPLETE — voir ${STATE_FILE} (section RECUPERATION)."
  echo "L'ancien .env est conserve dans ${OLD_ENV_BACKUP}."
  exit 1
}
step_info() { # $1 = message, $2 = nom de l'etape
  echo "INFO : $1"
  echo "ETAPE: $2 — ETAT: NON FAIT — $1" >> "$STATE_FILE"
}

# ---------- Helpers generaux ----------
reload_env() {
  # Recharge les variables depuis le .env (sans expansion shell).
  eval "$(python3 scripts/load-env.py)"
}

valider_mot_de_passe() {
  # $1 = mot de passe (jamais affiche). Retour 0 si valide.
  # Regles : >= 12 caracteres ; caracteres $ ` " ' espace, tabulation
  # ou retour a la ligne REFUSES (ils compliquent le passage par les
  # scripts shell et les fichiers .env). Les caracteres + / = des
  # mots de passe generes par `openssl rand -base64` sont ACCEPTES.
  ROTATE_PW_CHECK="$1" python3 - <<'PYEOF'
import os, sys
pw = os.environ.get("ROTATE_PW_CHECK", "")
interdits = set("$`\"' \t\n\r")
if len(pw) < 12:
    print("Mot de passe trop court (minimum 12 caracteres).", file=sys.stderr)
    sys.exit(1)
if set(pw) & interdits:
    print("Caracteres interdits : $ ` \" apostrophe, espace, tabulation ou retour a la ligne.", file=sys.stderr)
    print("Les caracteres + / = (base64) sont autorises.", file=sys.stderr)
    sys.exit(1)
PYEOF
}

ask_password() {
  # $1 = description. Saisie masquee ; vide = generation openssl.
  # Redemande tant que le mot de passe est invalide. N'affiche rien.
  local desc="$1" val=""
  while true; do
    printf '%s (vide = generer automatiquement, min 12 caracteres) : ' "$desc" >&2
    IFS= read -rs val; echo "" >&2
    if [ -z "$val" ]; then
      val=$(openssl rand -base64 24 | tr -d '\n')
      echo "Mot de passe genere automatiquement (il sera ecrit dans le .env a l'etape suivante)." >&2
    fi
    if valider_mot_de_passe "$val"; then
      break
    fi
    echo "Veuillez saisir un autre mot de passe." >&2
  done
  printf '%s' "$val"
}

update_env() {
  # $1 = cle, $2 = valeur. Mise a jour sure du .env via Python.
  # La valeur transite par l'environnement du processus Python,
  # jamais par ses arguments (argv visible).
  ROTATE_KEY="$1" ROTATE_VALUE="$2" python3 - <<'PYEOF'
import os, pathlib, re
key = os.environ["ROTATE_KEY"]
val = os.environ["ROTATE_VALUE"]
p = pathlib.Path(".env")
t = p.read_text(encoding="utf-8")
t2, n = re.subn(rf"^{re.escape(key)}=.*$", f"{key}={val}", t, flags=re.M)
if n == 0:
    t2 = t.rstrip("\n") + f"\n{key}={val}\n"
p.write_text(t2, encoding="utf-8")
print(f".env mis a jour : {key} (valeur non affichee)")
PYEOF
}

recreer_services() {
  # $@ = noms de services compose. Verifie que chaque conteneur
  # recree est bien en cours d'execution apres recreation.
  docker compose up -d --force-recreate "$@" || return 1
  local svc cont
  for svc in "$@"; do
    cont="${COMPOSE_PROJECT_NAME}-${svc}"
    [ "$(docker inspect -f '{{.State.Running}}' "$cont" 2>/dev/null)" = "true" ] || return 1
  done
  return 0
}

pg_tcp() {
  # Test TCP reel via un client PostgreSQL ephemere sur le reseau
  # Compose (hote postgres, port 5432). $1 = utilisateur,
  # $2 = mot de passe (transmis par l'environnement du conteneur
  # ephemere, jamais en argument), $3 = SQL. Retourne le code de
  # sortie de psql (0 = authentification + requete OK).
  local user="$1" sql="$3"
  PGPASSWORD="$2" docker run --rm \
    --network "${COMPOSE_PROJECT_NAME}_default" \
    -e PGPASSWORD postgres:16-alpine \
    psql -h postgres -U "$user" -d smart_parking -tAc "$sql" >/dev/null 2>&1
}

attendre_grafana() {
  # Attend que Grafana reponde sur /api/health (sans authentification).
  local i
  for i in $(seq 1 30); do
    curl -sf "http://localhost:${GRAFANA_PORT:-3000}/api/health" >/dev/null 2>&1 && return 0
    sleep 2
  done
  return 1
}

grafana_api() {
  # Operations Grafana en Python (urllib + json.dumps) : aucun secret
  # en argument, aucun JSON construit par interpolation shell.
  # $1 = mode : change-password | verify-new | verify-old-refused | datasource-health
  # Mots de passe en variables d'environnement du processus Python.
  GRAFANA_MODE="$1" python3 - <<'PYEOF'
import json, os, sys, urllib.request, urllib.error

mode = os.environ["GRAFANA_MODE"]
port = os.environ.get("GRAFANA_PORT", "3000")
base = "http://localhost:" + port + "/api"
old = os.environ.get("GRAFANA_OLD_PASSWORD", "")
new = os.environ.get("GRAFANA_NEW_PASSWORD", "")

def req(path, method="GET", user=None, password=None, body=None):
    url = base + path
    data = json.dumps(body).encode("utf-8") if body is not None else None
    r = urllib.request.Request(url, data=data, method=method)
    if body is not None:
        r.add_header("Content-Type", "application/json")
    if user is not None:
        mgr = urllib.request.HTTPPasswordMgrWithDefaultRealm()
        mgr.add_password(None, url, user, password or "")
        opener = urllib.request.build_opener(urllib.request.HTTPBasicAuthHandler(mgr))
        return opener.open(r, timeout=15)
    return urllib.request.urlopen(r, timeout=15)

try:
    if mode == "change-password":
        req("/user/password", method="PUT", user="admin", password=old,
            body={"oldPassword": old, "newPassword": new, "confirmNew": new})
        print("Mot de passe admin Grafana change via l'API.")
    elif mode == "verify-new":
        req("/user", user="admin", password=new)
        print("Authentification admin Grafana avec le NOUVEAU mot de passe : OK.")
    elif mode == "verify-old-refused":
        try:
            req("/user", user="admin", password=old)
        except urllib.error.HTTPError as e:
            if e.code in (401, 403):
                print("Ancien mot de passe admin Grafana refuse (attendu) : OK.")
                sys.exit(0)
            print("Verification ancien mot de passe : reponse HTTP inattendue : " + str(e.code), file=sys.stderr)
            sys.exit(1)
        print("ECHEC : l'ANCIEN mot de passe admin Grafana fonctionne encore.", file=sys.stderr)
        sys.exit(1)
    elif mode == "datasource-health":
        with req("/datasources/uid/postgres-smart-parking/health", user="admin", password=new) as resp:
            data = json.load(resp)
        if data.get("status") == "OK":
            print("Datasource PostgreSQL : " + str(data.get("message", "OK")))
            sys.exit(0)
        print("Datasource PostgreSQL : statut inattendu : " + str(data), file=sys.stderr)
        sys.exit(1)
    else:
        print("Mode Grafana inconnu : " + mode, file=sys.stderr)
        sys.exit(2)
except urllib.error.HTTPError as e:
    print("Erreur HTTP Grafana : " + str(e.code) + " " + str(e.reason), file=sys.stderr)
    sys.exit(1)
except urllib.error.URLError as e:
    print("Grafana injoignable : " + str(e.reason), file=sys.stderr)
    sys.exit(1)
PYEOF
}

# ---------- Chargement initial et capture des ANCIENS identifiants ----------
reload_env
: "${POSTGRES_CONTAINER:?POSTGRES_CONTAINER non defini}"
: "${MINIO_CONTAINER:?MINIO_CONTAINER non defini}"
: "${GRAFANA_CONTAINER:?GRAFANA_CONTAINER non defini}"
: "${COMPOSE_PROJECT_NAME:?COMPOSE_PROJECT_NAME non defini}"

OLD_DB="${PARKING_DB_PASSWORD:-}"
OLD_MINIO="${MINIO_ROOT_PASSWORD:-}"
OLD_READER="${GRAFANA_READER_PASSWORD:-}"
OLD_GRAFANA_ADMIN="${GRAFANA_ADMIN_PASSWORD:-}"
[ -n "$OLD_DB" ] || step_fail "PARKING_DB_PASSWORD vide dans .env." "preparation"
[ -n "$OLD_MINIO" ] || step_fail "MINIO_ROOT_PASSWORD vide dans .env." "preparation"
[ -n "$OLD_READER" ] || step_fail "GRAFANA_READER_PASSWORD vide dans .env." "preparation"
[ -n "$OLD_GRAFANA_ADMIN" ] || step_fail "GRAFANA_ADMIN_PASSWORD vide dans .env." "preparation"

# Sauvegarde de l'ancien .env (pour la recuperation). Supprime apres
# une rotation reussie ; conserve en cas d'echec.
cp .env "$OLD_ENV_BACKUP" || step_fail "Impossible de sauvegarder l'ancien .env." "preparation"
chmod 600 "$OLD_ENV_BACKUP"
echo "Ancien .env sauvegarde dans ${OLD_ENV_BACKUP} (supprime apres rotation reussie)."

# ---------- Etape 0 : sauvegarde prealable (obligatoire) ----------
echo ""
echo "== 0. Sauvegarde prealable (obligatoire) =="
bash scripts/backup.sh || step_fail "La sauvegarde a echoue : rotation annulee." "sauvegarde"
step_ok "Sauvegarde prealable terminee." "sauvegarde"

# ---------- Etape 1 : PostgreSQL (parkingadmin) ----------
echo ""
echo "== 1. PostgreSQL (parkingadmin) =="
NEW_DB=$(ask_password "Nouveau mot de passe PostgreSQL")
[ "$NEW_DB" != "$OLD_DB" ] || step_fail "Le nouveau mot de passe PostgreSQL est identique a l'ancien." "postgresql"
update_env PARKING_DB_PASSWORD "$NEW_DB" || step_fail "Mise a jour du .env (PARKING_DB_PASSWORD) impossible." "postgresql"
reload_env
# Modification du role EN BASE : le SQL est genere par Python
# (echappement sur) et envoye via stdin, jamais en argument.
ROTATE_ROLE="parkingadmin" ROTATE_NEW_PASSWORD="$NEW_DB" python3 - <<'PYEOF' | docker exec -i "$POSTGRES_CONTAINER" psql -U parkingadmin -d smart_parking -v ON_ERROR_STOP=1 --single-transaction || step_fail "Modification du role parkingadmin en base impossible." "postgresql"
import os
role = os.environ["ROTATE_ROLE"]
pw = os.environ["ROTATE_NEW_PASSWORD"]
litteral = "'" + pw.replace("'", "''") + "'"
print("ALTER ROLE " + role + " WITH PASSWORD " + litteral + ";")
PYEOF
step_ok "Role parkingadmin modifie en base." "postgresql-role"
# Recreation de Spark (nouveau PARKING_DB_PASSWORD dans son env).
recreer_services spark || step_fail "Recreation du conteneur Spark impossible apres rotation PostgreSQL." "postgresql"
# Verification TCP : le NOUVEAU mot de passe d'abord (prouve que
# l'outillage Docker fonctionne), puis l'ANCIEN (doit etre refuse).
pg_tcp parkingadmin "$NEW_DB" "SELECT 1;" \
  || step_fail "Authentification TCP PostgreSQL avec le NOUVEAU mot de passe echouee." "postgresql-verification-nouveau"
step_ok "Authentification TCP PostgreSQL avec le NOUVEAU mot de passe." "postgresql-verification-nouveau"
if pg_tcp parkingadmin "$OLD_DB" "SELECT 1;"; then
  step_fail "L'ANCIEN mot de passe PostgreSQL fonctionne encore : rotation incomplete." "postgresql-verification-ancien"
fi
step_ok "Ancien mot de passe PostgreSQL refuse (attendu)." "postgresql-verification-ancien"
unset NEW_DB

# ---------- Etape 2 : MinIO (root) ----------
echo ""
echo "== 2. MinIO (root) =="
echo "Methode officielle (docs.min.io, Rotate root credentials) :"
echo "  MINIO_ROOT_USER inchange, seul MINIO_ROOT_PASSWORD tourne ;"
echo "  nouvelle valeur dans le .env, recreation CONTROLEE du conteneur"
echo "  (volume minio_data conserve), verification ensuite."
NEW_MINIO=$(ask_password "Nouveau mot de passe MinIO (root)")
[ "$NEW_MINIO" != "$OLD_MINIO" ] || step_fail "Le nouveau mot de passe MinIO est identique a l'ancien." "minio"
update_env MINIO_ROOT_PASSWORD "$NEW_MINIO" || step_fail "Mise a jour du .env (MINIO_ROOT_PASSWORD) impossible." "minio"
reload_env
recreer_services minio spark || step_fail "Recreation des conteneurs MinIO / Spark impossible." "minio"
# Verification avec le NOUVEAU mot de passe : acces aux 3 buckets.
MINIO_ROOT_USER="$MINIO_ROOT_USER" MINIO_ROOT_PASSWORD="$NEW_MINIO" docker run --rm \
  --network "${COMPOSE_PROJECT_NAME}_default" \
  -e MINIO_ROOT_USER -e MINIO_ROOT_PASSWORD --entrypoint sh cgr.dev/chainguard/minio:latest -c \
  'mc alias set local http://minio:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null 2>&1 && mc ls local/bronze/ >/dev/null && mc ls local/silver/ >/dev/null && mc ls local/gold/ >/dev/null' \
  || step_fail "Acces MinIO avec le NOUVEAU mot de passe echoue (ou un bucket est absent)." "minio-verification-nouveau"
step_ok "Acces MinIO avec le NOUVEAU mot de passe : buckets bronze, silver, gold presents." "minio-verification-nouveau"
# Verification avec l'ANCIEN mot de passe : doit etre refuse.
if MINIO_ROOT_USER="$MINIO_ROOT_USER" MINIO_ROOT_PASSWORD="$OLD_MINIO" docker run --rm \
  --network "${COMPOSE_PROJECT_NAME}_default" \
  -e MINIO_ROOT_USER -e MINIO_ROOT_PASSWORD --entrypoint sh cgr.dev/chainguard/minio:latest -c \
  'mc alias set local http://minio:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null 2>&1'; then
  step_fail "L'ANCIEN mot de passe MinIO fonctionne encore : rotation incomplete." "minio-verification-ancien"
fi
step_ok "Ancien mot de passe MinIO refuse (attendu)." "minio-verification-ancien"
unset NEW_MINIO

# ---------- Etape 3 : compte grafana_reader ----------
echo ""
echo "== 3. Compte grafana_reader =="
NEW_READER=$(ask_password "Nouveau mot de passe grafana_reader")
[ "$NEW_READER" != "$OLD_READER" ] || step_fail "Le nouveau mot de passe grafana_reader est identique a l'ancien." "grafana_reader"
update_env GRAFANA_READER_PASSWORD "$NEW_READER" || step_fail "Mise a jour du .env (GRAFANA_READER_PASSWORD) impossible." "grafana_reader"
reload_env
# Application sur la base existante (recree postgres pour actualiser
# sa variable d'environnement, puis expansion dans le conteneur).
bash scripts/apply-postgres-reader.sh || step_fail "Application du compte grafana_reader impossible." "grafana_reader"
step_ok "Compte grafana_reader applique et verifie (lecture TCP, SELECT/INSERT)." "grafana_reader"
# Recreation de Grafana : le provisioning reprend le nouveau mot de
# passe de la datasource depuis son environnement.
recreer_services grafana || step_fail "Recreation du conteneur Grafana impossible apres rotation grafana_reader." "grafana_reader"
attendre_grafana || step_fail "Grafana ne repond pas apres recreation." "grafana_reader"
unset NEW_READER

# ---------- Etape 4 : administrateur Grafana ----------
echo ""
echo "== 4. Administrateur Grafana =="
echo "Le mot de passe admin Grafana est distinct du mot de passe"
echo "PostgreSQL grafana_reader (etape 3)."
printf 'Ancien mot de passe admin Grafana (vide = valeur du .env) : ' >&2
IFS= read -rs OLD_GA_SAISI; echo "" >&2
OLD_GA="${OLD_GA_SAISI:-$OLD_GRAFANA_ADMIN}"
NEW_GA=$(ask_password "Nouveau mot de passe admin Grafana")
[ "$NEW_GA" != "$OLD_GA" ] || step_fail "Le nouveau mot de passe admin Grafana est identique a l'ancien." "grafana-admin"
GRAFANA_OLD_PASSWORD="$OLD_GA" GRAFANA_NEW_PASSWORD="$NEW_GA" grafana_api change-password \
  || step_fail "Changement du mot de passe admin Grafana via l'API impossible." "grafana-admin"
step_ok "Mot de passe admin Grafana change via l'API." "grafana-admin"
update_env GRAFANA_ADMIN_PASSWORD "$NEW_GA" || step_fail "Mise a jour du .env (GRAFANA_ADMIN_PASSWORD) impossible." "grafana-admin"
reload_env
GRAFANA_OLD_PASSWORD="$OLD_GA" GRAFANA_NEW_PASSWORD="$NEW_GA" grafana_api verify-new \
  || step_fail "Authentification admin Grafana avec le NOUVEAU mot de passe echouee." "grafana-admin-verification-nouveau"
step_ok "Authentification admin Grafana avec le NOUVEAU mot de passe." "grafana-admin-verification-nouveau"
GRAFANA_OLD_PASSWORD="$OLD_GA" GRAFANA_NEW_PASSWORD="$NEW_GA" grafana_api verify-old-refused \
  || step_fail "L'ANCIEN mot de passe admin Grafana fonctionne encore : rotation incomplete." "grafana-admin-verification-ancien"
step_ok "Ancien mot de passe admin Grafana refuse (attendu)." "grafana-admin-verification-ancien"
GRAFANA_OLD_PASSWORD="$OLD_GA" GRAFANA_NEW_PASSWORD="$NEW_GA" grafana_api datasource-health \
  || step_fail "La datasource PostgreSQL de Grafana ne repond pas OK apres rotation." "grafana-datasource"
step_ok "Datasource PostgreSQL Grafana : connexion OK." "grafana-datasource"
unset NEW_GA OLD_GA OLD_GA_SAISI

# ---------- Etape 5 : Airflow (manuel, documente) ----------
echo ""
echo "== 5. Airflow (manuel) =="
step_info "L'admin Airflow n'est pas tourne automatiquement par ce script. Si ses identifiants ont ete exposes, renouveler manuellement : docker exec ${AIRFLOW_CONTAINER:-airflow} airflow users reset-password -u admin (voir SECURITY_ROTATION.md, section 4). Ne pas publier les logs contenant ce mot de passe." "airflow"

# ---------- Etape 6 : verification finale ----------
echo ""
echo "== 6. Verification finale =="
bash scripts/check-env.sh || step_fail "check-env.sh en echec apres rotation." "verification-finale"
step_ok "check-env.sh OK (placeholders absents, mots de passe differents)." "verification-finale"
bash scripts/test-pipeline.sh || step_fail "test-pipeline.sh en echec apres rotation (voir les lignes FAIL)." "verification-finale"
step_ok "test-pipeline.sh OK." "verification-finale"

# ---------- Succes ----------
rm -f "$OLD_ENV_BACKUP"
echo "" >> "$STATE_FILE"
echo "ROTATION TERMINEE AVEC SUCCES — ${STAMP}" >> "$STATE_FILE"
echo "L'ancien .env de sauvegarde a ete supprime (anciens mots de passe exposes)."
echo ""
echo "ROTATION TERMINEE AVEC SUCCES."
echo "Etat detaille : ${STATE_FILE}"
echo "Anciens mots de passe : verifies comme refuses (PostgreSQL, MinIO, Grafana)."
unset OLD_DB OLD_MINIO OLD_READER OLD_GRAFANA_ADMIN
exit 0
