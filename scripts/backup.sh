#!/usr/bin/env bash
# ============================================================================
# Sauvegarde AVANT toute modification / recreation de conteneur.
#
# Ce script ne modifie JAMAIS l'installation de reference par creation
# ou recreation de conteneur : il n'execute NI `docker compose up`,
# NI `docker compose down`, NI `docker compose stop`.
# Les services sont arretes, si necessaire, avec `docker stop <nom>`
# (arret verifie), puis redemarres avec `docker start <nom>`
# UNIQUEMENT s'ils etaient en cours avant la sauvegarde.
#
# Fonctionne sans .env : le nom de projet par defaut est
# `smart-parking-bigdata` (avertissement explicite).
#
# Ordre des operations :
#   0. Identification des conteneurs (anciens noms `parking-*` ET
#      noms derives du projet) et de leurs montages (docker inspect),
#      enregistrement de l'etat initial de chacun.
#   1. Arret d'Airflow (si en cours) pour empecher un nouveau run DAG.
#   2. pg_dump logique PostgreSQL, UNIQUEMENT si PostgreSQL tourne
#      (sinon SKIP explicite, jamais de demarrage automatique).
#   3. Releves des offsets Kafka, UNIQUEMENT si Kafka tourne.
#   4. Listing des checkpoints Spark dans MinIO, UNIQUEMENT si
#      MinIO tourne et si les identifiants sont disponibles.
#   5. Export du dashboard Grafana, UNIQUEMENT si Grafana tourne
#      (toute erreur d'export = FAIL).
#   6. Arret verifie des services a volumes (postgres, minio, kafka,
#      grafana, airflow) qui etaient en cours.
#   7. Archives tar des 5 volumes nommes + donnees Kafka anciennes
#      (volumes nommes, volumes anonymes, stockage conteneur via
#      `docker cp`), avec verification `tar -tzf` de chaque archive.
#   8. Redemarrage (`docker start`) UNIQUEMENT des services qui
#      etaient initialement en cours, avec verification.
#   9. Rapport final, puis manifeste SHA-256.
#
# Sommes SHA-256 — choix documente : le manifeste SHA256SUMS.txt
# couvre TOUS les fichiers de donnees de la sauvegarde, SAUF le
# rapport BACKUP_REPORT.md (exclu explicitement) et SAUF le manifeste
# lui-meme. Le rapport est exclu parce qu'il est complete APRES le
# calcul des sommes (il contient notamment le resultat de la
# verification). La verification se fait avec des chemins relatifs,
# depuis le dossier de sauvegarde :
#   cd backups/<horodatage> && sha256sum -c SHA256SUMS.txt
#
# Verdict : la sauvegarde est declaree COMPLÈTE uniquement si
# FAIL=0 ET SKIP=0. Tout element obligatoire manquant (echoue ou
# ignore) => "SAUVEGARDE INCOMPLETE", exit non nul. Le script
# n'affiche JAMAIS "sauvegarde reussie" si FAIL>0 ou SKIP>0.
# Aucun `|| true` sur une operation obligatoire.
#
# Compatibilite Git Bash (Windows) : MSYS_NO_PATHCONV=1 est defini
# pour eviter la conversion automatique des chemins par MSYS, et le
# helper win_path() convertit les chemins Unix en chemins Windows
# (cygpath -w, sinon pwd -W, sinon $PWD) pour les montages
# `docker run -v`. Les volumes Docker nommes n'ont pas besoin de
# conversion. Voir docs/BACKUP_RESTORE.md.
#
# Usage : bash scripts/backup.sh
# ============================================================================
set -uo pipefail
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/.."
ROOT="$PWD"

# --- Outils requis -----------------------------------------------------------
command -v docker >/dev/null 2>&1 || { echo "ERREUR : Docker introuvable, sauvegarde impossible."; exit 1; }
command -v python3 >/dev/null 2>&1 || { echo "ERREUR : python3 introuvable (requis pour l'analyse JSON), sauvegarde impossible."; exit 1; }
command -v tar >/dev/null 2>&1 || { echo "ERREUR : tar introuvable, sauvegarde impossible."; exit 1; }
if command -v sha256sum >/dev/null 2>&1; then
  SUM_BIN="sha256sum"
elif command -v shasum >/dev/null 2>&1; then
  SUM_BIN="shasum"
else
  echo "ERREUR : ni sha256sum ni shasum disponibles, sauvegarde impossible."; exit 1
fi

# --- Projet (fonctionne sans .env) -------------------------------------------
PROJECT="smart-parking-bigdata"
if [ -f .env ]; then
  eval "$(python3 scripts/load-env.py)"
  PROJECT="${COMPOSE_PROJECT_NAME:-smart-parking-bigdata}"
else
  echo "AVERTISSEMENT : .env absent — nom de projet par defaut utilise : $PROJECT"
  echo "AVERTISSEMENT : sans .env, l'export Grafana et le listing des checkpoints sont impossibles (identifiants manquants)."
fi

# --- Dossier de sauvegarde (jamais d'ecrasement) ------------------------------
STAMP=$(date +%Y%m%d-%H%M%S)
OUT="backups/$STAMP"
if [ -e "$OUT" ]; then
  echo "ERREUR : $OUT existe deja, abandon (pas d'ecrasement d'une ancienne sauvegarde)."
  exit 1
fi
mkdir -p "$OUT/containers" "$OUT/kafka-meta"
REPORT="$OUT/BACKUP_REPORT.md"
{
  echo "# Rapport de sauvegarde — $STAMP"
  echo ""
  echo "Projet Compose : $PROJECT"
  echo "Date : $(date -u +%Y-%m-%dT%H:%M:%SZ) (UTC)"
  echo "Dossier de sauvegarde : $OUT"
  echo ""
  echo "Regle de verdict : COMPLÈTE uniquement si FAIL=0 et SKIP=0."
  echo "SHA256SUMS.txt couvre tous les fichiers de donnees, SAUF BACKUP_REPORT.md (exclu, complete apres le calcul) et SAUF lui-meme."
  echo ""
} > "$REPORT"

FAIL=0
SKIP=0
WARN=0
declare -a MANQUANTS=()

say()  { printf '%s\n' "$*" | tee -a "$REPORT"; }
ok()   { printf 'OK   : %s\n' "$*" | tee -a "$REPORT"; }
warn() { WARN=$((WARN+1)); printf 'AVERTISSEMENT : %s\n' "$*" | tee -a "$REPORT"; }
fail() { FAIL=$((FAIL+1)); MANQUANTS+=("$1"); printf 'FAIL : %s\n' "$*" | tee -a "$REPORT"; }
skip() { SKIP=$((SKIP+1)); MANQUANTS+=("$1"); printf 'SKIP : %s\n' "$*" | tee -a "$REPORT"; }

calc_sums() {
  # Somme SHA-256 (sha256sum sous Linux/Git Bash, shasum sous macOS).
  if [ "$SUM_BIN" = "sha256sum" ]; then sha256sum "$@"; else shasum -a 256 "$@"; fi
}

win_path() {
  # Convertit un chemin Unix en chemin Windows pour les montages
  # `docker run -v` sous Git Bash. Sous Linux/macOS, renvoie le
  # chemin tel quel.
  if command -v cygpath >/dev/null 2>&1; then
    cygpath -w "$1"
  elif [ -d "$1" ] && (cd "$1" && pwd -W >/dev/null 2>&1); then
    (cd "$1" && pwd -W)
  else
    printf '%s' "$1"
  fi
}

c_exists() { docker inspect "$1" >/dev/null 2>&1; }
c_state()  { docker inspect -f '{{.State.Status}}' "$1" 2>/dev/null || echo "absent"; }
c_running() { [ "$(c_state "$1")" = "running" ]; }

attendre_etat() {
  # $1 = conteneur, $2 = etat attendu, $3 = delai max (s).
  local cont="$1" attendu="$2" delai="${3:-60}" ecoule=0
  while [ "$ecoule" -lt "$delai" ]; do
    [ "$(c_state "$cont")" = "$attendu" ] && return 0
    sleep 2; ecoule=$((ecoule + 2))
  done
  return 1
}

arreter_verifie() {
  # $1 = conteneur. Arret avec `docker stop`, puis verification que
  # l'etat est bien "exited". Echec = FAIL, pas de poursuite silencieuse.
  local cont="$1"
  c_running "$cont" || { say "  $cont deja arrete, rien a faire."; return 0; }
  say "  Arret de $cont ..."
  if docker stop -t 30 "$cont" >/dev/null 2>&1 && attendre_etat "$cont" "exited" 60; then
    ok "$cont arrete (etat verifie : exited)"
    return 0
  fi
  fail "arret de $cont impossible (etat actuel : $(c_state "$cont")) — son volume ne sera pas sauvegarde a chaud"
  return 1
}

demarrer_verifie() {
  # $1 = conteneur. Redemarrage avec `docker start`, puis verification.
  local cont="$1"
  say "  Redemarrage de $cont ..."
  if docker start "$cont" >/dev/null 2>&1 && attendre_etat "$cont" "running" 60; then
    ok "$cont redemarre (etat verifie : running)"
    return 0
  fi
  fail "redemarrage de $cont impossible (etat actuel : $(c_state "$cont")) — donnees sauvegardees, service a relancer manuellement"
  return 1
}

tar_volume() {
  # $1 = nom du volume, $2 = fichier de sortie (chemin absolu dans $OUT).
  # Sauvegarde en lecture seule (montage :ro) + verification tar -tzf.
  local vol="$1" out="$2" base
  base=$(basename "$out")
  if docker run --rm -v "$vol:/data:ro" -v "$(win_path "$OUT"):/backup" alpine tar czf "/backup/$base" -C /data .; then
    if tar -tzf "$out" >/dev/null 2>&1; then
      ok "archive $base creee et verifiee (tar -tzf OK)"
      return 0
    fi
    fail "archive $base ILLISIBLE (tar -tzf en echec)"
    return 1
  fi
  fail "creation de l'archive $base en echec"
  return 1
}

# --- Etape 0 : identification des conteneurs et de leurs montages ----------
say "== 0. Conteneurs et montages existants =="
SERVICES="mosquitto kafka minio minio-init spark airflow grafana postgres"
declare -a CONTENEURS_TROUVES=()
declare -a A_REDEMARRER=()
for svc in $SERVICES; do
  for cont in "parking-$svc" "${PROJECT}-$svc"; do
    c_exists "$cont" || continue
    # Eviter les doublons (parking-* == ${PROJECT}-* si PROJECT=parking).
    case " ${CONTENEURS_TROUVES[*]} " in *" $cont "*) continue;; esac
    CONTENEURS_TROUVES+=("$cont")
    docker inspect "$cont" > "$OUT/containers/$cont.inspect.json" 2>/dev/null \
      && ok "inspect sauvegarde : containers/$cont.inspect.json" \
      || fail "docker inspect de $cont impossible"
    say "  $cont : etat=$(c_state "$cont"), image=$(docker inspect -f '{{.Config.Image}}' "$cont" 2>/dev/null)"
    docker inspect "$cont" --format '{{range .Mounts}}{{.Type}} {{.Name}} {{.Source}} -> {{.Destination}}{{"\n"}}{{end}}' 2>/dev/null | sed 's/^/    montage : /' | tee -a "$REPORT"
    echo "$cont $(c_state "$cont")" >> "$OUT/initial-states.txt"
  done
done
[ "${#CONTENEURS_TROUVES[@]}" -eq 0 ] && fail "aucun conteneur parking-* ni ${PROJECT}-* trouve — verifier le nom du projet et Docker Desktop"
say "  Etats initiaux enregistres dans $OUT/initial-states.txt"
say ""

# Conteneurs Postgres / Kafka / MinIO / Grafana utilises par les etapes suivantes
# (preference au nom derive du projet, sinon au nom historique).
choisir_conteneur() {
  # $1 = service. Renvoie le premier conteneur existant (projet puis historique).
  if c_exists "${PROJECT}-$1"; then printf '%s' "${PROJECT}-$1"; return 0; fi
  if c_exists "parking-$1"; then printf '%s' "parking-$1"; return 0; fi
  return 1
}
PG_CONT=$(choisir_conteneur postgres || true)
KAFKA_CONT=$(choisir_conteneur kafka || true)
MINIO_CONT=$(choisir_conteneur minio || true)
GRAFANA_CONT=$(choisir_conteneur grafana || true)
NET="${PROJECT}_default"

# Conteneurs dont l'arret a ECHOUE : leur volume ne doit PAS etre sauvegarde
# a chaud (sauvegarde refusee, FAIL enregistre). Rempli par les etapes 1 et 6.
declare -A ARRET_ECHOUE=()

# --- Etape 1 : arret d'Airflow (empecher un nouveau run DAG) -----------------
say "== 1. Arret d'Airflow (empecher un nouveau run pendant la sauvegarde) =="
AF_CONT=$(choisir_conteneur airflow || true)
if [ -n "$AF_CONT" ] && c_running "$AF_CONT"; then
  A_REDEMARRER+=("$AF_CONT")
  arreter_verifie "$AF_CONT" || ARRET_ECHOUE[airflow]=1
elif [ -n "$AF_CONT" ]; then
  say "  Airflow ($AF_CONT) deja arrete : il ne sera PAS redemarre."
else
  warn "aucun conteneur Airflow trouve"
fi
say ""

# --- Etape 2 : pg_dump logique (PostgreSQL en cours uniquement) --------------
say "== 2. Sauvegarde logique PostgreSQL (pg_dump) =="
if [ -n "$PG_CONT" ] && c_running "$PG_CONT"; then
  if docker exec "$PG_CONT" pg_dump -U parkingadmin -d smart_parking > "$OUT/postgres_smart_parking.sql" 2>"$OUT/pg_dump.log"; then
    [ -s "$OUT/postgres_smart_parking.sql" ] \
      && ok "pg_dump OK : $OUT/postgres_smart_parking.sql" \
      || fail "pg_dump a produit un fichier vide (voir $OUT/pg_dump.log)"
  else
    fail "pg_dump en echec (voir $OUT/pg_dump.log)"
  fi
elif [ -n "$PG_CONT" ]; then
  skip "pg_dump non effectue : PostgreSQL ($PG_CONT) est arrete (jamais demarre automatiquement)"
else
  fail "pg_dump impossible : aucun conteneur PostgreSQL trouve"
fi
say ""

# --- Etape 3 : offsets Kafka (Kafka en cours uniquement) ----------------------
say "== 3. Offsets Kafka (topic places) =="
KAFKA_OFFSETS_DISPONIBLES=0
if [ -n "$KAFKA_CONT" ] && c_running "$KAFKA_CONT"; then
  if docker exec "$KAFKA_CONT" /opt/kafka/bin/kafka-run-class.sh kafka.tools.GetOffsetShell \
      --broker-list localhost:9092 --topic places > "$OUT/kafka-offsets.txt" 2>"$OUT/kafka-offsets.err"; then
    if [ -s "$OUT/kafka-offsets.txt" ]; then
      ok "offsets Kafka releves : $OUT/kafka-offsets.txt"
      sed 's/^/  /' "$OUT/kafka-offsets.txt" | tee -a "$REPORT"
      KAFKA_OFFSETS_DISPONIBLES=1
    else
      warn "topic 'places' vide ou introuvable (aucun offset releve)"
      cat "$OUT/kafka-offsets.err" 2>/dev/null | sed 's/^/  /' | tee -a "$REPORT"
    fi
  else
    fail "releve des offsets Kafka en echec (voir $OUT/kafka-offsets.err)"
  fi
elif [ -n "$KAFKA_CONT" ]; then
  say "  Offsets indisponibles : Kafka ($KAFKA_CONT) est arrete."
else
  say "  Offsets indisponibles : aucun conteneur Kafka trouve."
fi
say ""

# --- Etape 4 : checkpoints Spark dans MinIO ----------------------------------
say "== 4. Checkpoints Spark (MinIO Bronze) =="
CHECKPOINTS_DISPONIBLES=0
if [ -n "$MINIO_CONT" ] && c_running "$MINIO_CONT" && [ -n "${MINIO_ROOT_USER:-}" ] && [ -n "${MINIO_ROOT_PASSWORD:-}" ]; then
  if docker run --rm --network "$NET" -e MINIO_ROOT_USER -e MINIO_ROOT_PASSWORD --entrypoint sh cgr.dev/chainguard/minio:latest -c \
      'mc alias set local http://minio:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null 2>&1 && mc ls --recursive local/bronze/checkpoints/kafka_to_bronze/offsets/' \
      > "$OUT/checkpoint-listing.txt" 2>"$OUT/checkpoint-listing.err"; then
    if [ -s "$OUT/checkpoint-listing.txt" ]; then
      ok "listing des checkpoints : $OUT/checkpoint-listing.txt"
      # Dernier fichier d'offsets (nom numerique = numero de batch).
      DERNIER=$(awk '{print $NF}' "$OUT/checkpoint-listing.txt" | grep -E '^[0-9]+$' | sort -n | tail -n 1 || true)
      if [ -n "$DERNIER" ]; then
        docker run --rm --network "$NET" -e MINIO_ROOT_USER -e MINIO_ROOT_PASSWORD --entrypoint sh cgr.dev/chainguard/minio:latest -c \
          "mc alias set local http://minio:9000 \"\$MINIO_ROOT_USER\" \"\$MINIO_ROOT_PASSWORD\" >/dev/null 2>&1 && mc cat \"local/bronze/checkpoints/kafka_to_bronze/offsets/$DERNIER\"" \
          > "$OUT/checkpoint-offsets.json" 2>"$OUT/checkpoint-offsets.err" \
          && python3 -c "
import json, sys
d = json.load(open('$OUT/checkpoint-offsets.json'))
with open('$OUT/checkpoint-offsets.txt', 'w') as f:
    for topic, parts in d.items():
        for part, off in sorted(parts.items(), key=lambda kv: int(kv[0])):
            f.write(f'{part} {off}\n')
print('offsets du checkpoint (batch $DERNIER) :', d)
" | tee -a "$REPORT" \
          && CHECKPOINTS_DISPONIBLES=1 \
          || fail "lecture du fichier d'offsets du checkpoint $DERNIER en echec"
      else
        warn "aucun fichier d'offsets numerote dans bronze/checkpoints/kafka_to_bronze/offsets/"
      fi
    else
      warn "aucun checkpoint trouve dans bronze/checkpoints/kafka_to_bronze/offsets/ (dossier vide ou absent)"
    fi
  else
    fail "listing des checkpoints MinIO en echec (voir $OUT/checkpoint-listing.err)"
  fi
elif [ -z "${MINIO_ROOT_USER:-}" ] || [ -z "${MINIO_ROOT_PASSWORD:-}" ]; then
  say "  Checkpoints non verifies : identifiants MinIO absents (.env manquant)."
else
  say "  Checkpoints non verifies : MinIO ($MINIO_CONT) est arrete ou introuvable."
fi
say ""

# --- Etape 4b : coherence offsets Kafka / checkpoints Spark ------------------
say "== 4b. Coherence offsets Kafka / checkpoints Spark =="
{
  echo "Coherence offsets Kafka / checkpoints Spark — $STAMP"
  echo ""
} > "$OUT/kafka-checkpoints-coherence.txt"
if [ "$KAFKA_OFFSETS_DISPONIBLES" = "1" ] && [ "$CHECKPOINTS_DISPONIBLES" = "1" ]; then
  python3 - "$OUT/kafka-offsets.txt" "$OUT/checkpoint-offsets.txt" "$OUT/kafka-checkpoints-coherence.txt" << 'PYEOF'
import json, sys
kafka_f, ckpt_f, out_f = sys.argv[1], sys.argv[2], sys.argv[3]
kafka = {}
for line in open(kafka_f, encoding="utf-8"):
    parts = line.strip().split(":")
    if len(parts) == 3:
        kafka[int(parts[1])] = int(parts[2])
ckpt = {}
for line in open(ckpt_f, encoding="utf-8"):
    p, o = line.strip().split()
    ckpt[int(p)] = int(o)
lignes = []
verdict = "OK"
for part in sorted(set(kafka) | set(ckpt)):
    k, c = kafka.get(part), ckpt.get(part)
    if k is None or c is None:
        lignes.append(f"partition {part} : Kafka={k} checkpoint={c} -> DONNEE MANQUANTE")
        verdict = "INCOHERENCE"
    elif c > k:
        lignes.append(f"partition {part} : checkpoint ({c}) > dernier offset Kafka ({k}) -> INCOHERENCE")
        verdict = "INCOHERENCE"
    else:
        lignes.append(f"partition {part} : checkpoint={c} <= Kafka={k} -> OK")
with open(out_f, "a", encoding="utf-8") as f:
    f.write("\n".join(lignes) + "\n\n")
    f.write(f"Verdict : {verdict}\n")
print("\n".join(lignes))
print(f"Verdict : {verdict}")
sys.exit(0 if verdict == "OK" else 1)
PYEOF
  if [ $? -eq 0 ]; then
    ok "coherence offsets/checkpoints : OK (voir $OUT/kafka-checkpoints-coherence.txt)"
  else
    fail "coherence offsets/checkpoints : INCOHERENCE — voir $OUT/kafka-checkpoints-coherence.txt (ne pas supprimer ni reinitialiser les checkpoints sans autorisation)"
  fi
  cat "$OUT/kafka-checkpoints-coherence.txt" | sed 's/^/  /' | tee -a "$REPORT"
else
  echo "Verdict : NON VERIFIABLE" >> "$OUT/kafka-checkpoints-coherence.txt"
  echo "Raison : offsets Kafka disponibles=$KAFKA_OFFSETS_DISPONIBLES, checkpoints disponibles=$CHECKPOINTS_DISPONIBLES." >> "$OUT/kafka-checkpoints-coherence.txt"
  echo "Relancer la verification avec Kafka et MinIO en cours (voir scripts/kafka-migration-check.sh)." >> "$OUT/kafka-checkpoints-coherence.txt"
  skip "coherence offsets/checkpoints NON VERIFIABLE (Kafka ou MinIO arrete, ou identifiants absents)"
fi
say ""

# --- Etape 5 : export du dashboard Grafana ------------------------------------
say "== 5. Export du dashboard Grafana (titre exact) =="
mkdir -p grafana/dashboards
GRAFANA_PORT_EFF="${GRAFANA_PORT:-3000}"
if [ -z "$GRAFANA_CONT" ]; then
  fail "export dashboard impossible : aucun conteneur Grafana trouve"
elif ! c_running "$GRAFANA_CONT"; then
  skip "export dashboard non effectue : Grafana ($GRAFANA_CONT) est arrete (jamais demarre automatiquement)"
elif [ -z "${GRAFANA_ADMIN_PASSWORD:-}" ]; then
  skip "export dashboard non effectue : GRAFANA_ADMIN_PASSWORD absent (.env manquant)"
elif ! command -v curl >/dev/null 2>&1; then
  fail "export dashboard impossible : curl introuvable"
elif ! curl -sf "http://localhost:${GRAFANA_PORT_EFF}/api/health" >/dev/null 2>&1; then
  fail "export dashboard en echec : Grafana injoignable sur http://localhost:${GRAFANA_PORT_EFF}/api/health"
else
  # Le mot de passe admin ne doit pas apparaitre dans les arguments de
  # commande (visibles via ps) : il transite par un fichier netrc
  # temporaire (chmod 600, supprime en fin d'etape).
  NETRC_FILE="$(mktemp)"
  chmod 600 "$NETRC_FILE"
  printf 'machine localhost login admin password %s\n' "$GRAFANA_ADMIN_PASSWORD" > "$NETRC_FILE"
  trap 'rm -f "$NETRC_FILE"' EXIT
  SEARCH=$(curl -sf --netrc-file "$NETRC_FILE" "http://localhost:${GRAFANA_PORT_EFF}/api/search?query=Smart%20Parking" 2>"$OUT/grafana-search.err" || echo "")
  if [ -z "$SEARCH" ]; then
    fail "export dashboard en echec : recherche API Grafana sans reponse (voir $OUT/grafana-search.err)"
  else
    UID=$(printf '%s' "$SEARCH" | python3 -c "import sys,json; d=json.load(sys.stdin); m=[x for x in d if x.get('title')=='Smart Parking — Monitoring & Prediction']; print(m[0]['uid'] if len(m)==1 else '')" 2>/dev/null || true)
    COUNT=$(printf '%s' "$SEARCH" | python3 -c "import sys,json; d=json.load(sys.stdin); print(len([x for x in d if x.get('title')=='Smart Parking — Monitoring & Prediction']))" 2>/dev/null || echo 0)
    if [ "$COUNT" != "1" ] || [ -z "$UID" ]; then
      fail "export dashboard en echec : $COUNT dashboard(s) avec le titre exact 'Smart Parking — Monitoring & Prediction' (attendu : 1). Aucun autre dashboard n'a ete choisi automatiquement."
    elif ! curl -sf --netrc-file "$NETRC_FILE" "http://localhost:${GRAFANA_PORT_EFF}/api/dashboards/uid/${UID}" \
        | python3 -c "import sys,json; print(json.dumps(json.load(sys.stdin)['dashboard'], indent=2))" \
        > grafana/dashboards/smart-parking.original.json 2>"$OUT/grafana-export.err"; then
      fail "export dashboard en echec : telechargement du dashboard impossible (voir $OUT/grafana-export.err)"
    elif ! python3 -m json.tool grafana/dashboards/smart-parking.original.json >/dev/null 2>&1; then
      fail "export dashboard en echec : JSON exporte invalide"
    else
      PANELS=$(python3 -c "import json; print(len(json.load(open('grafana/dashboards/smart-parking.original.json')).get('panels', [])))" 2>/dev/null || echo 0)
      if [ "$PANELS" != "8" ]; then
        fail "export dashboard en echec : $PANELS panels dans le dashboard exporte (attendu : 8)"
      else
        cp grafana/dashboards/smart-parking.original.json "$OUT/smart-parking.original.json"
        cp grafana/dashboards/smart-parking.original.json grafana/dashboards/smart-parking.json
        # L'original ne doit PAS rester dans grafana/dashboards/ : le
        # provisioning Grafana chargerait les deux fichiers (doublon).
        rm grafana/dashboards/smart-parking.original.json
        if python3 scripts/fix-dashboard-uid.py grafana/dashboards/smart-parking.json >>"$REPORT" 2>&1; then
          # fix-dashboard-uid.py laisse un <fichier>.original.json a cote
          # du fichier corrige : c'est un doublon de l'original deja
          # conserve dans $OUT. Le supprimer du dossier provisionne,
          # sinon Grafana chargerait deux dashboards avec le meme UID.
          rm -f grafana/dashboards/smart-parking.original.json
          ok "dashboard exporte : original conserve ($OUT/smart-parking.original.json), copie provisioning (grafana/dashboards/smart-parking.json), $PANELS panels"
        else
          fail "correction de l'UID du dashboard exporte en echec (voir rapport)"
        fi
      fi
    fi
  fi
fi
rm -f "${NETRC_FILE:-}" 2>/dev/null; trap - EXIT
say ""

# --- Etape 6 : arret verifie des services a volumes ---------------------------
say "== 6. Arret verifie des services a volumes (avant sauvegarde brute) =="
declare -a ARRETES_PAR_SCRIPT=()
for svc in postgres minio kafka grafana; do
  cont=$(choisir_conteneur "$svc" || true)
  [ -z "$cont" ] && continue
  # Ne pas re-arreter Airflow (deja traite a l'etape 1).
  if c_running "$cont"; then
    A_REDEMARRER+=("$cont")
    if arreter_verifie "$cont"; then ARRETES_PAR_SCRIPT+=("$cont"); else ARRET_ECHOUE[$svc]=1; fi
  fi
done
say "  Services arretes par ce script : ${ARRETES_PAR_SCRIPT[*]:-aucun}"
say ""

# --- Etape 7 : archives des volumes nommes ------------------------------------
say "== 7. Archives des volumes nommes =="
# Service associe a chaque volume (pour le refus de sauvegarde a chaud).
service_du_volume() { case "$1" in minio_data) echo minio;; postgres_data) echo postgres;; grafana_data) echo grafana;; airflow_data) echo airflow;; kafka_data) echo kafka;; esac; }
for vol in minio_data postgres_data grafana_data airflow_data kafka_data; do
  REAL="${PROJECT}_${vol}"
  if ! docker volume inspect "$REAL" >/dev/null 2>&1; then
    if [ "$vol" = "kafka_data" ]; then
      say "  $REAL : ABSENT (attendu sur l'installation historique : le volume Kafka de la V3 n'existe pas encore ; les donnees Kafka sont traitees a l'etape 8)"
    else
      fail "volume historique $REAL ABSENT — verifier COMPOSE_PROJECT_NAME (attendu : $PROJECT) et Docker Desktop"
    fi
    continue
  fi
  SVC_VOL=$(service_du_volume "$vol")
  if [ "${ARRET_ECHOUE[$SVC_VOL]:-0}" = "1" ]; then
    fail "volume $REAL NON sauvegarde : le conteneur $SVC_VOL n'a pas pu etre arrete (sauvegarde a chaud refusee pour garantir la coherence)"
    continue
  fi
  tar_volume "$REAL" "$OUT/${vol}.tar.gz" || true
done
say ""

# --- Etape 8 : donnees Kafka anciennes (reellement sauvegardees) ---------------
say "== 8. Donnees Kafka anciennes =="
KAFKA_TROUVE=0
for svc in kafka; do
  for cont in "parking-$svc" "${PROJECT}-$svc"; do
    c_exists "$cont" || continue
    case " ${CONTENEURS_TROUVES[*]} " in *" $cont "*) ;; *) continue;; esac
    KAFKA_TROUVE=1
    say "  Conteneur Kafka : $cont (etat initial : $(grep "^$cont " "$OUT/initial-states.txt" 2>/dev/null | awk '{print $2}'))"
    # Repertoire de donnees reel : KAFKA_LOG_DIRS dans l'environnement
    # du conteneur, sinon le defaut de l'image apache/kafka.
    LOG_DIRS=$(docker inspect "$cont" --format '{{json .Config.Env}}' | python3 -c "
import sys, json
for e in (json.load(sys.stdin) or []):
    if e.startswith('KAFKA_LOG_DIRS='):
        print(e.split('=', 1)[1]); break
" 2>/dev/null || true)
    [ -z "$LOG_DIRS" ] && LOG_DIRS="/tmp/kraft-combined-logs"
    say "  Repertoire de donnees Kafka (KAFKA_LOG_DIRS ou defaut) : $LOG_DIRS"
    echo "$cont $LOG_DIRS" >> "$OUT/kafka-data-dirs.txt"
    # Montages du conteneur.
    docker inspect "$cont" --format '{{range .Mounts}}{{.Type}}|{{.Name}}|{{.Source}}|{{.Destination}}{{"\n"}}{{end}}' > "$OUT/kafka-mounts-$cont.txt" 2>/dev/null || fail "lecture des montages de $cont impossible"
    if [ "${ARRET_ECHOUE[kafka]:-0}" = "1" ]; then
      fail "donnees Kafka de $cont NON sauvegardees : le conteneur n'a pas pu etre arrete (copie a chaud refusee pour garantir la coherence)"
      continue
    fi
    SAUVEGARDE_FAITE=0
    while IFS='|' read -r mtype mname msource mdest; do
      [ -z "$mdest" ] && continue
      case "$mdest" in
        "$LOG_DIRS"|"/tmp/kraft-combined-logs"|"/var/lib/kafka/data")
          if [ "$mtype" = "volume" ] && [ -n "$mname" ]; then
            # Volume nomme ou anonyme (le nom d'un volume anonyme est son ID).
            tar_volume "$mname" "$OUT/kafka-$cont-data.tar.gz" && SAUVEGARDE_FAITE=1 || true
          elif [ "$mtype" = "bind" ] && [ -n "$msource" ]; then
            # Montage bind : sauvegarder la source hote en lecture seule.
            if docker run --rm -v "$(win_path "$msource"):/data:ro" -v "$(win_path "$OUT"):/backup" alpine tar czf "/backup/kafka-$cont-bind.tar.gz" -C /data . \
                && tar -tzf "$OUT/kafka-$cont-bind.tar.gz" >/dev/null 2>&1; then
              ok "donnees Kafka ($cont, bind $msource) archivees : kafka-$cont-bind.tar.gz"
              SAUVEGARDE_FAITE=1
            else
              fail "sauvegarde du montage bind Kafka $msource ($cont) en echec"
            fi
          fi
          ;;
      esac
    done < "$OUT/kafka-mounts-$cont.txt"
    if [ "$SAUVEGARDE_FAITE" = "0" ]; then
      # Aucun montage sur le repertoire de donnees : les donnees sont
      # dans le stockage du conteneur. Les copier avec docker cp
      # (fonctionne aussi sur un conteneur arrete, lecture seule).
      say "  Aucun volume monte sur $LOG_DIRS : copie depuis le stockage du conteneur (docker cp)."
      COPIE_OK=0
      for dir in "$LOG_DIRS" /var/lib/kafka/data /tmp/kraft-combined-logs; do
        if docker cp "$cont:$dir" "$OUT/kafka-$cont-container-storage" 2>/dev/null; then
          ok "donnees Kafka copiees depuis le stockage du conteneur : $dir -> kafka-$cont-container-storage/"
          COPIE_OK=1
          break
        fi
      done
      [ "$COPIE_OK" = "0" ] && fail "donnees Kafka de $cont introuvables (ni volume, ni stockage conteneur sur $LOG_DIRS)"
    fi
    # meta.properties (cluster.id) : toujours conserve separement.
    for dir in "$LOG_DIRS" /var/lib/kafka/data /tmp/kraft-combined-logs; do
      if docker cp "$cont:$dir/meta.properties" "$OUT/kafka-meta/$cont-meta.properties" 2>/dev/null; then
        CLUSTER_ID=$(grep '^cluster.id' "$OUT/kafka-meta/$cont-meta.properties" 2>/dev/null | cut -d= -f2- || echo "?")
        ok "meta.properties sauvegarde ($cont) ; cluster.id = $CLUSTER_ID"
        break
      fi
    done
    [ -f "$OUT/kafka-meta/$cont-meta.properties" ] || warn "meta.properties introuvable pour $cont (cluster.id inconnu)"
  done
done
[ "$KAFKA_TROUVE" = "0" ] && warn "aucun conteneur Kafka trouve : aucune donnee Kafka a sauvegarder (les offsets seront recrees, les checkpoints Spark restent la reference ; voir scripts/kafka-migration-check.sh)"
say ""

# --- Etape 9 : redemarrage UNIQUEMENT des services initialement en cours -----
say "== 9. Redemarrage des services initialement en cours =="
# Dedupliquer A_REDEMARRER (un conteneur peut y figurer deux fois).
declare -a VU=()
for cont in "${A_REDEMARRER[@]}"; do
  case " ${VU[*]} " in *" $cont "*) continue;; esac
  VU+=("$cont")
  # Redemarrer uniquement si le conteneur etait en cours au debut
  # (enregistre dans initial-states.txt).
  if grep -qx "$cont running" "$OUT/initial-states.txt" 2>/dev/null; then
    demarrer_verifie "$cont" || true
  else
    say "  $cont n'etait pas en cours au debut : il reste arrete (jamais redemarre automatiquement)."
  fi
done
say ""

# --- Etape 10 : rapport final, manifeste SHA-256, verification, verdict -----
say "== 10. Manifeste SHA-256 et verification =="
# Le rapport est complete APRES le calcul des sommes (voir l'en-tete) :
# il est donc EXCLU du manifeste, ainsi que le manifeste lui-meme.
mapfile -d '' -t FICHIERS < <(cd "$OUT" && find . -type f ! -name 'BACKUP_REPORT.md' ! -name 'SHA256SUMS.txt' -print0 | LC_ALL=C sort -z)
if [ "${#FICHIERS[@]}" -eq 0 ]; then
  fail "aucun fichier de donnees a mettre dans le manifeste SHA-256"
else
  (cd "$OUT" && calc_sums "${FICHIERS[@]}" > SHA256SUMS.txt) \
    || fail "calcul des sommes SHA-256 en echec"
  if (cd "$OUT" && calc_sums -c SHA256SUMS.txt >/dev/null 2>&1); then
    ok "sommes SHA-256 verifiees (cd $OUT && sha256sum -c SHA256SUMS.txt)"
  else
    fail "verification SHA-256 en echec — relancer manuellement : cd $OUT && sha256sum -c SHA256SUMS.txt"
  fi
fi
say ""

{
  echo "## Verdict"
  echo ""
  echo "FAIL : $FAIL | SKIP : $SKIP | Avertissements : $WARN"
  echo ""
  if [ "$FAIL" -gt 0 ] || [ "$SKIP" -gt 0 ]; then
    echo "**SAUVEGARDE INCOMPLETE**"
    echo ""
    echo "Elements manquants ou en echec :"
    for m in "${MANQUANTS[@]}"; do echo "- $m"; done
    echo ""
    echo "Les volumes et fichiers presents dans $OUT restent utilisables,"
    echo "mais la sauvegarde ne doit pas etre consideree comme complete."
    echo "Pour completer : demarrer les services concernes (PostgreSQL,"
    echo "Grafana, Kafka, MinIO) et relancer le script, ou accepter"
    echo "explicitement les lacunes ci-dessus (les noter dans le dossier)."
  else
    echo "**SAUVEGARDE COMPLÈTE**"
    echo ""
    echo "Tous les elements obligatoires ont ete sauvegardes et verifies."
  fi
  echo ""
  echo "Verification : cd $OUT && sha256sum -c SHA256SUMS.txt"
  echo "NE PAS committer le dossier backups/ (voir .gitignore)."
} | tee -a "$REPORT"

if [ "$FAIL" -gt 0 ] || [ "$SKIP" -gt 0 ]; then
  echo "SAUVEGARDE INCOMPLETE (FAIL=$FAIL, SKIP=$SKIP) — voir $REPORT"
  exit 1
fi
echo "SAUVEGARDE COMPLÈTE : $OUT (voir $REPORT)"
exit 0
