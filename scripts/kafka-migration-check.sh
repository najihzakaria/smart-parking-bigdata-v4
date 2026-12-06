#!/usr/bin/env bash
# ============================================================================
# Verification de migration Kafka — LECTURE SEULE.
#
# Ce script ne modifie RIEN :
# - aucun `docker stop`, `docker start`, `docker compose up/down` ;
# - aucun conteneur ou volume n'est cree, supprime ou recree ;
# - aucune donnee n'est ecrite dans Docker (les lectures se font via
#   `docker inspect`, `docker cp` VERS un repertoire temporaire, et des
#   conteneurs ephemeres en lecture seule `-v ...:ro`).
# La seule ecriture est le rapport produit : affiche sur stdout, et
# copie dans backups/kafka-migration-check-<horodatage>.md UNIQUEMENT
# si le dossier backups/ existe deja.
#
# Ce qu'il fait, sur la machine de l'utilisateur :
#   1. Inspecte les anciens conteneurs Kafka (parking-kafka et
#      <projet>-kafka) : montages, variables d'environnement.
#   2. Identifie le repertoire de stockage reel (KAFKA_LOG_DIRS dans
#      l'environnement du conteneur, sinon le defaut de l'image
#      apache/kafka 3.9.1 : /tmp/kraft-combined-logs).
#   3. Releve les offsets du topic `places` si Kafka tourne.
#   4. Liste les checkpoints Spark dans MinIO si MinIO tourne et si
#      les identifiants sont disponibles.
#   5. Produit une decision explicite :
#        MIGRATION POSSIBLE — donnees trouvees, coherence OK ;
#        DONNEES PERDUES — aucune donnee Kafka recuperable ;
#        INCOHERENCE — offsets/checkpoints incompatibles ;
#        NON VERIFIABLE — une verification obligatoire etait impossible.
#
# Code de sortie : 0 uniquement si la decision est MIGRATION POSSIBLE.
# Toute autre decision => exit 1, avec la raison indiquee.
#
# AVERTISSEMENT : aucune suppression ou reinitialisation de checkpoint
# Spark ne doit etre effectuee sans l'autorisation explicite de
# l'utilisateur. En cas d'incoherence, voir docs/BACKUP_RESTORE.md
# (section 5) pour la procedure de reprise.
#
# Usage : bash scripts/kafka-migration-check.sh
# ============================================================================
set -uo pipefail
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/.."

command -v docker >/dev/null 2>&1 || { echo "ERREUR : Docker introuvable — verification impossible (BLOCKED)."; exit 1; }
command -v python3 >/dev/null 2>&1 || { echo "ERREUR : python3 introuvable — verification impossible (BLOCKED)."; exit 1; }

PROJECT="smart-parking-bigdata"
if [ -f .env ]; then
  eval "$(python3 scripts/load-env.py)" 2>/dev/null || true
  PROJECT="${COMPOSE_PROJECT_NAME:-smart-parking-bigdata}"
else
  echo "AVERTISSEMENT : .env absent — nom de projet par defaut : $PROJECT (les checkpoints MinIO ne pourront pas etre lus sans identifiants)."
fi

STAMP=$(date +%Y%m%d-%H%M%S)
TMPDIR_RAPPORT=$(mktemp -d)
trap 'rm -rf "$TMPDIR_RAPPORT"' EXIT
RAPPORT="$TMPDIR_RAPPORT/rapport.md"
{
  echo "# Verification de migration Kafka — $STAMP"
  echo ""
  echo "Projet Compose : $PROJECT"
  echo "Date : $(date -u +%Y-%m-%dT%H:%M:%SZ) (UTC)"
  echo ""
} > "$RAPPORT"

FAIL=0
say()  { printf '%s\n' "$*" | tee -a "$RAPPORT"; }
ok()   { printf 'OK   : %s\n' "$*" | tee -a "$RAPPORT"; }
warn() { printf 'AVERTISSEMENT : %s\n' "$*" | tee -a "$RAPPORT"; }
bloc() { FAIL=1; printf 'BLOQUE : %s\n' "$*" | tee -a "$RAPPORT"; }

c_exists() { docker inspect "$1" >/dev/null 2>&1; }
c_state()  { docker inspect -f '{{.State.Status}}' "$1" 2>/dev/null || echo "absent"; }
c_running() { [ "$(c_state "$1")" = "running" ]; }

# --- 1. Conteneurs Kafka ------------------------------------------------------
say "== 1. Conteneurs Kafka =="
declare -a KAFKA_CONTS=()
for cont in "parking-kafka" "${PROJECT}-kafka"; do
  c_exists "$cont" || continue
  case " ${KAFKA_CONTS[*]} " in *" $cont "*) continue;; esac
  KAFKA_CONTS+=("$cont")
  say "  $cont : etat=$(c_state "$cont"), image=$(docker inspect -f '{{.Config.Image}}' "$cont" 2>/dev/null)"
  docker inspect "$cont" --format '{{range .Mounts}}{{.Type}} {{.Name}} {{.Source}} -> {{.Destination}}{{"\n"}}{{end}}' 2>/dev/null | sed 's/^/    montage : /' | tee -a "$RAPPORT"
done
if [ "${#KAFKA_CONTS[@]}" -eq 0 ]; then
  bloc "aucun conteneur Kafka trouve (ni parking-kafka, ni ${PROJECT}-kafka) — donnees Kafka probablement perdues, sauf si un volume anonyme subsiste (voir 'docker volume ls')."
  DECISION="DONNEES PERDUES"
else
  DECISION=""
fi

# --- 2. Repertoire de stockage reel -------------------------------------------
say ""
say "== 2. Repertoire de stockage reel =="
LOG_DIRS=""
KAFKA_CONT_PRINCIPAL=""
for cont in "${KAFKA_CONTS[@]}"; do
  [ -z "$KAFKA_CONT_PRINCIPAL" ] && KAFKA_CONT_PRINCIPAL="$cont"
  DIRS=$(docker inspect "$cont" --format '{{json .Config.Env}}' | python3 -c "
import sys, json
for e in (json.load(sys.stdin) or []):
    if e.startswith('KAFKA_LOG_DIRS='):
        print(e.split('=', 1)[1]); break
" 2>/dev/null || true)
  if [ -n "$DIRS" ]; then
    say "  $cont : KAFKA_LOG_DIRS=$DIRS (defini dans l'environnement du conteneur)"
    [ -z "$LOG_DIRS" ] && LOG_DIRS="$DIRS"
  else
    say "  $cont : KAFKA_LOG_DIRS non defini — defaut de l'image apache/kafka 3.9.1 : /tmp/kraft-combined-logs"
    [ -z "$LOG_DIRS" ] && LOG_DIRS="/tmp/kraft-combined-logs"
  fi
done
[ -n "$LOG_DIRS" ] && say "  Repertoire de stockage retenu : $LOG_DIRS"
say ""

# --- 3. meta.properties et taille des donnees (lecture seule) -----------------
say "== 3. Metadonnees Kafka (meta.properties, taille) =="
CLUSTER_ID=""
DONNEES_TROUVEES=0
for cont in "${KAFKA_CONTS[@]}"; do
  # Montages sur le repertoire de donnees.
  MONTE=0
  while IFS='|' read -r mtype mname msource mdest; do
    [ -z "$mdest" ] && continue
    case "$mdest" in
      "$LOG_DIRS"|"/tmp/kraft-combined-logs"|"/var/lib/kafka/data")
        MONTE=1
        say "  $cont : montage $mtype sur $mdest (nom/source : ${mname:-$msource})"
        if [ "$mtype" = "volume" ] && [ -n "$mname" ]; then
          TAILLE=$(docker run --rm -v "$mname:/data:ro" alpine du -sh /data 2>/dev/null | awk '{print $1}' || echo "?")
          say "    volume $mname : taille $TAILLE"
          if docker run --rm -v "$mname:/data:ro" alpine cat /data/meta.properties > "$TMPDIR_RAPPORT/meta-$cont.properties" 2>/dev/null; then
            CLUSTER_ID=$(grep '^cluster.id' "$TMPDIR_RAPPORT/meta-$cont.properties" 2>/dev/null | cut -d= -f2- || echo "")
            say "    meta.properties lu ; cluster.id = ${CLUSTER_ID:-?}"
            DONNEES_TROUVEES=1
          else
            warn "meta.properties illisible dans le volume $mname"
          fi
        elif [ "$mtype" = "bind" ]; then
          say "    montage bind : source hote $msource (a verifier manuellement sur l'hote)"
          DONNEES_TROUVEES=1
        fi
        ;;
    esac
  done < <(docker inspect "$cont" --format '{{range .Mounts}}{{.Type}}|{{.Name}}|{{.Source}}|{{.Destination}}{{"\n"}}{{end}}' 2>/dev/null)
  if [ "$MONTE" = "0" ]; then
    # Stockage conteneur : lecture via docker cp vers un repertoire temporaire.
    say "  $cont : aucun volume monte sur $LOG_DIRS — verification du stockage conteneur (lecture seule)."
    for dir in "$LOG_DIRS" /var/lib/kafka/data /tmp/kraft-combined-logs; do
      if docker cp "$cont:$dir/meta.properties" "$TMPDIR_RAPPORT/meta-$cont.properties" 2>/dev/null; then
        CLUSTER_ID=$(grep '^cluster.id' "$TMPDIR_RAPPORT/meta-$cont.properties" 2>/dev/null | cut -d= -f2- || echo "")
        say "    meta.properties trouve dans le stockage conteneur ($dir) ; cluster.id = ${CLUSTER_ID:-?}"
        DONNEES_TROUVEES=1
        break
      fi
    done
    [ "$DONNEES_TROUVEES" = "0" ] && warn "aucune donnee Kafka trouvee dans le stockage du conteneur $cont"
  fi
done
[ -z "$CLUSTER_ID" ] && warn "cluster.id inconnu (meta.properties introuvable) — la migration devra recreer un cluster (nouveau cluster.id) et verifier les checkpoints"
say ""

# --- 4. Offsets du topic places (si Kafka tourne) ------------------------------
say "== 4. Offsets du topic places =="
OFFSETS_DISPONIBLES=0
OFFSETS_FICHIER="$TMPDIR_RAPPORT/kafka-offsets.txt"
if [ -n "$KAFKA_CONT_PRINCIPAL" ] && c_running "$KAFKA_CONT_PRINCIPAL"; then
  if docker exec "$KAFKA_CONT_PRINCIPAL" /opt/kafka/bin/kafka-run-class.sh kafka.tools.GetOffsetShell \
      --broker-list localhost:9092 --topic places > "$OFFSETS_FICHIER" 2>"$TMPDIR_RAPPORT/kafka-offsets.err"; then
    if [ -s "$OFFSETS_FICHIER" ]; then
      ok "offsets releves :"
      sed 's/^/  /' "$OFFSETS_FICHIER" | tee -a "$RAPPORT"
      OFFSETS_DISPONIBLES=1
    else
      warn "topic 'places' vide ou introuvable (aucun offset)"
    fi
  else
    bloc "releve des offsets Kafka en echec (voir $TMPDIR_RAPPORT/kafka-offsets.err)"
  fi
elif [ -n "$KAFKA_CONT_PRINCIPAL" ]; then
  say "  Kafka ($KAFKA_CONT_PRINCIPAL) est arrete : offsets indisponibles sans demarrage (ce script ne demarre rien)."
else
  say "  Aucun conteneur Kafka : offsets indisponibles."
fi
say ""

# --- 5. Checkpoints Spark (si MinIO tourne et identifiants disponibles) --------
say "== 5. Checkpoints Spark (MinIO Bronze) =="
CHECKPOINTS_DISPONIBLES=0
CKPT_FICHIER="$TMPDIR_RAPPORT/checkpoint-offsets.txt"
MINIO_CONT=""
for cont in "parking-minio" "${PROJECT}-minio"; do c_exists "$cont" && MINIO_CONT="$cont" && break; done
if [ -n "$MINIO_CONT" ] && c_running "$MINIO_CONT" && [ -n "${MINIO_ROOT_USER:-}" ] && [ -n "${MINIO_ROOT_PASSWORD:-}" ]; then
  NET="${PROJECT}_default"
  LISTING=$(docker run --rm --network "$NET" -e MINIO_ROOT_USER -e MINIO_ROOT_PASSWORD --entrypoint sh cgr.dev/chainguard/minio:latest -c \
    'mc alias set local http://minio:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null 2>&1 && mc ls --recursive local/bronze/checkpoints/kafka_to_bronze/offsets/' 2>/dev/null || echo "")
  if [ -n "$LISTING" ]; then
    DERNIER=$(printf '%s' "$LISTING" | awk '{print $NF}' | grep -E '^[0-9]+$' | sort -n | tail -n 1 || true)
    if [ -n "$DERNIER" ]; then
      if docker run --rm --network "$NET" -e MINIO_ROOT_USER -e MINIO_ROOT_PASSWORD --entrypoint sh cgr.dev/chainguard/minio:latest -c \
          "mc alias set local http://minio:9000 \"\$MINIO_ROOT_USER\" \"\$MINIO_ROOT_PASSWORD\" >/dev/null 2>&1 && mc cat \"local/bronze/checkpoints/kafka_to_bronze/offsets/$DERNIER\"" \
          > "$TMPDIR_RAPPORT/checkpoint-offsets.json" 2>/dev/null \
          && python3 -c "
import json
d = json.load(open('$TMPDIR_RAPPORT/checkpoint-offsets.json'))
with open('$CKPT_FICHIER', 'w') as f:
    for topic, parts in d.items():
        for part, off in sorted(parts.items(), key=lambda kv: int(kv[0])):
            f.write(f'{part} {off}\n')
" 2>/dev/null; then
        ok "offsets du checkpoint (batch $DERNIER) :"
        sed 's/^/  partition /' "$CKPT_FICHIER" | tee -a "$RAPPORT"
        CHECKPOINTS_DISPONIBLES=1
      else
        bloc "lecture du fichier d'offsets du checkpoint $DERNIER en echec"
      fi
    else
      warn "aucun fichier d'offsets numerote dans bronze/checkpoints/kafka_to_bronze/offsets/"
    fi
  else
    warn "aucun checkpoint liste (dossier vide ou absent)"
  fi
elif [ -z "${MINIO_ROOT_USER:-}" ] || [ -z "${MINIO_ROOT_PASSWORD:-}" ]; then
  say "  Checkpoints non verifies : identifiants MinIO absents (.env manquant)."
else
  say "  Checkpoints non verifies : MinIO ($MINIO_CONT) est arrete ou introuvable."
fi
say ""

# --- 6. Decision ----------------------------------------------------------------
say "== 6. Decision =="
{
  echo "## Decision"
  echo ""
} | tee -a "$RAPPORT"
if [ -n "$DECISION" ]; then
  say "Decision : $DECISION"
  say "Procedure : les donnees Kafka ne sont pas recuperables depuis les conteneurs."
  say "  1. Verifier 'docker volume ls' : un volume anonyme Kafka peut subsister."
  say "  2. Si aucun volume n'existe, les donnees Kafka sont perdues."
  say "     Ce n'est pas bloquant : les checkpoints Spark dans MinIO Bronze"
  say "     restent la reference ; le simulateur regenerera des evenements."
  say "  3. Ne pas supprimer les checkpoints : les conserver, et repartir"
  say "     d'un topic vide en documentant le choix (voir docs/BACKUP_RESTORE.md, section 5)."
elif [ "$OFFSETS_DISPONIBLES" = "1" ] && [ "$CHECKPOINTS_DISPONIBLES" = "1" ]; then
  # Le Python n'ecrit que sur stdout (tout est enregistre dans le
  # rapport via tee) ; son code de sortie est lu dans PIPESTATUS[0].
  python3 - "$OFFSETS_FICHIER" "$CKPT_FICHIER" << 'PYEOF' | tee -a "$RAPPORT"
import sys
kafka_f, ckpt_f = sys.argv[1], sys.argv[2]
kafka = {}
for line in open(kafka_f, encoding="utf-8"):
    parts = line.strip().split(":")
    if len(parts) == 3:
        kafka[int(parts[1])] = int(parts[2])
ckpt = {}
for line in open(ckpt_f, encoding="utf-8"):
    p, o = line.strip().split()
    ckpt[int(p)] = int(o)
verdict = "OK"
lignes = []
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
print("\n".join(lignes))
if verdict == "OK":
    print("Decision : MIGRATION POSSIBLE")
    print("Procedure : 1) sauvegarder avec scripts/backup.sh ; 2) copier les donnees")
    print("  de l'ancien repertoire vers le volume kafka_data (voir docs/BACKUP_RESTORE.md,")
    print("  section 4) ; 3) demarrer Kafka et verifier les offsets ; 4) relancer le DAG.")
else:
    print("Decision : INCOHERENCE")
    print("Procedure : ne rien supprimer. Voir docs/BACKUP_RESTORE.md, section 5 :")
    print("  soit repartir de 'earliest' apres sauvegarde du checkpoint (doublons")
    print("  possibles en Bronze, dedup en Silver sur event_id), soit repartir")
    print("  d'un topic vide. La decision necessite l'autorisation de l'utilisateur.")
sys.exit(0 if verdict == "OK" else 1)
PYEOF
  RC=${PIPESTATUS[0]}
  if [ "$RC" -eq 0 ]; then
    DECISION="MIGRATION POSSIBLE"
  else
    DECISION="INCOHERENCE"
    FAIL=1
  fi
elif [ "$DONNEES_TROUVEES" = "0" ]; then
  DECISION="DONNEES PERDUES"
  FAIL=1
  say "Decision : DONNEES PERDUES"
  say "Procedure : aucune donnee Kafka recuperable (ni volume, ni stockage conteneur)."
  say "  Les checkpoints Spark dans MinIO Bronze restent la reference."
  say "  Ne pas supprimer les checkpoints sans autorisation."
else
  DECISION="NON VERIFIABLE"
  FAIL=1
  say "Decision : NON VERIFIABLE"
  say "Raison : offsets Kafka disponibles=$OFFSETS_DISPONIBLES, checkpoints disponibles=$CHECKPOINTS_DISPONIBLES, donnees trouvees=$DONNEES_TROUVEES."
  say "Procedure : demarrer Kafka et MinIO (sans recreer les conteneurs),"
  say "  puis relancer ce script. Aucune suppression ni reinitialisation"
  say "  de checkpoint ne doit etre effectuee sans autorisation."
fi

{
  echo ""
  echo "Decision finale : $DECISION"
  echo "cluster.id : ${CLUSTER_ID:-inconnu}"
  echo "Repertoire de stockage : ${LOG_DIRS:-inconnu}"
  echo ""
  echo "Rappel : aucune suppression ou reinitialisation de checkpoint Spark"
  echo "ne doit etre effectuee sans l'autorisation explicite de l'utilisateur."
} | tee -a "$RAPPORT"

# Copie du rapport dans backups/ uniquement si le dossier existe deja.
if [ -d "backups" ]; then
  cp "$RAPPORT" "backups/kafka-migration-check-$STAMP.md" 2>/dev/null \
    && echo "Rapport copie : backups/kafka-migration-check-$STAMP.md"
fi

if [ "$DECISION" = "MIGRATION POSSIBLE" ] && [ "$FAIL" = "0" ]; then
  echo "Decision : MIGRATION POSSIBLE (exit 0)"
  exit 0
fi
echo "Decision : $DECISION (exit 1)"
exit 1
