#!/usr/bin/env bash
# Verifie qu'aucun secret ne se trouve dans les fichiers destines a GitHub.
# - SECURITY_ROTATION.md est AUTORISE (documentation, sans secrets).
# - ROTATION-*.txt et rotation-state-*.txt sont INTERDITS
#   (fichiers contenant des identifiants).
# - .env et backups/ ne doivent jamais etre suivis par Git.
# - Chaque variable sensible de .env.example doit etre un placeholder.
# - Les fichiers prepares (index Git) sont verifies PAR LEUR CONTENU
#   (git show :<fichier>), pas seulement par leur nom.
# - Les fichiers suivis et l'historique Git sont verifies.
# - Les environnements virtuels, caches et binaires sont exclus du scan.
# - Recherche heuristique de mots de passe codes en dur dans les .py
#   (motif simple, voir ci-dessous).
# - Aucun message de succes si un secret est detecte.
#
# AVERTISSEMENT IMPORTANT : ce scanner detecte les secrets connus
# (valeurs du .env local, anciens secrets ROTATION-*.txt) et les
# motifs simples de mots de passe codes en dur. Il ne garantit PAS
# l'absence absolue de fuite : un secret obfusque, chiffre, decoupe
# ou present dans un binaire peut passer inapercu. Le scanner est
# une aide, pas une preuve.
# Usage : bash scripts/verify-no-secrets.sh
set -uo pipefail
cd "$(dirname "$0")/.."
FAIL=0
err() { echo "ERREUR : $1"; FAIL=1; }
ok()  { echo "OK   : $1"; }

is_tracked() { git ls-files -- "$1" 2>/dev/null | grep -qx "$1"; }

if git rev-parse --is-inside-work-tree >/dev/null 2>&1; then
  is_tracked ".env" && err ".env est suivi par Git !" || ok ".env non suivi par Git"
  if git ls-files | grep -E '^ROTATION-.*\.txt$' | grep -q .; then
    err "un fichier ROTATION-*.txt est suivi par Git : $(git ls-files | grep -E '^ROTATION-.*\.txt$' | head -n 3)"
  else ok "aucun ROTATION-*.txt suivi par Git (SECURITY_ROTATION.md reste autorise)"; fi
  if git ls-files | grep -E 'rotation-state-.*\.txt$' | grep -q .; then
    err "un fichier rotation-state-*.txt est suivi par Git."
  else ok "aucun rotation-state-*.txt suivi par Git"; fi
  git ls-files | grep -q "^backups/" && err "des fichiers de backups/ sont suivis par Git !" || ok "backups/ non suivi par Git"
  # Historique : .env a-t-il deja ete committe ? (on ne reecrit RIEN ici)
  if git log --all --oneline -- .env 2>/dev/null | grep -q .; then
    err ".env apparait dans l'historique Git. Ne pas reecrire l'historique sans decision explicite : voir docs/BACKUP_RESTORE.md (section Secrets dans l'historique) et utiliser git filter-repo / BFG apres accord."
  else ok ".env absent de l'historique Git"; fi
  # Fichiers prepares (index) : listes ici, leur contenu est scanne plus bas.
  STAGED=$(git diff --cached --name-only || true)
  [ -n "$STAGED" ] && echo "INFO : fichiers prepares verifies : $(echo "$STAGED" | tr '\n' ' ')"
else
  echo "INFO : pas de depot Git ici (normal avant scripts/publish-github.sh)"
  STAGED=""
fi

# .env.example : CHAQUE variable sensible doit etre un placeholder.
for key in PARKING_DB_PASSWORD MINIO_ROOT_PASSWORD GRAFANA_READER_PASSWORD GRAFANA_ADMIN_PASSWORD; do
  v=$(grep -E "^${key}=" .env.example 2>/dev/null | cut -d= -f2- || true)
  case "$v" in *CHANGE_ME*) ok "$key est un placeholder dans .env.example";; *) err "$key n'est PAS un placeholder dans .env.example (valeur : '${v:0:12}...')";; esac
done
grep -Eq "^MINIO_ROOT_USER=" .env.example && ok "MINIO_ROOT_USER present dans .env.example" || err "MINIO_ROOT_USER absent de .env.example"

# Recherche des vraies valeurs de secrets (sans jamais les afficher).
scan_value() {
  # $1 = valeur a chercher (jamais affichee), $2 = origine (pour le message)
  if grep -rI --exclude-dir=.git --exclude-dir=.venv --exclude-dir=venv --exclude-dir=__pycache__ --exclude-dir=backups --exclude=.env --exclude='*.pyc' -Fq -- "$1" . 2>/dev/null; then
    err "une valeur secrete ($2) apparait dans un fichier publiable :"
    grep -rI --exclude-dir=.git --exclude-dir=.venv --exclude-dir=venv --exclude-dir=__pycache__ --exclude-dir=backups --exclude=.env --exclude='*.pyc' -Fl -- "$1" . 2>/dev/null | head -n 5
  fi
}
# Meme recherche, mais dans le CONTENU STAGE (git show :<fichier>).
scan_staged_value() {
  # $1 = valeur, $2 = origine, $3 = fichier stage
  if git show ":$3" 2>/dev/null | grep -a -Fq -- "$1"; then
    err "le contenu stage de $3 contient une valeur secrete ($2, valeur non affichee)."
  fi
}
# Collecte les valeurs de secrets a chercher : .env local + anciens
# secrets connus (ROTATION-*.txt et rotation-state-*.txt, si presents).
# Les placeholders CHANGE_ME ne sont pas des secrets (deja signales
# par check-env.sh ; les scanner produirait des faux positifs car
# .env.example contient les memes placeholders).
collecter_secrets() {
  local fichier="$1"
  [ -f "$fichier" ] || return 0
  while IFS='=' read -r key val; do
    case "$key" in *PASSWORD*)
      case "$val" in *CHANGE_ME*|"") ;; *) printf '%s\n' "$val";; esac
      ;;
    esac
  done < "$fichier"
}
VALEURS_SECRETS=$( { collecter_secrets .env; for f in ROTATION-*.txt rotation-state-*.txt; do [ -f "$f" ] && collecter_secrets "$f"; done; } | sort -u )
if [ -n "$VALEURS_SECRETS" ]; then
  while IFS= read -r val; do
    [ -n "$val" ] || continue
    scan_value "$val" "secret local"
  done << EOF
$VALEURS_SECRETS
EOF
  # Contenu stage : meme recherche dans chaque fichier de l'index.
  if [ -n "$STAGED" ]; then
    while IFS= read -r f; do
      [ -n "$f" ] || continue
      while IFS= read -r val; do
        [ -n "$val" ] || continue
        scan_staged_value "$val" "secret local" "$f"
      done << EOF
$VALEURS_SECRETS
EOF
    done << EOF
$STAGED
EOF
  fi
  ok "scan des valeurs de secrets termine (repertoire + contenu stage)"
else
  echo "INFO : aucun secret local a scanner (pas de .env ni de fichier ROTATION-*.txt)"
fi

# Recherche heuristique : mot de passe code en dur dans les .py.
# Motif simple : une cle (password, passwd, secret, api_key, token)
# suivie de = ou : puis d'un litteral entre guillemets (>= 4 caracteres).
# Les lignes utilisant os.environ sont exclues (bonne pratique).
# Limites (documentees) : ne detecte ni les secrets obfusques, ni les
# secrets decoupes en plusieurs morceaux, ni ceux construits
# dynamiquement, ni ceux dans les binaires. Verifie sur ce projet :
# aucune occurrence (toutes les valeurs viennent de os.environ).
# Le dossier tests/ est exclu : ses fixtures contiennent volontairement des
# chaines factices (exemples de test) qui ne sont pas des secrets.
if grep -rEn --include="*.py" --exclude-dir=tests "(password|passwd|secret|api[_-]?key|token)[[:space:]]*[:=][[:space:]]*[\"'][^\"']{4,}[\"']" . 2>/dev/null \
   | grep -v __pycache__ | grep -v "os\.environ" | grep -q .; then
  err "mot(s) de passe code(s) en dur detecte(s) dans les .py (motif simple) :"
  grep -rEn --include="*.py" --exclude-dir=tests "(password|passwd|secret|api[_-]?key|token)[[:space:]]*[:=][[:space:]]*[\"'][^\"']{4,}[\"']" . 2>/dev/null \
    | grep -v __pycache__ | grep -v "os\.environ" | head -n 5
else
  ok "aucun mot de passe code en dur detecte dans les .py (motif simple, hors os.environ)"
fi

echo "AVERTISSEMENT : ce scanner n'est PAS une garantie absolue d'absence de fuite (voir l'en-tete du script)."
if [ "$FAIL" = 0 ]; then echo "Verification secrets OK."; exit 0;
else echo "Verification secrets EN ECHEC : corriger avant tout commit / push."; exit 1; fi
