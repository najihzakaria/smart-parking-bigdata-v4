#!/usr/bin/env bash
# Publication GitHub, avec verification des secrets AVANT tout commit.
# Regles :
# - Verifier d'abord s'il existe un depot distant (git remote -v,
#   git ls-remote) : ne pas initialiser un nouveau depot incompatible
#   avec un historique existant, et preserver cet historique.
# - Si un depot distant existe : workflow collaboratif, branche
#   dediee + Pull Request, JAMAIS de force push.
# - Ne rien pousser sans autorisation explicite de l'utilisateur
#   (confirmation tapee au clavier dans ce script).
# - Ne pas qualifier la version de "securisee et reproductible"
#   dans le message de commit si les verifications ont echoue :
#   en cas d'echec, le script s'arrete AVANT le commit.
# - Fichiers interdits : .env (exactement), backups/, ROTATION-*.txt,
#   rotation-state-*.txt, cles privees. Fichiers autorises explicitement :
#   .env.example et SECURITY_ROTATION.md.
# - Les erreurs de commit ne sont jamais masquees.
# Usage : bash scripts/publish-github.sh [--check-only]
#   --check-only : verifications uniquement, sans commit ni push.
set -uo pipefail
cd "$(dirname "$0")/.."
CHECK_ONLY=0
[ "${1:-}" = "--check-only" ] && CHECK_ONLY=1

# --- Classification d'un chemin (fichier interdit ou autorise) ---
# Retourne 0 si le fichier est INTERDIT, 1 s'il est autorise.
# La regle fautive de la V3 (`^(\.env|backups/|ROTATION-.*\.txt$)`)
# detectait aussi `.env.example` : ici `.env` est ancre en fin de
# chaine ($), et `.env.example` est autorise explicitement.
est_interdit() {
  local f="$1" base
  base=$(basename "$f")
  case "$f" in
    .env) return 0 ;;
    .env.*) # .env.example est autorise ; tout autre .env.* est interdit.
      [ "$f" = ".env.example" ] && return 1 || return 0 ;;
    backups/*|backups) return 0 ;;
    *.pem|*.key|*.p12) return 0 ;;
  esac
  case "$base" in
    ROTATION-*.txt|rotation-state-*.txt) return 0 ;;
  esac
  return 1
}

# --- Scan du contenu staged contre les secrets locaux (sans les afficher) ---
# Pour chaque fichier de l'index, `git show :<fichier>` est compare
# aux valeurs de secrets du .env local (si present) et aux motifs
# de mots de passe codés en dur. Aucune valeur n'est affichee.
verifier_contenu_stage() {
  local rc=0 f
  while IFS= read -r f; do
    [ -n "$f" ] || continue
    if est_interdit "$f"; then
      echo "ERREUR : fichier interdit dans l'index : $f"
      rc=1
      continue
    fi
    if [ -f .env ]; then
      while IFS='=' read -r key val; do
        case "$key" in *PASSWORD*)
          case "$val" in *CHANGE_ME*|"") ;; *)
            if git show ":$f" 2>/dev/null | grep -a -Fq -- "$val"; then
              echo "ERREUR : le contenu stage de $f contient une valeur secrete ($key, valeur non affichee)."
              rc=1
            fi
            ;;
          esac
          ;;
        esac
      done < .env
    fi
    # Mot de passe code en dur dans le contenu stage (motif simple,
    # verifie ligne par ligne ; les lignes utilisant os.environ
    # sont exclues). Heuristique : voir scripts/verify-no-secrets.sh.
    # Les scripts d'outillage (qui definissent eux-memes ces motifs)
    # et les fixtures de tests/ sont exclus de cette heuristique.
    case "$f" in scripts/verify-no-secrets.sh|scripts/publish-github.sh|scripts/check-env.sh|tests/*) ;;
    *)
    if git show ":$f" 2>/dev/null | grep -a -E "(password|passwd|secret|api[_-]?key|token)[[:space:]]*[:=][[:space:]]*[\"'][^\"']{4,}[\"']" | grep -av "os\.environ" | grep -aq .; then
      echo "ERREUR : le contenu stage de $f semble contenir un mot de passe code en dur (motif simple, a verifier)."
      rc=1
    fi
    ;; esac
  done << EOF
$(git diff --cached --name-only 2>/dev/null)
EOF
  return "$rc"
}

echo "== 1. Verifications obligatoires (secrets + configuration) =="
bash scripts/verify-no-secrets.sh || { echo "Publication annulee : secrets detectes."; exit 1; }
# check-env.sh exige un .env local : il n'est pas pertinent en mode
# --check-only (qui ne verifie que les regles de publication sur le
# contenu stage). En mode normal, le .env local reste obligatoire.
if [ "$CHECK_ONLY" = 0 ]; then
  bash scripts/check-env.sh || { echo "Publication annulee : configuration invalide (creer .env localement, il ne sera pas committe)."; exit 1; }
fi

echo "== 2. Fichiers suivis et historique Git =="
if git rev-parse --is-inside-work-tree >/dev/null 2>&1; then
  while IFS= read -r f; do
    [ -n "$f" ] || continue
    if est_interdit "$f"; then
      echo "ERREUR : fichier interdit deja suivi par Git : $f"
      exit 1
    fi
  done << EOF
$(git ls-files)
EOF
  echo "OK : aucun fichier interdit parmi les fichiers suivis (.env.example et SECURITY_ROTATION.md autorises)."
  if git log --all --oneline -- .env 2>/dev/null | grep -q .; then
    echo "ERREUR : .env apparait dans l'historique Git. Ne pas reecrire l'historique sans decision explicite (voir docs/BACKUP_RESTORE.md)."
    exit 1
  else
    echo "OK : .env absent de l'historique Git."
  fi
else
  echo "INFO : pas de depot Git ici (normal avant la premiere publication)."
fi

if [ "$CHECK_ONLY" = 1 ]; then
  echo "== Mode --check-only : verification du contenu stage (sans commit ni push) =="
  verifier_contenu_stage || { echo "Verification --check-only : ECHEC."; exit 1; }
  echo "Verification --check-only : OK (aucun commit ni push effectue)."
  exit 0
fi

echo "== 3. Depot existant ? =="
if [ -d .git ]; then
  echo "Depot Git local detecte."
  BRANCHE=$(git branch --show-current)
  echo "Branche courante : $BRANCHE"
  git remote -v || true
  if git remote get-url origin >/dev/null 2>&1; then
    URL=$(git remote get-url origin)
    echo "Depot distant (origin) : $URL"
    echo "Verification de l'acces distant..."
    git ls-remote origin HEAD || { echo "Acces distant impossible : verifier les identifiants GitHub."; exit 1; }
    echo "Historique existant preserve : aucune reinitialisation."
    # Branche dediee pour la finalisation.
    BRANCHE_TRAVAIL="finalisation-smart-parking"
    git checkout -b "$BRANCHE_TRAVAIL" 2>/dev/null || git checkout "$BRANCHE_TRAVAIL"
    echo "Branche de travail : $BRANCHE_TRAVAIL (a proposer en Pull Request apres le push)."
  else
    echo "Aucun depot distant 'origin' configure."
    read -r -p "URL du depot GitHub distant (vide = annuler) : " URL
    [ -z "$URL" ] && { echo "Publication annulee."; exit 1; }
    git remote add origin "$URL"
  fi
else
  echo "Aucun depot Git local."
  echo "Si un depot GitHub existe deja (travail precedent ou autres membres),"
  echo "il faut le CLONER d'abord, et ne pas initialiser un nouveau depot :"
  echo "  git clone <url-du-depot-existant> smart-parking-bigdata"
  echo "  puis recopier les fichiers corriges dedans."
  read -r -p "URL du depot GitHub distant a utiliser (vide = initialiser un depot local sans distant) : " URL
  git init -b main
  if [ -n "$URL" ]; then
    git remote add origin "$URL"
    git ls-remote origin HEAD >/dev/null 2>&1 && echo "Depot distant accessible." || echo "AVERTISSEMENT : depot distant inaccessible ou vide (normal pour un depot vide)."
  fi
fi

echo "== 4. Fichiers a versionner =="
git add -A
echo "--- git status ---"
git status --short
echo "--- fichiers prepares (index) ---"
git diff --cached --name-only
echo "Verification : fichiers interdits absents de l'index (.env.example et SECURITY_ROTATION.md autorises) :"
verifier_contenu_stage || { echo "ERREUR : contenu stage non conforme. Publication annulee."; exit 1; }
echo "OK : aucun fichier sensible dans l'index."
echo "--- differences (diff stat) ---"
git diff --cached --stat

echo "== 5. Commit (apres confirmation) =="
read -r -p "Creer le commit ? [o/N] " ans
[ "$ans" = "o" ] || [ "$ans" = "O" ] || { echo "Commit annule."; exit 1; }
git commit -m "Smart Parking Big Data : version finale (securisation, reproductibilite, documentation)" \
  || { echo "Echec du commit (voir message ci-dessus)."; exit 1; }

echo "== 6. Push (AUTORISATION EXPLICITE requise) =="
if git remote get-url origin >/dev/null 2>&1; then
  echo "Depot distant : $(git remote get-url origin)"
  echo "Branche : $(git branch --show-current)"
  echo "AUCUN force push ne sera effectue."
  echo "Si le depot distant existe deja, proposez une Pull Request apres le push."
  read -r -p "Taper PUSH pour autoriser le push : " confirmation
  [ "$confirmation" = "PUSH" ] || { echo "Push annule (confirmation non tapee). Le commit local est conserve."; exit 1; }
  git push -u origin "$(git branch --show-current)" \
    || { echo "Echec du push : verifier les identifiants et les droits sur le depot."; exit 1; }
  echo "Push effectue. Verifier sur GitHub que .env est absent du depot."
else
  echo "Aucun depot distant configure : commit local cree, pas de push."
  echo "Pour pousser plus tard : git remote add origin <url> puis git push -u origin main"
fi
