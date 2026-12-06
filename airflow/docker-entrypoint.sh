#!/bin/bash
# Entrypoint Airflow : donne a l'utilisateur airflow l'acces au
# socket Docker SANS chmod 777, puis redescend en utilisateur airflow.
# Compatible Docker Desktop (Windows/macOS) et Linux : le GID du
# socket est lu dynamiquement au demarrage, pas fige dans l'image.
#
# Ce script DOIT tourner en root (voir airflow/Dockerfile : l'image
# se termine en USER root, et docker-compose.yml ne fixe pas `user:`).
# groupadd / usermod exigent root ; toute erreur ici fait echouer
# le demarrage explicitement (jamais silencieuse, jamais `|| true`
# sur une operation obligatoire). Airflow lui-meme tourne ensuite
# en non-root via `gosu airflow /entrypoint "$@"` : l'entrypoint
# officiel Airflow et ses mecanismes d'initialisation sont preserves.
set -euo pipefail

if [ ! -S /var/run/docker.sock ]; then
  echo "ERREUR : /var/run/docker.sock absent ; le DAG ne pourra pas lancer docker exec." >&2
  exit 1
fi

SOCK_GID=$(stat -c '%g' /var/run/docker.sock)
SOCK_GROUP=$(getent group "$SOCK_GID" | cut -d: -f1 || true)
if [ -z "$SOCK_GROUP" ]; then
  # Nom de groupe unique (evite un conflit si "dockersock" existe
  # deja avec un autre GID).
  SOCK_GROUP="dockersock${SOCK_GID}"
  if getent group "$SOCK_GROUP" >/dev/null 2>&1; then
    echo "ERREUR : groupe $SOCK_GROUP deja present avec un autre GID." >&2
    exit 1
  fi
  groupadd -g "$SOCK_GID" "$SOCK_GROUP"
fi
if ! usermod -aG "$SOCK_GROUP" airflow; then
  echo "ERREUR : impossible d'ajouter l'utilisateur airflow au groupe $SOCK_GROUP (gid $SOCK_GID)." >&2
  exit 1
fi
echo "Docker socket : groupe $SOCK_GROUP (gid $SOCK_GID) ajoute a l'utilisateur airflow."

# Verification reelle : l'utilisateur airflow doit pouvoir executer
# une commande Docker (le socket n'est JAMAIS rendu accessible a tous).
if ! gosu airflow docker ps >/dev/null 2>&1; then
  echo "ERREUR : l'utilisateur airflow ne peut pas executer 'docker ps' malgre l'ajout au groupe $SOCK_GROUP." >&2
  echo "Verifier le montage /var/run/docker.sock et les droits du socket (jamais chmod 777)." >&2
  exit 1
fi
echo "Verification Docker OK : l'utilisateur airflow peut executer Docker."

# L'entrypoint officiel Airflow (/entrypoint) s'attend a tourner
# en utilisateur airflow : on y redescend avec gosu.
if [ "${1:-}" = "standalone" ]; then
    exec gosu airflow /entrypoint bash -c '
        set -e

        airflow db migrate

        airflow webserver --hostname 0.0.0.0 --port 8080 --workers 1 &
        WEB_PID=$!

        trap "kill $WEB_PID ${SCHED_PID:-} 2>/dev/null || true" EXIT
        trap "exit 0" TERM INT

        echo "Attente du Webserver Airflow..."

        for i in $(seq 1 120); do
            kill -0 "$WEB_PID" 2>/dev/null || exit 1

            if curl -fsS --max-time 3 http://127.0.0.1:8080/health >/dev/null; then
                break
            fi

            sleep 5
        done

        curl -fsS --max-time 5 http://127.0.0.1:8080/health >/dev/null

        echo "Webserver OK - Demarrage du Scheduler"

        airflow scheduler &
        SCHED_PID=$!

        wait -n "$WEB_PID" "$SCHED_PID"
    '
else
    exec gosu airflow /entrypoint "$@"
fi
