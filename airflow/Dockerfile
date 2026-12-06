# Image Airflow avec Docker CLI, pour que le DAG puisse lancer
# les jobs Spark via `docker exec <conteneur-spark> spark-submit ...`.
# Base : apache/airflow:2.10.5 (meme version que le projet d'origine,
# Debian bookworm ; le paquet Debian `docker.io` y est disponible).
#
# ATTENTION - securite : le conteneur monte /var/run/docker.sock
# (voir docker-compose.yml). Cela donne a Airflow un acces equivalent
# a root sur l'hote Docker. C'est acceptable pour une demonstration
# locale / un projet etudiant, a NE PAS utiliser tel quel en
# production ou sur une machine partagee. Ne JAMAIS resoudre un
# probleme de permissions par chmod 777 sur le socket.
# Le script airflow/docker-entrypoint.sh ajoute l'utilisateur airflow
# au groupe du socket au demarrage, puis redescend en utilisateur
# airflow : l'execution reste non-root.
#
# UTILISATEUR EFFECTIF AU DEMARRAGE : l'image se termine en USER root
# (obligatoire, voir ci-dessous). Ce n'est PAS une erreur : root n'est
# necessaire que pour la configuration du socket Docker (groupadd /
# usermod dans docker-entrypoint.sh). L'entrypoint redescend ensuite
# en utilisateur airflow via `gosu airflow /entrypoint "$@"` : Airflow
# lui-meme tourne en non-root, et l'entrypoint officiel Airflow
# (/entrypoint) avec ses mecanismes d'initialisation est preserve.
# Ne pas remettre `USER airflow` en fin de Dockerfile : l'entrypoint
# echouerait (groupadd / usermod exigent root) et le DAG ne pourrait
# plus lancer `docker exec` vers Spark.
#
# Volume Airflow existant : si un volume airflow_data ancien contient
# des fichiers appartenant a root, Airflow (en utilisateur airflow)
# peut echouer au demarrage (permissions). Verifier manuellement :
#   docker exec <conteneur-airflow> ls -ld /opt/airflow
# Si besoin, corriger les droits manuellement (UNE SEULE FOIS,
# jamais automatiquement au demarrage) :
#   docker exec -u root <conteneur-airflow> chown -R airflow /opt/airflow
FROM apache/airflow:2.10.5

USER root

RUN set -eux; \
    apt-get update; \
    apt-get install -y --no-install-recommends docker.io curl gosu; \
    rm -rf /var/lib/apt/lists/*; \
    docker --version; \
    curl --version | head -n 1

COPY docker-entrypoint.sh /docker-entrypoint.sh
RUN chmod +x /docker-entrypoint.sh

# Fin en USER root : voir le commentaire en tete de ce fichier.
USER root
