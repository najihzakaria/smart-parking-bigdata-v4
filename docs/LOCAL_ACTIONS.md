# Actions locales — Smart Parking Big Data (V4)

Guide de recuperation et de finalisation sur la machine Windows 10
de l'utilisateur (Docker Desktop, Git Bash).

**Dossier de reference (existant, ne pas ecraser) :**
`C:\Users\pc\smart-parking-bigdata`
**Dossier V4 (nouveau, separe) :**
`C:\Users\pc\smart-parking-v4`

**Etat de depart (constate) :** 7 anciens conteneurs arretes
(`parking-mosquitto`, `parking-kafka`, `parking-minio`,
`parking-minio-init`, `parking-spark`, `parking-airflow`,
`parking-grafana`, `parking-postgres` — noms historiques),
4 volumes persistants
(`smart-parking-bigdata_minio_data`,
`smart-parking-bigdata_postgres_data`,
`smart-parking-bigdata_grafana_data`,
`smart-parking-bigdata_airflow_data`),
**pas de `.env`, pas de dashboard Grafana original, pas de `.git`**
dans le dossier de reference.

**Regles imperatives :**
- Ne jamais executer `docker compose down -v`, `docker system prune
  --volumes` ou `docker volume prune` sur l'installation de reference.
- Ne jamais supprimer ou reinitialiser un checkpoint Spark sans
  autorisation explicite.
- Ne jamais remplacer l'ancien dossier avant la validation des
  sauvegardes (point d'arret apres l'etape 7).
- Points d'arret obligatoires : apres l'etape 7 (sauvegarde),
  apres l'etape 11 (migration) et apres l'etape 12 (rotation).
  Ne pas continuer tant que le point d'arret n'est pas valide.
- Terminal par defaut : **Git Bash** (les scripts `.sh` ne
  fonctionnent pas sous CMD/PowerShell, sauf indication contraire).
  Dossier de travail par defaut : `C:\Users\pc\smart-parking-v4`
  (sauf indication contraire).

---

## Etape 1 — Verifier l'integrite du ZIP V4

- **Terminal :** Git Bash.
- **Dossier :** `C:\Users\pc\Downloads` (ou le dossier de telechargement).
- **Commandes :**
  ```bash
  cd /c/Users/pc/Downloads
  unzip -l smart-parking-github-ready-v4.zip | head -20
  sha256sum smart-parking-github-ready-v4.zip
  ```
- **Resultat attendu :** 58 fichiers listes, aucun `.env`, aucun
  `__pycache__`, aucun dossier `backups/`.
- **Validation :** la liste contient `docs/TEST_REPORT.md`,
  `docs/CHANGES.md`, `docs/LOCAL_ACTIONS.md`, `scripts/backup.sh`,
  `scripts/rotate-passwords.sh`, `tests/`.
- **Risques :** ZIP corrompu pendant le telechargement.
- **En cas d'echec :** re-telecharger le ZIP, ne pas continuer avec
  un ZIP incomplet.

## Etape 2 — Conserver la V4 dans un dossier separe

- **Terminal :** Git Bash.
- **Dossier :** `C:\Users\pc`.
- **Commandes :**
  ```bash
  mkdir -p /c/Users/pc/smart-parking-v4
  cd /c/Users/pc/smart-parking-v4
  unzip -o /c/Users/pc/Downloads/smart-parking-github-ready-v4.zip
  ls
  ```
- **Resultat attendu :** le contenu du projet V4 dans
  `C:\Users\pc\smart-parking-v4` (README.md, docker-compose.yml,
  scripts/, spark/, docs/, tests/, ...).
- **Validation :** `ls scripts/backup.sh` existe.
- **Risques :** ecraser l'ancien dossier par erreur.
- **En cas d'echec :** verifier le chemin, ne jamais extraire le
  ZIP dans `C:\Users\pc\smart-parking-bigdata` a ce stade.

## Etape 3 — Identifier les anciens conteneurs

- **Terminal :** Git Bash.
- **Dossier :** `C:\Users\pc\smart-parking-v4`.
- **Commandes :**
  ```bash
  docker ps -a --filter "name=parking-" --format "{{.Names}} | {{.Status}} | {{.Image}}"
  docker ps -a --filter "name=smart-parking-bigdata-" --format "{{.Names}} | {{.Status}} | {{.Image}}"
  docker volume ls --filter "name=smart-parking-bigdata"
  ```
- **Resultat attendu :** 7 conteneurs arretes (`Exited`), 4 volumes
  historiques presents.
- **Validation :** comparer avec la liste attendue
  (mosquitto, kafka, minio, minio-init, spark, airflow, grafana,
  postgres).
- **Risques :** noms differents de ceux attendus (projet renomme).
- **En cas d'echec :** noter les noms reels et les utiliser dans
  les etapes suivantes (le script `backup.sh` cherche les deux
  familles de noms).

## Etape 4 — Verifier leurs montages

- **Terminal :** Git Bash.
- **Dossier :** `C:\Users\pc\smart-parking-v4`.
- **Commandes :**
  ```bash
  for c in parking-mosquitto parking-kafka parking-minio parking-spark parking-airflow parking-grafana parking-postgres; do
    echo "== $c =="
    docker inspect "$c" --format '{{range .Mounts}}{{.Type}} {{.Name}} {{.Source}} -> {{.Destination}}{{"\n"}}{{end}}' 2>/dev/null
  done
  bash scripts/kafka-migration-check.sh
  ```
- **Resultat attendu :** chaque conteneur affiche ses montages ;
  `kafka-migration-check.sh` rend une decision explicite
  (MIGRATION POSSIBLE / DONNEES PERDUES / INCOHERENCE /
  NON VERIFIABLE).
- **Validation :** identifier le repertoire de stockage Kafka reel
  (`KAFKA_LOG_DIRS` ou `/tmp/kraft-combined-logs`) et le
  `cluster.id` (meta.properties).
- **Risques :** volume anonyme Kafka non identifie.
- **En cas d'echec :** ne pas continuer vers la migration
  (etape 11) tant que les montages ne sont pas identifies ;
  consulter `docs/BACKUP_RESTORE.md`, section Kafka.

## Etape 5 — Sauvegarder les volumes historiques sans `.env`

- **Terminal :** Git Bash.
- **Dossier :** `C:\Users\pc\smart-parking-v4`.
- **Commandes :**
  ```bash
  bash scripts/backup.sh
  ```
- **Resultat attendu :** dossier `backups/<horodatage>/` cree avec
  les archives des volumes, le rapport `BACKUP_REPORT.md` et le
  manifeste `SHA256SUMS.txt`. Le script fonctionne sans `.env`
  (avertissement explicite).
- **Validation :** le verdict affiche. Sur une installation
  entierement arretee, le verdict sera **INCOMPLETE**
  (pg_dump, export dashboard et coherence impossibles sans
  demarrer les services) — c'est attendu et honnete : le rapport
  indique exactement ce qui manque.
- **Risques :** un arret en echec refuse la sauvegarde a chaud
  du volume concerne (FAIL enregistre) ; ne pas forcer.
- **En cas d'echec :** lire `BACKUP_REPORT.md` (section Verdict),
  corriger la cause indiquee, relancer. Ne jamais considerer une
  sauvegarde INCOMPLETE comme une sauvegarde reussie.

## Etape 6 — Sauvegarder les donnees Kafka disponibles

- **Terminal :** Git Bash.
- **Dossier :** `C:\Users\pc\smart-parking-v4`.
- **Commandes :**
  ```bash
  ls backups/*/kafka-* 2>/dev/null
  ls backups/*/kafka-meta/ 2>/dev/null
  cat backups/*/kafka-checkpoints-coherence.txt 2>/dev/null
  ```
  (Ces fichiers sont produits par `backup.sh` a l'etape 5.)
- **Resultat attendu :** archives `kafka-<cont>-data.tar.gz` (ou
  copie depuis le stockage conteneur), `meta.properties`
  (`cluster.id` lisible), fichier de coherence des
  offsets/checkpoints.
- **Validation :** `tar -tzf backups/<horodatage>/kafka-*.tar.gz`
  ne renvoie pas d'erreur ; `cluster.id` present dans
  `kafka-meta/`.
- **Risques :** donnees Kafka perdues si le volume etait anonyme
  et le conteneur supprime — dans ce cas, le rapport l'indique
  explicitement (DONNEES PERDUES) : ne pas l'ignorer.
- **En cas d'echec :** suivre la procedure de
  `scripts/kafka-migration-check.sh` (decision explicite) et de
  `docs/BACKUP_RESTORE.md`, section « Reprise en cas
  d'incompatibilite ». Aucune suppression de checkpoint sans
  autorisation.

## Etape 7 — Verifier l'integrite des sauvegardes

- **Terminal :** Git Bash.
- **Dossier :** `C:\Users\pc\smart-parking-v4`.
- **Commandes :**
  ```bash
  cd backups/<horodatage>
  sha256sum -c SHA256SUMS.txt
  tar -tzf smart-parking-bigdata_minio_data.tar.gz | head -5
  tar -tzf smart-parking-bigdata_postgres_data.tar.gz | head -5
  ```
- **Resultat attendu :** `sha256sum -c` renvoie `OK` pour chaque
  fichier ; les archives se listent sans erreur.
- **Validation :** aucune ligne `FAILED` dans la sortie de
  `sha256sum -c`.
- **Risques :** archive corrompue = sauvegarde inutilisable.
- **En cas d'echec :** supprimer le dossier de sauvegarde
  corrompu et relancer l'etape 5. Ne pas continuer.

> ### POINT D'ARRET OBLIGATOIRE — apres l'etape 7
>
> **Ne pas continuer tant que :** le dossier `backups/<horodatage>/`
> existe, `sha256sum -c` est OK pour tous les fichiers, et le
> rapport `BACKUP_REPORT.md` a ete lu (verdict compris, meme si
> INCOMPLETE : les lacunes doivent etre notees et acceptees
> explicitement avant de continuer).
> **L'ancien dossier `C:\Users\pc\smart-parking-bigdata` ne doit
> pas etre remplace ou modifie avant ce point.**

## Etape 8 — Recuperer le veritable dashboard Grafana

- **Terminal :** Git Bash.
- **Dossier :** `C:\Users\pc\smart-parking-v4`.
- **Commandes :**
  ```bash
  docker start parking-grafana
  sleep 20
  curl -s http://localhost:3000/api/health
  ```
  Puis, avec le mot de passe admin Grafana d'origine (connu de
  l'utilisateur, jamais affiche) :
  ```bash
  curl -s -u "admin:<mot-de-passe-admin>" "http://localhost:3000/api/search?query=Smart%20Parking"
  ```
- **Resultat attendu :** Grafana repond `{"database":"ok"}` ;
  la recherche renvoie **exactement un** dashboard au titre
  exact `Smart Parking — Monitoring & Prediction`.
- **Validation :** exporter le dashboard (voir
  `grafana/dashboards/README.md`, procedure complete) et verifier
  8 panels + requetes SQL ; conserver l'original dans
  `backups/<horodatage>/smart-parking.original.json`.
- **Risques :** demarrer uniquement l'ancien Grafana (pas les
  autres services) ; ne pas modifier le volume Grafana.
- **En cas d'echec :** si le dashboard est introuvable, utiliser
  le modele de secours (`grafana/dashboards-modele/`, voir
  `grafana/dashboards/README.md`) et le noter dans le dossier.
  Apres l'export, arreter l'ancien Grafana :
  `docker stop parking-grafana`.

## Etape 9 — Recuperer ou recreer les identifiants locaux sans les exposer

- **Terminal :** Git Bash.
- **Dossier :** `C:\Users\pc\smart-parking-v4`.
- **Commandes :** aucune commande automatique — c'est une etape
  de decision :
  - Si un ancien `.env` existe quelque part (sauvegarde, notes) :
    le recopier **sans l'afficher** dans un fichier temporaire,
    puis le reutiliser a l'etape 10 (compatibilite avec les donnees
    existantes).
  - Sinon : les mots de passe actuels vivent dans les volumes
    (PostgreSQL, MinIO) ; ils seront renouveles a l'etape 12.
    Preparer 4 nouveaux mots de passe forts (>= 12 caracteres,
    distincts, sans `$ \` " ' ` espace) — par exemple :
    ```bash
    openssl rand -base64 24
    ```
    (a executer 4 fois, valeurs a conserver dans un gestionnaire
    de mots de passe, jamais dans le chat ni dans un fichier
    committe).
- **Resultat attendu :** 4 nouveaux mots de passe prets, ou
  decision documentee de reutiliser les anciens pour la
  compatibilite.
- **Validation :** les 4 mots de passe sont distincts et >= 12
  caracteres.
- **Risques :** exposer un mot de passe dans un terminal partage,
  un fichier committe ou un message.
- **En cas d'echec :** regenerer les mots de passe, ne jamais
  reutiliser un mot de passe expose dans un ZIP precedent.

## Etape 10 — Preparer le `.env` de maniere compatible avec l'installation existante

- **Terminal :** Git Bash.
- **Dossier :** `C:\Users\pc\smart-parking-v4`.
- **Commandes :**
  ```bash
  cp .env.example .env
  # Editer .env (editeur de texte) : renseigner les 4 mots de passe.
  # Si les anciens identifiants ont ete recuperes a l'etape 9,
  # les reutiliser ici pour rester compatible avec les donnees
  # existantes ; sinon, mettre les nouveaux mots de passe (la
  # rotation de l'etape 12 les appliquera en base).
  bash scripts/check-env.sh
  bash scripts/verify-no-secrets.sh
  ```
- **Resultat attendu :** `Configuration locale OK.` et
  `Verification secrets OK.`
- **Validation :** `check-env.sh` exit 0 ; `verify-no-secrets.sh`
  exit 0.
- **Risques :** placeholder CHANGE_ME oublie ; mot de passe avec
  caractere special non supporte (voir l'avertissement de
  check-env.sh).
- **En cas d'echec :** corriger les erreurs affichees (sans
  jamais afficher les valeurs) et relancer les deux scripts.

## Etape 11 — Preparer les operations de migration

- **Terminal :** Git Bash.
- **Dossier :** `C:\Users\pc\smart-parking-v4`.
- **Commandes :**
  ```bash
  bash scripts/kafka-migration-check.sh
  ```
- **Resultat attendu :** decision explicite (MIGRATION POSSIBLE /
  DONNEES PERDUES / INCOHERENCE / NON VERIFIABLE) avec la
  procedure a suivre.
- **Validation :** si MIGRATION POSSIBLE, noter la procedure
  (copie des donnees Kafka vers le volume `kafka_data` de la V4,
  conservation du `cluster.id`, verification des offsets) ;
  voir `docs/BACKUP_RESTORE.md`, section « Migration Kafka ».
- **Risques :** incoherence offsets/checkpoints (checkpoint en
  avance sur Kafka) : ne jamais supprimer ni reinitialiser un
  checkpoint sans autorisation explicite.
- **En cas d'echec :** suivre la procedure de reprise
  (`docs/BACKUP_RESTORE.md`) : options A (`earliest`, relecture
  depuis le debut du topic) ou B (topic vide, checkpoints
  conserves comme reference) — la decision doit etre explicite
  et documentee.

> ### POINT D'ARRET OBLIGATOIRE — apres l'etape 11
>
> **Ne pas continuer tant que :** la decision de migration est
> explicite et documentee (MIGRATION POSSIBLE, ou procedure de
> reprise choisie et notee). Ne pas demarrer les nouveaux services
> avant ce point.

## Etape 12 — Renouveler les identifiants exposes selon une procedure compatible avec les anciens services

- **Terminal :** Git Bash.
- **Dossier :** `C:\Users\pc\smart-parking-v4`.
- **Commandes :**
  ```bash
  bash scripts/rotate-passwords.sh
  ```
  (Le script fait d'abord une sauvegarde via `backup.sh` et
  s'arrete si elle echoue. Il demande chaque nouveau mot de
  passe interactivement — prompts en stderr, valeurs jamais
  affichees.)
- **Resultat attendu :** `ROTATION TERMINEE AVEC SUCCES`
  uniquement apres `check-env.sh` + `test-pipeline.sh`.
  Sinon : `ROTATION INCOMPLETE` + exit non nul.
- **Validation :** fichier d'etat
  `backups/rotation-state-<date>.txt` : toutes les etapes FAIT ;
  verifications TCP nouveau OK / ancien refuse (PostgreSQL,
  MinIO, Grafana) ; health de la datasource Grafana OK.
- **Risques :** rotation partielle (un service avec l'ancien mot
  de passe, un autre avec le nouveau) — suivre la section
  RECUPERATION du fichier d'etat (restaurer l'ancien `.env`
  depuis `backups/.env.avant-rotation-<date>`, remettre l'ancien
  mot de passe en base, recreer les services, re-verifier).
- **En cas d'echec :** ne pas declarer la rotation reussie ;
  suivre la procedure de recuperation, puis relancer le script.

> ### POINT D'ARRET OBLIGATOIRE — apres l'etape 12
>
> **Ne pas continuer tant que :** le message final est
> `ROTATION TERMINEE AVEC SUCCES` et le fichier d'etat ne
> contient aucune etape ECHOUEE. Si la rotation est INCOMPLETE,
> la recuperation doit etre terminee avant de continuer.

## Etape 13 — Configurer `grafana_reader`

- **Terminal :** Git Bash.
- **Dossier :** `C:\Users\pc\smart-parking-v4`.
- **Commandes :**
  ```bash
  bash scripts/apply-postgres-reader.sh
  ```
- **Resultat attendu :** role cree ou mis a jour, lecture TCP
  des 3 tables OK, droits `SELECT=t / INSERT=f` verifies.
- **Validation :** la sortie du script indique explicitement
  les droits verifies (SELECT/INSERT/UPDATE/DELETE = t/f/f/f).
- **Risques :** le role doit etre cree par un utilisateur avec
  CREATEROLE (le `parkingadmin` du conteneur, superuser via
  `POSTGRES_USER`) — voir `docs/TEST_REPORT.md` §2.1.
- **En cas d'echec :** verifier que PostgreSQL tourne et que
  le `.env` contient `GRAFANA_READER_PASSWORD`, puis relancer.

## Etape 14 — Construire les nouvelles images

- **Terminal :** Git Bash.
- **Dossier :** `C:\Users\pc\smart-parking-v4`.
- **Commandes :**
  ```bash
  docker compose build spark airflow
  ```
- **Resultat attendu :** les deux builds se terminent sans
  erreur (les erreurs Maven ne sont plus masquees : un echec
  de telechargement arrete le build visiblement).
- **Validation :** `docker images | grep -E "parking-spark|parking-airflow"`.
- **Risques :** absence d'Internet (telechargement Maven) ;
  chemin du JAR SparkPi absent (le build echoue visiblement,
  code d'erreur affiche).
- **En cas d'echec :** verifier la connexion Internet et
  l'espace disque, puis relancer le build. Ne pas contourner
  l'erreur.

## Etape 15 — Demarrer les services de maniere controlee

- **Terminal :** Git Bash.
- **Dossier :** `C:\Users\pc\smart-parking-v4`.
- **Commandes :**
  ```bash
  docker compose up -d --build
  docker compose ps
  docker logs smart-parking-bigdata-airflow --tail 50
  ```
- **Resultat attendu :** 7 services permanents en cours,
  `minio-init` termine (exited 0) ; les logs Airflow montrent
  l'entrypoint (`Docker socket : groupe ...`, `Verification
  Docker OK`, puis le demarrage d'Airflow en utilisateur
  `airflow`).
- **Validation :**
  ```bash
  docker exec smart-parking-bigdata-airflow id
  docker exec smart-parking-bigdata-airflow docker ps
  ```
  (`id` doit afficher l'utilisateur `airflow`, et `docker ps`
  doit fonctionner — preuve de l'acces au socket.)
- **Risques :** permissions du volume Airflow existant (si
  `permission denied` dans les logs, appliquer une seule fois :
  `docker exec -u root smart-parking-bigdata-airflow chown -R airflow /opt/airflow`,
  jamais automatiquement).
- **En cas d'echec :** lire les logs du service concerne
  (`docker compose logs <service>`), corriger la cause, puis
  `docker compose up -d <service>`.

## Etape 16 — Verifier les services

- **Terminal :** Git Bash.
- **Dossier :** `C:\Users\pc\smart-parking-v4`.
- **Commandes :**
  ```bash
  docker compose ps --format "{{.Name}} | {{.Status}} | {{.Health}}"
  curl -s http://localhost:9000/minio/health/live && echo " MinIO OK"
  curl -s http://localhost:3000/api/health
  curl -s http://localhost:8080/health
  ```
- **Resultat attendu :** 7 services en cours, healthchecks
  `healthy` (la ou un healthcheck existe ; MinIO n'en a pas —
  voir `docker-compose.yml`), `minio-init` exited 0.
- **Validation :** les 3 buckets existent (console MinIO
  http://localhost:9001).
- **Risques :** port deja utilise par un ancien conteneur
  (verifier qu'aucun ancien conteneur ne tourne :
  `docker ps`).
- **En cas d'echec :** identifier le service en echec dans
  `docker compose ps` et ses logs, puis revenir a l'etape 15.

## Etape 17 — Relancer le simulateur et la passerelle

- **Terminal :** Git Bash (deux fenetres, ou une fenetre +
  arriere-plan).
- **Dossier :** `C:\Users\pc\smart-parking-v4`.
- **Commandes :**
  ```bash
  python3 -m venv .venv-test
  .venv-test/Scripts/python.exe -m pip install -r requirements.txt
  .venv-test/Scripts/python.exe kafka/mqtt_to_kafka.py > bridge.log 2>&1 &
  .venv-test/Scripts/python.exe simulator/parking_simulator.py --seed 42 --events 120
  ```
- **Resultat attendu :** le simulateur envoie 100 etats initiaux
  + 20 changements ; la passerelle transmet les messages
  (compteur dans `bridge.log`).
- **Validation :** `grep -c "Message transmis" bridge.log`
  >= 120 (ou le compteur affiche par la passerelle).
- **Risques :** la passerelle perd les messages si Kafka est
  indisponible (comportement documente) — verifier que Kafka
  tourne avant de lancer la passerelle.
- **En cas d'echec :** verifier Mosquitto (`mosquitto_sub -h
  localhost -t parking/places`) puis Kafka (topic `places`
  present), puis relancer.

## Etape 18 — Executer le pipeline

- **Terminal :** Git Bash.
- **Dossier :** `C:\Users\pc\smart-parking-v4`.
- **Commandes :**
  ```bash
  bash scripts/test-pipeline.sh
  ```
- **Resultat attendu :** le script declenche un run Airflow
  identifiable, attend sa fin (max 30 min) et affiche un
  recapitulatif PASS / FAIL / SKIP / BLOCKED.
- **Validation :** le message final indique explicitement si le
  pipeline est entierement valide ou non ; un SKIP/BLOCKED
  obligatoire empeche de declarer le pipeline valide.
- **Risques :** le test echoue si les services ne sont pas prets
  (voir etapes 15-17).
- **En cas d'echec :** lire le recapitulatif (chaque test nomme
  la cause), corriger, puis relancer `test-pipeline.sh`
  (nouveau `run_id` a chaque lancement).

## Etape 19 — Verifier les six taches Airflow

- **Terminal :** navigateur (http://localhost:8080) ou Git Bash.
- **Dossier :** `C:\Users\pc\smart-parking-v4`.
- **Commandes (Git Bash) :**
  ```bash
  docker exec smart-parking-bigdata-airflow airflow dags list-runs -d smart_parking_pipeline --output json | head -c 1000
  ```
- **Resultat attendu :** le run declenche par `test-pipeline.sh`
  est en `success` ; les 6 taches (`kafka_to_bronze`,
  `bronze_to_silver`, `silver_to_gold`, `parking_hourly`,
  `parking_prediction`, `export_to_postgres`) sont en `success`.
- **Validation :** dans l'interface Airflow, le graphe du run
  montre 6 taches vertes.
- **Risques :** une tache en echec bloque les suivantes
  (dependances sequentielles).
- **En cas d'echec :** lire les logs de la tache en echec dans
  l'interface Airflow (ou `docker compose logs airflow`),
  corriger, puis relancer le DAG.

## Etape 20 — Verifier les trois tables PostgreSQL

- **Terminal :** Git Bash.
- **Dossier :** `C:\Users\pc\smart-parking-v4`.
- **Commandes :**
  ```bash
  docker exec smart-parking-bigdata-postgres psql -U parkingadmin -d smart_parking -c "SELECT count(*) FROM parking_statistics;"
  docker exec smart-parking-bigdata-postgres psql -U parkingadmin -d smart_parking -c "SELECT count(*) FROM parking_hourly;"
  docker exec smart-parking-bigdata-postgres psql -U parkingadmin -d smart_parking -c "SELECT count(*) FROM parking_predictions;"
  docker exec smart-parking-bigdata-postgres psql -U parkingadmin -d smart_parking -c "SELECT zone, total_places, places_occupees, places_libres FROM parking_statistics ORDER BY zone;"
  ```
- **Resultat attendu :** les 3 tables sont non vides ; 4 zones ;
  25 places par zone ; 100 au total ; libres + occupees = total ;
  taux 0-100.
- **Validation :** les memes verifications sont faites par le
  Test 5 de `test-pipeline.sh` (etape 18).
- **Risques :** tables vides si le DAG n'a pas tourne (etape 19).
- **En cas d'echec :** verifier les logs des taches Spark dans
  Airflow, puis relancer le DAG.

## Etape 21 — Verifier les 96 predictions

- **Terminal :** Git Bash.
- **Dossier :** `C:\Users\pc\smart-parking-v4`.
- **Commandes :**
  ```bash
  docker exec smart-parking-bigdata-postgres psql -U parkingadmin -d smart_parking -c "SELECT batch_id, source_donnees, count(*) FROM parking_predictions GROUP BY batch_id, source_donnees ORDER BY max(timestamp) DESC LIMIT 3;"
  ```
- **Resultat attendu :** le dernier lot **complet** contient
  exactement 96 lignes (24 heures x 4 zones) ;
  `source_donnees` indique `pipeline` ou `synthetic`
  (jamais melange sans identification).
- **Validation :** le Test 7 de `test-pipeline.sh` verifie
  aussi l'horizon (min = prochaine heure entiere, max = min +
  23 h), l'unicite (zone, date), les bornes et la somme = 25.
- **Risques :** `source_donnees = synthetic` signifie que
  l'historique du pipeline etait insuffisant (moins de 14 jours
  ou couverture faible) — c'est un repli documente, pas une
  erreur, mais il faut le savoir avant la soutenance.
- **En cas d'echec :** verifier les logs de `parking_prediction`
  dans Airflow (raison du repli journalisee par zone).

## Etape 22 — Verifier le dashboard original adapte

- **Terminal :** navigateur (http://localhost:3000).
- **Dossier :** `C:\Users\pc\smart-parking-v4`.
- **Commandes (Git Bash, si le dashboard original a ete exporte
  a l'etape 8) :**
  ```bash
  ls grafana/dashboards/
  python3 scripts/fix-dashboard-uid.py grafana/dashboards/smart-parking.json
  docker compose restart grafana
  ```
- **Resultat attendu :** le dashboard `Smart Parking —
  Monitoring & Prediction` affiche 8 panels fonctionnels ;
  les 4 indicateurs principaux sont sur une seule ligne ;
  les donnees proviennent de la datasource
  `postgres-smart-parking` (utilisateur `grafana_reader`).
- **Validation :** chaque panel affiche des donnees (pas
  d'erreur de requete) ; le panel des predictions montre le
  dernier lot complet.
- **Risques :** si l'original n'a pas pu etre recupere,
  activer le modele de secours (voir
  `grafana/dashboards/README.md`) — et le dire explicitement
  pendant la soutenance (ce n'est pas l'original).
- **En cas d'echec :** verifier la sante de la datasource dans
  Grafana (Configuration > Data sources > postgres-smart-parking
  > Save & test), puis les requetes SQL des panels.

## Etape 23 — Tester l'installation isolee

- **Terminal :** Git Bash.
- **Dossier :** `C:\Users\pc\smart-parking-v4`.
- **Commandes :**
  ```bash
  bash scripts/test-isolated-install.sh
  ```
- **Resultat attendu :** projet de test unique
  (`parking-test-<horodatage>`), ports differents, images de
  test distinctes, 100 etats initiaux recus, 6 taches Airflow
  en succes, 3 tables, 96 predictions, 8 panels ; rapport
  `TEST_REPORT_ISOLE.md` produit.
- **Validation :** le rapport du test isole indique PASS pour
  chaque etape ; les 4 volumes historiques sont verifies
  intacts avant et apres le test.
- **Risques :** le nettoyage demande de taper exactement
  `DELETE_TEST` — ne jamais taper autre chose par habitude ;
  le script refuse toute suppression si une ressource
  historique est detectee.
- **En cas d'echec :** les logs sont conserves et le dossier de
  test **n'est pas supprime** : les diagnostiquer avant tout
  nettoyage manuel.

## Etape 24 — Verifier l'integrite de l'installation de reference

- **Terminal :** Git Bash.
- **Dossier :** `C:\Users\pc\smart-parking-v4`.
- **Commandes :**
  ```bash
  docker ps -a --filter "name=parking-" --format "{{.Names}} | {{.Status}}"
  docker volume ls --filter "name=smart-parking-bigdata"
  ```
- **Resultat attendu :** les 7 anciens conteneurs sont toujours
  presents (arretes, jamais supprimes ni recrees) ; les 4 volumes
  historiques sont toujours presents, avec leurs donnees intactes
  (comparer avec la sauvegarde de l'etape 5 si besoin).
- **Validation :** aucun conteneur `parking-*` n'a disparu ;
  aucun volume historique n'a ete supprime ou remplace.
- **Risques :** une commande `down -v` ou `volume prune`
  executee par erreur detruirait les donnees — ne jamais les
  executer.
- **En cas d'echec :** restaurer depuis la sauvegarde de
  l'etape 5 (voir `docs/BACKUP_RESTORE.md`, section 2).

## Etape 25 — Verifier les secrets

- **Terminal :** Git Bash.
- **Dossier :** `C:\Users\pc\smart-parking-v4`.
- **Commandes :**
  ```bash
  bash scripts/check-env.sh
  bash scripts/verify-no-secrets.sh
  git status --short 2>/dev/null || echo "pas de depot Git ici (normal avant publication)"
  ```
- **Resultat attendu :** `Configuration locale OK.` et
  `Verification secrets OK.` ; aucun `.env`, aucune sauvegarde,
  aucun `ROTATION-*.txt` dans l'index Git.
- **Validation :** le scanner n'est pas une garantie absolue
  (voir l'avertissement du script) : verifier aussi a la main
  que `.env` et `backups/` ne sont pas dans `git status`.
- **Risques :** publier un secret par erreur (voir etape 26).
- **En cas d'echec :** corriger les erreurs affichees avant
  toute publication.

## Etape 26 — Preparer la publication GitHub apres autorisation

- **Terminal :** Git Bash.
- **Dossier :** `C:\Users\pc\smart-parking-v4`.
- **Commandes :**
  ```bash
  bash scripts/publish-github.sh --check-only
  ```
  Puis, **uniquement apres autorisation explicite** :
  ```bash
  bash scripts/publish-github.sh
  ```
- **Resultat attendu :** `--check-only` : exit 0 (aucun commit
  ni push). En mode normal : verification des secrets, branche
  `finalisation-smart-parking` (si un depot distant existe),
  commit apres confirmation `[o/N]`, push uniquement apres
  avoir tape `PUSH` (jamais de force push).
- **Validation :** sur GitHub, verifier que `.env` est absent
  du depot et que l'historique existant est preserve.
- **Risques :** si un depot GitHub existe deja, le cloner
  d'abord (ne pas initialiser un nouveau depot incompatible).
- **En cas d'echec :** verifier les identifiants GitHub et
  l'URL du depot distant (`git remote -v`), puis relancer.
