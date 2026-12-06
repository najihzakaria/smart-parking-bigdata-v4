# Rapport de corrections V3 → V4 — Smart Parking Big Data

Date : 2026-12-03.
Base : `smart-parking-github-ready-v3.zip` (41 fichiers).
Resultat : `smart-parking-github-ready-v4.zip` (58 fichiers).

Ce rapport detaille chaque correction demandee par l'audit
independant de la V3. Le tableau de validation (correction /
fichier / anomalie / correction / test / resultat / statut /
intervention locale) est dans `docs/VALIDATION_V4.md`.
Les preuves de tests sont dans `docs/TEST_REPORT.md`.

Principe suivi : ne pas recommencer depuis zero, ne pas ajouter de
fonctionnalite inutile, conserver les ameliorations de la V3,
corriger reellement les fichiers concernes.

## Fichiers ajoutes, modifies, supprimes

- **Ajoutes (13)** : `scripts/kafka-migration-check.sh`,
  `grafana/dashboards-modele/smart-parking.MODELE.json`,
  `docs/RAPPORT_V4.md` (ce rapport), `docs/VALIDATION_V4.md`,
  `tests/` (9 fichiers : 7 tests + `README.md` + `__init__.py`).
- **Supprime (1)** : `grafana/dashboards/smart-parking.MODELE.json`
  (deplace vers `grafana/dashboards-modele/`, voir §11).
- **Modifies (32)** : `.env.example`, `.gitignore`,
  `CHANGELOG.md`, `README.md`, `SECURITY_ROTATION.md`,
  `airflow/Dockerfile`, `airflow/docker-entrypoint.sh`,
  `airflow/smart_parking_dag.py`, `docker-compose.yml`,
  `docs/ARCHITECTURE.md`, `docs/BACKUP_RESTORE.md`,
  `docs/CHANGES.md`, `docs/CHECKLIST_LIVRAISON.md`,
  `docs/LOCAL_ACTIONS.md`, `docs/TEST_REPORT.md`,
  `docs/WINDOWS_INSTALLATION.md`, `grafana/dashboards/README.md`,
  `grafana/provisioning/dashboards/dashboard.yaml`,
  `grafana/provisioning/datasources/postgres.yaml`,
  `init/postgres-init.sh`, `kafka/mqtt_to_kafka.py`,
  `scripts/apply-postgres-reader.sh`, `scripts/backup.sh`,
  `scripts/check-env.sh`, `scripts/publish-github.sh`,
  `scripts/rotate-passwords.sh`, `scripts/test-isolated-install.sh`,
  `scripts/test-pipeline.sh`, `scripts/verify-no-secrets.sh`,
  `spark/export_to_postgres.py`, `spark/parking_hourly.py`,
  `spark/parking_prediction.py`.
- **Inchanges (15)** : `scripts/load-env.py`,
  `scripts/fix-dashboard-uid.py`, `spark/kafka_to_bronze.py`,
  `spark/bronze_to_silver.py`, `spark/silver_to_gold.py`,
  `simulator/parking_simulator.py`, `mqtt/mosquitto.conf`,
  `init/minio-init.sh`, `init/grafana-reader.sql`,
  `requirements.txt`, `spark/Dockerfile`, `airflow/.dockerignore`,
  `spark/.dockerignore`, `airflow/.gitignore`,
  `.gitattributes` (voir §17).

Total : 60 fichiers dans l'arbre V4 (48 en V3 : 48 − 1 supprime
+ 13 ajoutes = 60). Diff calcule par SHA-256 contre le ZIP V3.

## §2 — Sauvegarde (CRITIQUE) : `scripts/backup.sh`

- Identification des anciens conteneurs par noms reels
  (`parking-<service>` et `<projet>-<service>`) et montages
  (`docker inspect`, JSON conserve dans `containers/`), etat
  initial enregistre dans `initial-states.txt`.
- Les 4 volumes historiques identifies precisement ; un volume
  historique absent = FAIL. `kafka_data` absent = attendu sur
  l'installation historique (informatif).
- Fonctionne sans `.env` (projet par defaut + avertissement) ;
  pg_dump, export dashboard et coherence checkpoints sont SKIP
  explicites sans identifiants (jamais de demarrage automatique).
- Aucun `docker compose up/down/stop` dans le code (verifie par grep).
  Arret uniquement via `docker stop -t 30` **verifie** (poll jusqu'a
  `exited`) ; redemarrage uniquement via `docker start` des services
  **initialement en cours**.
- **Correction supplementaire (trouvee pendant la verification) :**
  la V4 initiale sauvegardait le volume meme si l'arret avait
  echoue. Desormais, un arret en echec refuse la sauvegarde a chaud
  du volume concerne (tableau `ARRET_ECHOUE`, FAIL enregistre).
- pg_dump uniquement si PostgreSQL tourne, sinon SKIP.
- Donnees Kafka **reellement** sauvegardees : chaque volume nomme
  ou anonyme monte sur le repertoire de donnees (lu dans
  `KAFKA_LOG_DIRS`, sinon `/tmp/kraft-combined-logs`), montage bind
  depuis la source hote, sinon `docker cp` depuis le stockage du
  conteneur (fonctionne sur conteneur arrete) ; `meta.properties`
  (dont `cluster.id`) conserve separement ; offsets du topic
  `places` releves si Kafka tourne.
- Coherence offsets Kafka / checkpoints Spark : comparaison
  partition par partition, verdict OK / INCOHERENCE / NON VERIFIABLE
  (INCOHERENCE = FAIL, jamais silencieux).
- Integrite : `tar -tzf` apres chaque archive ; manifeste SHA-256
  calcule **apres** le rapport final complet, couvrant les fichiers
  de donnees **sauf** `BACKUP_REPORT.md` (exclu explicitement,
  documente) et sauf lui-meme ; verification avec
  `cd $OUT && sha256sum -c SHA256SUMS.txt` (chemins relatifs).
- Verdict strict : COMPLETE uniquement si FAIL=0 **et** SKIP=0,
  sinon `SAUVEGARDE INCOMPLETE` + liste exacte des elements
  manquants, exit 1.
- Git Bash : `MSYS_NO_PATHCONV=1` + helper `win_path()`
  (`cygpath -w`, sinon `pwd -W`, sinon `$PWD`).
- **Correction supplementaire :** le mot de passe Grafana transitait
  en argument de `curl` (visible via `ps`) : il passe desormais par
  un fichier netrc temporaire (chmod 600, supprime apres usage).
- **Correction supplementaire :** `fix-dashboard-uid.py` laissait
  un `.original.json` dans le dossier provisionne (doublon de
  dashboard) : supprime apres la correction, l'original reste dans
  le dossier de sauvegarde.
- Nouveau : `scripts/kafka-migration-check.sh` (lecture seule,
  aucun stop/start) — inspecte les conteneurs Kafka, identifie le
  repertoire de stockage reel, lit `meta.properties`/`cluster.id`,
  releve les offsets et les checkpoints, et rend une decision
  explicite : MIGRATION POSSIBLE / DONNEES PERDUES / INCOHERENCE /
  NON VERIFIABLE, avec la procedure a suivre. Aucune suppression ou
  reinitialisation de checkpoint sans autorisation de l'utilisateur.
- `docs/BACKUP_RESTORE.md` reecrit pour correspondre exactement au
  nouveau script (restauration, migration Kafka, reprise en cas
  d'incompatibilite, test de restauration sur ressources isolees).

Consequence honnete : sur l'installation historique entierement
arretee, la sauvegarde des volumes reussit mais le verdict sera
INCOMPLETE (pg_dump, export dashboard, coherence impossibles sans
demarrer les services) — le rapport indique exactement comment
completer.

## §3 — Rotation des identifiants (CRITIQUE)

- `scripts/rotate-passwords.sh` reecrit : variables OLD_*/NEW_*
  distinctes (unset apres usage), `reload_env()` apres chaque
  modification du `.env`, aucun mot de passe affiche.
- Plus aucun secret en argument de commande : SQL genere par Python
  (echappement `' -> ''`) et pipe via stdin vers
  `docker exec -i ... psql` ; `grafana_reader` via la variable
  d'environnement deja presente **dans** le conteneur PostgreSQL ;
  API Grafana via Python `urllib` + `json.dumps` (encodage JSON
  correct, caracteres speciaux geres) ; verifications TCP via
  `PGPASSWORD` en variable d'environnement du conteneur ephemere.
- Validateur de mots de passe (teste sur 9 cas) : min 12 caracteres,
  refuse `$ \` " ' ` espace/tab/retour ligne ; base64 `+ / =` accepte.
- Echec = arret immediat (`step_fail`, exit 1). Fichier d'etat
  `backups/rotation-state-<date>.txt` (FAIT / ECHOUE / NON FAIT par
  etape + section RECUPERATION), sauvegarde de l'ancien `.env`
  (chmod 600, conservee en cas d'echec).
- Verifications bloquantes : PostgreSQL en base + TCP nouveau OK /
  ancien refuse (un ancien mot de passe qui fonctionne encore =
  FAIL) ; `grafana_reader` lecture TCP + SELECT=t/INSERT=f ;
  MinIO : acces aux 3 buckets avec le nouveau, refuse avec
  l'ancien ; Grafana : nouveau admin OK / ancien refuse (401/403),
  health de la datasource (`/api/datasources/uid/.../health`),
  conteneur Grafana recree apres changement de `grafana_reader`.
- Message final `ROTATION TERMINEE AVEC SUCCES` uniquement apres
  `check-env.sh` + `test-pipeline.sh`, sinon `ROTATION INCOMPLETE`.
- **MinIO (documentation officielle verifiee : docs.min.io,
  « Root Access Settings / Rotate root credentials ») :** on garde
  `MINIO_ROOT_USER`, on ne tourne que `MINIO_ROOT_PASSWORD`,
  nouvelle valeur dans le `.env`, recreation controlee
  (`docker compose up -d --force-recreate minio spark`, volume
  conserve). La methode console n'est plus presentee comme valide
  (mentionnee uniquement comme « non verifiee, non recommandee »).
  Root / comptes utilisateurs / access keys distingues. Suppression
  du volume jamais presentee comme solution.
- `scripts/apply-postgres-reader.sh` : memes regles (pas de secret
  en argv, expansion in-conteneur, recreation de postgres avant
  application pour actualiser sa variable d'environnement, attente
  `pg_isready`), tests TCP sur les 3 tables, droits
  SELECT/INSERT/UPDATE/DELETE = t/f/f/f, idempotent.
  (Correction d'un bug trouve pendant les tests : `to_regclass()`
  retournait un OID compare a tort au nom de table — remplace par
  `EXISTS (… information_schema.tables …)`.)
- `init/grafana-reader.sql` inchange (aucun probleme reel identifie ;
  execution reelle sur PostgreSQL 16 local : voir §10).
- `SECURITY_ROTATION.md` reecrit pour correspondre exactement au
  nouveau script, avec la procedure de recuperation en cas de
  rotation partielle.

## §4 — Demarrage Airflow (CRITIQUE)

- `airflow/Dockerfile` se termine desormais en `USER root` (avec
  commentaire : root n'est necessaire que pour la configuration du
  socket ; ne jamais remettre `USER airflow` en fin de fichier).
- `airflow/docker-entrypoint.sh` : lecture dynamique du GID du
  socket, creation du groupe si absent (nom unique
  `dockersock<GID>`), `usermod -aG` sans `|| true`, verification
  reelle `gosu airflow docker ps`, puis
  `exec gosu airflow /entrypoint "$@"` (entrypoint officiel et
  initialisation preserves). Jamais `chmod 777`, socket jamais
  accessible a tous.
- `docker-compose.yml` : aucun `user:` fixe pour airflow.
- DAG : `timeout 1200` autour de spark-submit **dans** le conteneur
  Spark (evite les processus orphelins ; correspond a
  `execution_timeout` 20 min) ; `SPARK_CONTAINER` verifie au
  chargement du DAG (`ValueError` si vide).
- Documentation des permissions du volume Airflow existant
  (verification `ls -ld /opt/airflow`, correction manuelle unique
  `chown -R airflow`, jamais automatique).

## §5 — Test d'installation isolee (CRITIQUE)

- `.env` genere avec **toutes** les variables obligatoires,
  `MINIO_ROOT_USER=parkingadmin` inclus, 4 mots de passe de
  24 caracteres, forts et distincts (assert dans le script).
- Detection OS : `.venv-test/Scripts/python.exe` sous Windows
  (Git Bash), `.venv-test/bin/python` sinon (variable `PYBIN`).
- Copie par **liste explicite** de 17 entrees autorisees ;
  verification qu'aucun fichier sensible n'a ete copie
  (`.env`, `backups/`, `ROTATION-*.txt`, `rotation-state-*.txt`,
  `.venv/`, `.git/`, cles).
- Images de test distinctes (`parking-spark:test-<horodatage>`,
  `parking-airflow:test-<horodatage>`) via `SPARK_IMAGE` /
  `AIRFLOW_IMAGE` dans `docker-compose.yml`
  (`${SPARK_IMAGE:-parking-spark:local}`) : les images de
  reference ne sont plus ecrasees.
- Build ou demarrage obligatoire en echec = arret immediat
  (`set -euo pipefail` + `pipefail`) ; les seuls `|| true`
  restants sont documentes (compteurs, logs d'echec, `kill`/`wait`).
- Attente de disponibilite reelle (healthchecks + `minio-init`
  code 0) ; reception complete des 100 etats initiaux verifiee
  deux fois (messages transmis >= 120 **et** offsets Kafka >= 120).
- Nettoyage strict : ressources exactes affichees, verification
  du label `com.docker.compose.project == <projet de test>`,
  refus si un nom contient `smart-parking-bigdata` ou un label
  differe, confirmation en tapant exactement `DELETE_TEST`
  (aucune reponse par defaut positive), volumes de reference
  jamais supprimes ; integrite des 4 volumes historiques verifiee
  avant et apres le test.
- En cas d'echec : logs conserves (`bridge.log`, sortie
  `test-pipeline.sh`, `docker compose logs`), dossier de test
  **non supprime**.

## §6 — Tests automatises du pipeline (IMPORTANT)

`scripts/test-pipeline.sh` reecrit en test fonctionnel strict
(statuts PASS / FAIL / SKIP / BLOCKED, recapitulatif final,
exit 1 si un FAIL ou si un SKIP/BLOCKED obligatoire ; message
final explicite « Le pipeline n'est PAS entièrement validé »
quand une verification obligatoire n'a pas ete executee) :

- Infra : 7 services permanents en cours + health (healthy la
  ou un healthcheck existe, SKIP sinon) ; `minio-init` verifie
  par `docker inspect` ExitCode **exactement 0**.
- Kafka/ingestion : 3 evenements de test identifiables
  (`event_id` test-\<run_id\>-\<n\>, place P001) publies **avant**
  le DAG, offsets avant/apres via GetOffsetShell, FAIL si les
  offsets ne progressent pas ; 100 etats initiaux verifies
  (total_places = 100 dans `parking_statistics`).
- MinIO **apres** le DAG : buckets, donnees Bronze, checkpoints,
  tables Hudi Silver/Gold, presence des 3 event_id de test dans
  Bronze.
- Airflow : run identifiable unique (`run_id` test-\<horodatage\>),
  attente max 30 min, statut final, les 6 taches individuellement
  pour **ce** run_id.
- PostgreSQL : etat capture **avant** le run (max(timestamp) des
  3 tables + dernier lot complet) et actualisation verifiee apres
  ; 4 zones, 25 places/zone, 100 au total, sommes, taux 0-100,
  droits `grafana_reader` en TCP.
- Predictions : lot du **nouveau** run (dernier lot complet,
  different de celui d'avant si un batch existait) ; exactement
  96 ; 24 dates/zone ; bornes exactes de l'horizon (min =
  prochaine heure entiere apres le debut du run, max = min + 23 h,
  ecart verifie = 23 h) ; unicite (zone, date) ; bornes des
  valeurs ; libres+occupees=25.
- Grafana : `api/health`, sante effective de la datasource via
  endpoint health admin (SKIP avec raison si indisponible —
  jamais PASS), execution reelle d'une requete SQL via
  `/api/ds/query`, dashboard recupere via API avec comptage des
  panels et distinction original (titre exact) vs modele (titre
  contenant « (modèle) »).

## §7 — Statistiques horaires (IMPORTANT)

`spark/parking_hourly.py` reecrit :

- Serie horaire **continue** de min_heure a max_heure, bornee
  aux **60 derniers jours** (cap documente comme protection
  contre l'explosion du nombre de lignes, journalise quand il
  s'applique) ; heures sans evenement incluses par report du
  dernier etat connu.
- Jamais d'etat invente avant la premiere observation ; grille
  arretee a max_heure (pas d'etat futur dans une heure passee).
- Distinction : observees (`total_places_observees`), connues
  (`places_connues`), inconnues (`places_inconnues` = 25 −
  places_connues) ; `couverture_pct` conserve ; `heure_complete`.
- UTC partout ; colonnes additives avec migration non destructive
  documentee en en-tete + option Hudi
  `schema.evolution.enable=true` ; verifications de coherence
  conservees (taux 0-100, sommes, connues+inconnues=25) avec
  avertissement couverture < 80 %.

## §8 — Machine Learning hybride (IMPORTANT)

`spark/parking_prediction.py` reecrit (strategie hybride V3
conservee) :

- `batch_id` unique `YYYYMMDDHHMMSS-<8 hex>` via
  `secrets.token_hex(4)`, ou `PREDICTION_BATCH_ID` si definie
  (retry idempotent) ; `prediction_id` = zone_date_batch_id ;
  cle Hudi = prediction_id ; politique de conservation (tous les
  lots conserves, Grafana = dernier lot complet) et migration
  documentees (lignes V3 consultables par batch_id, jamais
  ecrasees).
- Qualite **par zone** : exclusion des heures incompletes et des
  lignes couverture < 80 % ; chaque zone doit avoir >= 336 heures
  distinctes retenues et >= 80 % de ses lignes avec couverture
  >= 80 %, sinon repli synthetique avec raison journalisee par
  zone ; avertissement si trou > 24 h ; train et test >= 50 lignes
  chacun sinon repli synthetique.
- R² : `r2=None` + journal « R2 non defini » si variance nulle ou
  NaN — jamais de NaN affiche.
- RMSE, MAE, reference simple, seed 42, horizon glissant 24 h,
  96 predictions/lot avec verifications conservees.
- **Correction supplementaire :** la premiere prediction etait
  `maintenant + 1 h` (qui gardait les minutes/secondes du
  lancement) ; corrigee en « prochaine heure entiere »,
  coherente avec `test-pipeline.sh`.

## §9 — Export transactionnel PostgreSQL (IMPORTANT)

`spark/export_to_postgres.py` reecrit :

- Les **3 stagings ecrits d'abord**, chacun verifie **avant**
  publication (nombre de lignes == lignes Gold lues, colonnes
  attendues presentes, types verifies via `information_schema`
  et journalises, absence de colonnes `_hoodie_`).
- Puis **une seule transaction** echangeant les 3 tables (DROP
  ancienne + RENAME staging + GRANT SELECT grafana_reader +
  REVOKE droits d'ecriture, par table) via
  `setAutoCommit(False)` / `commit()` / `rollback()` explicite ;
  en cas d'echec du swap, verification que les anciennes tables
  existent toujours, puis exit 1.
- Staging jamais supprime avant validation de son remplacement
  (DROP dans la transaction, apres verification) ; nom de staging
  unique par run via `EXPORT_RUN_ID` (sanitise, injection
  neutralisee) sinon horodatage minute, avec DROP prealable du
  staging du meme run pour retry idempotent.
- En-tete documentant la limite de coherence restante (le swap
  unique reduit la fenetre d'incoherence a une transaction ; un
  refresh Grafana a cheval sur le commit peut encore melanger
  ancien/nouveau entre panels ; test reel toujours necessaire) et
  `max_active_runs=1`.
- **Verification reelle (PostgreSQL 16 local) :** swap en une
  transaction PASS, droits conserves apres le swap PASS, echec
  simule pendant le swap (ancienne table conservee) PASS
  (voir `docs/TEST_REPORT.md` §2.2).

## §10 — PostgreSQL et grafana_reader (IMPORTANT)

- `init/grafana-reader.sql` inchange : aucun probleme reel
  identifie (SQL valide par parseur en V3).
- **Execution reelle sur PostgreSQL 16 local (nouveau en V4) :**
  creation du role PASS, idempotence (2e execution) PASS,
  authentification TCP PASS, mot de passe refuse PASS, mot de
  passe avec caracteres speciaux (`Spe'c"ial$Pass123`) PASS,
  INSERT refuse PASS, attributs du role (super/createdb/
  createrole/inherit = f) PASS, droits SELECT=t / INSERT-UPDATE-
  DELETE=f sur les 3 tables PASS, default privileges (table
  future) PASS.
- **Decouverte par le test reel :** la premiere execution a
  echoue (`permission denied to create role`) parce que le
  `parkingadmin` du test avait ete cree sans CREATEROLE. Dans le
  projet, `parkingadmin` est le `POSTGRES_USER` de l'image Docker
  officielle (superuser) : la creation fonctionne. Documente dans
  `SECURITY_ROTATION.md`.
- `init/postgres-init.sh` : commentaire uniquement (le
  `-v reader_pwd="$GRAFANA_READER_PASSWORD"` s'y expanse deja
  **dans** le conteneur, pas en argv hote).

## §11 — Grafana (IMPORTANT)

- Modele **deplace** de `grafana/dashboards/` vers
  `grafana/dashboards-modele/` (repertoire non surveille par le
  provisioning, dont le path reste `/etc/grafana/dashboards`) ;
  ancien fichier supprime. Activation explicite documentee dans
  `grafana/dashboards/README.md` (copie **uniquement si**
  `smart-parking.json` absent, puis `fix-dashboard-uid.py`,
  jamais d'ecrasement de l'original).
- **Correction :** la V3 mettait par erreur l'UID de la datasource
  (`postgres-smart-parking`) comme UID de dashboard : corrige
  (`smart-parking-modele`).
- Panel 8 : requete « dernier lot **complet** »
  (`HAVING COUNT(*)=96 ORDER BY MAX(timestamp) DESC LIMIT 1`) ;
  panel 7 : evolution horaire avec `couverture_pct >= 80` ;
  8 panels, 4 indicateurs sur une seule ligne, conserves.
- `postgres.yaml` : UID et grafana_reader conserves, commentaire
  ajoute sur les caracteres speciaux (`$` a eviter — voir
  check-env). `dashboard.yaml` : `disableDeletion: false`
  conserve et commente comme volontaire.
- `grafana/dashboards/README.md` reecrit : procedure locale
  **non destructive** de recuperation du dashboard original
  (`docker start parking-grafana` seul, export via API, original
  conserve, copie adaptee au provisioning V4, verification
  8 panels + SQL, jamais de modification des sources internes
  Grafana), avec la mention explicite que **l'original n'a pas
  ete recupere ici**.
- `scripts/fix-dashboard-uid.py` inchange (son chemin par defaut
  cible toujours l'original, ce qui est correct).

## §12 — Publication GitHub (CRITIQUE)

- Regex fautive corrigee : fonction `est_interdit()` — `.env`
  exact (ancre `$`), `.env.*` sauf `.env.example`, `backups/`,
  `ROTATION-*.txt`, `rotation-state-*.txt`, `*.pem`/`*.key`/`*.p12`
  interdits ; `.env.example` et `SECURITY_ROTATION.md`
  explicitement autorises.
- Verification du contenu stage (`git show :<fichier>` contre
  les secrets du `.env` local, sans jamais afficher les valeurs)
  **et** des fichiers deja suivis (`git ls-files`) **et** de
  l'historique (signalement si `.env` y apparait, sans rien
  reecrire).
- Erreurs de commit jamais masquees, jamais de force push, URL et
  branche distante verifiees, historique preserve, confirmation
  en tapant `PUSH`.
- Mode `--check-only` ajoute (verifications uniquement, sans
  commit ni push, exit 0/1).
- **Corrections supplementaires (trouvees par les tests) :**
  `--check-only` exigeait a tort un `.env` local via
  `check-env.sh` (corrige : check-env uniquement en mode normal) ;
  le controle de contenu stage signalait a tort les scripts
  d'outillage (qui definissent eux-memes les motifs detectes) et
  les fixtures de `tests/` (corrige : exclus de l'heuristique).

## §13 — Verification des secrets et de l'environnement

- `verify-no-secrets.sh` : scan du contenu stage, des fichiers
  suivis (dont `rotation-state-*.txt`), de l'historique ; anciens
  secrets depuis `ROTATION-*.txt` **et** `rotation-state-*.txt` ;
  recherche heuristique de mots de passe codes en dur dans les
  `.py` (motif `password|passwd|secret|api_key|token suivi d une valeur litterale`,
  lignes `os.environ` exclues — testee d'abord sur le projet :
  zero faux positif) ; avertissement explicite : le scanner
  **n'est PAS une garantie absolue** d'absence de fuite.
  **Correction :** le dossier `tests/` est exclu de l'heuristique
  (ses fixtures contiennent volontairement des chaines factices).
- `check-env.sh` : chaque variable `*PASSWORD*` du `.env` doit
  exister comme placeholder dans `.env.example` ; detection CRLF
  et cles en double dans `.env`/`.env.example` ; verification que
  `SPARK_IMAGE`/`AIRFLOW_IMAGE`, si definies, sont non vides.
  Placeholders, unicite, caracteres speciaux (avertissement sans
  affichage de valeur) conserves.
- `.env.example` : `SPARK_IMAGE` / `AIRFLOW_IMAGE` ajoutes en
  optionnels commentes. `.gitignore` : `rotation-state-*.txt`
  ajoute (`*.log` y etait deja).

## §14 — Migration Kafka et checkpoints Spark

- Nouveau script `scripts/kafka-migration-check.sh` (voir §2) :
  lecture seule, decision explicite, procedure par cas.
- `docs/BACKUP_RESTORE.md` : migration complete (sauvegarde
  reelle + `kafka-migration-check.sh` + copie vers `kafka_data`
  avec conservation du `cluster.id` + verification), procedure
  de reprise en cas d'incompatibilite (options A `earliest` /
  B topic vide, sans suppression sans autorisation).
- Toute decision impliquant la suppression ou la reinitialisation
  de donnees necessite l'autorisation de l'utilisateur
  (documente dans les scripts et les guides).

## §15 — Dockerfiles et compatibilite Windows

- Dockerfiles Spark et Airflow **non reecrits inutilement**
  (seule la fin du Dockerfile Airflow change : `USER root`,
  voir §4).
- Compatibilite NumPy/Python : `numpy==1.24.4` avec Python 3.11
  de l'image `apache/spark:3.5.3-python3`, verifiee par un
  import dans le Dockerfile (documentee dans
  `docs/ARCHITECTURE.md`).
- Chemin du JAR SparkPi verifie dans le Dockerfile (et erreur
  non masquee si absent — le build echoue visiblement).
- `.dockerignore` Spark/Airflow conserves ; fins de ligne LF
  verifiees (aucun fichier CRLF) ; encodage UTF-8.
- Chemins Git Bash : `MSYS_NO_PATHCONV=1` + helper `win_path()`
  dans `backup.sh` ; interpreteur Python Windows
  (`.venv-test/Scripts/python.exe`) dans le test isole.
- Prerequis reels en memoire et espace disque documentes dans
  `docs/WINDOWS_INSTALLATION.md` (>= 4 Go de RAM pour Docker
  Desktop, ~10 Go de disque pour images + volumes).

## §16 — Guide de recuperation locale

`docs/LOCAL_ACTIONS.md` reecrit selon l'ordre obligatoire en
26 etapes (verification du ZIP V4, dossier separe, identification
des anciens conteneurs, montages, sauvegarde sans `.env`,
sauvegarde Kafka, verification des sauvegardes, recuperation du
dashboard, recuperation/recreation des identifiants, preparation
du `.env` compatible, migration, rotation, `grafana_reader`,
build des images, demarrage controle, verification, simulateur
et passerelle, pipeline, 6 taches Airflow, 3 tables, 96
predictions, dashboard original adapte, test isole, integrite
de l'installation de reference, secrets, publication GitHub
apres autorisation). Chaque etape precise : terminal, dossier,
commandes exactes, resultat attendu, methode de validation,
risques, procedure en cas d'echec. Points d'arret obligatoires
apres la sauvegarde, la rotation et la migration. L'ancien
dossier n'est jamais remplace avant la validation des sauvegardes.

## §17 — Documentation actualisee

- `README.md` : batch_id unique, serie horaire continue, export
  transactionnel unique, modele deplace, entree Airflow root,
  tags d'images, dossier `tests/`, limites honnetes.
- `CHANGELOG.md` : entree v4.
- `docs/ARCHITECTURE.md` : serie continue, batch unique, swap
  unique, modele deplace, entree Airflow, volume Kafka +
  migration.
- `docs/WINDOWS_INSTALLATION.md` : MinIO (methode officielle),
  verification Airflow, tags d'images, `MSYS_NO_PATHCONV`,
  prerequis memoire/disque, tests unitaires.
- `docs/CHECKLIST_LIVRAISON.md` : etat V4 (corrige / teste /
  reste a tester / intervention locale).
- `docs/CHANGES.md` : section V4 ajoutee (tableau des
  modifications V3 → V4).
- `docs/TEST_REPORT.md` : reecrit avec les preuves reelles V4.

## §18 — Tests obligatoires avant livraison

- Statiques : Python (tous les fichiers + blocs embarques),
  shell, YAML, JSON, references entre fichiers, variables
  d'environnement, secrets, contenu du ZIP — tous PASS
  (voir `docs/TEST_REPORT.md` §1).
- Unitaires : 50 tests dans `tests/`, 50 PASS (voir
  `docs/TEST_REPORT.md` §2.5) — validation des places, messages
  invalides, heures sans evenements, places jamais observees,
  heures incompletes, qualite ML, unicite des lots, retries,
  bornes, 96 predictions, UID Grafana, fichiers sensibles,
  `.env.example`, variables du test isole, codes de sortie.
- Fonctionnels reels : PostgreSQL 16 (grafana_reader, swap
  transactionnel), Mosquitto + simulateur live, passerelle
  (Kafka indisponible), MinIO BLOCKED (binaires archives).
- Docker : NOT TESTED (indisponible ici) — aucune invention de
  resultats.

## Problemes non resolus (liste honnete)

1. Aucun test Docker n'a pu etre execute ici (images, demarrage,
   pipeline, sauvegarde, test isole, push) — a faire sur la
   machine Windows de l'utilisateur.
2. Le dashboard Grafana original n'a pas ete recupere (volume
   inaccessible ici) — procedure preparee dans
   `grafana/dashboards/README.md` et `docs/LOCAL_ACTIONS.md`.
3. Les tests MinIO sont BLOCKED (binaires MinIO archives par
   MinIO, 410 Gone sur `dl.min.io`) — a faire via l'image
   Chainguard dans Docker Desktop.
4. L'execution Spark reelle (jobs hourly / prediction / export
   avec Hudi) n'a pas ete faite ici — tests de reference et de
   structure uniquement.
5. L'option Hudi `schema.evolution.enable=true` n'a pas ete
   verifiee par execution.
6. La disponibilite de `timeout` (coreutils) dans l'image Spark
   est supposee (echec visible code 127 si absent).
7. Les anciens conteneurs/volumes, les identifiants locaux et le
   depot GitHub sont inaccessibles ici : sauvegarde, rotation,
   migration et push restent a effectuer sur place.
