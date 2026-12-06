# CHANGELOG — Smart Parking Big Data

## Version finale corrigee — 2026-12-03 (v4)

Version corrective apres audit independant de la V3 (voir
`docs/RAPPORT_V4.md` pour le detail et `docs/VALIDATION_V4.md`
pour le tableau de validation). Aucune nouvelle fonctionnalite :
fiabilite, securite des donnees existantes, coherence des scripts
et reproductibilite.

### Ajouts
- `scripts/kafka-migration-check.sh` : verification en lecture
  seule de la migration Kafka (montages, `cluster.id`, offsets,
  checkpoints) avec decision explicite.
- `tests/` : 50 tests unitaires (50/50 PASS) — validation des
  messages IoT, logique des statistiques horaires et du ML,
  UID Grafana, regles de publication, secrets/environnement,
  variables du test isole.
- `docs/RAPPORT_V4.md` et `docs/VALIDATION_V4.md` : rapport
  detaille des corrections et tableau de validation par correction.

### Corrections
- `backup.sh` : anciens conteneurs identifies par noms reels et
  montages ; donnees Kafka reellement sauvegardees ; coherence
  offsets/checkpoints ; SHA-256 corrige (rapport exclu du
  manifeste) ; sauvegarde a chaud refusee apres un arret en
  echec ; mot de passe Grafana hors des arguments (netrc) ;
  `.original.json` retire du dossier provisionne.
- `rotate-passwords.sh` : OLD_*/NEW_* distincts, rechargement
  des variables apres chaque mise a jour du `.env`, plus aucun
  secret en argument, validateur de mots de passe, fichier
  d'etat + procedure de recuperation, verifications TCP
  nouveau OK / ancien refuse ; procedure MinIO officielle
  (docs.min.io).
- Airflow : Dockerfile termine en `USER root`, entrypoint
  dynamique (GID du socket, verification `gosu airflow docker ps`),
  `timeout 1200` dans le DAG (pas de processus Spark orphelin).
- `test-isolated-install.sh` : `MINIO_ROOT_USER` genere, chemin
  Python Windows, liste explicite de copie, images de test
  distinctes, confirmation `DELETE_TEST`.
- `test-pipeline.sh` : test strict (evenements de test
  identifiables, etat avant/apres, dernier lot complet, health
  datasource Grafana, 8 panels, original vs modele).
- `parking_hourly.py` : serie horaire continue (cap 60 jours),
  `places_inconnues`, colonnes additives.
- `parking_prediction.py` : `batch_id` unique par run
  (`YYYYMMDDHHMMSS-<8 hex>`), criteres de qualite par zone,
  R2 indefini = None, premiere prediction = prochaine heure entiere.
- `export_to_postgres.py` : 3 stagings verifies d'abord, puis
  **une seule transaction** pour les 3 swaps, ROLLBACK explicite.
- Grafana : modele deplace vers `grafana/dashboards-modele/`
  (non surveille), UID de dashboard corrige
  (`smart-parking-modele`), panel 8 = dernier lot complet.
- `publish-github.sh` : regex corrigee (`.env.example` autorise),
  contenu stage / fichiers suivis / historique verifies, mode
  `--check-only`.
- `verify-no-secrets.sh` / `check-env.sh` : scan de l'index et de
  l'historique, anciens secrets, verification croisee
  `.env` / `.env.example`, exclusion de `tests/` de l'heuristique.
- `mqtt_to_kafka.py` : booleen JSON refuse pour `occupied`.

### Statut de validation
- Tests statiques : PASS (voir `docs/TEST_REPORT.md`).
- Tests unitaires : 50/50 PASS.
- Tests reels PostgreSQL 16 (grafana_reader, swap
  transactionnel) et Mosquitto + simulateur live : PASS.
- Tests MinIO : BLOCKED (binaires MinIO archives, 410 Gone).
- Tests Docker (build, pipeline, test isole) : NOT TESTED ici
  (Docker indisponible) — a executer sur la machine de
  demonstration avec les scripts fournis.

## Version finale — 2026-12-03 (v3)

Version finale corrigee apres audit complet (30 etapes).
Voir `docs/CHANGES.md` pour la liste detaillee des modifications.

### Ajouts
- Volume Kafka nomme (`kafka_data`) + procedure de migration non destructive.
- Healthchecks (Mosquitto, Kafka, PostgreSQL, Airflow, Grafana).
- Compte `grafana_reader` corrige (SQL valide, idempotent) + test TCP.
- Scripts `rotate-passwords.sh`, `load-env.py`, `fix-dashboard-uid.py` (corrige).
- Statistiques horaires avec report d'etat (carry-forward) + colonnes `places_connues`, `heure_complete`.
- Machine Learning hybride (donnees pipeline si suffisantes, sinon synthetique identifie) + metriques RMSE/MAE/R2 + `batch_id` / `source_donnees`.
- Export PostgreSQL transactionnel (staging + swap + reaplication des droits).
- Dashboard modele (`smart-parking.MODELE.json`, 8 panels) — secours nomme explicitement.
- Tests fonctionnels reels (`test-pipeline.sh`, 8 tests PASS/FAIL/SKIP) et test isole (`test-isolated-install.sh`).
- Documentation : `docs/BACKUP_RESTORE.md`, `docs/WINDOWS_INSTALLATION.md`, `docs/LOCAL_ACTIONS.md`, `docs/TEST_REPORT.md`, `docs/CHANGES.md`, `.gitattributes`, `requirements.txt` fige.

### Corrections
- `grafana-reader.sql` : substitution de variable psql dans un bloc DO (ne fonctionnait pas) remplacee par `format() %L + \gexec`.
- `SECURITY_ROTATION.md` : procedure MinIO corrigee (root != access keys).
- `docker-compose.yml` : secrets obligatoires (`${VAR:?}`), ports et noms de conteneurs parametrables, `GRAFANA_READER_PASSWORD` transmis a Grafana.
- `check-env.sh` / `verify-no-secrets.sh` : erreurs collectees, faux positif ROTATION corrige, index et historique Git verifies.
- `backup.sh` : pg_dump logique, arret propre, volumes exacts, SHA-256, dashboard par titre exact.
- `parking_hourly.py` : biais de representativite corrige (report d'etat).
- `parking_prediction.py` : 96 predictions garanties par lot, horizon glissant, metriques completes.
- `spark/Dockerfile` : `python3 -m pip`, verification du JAR SparkPi, `.dockerignore`.
- `airflow/Dockerfile` : entrypoint non-root avec acces au socket Docker (sans chmod 777).

### Statut de validation
- Tests statiques : PASS (voir `docs/TEST_REPORT.md`).
- Tests Docker (build, pipeline, test isole) : NOT TESTED ici (Docker indisponible) — a executer sur la machine de demonstration avec les scripts fournis.

## Version 2 — 2026-12-03 (v2)

Application du bilan PDF (15 taches) : rotation non destructive,
Dockerfile Spark (NumPy 1.24.4), Dockerfile Airflow (Docker CLI),
init `grafana_reader`, provisioning Grafana (UID stable),
scripts de test et de publication, README/ARCHITECTURE corriges
(hourly depuis Bronze, predictions synthetiques, port PostgreSQL
interne, 7+1 services, commandes Windows).

## Version 1 — 2026-12-03 (v1)

Version GitHub-ready initiale : `.gitignore` racine, `.env.example`
placeholders, `requirements.txt`, Dockerfile Spark, `minio-init`,
README, `docs/ARCHITECTURE.md`, provisioning Grafana,
`SECURITY_ROTATION.md` (procedure `down -v` — supersedee en v2/v3).
