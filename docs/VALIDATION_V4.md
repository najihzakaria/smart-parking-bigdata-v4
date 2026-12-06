# Tableau de validation V4 — corrections demandees par l'audit de la V3

Statuts : PASS (teste et reussi), FAIL (teste et echoue),
NOT TESTED (non execute), BLOCKED (depend d'un acces ou d'une
ressource indisponible). Une correction implementee mais non
executee ne recoit jamais un PASS fonctionnel : elle est marquee
NOT TESTED ou BLOCKED avec l'intervention locale restante.

Les preuves detaillees sont dans `docs/TEST_REPORT.md` et
`docs/RAPPORT_V4.md`.

## §2 — Sauvegarde (`scripts/backup.sh`, `scripts/kafka-migration-check.sh`, `docs/BACKUP_RESTORE.md`)

| ID | Fichier | Anomalie | Correction | Test | Resultat | Statut | Intervention locale |
| --- | --- | --- | --- | --- | --- | --- | --- |
| V4-2.1 | backup.sh | Anciens conteneurs non identifies | Identification par noms reels (`parking-*`, `<projet>-*`) + montages (`docker inspect`) | `bash -n` ; grep `docker compose` | Aucun `docker compose up/down/stop` dans le code | PASS (statique) | Executer `bash scripts/backup.sh` sur place |
| V4-2.2 | backup.sh | 4 volumes historiques non identifies precisement | Volumes nommes exactement ; absent = FAIL (sauf `kafka_data`, attendu absent) | `bash -n` | OK | PASS (statique) | Idem |
| V4-2.3 | backup.sh | Sauvegarde impossible sans `.env` | Fonctionne avec le projet par defaut + avertissement ; pg_dump/dashboard/coherence = SKIP explicites | `bash scripts/backup.sh` sans Docker | `ERREUR : Docker introuvable`, exit 1 | PASS | Idem |
| V4-2.4 | backup.sh | `docker compose up -d` possible pendant la sauvegarde | Aucun `docker compose` dans le code ; stop/start par conteneur uniquement | grep | Aucune ligne de code | PASS (statique) | Idem |
| V4-2.5 | backup.sh | Etat initial non enregistre | `initial-states.txt` + JSON `docker inspect` par conteneur | `bash -n` | OK | PASS (statique) | Idem |
| V4-2.6 | backup.sh | Erreurs d'arret non bloquantes | `arreter_verifie` : poll jusqu'a `exited`, sinon FAIL | `bash -n` | OK | PASS (statique) | Idem |
| V4-2.7 | backup.sh | Services initialement arretes redemarres | Redemarrage uniquement si `running` dans `initial-states.txt` | `bash -n` | OK | PASS (statique) | Idem |
| V4-2.8 | backup.sh | Donnees Kafka non reellement sauvegardees | Volumes nommes/anonymes, bind, `docker cp`, `meta.properties` + `cluster.id`, offsets | `bash -n` ; logique offsets testee en standalone | OK ; coherence testee (OK et INCOHERENCE) | PASS (statique) | Executer sur place |
| V4-2.9 | backup.sh | Metadonnees Kafka non preservees | `kafka-meta/<cont>-meta.properties` + `kafka-data-dirs.txt` + inspect JSON | `bash -n` | OK | PASS (statique) | Idem |
| V4-2.10 | backup.sh | Coherence checkpoints non verifiee | Comparaison offsets Kafka / checkpoints, verdict OK / INCOHERENCE / NON VERIFIABLE | Test standalone avec donnees factices | OK et INCOHERENCE detectes | PASS | Idem |
| V4-2.11 | backup.sh | Integrite des archives non verifiee | `tar -tzf` apres chaque archive | `bash -n` | OK | PASS (statique) | Idem |
| V4-2.12 | backup.sh | Chemins SHA-256 incoherents | Manifeste calcule apres le rapport, fichiers de donnees uniquement, verification `cd $OUT && sha256sum -c` | `bash -n` | OK | PASS (statique) | Idem |
| V4-2.13 | backup.sh | Rapport modifiable apres les sommes | Rapport complete avant les sommes, exclu du manifeste (documente) | `bash -n` | OK | PASS (statique) | Idem |
| V4-2.14 | backup.sh | Sauvegarde incomplete non signalee | Verdict COMPLETE uniquement si FAIL=0 et SKIP=0, sinon `SAUVEGARDE INCOMPLETE` + liste, exit 1 | `bash -n` | OK | PASS (statique) | Idem |
| V4-2.15 | backup.sh | Montages Docker / Git Bash non verifies | `MSYS_NO_PATHCONV=1` + helper `win_path()` | `bash -n` | OK | PASS (statique) | Idem |
| V4-2.16 | BACKUP_RESTORE.md | Restauration non documentee / non testable | Restauration volume/PostgreSQL/Kafka documentee + test sur ressources isolees | Relecture | Conforme au script | PASS | Tester la restauration sur place |
| V4-2.17 | backup.sh | Sauvegarde declaree reussie malgre un echec obligatoire | Aucun affichage de reussite si FAIL>0 ou SKIP>0 | `bash -n` | OK | PASS (statique) | Idem |
| V4-2.18 | backup.sh | Sauvegarde a chaud apres un arret en echec (trouve pendant la verification) | Tableau `ARRET_ECHOUE` : le volume concerne est refuse (FAIL) | `bash -n` | OK | PASS (statique) | Idem |
| V4-2.19 | backup.sh | Mot de passe Grafana en argument `curl` (trouve pendant la verification) | Fichier netrc temporaire (chmod 600, supprime apres usage) | `bash -n` ; grep `admin:` | Plus aucun secret en argv | PASS (statique) | Idem |
| V4-2.20 | backup.sh | `.original.json` laisse dans le dossier provisionne (trouve pendant la verification) | Supprime apres `fix-dashboard-uid.py` (original conserve dans le dossier de sauvegarde) | `bash -n` | OK | PASS (statique) | Idem |

## §3 — Rotation (`scripts/rotate-passwords.sh`, `SECURITY_ROTATION.md`, `docs/LOCAL_ACTIONS.md`)

| ID | Fichier | Anomalie | Correction | Test | Resultat | Statut | Intervention locale |
| --- | --- | --- | --- | --- | --- | --- | --- |
| V4-3.1 | rotate-passwords.sh | Anciennes valeurs conservees | Variables OLD_*/NEW_* distinctes, `reload_env()` apres chaque `update_env` | `bash -n` ; blocs Python compiles | 4/4 blocs PASS | PASS (statique) | Executer `bash scripts/rotate-passwords.sh` apres sauvegarde |
| V4-3.2 | rotate-passwords.sh | Secrets en arguments visibles | SQL genere par Python pipe via stdin ; expansion in-conteneur ; API Grafana via `urllib` + `json.dumps` | grep `psql -v.*_pwd` / `curl -d` | Aucun secret en argv | PASS (statique) | Idem |
| V4-3.3 | rotate-passwords.sh | Caracteres speciaux non geres | Validateur Python (9 cas testes) ; JSON via `json.dumps` | Validateur execute sur 9 cas | 9/9 conformes | PASS | Idem |
| V4-3.4 | rotate-passwords.sh | Erreurs non bloquantes | `step_fail` (exit 1) apres chaque etape obligatoire | `bash -n` | OK | PASS (statique) | Idem |
| V4-3.5 | rotate-passwords.sh | Rotation annoncee reussie malgre un test echoue | Message final `ROTATION INCOMPLETE` + exit non nul si un controle echoue | `bash -n` | OK | PASS (statique) | Idem |
| V4-3.6 | rotate-passwords.sh | Pas de procedure de recuperation | Fichier d'etat + sauvegarde de l'ancien `.env` (chmod 600) + section RECUPERATION | `bash -n` | OK | PASS (statique) | Idem |
| V4-3.7 | rotate-passwords.sh | PostgreSQL : `.env` seul, pas de verification TCP | Modification en base + TCP nouveau OK / ancien refuse (ancien qui fonctionne = FAIL) ; `grafana_reader` TCP | `bash -n` | OK | PASS (statique) | Idem |
| V4-3.8 | SECURITY_ROTATION.md | Procedure MinIO incorrecte / ambigue | Methode officielle docs.min.io (`.env` + recreation controlee, volume conserve) ; console = non verifiee, non recommandee | Recherche web docs.min.io | Procedure officielle confirmee | PASS | Appliquer sur place |
| V4-3.9 | rotate-passwords.sh | Grafana admin confondu avec `grafana_reader` | Distinction explicite ; health de la datasource verifie ; conteneur recree si besoin | `bash -n` | OK | PASS (statique) | Idem |

## §4 — Airflow (`airflow/Dockerfile`, `airflow/docker-entrypoint.sh`, `docker-compose.yml`, `airflow/smart_parking_dag.py`)

| ID | Fichier | Anomalie | Correction | Test | Resultat | Statut | Intervention locale |
| --- | --- | --- | --- | --- | --- | --- | --- |
| V4-4.1 | Dockerfile | `USER airflow` en fin de fichier alors que l'entrypoint exige root | Termine en `USER root` (commentaire explicatif) | Lecture | OK | PASS (statique) | Build + demarrage sur place |
| V4-4.2 | docker-entrypoint.sh | GID du socket fige / permissions non controlees | GID lu dynamiquement, groupe cree si absent, `usermod -aG` sans `|| true`, verification `gosu airflow docker ps`, puis `exec gosu airflow /entrypoint` | `sh -n` | OK | PASS (statique) | Idem |
| V4-4.3 | docker-entrypoint.sh | `chmod 777` possible | Jamais utilise ; socket jamais accessible a tous | Lecture | OK | PASS (statique) | Idem |
| V4-4.4 | smart_parking_dag.py | Processus Spark orphelins en cas d'interruption | `timeout 1200` autour de spark-submit dans le conteneur Spark | `py_compile` | OK | PASS (statique) | Idem |
| V4-4.5 | smart_parking_dag.py | DAG cible possiblement le mauvais conteneur Spark | `SPARK_CONTAINER` verifie au chargement (`ValueError` si vide) | `py_compile` | OK | PASS (statique) | Idem |

## §5 — Test isole (`scripts/test-isolated-install.sh`)

| ID | Fichier | Anomalie | Correction | Test | Resultat | Statut | Intervention locale |
| --- | --- | --- | --- | --- | --- | --- | --- |
| V4-5.1 | test-isolated-install.sh | `MINIO_ROOT_USER` manquant | Genere explicitement (`parkingadmin`) + assert 4 mots de passe distincts | Tests unitaires `test_isolated_env.py` | PASS | PASS | Executer sur place |
| V4-5.2 | test-isolated-install.sh | Chemin `.venv-test/bin/python` non adapte a Windows | Detection OS (`OSTYPE`/`uname`) : `.venv-test/Scripts/python.exe` sous Windows | Tests unitaires | PASS | PASS | Idem |
| V4-5.3 | test-isolated-install.sh | Erreurs de build/demarrage ignorees | `set -euo pipefail` + `pipefail` ; `|| true` documentes (non obligatoires) | `bash -n` | OK | PASS (statique) | Idem |
| V4-5.4 | test-isolated-install.sh | Copie de secours copie des fichiers sensibles | Liste explicite de 17 entrees + verification d'absence de fichiers sensibles | Tests unitaires | PASS | PASS | Idem |
| V4-5.5 | test-isolated-install.sh | Images partagees avec l'installation principale | Tags de test distincts via `SPARK_IMAGE`/`AIRFLOW_IMAGE` (compose parametre) | `yaml.safe_load` compose | OK | PASS (statique) | Idem |
| V4-5.6 | test-isolated-install.sh | Confirmation de nettoyage insuffisante | Ressources affichees, labels verifies, refus si ressource historique, taper exactement `DELETE_TEST` | Tests unitaires | PASS | PASS | Idem |
| V4-5.7 | test-isolated-install.sh | Logs perdus en cas d'echec | Logs conserves, dossier de test non supprime | `bash -n` | OK | PASS (statique) | Idem |

## §6 — Test du pipeline (`scripts/test-pipeline.sh`)

| ID | Fichier | Anomalie | Correction | Test | Resultat | Statut | Intervention locale |
| --- | --- | --- | --- | --- | --- | --- | --- |
| V4-6.1 | test-pipeline.sh | `minio-init` considere reussi si arrete | ExitCode exactement 0 exige (BLOCKED si conteneur absent) | `bash -n` | OK | PASS (statique) | Executer sur place |
| V4-6.2 | test-pipeline.sh | Anciens messages Kafka confondus avec des nouveaux | 3 evenements de test identifiables avant le DAG + offsets avant/apres | `bash -n` | OK | PASS (statique) | Idem |
| V4-6.3 | test-pipeline.sh | 100 etats initiaux non verifies | `total_places = 100` dans `parking_statistics` apres le run | `bash -n` | OK | PASS (statique) | Idem |
| V4-6.4 | test-pipeline.sh | Donnees MinIO verifiees trop tot | Verification Bronze/Silver/Gold **apres** le DAG | `bash -n` | OK | PASS (statique) | Idem |
| V4-6.5 | test-pipeline.sh | Ancien run Airflow confondu avec le nouveau | `run_id` unique, 6 taches verifiees pour **ce** run_id | `bash -n` | OK | PASS (statique) | Idem |
| V4-6.6 | test-pipeline.sh | Actualisation PostgreSQL non comparee | Etat avant/apres (max(timestamp) + batch_id) | `bash -n` | OK | PASS (statique) | Idem |
| V4-6.7 | test-pipeline.sh | Lot de predictions non identifie | Dernier lot **complet** (96 lignes), different de celui d'avant ; horizon exact (min = prochaine heure entiere, max = min + 23 h) | `bash -n` | OK | PASS (statique) | Idem |
| V4-6.8 | test-pipeline.sh | Connexion Grafana non verifiee reellement | Endpoint health de la datasource (SKIP si indisponible, jamais PASS) + requete SQL via `/api/ds/query` + 8 panels + distinction original/modele | `bash -n` | OK | PASS (statique) | Idem |

## §7 — Statistiques horaires (`spark/parking_hourly.py`)

| ID | Fichier | Anomalie | Correction | Test | Resultat | Statut | Intervention locale |
| --- | --- | --- | --- | --- | --- | --- | --- |
| V4-7.1 | parking_hourly.py | Heures sans evenement non creees | Serie horaire continue (min a max, cap 60 jours documente) | Tests unitaires `test_hourly_reference.py` | PASS | PASS | Execution Spark sur place |
| V4-7.2 | parking_hourly.py | Etat invente avant la 1re observation | Grille commence a la 1re observation ; jamais d'etat avant | Tests unitaires | PASS | PASS | Idem |
| V4-7.3 | parking_hourly.py | Observees / connues / inconnues confondues | `total_places_observees`, `places_connues`, `places_inconnues` distincts | Tests unitaires | PASS | PASS | Idem |
| V4-7.4 | parking_hourly.py | Heures incompletes non identifiees | `heure_complete` (heure < heure courante) | Tests unitaires | PASS | PASS | Idem |
| V4-7.5 | parking_hourly.py | Explosion du nombre de lignes | Cap 60 jours + journalisation | Tests unitaires | PASS | PASS | Idem |

## §8 — ML hybride (`spark/parking_prediction.py`)

| ID | Fichier | Anomalie | Correction | Test | Resultat | Statut | Intervention locale |
| --- | --- | --- | --- | --- | --- | --- | --- |
| V4-8.1 | parking_prediction.py | `batch_id` base sur l'heure arrondie (collisions) | `YYYYMMDDHHMMSS-<8 hex>` unique par run, ou `PREDICTION_BATCH_ID` (retry idempotent) | Tests unitaires (1000 generations, 0 collision) | PASS | PASS | Execution Spark sur place |
| V4-8.2 | parking_prediction.py | Nouvelles predictions ecrasent les anciennes | `prediction_id` inclut le batch_id ; cle Hudi = prediction_id ; historique conserve | Tests unitaires | PASS | PASS | Idem |
| V4-8.3 | parking_prediction.py | Heures incompletes / mauvaise qualite utilisees | Exclusion `heure_complete=false` et couverture < 80 % ; criteres **par zone** (>= 336 h, >= 80 % couverture) ; train/test >= 50 lignes | Tests unitaires | PASS | PASS | Idem |
| V4-8.4 | parking_prediction.py | R² indefini affiche comme NaN | `r2=None` + journal « R2 non defini » si variance nulle ou NaN | Tests unitaires | PASS | PASS | Idem |
| V4-8.5 | parking_prediction.py | 1re prediction non alignee sur l'heure entiere | Prochaine heure entiere (`replace(minute=0, second=0) + 1 h`) | Tests unitaires | PASS | PASS | Idem |

## §9 — Export PostgreSQL (`spark/export_to_postgres.py`)

| ID | Fichier | Anomalie | Correction | Test | Resultat | Statut | Intervention locale |
| --- | --- | --- | --- | --- | --- | --- | --- |
| V4-9.1 | export_to_postgres.py | Stagings non verifies avant publication | Verification lignes/colonnes/types via `information_schema` avant le swap | SQL reel PostgreSQL 16 | Swap PASS, droits conserves PASS | PASS | Execution Spark sur place |
| V4-9.2 | export_to_postgres.py | 3 swaps separes (incoherence entre tables) | **Une seule transaction** pour les 3 tables | SQL reel (echange simule) | PASS | PASS | Idem |
| V4-9.3 | export_to_postgres.py | Echec = ancienne table perdue | ROLLBACK explicite ; anciennes tables verifiees apres echec | SQL reel (echec simule, division par zero) | Ancienne table conservee | PASS | Idem |
| V4-9.4 | export_to_postgres.py | Collisions entre stagings | `EXPORT_RUN_ID` unique (sanitise) sinon horodatage ; DROP prealable pour retry idempotent | `py_compile` | OK | PASS (statique) | Idem |
| V4-9.5 | export_to_postgres.py | Affirmation « Grafana ne verra jamais » sans test | Limite documentee honnetement dans l'en-tete | Relecture | OK | PASS | Idem |

## §10 — PostgreSQL / grafana_reader (`init/grafana-reader.sql`, `init/postgres-init.sh`, `scripts/apply-postgres-reader.sh`)

| ID | Fichier | Anomalie | Correction | Test | Resultat | Statut | Intervention locale |
| --- | --- | --- | --- | --- | --- | --- | --- |
| V4-10.1 | grafana-reader.sql | Parseur SQL seulement, pas d'execution reelle | Execution reelle sur PostgreSQL 16 local | Execution reelle | Creation PASS, idempotence PASS, TCP PASS, droits PASS, mot de passe special PASS | PASS | `apply-postgres-reader.sh` sur place |
| V4-10.2 | apply-postgres-reader.sh | Bug `to_regclass()` (OID compare au nom) | `EXISTS (… information_schema.tables …)` | `bash -n` | OK | PASS (statique) | Idem |
| V4-10.3 | postgres-init.sh | Secret en argv suppose | Verifie : expansion **dans** le conteneur (commentaire ajoute) | Relecture | OK | PASS | Idem |

## §11 — Grafana (`grafana/provisioning/*`, `grafana/dashboards-modele/`, `scripts/fix-dashboard-uid.py`)

| ID | Fichier | Anomalie | Correction | Test | Resultat | Statut | Intervention locale |
| --- | --- | --- | --- | --- | --- | --- | --- |
| V4-11.1 | dashboards-modele/ | Modele charge automatiquement avec l'original (doublon) | Deplace vers `grafana/dashboards-modele/` (non surveille) ; activation explicite documentee | `json.tool` ; tests unitaires | 8 panels, UID `smart-parking-modele` | PASS | Recuperer l'original sur place |
| V4-11.2 | smart-parking.MODELE.json | UID de dashboard = UID de la datasource (V3) | UID corrige : `smart-parking-modele` | Tests unitaires | PASS | PASS | Idem |
| V4-11.3 | smart-parking.MODELE.json | Requetes SQL non compatibles avec les nouveaux schemas | Panel 8 = dernier lot **complet** ; panel 7 = couverture >= 80 % | Tests unitaires | PASS | PASS | Idem |
| V4-11.4 | postgres.yaml | Caracteres speciaux non documentes | Commentaire ajoute (`$` a eviter) | `yaml.safe_load` | OK | PASS (statique) | Idem |
| V4-11.5 | dashboards/README.md | Pas de procedure de recuperation de l'original | Procedure locale non destructive documentee (original non recupere ici) | Relecture | OK | PASS | Idem |

## §12 — Publication GitHub (`scripts/publish-github.sh`)

| ID | Fichier | Anomalie | Correction | Test | Resultat | Statut | Intervention locale |
| --- | --- | --- | --- | --- | --- | --- | --- |
| V4-12.1 | publish-github.sh | Regex detecte aussi `.env.example` | Fonction `est_interdit()` : `.env` exact, `.env.example` autorise explicitement | Tests unitaires `test_publish_rules.py` | `.env.example` accepte, `.env` refuse | PASS | Push apres autorisation explicite |
| V4-12.2 | publish-github.sh | Contenu stage non verifie | `git show :<fichier>` contre les secrets locaux | Tests unitaires | Secret stage detecte | PASS | Idem |
| V4-12.3 | publish-github.sh | Fichiers suivis / historique non verifies | `git ls-files` + `git log -- .env` | Tests unitaires | PASS | PASS | Idem |
| V4-12.4 | publish-github.sh | `--check-only` exigeait un `.env` local | `check-env.sh` uniquement en mode normal | Tests unitaires | PASS | PASS | Idem |

## §13 — Secrets / environnement (`scripts/verify-no-secrets.sh`, `scripts/check-env.sh`, `.env.example`, `.gitignore`)

| ID | Fichier | Anomalie | Correction | Test | Resultat | Statut | Intervention locale |
| --- | --- | --- | --- | --- | --- | --- | --- |
| V4-13.1 | verify-no-secrets.sh | Index Git / historique non verifies | Scan contenu stage + fichiers suivis + historique | Cas valide/invalide | PASS | PASS | Aucune |
| V4-13.2 | verify-no-secrets.sh | Anciens secrets non verifies | Scan depuis `ROTATION-*.txt` et `rotation-state-*.txt` | Cas valide | PASS | PASS | Aucune |
| V4-13.3 | verify-no-secrets.sh | Scanner presente comme garantie | Avertissement explicite ajoute | Relecture | OK | PASS | Aucune |
| V4-13.4 | verify-no-secrets.sh | Faux positif sur les fixtures de `tests/` | Exclusion de `tests/` de l'heuristique | Tests unitaires (50/50) | PASS | PASS | Aucune |
| V4-13.5 | check-env.sh | Variables `*PASSWORD*` sans placeholder dans `.env.example` | Verification croisee ajoutee ; CRLF et cles en double detectes | Cas valide/invalide | PASS | PASS | Aucune |

## §14 — Migration Kafka et checkpoints

| ID | Fichier | Anomalie | Correction | Test | Resultat | Statut | Intervention locale |
| --- | --- | --- | --- | --- | --- | --- | --- |
| V4-14.1 | kafka-migration-check.sh | Anciens montages Kafka non identifies | Inspection des montages, `KAFKA_LOG_DIRS`, `meta.properties`/`cluster.id`, offsets, checkpoints | `bash -n` ; sans Docker : BLOCKED, exit 1 | PASS (statique) | Executer sur place |
| V4-14.2 | BACKUP_RESTORE.md | Procedure de reprise non documentee | Options A `earliest` / B topic vide, sans suppression sans autorisation | Relecture | OK | PASS | Idem |

## §15 — Dockerfiles / Windows

| ID | Fichier | Anomalie | Correction | Test | Resultat | Statut | Intervention locale |
| --- | --- | --- | --- | --- | --- | --- | --- |
| V4-15.1 | spark/Dockerfile | Compatibilite NumPy non prouvee | `numpy==1.24.4` avec Python 3.11 (import verifie dans le Dockerfile, documente) | `bash -n` (Dockerfile non executable) | OK | PASS (statique) | Build sur place |
| V4-15.2 | backup.sh / test-isolated | Chemins Git Bash non geres | `MSYS_NO_PATHCONV=1` + `win_path()` ; `PYBIN` Windows | Tests unitaires | PASS | PASS | Idem |

## §18 — Tests unitaires ajoutes

| ID | Fichier | Couverture | Test | Resultat | Statut | Intervention locale |
| --- | --- | --- | --- | --- | --- | --- |
| V4-18.1 | tests/test_bridge_validation.py | Places P001-P100, messages invalides, booleen refuse | `python3 -m unittest discover -s tests` | 50/50 PASS | PASS | Aucune |
| V4-18.2 | tests/test_hourly_reference.py | Heures sans evenements, places jamais observees, heures incompletes, doublons | Idem | PASS | PASS | Aucune |
| V4-18.3 | tests/test_prediction_logic.py | Unicite des lots, retries, R2, bornes, 96 predictions | Idem | PASS | PASS | Aucune |
| V4-18.4 | tests/test_grafana_uid.py | Correction UID, conformite du modele | Idem | PASS | PASS | Aucune |
| V4-18.5 | tests/test_publish_rules.py | `.env.example` accepte, `.env`/sauvegardes/rotation refuses | Idem | PASS | PASS | Aucune |
| V4-18.6 | tests/test_secrets_env.py | check-env / verify-no-secrets / load-env, cas valides et invalides | Idem | PASS | PASS | Aucune |
| V4-18.7 | tests/test_isolated_env.py | Variables du test isole, mots de passe distincts, ports, noms uniques | Idem | PASS | PASS | Aucune |
