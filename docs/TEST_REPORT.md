# Rapport de tests — Smart Parking Big Data (version finale, v4)

Date : 2026-12-03.
Environnement de preparation : Linux, Python 3.12.3, Git 2.43.0,
PostgreSQL 16.15 (installe localement pour les tests reels),
Mosquitto 2.0.18 (installe localement pour les tests reels).
**Docker n'est PAS disponible dans cet environnement**
(`docker: command not found`). Aucun test Docker n'a ete simule :
ils sont marques NOT TESTED, avec les commandes exactes a lancer
sur la machine de demonstration (voir section 3).

Statuts : PASS (verifie et reussi), FAIL (teste et echoue),
NOT TESTED (non execute), BLOCKED (depend d'un acces ou d'une
ressource indisponible).

## 1. Tests statiques

| Test | Commande reellement executee | Resultat observe | Statut |
| --- | --- | --- | --- |
| Syntaxe Python (tous les scripts + tests) | `python3 -m py_compile simulator/*.py kafka/*.py spark/*.py airflow/*.py scripts/*.py tests/*.py` | Aucune erreur | PASS |
| Blocs Python embarques dans les .sh | Extraction des 4 heredocs de `rotate-passwords.sh` + compilation | 4/4 PASS ; validateur de mots de passe teste sur 9 cas (trop court rejete ; `ValidPass123+`, `aB3+x/y=Z9qW` acceptes ; `$`, `` ` ``, `"`, `'`, espace, tab rejetes) | PASS |
| Syntaxe shell (scripts) | `bash -n scripts/*.sh` | Aucune erreur | PASS |
| Syntaxe shell POSIX (init + entrypoint) | `sh -n init/*.sh airflow/docker-entrypoint.sh` | Aucune erreur | PASS |
| YAML docker-compose.yml | `yaml.safe_load` | Valide ; 8 services ; 5 volumes ; images Spark/Airflow parametrables (`${SPARK_IMAGE:-parking-spark:local}`) | PASS |
| YAML provisioning Grafana | `yaml.safe_load` des 2 fichiers | Valides | PASS |
| JSON dashboard modele | `json.tool grafana/dashboards-modele/smart-parking.MODELE.json` | Valide ; 8 panels ; UID dashboard `smart-parking-modele` ; datasource `postgres-smart-parking` partout ; panel 8 = dernier lot complet (HAVING COUNT(*)=96) | PASS |
| Fins de ligne LF | Scan de tous les `.sh/.py/.sql/.yml/.md/.conf` | Aucun fichier CRLF | PASS |
| SQL `grafana-reader.sql` | Parseur pglast (V3) + execution reelle (voir section 2) | 11 instructions parsees ; execution reelle PASS | PASS |
| Dependances Python figees | `pip install -r requirements.txt` dans un venv neuf | `paho-mqtt==2.2.0`, `confluent-kafka==2.16.2`, imports OK | PASS |
| Secrets du `.env` original | Recherche binaire des valeurs du `.env` original dans toute l'arborescence | Aucune fuite | PASS |
| DAG : pas de conteneur en dur | `grep -rn "docker exec parking-spark"` | Aucune occurrence (SPARK_CONTAINER parametre) | PASS |
| `backup.sh` : aucun `docker compose up/down/stop` | `grep -n "docker compose"` | Aucune ligne de code (mentions en commentaire uniquement) | PASS |
| `backup.sh` : `|| true` restants | `grep -n "|| true"` | 14 occurrences, toutes sur des operations non obligatoires ou des fonctions qui enregistrent deja le FAIL en interne (`arreter_verifie`, `tar_volume`, `demarrer_verifie`) ; un arret en echec refuse la sauvegarde a chaud du volume concerne | PASS |

## 2. Tests fonctionnels reels (sans Docker)

### 2.1 PostgreSQL 16 reel (nouveau en V4)

Base `smart_parking` creee localement, role `parkingadmin` en
SUPERUSER (comme le cree l'image Docker officielle via
`POSTGRES_USER` — voir la note ci-dessous).

| Test | Resultat observe | Statut |
| --- | --- | --- |
| `grafana-reader.sql`, 1re execution (creation du role) | CREATE ROLE + ALTER ROLE + GRANTs, exit 0 | PASS |
| `grafana-reader.sql`, 2e execution (idempotence / mise a jour) | ALTER ROLE + GRANTs, exit 0, aucun doublon | PASS |
| Authentification TCP `grafana_reader` | `SELECT count(*) FROM parking_statistics` = 1 | PASS |
| Mot de passe refuse (faux mot de passe) | `FATAL: password authentication failed` | PASS |
| Mot de passe avec caracteres speciaux (`Spe'c"ial$Pass123`) | Script execute, authentification TCP OK ensuite | PASS |
| INSERT refuse pour `grafana_reader` | `ERROR: permission denied for table parking_statistics` | PASS |
| Attributs du role | super=f, createdb=f, createrole=f, inherit=f | PASS |
| Droits sur les 3 tables | SELECT=t, INSERT/UPDATE/DELETE=f (parking_statistics, parking_hourly, parking_predictions) | PASS |
| Default privileges (table future) | Table creee apres le script : SELECT possible pour `grafana_reader` | PASS |

**Note importante (decouverte par le test reel) :** la premiere
execution a echoue avec `permission denied to create role` parce
que le `parkingadmin` du test avait ete cree sans CREATEROLE.
Dans le projet, `parkingadmin` est le `POSTGRES_USER` de l'image
Docker officielle, qui est superuser : la creation du role
fonctionne. Le script `apply-postgres-reader.sh` doit donc etre
execute avec un utilisateur disposant de CREATEROLE (le
`parkingadmin` du conteneur). Ce point est documente dans
`SECURITY_ROTATION.md`.

### 2.2 Export transactionnel (SQL reel, PostgreSQL 16)

| Test | Resultat observe | Statut |
| --- | --- | --- |
| Staging + swap en une transaction (3 tables) | DROP ancienne + RENAME staging + GRANT en une transaction, COMMIT ; nouvelles donnees visibles (2 lignes) ; droits `grafana_reader` conserves apres le swap (SELECT OK) | PASS |
| Echec simule pendant le swap (division par zero) | Transaction annulee : l'ancienne table `parking_hourly` est toujours presente apres l'echec, le staging reste disponible pour un retry | PASS |

### 2.3 Mosquitto reel + simulateur

| Test | Resultat observe | Statut |
| --- | --- | --- |
| Simulateur live (`--seed 42 --events 105 --interval 0.05`) contre Mosquitto 2.0.18 | 105 messages recus par `mosquitto_sub`, 100 places distinctes, 4 zones, 0 ligne invalide, exit 0 | PASS |
| Passerelle avec Kafka indisponible | La passerelle reste en vie, journalise `Connection refused` (rdkafka) sans crasher ; les messages recus pendant l'indisponibilite de Kafka sont perdus et comptabilises (limite documentee dans `kafka/mqtt_to_kafka.py`) | PASS (comportement d'erreur verifie) ; transfert Kafka BLOCKED (pas de Kafka ici) |

### 2.4 MinIO

| Test | Resultat observe | Statut |
| --- | --- | --- |
| Telechargement du binaire MinIO (`dl.min.io`) | **410 Gone** : MinIO a archive les binaires open-source serveur/client ; les fichiers ne sont plus servis. Le projet utilise l'image Chainguard (`cgr.dev/chainguard/minio:latest`) via Docker : le test de `minio-init.sh` et des buckets est donc BLOCKED ici et doit etre fait sur la machine Docker | BLOCKED |
| `minio-init.sh` sans MinIO | 30 tentatives puis `ERREUR : MinIO injoignable apres 60 s`, exit 1 (comportement d'echec explicite verifie) | PASS |

### 2.5 Tests unitaires (`python3 -m unittest discover -s tests`)

**50 tests, 50 PASS** (executes avec le venv des dependances figees ;
le module de validation de la passerelle est ignore proprement si
paho-mqtt est absent).

| Fichier | Cas couverts | Resultat |
| --- | --- | --- |
| `test_bridge_validation.py` | Places P001-P100 (bornes), P000/P101/P999 refuses, zone/occupied/champs manquants, booleen JSON refuse (`True` n'est pas `1`) | PASS (le cas booleen a revele un vrai defaut, corrige dans `mqtt_to_kafka.py`) |
| `test_hourly_reference.py` | Heure sans evenement, place jamais observee, changements multiples dans une heure, doublon, heure courante incomplete, pas d'etat avant la 1re observation + structure du script Spark | PASS |
| `test_prediction_logic.py` | Unicite des lots (1000 generations, 0 collision), retry idempotent via `PREDICTION_BATCH_ID`, R2 indefini (variance nulle -> None), 96 predictions, horizon prochaine heure entiere | PASS |
| `test_grafana_uid.py` | Seules les references PostgreSQL modifiees, sources internes Grafana preservees, sauvegarde de l'original, conformite du modele (8 panels, lot complet) | PASS |
| `test_publish_rules.py` | `.env.example` accepte, `.env` refuse, sauvegardes refusees, `ROTATION-*.txt` refuse, `SECURITY_ROTATION.md` accepte (mode `--check-only`, depots Git temporaires) | PASS |
| `test_secrets_env.py` | `check-env.sh` et `verify-no-secrets.sh` cas valide/invalide, codes de sortie, secret plante detecte sans etre affiche, mot de passe en dur detecte, `load-env.py` (derivation des noms, caracteres speciaux) | PASS |
| `test_isolated_env.py` | Toutes les variables obligatoires (dont `MINIO_ROOT_USER`), 4 mots de passe distincts de 24 caracteres, ports differents de la reference, projet/images uniques, structure du script (allowlist, `DELETE_TEST`, chemins Windows) | PASS |

### 2.6 Autres tests fonctionnels

| Test | Resultat observe | Statut |
| --- | --- | --- |
| `fix-dashboard-uid.py` sur dashboard factice | 2 references PostgreSQL corrigees, datasource interne `__expr__` inchangee, original sauvegarde, `id=None`, exit 0 | PASS |
| `load-env.py` (derivation) | `COMPOSE_PROJECT_NAME=smart-parking-bigdata`, `SPARK_CONTAINER=smart-parking-bigdata-spark`, ports par defaut | PASS |
| `check-env.sh` — cas valide / invalide | Valide : exit 0 ; placeholders CHANGE_ME : 4 erreurs collectees, exit 1 ; `.env` absent : exit 1 | PASS |
| `verify-no-secrets.sh` — cas valide / secret plante | Valide : exit 0 ; secret plante : detecte, fichier nomme, valeur jamais affichee, exit 1 | PASS |
| `publish-github.sh --check-only` | `.env.example` + `SECURITY_ROTATION.md` : exit 0 ; `.env` / `ROTATION-*.txt` / secret dans le contenu stage : exit 1 | PASS |
| `backup.sh` sans Docker | `ERREUR : Docker introuvable, sauvegarde impossible.`, exit 1 | PASS |
| `kafka-migration-check.sh` sans Docker | `ERREUR : Docker introuvable — vérification impossible (BLOCKED)`, exit 1 | PASS |
| Recherche d'octets des secrets d'origine dans l'arbre V4 | Les 2 mots de passe d'origine (22 et 13 caracteres) : **0 occurrence** dans tout l'arbre. La valeur de `MINIO_ROOT_USER` (12 caracteres) apparait comme nom d'utilisateur par defaut documente dans `.env.example` et `scripts/test-isolated-install.sh` : c'est un identifiant, pas un mot de passe, conserve inchange par conception (la rotation MinIO officielle ne change que le mot de passe, voir `SECURITY_ROTATION.md`). | PASS |
| Logique de coherence offsets/checkpoints | Testee en standalone avec des donnees factices : checkpoint <= Kafka -> OK ; checkpoint > Kafka -> INCOHERENCE, exit 1 | PASS |

## 3. Tests non executes (Docker indisponible ici)

A executer sur la machine de demonstration, dans cet ordre.
Aucun de ces tests n'est presente comme reussi dans ce rapport.

| Test | Commande exacte | Statut |
| --- | --- | --- |
| Build image Spark | `docker compose build spark` | NOT TESTED |
| Build image Airflow | `docker compose build airflow` | NOT TESTED |
| Demarrage Airflow (entrypoint root -> gosu airflow + `docker ps`) | `docker compose up -d airflow && docker exec <airflow> id && docker exec <airflow> docker ps` | NOT TESTED |
| Demarrage des 7 services + minio-init | `docker compose up -d --build && docker compose ps` | NOT TESTED |
| Buckets MinIO + `minio-init.sh` | Console http://localhost:9001, ou Test 3 de `test-pipeline.sh` | NOT TESTED |
| Simulateur + passerelle (evenements reels vers Kafka) | `python kafka/mqtt_to_kafka.py` puis `python simulator/parking_simulator.py` | NOT TESTED |
| Pipeline complet (6 taches) | `bash scripts/test-pipeline.sh` (Tests 1-8) | NOT TESTED |
| 96 predictions du lot courant | Test 7 de `test-pipeline.sh` | NOT TESTED |
| Dashboard Grafana (8 panels, compte grafana_reader) | Test 8 de `test-pipeline.sh` + http://localhost:3000 | NOT TESTED |
| Sauvegarde | `bash scripts/backup.sh` | NOT TESTED |
| Migration Kafka | `bash scripts/kafka-migration-check.sh` | NOT TESTED |
| Rotation des identifiants | `bash scripts/rotate-passwords.sh` (apres sauvegarde) | NOT TESTED |
| Restauration | Voir `docs/BACKUP_RESTORE.md`, sections 2-3 | NOT TESTED |
| Installation isolee | `bash scripts/test-isolated-install.sh` | NOT TESTED |
| Test SQL `grafana_reader` sur la base du conteneur | `bash scripts/apply-postgres-reader.sh` | NOT TESTED |
| Test du DAG Airflow (run reel) | Test 4 de `test-pipeline.sh` | NOT TESTED |
| Publication GitHub | `bash scripts/publish-github.sh` (autorisation explicite requise) | NOT TESTED |

## 4. Erreurs restantes

Aucune erreur connue dans les tests executes. Les points suivants
sont des limites, pas des erreurs :

- Le SQL `grafana-reader.sql` a ete execute sur une base PostgreSQL 16
  reelle ici, mais pas sur la base du conteneur du projet : le test
  reel sur place est `scripts/apply-postgres-reader.sh` (NOT TESTED ici).
- Les scripts Spark (hourly serie continue, ML hybride, export
  transactionnel) ont ete verifies par `py_compile`, tests de
  reference et relecture, pas par une execution Spark : le test reel
  est le DAG (NOT TESTED ici). La logique SQL du swap a ete validee
  sur PostgreSQL reel (section 2.2).
- Le dashboard modele n'a pas ete charge dans un Grafana reel.
- L'option Hudi `schema.evolution.enable=true` est la valeur par
  defaut documentee de Hudi 0.15, mais son acceptation reelle par le
  writer n'a pas ete verifiee par execution.
- `timeout` (coreutils) est suppose present dans l'image Spark pour
  le `timeout 1200` du DAG : si absent, `docker exec` echouerait
  visiblement (code 127), jamais silencieusement.

## 5. Erreurs trouvees pendant l'audit V4 et corrigees

(Detail complet : `docs/CHANGES.md` et `docs/RAPPORT_V4.md`.)

1. **Sauvegarde a chaud apres un arret en echec** : `backup.sh`
   sauvegardait le volume meme si `docker stop` avait echoue.
   Corrige : le volume concerne est refuse (FAIL enregistre).
2. **Mot de passe Grafana en argument** dans `backup.sh`
   (`curl -u "admin:$PASS"`, visible via `ps`) : corrige par un
   fichier netrc temporaire (chmod 600, supprime apres usage).
3. **`.original.json` laisse dans le dossier provisionne** par
   `backup.sh` (doublon de dashboard) : corrige (supprime apres
   `fix-dashboard-uid.py`, l'original reste dans le dossier de sauvegarde).
4. **Passerelle : booleen JSON accepte** (`occupied: true` = 1 en
   Python) : corrige (`type(...) is int` exige).
5. **Faux positif du scanner de secrets** sur les fixtures de test
   (`tests/`, motif `mot de passe fictif code en dur`) : corrige
   (exclusion de `tests/` ; meme correction dans le controle de
   contenu stage de `publish-github.sh`, qui excluait aussi les
   scripts d'outillage contenant les motifs eux-memes).
6. **`publish-github.sh --check-only` exigeait un `.env` local**
   via `check-env.sh` : corrige (check-env uniquement en mode normal).
7. **UID du dashboard modele** : la V3 mettait par erreur l'UID de
   la datasource (`postgres-smart-parking`) comme UID de dashboard :
   corrige (`smart-parking-modele`).
8. **Premiere prediction ML** : `maintenant + 1 h` gardait les
   minutes/secondes du lancement : corrige (prochaine heure entiere).

## 6. Limites de l'environnement

- Pas de Docker : aucun conteneur construit, demarre ou teste ici.
- Pas de serveur MinIO telechargeable (binaires archives par MinIO,
  410 Gone) : les tests MinIO sont BLOCKED ici.
- Pas de Kafka / Spark / Grafana locaux : les tests d'integration
  correspondants sont NOT TESTED.
- Pas d'acces a la machine de l'utilisateur, a ses volumes, a son
  dashboard original ni a son compte GitHub : la sauvegarde, la
  rotation, l'export du dashboard et le push sont prepares dans
  les guides (`docs/LOCAL_ACTIONS.md`) et ne sont pas effectues ici.
## Validation locale sous Windows — 5 et 6 décembre 2026

### Environnement de validation

- Windows 10, Docker Desktop et Git Bash.
- Python 3.12.1.
- Mémoire disponible pour Docker : 3,62 Gio.
- Installation isolée avec des volumes neufs et des ports distincts.

### Résultats des tests réels

| Test | Résultat observé | Statut |
|---|---|---|
| Tests unitaires | 50 tests réussis avant les dernières corrections | PASS |
| Construction des images Docker | Spark et Airflow | PASS |
| Infrastructure Docker | 7 services opérationnels | PASS |
| Initialisation MinIO | Code de sortie 0 | PASS |
| Simulation MQTT | 120 événements | PASS |
| Transmission Kafka | 120 messages, aucune erreur | PASS |
| Traitement Bronze | Exécution réussie | PASS |
| Traitement Silver | Exécution réussie | PASS |
| Traitement Gold | Exécution réussie | PASS |
| Historique horaire | 4 enregistrements, un par zone | PASS |
| Machine Learning | 96 prédictions par lot | PASS |
| Airflow | 6 tâches sur 6 réussies au deuxième run | PASS |
| Export PostgreSQL | 100 places réparties sur 4 zones | PASS |
| Conservation des prédictions | 2 lots de 96 prédictions | PASS |
| Grafana | 8 panneaux fonctionnels | PASS |
| Contrôle des secrets | Aucun secret détecté par le scanner | PASS |
| Syntaxe des scripts corrigés | Aucune erreur | PASS |
| Test automatique intégral après correction | À réexécuter | NOT TESTED |

### Corrections réalisées pendant la validation

- Adaptation des scripts Bash à Windows.
- Remplacement de l'image MinIO Client indisponible.
- Correction du listener Kafka interne vers `kafka:29092`.
- Augmentation du timeout du DAG Airflow de 30 à 60 minutes.
- Augmentation du délai du script de test à 65 minutes.
- Correction des références UID PostgreSQL dans Grafana.

### Résultats fonctionnels

- Nombre total de places : 100.
- Places libres : 52.
- Places occupées : 48.
- Taux d'occupation global : 48 %.
- Nombre de zones : 4.
- Nombre total de prédictions observées : 192.
- Nombre de panneaux Grafana fonctionnels : 8.

### Conclusion

La chaîne Big Data complète a été validée fonctionnellement dans une installation isolée, depuis la simulation des événements jusqu'à leur visualisation dans Grafana.

Le premier run Airflow a échoué après environ 31 minutes. Le deuxième run a réussi après augmentation du timeout. L'état final du troisième run n'a pas été confirmé avant l'arrêt des services.

La validation manuelle est réussie. La réexécution intégrale du script automatique après les dernières corrections reste à effectuer.

### Validation finale des tests unitaires — 6 décembre 2026

Après correction des problèmes de compatibilité Windows liés à Bash, Python et aux fins de ligne CRLF, les 50 tests unitaires ont été réexécutés avec succès.

- Tests exécutés : 50.
- Tests réussis : 50.
- Échecs : 0.
- Erreurs : 0.
- Durée : 32,028 secondes.
- Statut final : PASS (100 %).

La validation automatique intégrale de l'installation isolée reste à effectuer après les dernières corrections.