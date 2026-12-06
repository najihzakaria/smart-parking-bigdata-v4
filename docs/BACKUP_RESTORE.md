# Sauvegarde et restauration — Smart Parking Big Data

## 1. Sauvegarder

```bash
bash scripts/backup.sh
```

Le script (Git Bash sous Windows, ou bash Linux/macOS) ne cree ni
ne recree AUCUN conteneur : il n'execute jamais
`docker compose up`, `docker compose down` ni `docker compose stop`.
Les services sont arretes, si necessaire, avec `docker stop <nom>`
(arret verifie), puis redemarres avec `docker start <nom>`
uniquement s'ils etaient en cours avant la sauvegarde.

### Ordre des operations

0. **Identification** — les conteneurs sont identifies par leurs
   noms reels, anciens (`parking-<service>`) ET derives du projet
   (`<projet>-<service>`), avec leurs montages (`docker inspect`,
   section `Mounts`). L'etat initial de chaque conteneur
   (running/exited) est enregistre dans
   `backups/<horodatage>/initial-states.txt`, et le JSON complet
   de chaque `docker inspect` est conserve dans
   `backups/<horodatage>/containers/<nom>.inspect.json`.
1. **Arret d'Airflow** (s'il est en cours) pour empecher un nouveau
   run DAG pendant la sauvegarde. L'arret est verifie ; un echec
   est un FAIL.
2. **pg_dump logique PostgreSQL**, UNIQUEMENT si PostgreSQL tourne.
   C'est la sauvegarde de reference pour PostgreSQL : une archive
   creee pendant l'ecriture d'une base n'est pas forcement
   restaurable, le pg_dump, lui, l'est. Si PostgreSQL est arrete,
   le pg_dump est marque SKIP explicite (le script ne demarre
   jamais PostgreSQL automatiquement).
3. **Releve des offsets Kafka** (topic `places`, via GetOffsetShell),
   UNIQUEMENT si Kafka tourne. Sinon, offsets notes comme
   indisponibles.
4. **Listing des checkpoints Spark** dans MinIO Bronze
   (`bronze/checkpoints/kafka_to_bronze/offsets/`), UNIQUEMENT si
   MinIO tourne et si les identifiants sont disponibles (.env).
   Puis **verification de coherence** offsets Kafka / checkpoints :
   le verdict est OK, INCOHERENCE (checkpoint en avance sur le
   topic, ou partition manquante) ou NON VERIFIABLE. Une
   incoherence est un FAIL ; une verification impossible est un
   SKIP. Voir la section 5.
5. **Export du dashboard Grafana** (titre exact
   "Smart Parking — Monitoring & Prediction") : original conserve
   dans la sauvegarde, copie provisioning dans
   `grafana/dashboards/smart-parking.json` (UID corrige).
   Toute erreur d'export est un FAIL. Si Grafana est arrete, ou
   si `GRAFANA_ADMIN_PASSWORD` est absent, l'export est marque
   SKIP explicite (le script ne demarre jamais Grafana).
   Le mot de passe admin n'apparait jamais dans la ligne de
   commande (`curl -u` interdit) : il transite par un fichier
   netrc temporaire (`chmod 600`, supprime apres usage).
6. **Arret verifie** des services a volumes (postgres, minio,
   kafka, grafana) qui etaient en cours. Si un arret echoue, le
   volume correspondant n'est pas sauvegarde a chaud : c'est un
   FAIL, et la raison est ecrite dans le rapport.
7. **Archives tar des 5 volumes nommes** (noms exacts, derives de
   `COMPOSE_PROJECT_NAME`) : minio_data, postgres_data,
   grafana_data, airflow_data, kafka_data. Chaque archive est
   creee en lecture seule (`:ro`) et verifiee (`tar -tzf`).
   Un volume historique absent (sauf `kafka_data`, attendu comme
   absent sur l'installation historique) est un FAIL : verifier
   `COMPOSE_PROJECT_NAME` et Docker Desktop.
8. **Donnees Kafka anciennes, reellement sauvegardees** : pour
   chaque conteneur Kafka trouve, le script inspecte ses montages
   et sauvegarde chaque volume (nomme ou anonyme) monte sur le
   repertoire de donnees (`KAFKA_LOG_DIRS`, sinon
   `/tmp/kraft-combined-logs` ou `/var/lib/kafka/data`), ou, a
   defaut de montage, copie le repertoire depuis le stockage du
   conteneur (`docker cp`, qui fonctionne aussi sur un conteneur
   arrete). Le fichier `meta.properties` (dont `cluster.id`) est
   conserve separement dans `kafka-meta/`. Voir la section 4.
9. **Redemarrage** (`docker start`) UNIQUEMENT des services qui
   etaient initialement en cours, avec verification. Un service
   initialement arrete reste arrete. Un redemarrage en echec est
   un FAIL explicite (les donnees sont sauvegardees, le service
   doit etre relance manuellement).
10. **Rapport final, puis manifeste SHA-256.** Le manifeste
    `SHA256SUMS.txt` couvre tous les fichiers de donnees de la
    sauvegarde, SAUF le rapport `BACKUP_REPORT.md` (exclu
    explicitement, car il est complete apres le calcul des sommes
    — il contient notamment le resultat de la verification) et
    SAUF le manifeste lui-meme. La verification se fait avec des
    chemins relatifs, depuis le dossier de sauvegarde :
    `cd backups/<horodatage> && sha256sum -c SHA256SUMS.txt`.

### Verdict

La sauvegarde est declaree **COMPLÈTE** uniquement si FAIL=0 et
SKIP=0. Tout element obligatoire manquant (echoue ou ignore) donne
**SAUVEGARDE INCOMPLETE** (exit 1), avec la liste exacte des
elements manquants dans le rapport. Le script n'affiche jamais
"sauvegarde reussie" si FAIL>0 ou SKIP>0.

Consequence pratique : sur une installation entierement arretee
(les 7 conteneurs historiques sont arretes), la sauvegarde des
volumes reussit, mais le verdict est INCOMPLETE (pg_dump, export
du dashboard et verification de coherence impossibles sans
demarrer les services). Pour obtenir une sauvegarde COMPLÈTE,
demarrer PostgreSQL, Grafana, Kafka et MinIO (sans recreer les
conteneurs : `docker start parking-postgres parking-grafana
parking-kafka parking-minio`), puis relancer le script.

### Fonctionnement sans .env

Le script fonctionne sans `.env` (nom de projet par defaut
`smart-parking-bigdata`, avertissement explicite). Sans `.env`,
l'export Grafana et le listing des checkpoints sont impossibles
(identifiants manquants) et sont marques SKIP.

### Compatibilite Git Bash (Windows)

- `MSYS_NO_PATHCONV=1` est defini dans le script pour eviter la
  conversion automatique des chemins par MSYS.
- Le helper `win_path()` convertit les chemins Unix en chemins
  Windows pour les montages `docker run -v` (`cygpath -w`, sinon
  `pwd -W`, sinon `$PWD`). Les volumes Docker nommes n'ont pas
  besoin de conversion.
- Les commandes `docker cp` n'utilisent que des chemins de
  conteneurs : aucune conversion n'est necessaire.

### Verifier une sauvegarde

```bash
cd backups/<horodatage>
sha256sum -c SHA256SUMS.txt
tar -tzf postgres_data.tar.gz | head
head -n 20 postgres_smart_parking.sql
cat BACKUP_REPORT.md
cat kafka-checkpoints-coherence.txt
```

Les anciennes sauvegardes ne sont jamais ecrasees (dossier
horodate, abandon si le dossier existe deja). `backups/` n'est
jamais committe (voir `.gitignore`).

## 2. Restaurer un volume

Principe : restaurer dans un volume EXISTANT, services arretes,
jamais avec `docker compose down -v` sur l'installation de
reference sans confirmation explicite.

```bash
# Exemple : restaurer minio_data (Git Bash)
export MSYS_NO_PATHCONV=1
docker stop smart-parking-bigdata-minio
docker run --rm -v smart-parking-bigdata_minio_data:/data \
  -v "$(pwd -W)/backups/<horodatage>:/backup" alpine \
  sh -c "rm -rf /data/* && tar xzf /backup/minio_data.tar.gz -C /data"
docker start smart-parking-bigdata-minio
```

Sous Linux/macOS, remplacer `$(pwd -W)` par `$(pwd)`.
Verifier apres restauration : `tar -tzf` de l'archive utilisee,
puis les checks du service concerne (voir `scripts/test-pipeline.sh`).

## 3. Restaurer PostgreSQL (methode recommandee)

```bash
docker stop smart-parking-bigdata-postgres
docker start smart-parking-bigdata-postgres
# Attendre que PostgreSQL soit sain (pg_isready), puis :
docker exec -i smart-parking-bigdata-postgres psql -U parkingadmin -d smart_parking \
  < backups/<horodatage>/postgres_smart_parking.sql
```

Le pg_dump contient les donnees des 3 tables. Apres restauration,
reappliquer le compte grafana_reader :

```bash
bash scripts/apply-postgres-reader.sh
bash scripts/test-pipeline.sh
```

Si le fichier `postgres_smart_parking.sql` est absent de la
sauvegarde (PostgreSQL etait arrete pendant la sauvegarde), la
restauration logique est impossible : restaurer le volume
`postgres_data` depuis son archive (section 2) au lieu du pg_dump.

## 4. Donnees Kafka de l'ancienne installation et migration

### Ce que fait la sauvegarde

`scripts/backup.sh` (etape 8) sauvegarde reellement les donnees
Kafka, dans cet ordre, pour chaque conteneur Kafka trouve
(`parking-kafka` et `<projet>-kafka`) :

1. Lecture de `KAFKA_LOG_DIRS` dans l'environnement du conteneur
   (sinon le defaut de l'image apache/kafka 3.9.1 :
   `/tmp/kraft-combined-logs`).
2. Pour chaque montage sur ce repertoire :
   - volume (nomme ou anonyme — le nom d'un volume anonyme est
     son ID) : archive tar en lecture seule ;
   - montage bind : archive tar de la source hote en lecture seule.
3. Si aucun montage ne couvre le repertoire : copie depuis le
   stockage du conteneur (`docker cp`, fonctionne aussi sur un
   conteneur arrete).
4. `meta.properties` (dont `cluster.id`) conserve separement
   dans `kafka-meta/<conteneur>-meta.properties`.
5. Offsets du topic `places` releves si Kafka tourne.

L'ancienne installation n'avait AUCUN volume Kafka nomme : ses
donnees vivaient dans le stockage du conteneur ou dans un volume
anonyme. La V3 ajoute un volume nomme `kafka_data`
(`KAFKA_LOG_DIRS=/var/lib/kafka/data`).

### Verification avant migration (lecture seule)

```bash
bash scripts/kafka-migration-check.sh
```

Ce script ne modifie rien (aucun stop/start, aucune ecriture dans
Docker). Il inspecte les conteneurs Kafka, identifie le repertoire
de stockage reel, releve les offsets si possible, liste les
checkpoints si possible, et rend une decision explicite :
MIGRATION POSSIBLE, DONNEES PERDUES, INCOHERENCE ou NON
VERIFIABLE. Exit 0 uniquement si MIGRATION POSSIBLE.

### Migration vers le nouveau volume nomme (non destructive)

Prealables : sauvegarde (`scripts/backup.sh`) et verification
(`scripts/kafka-migration-check.sh`) effectuees, decision
MIGRATION POSSIBLE.

```bash
# 1. Arreter Kafka (verifier l'arret) :
docker stop parking-kafka
docker inspect -f '{{.State.Status}}' parking-kafka   # attendu : exited

# 2. Copier les donnees de l'ancien repertoire vers le nouveau volume.
#    <ancien_volume_ou_repertoire> est indique par le rapport de
#    sauvegarde (etape 8) ou par kafka-migration-check.sh.
docker run --rm -v <ancien_volume>:/ancien:ro \
  -v smart-parking-bigdata_kafka_data:/nouveau alpine \
  sh -c "cp -a /ancien/. /nouveau/"

#    Si les donnees etaient dans le stockage du conteneur :
docker cp parking-kafka:/tmp/kraft-combined-logs <dossier_temporaire>/
docker run --rm -v smart-parking-bigdata_kafka_data:/nouveau \
  -v <dossier_temporaire>:/ancien:ro alpine \
  sh -c "cp -a /ancien/kraft-combined-logs/. /nouveau/"

# 3. Verifier le contenu copie (meta.properties present, cluster.id conserve) :
docker run --rm -v smart-parking-bigdata_kafka_data:/data:ro alpine \
  sh -c "ls -la /data && cat /data/meta.properties"

# 4. Demarrer Kafka avec la V4 et verifier les offsets :
docker compose up -d kafka
docker exec smart-parking-bigdata-kafka /opt/kafka/bin/kafka-run-class.sh \
  kafka.tools.GetOffsetShell --broker-list localhost:9092 --topic places
```

Attention : si l'ancien repertoire etait `/tmp/kraft-combined-logs`
et le nouveau `/var/lib/kafka/data`, le contenu doit etre copie
A LA RACINE du nouveau volume (pas dans un sous-dossier).
Le `cluster.id` de `meta.properties` doit etre conserve : un
changement de `cluster.id` invalide les metadonnees KRaft.

## 5. Coherence offsets Kafka / checkpoints Spark

Les checkpoints de `kafka_to_bronze` sont dans
`s3a://bronze/checkpoints/kafka_to_bronze/` (MinIO). Le script de
sauvegarde et le script de verification comparent, partition par
partition, le dernier offset du checkpoint et le dernier offset
du topic `places` :

- **OK** : offset checkpoint <= dernier offset Kafka pour chaque
  partition. La reprise est possible.
- **INCOHERENCE** : offset checkpoint > dernier offset Kafka, ou
  partition manquante d'un cote. Le topic a ete recree ou tronque
  apres le checkpoint (donnees perdues), ou le checkpoint est
  en avance sur le topic.
- **NON VERIFIABLE** : Kafka ou MinIO arrete, ou identifiants
  absents. Relancer la verification avec les services en cours.

### Procedure de reprise en cas d'incompatibilite

Ne JAMAIS supprimer ni reinitialiser un checkpoint sans
l'autorisation explicite de l'utilisateur. Les deux options
possibles, a choisir et a documenter :

**Option A — repartir de `earliest` (conserve l'historique Bronze).**

1. Sauvegarder le checkpoint existant (il est deja dans MinIO ;
   en faire une copie locale via `mc cp --recursive`).
2. Supprimer le checkpoint `bronze/checkpoints/kafka_to_bronze/`
   (apres sauvegarde).
3. Relancer `kafka_to_bronze` : la lecture repart de `earliest`,
   les evenements sont re-ecrits en Bronze (doublons possibles).
4. La deduplication en Silver (sur `event_id`) elimine les
   doublons en aval. Verifier les comptes en Silver apres le run.

**Option B — repartir d'un topic vide (perte de l'historique Kafka).**

1. Accepter la perte des donnees Kafka (les checkpoints Spark
   dans MinIO Bronze restent la reference pour l'historique
   deja traite).
2. Conserver les checkpoints tels quels ; le simulateur
   regenerera des evenements.
3. Noter le choix et la date dans le rapport de test.

Dans les deux cas, verifier apres reprise : offsets du topic,
contenu Bronze, comptes Silver (100 places), puis relancer le DAG.

## 6. Recuperer le dashboard Grafana

Le dashboard original vit dans le volume `grafana_data` de
l'ancienne installation. Procedure non destructive :

```bash
bash scripts/backup.sh   # exporte le dashboard (titre exact)
# ou, manuellement :
# Grafana > Dashboard > Share > Export > Save to file
# -> grafana/dashboards/smart-parking.json
# puis : python3 scripts/fix-dashboard-uid.py grafana/dashboards/smart-parking.json
```

Si Grafana est arrete, le demarrer d'abord (`docker start
parking-grafana`) puis relancer la sauvegarde : l'export echoue
explicitement sinon (le script ne choisit pas un autre dashboard,
et ne demarre jamais Grafana lui-meme).

Le fichier `grafana/dashboards-modele/smart-parking.MODELE.json` est un
MODELE de secours, nomme explicitement comme tel : il ne doit
JAMAIS etre presente comme le dashboard original. Il se trouve
dans un repertoire **non surveille** par le provisioning Grafana :
son activation est explicite (copie uniquement si
`grafana/dashboards/smart-parking.json` est absent, voir
`grafana/dashboards/README.md`).

## 7. Tester une restauration sur une installation isolee

```bash
bash scripts/test-isolated-install.sh
```

Le test isole utilise des volumes neufs. Pour tester une
restauration :

1. Lancer le test isole (il cree une installation de test
   `parking-test-<horodatage>`).
2. Dans l'installation de test, restaurer un volume depuis une
   archive (section 2, en remplacant le nom du volume par
   `parking-test-<horodatage>_<volume>`) ou restaurer PostgreSQL
   depuis le pg_dump (section 3, avec le conteneur de test).
3. Lancer `bash scripts/test-pipeline.sh` dans l'installation
   de test.
4. Verifier que l'installation de reference n'a pas ete modifiee
   (`docker ps -a`, etats et montages inchanges).

Ne jamais tester une restauration directement sur l'installation
de reference sans sauvegarde prealable et sans confirmation
explicite.

## 8. Secrets dans l'historique Git

Si `.env` a deja ete committe (verifie par
`scripts/verify-no-secrets.sh`, qui signale le probleme sans
rien reecrire) :

1. **Ne pas** reecrire l'historique sans decision explicite.
2. Changer TOUS les mots de passe concernes (voir
   `SECURITY_ROTATION.md`) : un secret dans l'historique reste
   valable tant qu'il n'est pas change.
3. Apres accord explicite, reecrire l'historique avec
   `git filter-repo --path .env --invert-paths` (ou BFG
   `bfg --delete-files .env`), puis forcer le push sur le depot
   distant (en accord avec les autres membres, car cela reecrit
   l'historique partage).
