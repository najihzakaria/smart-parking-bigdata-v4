# Securisation et rotation des identifiants

## Ce qui est corrige dans cette version (V4)

- `.gitignore` a la racine du projet (il n'existait que dans `airflow/`).
  Le fichier `.env` de la racine est donc maintenant ignore par Git.
- `.env.example` ne contient que des placeholders (`CHANGE_ME_...`).
  Chaque variable sensible est verifiee individuellement par
  `scripts/verify-no-secrets.sh` (pas un seul placeholder pour tout
  le fichier). Les 4 mots de passe doivent etre differents et
  contenir au moins 12 caracteres (verifie par `scripts/check-env.sh`).
- Les 6 scripts Spark lisent les secrets dans les variables
  d'environnement (`os.environ[...]`) : aucun mot de passe en dur
  dans le code Python.
- `docker-compose.yml` lit les secrets depuis `${...}` (fichier `.env`)
  et REFUSE de demarrer si un secret obligatoire est absent
  (`${VAR:?message}`). Plus de valeur par defaut faible (`admin`).
- Grafana lit PostgreSQL avec un compte dedie en lecture seule
  (`grafana_reader`, voir `init/grafana-reader.sql`), pas avec le
  compte administrateur `parkingadmin`. Les droits sont reappliques
  a chaque export (voir `spark/export_to_postgres.py`).
- Les `__pycache__/` ont ete supprimes de l'archive a publier.
- Tous les ports exposes sont lies a `127.0.0.1` (localhost) uniquement.
  PostgreSQL n'a pas de port publie.
- **V4 — script de rotation reecrit** (`scripts/rotate-passwords.sh`) :
  anciens / nouveaux identifiants dans des variables distinctes
  (OLD_* / NEW_*), rechargement des variables apres chaque
  modification du `.env`, aucun secret en argument de commande,
  verification TCP obligatoire (nouveau accepte / ancien refuse),
  fichier d'etat avec section RECUPERATION, message final
  `ROTATION INCOMPLETE` + exit non nul si un controle echoue.
- **V4 — MinIO** : procedure officielle (docs.min.io, "Rotate root
  credentials") — voir section 2. Le changement via la console
  n'est PAS une procedure validee dans ce projet.

## Regle d'or — ne jamais supprimer les volumes de reference

> **Ne pas executer `docker compose down -v` sur l'installation
> existante sans sauvegarde et sans decision explicite.**
> Cette commande supprime les 5 volumes (minio_data, postgres_data,
> grafana_data, airflow_data, kafka_data) et donc les donnees, les
> tables et le dashboard. De meme, ne jamais executer
> `docker system prune --volumes` ou `docker volume prune`.
>
> Avant toute modification : `bash scripts/backup.sh`
> (pg_dump logique + archives des volumes + export du dashboard).

La rotation ci-dessous est **non destructive** : elle change les
mots de passe dans les services ET dans le `.env`, sans supprimer
les donnees. La reinstallation complete (`down -v` + nouveaux
volumes) n'est acceptable que pour une installation de test ou
pour des donnees de demonstration regenerables — jamais comme
etape par defaut.

Un script interactif automatise cette procedure :

```bash
bash scripts/rotate-passwords.sh
```

Il demande chaque nouveau mot de passe (saisie masquee `read -s`,
vide = generation `openssl rand -base64 24`), applique la
rotation service par service, verifie chaque etape et s'arrete
immediatement en cas d'echec. Il ne declare jamais "rotation
reussie" si un controle obligatoire a echoue : le message final
est alors `ROTATION INCOMPLETE` et le code de sortie est non nul.

## Regles pour les nouveaux mots de passe

- Au moins 12 caracteres.
- Les 4 mots de passe doivent etre differents.
- Caracteres **refuses** : `$`, `` ` ``, `"`, `'`, espace,
  tabulation, retour a la ligne. Le script refuse ces mots de
  passe avec un message clair et redemande une saisie (les
  caracteres `$` et `` ` `` poseraient probleme dans les scripts
  shell et les fichiers `.env`).
- Caracteres **acceptes** : `+`, `/`, `=` des mots de passe
  generes par `openssl rand -base64` (aucun de ces caracteres
  n'est refuse).
- Aucun mot de passe n'est affiche par le script (ni en clair,
  ni en partie, ni encode) et aucun ne transite par les arguments
  visibles d'une commande (voir le detail par service ci-dessous).

## Fichier d'etat et sauvegarde de l'ancien .env

Pendant la rotation, le script ecrit
`backups/rotation-state-<date>.txt` (jamais commite, SANS mot
de passe) avec, pour chaque etape : `FAIT` / `ECHOUÉ` / `NON FAIT`,
et une section `RECUPERATION`.

Avant toute modification, l'ancien `.env` est copie dans
`backups/.env.avant-rotation-<date>` (permissions 600). Ce
fichier contient les ANCIENS mots de passe : il est SUPPRIME
automatiquement apres une rotation reussie (les anciens mots de
passe sont exposes, ils ne doivent pas trainer sur le disque)
et CONSERVE en cas d'echec, pour la recuperation (voir section 5).

## 1. PostgreSQL — parkingadmin

Changer le `.env` seul ne change PAS le mot de passe d'un compte
PostgreSQL existant : le mot de passe est stocke dans la base
(volume `postgres_data`). Il faut modifier le role EN BASE.

Ordre applique par le script (important pour la recuperation) :
1. Le nouveau mot de passe est ecrit dans le `.env`, puis les
   variables sont rechargees. Ainsi, si le script s'arrete
   ensuite, le nouveau mot de passe n'est pas perdu (il est
   dans le `.env`) et la modification en base peut etre rejouee.
2. Le role est modifie en base.
3. Le conteneur Spark est recree (nouveau mot de passe dans son
   environnement).
4. Verification TCP (voir ci-dessous).

Methode utilisee pour modifier le role (aucun secret en argv) :
le SQL est genere par Python (echappement sur du litteral) et
envoye via stdin pipe vers `psql` dans le conteneur :

```bash
# Exemple (le script fait cela automatiquement, ne pas copier
# un mot de passe en clair dans une commande) :
ROTATE_ROLE="parkingadmin" ROTATE_NEW_PASSWORD="<nouveau>" python3 - <<'PYEOF' \
  | docker exec -i smart-parking-bigdata-postgres psql -U parkingadmin \
      -d smart_parking -v ON_ERROR_STOP=1 --single-transaction
import os
role = os.environ["ROTATE_ROLE"]
pw = os.environ["ROTATE_NEW_PASSWORD"]
litteral = "'" + pw.replace("'", "''") + "'"
print("ALTER ROLE " + role + " WITH PASSWORD " + litteral + ";")
PYEOF
```

Puis recreer Spark (le mot de passe est lu depuis le `.env`) :

```bash
docker compose up -d --force-recreate spark
```

### Verifications obligatoires (TCP, bloquantes)

Les verifications passent par un client PostgreSQL ephemere sur
le reseau Compose (`docker run --rm --network
smart-parking-bigdata_default -e PGPASSWORD postgres:16-alpine
psql -h postgres ...`). `PGPASSWORD` est transmis par
l'environnement du conteneur ephemere (`-e PGPASSWORD` SANS
valeur), jamais en argument. Une connexion locale (`docker exec
psql`) ne suffit PAS : elle peut contourner l'authentification
par mot de passe (trust local).

1. **Nouveau mot de passe accepte** (teste en premier : cela
   prouve aussi que l'outillage Docker fonctionne) :
   connexion TCP `parkingadmin` avec le nouveau mot de passe,
   `SELECT 1;` doit reussir.
2. **Ancien mot de passe refuse** (teste ensuite) : la meme
   connexion avec l'ancien mot de passe doit ECHOUER. Si
   l'ancien mot de passe fonctionne encore, la rotation est
   declaree INCOMPLETE et le script s'arrete.

## 2. MinIO — root

Ne pas confondre :
- **Identifiants root** (`MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD`) :
  le compte super-utilisateur cree au demarrage du serveur.
  C'est ce qui est tourne ici.
- **Comptes utilisateurs** : comptes crees ensuite dans MinIO
  (console ou `mc admin user add`), avec leurs propres droits.
- **Access keys / comptes de service** : cles d'acces generees
  pour un utilisateur (`mc admin accesskey create`). Ce ne sont
  PAS les identifiants root : creer une access key ne change
  pas le mot de passe root.

### Methode officielle (docs.min.io, "Rotate root credentials")

Source : documentation officielle MinIO, page "Root Access
Settings" (docs.min.io) : garder `MINIO_ROOT_USER` inchange,
ne tourner que `MINIO_ROOT_PASSWORD` ; definir les nouvelles
valeurs a l'endroit ou les identifiants root ont ete definis
(ici : le fichier `.env`, repris par docker-compose.yml) ;
redemarrer les noeuds ensemble ; confirmer ensuite que les
nouveaux identifiants fonctionnent et que les anciens ne
fonctionnent plus (`mc alias set` puis `mc admin user list`).

Procedure appliquee par le script :
1. Nouveau mot de passe ecrit dans le `.env`
   (`MINIO_ROOT_PASSWORD`), variables rechargees.
2. Recreation CONTROLEE des conteneurs MinIO et Spark
   (volume `minio_data` conserve) :

```bash
docker compose up -d --force-recreate minio spark
```

3. Verification avec le NOUVEAU mot de passe : `mc alias set`
   puis `mc ls` des trois buckets (`bronze`, `silver`, `gold`).
   Les checkpoints Spark dans Bronze ne dependent pas du mot
   de passe : ils restent utilisables.
4. Verification avec l'ANCIEN mot de passe : `mc alias set`
   doit ECHOUER. Si l'ancien mot de passe fonctionne encore,
   la rotation est declaree INCOMPLETE.

### Methode via la console : non verifiee, non recommandee

Changer le mot de passe root via la console MinIO (menu
utilisateur > Change Password) n'est PAS une procedure validee
dans ce projet : elle n'est pas utilisee par le script et n'est
pas documentee comme une alternative fiable ici, car le mot de
passe root est defini par les variables d'environnement au
demarrage du serveur. Utiliser la methode officielle ci-dessus.

La suppression du volume MinIO n'est JAMAIS une solution. En
cas d'echec des deux verifications, restaurer depuis la
sauvegarde (voir section 5 et `docs/BACKUP_RESTORE.md`).

## 3. Grafana — deux mots de passe differents

Ne pas confondre :
- **Mot de passe administrateur Grafana** (`GRAFANA_ADMIN_PASSWORD`) :
  compte `admin` de l'interface Grafana. Il se change via l'API
  `PUT /api/user/password`. Le `.env` ne s'applique qu'a la
  PREMIERE initialisation (volume `grafana_data` vide).
- **Mot de passe PostgreSQL grafana_reader**
  (`GRAFANA_READER_PASSWORD`) : compte de lecture de la base.
  Il se change en base (voir ci-dessous), puis dans le `.env`.

### Compte grafana_reader

```bash
bash scripts/apply-postgres-reader.sh
```

Le script recree le conteneur PostgreSQL (volume conserve) pour
actualiser sa variable d'environnement, applique
`init/grafana-reader.sql` en utilisant la variable
`GRAFANA_READER_PASSWORD` deja presente DANS le conteneur
(expansion par le shell du conteneur, pas par celui de l'hote),
puis verifie par TCP : lecture des trois tables, droits
`SELECT=t, INSERT=f, UPDATE=f, DELETE=f`, role ni
superutilisateur, ni `createdb`, ni `createrole`.

Apres le changement, le conteneur Grafana est recree : le
provisioning reprend le nouveau mot de passe de la datasource
depuis son environnement.

### Administrateur Grafana

Le script change le mot de passe via l'API en Python
(`urllib` + `json.dumps`) : le JSON est construit par Python,
jamais par interpolation dans une chaine shell, et les mots de
passe transitent par les variables d'environnement du processus
Python, jamais par les arguments de `curl`. Ensuite :
1. Verification : authentification avec le NOUVEAU mot de passe
   (`GET /api/user` doit reussir).
2. Verification : authentification avec l'ANCIEN mot de passe
   doit etre refusee (HTTP 401/403).
3. Verification : connexion de la datasource
   (`GET /api/datasources/uid/postgres-smart-parking/health`
   doit repondre `{"status": "OK", ...}`).

Apres le changement, mettre a jour le `.env` avec la meme valeur
(pour que `scripts/backup.sh` puisse exporter le dashboard).

## 4. Airflow

L'admin Airflow (mode standalone) a ete genere au premier
demarrage : son mot de passe apparait dans les logs
(`docker compose logs airflow`). S'il a ete expose, le
renouveler manuellement (le script de rotation ne le fait pas
automatiquement) :

```bash
docker exec smart-parking-bigdata-airflow airflow users reset-password -u admin
```

Ne pas publier les logs contenant ce mot de passe.

## 5. Recuperation en cas de rotation partielle

Si le script s'arrete avec `ROTATION INCOMPLETE`, consulter
d'abord `backups/rotation-state-<date>.txt` (section
RECUPERATION + etat de chaque etape) et ne rien relancer au
hasard.

Procedure generale :
1. Identifier l'etape ECHOUEE dans le fichier d'etat.
2. Restaurer l'ancien `.env` si necessaire :

```bash
cp backups/.env.avant-rotation-<date> .env
```

3. Selon l'etape en echec :
   - **PostgreSQL** : remettre l'ancien mot de passe du role
     en base (methode de la section 1, avec l'ancienne valeur
     lue dans le fichier sauvegarde), puis recreer Spark :
     `docker compose up -d --force-recreate spark`.
   - **MinIO** : restaurer l'ancien `.env`, puis
     `docker compose up -d --force-recreate minio spark`.
   - **grafana_reader** : relancer
     `bash scripts/apply-postgres-reader.sh` (apres
     restauration de l'ancien `.env`), puis recreer Grafana.
   - **Admin Grafana** : le changer via l'interface
     (admin > Change password) ou via l'API, puis mettre a
     jour le `.env`.
4. Verifier avec `bash scripts/check-env.sh` puis
   `bash scripts/test-pipeline.sh` avant toute nouvelle tentative.
5. En cas de doute, restaurer les volumes depuis la sauvegarde
   creee a l'etape 0 (`docs/BACKUP_RESTORE.md`). Ne jamais
   supprimer un volume pour "reparer" une rotation.

Note : si le nouveau mot de passe a ete genere automatiquement
et que le script s'est arrete avant son ecriture dans le `.env`,
il est perdu — ce n'est pas bloquant : il suffit de relancer la
rotation avec un nouveau mot de passe (la modification d'un role
en base est idempotente et peut etre rejouee).

## 6. Verification finale

```bash
bash scripts/check-env.sh        # placeholders absents, mots de passe differents
bash scripts/verify-no-secrets.sh # aucun secret dans les fichiers publiables
bash scripts/test-pipeline.sh     # pipeline complet OK
```

Le script de rotation execute lui-meme `check-env.sh` puis
`test-pipeline.sh` a la fin : si l'un des deux echoue, la
rotation est declaree INCOMPLETE (exit non nul), meme si toutes
les rotations de service ont reussi.

Anciens mots de passe : ils ne doivent plus etre acceptes nulle
part (MinIO, PostgreSQL, Grafana). Si un ancien mot de passe
fonctionne encore quelque part, la rotation de ce service est
incomplete : recommencer l'etape correspondante.

## 7. Reinstallation complete (cas limite, donnees regenerables)

Uniquement si les donnees sont des donnees de demonstration
regenerables par le simulateur, et apres sauvegarde :

```bash
bash scripts/backup.sh
docker compose down -v   # SUPPRIME les donnees locales — a eviter par defaut
cp .env.example .env      # puis coller les nouveaux mots de passe
docker compose up -d --build
```

Les buckets sont recrees par `minio-init`, PostgreSQL recree la
base vide, puis il faut relancer la simulation et le pipeline.

## Limites et statut des tests

- Le SQL `init/grafana-reader.sql` a ete valide par un parseur
  SQL (pglast, 11 instructions reconnues) mais **pas execute
  sur une veritable instance PostgreSQL ici** (pas de Docker
  dans l'environnement de preparation) : statut NOT TESTED.
  Le test reel est `bash scripts/apply-postgres-reader.sh` sur
  la machine de demonstration.
- Le script `scripts/rotate-passwords.sh` lui-meme n'a **pas
  ete execute avec Docker ici** (syntaxe verifiee par
  `bash -n` uniquement) : statut NOT TESTED. Son execution
  reelle doit avoir lieu sur la machine de demonstration, avec
  sauvegarde prealable (etape 0 du script).
- La procedure MinIO ci-dessus est la procedure officielle
  documentee par MinIO (docs.min.io) ; son application sur
  l'installation de demonstration reste a effectuer et a
  verifier sur place (verifications nouveau / ancien integrees
  au script).

## Apres la rotation

- Ne plus jamais envoyer le `.env` (ni par ZIP, ni par message).
- Si un mot de passe est expose une nouvelle fois, le changer
  immediatement : un mot de passe expose reste valable tant qu'il
  n'est pas change, meme apres suppression du fichier.
- Les fichiers `ROTATION-*.txt` et `backups/` sont exclus du depot
  par `.gitignore`.
- Supprimer le fichier `backups/.env.avant-rotation-<date>` apres
  une rotation reussie (le script le fait automatiquement).
