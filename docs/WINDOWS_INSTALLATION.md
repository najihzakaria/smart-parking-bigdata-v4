# Installation Windows — Smart Parking Big Data

Environnement cible : Windows 10, Docker Desktop, dossier
`C:\Users\pc\smart-parking-bigdata`.

## 1. Prerequis

| Outil | Verification |
| --- | --- |
| Docker Desktop | `docker --version` et `docker compose version` (CMD ou PowerShell) |
| Python 3.11+ | `python --version` (simulateur + passerelle, sur l'hote) |
| Git | `git --version` |
| Git Bash | fourni avec Git (pour les scripts `.sh`) |
| curl | fourni avec Git Bash (pour les tests Grafana) |

Docker Desktop doit tourner en mode **conteneurs Linux**
(par defaut). Allouer au moins 4 Go de RAM a Docker Desktop
(Settings > Resources) et prevoir au moins 10 Go d'espace
disque libre (images Spark / Airflow / Kafka / PostgreSQL /
Grafana / MinIO + volumes de donnees).

**Git Bash est obligatoire pour les scripts `.sh`** (backup,
tests, publication). CMD et PowerShell ne peuvent pas executer
les scripts `.sh` directement. Les commandes Python
(`python simulateur...`) fonctionnent dans CMD, PowerShell et
Git Bash.

**Chemins avec espaces** : eviter les dossiers contenant des
espaces (ex : `C:\Users\pc\smart-parking-bigdata` est correct).
Git Bash convertit les chemins Windows en chemins Unix
(`/c/Users/pc/...`) : les scripts du projet utilisent des chemins
relatifs, donc aucun probleme. Les scripts qui montent des
volumes Docker definissent `MSYS_NO_PATHCONV=1` pour empecher
Git Bash de convertir les chemins des montages (`-v
nom_volume:/chemin`) ; ne pas le retirer.

**Encodage** : les fichiers sont en UTF-8, fins de ligne LF pour
les scripts (garanties par `.gitattributes`). Si Git modifie les
fins de ligne, verifier avec `file scripts/*.sh` dans Git Bash.

## 2. Installation (Git Bash)

```bash
cd /c/Users/pc/smart-parking-bigdata

# 1. Creer le fichier des secrets (NE JAMAIS le committer)
cp .env.example .env
#    Editer .env (notepad .env) : remplacer les 4 placeholders
#    CHANGE_ME_... par des mots de passe forts et differents (>= 12 caracteres).
#    Generation (PowerShell) :
#      [Convert]::ToBase64String((1..18 | ForEach-Object { Get-Random -Maximum 256 }))

# 2. Verifier la configuration (sans afficher les secrets)
bash scripts/check-env.sh

# 3. Sauvegarder AVANT toute recreation (installation existante)
bash scripts/backup.sh

# 4. Construire les images Spark et Airflow, demarrer les services
docker compose up -d --build

# 5. Verifier que les 7 services permanents tournent
docker compose ps
#    minio-init doit etre en etat "exited (0)".

# 6. Dependances Python de l'hote (simulateur + passerelle)
python -m venv .venv
.venv\Scripts\activate        # dans CMD / PowerShell
#    ou, dans Git Bash : source .venv/Scripts/activate
pip install -r requirements.txt
```

## 3. Installation (CMD) — etapes sans script shell

```cmd
cd C:\Users\pc\smart-parking-bigdata
copy .env.example .env
REM Editer .env avec notepad .env
docker compose up -d --build
docker compose ps
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
```

Les verifications (`check-env.sh`, `backup.sh`, `test-pipeline.sh`)
doivent etre lancees dans **Git Bash** (voir section 2).

## 4. Installation (PowerShell)

```powershell
cd C:\Users\pc\smart-parking-bigdata
Copy-Item .env.example .env
# Editer .env : notepad .env
docker compose up -d --build
docker compose ps
python -m venv .venv
.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

Si PowerShell refuse l'activation du venv (politique d'execution) :
`Set-ExecutionPolicy -Scope CurrentUser RemoteSigned` (une fois),
ou utiliser CMD / Git Bash a la place.

## 5. Lancement du pipeline

Git Bash (2 fenetres) :

```bash
# Fenetre 1 — passerelle MQTT -> Kafka
python kafka/mqtt_to_kafka.py

# Fenetre 2 — simulateur IoT (100 places, 1 evenement toutes les 2 s)
python simulator/parking_simulator.py
```

CMD (2 fenetres) :

```cmd
python kafka\mqtt_to_kafka.py
python simulator\parking_simulator.py
```

Activer le DAG `smart_parking_pipeline` dans Airflow :
http://localhost:8080 (mot de passe admin dans les logs :
`docker compose logs airflow` au premier demarrage).

## 6. Verification

```bash
# Dans Git Bash :
bash scripts/test-pipeline.sh
# Test complet : infrastructure, ingestion, MinIO, DAG, PostgreSQL,
# statistiques horaires, predictions (96), Grafana.
# Resultat attendu : PASS partout, code de sortie 0.
```

## 7. Arret sans perte de donnees

```bash
docker compose stop        # arrete les conteneurs, conserve les volumes
# NE JAMAIS faire : docker compose down -v  (supprime les volumes)
```

Pour redemarrer : `docker compose up -d`.

## 8. Depannage Windows

| Probleme | Solution |
| --- | --- |
| `docker: command not found` | Docker Desktop n'est pas demarre ou pas dans le PATH. Redemarrer Docker Desktop. |
| Port deja utilise (1883, 9092, ...) | Arreter l'ancienne installation ou changer les ports dans `.env` (MQTT_PORT, ...). |
| `permission denied` sur docker.sock (Airflow) | Verifier `docker compose logs airflow` : l'entrypoint doit afficher la verification reelle `gosu airflow docker ps`. Si elle echoue, le conteneur s'arrete avec une erreur explicite (c'est voulu). Ne pas faire `chmod 777`. |
| Fins de ligne CRLF dans un script | `dos2unix scripts/*.sh` dans Git Bash, ou verifier `.gitattributes`. |
| `python : commande introuvable` dans Git Bash | Utiliser `python` (alias de `py`) ou installer Python avec "Add to PATH". |
| Le DAG reste en `queued` | Verifier le Scheduler Airflow (`docker compose logs airflow`) et que le conteneur Spark tourne. |
| Grafana vide | Exporter le dashboard (voir `docs/BACKUP_RESTORE.md`, section 6) ou utiliser le modele `grafana/dashboards-modele/smart-parking.MODELE.json` (activation explicite uniquement, voir `grafana/dashboards/README.md`). |
