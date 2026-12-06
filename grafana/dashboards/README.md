# Dashboard Grafana — a exporter

Le dashboard original (8 panels) n'etait pas present dans le ZIP
fourni : il vit pour l'instant uniquement dans le volume Docker
`grafana_data` de la machine ou le projet tourne.

**L'original n'a pas ete recupere ici** (pas d'acces a la machine,
au volume `grafana_data` ni au conteneur Grafana arrete). La
procedure de recuperation est decrite ci-dessous (section 2) :
elle doit etre executee sur la machine de demonstration.

## 1. Activation explicite du modele (secours uniquement)

Le modele de secours vit dans `grafana/dashboards-modele/`, un
repertoire NON surveille par le provisioning Grafana : il n'est
donc jamais charge automatiquement, et ne peut pas creer de
doublon avec le dashboard original.

Ne l'activer que si le dashboard original est absent :

```bash
# Dans Git Bash, a la racine du projet :
# 1. Verifier que l'original est bien absent (ne JAMAIS ecraser
#    un smart-parking.json existant) :
ls grafana/dashboards/smart-parking.json
#    -> doit echouer (fichier absent). Si le fichier existe,
#       NE PAS continuer : l'original est deja la.

# 2. Copier le modele dans le dossier provisionne :
cp grafana/dashboards-modele/smart-parking.MODELE.json grafana/dashboards/smart-parking.json

# 3. Corriger l'UID de la source de donnees (postgres-smart-parking) :
python3 scripts/fix-dashboard-uid.py grafana/dashboards/smart-parking.json

# 4. Redemarrer Grafana pour charger le dashboard :
docker compose restart grafana
```

Le modele contient 8 panels (total, libres, occupees, taux global,
taux par zone, libres/occupees par zone, evolution horaire avec
filtre couverture >= 80 %, predictions 24 h du DERNIER LOT COMPLET),
rafraichissement 1 minute, requetes SQL sur les 3 tables, UID de
dashboard `smart-parking-modele`, datasource `postgres-smart-parking`.
Il ne doit JAMAIS etre presente comme le dashboard original.

## 2. Recuperation du dashboard original (procedure locale, non destructive)

A executer sur la machine de demonstration (Windows 10, Docker
Desktop, Git Bash, dossier `C:\Users\pc\smart-parking-bigdata`).
Objectif : exporter le VERITABLE dashboard depuis l'ancien
conteneur Grafana (arrete), sans modifier l'installation existante.

```bash
# 0. Sauvegarde prealable (obligatoire) :
bash scripts/backup.sh

# 1. Demarrer UNIQUEMENT l'ancien conteneur Grafana (pas tout le
#    compose, pour ne pas toucher aux autres services) :
docker start parking-grafana
#    Attendre ~30 s, puis verifier :
docker ps --filter name=parking-grafana
curl -sf http://localhost:3000/api/health
#    Si le port 3000 est deja utilise par le Grafana V4, arreter
#    d'abord celui-ci : docker compose stop grafana

# 2. Exporter le dashboard via l'API (mot de passe admin Grafana
#    de l'ANCIENNE installation — celui de l'ancien .env ; ne pas
#    l'afficher a l'ecran, le saisir dans la commande) :
curl -sf -u "admin:<MOT_DE_PASSE_ADMIN_ANCIEN>" \
  "http://localhost:3000/api/search?query=Smart%20Parking"
#    Relever l'UID du dashboard dont le titre est exactement
#    "Smart Parking — Monitoring & Prediction" (ne pas prendre le
#    premier resultat si plusieurs dashboards correspondent).

curl -sf -u "admin:<MOT_DE_PASSE_ADMIN_ANCIEN>" \
  "http://localhost:3000/api/dashboards/uid/<UID>" \
  | python3 -c "import sys,json; print(json.dumps(json.load(sys.stdin)['dashboard'], indent=2))" \
  > grafana/dashboards/smart-parking.original.json

# 3. Conserver une copie originale (jamais modifiee) et adapter
#    une COPIE au provisioning V4 :
cp grafana/dashboards/smart-parking.original.json grafana/dashboards/smart-parking.json
python3 scripts/fix-dashboard-uid.py grafana/dashboards/smart-parking.json
#    Le script ne modifie QUE les references PostgreSQL (jamais les
#    sources internes Grafana) et ne re-ecrit pas l'original si la
#    sauvegarde existe deja. Deplacer ensuite la sauvegarde
#    smart-parking.original.json hors de grafana/dashboards/
#    (ex : backups/), sinon le provisioning chargerait deux fichiers.

# 4. Verifier : 8 panels, requetes SQL, UID de datasource :
python3 -c "import json; d=json.load(open('grafana/dashboards/smart-parking.json')); print('panels :', len(d['panels'])); print([p['title'] for p in d['panels']])"
#    Attendu : 8 panels. Verifier aussi que chaque requete SQL
#    porte sur parking_statistics, parking_hourly ou
#    parking_predictions, et que le panel predictions utilise le
#    dernier lot COMPLET (voir le modele pour la formule).

# 5. Arreter l'ancien conteneur Grafana (ne pas le laisser tourner
#    en parallele de la stack V4) :
docker stop parking-grafana

# 6. Redemarrer la stack V4 et verifier le dashboard :
docker compose up -d grafana
#    Ouvrir http://localhost:3000 : le dashboard original doit
#    s'afficher avec ses 8 panels et des donnees a jour.
```

En cas d'echec (mot de passe admin oublie, dashboard introuvable,
JSON invalide) : ne pas forcer, ne pas inventer un dashboard.
Utiliser le modele (section 1) en attendant, et noter l'echec
dans le rapport de test.

## 3. Exporter le dashboard depuis la stack V4 (une fois en place)

1. Ouvrir Grafana : http://localhost:3000
2. Ouvrir le dashboard Smart Parking.
3. En haut a droite : **Share > Export > Save to file** (ou **View JSON** puis copier).
4. Enregistrer le fichier ici sous le nom :
   `grafana/dashboards/smart-parking.json`

Au prochain `docker compose up`, Grafana le chargera automatiquement
grace au provisioning (`grafana/provisioning/dashboards/dashboard.yaml`).

Tant que ce fichier est absent, Grafana demarre vide : c'est normal,
le pipeline (Spark -> PostgreSQL) fonctionne sans lui.
