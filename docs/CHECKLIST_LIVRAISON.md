# Checklist de livraison et de demonstration

A cocher dans l'ordre, sur la machine de demonstration.

## Ce qui a reellement ete corrige (par l'agent, dans cette version — V4)

- [x] Sauvegarde : anciens conteneurs identifies par noms reels et montages ; donnees Kafka reellement sauvegardees ; coherence offsets/checkpoints ; SHA-256 corrige ; sauvegarde a chaud refusee apres un arret en echec ; mot de passe Grafana hors des arguments ; `.original.json` retire du dossier provisionne. Nouveau script `kafka-migration-check.sh` (lecture seule, decision explicite).
- [x] Rotation : OLD_*/NEW_* distincts, rechargement des variables apres chaque mise a jour du `.env`, plus aucun secret en argument, validateur de mots de passe, fichier d'etat + procedure de recuperation, verifications TCP nouveau OK / ancien refuse ; procedure MinIO officielle (docs.min.io).
- [x] Airflow : Dockerfile termine en `USER root`, entrypoint dynamique (GID du socket, verification `gosu airflow docker ps`), `timeout 1200` dans le DAG, `SPARK_CONTAINER` verifie au chargement.
- [x] Test isole : `MINIO_ROOT_USER` genere, chemin Python Windows, liste explicite de copie, images de test distinctes, confirmation `DELETE_TEST`.
- [x] Test du pipeline : test strict (evenements de test identifiables, etat avant/apres, dernier lot complet, health datasource Grafana, 8 panels, original vs modele).
- [x] Statistiques horaires : serie horaire continue (cap 60 jours), `places_inconnues`, colonnes additives.
- [x] ML hybride : `batch_id` unique par run, criteres de qualite **par zone**, R2 indefini = None, premiere prediction = prochaine heure entiere.
- [x] Export PostgreSQL : 3 stagings verifies d'abord, puis **une seule transaction** pour les 3 swaps, ROLLBACK explicite.
- [x] Grafana : modele deplace vers `grafana/dashboards-modele/` (non surveille), UID de dashboard corrige, panel 8 = dernier lot complet.
- [x] Publication GitHub : regex corrigee (`.env.example` autorise), contenu stage / fichiers suivis / historique verifies, mode `--check-only`.
- [x] Secrets/env : scan de l'index et de l'historique, anciens secrets, verification croisee `.env` / `.env.example`, exclusion de `tests/` de l'heuristique.
- [x] Passerelle : booleen JSON refuse pour `occupied`.
- [x] Tests unitaires : 50 tests dans `tests/` (voir ci-dessous).
- [x] Documentation complete (README, ARCHITECTURE, BACKUP_RESTORE, WINDOWS_INSTALLATION, LOCAL_ACTIONS, TEST_REPORT, CHANGES, CHANGELOG, RAPPORT_V4, VALIDATION_V4).

## Ce qui a reellement ete teste (avec preuve, voir docs/TEST_REPORT.md)

- [x] Syntaxe Python de tous les scripts (py_compile).
- [x] Syntaxe shell de tous les scripts (bash -n / sh -n).
- [x] YAML de docker-compose.yml et du provisioning Grafana.
- [x] JSON du dashboard modele (8 panels) et script fix-dashboard-uid.
- [x] Installation des dependances Python figees (paho-mqtt 2.2.0, confluent-kafka 2.16.2).
- [x] Execution locale du simulateur (mode test, seed 42) et validation des messages de la passerelle.
- [x] Simulateur live contre Mosquitto reel (105 messages recus, 100 places distinctes, 4 zones, 0 invalide).
- [x] PostgreSQL 16 reel : `grafana-reader.sql` (creation + idempotence), authentification TCP, mot de passe avec caracteres speciaux, droits SELECT=t / INSERT=f, default privileges, swap transactionnel (commit + echec simule avec ancienne table conservee).
- [x] 50 tests unitaires (`python3 -m unittest discover -s tests`) : 50/50 PASS.
- [x] `check-env.sh` et `verify-no-secrets.sh` sur une copie avec `.env` genere (cas valide et invalide).
- [x] `publish-github.sh --check-only` (`.env.example` accepte, `.env` / sauvegardes / rotation refuses).
- [x] Absence des secrets du `.env` original dans l'arborescence finale.

## Ce qui fonctionne avec preuve

- [x] Voir la section precedente : chaque element coche a une preuve dans `docs/TEST_REPORT.md` (commandes et resultats observes).

## Ce qui reste a tester (obligatoire, sur la machine de demonstration)

- [ ] Build des images Spark et Airflow (`docker compose up -d --build`).
- [ ] Demarrage des 7 services + `minio-init` en succes.
- [ ] Buckets bronze / silver / gold.
- [ ] Simulateur + passerelle (evenements reels vers Kafka).
- [ ] DAG : 6 taches en Success (`bash scripts/test-pipeline.sh`).
- [ ] 3 tables PostgreSQL actualisees, 100 places, 96 predictions du lot courant.
- [ ] Dashboard Grafana (8 panels) avec le compte `grafana_reader`.
- [ ] Sauvegarde + restauration sur installation isolee (`bash scripts/test-isolated-install.sh`).

## Ce qui necessite obligatoirement mon intervention locale

- [ ] Sauvegarde des anciens volumes (`bash scripts/backup.sh`).
- [ ] Export du dashboard Grafana original.
- [ ] Creation du `.env` local (et rotation des identifiants exposes).
- [ ] Application du compte `grafana_reader` (`bash scripts/apply-postgres-reader.sh`).
- [ ] Tests Docker (voir ci-dessus).
- [ ] Publication GitHub (`bash scripts/publish-github.sh`, autorisation explicite).

## Avant la soutenance

- [ ] `bash scripts/backup.sh` — volumes + dashboard sauvegardes.
- [ ] `bash scripts/check-env.sh` — `.env` complet, mots de passe differents.
- [ ] `bash scripts/verify-no-secrets.sh` — aucun secret dans les fichiers publiables.
- [ ] `bash scripts/publish-github.sh` — depot distant verifie, `.env` absent sur GitHub.
- [ ] `grafana/dashboards/smart-parking.json` present (sinon, exporter puis `python3 scripts/fix-dashboard-uid.py`).
- [ ] `bash scripts/test-isolated-install.sh` realise au moins une fois (reproductibilite).

## Demonstration (ordre suggere)

1. `docker compose ps` — 7 services permanents en cours, `minio-init` termine.
2. Lancer la passerelle puis le simulateur (2 terminaux).
3. MinIO Console (http://localhost:9001) — buckets bronze / silver / gold.
4. Airflow (http://localhost:8080) — declencher `smart_parking_pipeline`, montrer les 6 taches en Success.
5. PostgreSQL via `docker exec` — `SELECT count(*) FROM parking_predictions;` (attendu : 96 dans le lot courant).
6. Grafana (http://localhost:3000) — 8 panels : total 100, libres / occupees, taux global, taux par zone, comparaison par zone, evolution horaire (filtre couverture >= 80 %), prediction 24 h.

## Checklist des captures d'ecran (preuves de validation academique)

Ne jamais generer de fausses captures d'ecran : chaque capture doit
provenir d'une execution reelle sur la machine de demonstration.

1. Arborescence finale du projet (`tree` / explorateur).
2. Construction de l'image Spark (`docker compose build spark`).
3. Construction de l'image Airflow.
4. Conteneurs actifs (`docker compose ps`).
5. Simulateur IoT en cours (evenements JSON).
6. Passerelle MQTT-Kafka (messages transmis).
7. Topic Kafka `places` (liste + offsets).
8. Les trois buckets MinIO (console).
9. Donnees Bronze (fichiers `parking_events/`).
10. Table Silver (`parking_places`, 100 lignes).
11. Tables Gold (`parking_statistics`, `parking_hourly`, `parking_predictions`).
12. Resultats Spark (logs des 6 taches).
13. Statistiques horaires (avec couverture et `heure_complete`).
14. Entrainement du modele ML (logs : source, RMSE, MAE, R2).
15. Metriques reellement calculees (ne pas presenter les metriques synthetiques comme reelles).
16. Les 96 predictions courantes (requete SQL par `batch_id`).
17. DAG Airflow (graphe).
18. Les six taches en Success.
19. Les trois tables PostgreSQL (requetes SQL).
20. Resultats des tests de coherence (`bash scripts/test-pipeline.sh`, recapitulatif).
21. Dashboard Grafana complet (8 panels).
22. Compte de lecture PostgreSQL (`has_table_privilege`, SELECT=t, INSERT=f).
23. Sauvegardes (`backups/<date>/BACKUP_REPORT.md`, SHA-256).
24. Resultat du test d'installation isolee.
25. Depot GitHub final (sans `.env`).

## Questions probables (et reponses honnetes)

- **Les predictions viennent-elles des donnees du parking ?**
  Seulement si `source_donnees = "pipeline"` (historique >= 14 jours).
  Sinon, elles viennent de l'historique synthetique (secours) : c'est
  une limite explicite du projet (voir README, section 18).
- **Pourquoi les statistiques horaires lisent-elles Bronze et pas Silver ?**
  `parking_hourly.py` reapplique le nettoyage sur les evenements
  bruts Bronze, avec report du dernier etat connu. C'est un choix
  d'implementation, documente dans `docs/ARCHITECTURE.md`.
- **C'est du temps reel ?**
  Non : traitement periodique, Airflow toutes les 15 minutes,
  streaming Spark en mode `availableNow`, rafraichissement Grafana 1 minute.
- **Pourquoi Grafana n'utilise-t-il pas le compte admin PostgreSQL ?**
  Principe du moindre privilege : Grafana utilise `grafana_reader`
  (SELECT uniquement), cree par `init/grafana-reader.sql`.
- **Que se passe-t-il si on fait `docker compose down -v` ?**
  Suppression des 5 volumes et de toutes les donnees. A ne jamais
  faire sur l'installation de reference sans sauvegarde.
- **Le mot de passe MinIO / PostgreSQL a-t-il ete change apres exposition ?**
  Oui / non (selon le cas) — decrire la rotation non destructive
  de `SECURITY_ROTATION.md`.
