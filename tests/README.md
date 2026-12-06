# Tests unitaires — Smart Parking Big Data (V4)

Lancer depuis la racine du projet :

```bash
python3 -m unittest discover -s tests -v
```

## Contenu

- `test_bridge_validation.py` : validation des messages IoT (import reel
  de `kafka/mqtt_to_kafka.py`) — places P001 a P100, messages invalides.
- `test_hourly_reference.py` : algorithme des statistiques horaires
  (implementation de reference en Python pur + structure du script Spark)
  — heure sans evenement, place jamais observee, changements multiples,
  doublons, heure courante incomplete.
- `test_prediction_logic.py` : unicite des lots ML, retries, R2 indefini,
  bornes, 96 predictions, horizon glissant.
- `test_grafana_uid.py` : correction des UID Grafana (script reel sur un
  dashboard factice) + conformite du dashboard modele.
- `test_publish_rules.py` : regles de publication (mode `--check-only`
  dans des depots Git temporaires) — `.env.example` accepte, `.env`
  refuse, sauvegardes et fichiers de rotation refuses.
- `test_secrets_env.py` : `check-env.sh` et `verify-no-secrets.sh`
  (cas valides et invalides, codes de sortie), `load-env.py`.
- `test_isolated_env.py` : generation des variables du test isole
  (toutes les variables obligatoires, mots de passe distincts, ports
  differents, noms uniques).

## Limites honnetes

- Les tests Spark sont des tests de reference et de structure : l'execution
  Spark reelle (avec Hudi) n'est pas disponible dans cet environnement.
  Le test reel est `bash scripts/test-pipeline.sh` sur la machine de
  demonstration (Docker).
- Les tests PostgreSQL reels (grafana_reader, swap transactionnel) sont
  documentes dans `docs/TEST_REPORT.md` (executes avec PostgreSQL 16 local).
