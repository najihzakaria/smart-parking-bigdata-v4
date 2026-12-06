#!/usr/bin/env python3
# Charge .env sans expansion shell (les mots de passe contenant $ ` " '
# ou des espaces restent litteraux) et exporte les variables en les
# citant correctement pour bash. Usage dans les scripts shell :
#   eval "$(python3 scripts/load-env.py)"
# Sans .env : affiche les valeurs par defaut derivees et avertit.
import os, shlex, sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
ENV_FILE = ROOT / ".env"

values = {}
if ENV_FILE.exists():
    for raw in ENV_FILE.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, val = line.split("=", 1)
        key = key.strip()
        if key.startswith("export "):
            key = key[len("export "):].strip()
        val = val.strip()
        if len(val) >= 2 and val[0] == val[-1] and val[0] in ('"', "'"):
            val = val[1:-1]
        values[key] = val
else:
    print("echo 'AVERTISSEMENT : .env introuvable, valeurs par defaut utilisees.' >&2", file=sys.stderr)

project = values.get("COMPOSE_PROJECT_NAME", "smart-parking-bigdata")
defaults = {
    "COMPOSE_PROJECT_NAME": project,
    "MQTT_PORT": values.get("MQTT_PORT", "1883"),
    "KAFKA_PORT": values.get("KAFKA_PORT", "9092"),
    "MINIO_API_PORT": values.get("MINIO_API_PORT", "9000"),
    "MINIO_CONSOLE_PORT": values.get("MINIO_CONSOLE_PORT", "9001"),
    "AIRFLOW_PORT": values.get("AIRFLOW_PORT", "8080"),
    "GRAFANA_PORT": values.get("GRAFANA_PORT", "3000"),
    "MQTT_HOST": values.get("MQTT_HOST", "localhost"),
    "MQTT_TOPIC": values.get("MQTT_TOPIC", "parking/places"),
    "KAFKA_TOPIC": values.get("KAFKA_TOPIC", "places"),
    "KAFKA_BROKER": values.get("KAFKA_BROKER", "localhost:9092"),
}
for k, v in defaults.items():
    values.setdefault(k, v)

# Noms de conteneurs derives du nom de projet (sauf surcharge explicite).
for svc in ["mosquitto", "kafka", "minio", "minio-init", "spark", "airflow", "grafana", "postgres"]:
    key = f"{svc.upper().replace('-', '_')}_CONTAINER"
    values.setdefault(key, f"{project}-{svc}")
values.setdefault("SPARK_CONTAINER", values["SPARK_CONTAINER"])
values.setdefault("POSTGRES_CONTAINER", values["POSTGRES_CONTAINER"])
values.setdefault("MINIO_CONTAINER", values["MINIO_CONTAINER"])
values.setdefault("AIRFLOW_CONTAINER", values["AIRFLOW_CONTAINER"])
values.setdefault("GRAFANA_CONTAINER", values["GRAFANA_CONTAINER"])

for key in sorted(values):
    print(f"export {key}={shlex.quote(values[key])}")
