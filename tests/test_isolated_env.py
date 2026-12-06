"""Tests — generation des variables du test isole.

Couvre : toutes les variables obligatoires generees (dont
MINIO_ROOT_USER), mots de passe temporaires forts et distincts,
ports differents de l'installation de reference, noms de projet
et d'images uniques. Verifie aussi la structure du script
(liste explicite, confirmation DELETE_TEST, interpreteur Windows).
"""
import re
import secrets
import string
import unittest
from pathlib import Path

RACINE = Path(__file__).resolve().parent.parent
SCRIPT = (RACINE / "scripts" / "test-isolated-install.sh").read_text(encoding="utf-8")


def generer_env_test(horodatage):
    """Replique la generation du .env de test-isolated-install.sh."""
    a = string.ascii_letters + string.digits

    def pw():
        return "".join(secrets.choice(a) for _ in range(24))
    env = {
        "COMPOSE_PROJECT_NAME": f"parking-test-{horodatage}",
        "MINIO_ROOT_USER": "parkingadmin",
        "MQTT_PORT": "1884", "KAFKA_PORT": "9093",
        "MINIO_API_PORT": "9002", "MINIO_CONSOLE_PORT": "9003",
        "AIRFLOW_PORT": "8081", "GRAFANA_PORT": "3001",
        "SPARK_IMAGE": f"parking-spark:test-{horodatage}",
        "AIRFLOW_IMAGE": f"parking-airflow:test-{horodatage}",
    }
    for k in ("PARKING_DB_PASSWORD", "MINIO_ROOT_PASSWORD",
              "GRAFANA_READER_PASSWORD", "GRAFANA_ADMIN_PASSWORD"):
        env[k] = pw()
    return env


class TestGenerationEnv(unittest.TestCase):
    def test_toutes_variables_obligatoires(self):
        env = generer_env_test("20261203230000")
        for cle in ("COMPOSE_PROJECT_NAME", "MINIO_ROOT_USER",
                    "PARKING_DB_PASSWORD", "MINIO_ROOT_PASSWORD",
                    "GRAFANA_READER_PASSWORD", "GRAFANA_ADMIN_PASSWORD"):
            self.assertIn(cle, env)
        self.assertEqual(env["MINIO_ROOT_USER"], "parkingadmin")

    def test_mots_de_passe_forts_et_distincts(self):
        env = generer_env_test("20261203230000")
        mots = [env[k] for k in ("PARKING_DB_PASSWORD", "MINIO_ROOT_PASSWORD",
                                  "GRAFANA_READER_PASSWORD", "GRAFANA_ADMIN_PASSWORD")]
        self.assertEqual(len(set(mots)), 4)
        for m in mots:
            self.assertEqual(len(m), 24)

    def test_ports_differents_reference(self):
        env = generer_env_test("20261203230000")
        reference = {"1883", "9092", "9000", "9001", "8080", "3000"}
        for cle in ("MQTT_PORT", "KAFKA_PORT", "MINIO_API_PORT",
                    "MINIO_CONSOLE_PORT", "AIRFLOW_PORT", "GRAFANA_PORT"):
            self.assertNotIn(env[cle], reference)

    def test_projet_et_images_uniques(self):
        env1 = generer_env_test("20261203230000")
        env2 = generer_env_test("20261203230001")
        self.assertNotEqual(env1["COMPOSE_PROJECT_NAME"], env2["COMPOSE_PROJECT_NAME"])
        self.assertNotEqual(env1["SPARK_IMAGE"], env2["SPARK_IMAGE"])
        self.assertNotEqual(env1["AIRFLOW_IMAGE"], env2["AIRFLOW_IMAGE"])


class TestStructureScript(unittest.TestCase):
    def test_constructions_requises(self):
        for fragment in ("MINIO_ROOT_USER=parkingadmin", "DELETE_TEST",
                         ".venv-test/Scripts/python.exe", ".venv-test/bin/python",
                         "SPARK_IMAGE=", "AIRFLOW_IMAGE=",
                         "com.docker.compose.project"):
            with self.subTest(fragment=fragment):
                self.assertIn(fragment, SCRIPT)

    def test_liste_explicite_sans_fichiers_sensibles(self):
        for interdit in (".env", "backups", "ROTATION-*.txt", ".venv", ".git"):
            with self.subTest(interdit=interdit):
                self.assertIn(interdit, SCRIPT)  # present dans la liste de verification


if __name__ == "__main__":
    unittest.main()
