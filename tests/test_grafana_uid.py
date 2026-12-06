"""Tests — correction des UID Grafana (scripts/fix-dashboard-uid.py).

Couvre : seules les references PostgreSQL sont modifiees, les
datasources internes Grafana sont preservees, sauvegarde de
l'original, nombre de panels signale.
"""
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

RACINE = Path(__file__).resolve().parent.parent
SCRIPT = RACINE / "scripts" / "fix-dashboard-uid.py"


def dashboard_factice():
    return {"id": 5, "title": "Test", "panels": [
        {"id": 1, "title": "P1", "datasource": {"type": "postgres", "uid": "ancien-uid"},
         "targets": [{"refId": "A", "datasource": {"type": "postgres", "uid": "ancien-uid"}}]},
        {"id": 2, "title": "P2", "datasource": {"type": "grafana", "uid": "__expr__"},
         "targets": [{"refId": "A", "datasource": {"type": "grafana", "uid": "__expr__"}}]},
        {"id": 3, "title": "P3", "datasource": {"type": "postgres", "uid": "postgres-smart-parking"},
         "targets": [{"refId": "A", "datasource": {"type": "postgres", "uid": "postgres-smart-parking"}}]},
    ]}


class TestFixUid(unittest.TestCase):
    def test_seules_references_postgres_modifiees(self):
        with tempfile.TemporaryDirectory() as tmp:
            chemin = Path(tmp) / "dash.json"
            chemin.write_text(json.dumps(dashboard_factice()), encoding="utf-8")
            res = subprocess.run([sys.executable, str(SCRIPT), str(chemin)],
                                 capture_output=True, text=True)
            self.assertEqual(res.returncode, 0, res.stderr)
            d = json.loads(chemin.read_text(encoding="utf-8"))
            self.assertEqual(d["panels"][0]["datasource"]["uid"], "postgres-smart-parking")
            self.assertEqual(d["panels"][0]["targets"][0]["datasource"]["uid"], "postgres-smart-parking")
            self.assertEqual(d["panels"][1]["datasource"]["uid"], "__expr__")  # interne inchange
            self.assertEqual(d["panels"][2]["datasource"]["uid"], "postgres-smart-parking")
            self.assertIsNone(d["id"])
            self.assertTrue(chemin.with_suffix(".original.json").exists())

    def test_dashboard_modele_conforme(self):
        modele = json.loads((RACINE / "grafana" / "dashboards-modele" / "smart-parking.MODELE.json").read_text(encoding="utf-8"))
        self.assertEqual(len(modele["panels"]), 8)
        self.assertEqual(modele["uid"], "smart-parking-modele")
        for p in modele["panels"]:
            self.assertEqual(p["datasource"]["uid"], "postgres-smart-parking")
        # Panel 8 : dernier lot COMPLET (96 lignes).
        sql8 = modele["panels"][7]["targets"][0]["rawSql"]
        self.assertIn("COUNT(*)=96", sql8.replace(" ", ""))
        self.assertIn("HAVING", sql8)


if __name__ == "__main__":
    unittest.main()
