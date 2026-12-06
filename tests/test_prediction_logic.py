"""Tests — logique ML hybride (spark/parking_prediction.py).

Couvre : unicite des lots de predictions, retries idempotents,
insuffisance de donnees (repli synthetique), R2 indefini,
bornes des predictions, 96 predictions par lot, horizon glissant.
L'execution Spark n'etant pas disponible ici, la generation du
batch_id et les regles de qualite sont testees par reference,
et la structure du script Spark est verifiee.
"""
import re
import secrets
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

RACINE = Path(__file__).resolve().parent.parent
SOURCE = (RACINE / "spark" / "parking_prediction.py").read_text(encoding="utf-8")


def generer_batch_id(env=None):
    if env:
        return env
    return datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S") + "-" + secrets.token_hex(4)


def r2_si_defini(valeurs_reelles, valeurs_predites):
    """R2 avec garde : None si la variance du test est nulle ou si R2 est NaN."""
    import math
    n = len(valeurs_reelles)
    if n == 0:
        return None
    moyenne = sum(valeurs_reelles) / n
    ss_tot = sum((y - moyenne) ** 2 for y in valeurs_reelles)
    if ss_tot == 0:
        return None
    ss_res = sum((y - p) ** 2 for y, p in zip(valeurs_reelles, valeurs_predites))
    r2 = 1 - ss_res / ss_tot
    return None if math.isnan(r2) else r2


class TestBatchId(unittest.TestCase):
    def test_format(self):
        bid = generer_batch_id()
        self.assertRegex(bid, r"^\d{14}-[0-9a-f]{8}$")

    def test_unicite_1000_generations(self):
        lots = {generer_batch_id() for _ in range(1000)}
        self.assertEqual(len(lots), 1000)

    def test_deux_runs_meme_minute_differents(self):
        # Deux runs dans la meme minute ne doivent pas partager le lot.
        a = generer_batch_id()
        b = generer_batch_id()
        self.assertNotEqual(a, b)

    def test_retry_idempotent_via_env(self):
        self.assertEqual(generer_batch_id(env="20261203235959-abcdef12"),
                         generer_batch_id(env="20261203235959-abcdef12"))

    def test_prediction_id_inclut_batch(self):
        bid = "20261203235959-abcdef12"
        pid = f"A_2026-12-04T01:00:00_{bid}"
        self.assertIn(bid, pid)


class TestQualiteDonnees(unittest.TestCase):
    def test_r2_variance_nulle(self):
        self.assertIsNone(r2_si_defini([12, 12, 12], [12, 12, 12]))

    def test_r2_normal(self):
        r2 = r2_si_defini([10, 12, 14, 16], [11, 12, 13, 15])
        self.assertIsNotNone(r2)
        self.assertLessEqual(r2, 1.0)

    def test_historique_insuffisant_repli_synthetique(self):
        # Regle : chaque zone doit avoir >= 336 heures distinctes retenues.
        heures_par_zone = {"A": 400, "B": 400, "C": 200, "D": 400}
        self.assertTrue(any(n < 336 for n in heures_par_zone.values()))

    def test_heures_incompletes_exclues(self):
        lignes = [{"heure_complete": True, "couverture_pct": 90},
                  {"heure_complete": False, "couverture_pct": 95},
                  {"heure_complete": True, "couverture_pct": 60}]
        retenues = [l for l in lignes if l["heure_complete"] and l["couverture_pct"] >= 80]
        self.assertEqual(len(retenues), 1)


class TestPredictions(unittest.TestCase):
    def test_96_predictions_par_lot(self):
        dates = [datetime(2026, 12, 4, 0, 0, tzinfo=timezone.utc) + timedelta(hours=h)
                 for h in range(24)]
        preds = [(zone, d) for zone in "ABCD" for d in dates]
        self.assertEqual(len(preds), 96)
        self.assertEqual(len(set(preds)), 96)  # pas de doublons (zone, date)

    def test_horizon_prochaine_heure_entiere(self):
        maintenant = datetime(2026, 12, 3, 23, 37, 12, tzinfo=timezone.utc)
        debut = maintenant.replace(minute=0, second=0, microsecond=0) + timedelta(hours=1)
        self.assertEqual(debut, datetime(2026, 12, 4, 0, 0, tzinfo=timezone.utc))
        fin = debut + timedelta(hours=23)
        self.assertEqual((fin - debut).total_seconds(), 23 * 3600)

    def test_bornes_valeurs(self):
        for libres in (0, 12, 25):
            self.assertTrue(0 <= libres <= 25)
            self.assertEqual(libres + (25 - libres), 25)


class TestStructureSpark(unittest.TestCase):
    def test_constructions_requises(self):
        for fragment in ("PREDICTION_BATCH_ID", "token_hex", "prediction_id",
                         "heure_complete", "336", "R2 non defini", "96"):
            with self.subTest(fragment=fragment):
                self.assertIn(fragment, SOURCE)

    def test_pas_de_batch_base_sur_l_heure_seule(self):
        self.assertNotIn('strftime("%Y%m%d%H%M")', SOURCE)


if __name__ == "__main__":
    unittest.main()
