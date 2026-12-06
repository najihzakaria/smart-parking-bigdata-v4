"""Tests unitaires — validation des messages IoT (kafka/mqtt_to_kafka.py).

Couvre : identifiants de places P001 a P100 (bornes incluses),
messages IoT invalides (zone, occupied, champs manquants, place hors plage).
"""
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "kafka"))
try:
    from mqtt_to_kafka import valider  # noqa: E402
except ImportError as _e:  # paho-mqtt absent : installer requirements.txt
    raise unittest.SkipTest(
        f"paho-mqtt absent ({_e}) — lancer avec le venv : "
        "python3 -m venv .venv-test && .venv-test/bin/pip install -r requirements.txt") from _e


def msg(**over):
    base = {"event_id": "e1", "place_id": "P001", "zone": "A",
            "occupied": 1, "timestamp": "2026-12-03T00:00:00Z"}
    base.update(over)
    return base


class TestPlaceIds(unittest.TestCase):
    def test_bornes_valides(self):
        for pid in ("P001", "P002", "P025", "P026", "P050", "P075", "P099", "P100"):
            with self.subTest(pid=pid):
                self.assertTrue(valider(msg(place_id=pid))[0])

    def test_hors_plage_refuses(self):
        for pid in ("P000", "P101", "P102", "P999", "P01", "P1", "P1000", "Q050", "p050", ""):
            with self.subTest(pid=pid):
                self.assertFalse(valider(msg(place_id=pid))[0])


class TestMessagesInvalides(unittest.TestCase):
    def test_message_valide(self):
        self.assertTrue(valider(msg())[0])

    def test_zone_invalide(self):
        self.assertFalse(valider(msg(zone="E"))[0])
        self.assertFalse(valider(msg(zone="a"))[0])

    def test_occupied_invalide(self):
        for v in (2, -1, "1", True, None):
            with self.subTest(v=v):
                self.assertFalse(valider(msg(occupied=v))[0])

    def test_champ_manquant(self):
        for champ in ("event_id", "place_id", "zone", "occupied", "timestamp"):
            m = msg()
            del m[champ]
            with self.subTest(champ=champ):
                self.assertFalse(valider(m)[0])

    def test_json_invalide(self):
        # valider() attend un dict ; un message non JSON est rejete en amont.
        self.assertFalse(valider("ceci n'est pas du JSON")[0])


if __name__ == "__main__":
    unittest.main()
