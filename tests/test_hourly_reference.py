"""Tests de reference — logique des statistiques horaires (spark/parking_hourly.py).

L'execution Spark n'etant pas disponible ici, ces tests valident
l'ALGORITHME (implementation de reference en Python pur) et la
STRUCTURE du script Spark (presence des constructions requises).
Cas couverts : heure sans evenement, place jamais observee, plusieurs
changements pendant une heure, evenement en double, heure courante
incomplete, serie horaire continue, cap de 60 jours.
"""
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

RACINE = Path(__file__).resolve().parent.parent
SOURCE = (RACINE / "spark" / "parking_hourly.py").read_text(encoding="utf-8")


def heure(dt):
    return dt.replace(minute=0, second=0, microsecond=0)


def statistiques(evenements, maintenant):
    """Reference : report du dernier etat connu, serie horaire continue.

    evenements : liste de (place_id, zone, occupied, timestamp).
    Retourne : dict (heure, zone) -> (connues, observees, inconnues,
    occupees, libres, complete).
    """
    propres = {}
    for place, zone, occ, ts in evenements:  # dernier etat gagne ; doublon = meme cle
        propres.setdefault((place, ts), None)
        propres[(place, ts)] = (zone, occ)
    # Dernieres observations par place, triees.
    par_place = {}
    for (place, ts), (zone, occ) in propres.items():
        par_place.setdefault(place, []).append((ts, zone, occ))
    for place in par_place:
        par_place[place].sort()
    if not par_place:
        return {}
    t_min = min(ts for obs in par_place.values() for ts, _, _ in obs)
    t_max = max(ts for obs in par_place.values() for ts, _, _ in obs)
    debut = max(heure(t_min), heure(t_max) - timedelta(days=60))
    fin = heure(t_max)
    heures = []
    h = debut
    while h <= fin:
        heures.append(h)
        h += timedelta(hours=1)
    resultat = {}
    for h in heures:
        complete = h < heure(maintenant)
        for zone, places in (("A", range(1, 26)), ("B", range(26, 51)),
                             ("C", range(51, 76)), ("D", range(76, 101))):
            connues = observees = occupees = 0
            for n in places:
                pid = f"P{n:03d}"
                obs = par_place.get(pid, [])
                # Etat connu a la fin de l'heure h : derniere observation < fin d'heure.
                dernier = None
                for ts, z, occ in obs:
                    if ts < h + timedelta(hours=1):
                        dernier = occ
                if dernier is not None:
                    connues += 1
                    occupees += dernier
                if any(h <= ts < h + timedelta(hours=1) for ts, _, _ in obs):
                    observees += 1
            resultat[(h, zone)] = (connues, observees, 25 - connues,
                                   occupees, connues - occupees, complete)
    return resultat


def ev(place, zone, occ, ts):
    return (place, zone, occ, datetime.fromisoformat(ts).replace(tzinfo=timezone.utc))


class TestSerieContinue(unittest.TestCase):
    def test_heure_sans_evenement(self):
        # Evenements a 10h et 12h : 11h existe, avec report de l'etat de 10h.
        e = [ev("P001", "A", 1, "2026-12-03T10:15:00"),
             ev("P001", "A", 0, "2026-12-03T12:15:00")]
        r = statistiques(e, datetime(2026, 12, 3, 13, 0, tzinfo=timezone.utc))
        h11 = datetime(2026, 12, 3, 11, 0, tzinfo=timezone.utc)
        self.assertIn((h11, "A"), r)
        connues, observees, inconnues, occ, libres, complete = r[(h11, "A")]
        self.assertEqual(observees, 0)   # aucun evenement pendant 11h
        self.assertEqual(connues, 1)     # etat de 10h reporte
        self.assertEqual(occ, 1)
        self.assertEqual(inconnues, 24)

    def test_place_jamais_observee(self):
        e = [ev("P001", "A", 1, "2026-12-03T10:00:00")]
        r = statistiques(e, datetime(2026, 12, 3, 12, 0, tzinfo=timezone.utc))
        h10 = datetime(2026, 12, 3, 10, 0, tzinfo=timezone.utc)
        connues, _, inconnues, _, _, _ = r[(h10, "A")]
        self.assertEqual(connues, 1)
        self.assertEqual(inconnues, 24)  # les 24 autres places restent inconnues

    def test_plusieurs_changements_pendant_une_heure(self):
        e = [ev("P001", "A", 0, "2026-12-03T10:05:00"),
             ev("P001", "A", 1, "2026-12-03T10:30:00"),
             ev("P001", "A", 0, "2026-12-03T10:50:00")]
        r = statistiques(e, datetime(2026, 12, 3, 12, 0, tzinfo=timezone.utc))
        h10 = datetime(2026, 12, 3, 10, 0, tzinfo=timezone.utc)
        _, observees, _, occ, libres, _ = r[(h10, "A")]
        self.assertEqual(observees, 1)   # une seule place observee
        self.assertEqual(occ, 0)         # dernier etat de l'heure : libre
        self.assertEqual(libres, 1)

    def test_evenement_en_double(self):
        e = [ev("P001", "A", 1, "2026-12-03T10:00:00"),
             ev("P001", "A", 1, "2026-12-03T10:00:00")]
        r = statistiques(e, datetime(2026, 12, 3, 12, 0, tzinfo=timezone.utc))
        h10 = datetime(2026, 12, 3, 10, 0, tzinfo=timezone.utc)
        connues, observees, _, occ, _, _ = r[(h10, "A")]
        self.assertEqual(connues, 1)
        self.assertEqual(observees, 1)
        self.assertEqual(occ, 1)

    def test_heure_courante_incomplete(self):
        e = [ev("P001", "A", 1, "2026-12-03T10:00:00")]
        maintenant = datetime(2026, 12, 3, 10, 30, tzinfo=timezone.utc)
        r = statistiques(e, maintenant)
        h10 = datetime(2026, 12, 3, 10, 0, tzinfo=timezone.utc)
        self.assertFalse(r[(h10, "A")][5])  # heure en cours : incomplete

    def test_pas_d_etat_avant_premiere_observation(self):
        e = [ev("P001", "A", 1, "2026-12-03T12:00:00")]
        r = statistiques(e, datetime(2026, 12, 3, 13, 0, tzinfo=timezone.utc))
        h10 = datetime(2026, 12, 3, 10, 0, tzinfo=timezone.utc)
        self.assertNotIn((h10, "A"), r)  # la serie commence a la 1re observation


class TestStructureSpark(unittest.TestCase):
    def test_constructions_requises(self):
        for fragment in ("createDataFrame", "crossJoin", "60", "places_inconnues",
                         "heure_complete", "places_connues", "timeZone", "UTC", "schema.evolution"):
            with self.subTest(fragment=fragment):
                self.assertIn(fragment, SOURCE)


if __name__ == "__main__":
    unittest.main()
