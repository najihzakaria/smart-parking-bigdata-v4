"""Tests — regles de publication GitHub (scripts/publish-github.sh).

Couvre : .env.example accepte, .env refuse, sauvegardes refusees,
fichiers de rotation refuses, SECURITY_ROTATION.md accepte.
Utilise le mode --check-only du script, dans des depots Git temporaires.
"""
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

RACINE = Path(__file__).resolve().parent.parent


def depot_avec(fichiers):
    """Cree un depot Git temporaire avec les fichiers donnes stages.

    Le script publish-github.sh se place dans son propre dossier
    (cd dirname/..), donc le script et ses dependances sont copies
    dans le depot temporaire pour que les verifications portent
    bien sur ce depot.
    """
    tmp = tempfile.mkdtemp()
    racine = Path(tmp)
    subprocess.run(["git", "init", "-q"], cwd=racine, check=True)
    subprocess.run(["git", "config", "user.email", "test@test.local"], cwd=racine, check=True)
    subprocess.run(["git", "config", "user.name", "Test"], cwd=racine, check=True)
    for nom, contenu in fichiers.items():
        chemin = racine / nom
        chemin.parent.mkdir(parents=True, exist_ok=True)
        chemin.write_text(contenu, encoding="utf-8")
    for f in ("publish-github.sh", "verify-no-secrets.sh", "check-env.sh"):
        (racine / "scripts").mkdir(exist_ok=True)
        shutil.copy(RACINE / "scripts" / f, racine / "scripts" / f)
    shutil.copy(RACINE / ".env.example", racine / ".env.example")
    subprocess.run(["git", "add", "-A"], cwd=racine, check=True)
    return racine


class TestPublishCheckOnly(unittest.TestCase):
    def check_only(self, racine):
        return subprocess.run([__import__("shutil").which("bash"), "scripts/publish-github.sh", "--check-only"],
                              cwd=racine, capture_output=True, text=True)

    def test_env_example_accepte(self):
        racine = depot_avec({})
        res = self.check_only(racine)
        self.assertEqual(res.returncode, 0, res.stdout + res.stderr)

    def test_security_rotation_accepte(self):
        racine = depot_avec({"SECURITY_ROTATION.md": "# Rotation\n"})
        res = self.check_only(racine)
        self.assertEqual(res.returncode, 0, res.stdout + res.stderr)

    def test_env_refuse(self):
        racine = depot_avec({".env": "PARKING_DB_PASSWORD=secret12345678\n"})
        res = self.check_only(racine)
        self.assertNotEqual(res.returncode, 0)

    def test_sauvegardes_refusees(self):
        racine = depot_avec({"backups/2026-12-03/dump.sql": "donnees\n"})
        res = self.check_only(racine)
        self.assertNotEqual(res.returncode, 0)

    def test_fichier_rotation_refuse(self):
        racine = depot_avec({"ROTATION-2026-12-03.txt": "ancien mot de passe\n"})
        res = self.check_only(racine)
        self.assertNotEqual(res.returncode, 0)

    def test_env_example_ne_bloque_pas_les_autres(self):
        racine = depot_avec({"README.md": "# Projet\n"})
        res = self.check_only(racine)
        self.assertEqual(res.returncode, 0, res.stdout + res.stderr)


if __name__ == "__main__":
    unittest.main()
