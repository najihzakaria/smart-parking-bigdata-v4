"""Tests — verification des secrets et de l'environnement.

Couvre : check-env.sh et verify-no-secrets.sh, cas valides et
invalides, codes de sortie. Les scripts sont executes sur des
copies temporaires du projet (jamais sur l'arbre reel).
"""
import secrets
import shutil
import string
import subprocess
import tempfile
import unittest
from pathlib import Path

RACINE = Path(__file__).resolve().parent.parent


def copie_projet():
    tmp = Path(tempfile.mkdtemp())
    dest = tmp / "projet"
    shutil.copytree(RACINE, dest, ignore=shutil.ignore_patterns(
        "__pycache__", ".git", "tests"))
    return dest


def generer_env(dest, valide=True):
    a = string.ascii_letters + string.digits

    def pw():
        return "".join(secrets.choice(a) for _ in range(24))
    mots = {k: pw() for k in ("PARKING_DB_PASSWORD", "MINIO_ROOT_PASSWORD",
                              "GRAFANA_READER_PASSWORD", "GRAFANA_ADMIN_PASSWORD")}
    if not valide:
        mots = {k: "CHANGE_ME" for k in mots}
    lignes = []
    for ligne in (dest / ".env.example").read_text(encoding="utf-8").splitlines():
        if "=" in ligne and not ligne.startswith("#"):
            cle = ligne.split("=", 1)[0]
            if cle in mots:
                lignes.append(f"{cle}={mots[cle]}")
                continue
        lignes.append(ligne)
    (dest / ".env").write_text("\n".join(lignes) + "\n", encoding="utf-8", newline="\n")


class TestCheckEnv(unittest.TestCase):
    def test_cas_valide(self):
        dest = copie_projet()
        generer_env(dest, valide=True)
        res = subprocess.run([__import__("shutil").which("bash"), "scripts/check-env.sh"], cwd=dest,
                             capture_output=True, text=True)
        self.assertEqual(res.returncode, 0, res.stdout + res.stderr)

    def test_cas_invalide_placeholders(self):
        dest = copie_projet()
        generer_env(dest, valide=False)
        res = subprocess.run([__import__("shutil").which("bash"), "scripts/check-env.sh"], cwd=dest,
                             capture_output=True, text=True)
        self.assertNotEqual(res.returncode, 0)
        self.assertIn("CHANGE_ME", res.stdout)

    def test_env_absent(self):
        dest = copie_projet()
        res = subprocess.run([__import__("shutil").which("bash"), "scripts/check-env.sh"], cwd=dest,
                             capture_output=True, text=True)
        self.assertNotEqual(res.returncode, 0)


class TestVerifyNoSecrets(unittest.TestCase):
    def test_cas_valide(self):
        dest = copie_projet()
        generer_env(dest, valide=True)
        res = subprocess.run([__import__("shutil").which("bash"), "scripts/verify-no-secrets.sh"], cwd=dest,
                             capture_output=True, text=True)
        self.assertEqual(res.returncode, 0, res.stdout + res.stderr)

    def test_secret_plante_detecte(self):
        dest = copie_projet()
        generer_env(dest, valide=True)
        secret = [l.split("=", 1)[1] for l in (dest / ".env").read_text().splitlines()
                  if l.startswith("PARKING_DB_PASSWORD=")][0]
        (dest / "README_TEST.txt").write_text(f"mot de passe : {secret}\n", encoding="utf-8", newline="\n")
        res = subprocess.run([__import__("shutil").which("bash"), "scripts/verify-no-secrets.sh"], cwd=dest,
                             capture_output=True, text=True)
        self.assertNotEqual(res.returncode, 0)
        self.assertNotIn(secret, res.stdout + res.stderr)  # jamais affiche

    def test_mot_de_passe_en_dur_detecte(self):
        dest = copie_projet()
        generer_env(dest, valide=True)
        (dest / "spark" / "test_dur.py").write_text('password = "durenfer123"\n', encoding="utf-8", newline="\n")
        res = subprocess.run([__import__("shutil").which("bash"), "scripts/verify-no-secrets.sh"], cwd=dest,
                             capture_output=True, text=True)
        self.assertNotEqual(res.returncode, 0)


class TestLoadEnv(unittest.TestCase):
    def test_derivation_noms_conteneurs(self):
        dest = copie_projet()
        generer_env(dest, valide=True)
        res = subprocess.run([__import__("sys").executable, "scripts/load-env.py"], cwd=dest,
                             capture_output=True, text=True)
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertIn("SPARK_CONTAINER=smart-parking-bigdata-spark", res.stdout)
        self.assertIn("POSTGRES_CONTAINER=smart-parking-bigdata-postgres", res.stdout)

    def test_caracteres_speciaux_conserves(self):
        dest = copie_projet()
        generer_env(dest, valide=True)
        env = (dest / ".env").read_text(encoding="utf-8")
        env += 'PARKING_DB_PASSWORD="Ab+cd/ef=1234"\n'
        (dest / ".env").write_text(env, encoding="utf-8", newline="\n")
        res = subprocess.run([__import__("sys").executable, "scripts/load-env.py"], cwd=dest,
                             capture_output=True, text=True)
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertIn("Ab+cd/ef=1234", res.stdout)


if __name__ == "__main__":
    unittest.main()
