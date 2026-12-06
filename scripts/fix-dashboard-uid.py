#!/usr/bin/env python3
# Force l'UID de la source POSTGRESQL a 'postgres-smart-parking'
# dans un dashboard Grafana exporte, pour qu'il corresponde au
# provisioning (grafana/provisioning/datasources/postgres.yaml).
#
# Portee STRICTE (correction d'audit) : seules les references a une
# datasource PostgreSQL sont modifiees. Les sources internes Grafana
# (type "grafana", uid "__expr__", "__dashboard__", ...) et les
# datasources d'autres types ne sont JAMAIS touchees.
# References traitees : panels (datasource, targets), variables de
# template, annotations, liens, et references imbriquees.
# L'original est sauvegarde en <fichier>.original.json (jamais ecrase
# s'il existe deja). Le JSON est revalide apres modification, le
# nombre de panels est verifie (8 attendus, avertissement sinon).
# Usage : python3 scripts/fix-dashboard-uid.py grafana/dashboards/smart-parking.json
import json
import shutil
import sys
from pathlib import Path

UID = "postgres-smart-parking"
# UID / types internes Grafana a ne jamais modifier.
UIDS_INTERNES = {"__expr__", "__dashboard__", "__mixed__", "__grafana__"}
TYPES_INTERNES = {"grafana", "datasource", "mixed", "dashboard"}


def est_postgres(ref):
    """True si la reference designe (probablement) la datasource PostgreSQL."""
    if not isinstance(ref, dict):
        return False
    rtype = str(ref.get("type", "")).lower()
    if rtype in TYPES_INTERNES:
        return False
    if rtype == "postgres":
        return True
    # Format export Grafana : {"uid": "...", "type": "postgres"}
    # ou {"name": "PostgreSQL - Smart Parking", "uid": "..."}.
    nom = str(ref.get("name", "")).lower()
    if "postgres" in nom:
        return True
    # Reference par UID seul, sans type : on ne la touche que si elle
    # n'est pas un UID interne connu et qu'elle n'est pas vide.
    if rtype == "" and ref.get("uid") not in (None, "") and ref.get("uid") not in UIDS_INTERNES:
        return True
    return False


def corriger(obj, compteur):
    if isinstance(obj, dict):
        # Une reference datasource est un dict avec une cle "uid"
        # (et eventuellement "type" / "name"), situee sous une cle
        # "datasource" ou dans une liste de "targets".
        if "uid" in obj and est_postgres(obj):
            ancien = obj["uid"]
            if ancien != UID:
                obj["uid"] = UID
                compteur[0] += 1
        for v in obj.values():
            corriger(v, compteur)
    elif isinstance(obj, list):
        for v in obj:
            corriger(v, compteur)


def main():
    path = Path(sys.argv[1] if len(sys.argv) > 1 else "grafana/dashboards/smart-parking.json")
    if not path.exists():
        print(f"ERREUR : fichier introuvable : {path}", file=sys.stderr)
        return 1
    try:
        dash = json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        print(f"ERREUR : JSON invalide : {path} : {exc}", file=sys.stderr)
        return 1

    # Sauvegarde a cote du fichier. ATTENTION : si le fichier est dans
    # grafana/dashboards/, deplacer ensuite la sauvegarde hors de ce
    # dossier (ex : backups/) : le provisioning Grafana chargerait
    # sinon les deux fichiers (doublon).
    sauvegarde = path.with_suffix(".original.json")
    if not sauvegarde.exists():
        shutil.copy2(path, sauvegarde)
        print(f"Original sauvegarde : {sauvegarde}")
    else:
        print(f"Original deja present : {sauvegarde} (non ecrase)")

    compteur = [0]
    corriger(dash, compteur)
    dash["id"] = None  # laisse Grafana attribuer l'ID a l'import

    # Revalidation du JSON et des panels.
    try:
        texte = json.dumps(dash, indent=2, ensure_ascii=False)
        json.loads(texte)
    except (TypeError, ValueError) as exc:
        print(f"ERREUR : JSON invalide apres correction : {exc}", file=sys.stderr)
        return 1
    path.write_text(texte, encoding="utf-8")

    panels = dash.get("panels", [])
    print(f"Dashboard corrige : {path}")
    print(f"  References PostgreSQL modifiees : {compteur[0]}")
    print(f"  Panels : {len(panels)} (attendu : 8)")
    if compteur[0] == 0:
        print("  AVERTISSEMENT : aucune reference PostgreSQL trouvee (dashboard deja correct ou format inattendu).", file=sys.stderr)
    if len(panels) != 8:
        print("  AVERTISSEMENT : nombre de panels different de 8.", file=sys.stderr)
    print(f"  Datasource UID : {UID}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
