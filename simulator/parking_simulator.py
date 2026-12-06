"""Simulateur IoT — Smart Parking Big Data.

Comportement conserve :
- 100 places, P001 a P100, 4 zones A, B, C, D (25 places par zone).
- Envoi de l'etat initial des 100 places, puis un changement d'etat
  toutes les 2 secondes.
- UUID par evenement, timestamp UTC, publication MQTT QoS 1.

Ameliorations :
- Adresse/port/topic/client MQTT parametrables (arguments ou variables
  d'environnement MQTT_HOST, MQTT_PORT, MQTT_TOPIC, MQTT_CLIENT_ID),
  pour les tests isoles.
- Connexion avec reessais et reconnexion automatique (paho reconnect).
- Verification du succes de chaque publication (code retour MQTT).
- Arret propre (Ctrl+C / SIGTERM) : deconnecte le client MQTT.
- Mode test reproductible : --seed et --events N (arrete apres N
  evenements, y compris l'etat initial), pour les tests automatises.
"""
import argparse
import json
import os
import random
import signal
import sys
import time
import uuid
from datetime import datetime, timezone

import paho.mqtt.client as mqtt

# Configuration du parking (caracteristiques de base, inchangees)
NB_PLACES = 100
ZONES = ["A", "B", "C", "D"]
INTERVAL_S = 2


def parse_args():
    parser = argparse.ArgumentParser(description="Simulateur IoT Smart Parking")
    parser.add_argument("--host", default=os.environ.get("MQTT_HOST", "localhost"))
    parser.add_argument("--port", type=int, default=int(os.environ.get("MQTT_PORT", "1883")))
    parser.add_argument("--topic", default=os.environ.get("MQTT_TOPIC", "parking/places"))
    parser.add_argument("--client-id", default=os.environ.get("MQTT_CLIENT_ID", "parking-simulator"))
    parser.add_argument("--seed", type=int, default=None, help="Seed pour un test reproductible")
    parser.add_argument("--events", type=int, default=None,
                        help="Nombre total d'evenements a envoyer, puis arret (mode test)")
    parser.add_argument("--interval", type=float, default=INTERVAL_S,
                        help="Secondes entre deux changements d'etat (defaut : 2)")
    return parser.parse_args()


def main():
    args = parse_args()
    if args.seed is not None:
        random.seed(args.seed)

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=args.client_id)

    def on_connect(c, userdata, flags, reason_code, properties):
        if reason_code == 0:
            print("Connexion MQTT etablie")
        else:
            print(f"Erreur de connexion MQTT : {reason_code}", file=sys.stderr)

    def on_disconnect(c, userdata, flags, reason_code, properties):
        print(f"Deconnexion MQTT (code {reason_code}) : reconnexion automatique...", file=sys.stderr)

    client.on_connect = on_connect
    client.on_disconnect = on_disconnect
    client.reconnect_delay_set(min_delay=1, max_delay=30)

    # Connexion avec reessais (le broker peut demarrer apres ce script).
    for tentative in range(1, 31):
        try:
            client.connect(args.host, args.port, 60)
            break
        except Exception as exc:  # noqa: BLE001 - on reessaie, on journalise
            print(f"Connexion MQTT impossible ({tentative}/30) : {exc}", file=sys.stderr)
            time.sleep(2)
    else:
        print("ERREUR : broker MQTT injoignable apres 30 tentatives.", file=sys.stderr)
        return 1
    client.loop_start()
    print("Simulation du parking intelligent...")

    places = {}
    for i in range(1, NB_PLACES + 1):
        places[f"P{i:03d}"] = {
            "place_id": f"P{i:03d}",
            "zone": ZONES[(i - 1) // 25],
            "occupied": random.randint(0, 1),
        }

    sent = 0
    stop = False

    def handle_signal(signum, frame):
        nonlocal stop
        stop = True

    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)

    def envoyer_evenement(place):
        nonlocal sent
        evenement = {
            "event_id": str(uuid.uuid4()),
            "place_id": place["place_id"],
            "zone": place["zone"],
            "occupied": place["occupied"],
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
        publication = client.publish(args.topic, json.dumps(evenement), qos=1)
        publication.wait_for_publish(timeout=10)
        if not publication.is_published():
            print(f"ERREUR : publication MQTT non confirmee pour {place['place_id']}", file=sys.stderr)
            return False
        sent += 1
        print(json.dumps(evenement))
        return True

    try:
        # Envoi de l'etat initial des 100 places.
        for place in places.values():
            if stop or (args.events is not None and sent >= args.events):
                break
            envoyer_evenement(place)

        # Simulation des arrivees et des departs.
        while not stop:
            if args.events is not None and sent >= args.events:
                break
            place = random.choice(list(places.values()))
            place["occupied"] = 1 - place["occupied"]
            envoyer_evenement(place)
            time.sleep(args.interval)
    finally:
        print(f"\nSimulation arretee ({sent} evenements envoyes).")
        client.disconnect()
        client.loop_stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
