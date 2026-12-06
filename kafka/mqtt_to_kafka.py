"""Passerelle MQTT -> Kafka — Smart Parking Big Data.

Conserve :
- Souscription MQTT au topic parking/places.
- Topic Kafka places, cle = place_id, acks=all, producteur idempotent.

Ameliorations :
- Adresses/ports/topics parametrables (arguments ou variables
  d'environnement MQTT_HOST, MQTT_PORT, MQTT_TOPIC, KAFKA_BROKER,
  KAFKA_TOPIC), pour les tests isoles.
- Validation des messages : JSON valide, champs obligatoires
  (event_id, place_id, zone, occupied, timestamp), zone A-D,
  occupied 0/1, place P001-P100. Les messages invalides sont
  journalises et abandonnes (jamais transmis a Kafka).
- Erreurs de publication Kafka journalisees avec compteur ; le
  producteur ne bloque pas indefiniment (flush avec delai).
- Arret propre (Ctrl+C / SIGTERM) : deconnecte MQTT, vide le
  producteur Kafka avec un delai maximal.

Limites de fiabilite (documentees) :
- MQTT QoS 1 + Kafka acks=all + producteur idempotent = livraison
  au moins une fois (at-least-once) : en cas de reconnexion, un
  meme evenement peut etre transmis deux fois. Les doublons sont
  elimines en aval par bronze_to_silver (deduplication sur event_id).
- La passerelle ne persiste pas les messages : si Kafka est
  indisponible, les messages recus pendant l'indisponibilite sont
  perdus (compteur d'erreurs incremente). Pour une fiabilite
  superieure, il faudrait une file persistante locale.
"""
import argparse
import json
import os
import re
import signal
import sys
import time

import paho.mqtt.client as mqtt
from confluent_kafka import Producer

PLACE_RE = re.compile(r"^P(00[1-9]|0[1-9][0-9]|100)$")  # P001 a P100 uniquement
ZONES = {"A", "B", "C", "D"}
CHAMPS_OBLIGATOIRES = ["event_id", "place_id", "zone", "occupied", "timestamp"]


def parse_args():
    parser = argparse.ArgumentParser(description="Passerelle MQTT -> Kafka")
    parser.add_argument("--mqtt-host", default=os.environ.get("MQTT_HOST", "localhost"))
    parser.add_argument("--mqtt-port", type=int, default=int(os.environ.get("MQTT_PORT", "1883")))
    parser.add_argument("--mqtt-topic", default=os.environ.get("MQTT_TOPIC", "parking/places"))
    parser.add_argument("--kafka-broker", default=os.environ.get("KAFKA_BROKER", "localhost:9092"))
    parser.add_argument("--kafka-topic", default=os.environ.get("KAFKA_TOPIC", "places"))
    parser.add_argument("--client-id", default=os.environ.get("MQTT_CLIENT_ID", "mqtt-kafka-bridge"))
    return parser.parse_args()


def valider(data):
    """Retourne (True, '') si l'evenement est valide, sinon (False, raison)."""
    if not isinstance(data, dict):
        return False, "message non-objet"
    for champ in CHAMPS_OBLIGATOIRES:
        if champ not in data or data[champ] is None:
            return False, f"champ manquant : {champ}"
    if not PLACE_RE.match(str(data["place_id"])):
        return False, f"place_id invalide : {data['place_id']}"
    if data["zone"] not in ZONES:
        return False, f"zone invalide : {data['zone']}"
    # `True` est egal a 1 en Python : un booleen JSON doit etre refuse
    # explicitement (occupied doit etre l'entier 0 ou 1, pas un booleen).
    if type(data["occupied"]) is not int or data["occupied"] not in (0, 1):
        return False, f"occupied invalide : {data['occupied']}"
    return True, ""


def main():
    args = parse_args()
    producer = Producer({
        "bootstrap.servers": args.kafka_broker,
        "acks": "all",
        "enable.idempotence": True,
    })
    compteurs = {"transmis": 0, "erreurs_kafka": 0, "invalides": 0}

    def delivery_report(err, msg):
        if err is not None:
            compteurs["erreurs_kafka"] += 1
            print(f"Erreur Kafka : {err}", file=sys.stderr)
        else:
            compteurs["transmis"] += 1
            print(f"Message transmis a Kafka | Topic : {msg.topic()} | "
                  f"Partition : {msg.partition()} | Offset : {msg.offset()}")

    def on_connect(client, userdata, flags, reason_code, properties):
        if reason_code == 0:
            print("Connexion MQTT reussie")
            client.subscribe(args.mqtt_topic, qos=1)
            print(f"Abonnement a : {args.mqtt_topic}")
        else:
            print(f"Erreur de connexion MQTT : {reason_code}", file=sys.stderr)

    def on_message(client, userdata, msg):
        try:
            message = msg.payload.decode("utf-8")
            data = json.loads(message)
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            compteurs["invalides"] += 1
            print(f"Message ignore (JSON invalide) : {exc}", file=sys.stderr)
            return
        valide, raison = valider(data)
        if not valide:
            compteurs["invalides"] += 1
            print(f"Message ignore ({raison}) : {message}", file=sys.stderr)
            return
        try:
            producer.produce(
                topic=args.kafka_topic,
                key=data["place_id"],
                value=message,
                callback=delivery_report,
            )
            producer.poll(0)
            print(f"Donnees : {message}")
        except Exception as exc:  # noqa: BLE001 - erreur Kafka journalisee
            compteurs["erreurs_kafka"] += 1
            print(f"Erreur de publication Kafka : {exc}", file=sys.stderr)

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=args.client_id)
    client.on_connect = on_connect
    client.on_message = on_message
    client.reconnect_delay_set(min_delay=1, max_delay=30)

    stop = False

    def handle_signal(signum, frame):
        nonlocal stop
        stop = True

    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)

    for tentative in range(1, 31):
        try:
            client.connect(args.mqtt_host, args.mqtt_port, 60)
            break
        except Exception as exc:  # noqa: BLE001
            print(f"Connexion MQTT impossible ({tentative}/30) : {exc}", file=sys.stderr)
            time.sleep(2)
    else:
        print("ERREUR : broker MQTT injoignable apres 30 tentatives.", file=sys.stderr)
        return 1

    print("Demarrage de la passerelle MQTT vers Kafka")
    client.loop_start()
    try:
        while not stop:
            time.sleep(0.5)
    finally:
        print("\nPasserelle arretee. Vidage du producteur Kafka (max 10 s)...")
        client.disconnect()
        client.loop_stop()
        restants = producer.flush(timeout=10)
        print(f"Compteurs : transmis={compteurs['transmis']}, "
              f"erreurs_kafka={compteurs['erreurs_kafka']}, "
              f"invalides={compteurs['invalides']}, "
              f"messages_restants_apres_flush={restants}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
