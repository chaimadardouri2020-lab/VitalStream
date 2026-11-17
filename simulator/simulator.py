
import argparse
import json
import random
import time
import uuid

from datetime import datetime, timezone
from pathlib import Path

from kafka import KafkaProducer

from kafka_sink import KafkaSink   # si lancé avec: python simulator/simulator.py

sink = KafkaSink() if args.kafka else None   # ajoutez un flag --kafka à votre argparse

# dans la boucle, juste après avoir construit l'événement (valide ou invalide) :
if sink:
    sink.send(event)

# à la fin du programme (finally) :
if sink:
    sink.close()
def generate_event(rng, profile_number):
    scenario = rng.choices(
        ["normal", "synthetic_anomaly", "simulated_sensor_error"],
        weights=[85, 10, 5],
        k=1,
    )[0]

    event = {
        "event_id": str(uuid.uuid4()),
        "profile_id": f"SIM-{profile_number:03d}",
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "heart_rate_bpm": rng.randint(60, 100),
        "spo2_percent": round(rng.uniform(95, 100), 1),
        "temperature_c": round(rng.uniform(36.0, 37.5), 1),
        "systolic_bp_mmhg": rng.randint(100, 130),
        "diastolic_bp_mmhg": rng.randint(60, 85),
        "respiratory_rate_rpm": rng.randint(12, 20),
        "scenario": scenario,
    }

    if scenario == "synthetic_anomaly":
        field = rng.choice(
            ["heart_rate_bpm", "spo2_percent", "temperature_c"]
        )

        if field == "heart_rate_bpm":
            event[field] = rng.choice(
                [rng.randint(35, 49), rng.randint(121, 160)]
            )
        elif field == "spo2_percent":
            event[field] = round(rng.uniform(80, 91), 1)
        else:
            event[field] = round(rng.uniform(38.5, 41.0), 1)

    elif scenario == "simulated_sensor_error":
        field = rng.choice(
            ["heart_rate_bpm", "spo2_percent", "temperature_c"]
        )

        if field == "heart_rate_bpm":
            event[field] = rng.choice([-1, 301])
        elif field == "spo2_percent":
            event[field] = round(rng.choice([-1.0, 101.0]), 1)
        else:
            event[field] = round(rng.choice([24.0, 46.0]), 1)

    return event


def main():
    parser = argparse.ArgumentParser(
        description="Générateur de données vitales synthétiques."
    )

    parser.add_argument("--count", type=int, default=10)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--interval", type=float, default=0)
    parser.add_argument("--output", type=str, default="")
    parser.add_argument(
        "--kafka",
        action="store_true",
        help="Envoie les événements vers Kafka."
    )
    parser.add_argument(
        "--kafka-server",
        default="localhost:29092",
        help="Adresse du serveur Kafka."
    )
    parser.add_argument(
        "--topic",
        default="vitals.raw",
        help="Topic Kafka de destination."
    )

    args = parser.parse_args()

    if args.count < 1:
        parser.error("--count doit être supérieur ou égal à 1.")
    if args.interval < 0:
        parser.error("--interval ne peut pas être négatif.")

    rng = random.Random(args.seed)
    output_path = Path(args.output) if args.output else None
    destination = None
    producer = None

    try:
        if output_path:
            output_path.parent.mkdir(parents=True, exist_ok=True)
            destination = output_path.open("w", encoding="utf-8")

        if args.kafka:
            print(f"Connexion à Kafka : {args.kafka_server}")

            producer = KafkaProducer(
                bootstrap_servers=args.kafka_server,
                key_serializer=lambda key: key.encode("utf-8"),
                value_serializer=lambda value: json.dumps(
                    value, ensure_ascii=False
                ).encode("utf-8"),
                acks="all",
            )

            print(f"Connexion établie. Topic : {args.topic}")

        for index in range(args.count):
            event = generate_event(rng, (index % 10) + 1)
            line = json.dumps(event, ensure_ascii=False)

            if destination:
                destination.write(line + "\n")
                destination.flush()

            if producer:
                metadata = producer.send(
                    args.topic,
                    key=event["profile_id"],
                    value=event,
                ).get(timeout=10)

                print(
                    f"[Kafka] Événement {index + 1}/{args.count} envoyé "
                    f"sur {metadata.topic}, partition "
                    f"{metadata.partition}, offset {metadata.offset}"
                )

            if not destination and not producer:
                print(line)

            if args.interval > 0 and index < args.count - 1:
                time.sleep(args.interval)

        if producer:
            producer.flush()
            print("Envoi terminé.")

    finally:
        if destination:
            destination.close()
        if producer:
            producer.close()


if __name__ == "__main__":
    main()
