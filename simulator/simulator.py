import argparse
import json
import random
import time
import uuid

from datetime import datetime, timezone
from pathlib import Path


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
            event[field] = rng.choice([rng.randint(35, 49), rng.randint(121, 160)])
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
        description="Générateur de données vitales entièrement synthétiques."
    )
    parser.add_argument("--count", type=int, default=10,
                        help="Nombre d'événements à générer.")
    parser.add_argument("--seed", type=int, default=42,
                        help="Graine aléatoire pour reproduire les scénarios.")
    parser.add_argument("--interval", type=float, default=0,
                        help="Délai en secondes entre deux événements.")
    parser.add_argument("--output", type=str, default="",
                        help="Fichier JSONL de sortie ; stdout si omis.")
    args = parser.parse_args()

    if args.count < 1:
        parser.error("--count doit être supérieur ou égal à 1.")
    if args.interval < 0:
        parser.error("--interval ne peut pas être négatif.")

    rng = random.Random(args.seed)
    output_path = Path(args.output) if args.output else None

    if output_path:
        output_path.parent.mkdir(parents=True, exist_ok=True)
        destination = output_path.open("w", encoding="utf-8")
    else:
        destination = None

    try:
        for index in range(args.count):
            event = generate_event(rng, (index % 10) + 1)
            line = json.dumps(event, ensure_ascii=False)

            if destination:
                destination.write(line + "\n")
                destination.flush()
            else:
                print(line)

            if args.interval > 0 and index < args.count - 1:
                time.sleep(args.interval)
    finally:
        if destination:
            destination.close()


if __name__ == "__main__":
    main()
