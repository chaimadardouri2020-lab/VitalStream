
import json
from pathlib import Path


SCHEMA_PATH = (
    Path(__file__).resolve().parent.parent
    / "schemas"
    / "vital_event.schema.json"
)

REQUIRED_FIELDS = {
    "event_id",
    "profile_id",
    "timestamp_utc",
    "heart_rate_bpm",
    "spo2_percent",
    "temperature_c",
    "systolic_bp_mmhg",
    "diastolic_bp_mmhg",
    "respiratory_rate_rpm",
    "scenario",
}

ALLOWED_SCENARIOS = {
    "normal",
    "synthetic_anomaly",
    "simulated_sensor_error",
}


def validate_event(event):
    """Valide la structure et les valeurs d'un événement synthétique."""

    if not isinstance(event, dict):
        return False, "L'événement doit être un objet JSON."

    missing = REQUIRED_FIELDS - event.keys()
    extra = event.keys() - REQUIRED_FIELDS

    if missing:
        return False, f"Champs manquants : {sorted(missing)}"

    if extra:
        return False, f"Champs inconnus : {sorted(extra)}"

    for field in ("event_id", "profile_id", "timestamp_utc"):
        if not isinstance(event[field], str) or not event[field].strip():
            return False, f"{field} doit être une chaîne non vide."

    integer_ranges = {
        "heart_rate_bpm": (0, 300),
        "systolic_bp_mmhg": (0, 350),
        "diastolic_bp_mmhg": (0, 250),
        "respiratory_rate_rpm": (0, 100),
    }

    for field, (minimum, maximum) in integer_ranges.items():
        value = event[field]
        if type(value) is not int or not minimum <= value <= maximum:
            return False, f"{field} doit être un entier entre {minimum} et {maximum}."

    numeric_ranges = {
        "spo2_percent": (0, 100),
        "temperature_c": (25, 45),
    }

    for field, (minimum, maximum) in numeric_ranges.items():
        value = event[field]
        if type(value) not in (int, float) or not minimum <= value <= maximum:
            return False, f"{field} doit être un nombre entre {minimum} et {maximum}."

    if event["scenario"] not in ALLOWED_SCENARIOS:
        return False, "Scénario inconnu."

    return True, "Événement valide."


def main():
    if not SCHEMA_PATH.exists():
        raise FileNotFoundError(f"Schéma introuvable : {SCHEMA_PATH}")

    input_path = (
        Path(__file__).resolve().parent.parent
        / "data"
        / "sample_events.jsonl"
    )

    valid_count = 0
    invalid_count = 0

    with input_path.open("r", encoding="utf-8") as file:
        for line_number, line in enumerate(file, start=1):
            try:
                event = json.loads(line)
            except json.JSONDecodeError:
                invalid_count += 1
                print(f"Ligne {line_number} : JSON invalide.")
                continue

            valid, message = validate_event(event)

            if valid:
                valid_count += 1
            else:
                invalid_count += 1
                print(f"Ligne {line_number} : {message}")

    print(f"Événements valides : {valid_count}")
    print(f"Événements invalides : {invalid_count}")


if __name__ == "__main__":
    main()
