
import unittest
from simulator.validator import validate_event


def create_valid_event():
    return {
        "event_id": "event-test-001",
        "profile_id": "SIM-001",
        "timestamp_utc": "2026-10-28T10:00:00+00:00",
        "heart_rate_bpm": 80,
        "spo2_percent": 98.0,
        "temperature_c": 36.8,
        "systolic_bp_mmhg": 120,
        "diastolic_bp_mmhg": 80,
        "respiratory_rate_rpm": 16,
        "scenario": "normal",
    }


class TestValidator(unittest.TestCase):

    def test_valid_event_is_accepted(self):
        valid, message = validate_event(create_valid_event())
        self.assertTrue(valid, message)

    def test_out_of_range_value_is_rejected(self):
        event = create_valid_event()
        event["spo2_percent"] = 150.0

        valid, message = validate_event(event)

        self.assertFalse(valid)
        self.assertIn("spo2_percent", message)

    def test_missing_field_is_rejected(self):
        event = create_valid_event()
        del event["event_id"]

        valid, message = validate_event(event)

        self.assertFalse(valid)
        self.assertIn("Champs manquants", message)


if __name__ == "__main__":
    unittest.main()
