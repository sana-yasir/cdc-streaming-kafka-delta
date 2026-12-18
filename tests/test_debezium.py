"""Ordering tests, no Kafka and no Spark needed.

    python -m unittest discover -s tests
"""

import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).parent.parent
sys.path.insert(0, str(ROOT / "src"))

from debezium import apply_to, latest_per_key, new_columns, parse_event  # noqa: E402

KEYS = ["customer_id"]
LINES = (ROOT / "sample_data" / "events.jsonl").read_text().splitlines()
EVENTS = [parse_event(line, KEYS) for line in LINES if line.strip()]


def row_for(state, customer_id):
    return state[(("customer_id", customer_id),)]


class TestParsing(unittest.TestCase):
    def test_tombstone_is_not_a_delete(self):
        self.assertIsNone(parse_event("", KEYS))
        self.assertIsNone(parse_event({"payload": None}, KEYS))

    def test_schema_wrapped_envelope(self):
        import json

        inner = json.loads(LINES[1])
        event = parse_event({"schema": {"type": "struct"}, "payload": inner}, KEYS)
        self.assertEqual(event.op, "u")
        self.assertEqual(event.lsn, 240)

    def test_delete_without_before_image_fails_loudly(self):
        broken = {"before": None, "after": None, "op": "d", "source": {"table": "customers", "lsn": 1}}
        with self.assertRaises(ValueError):
            parse_event(broken, KEYS)


class TestOrdering(unittest.TestCase):
    def test_batch_collapses_to_newest_lsn(self):
        latest = {e.key["customer_id"]: e for e in latest_per_key(EVENTS)}
        self.assertEqual(latest["c-1"].row["email"], "a.rahman@example.com")
        self.assertTrue(latest["c-2"].is_delete)  # delete at 310 beats the update at 298

    def test_late_update_cannot_resurrect_a_deleted_row(self):
        delete = [e for e in EVENTS if e.is_delete]
        late_update = [e for e in EVENTS if e.lsn == 298]
        state = apply_to({}, delete)
        state = apply_to(state, late_update)  # arrives in a later micro-batch
        self.assertTrue(row_for(state, "c-2")["_deleted"])

    def test_replaying_the_topic_changes_nothing(self):
        once = apply_to({}, EVENTS)
        twice = apply_to(dict(once), EVENTS)
        self.assertEqual(once, twice)

    def test_live_event_beats_snapshot_at_the_same_lsn(self):
        snapshot = EVENTS[0]
        from dataclasses import replace

        live = replace(snapshot, op="u", after={**snapshot.after, "status": "paused"})
        self.assertEqual(latest_per_key([snapshot, live])[0].op, "u")
        self.assertEqual(latest_per_key([live, snapshot])[0].op, "u")

    def test_new_upstream_column_is_reported_not_absorbed(self):
        known = ["customer_id", "email", "full_name", "status", "country", "updated_at"]
        self.assertEqual(new_columns(EVENTS, known), ["loyalty_tier"])


if __name__ == "__main__":
    unittest.main()
