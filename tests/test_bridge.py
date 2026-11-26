import json
import subprocess
import unittest
from bridge.publish import publish, validate


class FakeProducer:
    def __init__(self, fail=False):
        self.records = []
        self.fail = fail

    def produce(self, topic, key, value, on_delivery):
        self.records.append((topic, key, json.loads(value)))
        on_delivery("injected delivery failure" if self.fail else None, None)

    def poll(self, delay):
        pass

    def flush(self, timeout):
        return 0


class BridgeTests(unittest.TestCase):
    def setUp(self):
        self.events = [
            {"schema_version": 1, "event_id": "command:1", "command_seq": 1, "type": "OrderProcessed"},
            {"schema_version": 1, "event_id": "command:2", "command_seq": 2, "type": "OrderProcessed"},
            {"schema_version": 1, "event_id": "fill:2:1", "command_seq": 2, "type": "Fill"},
        ]

    def test_valid_export_and_delivery(self):
        validate(self.events)
        fake = FakeProducer()
        self.assertEqual(publish(self.events, fake), 3)
        self.assertEqual([r[2]["event_id"] for r in fake.records],
                         [r["event_id"] for r in self.events])
        self.assertTrue(all(r[1] == b"SIM-USD" for r in fake.records))

    def test_replay_is_duplicate_on_wire(self):
        fake = FakeProducer()
        publish(self.events, fake)
        publish(self.events, fake)
        self.assertEqual(len(fake.records), 6)
        self.assertEqual(len({r[2]["event_id"] for r in fake.records}), 3)

    def test_delivery_failure_is_reported(self):
        with self.assertRaises(RuntimeError):
            publish(self.events, FakeProducer(fail=True))

    def test_invalid_events_fail_closed(self):
        with self.assertRaises(ValueError):
            validate(self.events + [self.events[-1]])
        with self.assertRaises(ValueError):
            validate([self.events[1]])
        with self.assertRaises(ValueError):
            validate([{"schema_version": 1, "event_id": "fill:1:1", "command_seq": 1, "type": "Fill"}])


if __name__ == "__main__":
    unittest.main()
