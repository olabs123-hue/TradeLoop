import sqlite3
import unittest
from bridge.consume import create_inbox, ingest


class InboxTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        create_inbox(self.db)
        self.event = {"schema_version": 1, "event_id": "fill:2:1", "command_seq": 2,
                      "type": "Fill", "quantity": 5}

    def tearDown(self):
        self.db.close()

    def test_first_delivery_and_redelivery_are_idempotent(self):
        self.assertTrue(ingest(self.db, self.event))
        self.assertFalse(ingest(self.db, self.event))
        count = self.db.execute("SELECT count(*) FROM received_events").fetchone()[0]
        self.assertEqual(count, 1)

    def test_conflicting_payload_fails_closed(self):
        ingest(self.db, self.event)
        with self.assertRaises(ValueError):
            ingest(self.db, {**self.event, "quantity": 999})
        self.assertEqual(self.db.execute("SELECT count(*) FROM received_events").fetchone()[0], 1)

    def test_invalid_event_does_not_persist(self):
        with self.assertRaises(ValueError):
            ingest(self.db, {**self.event, "event_id": ""})
        self.assertEqual(self.db.execute("SELECT count(*) FROM received_events").fetchone()[0], 0)


if __name__ == "__main__":
    unittest.main()
