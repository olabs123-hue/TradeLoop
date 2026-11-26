"""The outbox never skips unacknowledged events in a batch."""
import json

import pytest

from exchangeapp.pg_outbox import PgOutbox


def source_events(count=4):
    return [
        {
            "id": i,
            "stable_id": "evt:" + str(i),
            "kind": "OrderPlaced",
            "payload": json.dumps({"id": i}),
        }
        for i in range(1, count + 1)
    ]


class ProducerStub:
    def __init__(self, fail_index=None, raise_on=None):
        self.fail_index = fail_index
        self.raise_on = raise_on
        self.callbacks = []
        self.flush_count = 0

    def produce(self, topic, key, value, on_delivery):
        if self.raise_on is not None and len(self.callbacks) == self.raise_on:
            raise BufferError("intentional queue overflow")
        assert key == b"SIM-USD"
        assert json.loads(value)["event_id"].startswith("evt:")
        self.callbacks.append(on_delivery)

    def poll(self, timeout):
        pass

    def flush(self, timeout):
        self.flush_count += 1
        for index, callback in enumerate(self.callbacks):
            callback("broker error" if index == self.fail_index else None, None)
        return 0


def outbox_stub(events):
    box = object.__new__(PgOutbox)
    acknowledgments = []
    box.pending = lambda limit=100: events[:limit]
    box.ack = lambda value: acknowledgments.append(value)
    return box, acknowledgments


def test_all_acknowledged_with_single_flush_and_cursor_commit():
    box, acked = outbox_stub(source_events(5))
    producer = ProducerStub()
    assert box.run_once(producer) == 5
    assert producer.flush_count == 1
    assert acked == [5]


@pytest.mark.parametrize("failed_index,expected_prefix", [
    (0, []),
    (1, [1]),
    (2, [2]),
])
def test_failed_kafka_record_does_not_skip_later_acknowledged_records(
    failed_index, expected_prefix,
):
    box, acked = outbox_stub(source_events(4))
    producer = ProducerStub(fail_index=failed_index)
    with pytest.raises(RuntimeError, match="not fully acknowledged"):
        box.run_once(producer)
    assert producer.flush_count == 1
    assert acked == expected_prefix


def test_kafka_enqueue_exception_commits_only_confirmed_prefix():
    box, acked = outbox_stub(source_events(4))
    producer = ProducerStub(raise_on=2)
    with pytest.raises(RuntimeError, match="enqueue failed"):
        box.run_once(producer)
    assert producer.flush_count == 1
    assert acked == [2]


def test_no_events_does_not_flush_or_advance_cursor():
    box, acked = outbox_stub([])
    producer = ProducerStub()
    assert box.run_once(producer) == 0
    assert producer.flush_count == 0
    assert acked == []
