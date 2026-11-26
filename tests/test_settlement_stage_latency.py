"""Check settlement-stage measurements without Kafka, PG or live network."""
import json
from tests.pg_bot_latency import (
    ObservedProducer, summarize_delivery_stages_ms,
)
from threading import Lock
from unittest.mock import Mock


def test_delivery_observer_preserves_callback_and_record_time():
    raw = Mock()
    seen = {}
    callback_calls = []
    wrapper = ObservedProducer(raw, seen, Lock())
    wrapper.produce(
        "topic", b"key",
        json.dumps({"event_id": "fill:42"}).encode(),
        lambda error, message: callback_calls.append((error, message)),
    )
    observed_callback = raw.produce.call_args.kwargs["on_delivery"]
    observed_callback(None, None)
    assert seen["fill:42"] > 0
    assert callback_calls == [(None, None)]
    wrapper.poll(0)
    wrapper.flush(30)
    raw.poll.assert_called_once_with(0)
    raw.flush.assert_called_once_with(30)


def test_failure_does_not_record_a_successful_ack():
    raw = Mock()
    seen = {}
    callbacks = []
    wrapper = ObservedProducer(raw, seen, Lock())
    wrapper.produce(
        "topic", b"key", json.dumps({"event_id": "fill:5"}).encode(),
        lambda error, message: callbacks.append(error),
    )
    raw.produce.call_args.kwargs["on_delivery"]("broker unavailable", None)
    assert seen == {}
    assert callbacks == ["broker unavailable"]


def test_stage_breakdown_preserves_callback_ordering_artifacts():
    commits = {"a": 1_000_000, "b": 3_000_000}
    acks = {"a": 2_000_000, "b": 2_000_000}
    projected = {"a": 5_000_000, "b": 1_500_000}
    result = summarize_delivery_stages_ms(commits, acks, projected, ["a", "b"])
    assert result["broker_ack_count"] == 2
    assert result["broker_acks_before_order_response"] == 1
    assert result["projections_before_ack_callback"] == 1
    assert result["ack_to_projection_valid_samples"] == 1
    assert result["order_response_to_broker_ack_p99_ms"] == 1.0
    assert result["broker_ack_to_pg_projection_p99_ms"] == 3.0


def test_all_projection_before_ack_callbacks_reported_as_unknown():
    result = summarize_delivery_stages_ms(
        {"a": 2_000_000}, {"a": 4_000_000}, {"a": 3_000_000}, ["a"]
    )
    assert result["broker_ack_to_pg_projection_p99_ms"] is None
    assert result["projections_before_ack_callback"] == 1
