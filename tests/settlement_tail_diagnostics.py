"""Per-fill monotonic timeline of the slowest synthetic Kafka->PG projections.

The callback timestamp is when the application observes Kafka delivery ACK;
it is NOT the broker append/commit timestamp. Results never infer a root cause
from a single p99 or add unrelated stage-level p99 measurements.
"""
from __future__ import annotations

import math


def slowest_fill_timelines(commit_times, broker_ack_times, observed_times, pairs, *, limit=5):
    if type(limit) is not int or not 1 <= limit <= 25:
        raise ValueError("diagnostic limit must be 1..25")
    if not pairs:
        raise ValueError("at least one complete fill timeline is required")
    if len(set(pairs)) != len(pairs):
        raise ValueError("duplicate fill identities")
    lines = []
    for event_id in pairs:
        if event_id not in commit_times or event_id not in broker_ack_times or event_id not in observed_times:
            raise ValueError("missing response, ACK callback or projection sample")
        returned, acked, projected = (
            commit_times[event_id], broker_ack_times[event_id], observed_times[event_id]
        )
        if any(type(t) is not int or t < 0 for t in (returned, acked, projected)):
            raise ValueError("invalid monotonic timestamp")
        delta = projected - returned
        lines.append({
            "synthetic_event_id": event_id,
            "response_to_projection_ms": round(delta / 1e6, 3),
            "broker_ack_callback_relative_to_response_ms": round((acked-returned)/1e6, 3),
            "projection_relative_to_ack_callback_ms": round((projected-acked)/1e6, 3),
            "projection_observed_before_order_response": delta < 0,
            "projection_observed_before_ack_callback": projected < acked,
            "ack_callback_observed_before_order_response": acked < returned,
            "ack_callback_between_response_and_projection": returned <= acked <= projected,
        })
    positive = [r for r in lines if not r["projection_observed_before_order_response"]]
    positive.sort(key=lambda r: (-r["response_to_projection_ms"], r["synthetic_event_id"]))
    tail = positive[:limit]
    return {
        "scope": "synthetic event IDs only; monotonic order response, Kafka application ACK callback, PostgreSQL projection observation on one process",
        "sample_count": len(lines),
        "nonnegative_response_to_projection_samples": len(positive),
        "pre_response_projection_samples": len(lines)-len(positive),
        "ack_callbacks_after_projection_count": sum(r["projection_observed_before_ack_callback"] for r in lines),
        "ack_callbacks_before_order_response_count": sum(r["ack_callback_observed_before_order_response"] for r in lines),
        "slowest_fills": tail,
        "root_cause_proven": False,
        "caveat": "ACK callbacks are not broker fsync times; negative segment durations indicate observation order, not negative transport latency. Stage-operation p99s are separate, never additive.",
    }


def stage_candidates(stage_operation_timings_ms):
    """Rank observed stage p99s without claiming cross-thread causal attribution."""
    candidates = []
    for name, stats in stage_operation_timings_ms.items():
        if not isinstance(stats, dict):
            raise ValueError("invalid stage metrics")
        operations, p99 = stats.get("operations"), stats.get("p99_ms")
        if type(operations) is not int or operations < 0:
            raise ValueError("invalid stage sample count")
        if operations == 0:
            if p99 is not None:
                raise ValueError("no operations but stage p99 exists")
            continue
        if type(p99) not in (float, int) or not math.isfinite(p99) or p99 < 0:
            raise ValueError("invalid stage p99")
        candidates.append({"stage":name,"observed_operations":operations,"p99_ms":p99})
    candidates.sort(key=lambda v: (-v["p99_ms"], v["stage"]))
    return {
        "ranked_stage_p99s": candidates,
        "root_cause_proven": False,
        "caveat": "These are independent stage-wide samples, not necessarily from the slowest fill. Never sum or attribute them to a single order.",
    }
