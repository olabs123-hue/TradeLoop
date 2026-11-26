"""Read-only Kafka committed-offset lag for one topic and consumer group.

Returns number of Kafka records still behind the group's committed offsets.
This is broker offset lag, NOT elapsed settlement time.
"""
from __future__ import annotations


class KafkaLagError(RuntimeError):
    pass


def group_lag(consumer, topic: str) -> int:
    from confluent_kafka import TopicPartition
    metadata = consumer.list_topics(topic=topic, timeout=5)
    info = metadata.topics.get(topic)
    if info is None or info.error:
        raise KafkaLagError("Kafka topic missing or unavailable")
    partitions = [TopicPartition(topic, int(p)) for p in info.partitions]
    if not partitions:
        raise KafkaLagError("topic has no partitions")
    committed = consumer.committed(partitions, timeout=5)
    if len(committed) != len(partitions):
        raise KafkaLagError("missing committed offsets")
    total = 0
    for part in committed:
        low, high = consumer.get_watermark_offsets(
            TopicPartition(topic, part.partition), timeout=5, cached=False
        )
        if part.offset < 0:
            raise KafkaLagError("consumer group has no committed offset")
        if part.offset < low:
            raise KafkaLagError("committed offset below retained log start")
        if part.offset > high:
            raise KafkaLagError("committed offset exceeds high watermark")
        total += high - part.offset
    return total


def read_group_lag(bootstrap: str, group: str, topic: str) -> int:
    from confluent_kafka import Consumer
    consumer = Consumer({
        "bootstrap.servers": bootstrap,
        "group.id": group,
        "enable.auto.commit": False,
    })
    try:
        return group_lag(consumer, topic)
    finally:
        consumer.close()
