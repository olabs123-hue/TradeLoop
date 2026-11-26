"""Unit tests for committed Kafka offsets, independent of a running broker."""
from types import SimpleNamespace
import pytest
from confluent_kafka import TopicPartition

from exchangeapp.kafka_lag import group_lag, KafkaLagError

class FakeConsumer:
    def __init__(self, offsets):
        self.offsets = offsets
    def list_topics(self, topic=None, timeout=5):
        return SimpleNamespace(topics={
            topic: SimpleNamespace(error=None, partitions={0:object(),1:object()})
        })
    def committed(self, partitions, timeout=5):
        return [TopicPartition(p.topic,p.partition,self.offsets[p.partition])
                for p in partitions]
    def get_watermark_offsets(self, part, timeout=5, cached=False):
        return (0, 20 if part.partition == 0 else 30)

def test_group_lag():
    assert group_lag(FakeConsumer([15,25]),'demo') == 10

def test_missing_offset_reports_unknown_not_zero():
    with pytest.raises(KafkaLagError,match='no committed offset'):
        group_lag(FakeConsumer([-1001,25]),'demo')

def test_out_of_range_committed_offset():
    with pytest.raises(KafkaLagError,match='exceeds high watermark'):
        group_lag(FakeConsumer([21,25]),'demo')
