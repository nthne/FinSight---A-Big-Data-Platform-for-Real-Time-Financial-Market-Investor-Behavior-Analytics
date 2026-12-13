import sys
import time
from types import SimpleNamespace

import pytest

from ingestion.producers.kafka_publisher import ConfluentKafkaPublisher, KafkaPublishError


class ProducerProbe:
    def __init__(self, config):
        self.callback = None
        self.delivery_error = None
        self.acknowledge = True
        self.full = False
        self.other_records_pending = 5

    def produce(self, **kwargs):
        if self.full:
            raise BufferError("full")
        self.callback = kwargs["on_delivery"]

    def poll(self, timeout):
        if self.acknowledge and self.callback:
            callback, self.callback = self.callback, None
            callback(self.delivery_error, None)
        else:
            time.sleep(timeout)

    def flush(self, timeout):
        raise AssertionError("A request must not flush unrelated concurrent records")


@pytest.fixture
def publisher(monkeypatch):
    monkeypatch.setitem(sys.modules, "confluent_kafka", SimpleNamespace(Producer=ProducerProbe))
    return ConfluentKafkaPublisher({}, flush_timeout=0.02)


def test_returns_after_own_acknowledgment_with_other_records_pending(publisher):
    publisher.publish("quotes", "BTC", {"event_id": "one"})
    assert publisher._producer.other_records_pending == 5


def test_delivery_error_is_not_acknowledged_as_success(publisher):
    publisher._producer.delivery_error = "broker rejected the record"
    with pytest.raises(KafkaPublishError, match="broker rejected"):
        publisher.publish("quotes", "BTC", {})


def test_unacknowledged_record_has_a_bounded_timeout(publisher):
    publisher._producer.acknowledge = False
    with pytest.raises(KafkaPublishError, match="timed out"):
        publisher.publish("quotes", "BTC", {})


def test_full_queue_is_reported_as_a_publish_failure(publisher):
    publisher._producer.full = True
    with pytest.raises(KafkaPublishError, match="queue is full"):
        publisher.publish("quotes", "BTC", {})
