import pytest
from confluent_kafka import KafkaError

from imhear_market_data import broker


@pytest.mark.parametrize(
    "code,retryable",
    [(KafkaError.TOPIC_AUTHORIZATION_FAILED, False), (KafkaError._MSG_TIMED_OUT, True)],
)
def test_delivery_failure_classifies_authorization_and_timeout(monkeypatch, code, retryable):
    class Producer:
        def __init__(self, config):
            pass

        def produce(self, topic, *, key, value, on_delivery):
            on_delivery(KafkaError(code), None)

        def flush(self, seconds):
            return 0

    monkeypatch.setattr(broker, "Producer", Producer)
    with pytest.raises(RuntimeError) as failure:
        broker.Sender("test-documents").send("005930", b"{}")
    assert getattr(failure.value, "retryable", None) is retryable
