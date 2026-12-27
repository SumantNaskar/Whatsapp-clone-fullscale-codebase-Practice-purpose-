"""Concepts: context propagation, causality across processes, telemetry that must not hold up the work."""
import asyncio
import json
from datetime import datetime, timezone
from uuid import uuid1
import pytest
from confluent_kafka import Consumer
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from app import config, kafka_consumer, kafka_fanout_consumer, main, models, tracing
from app.connection_manager import manager
from tests.conftest import connect
from tests.test_changes import relay, say

@pytest.fixture
def spans(monkeypatch):
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    monkeypatch.setattr(tracing, "_tracer", lambda: provider.get_tracer("test"))
    return lambda: {span.name: span for span in exporter.get_finished_spans()}

def published(topic):
    """The latest event on a topic, as Kafka hands it over."""
    consumer = Consumer({"bootstrap.servers": config.KAFKA_BOOTSTRAP_SERVERS, "group.id": str(uuid1()), "auto.offset.reset": "earliest"})
    consumer.subscribe([topic])
    latest = None
    while (msg := consumer.poll(5 if latest is None else 0.5)) is not None:
        if latest is None or msg.timestamp() >= latest.timestamp():
            latest = msg
    consumer.close()
    return latest

def test_one_trace_from_sender_to_reader(client, sessions, redis, spans):
    with connect(client, 1) as alice, connect(client, 2) as bob:
        ack = say(alice, type="MESSAGE", content="secret words", client_msg_id="1")
        relay(sessions)
        msg = published(config.MESSAGE_EVENTS_TOPIC)
        assert json.loads(msg.value())["message_id"] == ack["msg_id"]

        # The worker has no sockets of its own, so it has to go through Redis
        there = redis.pubsub()
        there.subscribe("gateway-channel:elsewhere")
        there.get_message(timeout=2)
        redis.set("conn:2:phone", "elsewhere")
        client.portal.call(kafka_consumer.process_message, "fanout", msg.value(), kafka_fanout_consumer.handle_event,
                           kafka_consumer.parse_event, kafka_consumer._traceparent(msg))
        client.portal.call(manager._on_chat_payload, json.loads(there.get_message(timeout=2)["data"]))
        assert bob.receive_json()["type"] == "MESSAGE"

    found = spans()
    order = ["receive MESSAGE", "save to outbox", "relay", "fanout", "deliver"]
    assert [found[child].parent.span_id for child in order[1:]] == [found[parent].context.span_id for parent in order[:-1]]
    assert len({span.context.trace_id for span in found.values()}) == 1
    assert "secret words" not in "".join(span.to_json() for span in found.values())

def test_nothing_is_traced_that_no_user_began(client, sessions, redis, spans):
    with connect(client, 1) as alice, connect(client, 2):
        alice.send_json({"type": "TYPING", "chat_id": 1})
        alice.send_json({"type": "PING"})
        assert alice.receive_json() == {"type": "PONG"}
    client.portal.call(manager.send_to_user, 2, {"type": "X"})
    assert spans() == {}

def test_a_failed_attempt_shows_in_the_trace(redis, spans, monkeypatch):
    async def no_wait(seconds):
        pass
    monkeypatch.setattr(kafka_consumer.asyncio, "sleep", no_wait)
    attempts = []
    async def handler(event):
        attempts.append(tracing.trace_id())
        if len(attempts) == 1:
            raise RuntimeError("Redis is down")
    raw = json.dumps({"chat_id": 1, "message_id": str(uuid1()), "sender_id": 1, "sent_at": datetime.now(timezone.utc).isoformat()})
    parent = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
    asyncio.run(kafka_consumer.process_message("group", raw, handler, traceparent=parent))
    assert attempts == ["0af7651916cd43dd8448eb211c80319c"]*2
    assert spans()["group"].attributes["attempt"] == 2

def test_everything_works_without_tracing(client, sessions):
    with connect(client, 1) as alice:
        assert say(alice, type="MESSAGE", content="hi", client_msg_id="1")["type"] == "ACK"
    relay(sessions)
    assert tracing.current() is None and tracing.trace_id() is None
    with sessions() as db:
        assert db.query(models.OutboxEvent).one().traceparent is None

def test_each_message_begins_a_trace_of_its_own(client, sessions, spans):
    """FastAPI's own span would hold a connection's messages together for as long as it lasts."""
    assert main.app._telemetry["tracing"] is False
    seen = []
    with tracing.begin("connection"):
        for _ in range(2):
            with tracing.begin("message"):
                seen.append(tracing.trace_id())
        assert len({tracing.trace_id(), *seen}) == 3
