"""Concepts: structured logs, a correlation id, what must never be logged."""
import asyncio
import json
import re
import subprocess
import sys
from pathlib import Path
import pytest
from app import kafka_consumer, logs, tracing
from tests.conftest import connect
from tests.test_changes import relay, say
from tests.test_tracing import spans  # a fixture

@pytest.fixture
def lines(caplog):
    caplog.handler.setFormatter(logs.JsonFormatter("test"))
    caplog.set_level("INFO", logger="app")
    return lambda: [json.loads(line) for line in caplog.text.splitlines()]

def test_lines_carry_the_trace_and_not_the_message(client, sessions, spans, lines):
    with connect(client, 1) as alice:
        ack = say(alice, type="MESSAGE", content="secret words", client_msg_id="1")
        relay(sessions)
    trace_id = f"{spans()['relay'].context.trace_id:032x}"
    about_it = [line for line in lines() if line.get("event_id") == ack["msg_id"]]
    assert [line["message"] for line in about_it] == ["Accepted", "Event stored"]
    assert {line["trace_id"] for line in about_it} == {trace_id}
    assert "secret words" not in json.dumps(lines())

def test_an_error_is_one_line_with_its_stack_trace(lines):
    try:
        raise ValueError("first\nsecond")
    except ValueError:
        logs.log.warning("Failed", exc_info=True, extra=logs.fields(user_id=1, missing=None))
    (line,) = lines()
    assert line["error"].endswith("ValueError: first\nsecond") and "Traceback" in line["error"]
    assert line["user_id"] == 1 and "missing" not in line and "trace_id" not in line

def test_a_malformed_event_names_its_trace(lines):
    parent = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
    asyncio.run(kafka_consumer.process_message("group", b"{", None, traceparent=parent))
    assert lines()[0]["trace_id"] == tracing.id_of(parent)

def test_even_a_crash_and_other_libraries_write_json():
    script = "from app import logs; logs.setup('x'); import logging; logging.getLogger('kafka').error('lib'); logging.getLogger('uvicorn.error').warning('web'); import warnings; warnings.warn('old'); 1/0"
    out = subprocess.run([sys.executable, "-W", "default", "-c", script], capture_output=True, text=True)
    messages = [json.loads(line)["message"] for line in out.stdout.splitlines()]
    assert messages[:2] == ["lib", "web"] and "old" in messages[2] and messages[3:] == ["Crashed"] and not out.stderr

def test_nothing_prints_any_more():
    app = Path(logs.__file__).parent
    printing = {path.name for path in app.glob("*.py") if re.search(r"\bprint\(", path.read_text(encoding="utf-8"))}
    assert printing == {"transactional_outbox.py"}  # a demonstration, to be read by a person
