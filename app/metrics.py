"""Numbers about the running system, for Prometheus to collect.

Each process counts what it does itself and shows the totals at /metrics. Prometheus fetches them every few
seconds and works out rates. Counters only go up, so a missed visit loses detail but never events.

What no single process can know about itself, such as how far a consumer is behind, is in app/monitor.py.

Labels must have few possible values. Each combination is a time series of its own, so a user id as a label
would create one per user.
"""
from datetime import datetime, timezone
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest, start_http_server

from app.config import METRICS_PORT

# Gateways
accepted = Counter("whatsapp_events_accepted", "Events committed to the outbox, without repeated attempts", ["kind"])
delivered = Counter("whatsapp_messages_delivered", "New messages written to a socket. One per device that gets it")
# 1 second is one of the edges because an alert asks about it. Between edges, Prometheus can only estimate
delivery_seconds = Histogram(
    "whatsapp_delivery_seconds", "From accepting a message to writing it to a reader's socket",
    buckets=(.05, .1, .15, .2, .3, .5, .75, 1, 1.5, 2.5, 5, 10, 30))
open_sockets = Gauge("whatsapp_open_sockets", "WebSocket connections that have logged in")
rejected = Counter("whatsapp_rate_limited", "Requests refused by a rate limit", ["limit"])

# Workers
published = Counter("whatsapp_outbox_published", "Outbox rows that Kafka confirmed")
handled = Histogram("whatsapp_event_handling_seconds", "Time a consumer spends on one event", ["group"],
                    buckets=(.001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 5))
failures = Counter("whatsapp_event_failures", "Attempts to handle an event that raised an error", ["group"])

# Shown as 0 from the start. A series that first appears at 1 has no earlier value to compare with
for kind in ("MESSAGE", "EDIT", "DELETE", "REACTION"):
    accepted.labels(kind)
for limit in ("message", "login"):
    rejected.labels(limit)

def record_delivery(envelope:dict):
    if envelope.get("type") == "MESSAGE":
        delivered.inc()
        # Two computers' clocks. If they differ by more than the message took, this would be negative
        took = datetime.now(timezone.utc) - datetime.fromisoformat(envelope["sent_at"])
        delivery_seconds.observe(max(0, took.total_seconds()))

def render():
    return generate_latest(), CONTENT_TYPE_LATEST

def serve():
    """For the workers, which have no web server. Runs in a thread of its own."""
    if METRICS_PORT:
        start_http_server(METRICS_PORT)
