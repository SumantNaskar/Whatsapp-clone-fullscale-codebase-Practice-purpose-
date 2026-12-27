"""Measures from outside what a process can't tell about itself.

A relay that has crashed doesn't report that messages are waiting. A consumer that hangs doesn't report that
it's falling behind. So neither measures itself: this process asks Postgres and Kafka directly, at the moment
Prometheus asks it.

Run it with: python -m app.monitor
"""
import time
from datetime import datetime, timezone
from confluent_kafka import ConsumerGroupTopicPartitions, TopicPartition
from confluent_kafka.admin import AdminClient, OffsetSpec
from prometheus_client import REGISTRY
from prometheus_client.core import GaugeMetricFamily
from sqlalchemy import func, select

from app import metrics
from app.config import CONSUMER_GROUPS, KAFKA_BOOTSTRAP_SERVERS
from app.database import SessionLocal
from app.events import utc
from app.logs import fields, log, setup
from app.models import OutboxEvent

TIMEOUT_SECONDS = 4   # less than Prometheus waits, so one silent store doesn't hide the other's numbers

def outbox_backlog():
    """How many events wait to be published, and for how many seconds the oldest has waited."""
    with SessionLocal() as db:
        waiting, oldest = db.execute(
            select(func.count(), func.min(OutboxEvent.sent_at)).where(OutboxEvent.published_at.is_(None))).one()
    age = (datetime.now(timezone.utc) - utc(oldest)).total_seconds() if oldest else 0
    return waiting, max(0, age)

def consumer_lag(admin:AdminClient):
    """{group: how many events it hasn't finished}. Works whether or not the group's processes are running."""
    topics = admin.list_topics(timeout=TIMEOUT_SECONDS).topics
    lag = {}
    for group, topic in CONSUMER_GROUPS.items():
        if topic not in topics:
            continue   # nothing has been sent yet
        partitions = [TopicPartition(topic, p) for p in topics[topic].partitions]
        ends = admin.list_offsets({p: OffsetSpec.latest() for p in partitions}, request_timeout=TIMEOUT_SECONDS)
        starts = admin.list_offsets({p: OffsetSpec.earliest() for p in partitions}, request_timeout=TIMEOUT_SECONDS)
        request = ConsumerGroupTopicPartitions(group, partitions)
        done = admin.list_consumer_group_offsets([request], request_timeout=TIMEOUT_SECONDS)[group].result()
        # A negative offset means the group hasn't finished anything there, so everything is still to do
        lag[group] = sum(
            ends[p].result().offset - (p.offset if p.offset >= 0 else starts[p].result().offset)
            for p in done.topic_partitions)
    return lag

class Monitor:
    def __init__(self, admin:AdminClient):
        self.admin = admin

    def collect(self):
        # If a store can't be asked, its numbers are left out. A made-up 0 would look healthy
        try:
            waiting, age = outbox_backlog()
            yield GaugeMetricFamily("whatsapp_outbox_waiting", "Events not yet published", waiting)
            yield GaugeMetricFamily("whatsapp_outbox_oldest_seconds", "Age of the oldest unpublished event", age)
        except Exception as e:
            log.warning("Can't measure the outbox", extra=fields(reason=repr(e)))
        try:
            family = GaugeMetricFamily("whatsapp_consumer_lag", "Events a consumer group hasn't finished", labels=["group"])
            for group, behind in consumer_lag(self.admin).items():
                family.add_metric([group], behind)
            yield family
        except Exception as e:
            log.warning("Can't measure consumer lag", extra=fields(reason=repr(e)))

if __name__ == "__main__":
    setup("monitor")
    REGISTRY.register(Monitor(AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS})))
    metrics.serve()
    log.info("Started")
    while True:
        time.sleep(3600)
