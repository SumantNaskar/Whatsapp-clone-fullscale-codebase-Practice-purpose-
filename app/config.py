import os

# Must be different for every API process: Redis routes messages to a gateway by this name
GATEWAY_ID = os.getenv("GATEWAY_ID", "gateway-local")

# 127.0.0.1, not localhost: Windows tries IPv6 first for localhost, which adds 2 seconds per connection
DATABASE_URL = os.getenv("DATABASE_URL", "postgresql+psycopg://postgres:password@127.0.0.1/whatsapp_clone")

REDIS_HOST = os.getenv("REDIS_HOST", "127.0.0.1")
REDIS_PORT = int(os.getenv("REDIS_PORT", 6379))

CASSANDRA_HOSTS = os.getenv("CASSANDRA_HOSTS", "127.0.0.1").split(",")

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:29092")
# Shared by the producer and both consumers, so the topic name can't drift apart
MESSAGE_EVENTS_TOPIC = "message-events"
CHANNEL_BATCHES_TOPIC = "channel-batches"

FANOUT_GROUP = "fan-out-consumer-group"
CHANNEL_GROUP = "channel-fan-out-consumer-group"
PUSH_GROUP = "offline-fan-out-consumer-group"
CHANNEL_PUSH_GROUP = "offline-channel-consumer-group"
CONSUMER_GROUPS = {
    FANOUT_GROUP: MESSAGE_EVENTS_TOPIC, PUSH_GROUP: MESSAGE_EVENTS_TOPIC,
    CHANNEL_GROUP: CHANNEL_BATCHES_TOPIC, CHANNEL_PUSH_GROUP: CHANNEL_BATCHES_TOPIC
}

# Where a worker shows its metrics. 0 turns this off, because two processes on one computer can't share a port
METRICS_PORT = int(os.getenv("METRICS_PORT", 0))

# DEBUG, INFO, WARNING or ERROR. At INFO, every message leaves a line in each process it passes
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")

# Where finished spans go, such as http://jaeger:4318/v1/traces. Empty turns tracing off
TRACES_URL = os.getenv("TRACES_URL", "")
# The share of traces to record, from 0 to 1. A busy service would record far fewer than all
TRACE_RATIO = float(os.getenv("TRACE_RATIO", 1))

# How many messages a second one user may send for long, and how many in one go
SEND_RATE = float(os.getenv("SEND_RATE", 10))
SEND_BURST = int(os.getenv("SEND_BURST", 30))

# After this many wrong passwords, for one account or from one address, logging in is refused for a while
LOGIN_MAX_FAILURES = int(os.getenv("LOGIN_MAX_FAILURES", 5))
LOGIN_LOCKOUT_SECONDS = int(os.getenv("LOGIN_LOCKOUT_SECONDS", 300))
# The host name of our own proxy, whose X-Real-IP header can be believed. Empty if there is none
TRUSTED_PROXY = os.getenv("TRUSTED_PROXY", "")

# "fake" logs notifications instead of sending them
PUSH_PROVIDER = os.getenv("PUSH_PROVIDER", "real")

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "localhost:9000")
MINIO_PUBLIC_ENDPOINT = os.getenv("MINIO_PUBLIC_ENDPOINT", "localhost:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin")
MINIO_BUCKET = os.getenv("MINIO_BUCKET", "media")