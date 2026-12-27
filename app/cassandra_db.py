"""What Cassandra stores. Every table is partitioned by chat, so everything about one chat is one fast read.

messages   what a chat looks like now, newest first, for scrolling back
chat_log   what happened in it, oldest first, for devices that were away. Only points at the messages"""
import json
import time
from datetime import timedelta
from cassandra.cluster import Cluster, NoHostAvailable
from app.config import CASSANDRA_HOSTS

# How long a device can be away and still catch up from the log. After that it reloads the history
LOG_RETENTION = timedelta(days=30)

SCHEMA = [
    """CREATE TABLE IF NOT EXISTS messages(
           chat_id       int,
           sent_at       timestamp,
           message_id    uuid,
           sender_id     int,
           content       text,
           message_type  text,
           media_url     text,
           status        text,
           PRIMARY KEY   ((chat_id), sent_at, message_id)
       ) WITH CLUSTERING ORDER BY (sent_at DESC, message_id DESC)""",
    f"""CREATE TABLE IF NOT EXISTS chat_log(
           chat_id       int,
           sent_at       timestamp,
           event_id      uuid,
           sender_id     int,
           kind          text,
           payload       text,
           PRIMARY KEY   ((chat_id), sent_at, event_id)
       ) WITH default_time_to_live = {int(LOG_RETENTION.total_seconds())}""",
]

_session = None

def get_cassandra_session():
    global _session 
    if _session:
        return _session
    
    for attempt in range(10):
        # Cluster holds config and connection pools; connect() returns the Session that runs queries
        cluster = Cluster(CASSANDRA_HOSTS)
        try:
            session = cluster.connect()
            session.execute("""
                CREATE KEYSPACE IF NOT EXISTS whatsapp
                WITH replication = {'class': 'SimpleStrategy', 'replication_factor': '1'}
            """)
            session.set_keyspace("whatsapp")
            for statement in SCHEMA:
                session.execute(statement)
            _session = session
            return _session
        except NoHostAvailable as e:
            cluster.shutdown()
            print(f"Cassandra not ready yet ({attempt+1}): "+str(e))
            time.sleep(5)
    
    raise RuntimeError ("Failed to connect after multiple attempts")

def insert_message(chat_id, sender_id, content, message_id, sent_at, message_type="text", media_url=None):
    session = get_cassandra_session()
    # Cassandra keeps the write with the newest timestamp. Using sent_at means that when the
    # outbox relay repeats this insert, it can't overwrite a later READ status with SENT.
    write_timestamp = int(sent_at.timestamp() * 1_000_000)

    session.execute("""
        INSERT INTO messages (
                    chat_id,
                    sent_at,
                    message_id,
                    sender_id,
                    content,
                    message_type,
                    media_url,
                    status
                    )
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s)
        USING TIMESTAMP %s
    """,
        (chat_id,sent_at,message_id,sender_id,content,message_type,media_url,"SENT",write_timestamp))

def get_chat_history(chat_id, limit=50, since=None, before=None, before_id=None):
    """A page of messages, newest first: those older than before, but not older than since.

    Messages can share a millisecond. With before alone, the rest of such a group would be skipped when
    a page ends inside it; before_id says exactly where the last page ended."""
    conditions, params = ["chat_id=%s"], [chat_id]
    # Cassandra only combines two limits on one column if both are written as tuples
    if since is not None:
        conditions.append("(sent_at) >= (%s)")
        params.append(since)
    if before_id is not None:
        conditions.append("(sent_at, message_id) < (%s, %s)")
        params += [before, before_id]
    elif before is not None:
        conditions.append("(sent_at) < (%s)")
        params.append(before)
    rows = get_cassandra_session().execute(
        "SELECT * FROM messages WHERE "+" AND ".join(conditions)+" LIMIT %s", (*params, limit)
    )
    return list(rows)

def get_messages(chat_id, keys):
    """Several messages of one chat, by (sent_at, message_id)."""
    if not keys:
        return []
    places = ", ".join(["(%s, %s)"]*len(keys))
    rows = get_cassandra_session().execute(
        f"SELECT * FROM messages WHERE chat_id=%s AND (sent_at, message_id) IN ({places})",
        (chat_id, *[part for key in keys for part in key])
    )
    return list(rows)

def append_to_log(chat_id, sent_at, event_id, sender_id, kind, payload):
    get_cassandra_session().execute(
        "INSERT INTO chat_log (chat_id, sent_at, event_id, sender_id, kind, payload) VALUES (%s,%s,%s,%s,%s,%s)",
        (chat_id, sent_at, event_id, sender_id, kind, json.dumps(payload))
    )

def read_log(chat_id, start, after_id=None, limit=200):
    """Events in order, from the time start, or right after the event (start, after_id)."""
    if after_id is None:
        condition, params = "(sent_at) >= (%s)", (start,)
    else:
        condition, params = "(sent_at, event_id) > (%s, %s)", (start, after_id)
    rows = get_cassandra_session().execute(
        f"SELECT * FROM chat_log WHERE chat_id=%s AND {condition} LIMIT %s", (chat_id, *params, limit)
    )
    return list(rows)

def get_message(chat_id, message_id, sent_at):
    session = get_cassandra_session()
    rows = session.execute(
        "SELECT * FROM messages WHERE chat_id=%s AND message_id=%s AND sent_at=%s",
        (chat_id, message_id, sent_at)
    )

    return next(iter(rows), None)

def update_message_status(chat_id, message_id, sent_at, new_status):
    session = get_cassandra_session()
    session.execute("UPDATE messages SET status=%s WHERE chat_id=%s AND message_id=%s AND sent_at=%s",
                    (new_status, chat_id, message_id, sent_at))
