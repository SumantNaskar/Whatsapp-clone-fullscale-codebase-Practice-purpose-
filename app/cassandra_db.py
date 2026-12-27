"""What Cassandra stores. Every table is partitioned by chat, so everything about one chat is one fast read.

messages   what a chat looks like now, newest first, for scrolling back
chat_log   what happened in it, oldest first, for devices that were away. Only points at the messages"""
import json
import time
from datetime import timedelta, timezone
from cassandra.cluster import Cluster, NoHostAvailable
from cassandra.policies import RoundRobinPolicy, TokenAwarePolicy
from app.config import CASSANDRA_HOSTS
from app.logs import fields, log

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
    # CREATE ... IF NOT EXISTS leaves an existing table as it is, so later columns are added one by one
    "ALTER TABLE messages ADD IF NOT EXISTS edited_at timestamp",
    "ALTER TABLE messages ADD IF NOT EXISTS deleted_at timestamp",
    "ALTER TABLE messages ADD IF NOT EXISTS reply_to_id uuid",
    "ALTER TABLE messages ADD IF NOT EXISTS reply_to_sent_at timestamp",
    # The key allows one row per user and message. That is the rule "one reaction each": a second one
    # can only replace the first. The leading columns match messages, so a page of both is one range
    """CREATE TABLE IF NOT EXISTS reactions(
           chat_id       int,
           sent_at       timestamp,
           message_id    uuid,
           user_id       int,
           emoji         text,
           PRIMARY KEY   ((chat_id), sent_at, message_id, user_id)
       ) WITH CLUSTERING ORDER BY (sent_at DESC, message_id DESC, user_id ASC)""",
    # How far each member has got, one row each. "Read up to here" covers every earlier message
    """CREATE TABLE IF NOT EXISTS receipts(
           chat_id            int,
           user_id            int,
           delivered_id       uuid,
           delivered_sent_at  timestamp,
           read_id            uuid,
           read_sent_at       timestamp,
           PRIMARY KEY        ((chat_id), user_id)
       )""",
]

# TimeUUIDs count from 1582, in tenths of a microsecond. This is 1970 on that scale
UUID_EPOCH = 0x01b21dd213814000

_session = None

def get_cassandra_session():
    global _session 
    if _session:
        return _session
    
    for attempt in range(10):
        # Cluster holds config and connection pools; connect() returns the Session that runs queries
        # The driver would find both of these out for itself, but complains about it on every start
        cluster = Cluster(CASSANDRA_HOSTS, protocol_version=5, load_balancing_policy=TokenAwarePolicy(RoundRobinPolicy()))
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
            log.warning("Cassandra not ready yet", extra=fields(attempt=attempt+1, reason=str(e)))
            time.sleep(5)
    
    raise RuntimeError ("Failed to connect after multiple attempts")

def _write_time(moment):
    """A moment as Cassandra's write timestamp. For each column, the newest write timestamp wins."""
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    return round(moment.timestamp() * 1000) * 1000

def insert_message(chat_id, sender_id, content, message_id, sent_at, reply_to=None):
    # Written "as of" sent_at. When the outbox relay repeats this insert, it can't overwrite a later change.
    # Columns without a value are left out: writing a null would store a tombstone in every message
    values = {"chat_id": chat_id, "sent_at": sent_at, "message_id": message_id, "sender_id": sender_id,
              "content": content, "message_type": "text"}
    if reply_to is not None:
        values["reply_to_sent_at"], values["reply_to_id"] = reply_to
    get_cassandra_session().execute(
        f"INSERT INTO messages ({', '.join(values)}) VALUES ({', '.join(['%s']*len(values))}) USING TIMESTAMP %s",
        (*values.values(), _write_time(sent_at))
    )

def _change_message(chat_id, message_id, sent_at, changed_at, **columns):
    """Repeating a change with the same changed_at has no further effect."""
    # Gateways' clocks differ a little, so a change can be stamped before the message it changes. It would
    # then lose to the original and vanish without an error
    written_at = max(_write_time(changed_at), _write_time(sent_at)+1)
    get_cassandra_session().execute(
        "UPDATE messages USING TIMESTAMP %s SET "+", ".join(f"{name}=%s" for name in columns)
        +" WHERE chat_id=%s AND sent_at=%s AND message_id=%s",
        (written_at, *columns.values(), chat_id, sent_at, message_id)
    )

def edit_message(chat_id, message_id, sent_at, content, edited_at):
    _change_message(chat_id, message_id, sent_at, edited_at, content=content, edited_at=edited_at)

def delete_message(chat_id, message_id, sent_at, deleted_at):
    """Remove the content but keep the row, which tells everyone that something was deleted here."""
    _change_message(chat_id, message_id, sent_at, deleted_at, content=None, deleted_at=deleted_at)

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

def _select_by_message(table, chat_id, keys):
    if not keys:
        return []
    places = ", ".join(["(%s, %s)"]*len(keys))
    rows = get_cassandra_session().execute(
        f"SELECT * FROM {table} WHERE chat_id=%s AND (sent_at, message_id) IN ({places})",
        (chat_id, *[part for key in keys for part in key])
    )
    return list(rows)

def get_messages(chat_id, keys):
    """Several messages of one chat, by (sent_at, message_id)."""
    return _select_by_message("messages", chat_id, keys)

def get_reactions(chat_id, keys):
    """All reactions to these messages."""
    return [row for row in _select_by_message("reactions", chat_id, keys) if row.emoji]

def set_reaction(chat_id, message_id, sent_at, user_id, emoji, reacted_at):
    # Taking a reaction back stores "". Deleting the row would leave a tombstone that every later read of
    # this part of the chat has to step over
    get_cassandra_session().execute(
        "INSERT INTO reactions (chat_id, sent_at, message_id, user_id, emoji) VALUES (%s,%s,%s,%s,%s) USING TIMESTAMP %s",
        (chat_id, sent_at, message_id, user_id, emoji or "", _write_time(reacted_at))
    )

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

def message_position(message_id):
    """Where a message stands in its chat, in microseconds. Its id contains the time it was sent."""
    return (message_id.time - UUID_EPOCH) // 10

def advance_receipt(chat_id, user_id, status, message_id, sent_at):
    """Move a member's mark forward. It never moves back, in whatever order the calls arrive.

    The write timestamp is normally the time of writing. Here it's the message's position, so "the newest
    write wins" becomes "the furthest position wins"."""
    # Whoever has read a message has also received it
    marks = ("delivered", "read") if status == "READ" else ("delivered",)
    get_cassandra_session().execute(
        "UPDATE receipts USING TIMESTAMP %s SET "+", ".join(f"{mark}_id=%s, {mark}_sent_at=%s" for mark in marks)
        +" WHERE chat_id=%s AND user_id=%s",
        (message_position(message_id), *(message_id, sent_at)*len(marks), chat_id, user_id)
    )

def get_receipts(chat_id, user_id=None):
    if user_id is None:
        return list(get_cassandra_session().execute("SELECT * FROM receipts WHERE chat_id=%s", (chat_id,)))
    return list(get_cassandra_session().execute(
        "SELECT * FROM receipts WHERE chat_id=%s AND user_id=%s", (chat_id, user_id)))
