"""Message history. Partitioned by chat, newest first, so one chat's history is one fast read."""
import time
from cassandra.cluster import Cluster, NoHostAvailable
from app.config import CASSANDRA_HOSTS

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
            session.execute("""
                CREATE TABLE IF NOT EXISTS messages(
                            chat_id       int,
                            sent_at       timestamp,
                            message_id    uuid,
                            sender_id     int,
                            content       text,
                            message_type  text,
                            media_url     text,
                            status        text,
                            PRIMARY KEY   ((chat_id), sent_at, message_id)
                            ) WITH CLUSTERING ORDER BY (sent_at DESC, message_id DESC)
            """)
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

def get_chat_history(chat_id, limit=50, since=None):
    """The newest messages, newest first. since leaves out anything older than that time."""
    session = get_cassandra_session()
    conditions, params = ["chat_id=%s"], [chat_id]
    if since is not None:
        conditions.append("sent_at >= %s")
        params.append(since)
    rows = session.execute(
        "SELECT * FROM messages WHERE "+" AND ".join(conditions)+" LIMIT %s",
        (*params, limit)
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
