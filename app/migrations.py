"""Changes to tables that already exist.

create_all() creates missing tables but never touches existing ones, so a new column in models.py isn't
enough: the database of a running system would lack it. Each step here runs once, in order, and
schema_migrations remembers which have run.

A new database gets everything from create_all() and then runs these steps too, so each one must do no
harm when its work is already done.

Old and new versions of the app run side by side during a deployment. A step may therefore only add
things that old code can ignore, such as a column with a default. Removing one takes a later deployment,
when nothing uses it any more.
"""
from sqlalchemy import text

from app.logs import fields, log

MIGRATIONS = [
    ("roles in chats", [
        "ALTER TABLE chat_members ADD COLUMN IF NOT EXISTS role VARCHAR(10) NOT NULL DEFAULT 'member'",
        # Nothing prevented duplicates before, and the unique index can't be built over them
        "DELETE FROM chat_members a USING chat_members b WHERE a.chat_id = b.chat_id AND a.user_id = b.user_id AND a.id > b.id",
        "CREATE UNIQUE INDEX IF NOT EXISTS uq_chat_member ON chat_members (chat_id, user_id)",
        # Existing groups need an admin too. Who created them wasn't recorded, so take the earliest member
        """UPDATE chat_members SET role = 'admin' WHERE id IN (
               SELECT min(m.id) FROM chat_members m JOIN chats c ON c.id = m.chat_id
               WHERE c.is_group GROUP BY m.chat_id HAVING bool_and(m.role <> 'admin'))""",
    ]),
    ("outbox events other than messages", [
        "ALTER TABLE outbox_events ADD COLUMN IF NOT EXISTS kind VARCHAR(20) NOT NULL DEFAULT 'MESSAGE'",
        "ALTER TABLE outbox_events ADD COLUMN IF NOT EXISTS payload JSON",
    ]),
    ("events about an earlier message", [
        "ALTER TABLE outbox_events ADD COLUMN IF NOT EXISTS target_id UUID",
        "CREATE INDEX IF NOT EXISTS ix_outbox_events_target_id ON outbox_events (target_id)",
    ]),
    ("push tokens end with the login", [
        "ALTER TABLE push_tokens ADD COLUMN IF NOT EXISTS session_id UUID",
        "CREATE INDEX IF NOT EXISTS ix_push_tokens_session_id ON push_tokens (session_id)",
    ]),
    ("find a user's chats", [
        "CREATE INDEX IF NOT EXISTS ix_chat_member_user ON chat_members (user_id)",
    ]),
    ("traces continue in the relay", [
        "ALTER TABLE outbox_events ADD COLUMN IF NOT EXISTS traceparent VARCHAR(55)",
    ]),
]

def migrate(connection):
    """Runs inside init_db's transaction and lock. Postgres can undo schema changes, so a step that
    fails leaves nothing half done."""
    connection.execute(text(
        "CREATE TABLE IF NOT EXISTS schema_migrations (name TEXT PRIMARY KEY, applied_at TIMESTAMPTZ DEFAULT now())"))
    applied = set(connection.scalars(text("SELECT name FROM schema_migrations")))
    for name, statements in MIGRATIONS:
        if name in applied:
            continue
        for statement in statements:
            connection.execute(text(statement))
        connection.execute(text("INSERT INTO schema_migrations (name) VALUES (:name)"), {"name": name})
        log.info("Migrated", extra=fields(step=name))
