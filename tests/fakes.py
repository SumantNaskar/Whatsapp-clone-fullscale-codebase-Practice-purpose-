import re
import uuid
from datetime import datetime, timezone
from types import SimpleNamespace

TYPES = {"chat_id": int, "sender_id": int, "user_id": int, "message_id": uuid.UUID, "event_id": uuid.UUID,
         "sent_at": datetime, "content": str}

# Each table's partition key and clustering columns, and which of them are sorted in descending order
TABLES = {
    "messages": (("chat_id", "sent_at", "message_id"), ("sent_at", "message_id")),
    "reactions": (("chat_id", "sent_at", "message_id", "user_id"), ("sent_at", "message_id")),
    "receipts": (("chat_id", "user_id"), ()),
    "chat_log": (("chat_id", "sent_at", "event_id"), ()),
}

# Columns that may be missing from a row. Cassandra returns null for them
OPTIONAL = ("edited_at", "deleted_at", "reply_to_id", "reply_to_sent_at",
            "delivered_id", "delivered_sent_at", "read_id", "read_sent_at")

def _stored(value):
    """What Cassandra keeps: times have milliseconds, and come back in UTC but without saying so."""
    if isinstance(value, tuple):
        return tuple(_stored(v) for v in value)
    if isinstance(value, datetime):
        if value.tzinfo is not None:
            value = value.astimezone(timezone.utc).replace(tzinfo=None)
        return value.replace(microsecond=value.microsecond//1000*1000)
    return value

def _sortable(key):
    # Cassandra sorts version 1 UUIDs by the time inside them
    return tuple((v.time, v.bytes) if isinstance(v, uuid.UUID) else v for v in key)

class FakeCassandra:
    """Just enough Cassandra to be strict: it checks column types, reads one partition at a time, needs
    the whole primary key to write, lets UPDATE create rows, and keeps the write with the newest timestamp."""

    def __init__(self):
        self.tables = {name: {} for name in TABLES}
        self.fail = False

    @property
    def rows(self):
        return self.tables["messages"]

    def execute(self, cql, params):
        if self.fail:
            raise ConnectionError("Cassandra is down")
        cql = " ".join(cql.split())
        assert cql.count("%s") == len(params), "wrong number of parameters"
        params = iter(params)
        table = re.search(r"(?:INTO|UPDATE|FROM) (\w+)", cql)[1]
        now = int(datetime.now(timezone.utc).timestamp()*1_000_000)

        if cql.startswith("INSERT"):
            values = {c.strip(): next(params) for c in re.search(r"\((.*?)\)", cql)[1].split(",")}
            return self._write(table, values, next(params) if "USING TIMESTAMP %s" in cql else now)
        if cql.startswith("UPDATE"):
            written_at = next(params) if "USING TIMESTAMP %s" in cql else now
            return self._write(table, {c: next(params) for c in re.findall(r"(\w+) ?= ?%s", cql)}, written_at)
        return self._select(table, cql, params)

    def _select(self, table, cql, params):
        primary_key, descending = TABLES[table]
        found = {k: v for k, v in self.tables[table].items()}
        where = re.search(r"WHERE (.*?)(?: LIMIT %s)?$", cql)[1].split(" AND ")
        assert where[0].replace(" ", "") == "chat_id=%s", "a query must name its partition first"
        for condition in where:
            columns, operator = re.match(r"\(?([\w, ]+?)\)? ?(<=|>=|=|<|>|IN) ?[(%]", condition).groups()
            columns = tuple(c.strip() for c in columns.split(","))
            assert all(c in primary_key for c in columns), f"can't filter {table} by {columns}"
            if operator == "IN":
                wanted = [tuple(_stored(next(params)) for _ in columns) for _ in range(condition.count("%s")//len(columns))]
                matches = lambda left: left in [_sortable(w) for w in wanted]
            else:
                right = _sortable(tuple(_stored(self._checked(c, next(params))) for c in columns))
                compare = {"=": "__eq__", "<": "__lt__", ">": "__gt__", "<=": "__le__", ">=": "__ge__"}[operator]
                matches = lambda left, right=right, compare=compare: getattr(left, compare)(right)
            positions = [primary_key.index(c) for c in columns]
            found = {k: v for k, v in found.items() if matches(_sortable(tuple(k[p] for p in positions)))}
        keys = list(found)
        for position, column in reversed(list(enumerate(primary_key))):  # sorting is stable, so the first column decides
            keys.sort(key=lambda k: _sortable(k)[position], reverse=column in descending)
        rows = [self._row(found[k]) for k in keys]
        return rows[:next(params)] if cql.endswith("LIMIT %s") else rows

    def _checked(self, column, value):
        if column in TYPES and value is not None:
            assert isinstance(value, TYPES[column]), f"{column} got a {type(value).__name__}"
        return value

    def _write(self, table, values, written_at):
        values = {c: _stored(self._checked(c, v)) for c, v in values.items()}
        row = self.tables[table].setdefault(tuple(values[c] for c in TABLES[table][0]), {})
        for column, value in values.items():
            if column not in row or written_at >= row[column][1]:
                row[column] = (value, written_at)

    def _row(self, row):
        return SimpleNamespace(**{**dict.fromkeys(OPTIONAL), **{column: value for column, (value, _) in row.items()}})
