import re
import uuid
from datetime import datetime, timezone
from types import SimpleNamespace

TYPES = {"chat_id": int, "sender_id": int, "message_id": uuid.UUID, "sent_at": datetime, "status": str, "content": str}

def _key(row):
    sent_at = row["sent_at"]
    if sent_at.tzinfo is None:
        sent_at = sent_at.replace(tzinfo=timezone.utc)
    return row["chat_id"], row["message_id"], sent_at

class FakeCassandra:
    """Just enough Cassandra to be strict: it checks column types, needs the whole primary key,
    lets UPDATE create rows, and keeps the write with the newest timestamp."""

    def __init__(self):
        self.rows = {}
        self.fail = False

    def execute(self, cql, params):
        if self.fail:
            raise ConnectionError("Cassandra is down")
        cql = " ".join(cql.split())
        now = int(datetime.now(timezone.utc).timestamp()*1_000_000)

        if cql.startswith("INSERT"):
            columns = [c.strip() for c in re.search(r"\((.*?)\)", cql)[1].split(",")]
            *values, written_at = params
            return self._write(dict(zip(columns, values, strict=True)), written_at)
        columns = re.findall(r"(\w+)=%s", cql)
        if cql.startswith("UPDATE"):
            return self._write(dict(zip(columns, params, strict=True)), now)
        if "LIMIT %s" in cql:
            rows = [r for k, r in self.rows.items() if k[0] == params[0]]
            rows.sort(key=lambda r: r["sent_at"][0], reverse=True)
            return [self._row(r) for r in rows[:params[1]]]
        row = self.rows.get(_key(self._check(dict(zip(columns, params, strict=True)))))
        return [self._row(row)] if row else []

    def _check(self, values):
        for column, value in values.items():
            if column in TYPES:
                assert isinstance(value, TYPES[column]), f"{column} got a {type(value).__name__}"
        return values

    def _write(self, values, written_at):
        row = self.rows.setdefault(_key(self._check(values)), {})
        for column, value in values.items():
            if column not in row or written_at >= row[column][1]:
                row[column] = (value, written_at)

    def _row(self, row):
        return SimpleNamespace(**{column: value for column, (value, _) in row.items()})
