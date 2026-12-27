"""Log lines that programs can read: one JSON object each.

A sentence is easy to read and hard to search. Here the sentence stays the same every time, and everything
that varies has a field of its own:

    {"time": "...", "level": "INFO", "service": "relay", "message": "Event stored", "trace_id": "4bf9...", "message_id": "..."}

trace_id is the link to Jaeger: http://localhost:16686/trace/<trace_id> shows what happened before and after.
As in traces, there are ids in here, but never tokens, passwords or what somebody wrote.
"""
import json
import logging
import sys
import time

from app.config import LOG_LEVEL
from app.tracing import trace_id

# One logger for the whole app. log.info("What happened", extra=fields(chat_id=1))
log = logging.getLogger("app")

def fields(**values):
    return {"fields": values}

class JsonFormatter(logging.Formatter):
    def __init__(self, service:str):
        super().__init__()
        self.service = service

    def format(self, record:logging.LogRecord):
        line = {
            "time": time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(record.created))+f".{int(record.msecs):03d}Z",
            "level": record.levelname, "service": self.service, "message": record.getMessage()
        }
        if trace := trace_id():
            line["trace_id"] = trace
        line.update((name, value) for name, value in getattr(record, "fields", {}).items() if value is not None)
        if record.exc_info:
            # In a field, so that a stack trace of 30 lines is still one log line
            line["error"] = self.formatException(record.exc_info)
        return json.dumps(line, default=str, ensure_ascii=False)

def setup(service:str):
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonFormatter(service))
    logging.basicConfig(level=logging.WARNING, handlers=[handler], force=True)
    log.setLevel(LOG_LEVEL)
    logging.captureWarnings(True)
    # Uvicorn brings handlers of its own, which would write plain text
    for name in ("uvicorn", "uvicorn.error", "uvicorn.access"):
        logging.getLogger(name).handlers.clear()
        logging.getLogger(name).propagate = True
    # The last words of a process that crashes, which Python would also write as plain text
    sys.excepthook = lambda *error: (
        sys.__excepthook__(*error) if issubclass(error[0], KeyboardInterrupt) else log.critical("Crashed", exc_info=error))
