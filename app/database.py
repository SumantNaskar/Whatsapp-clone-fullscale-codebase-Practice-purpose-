import asyncio
import time
from sqlalchemy import create_engine, text
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import sessionmaker, DeclarativeBase
from app.config import DATABASE_URL
from app.logs import fields, log
from app.migrations import migrate

MAX_CONNECTIONS = 15
engine = create_engine(DATABASE_URL, pool_size=MAX_CONNECTIONS, max_overflow=0)
SessionLocal = sessionmaker(bind=engine)

# Any number works, as long as every process uses the same one
SETUP_LOCK_ID = 1

class Base(DeclarativeBase):
    pass

def init_db():
    for attempt in range(10):
        try:
            with engine.begin() as connection:
                # create_all checks, then creates. Two gateways starting together would both see
                # "missing" and one would crash, so they take turns. The commit frees the lock
                if connection.dialect.name == "postgresql":
                    connection.execute(text("SELECT pg_advisory_xact_lock(:id)"), {"id": SETUP_LOCK_ID})
                Base.metadata.create_all(bind=connection)
                if connection.dialect.name == "postgresql":
                    migrate(connection)
            return
        except OperationalError as e:
            log.warning("Postgres not ready yet", extra=fields(attempt=attempt+1, reason=str(e)))
            last_error = e
            time.sleep(5)

    raise RuntimeError("Failed to connect to Postgres after multiple attempts") from last_error

# A request keeps its connection from the login check until it's finished, and needs a thread for each
# step. In a rush, waiting requests would take every thread, and those holding the connections couldn't
# get one to finish: a deadlock. So requests wait here, before they hold anything.
_request_slots = asyncio.Semaphore(MAX_CONNECTIONS)

async def get_db():
    async with _request_slots:
        db = SessionLocal()
        try:
            yield db
        finally:
            # Not in a thread, because that would mean waiting for one while holding a connection
            db.close()

