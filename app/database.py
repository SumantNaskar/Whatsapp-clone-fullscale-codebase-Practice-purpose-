import time
from sqlalchemy import create_engine, text
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import sessionmaker, DeclarativeBase
from app.config import DATABASE_URL

engine = create_engine(DATABASE_URL)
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
            return
        except OperationalError as e:
            print(f"Postgres not ready yet ({attempt+1}): "+str(e))
            last_error = e
            time.sleep(5)

    raise RuntimeError("Failed to connect to Postgres after multiple attempts") from last_error

def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()

