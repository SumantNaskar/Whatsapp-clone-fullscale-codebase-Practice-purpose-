import time
from sqlalchemy import create_engine
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import sessionmaker, DeclarativeBase
from app.config import DATABASE_URL

engine = create_engine(DATABASE_URL)
SessionLocal = sessionmaker(bind=engine)

class Base(DeclarativeBase):
    pass

def init_db():
    for attempt in range(10):
        try:
            Base.metadata.create_all(bind=engine)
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

