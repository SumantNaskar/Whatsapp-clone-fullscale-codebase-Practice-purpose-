import asyncio
from fastapi import FastAPI
from app.database import engine, Base
from app.routes import router as rest_router
from app.websocket import router as ws_router
from app.connection_manager import manager
from app.cassandra_db import get_cassandra_session

Base.metadata.create_all(bind=engine)
get_cassandra_session()

app = FastAPI(title="Whatsapp clone fullscale")
app.include_router(rest_router)
app.include_router(ws_router)

@app.on_event("startup")
async def start_pubsub_listener():
    asyncio.create_task(manager.start_pubsub_listener())
