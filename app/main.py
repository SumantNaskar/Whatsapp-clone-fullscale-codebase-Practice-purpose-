import asyncio
from contextlib import asynccontextmanager
from fastapi import FastAPI, Response
from app import metrics, tracing
from app.config import GATEWAY_ID
from app.database import init_db
from app.logs import log, setup
from app.overview import router as overview_router
from app.groups import router as groups_router
from app.logins import router as logins_router
from app.profiles import router as profiles_router
from app.routes import router as rest_router
from app.websocket import router as ws_router
from app.connection_manager import manager
from app.cassandra_db import get_cassandra_session

def _log_listener_failure(task):
    if not task.cancelled() and task.exception():
        log.critical("Pubsub listener stopped", exc_info=task.exception())

@asynccontextmanager
async def lifespan(app: FastAPI):
    setup(GATEWAY_ID)
    tracing.start(GATEWAY_ID)
    # Both calls block while they retry, so keep them off the event loop
    await asyncio.to_thread(init_db)
    await asyncio.to_thread(get_cassandra_session)

    listener = asyncio.create_task(manager.start_pubsub_listener())
    listener.add_done_callback(_log_listener_failure)
    yield
    listener.cancel()

# FastAPI traces requests by itself as soon as tracing is on. For a WebSocket that is one span from connecting to
# hanging up, and everything a user sends in a day would end up in a single trace
app = FastAPI(title="Whatsapp clone fullscale", lifespan=lifespan, telemetry={"tracing": False})
app.include_router(logins_router)
app.include_router(rest_router)
app.include_router(profiles_router)
app.include_router(groups_router)
app.include_router(overview_router)
app.include_router(ws_router)

@app.get("/health")
async def health():
    # Only says that this process is responding. It names itself so you can see who nginx chose
    return {"status": "ok", "gateway": GATEWAY_ID}

@app.get("/metrics", include_in_schema=False)
async def show_metrics():
    # For Prometheus, which asks each gateway directly. nginx doesn't pass this on to the outside
    body, content_type = metrics.render()
    return Response(body, headers={"Content-Type": content_type})
