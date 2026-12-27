"""Concepts: waiting for dependencies, strategy and registry, signed links, encryption."""
import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock
import httpx
import pytest
from botocore.exceptions import ClientError
from cassandra.cluster import NoHostAvailable
from fastapi import Depends, FastAPI
from sqlalchemy import QueuePool, create_engine, inspect, text
from sqlalchemy.orm import sessionmaker
from app import cassandra_db, database, encryption, media, push_notification
from app.hmac_presigned_url import HardenedHMACSigner

def test_postgres_is_retried_until_it_is_up(monkeypatch):
    good = create_engine("sqlite://")
    monkeypatch.setattr(database, "engine", create_engine("sqlite:///Z:/no/such/folder/x.db"))
    monkeypatch.setattr(database.time, "sleep", lambda s: monkeypatch.setattr(database, "engine", good))
    database.init_db()
    assert "outbox_events" in inspect(good).get_table_names()

def test_cassandra_is_retried_and_failed_clusters_are_closed(monkeypatch):
    cluster = MagicMock()
    cluster.return_value.connect.side_effect = [NoHostAvailable("down", {}), session := MagicMock()]
    monkeypatch.setattr(cassandra_db, "Cluster", cluster)
    monkeypatch.setattr(cassandra_db, "_session", None)
    monkeypatch.setattr(cassandra_db.time, "sleep", lambda s: None)
    assert cassandra_db.get_cassandra_session() is session
    assert cluster.return_value.shutdown.call_count == 1

def test_signed_link_is_bound_to_method_path_and_time():
    signer = HardenedHMACSigner({"k1": "secret"})
    link = signer.generate_secure_token_link("cdn.example", "GET", "/Media/Cat 1.png", "k1")
    assert link.startswith("https://cdn.example/Media/Cat%201.png?")
    assert signer.verify_request_safety("GET", link)[0]
    assert not signer.verify_request_safety("PUT", link)[0]
    assert not signer.verify_request_safety("GET", link.replace("Media", "media"))[0]
    assert not signer.verify_request_safety("GET", link.replace("signature=", "signature=0"))[0]
    expired = signer.generate_secure_token_link("cdn.example", "GET", "/a", "k1", expires_in=-5)
    assert not signer.verify_request_safety("GET", expired)[0]

def test_only_the_recipient_can_decrypt():
    alice_private, alice_public = encryption.generate_device_keypair()
    bob_private, bob_public = encryption.generate_device_keypair()
    ciphertext = encryption.encrypt_message(alice_private, bytes(bob_public), "héllo")
    assert encryption.decrypt_message(bob_private, bytes(alice_public), ciphertext) == "héllo"
    eve_private, _ = encryption.generate_device_keypair()
    with pytest.raises(Exception):
        encryption.decrypt_message(eve_private, bytes(alice_public), ciphertext)

def test_bucket_is_created_through_the_internal_endpoint(monkeypatch):
    internal, public = MagicMock(), MagicMock()
    internal.head_bucket.side_effect = ClientError({"Error": {"Code": "404"}}, "HeadBucket")
    monkeypatch.setattr(media, "_internal_client", internal)
    monkeypatch.setattr(media, "_public_client", public)
    media.ensure_bucket_exists()
    assert internal.create_bucket.called and not public.create_bucket.called

def test_registry_builds_each_provider_once(monkeypatch):
    built = MagicMock()
    monkeypatch.setattr(push_notification.Providers, "_registry", {"test": built})
    monkeypatch.setattr(push_notification.Providers, "_instance", {})
    assert push_notification.get_provider("TEST") is push_notification.get_provider("test") is built.return_value
    assert built.call_count == 1

def test_ios_notification_has_an_alert_and_rejection_is_an_error():
    provider = object.__new__(push_notification.APNsProvider)
    provider._NotificationRequest = lambda **k: SimpleNamespace(**k)
    provider.client = MagicMock(send_notification=AsyncMock(return_value=SimpleNamespace(is_successful=False, description="BadDeviceToken")))
    with pytest.raises(RuntimeError, match="BadDeviceToken"):
        asyncio.run(provider.send("token", "Title", "Body", {"chat_id": 1}))
    message = provider.client.send_notification.call_args.args[0].message
    assert message["aps"] == {"alert": {"title": "Title", "body": "Body"}}

def test_a_rush_of_requests_does_not_deadlock_the_connection_pool(tmp_path, monkeypatch):
    """Each request uses a thread twice and keeps its connection in between. Without a limit, waiting
    requests take every thread, and the ones holding the connections can't get one to finish."""
    engine = create_engine(f"sqlite:///{(tmp_path/'t.db').as_posix()}", poolclass=QueuePool,
                           pool_size=2, max_overflow=0, pool_timeout=3)
    monkeypatch.setattr(database, "SessionLocal", sessionmaker(bind=engine))
    monkeypatch.setattr(database, "_request_slots", asyncio.Semaphore(2), raising=False)
    app = FastAPI()
    def current_user(db=Depends(database.get_db)):
        db.execute(text("SELECT 1"))
    @app.get("/")
    def endpoint(user=Depends(current_user), db=Depends(database.get_db)):
        db.execute(text("SELECT 1"))
    async def rush():
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app), base_url="http://test") as http:
            return await asyncio.gather(*[http.get("/") for _ in range(200)])
    assert {r.status_code for r in asyncio.run(rush())} == {200}
    engine.dispose()
