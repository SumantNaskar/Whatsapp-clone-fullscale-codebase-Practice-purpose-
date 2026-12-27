"""Concepts: independent consumer groups, strategy and registry, isolating one bad recipient."""
from datetime import datetime, timezone
from uuid import uuid4
import pytest
from app import logs, models, offline_push_consumer, push_notification
from tests.conftest import headers

@pytest.fixture
def pushed(monkeypatch):
    """Tokens that got a notification. The token "broken" always fails."""
    sent = []
    class Recorder(push_notification.PushProvider):
        def send(self, device_token, title, body, data):
            if device_token == "broken":
                raise RuntimeError("Unregistered")
            sent.append((device_token, title))
    monkeypatch.setattr(push_notification.Providers, "_registry", {})
    monkeypatch.setattr(push_notification.Providers, "_instance", {})
    push_notification.Providers.register_new_provider("android", Recorder)
    return sent

def add_tokens(sessions, tokens):
    with sessions() as db:
        db.add_all(models.PushToken(user_id=u, device_id="phone", platform="android", push_token=t)
                   for u, t in tokens.items())
        db.commit()

def test_channel_post_notifies_only_offline_subscribers(client, sessions, redis, pushed):
    chat_id = client.post("/channels", json={"title": "News"}, headers=headers(1)).json()["id"]
    for user_id in (2, 3):
        client.put(f"/channels/{chat_id}/subscription", headers=headers(user_id))
    add_tokens(sessions, {1: "alices", 2: "bobs", 3: "eves"})
    redis.sadd("devices:2", "phone")
    redis.set("conn:2:phone", "gateway-b")  # Bob is connected
    batch = {"kind": "MESSAGE", "chat_id": chat_id, "sender_id": 1, "after": 0, "until": None}
    client.portal.call(offline_push_consumer.handle_batch, batch)
    assert pushed == [("eves", "News")]

def test_do_not_disturb_silences_notifications(client, sessions, pushed):
    add_tokens(sessions, {2: "bobs"})
    for kind, expected in (("do_not_disturb", 0), ("busy", 1)):
        client.patch("/me/profile", json={"status": {"kind": kind}}, headers=headers(2))
        client.portal.call(offline_push_consumer.handle_event, {
            "kind": "MESSAGE", "chat_id": 1, "sender_id": 1, "message_id": uuid4(), "sent_at": datetime.now(timezone.utc)})
        assert len(pushed) == expected

def test_one_bad_token_does_not_stop_the_rest(client, sessions, pushed):
    with sessions() as db:
        db.add(models.ChatMember(chat_id=1, user_id=3))
        db.commit()
    add_tokens(sessions, {2: "broken", 3: "eves"})
    event = {"kind": "MESSAGE", "chat_id": 1, "sender_id": 1, "message_id": uuid4(), "sent_at": datetime.now(timezone.utc)}
    client.portal.call(offline_push_consumer.handle_event, event)
    assert [token for token, _ in pushed] == ["eves"]

def test_fake_provider_logs_but_hides_the_token(monkeypatch, caplog):
    caplog.handler.setFormatter(logs.JsonFormatter("offline-push"))
    caplog.set_level("INFO", logger="app")
    monkeypatch.setattr(push_notification.Providers, "_registry", {})
    monkeypatch.setattr(push_notification.Providers, "_instance", {})
    push_notification.use_fake_providers()
    push_notification.get_provider("ios").send("secret-token-123456", "Title", "Body", {"chat_id": 1})
    out = caplog.text
    assert "123456" in out and "Title" in out and "secret" not in out
