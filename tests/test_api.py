"""Concepts: authentication, authorisation, validation at the boundary, HTTP status codes."""
import base64
import os
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from unittest.mock import patch
import pytest
from botocore.exceptions import EndpointConnectionError
from jose import jwt
from app import auth, models, routes
from tests.conftest import headers, session_of, token

def signed(**claims):
    claims = {"exp": datetime.now(timezone.utc) + timedelta(hours=1), **claims}
    return jwt.encode(claims, auth.SECRET_KEY, algorithm=auth.ALGORITHM)

def test_register_login_and_use_the_token(client):
    account = {"username": "carol", "password": "password1"}
    assert client.post("/auth/register", json=account).status_code == 201
    assert client.post("/auth/register", json=account).status_code == 409
    token = client.post("/auth/login", json=account).json()["access_token"]
    assert client.get("/chats", headers={"Authorization": "Bearer "+token}).json() == []
    assert client.post("/auth/login", json={**account, "password": "x"}).status_code == 401

def test_nul_characters_are_refused_not_crashed_on(client):
    assert client.post("/auth/register", json={"username": "ca\0rol", "password": "password1"}).status_code == 422
    assert client.post("/chats", json={"member_usernames": ["b\0b"]}, headers=headers(1)).status_code == 422

@pytest.mark.parametrize("password", ["short", "a"*73, "é"*40])
def test_password_rules(client, password):
    assert client.post("/auth/register", json={"username": "carol", "password": password}).status_code == 422

SESSION = str(session_of(1))

@pytest.mark.parametrize("bad", [
    "garbage", signed(user_id=1), signed(sub="abc", sid=SESSION), signed(sub="99", sid=SESSION),
    signed(sub="1"), signed(sub="1", sid="abc"),
    signed(sub="1", sid=str(session_of(2))),  # somebody else's session
    signed(sub="1", sid=SESSION, exp=datetime.now(timezone.utc) - timedelta(hours=1))
])
def test_bad_tokens_get_401(client, bad):
    assert client.get("/chats", headers={"Authorization": "Bearer "+signed(sub="1", sid=SESSION)}).status_code == 200
    assert client.get("/chats", headers={"Authorization": "Bearer "+bad}).status_code == 401

def test_token_lasts_an_hour():
    expires = jwt.get_unverified_claims(token(1))["exp"]
    assert 3500 < expires - datetime.now(timezone.utc).timestamp() <= 3600

def test_app_refuses_to_start_without_a_secret_key():
    env = {k: v for k, v in os.environ.items() if k != "SECRET_KEY"}
    result = subprocess.run([sys.executable, "-c", "import app.auth"], env=env, capture_output=True, text=True)
    assert result.returncode != 0 and "SECRET_KEY" in result.stderr

def test_creating_chats(client):
    def create(**body):
        return client.post("/chats", json=body, headers=headers(1))
    assert create(member_usernames=["bob"], is_group=True, title="Team").json()["title"] == "Team"
    assert create(member_usernames=["bob"], is_group=True).status_code == 400
    assert create(member_usernames=["nobody"]).status_code == 404

def test_only_members_can_read_history(client):
    assert client.get("/chats/1/messages", headers=headers(2)).status_code == 200
    assert client.get("/chats/1/messages", headers=headers(3)).status_code == 403
    assert client.get("/chats/1/messages").status_code == 401
    assert client.get("/chats/1/messages?limit=100000", headers=headers(2)).status_code == 422

def test_device_key_can_be_replaced(client):
    for key in (b"old", b"new"):
        body = {"device_id": "phone", "public_key": base64.b64encode(key).decode()}
        assert client.post("/devices/keys", json=body, headers=headers(1)).status_code == 200
    stored = client.get("/users/1/devices/phone/key", headers=headers(2)).json()["public_key_b64"]
    assert base64.b64decode(stored) == b"new"
    assert client.post("/devices/keys", json={"device_id": "d", "public_key": "abc"}, headers=headers(1)).status_code == 400

def test_push_token_is_not_duplicated(client, sessions):
    for token in ("one", "two"):
        body = {"device_id": "phone", "platform": "ios", "push_token": token}
        assert client.post("/device/push-token", json=body, headers=headers(1)).status_code == 200
    with sessions() as db:
        assert [t.push_token for t in db.query(models.PushToken)] == ["two"]

def test_uploads_are_images_and_fail_cleanly_without_storage(client):
    def upload(content_type):
        return client.post("/media/upload-url", json={"content_type": content_type}, headers=headers(1))
    assert upload("text/html").status_code == 422
    with patch.object(routes, "ensure_bucket_exists", side_effect=EndpointConnectionError(endpoint_url="x")):
        assert upload("image/png").status_code == 503

def test_upload_links(client):
    with patch.object(routes, "ensure_bucket_exists"):
        body = client.post("/media/upload-url", json={"content_type": "image/png"}, headers=headers(1)).json()
    assert "X-Amz-Expires=3600" in body["upload_url"] and "X-Amz-Expires=3600" in body["cdn_url"]
