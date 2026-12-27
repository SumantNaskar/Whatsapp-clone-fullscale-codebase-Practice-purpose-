"""Concepts: illegal states, partial updates, checking ownership, constraints as the last line."""
import pytest
from sqlalchemy.exc import IntegrityError
from app import models
from tests.conftest import headers

def update(client, user_id=1, **body):
    return client.patch("/me/profile", json=body, headers=headers(user_id))

def view(client, user_id=1):
    return client.get(f"/users/{user_id}/profile", headers=headers(2)).json()

def test_only_the_sent_fields_change(client):
    assert view(client)["status"] == {"kind": "available"}
    update(client, display_name="Alice")
    update(client, status={"kind": "custom", "text": "Reading"}, photo_key="1/photo")
    profile = view(client)
    assert profile["display_name"] == "Alice" and profile["status"] == {"kind": "custom", "text": "Reading"}
    assert "/1/photo?" in profile["photo_url"]
    update(client, photo_key=None, status={"kind": "busy"})
    profile = view(client)
    assert profile["photo_url"] is None and profile["display_name"] == "Alice" and profile["status"] == {"kind": "busy"}

@pytest.mark.parametrize("status", [
    {"kind": "asleep"}, {"kind": "custom"}, {"kind": "custom", "text": ""}, {"kind": "busy", "text": "x"}, {}, None
])
def test_illegal_statuses_are_refused(client, status):
    assert update(client, status=status).status_code == 422

def test_a_photo_must_be_your_own(client):
    assert update(client, photo_key="2/photo").status_code == 403
    assert update(client, photo_key="11/photo").status_code == 403  # starts with "1", but isn't user 1

@pytest.mark.parametrize("kind, text", [("custom", None), ("busy", "x"), ("asleep", None)])
def test_the_database_refuses_them_too(sessions, kind, text):
    with sessions() as db, pytest.raises(IntegrityError):
        db.add(models.UserProfile(user_id=1, status_kind=kind, status_text=text))
        db.commit()

def test_unknown_user_is_404(client):
    assert client.get("/users/99/profile", headers=headers(1)).status_code == 404
