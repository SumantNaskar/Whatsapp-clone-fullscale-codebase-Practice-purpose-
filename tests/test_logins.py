"""Concepts: revocation, rotating tokens, detecting theft, register-then-check."""
import pytest
from starlette.websockets import WebSocketDisconnect
from app import models, websocket
from tests.conftest import headers, session_of, ws_url

ALICE = {"username": "alice", "password": "password1"}

def log_in(client):
    return client.post("/auth/login", json=ALICE).json()

def bearer(tokens):
    return {"Authorization": "Bearer "+tokens["access_token"]}

def refresh(client, tokens):
    return client.post("/auth/refresh", json={"refresh_token": tokens["refresh_token"]})

def works(client, tokens):
    return client.get("/chats", headers=bearer(tokens)).status_code == 200

def test_logging_out_ends_one_session_only(client):
    phone, laptop = log_in(client), log_in(client)
    client.post("/device/push-token", json={"device_id": "p", "platform": "ios", "push_token": "t"}, headers=bearer(phone))
    assert client.post("/auth/logout", headers=bearer(phone)).status_code == 200
    assert not works(client, phone) and refresh(client, phone).status_code == 401
    assert works(client, laptop) and refresh(client, laptop).status_code == 200

def test_a_logged_out_phone_gets_no_more_pushes(client, sessions):
    phone, laptop = log_in(client), log_in(client)
    for device, tokens in (("p", phone), ("l", laptop)):
        client.post("/device/push-token", json={"device_id": device, "platform": "ios", "push_token": "t"}, headers=bearer(tokens))
    client.post("/auth/logout", headers=bearer(phone))
    with sessions() as db:
        assert [t.device_id for t in db.query(models.PushToken)] == ["l"]

def test_refreshing_keeps_the_session_going(client):
    first = log_in(client)
    second = refresh(client, first).json()
    assert second["refresh_token"] != first["refresh_token"] and works(client, second)
    assert works(client, first)  # the old access token stays valid until it expires
    assert refresh(client, second).status_code == 200

def test_a_refresh_token_used_twice_ends_the_session_for_both(client):
    stolen = log_in(client)
    thief = refresh(client, stolen).json()
    assert works(client, thief)
    assert refresh(client, stolen).status_code == 401  # the owner's app comes second, and that gives the theft away
    assert not works(client, thief) and refresh(client, thief).status_code == 401

def test_unknown_and_expired_refresh_tokens(client, sessions):
    tokens = log_in(client)
    assert refresh(client, {"refresh_token": "x"}).status_code == 401
    with sessions() as db:
        db.query(models.RefreshToken).update({"expires_at": models.func.datetime("now", "-1 day")}, synchronize_session=False)
        db.commit()
    assert refresh(client, tokens).status_code == 401
    assert works(client, tokens)  # expired isn't stolen

def test_the_database_holds_no_usable_token(client, sessions):
    tokens = log_in(client)
    with sessions() as db:
        assert tokens["refresh_token"] not in [t.token_hash for t in db.query(models.RefreshToken)]

def test_ending_a_session_from_another_device(client):
    lost, mine = log_in(client), log_in(client)
    sessions_now = client.get("/auth/sessions", headers=bearer(mine)).json()
    assert [s["current"] for s in sessions_now].count(True) == 1
    (lost_id,) = [s["id"] for s in client.get("/auth/sessions", headers=bearer(lost)).json() if s["current"]]
    assert client.delete(f"/auth/sessions/{lost_id}", headers=headers(2)).status_code == 404  # not Bob's to end
    assert client.delete(f"/auth/sessions/{lost_id}", headers=bearer(mine)).status_code == 200
    assert not works(client, lost) and works(client, mine)

def closed_with(socket):
    with pytest.raises(WebSocketDisconnect) as closed:
        socket.receive_json()
    return closed.value.code

def test_an_open_socket_is_closed(client, redis):
    with client.websocket_connect(ws_url(1)) as alice, client.websocket_connect(ws_url(2)) as bob:
        client.post("/auth/logout", headers=headers(1))
        assert closed_with(alice) == 4001
        assert not redis.keys("conn:1:*")
        bob.send_json({"type": "PING"})
        assert bob.receive_json()["type"] == "PONG"
    with pytest.raises(WebSocketDisconnect):
        with client.websocket_connect(ws_url(1)):
            pass

def test_logging_out_while_the_socket_is_being_opened(client, sessions, monkeypatch):
    """The token was checked, then the logout looked for sockets, and only then was this one registered."""
    real = websocket.authenticate
    def then_logged_out(value):
        login = real(value)
        with sessions() as db:
            db.query(models.LoginSession).filter_by(id=session_of(1)).update({"revoked_at": models.func.now()})
            db.commit()
        return login
    monkeypatch.setattr(websocket, "authenticate", then_logged_out)
    with client.websocket_connect(ws_url(1)) as alice:
        assert closed_with(alice) == 4001

def test_a_lost_notice_is_made_good(client, sessions, monkeypatch):
    monkeypatch.setattr(websocket, "SESSION_RECHECK_SECONDS", 0)
    with client.websocket_connect(ws_url(1)) as alice:
        with sessions() as db:
            db.query(models.LoginSession).filter_by(id=session_of(1)).update({"revoked_at": models.func.now()})
            db.commit()
        alice.send_json({"type": "PING"})
        code = None
        while code is None:
            try:
                alice.receive_json()
            except WebSocketDisconnect as closed:
                code = closed.code
        assert code == 4001
