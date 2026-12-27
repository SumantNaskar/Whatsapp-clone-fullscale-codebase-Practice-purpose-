"""Tries every feature on the running system, through the same doors a real app would use.

The tests in tests/ replace the servers with fakes, so they can't show that the real ones agree.
Start everything with "docker compose up -d --build --wait", then run:
    python -m scripts.check_features              every feature
    python -m scripts.check_features push         only those whose name contains "push"
"""
import asyncio
import json
import sys
import time
import uuid
from contextlib import AsyncExitStack
import httpx
from websockets.asyncio.client import connect

from app.connection_manager import redis_client
from scripts.live import FRONT_DOOR, GATEWAYS, Client, compose, sql, steady, wait_until

CHECKS = []
results = []

def feature(function):
    CHECKS.append(function)
    return function

def check(what:str, passed):
    results.append(bool(passed))
    print(f"  {'PASS' if passed else 'FAIL'}  {what}")

class Person(Client):
    """A user with an app: REST calls through nginx, a socket on one gateway, and every envelope kept."""

    def __init__(self, user:dict, gateway:str):
        super().__init__(user, gateway)
        self.id = user["user_id"]
        self.name = user["username"]
        self.envelopes = []
        self.positions = {}   # chat_id -> the latest "at" seen there
        self.synced = True

    def on_envelope(self, envelope:dict):
        self.envelopes.append(envelope)
        super().on_envelope(envelope)
        if envelope["type"] == "SYNC_DONE":
            self.synced = True
        # While catching up, live events can be ahead of missed ones, so positions stay where they are
        if self.synced:
            self.move_on(envelope)

    def move_on(self, envelope:dict):
        if "at" in envelope:
            chat_id = envelope["chat_id"]
            self.positions[chat_id] = max(envelope["at"], self.positions.get(chat_id, ""))

    async def sync(self):
        """Ask for everything missed since last time, and return it without repeats."""
        self.synced, start = False, len(self.envelopes)
        known = {e.get("event_id") for e in self.envelopes}
        await self.socket.send(json.dumps({"type": "SYNC", "cursors": self.positions}))
        if not await wait_until(lambda: self.synced, 30):
            raise RuntimeError("SYNC was never finished")
        fresh = {e["event_id"]: e for e in self.envelopes[start:] if "event_id" in e and e["event_id"] not in known}
        for envelope in fresh.values():
            self.move_on(envelope)
        return list(fresh.values())

    async def api(self, method:str, path:str, body:dict=None, expect:int=None, **options):
        async with httpx.AsyncClient(base_url=FRONT_DOOR, timeout=30) as http:
            response = await http.request(method, path, json=body, headers={
                "Authorization": "Bearer "+self.user["access_token"]}, **options)
        if expect is None:
            response.raise_for_status()
        elif response.status_code != expect:
            raise RuntimeError(f"{method} {path} gave {response.status_code}, not {expect}: {response.text}")
        return response.json()

    async def got(self, kind:str, seconds:float=15, **fields):
        """Wait for an envelope of this type with these fields. Returns None if it never comes."""
        def find():
            return next((e for e in self.envelopes if e["type"] == kind
                         and all(e.get(k) == v for k, v in fields.items())), None)
        await wait_until(find, seconds)
        return find()

    async def say(self, chat_id:int, text:str):
        """Send a message and return its ACK."""
        await self.send(chat_id, text)
        return await self.got("ACK", client_msg_id=text)

    async def do(self, kind:str, chat_id:int, message:dict, **fields):
        """Do something to an earlier message, named by its ACK or envelope. Returns the ACK or ERROR."""
        ours = uuid.uuid4().hex
        await self.socket.send(json.dumps({
            "type": kind, "chat_id": chat_id, "client_msg_id": ours, "sent_at": message["sent_at"],
            "msg_id": message.get("msg_id") or message["message_id"], **fields}))
        await wait_until(lambda: any(e.get("client_msg_id") == ours for e in self.envelopes), 15)
        return next(e for e in self.envelopes if e.get("client_msg_id") == ours)

async def new_people(*names:str):
    """Register people, on alternating gateways. They aren't connected until used with "async with"."""
    people = []
    async with httpx.AsyncClient(base_url=FRONT_DOOR, timeout=30) as http:
        for n, name in enumerate(names):
            response = await http.post("/auth/register", json={
                "username": f"{name}-{uuid.uuid4().hex[:10]}", "password": "check-password"})
            response.raise_for_status()
            people.append(Person(response.json(), GATEWAYS[n % 2]))
    return people

async def new_chat(owner:Person, *others:Person, title:str=None):
    body = {"member_usernames": [p.name for p in others], "is_group": title is not None, "title": title}
    return (await owner.api("POST", "/chats", body))["id"]

def unique(text:str):
    return f"{text} {uuid.uuid4().hex[:6]}"

# ---------------------------------------------------------------------------------------------------

@feature
async def push_notifications():
    owner, online, offline = await new_people("owner", "online", "offline")
    title = unique("News")
    channel = (await owner.api("POST", "/channels", {"title": title}))["id"]
    tokens = {}
    for reader in (online, offline):
        await reader.api("PUT", f"/channels/{channel}/subscription")
        tokens[reader] = uuid.uuid4().hex
        await reader.api("POST", "/device/push-token",
                         {"device_id": "demo", "platform": "android", "push_token": tokens[reader]})
    async with owner, online:
        await owner.say(channel, unique("post"))
        check("a connected subscriber gets the post", await online.got("MESSAGE", chat_id=channel))
        def log():
            return compose("logs", "offline-push", "--since", "2m")
        check("an offline one gets a push", await wait_until(lambda: tokens[offline][-6:] in log(), 20))
        line = next(line for line in log().splitlines() if tokens[offline][-6:] in line)
        push = json.loads(line.split("| ", 1)[1])
        check(f"which would have been: {push['title']!r}, {push['body']!r} to {push['to']}", push["title"] == title)
        check("the connected one gets no push", tokens[online][-6:] not in log())

@feature
async def photo_upload():
    (alice,) = await new_people("alice")
    photo = b"\x89PNG\r\n\x1a\n" + uuid.uuid4().bytes*1000
    link = await alice.api("POST", "/media/upload-url", {"content_type": "image/png"})
    async with httpx.AsyncClient(timeout=30) as http:
        async def put(url:str, content_type:str="image/png"):
            return (await http.put(url, content=photo, headers={"Content-Type": content_type})).status_code
        check("the photo goes straight to storage", await put(link["upload_url"]) == 200)
        downloaded = await http.get(link["cdn_url"])
        check("and comes back unchanged", downloaded.content == photo and downloaded.headers["content-type"] == "image/png")
        check("the link refuses another file type", await put(link["upload_url"], "text/html") == 403)
        elsewhere = link["upload_url"].replace(link["object_key"], "1/someone-elses-photo")
        check("and another path", await put(elsewhere) == 403)
        unsigned = link["cdn_url"].split("?")[0]
        check("without a signature nothing can be read", (await http.get(unsigned)).status_code == 403)

@feature
async def user_profiles():
    alice, bob = await new_people("alice", "bob")
    path = f"/users/{alice.id}/profile"
    check("a new user is available, with no name or photo", (await bob.api("GET", path))["status"] == {"kind": "available"})

    link = await alice.api("POST", "/media/upload-url", {"content_type": "image/png"})
    photo = uuid.uuid4().bytes
    async with httpx.AsyncClient() as http:
        await http.put(link["upload_url"], content=photo, headers={"Content-Type": "image/png"})
        await alice.api("PATCH", "/me/profile", {"display_name": "Alice L.", "photo_key": link["object_key"],
                                                 "status": {"kind": "custom", "text": "At the library"}})
        seen = await bob.api("GET", path)
        check("Bob sees her name and custom status", seen["display_name"] == "Alice L."
              and seen["status"] == {"kind": "custom", "text": "At the library"})
        check("and can load her photo", (await http.get(seen["photo_url"])).content == photo)
    await bob.api("PATCH", "/me/profile", {"photo_key": link["object_key"]}, expect=403)
    await alice.api("PATCH", "/me/profile", {"status": {"kind": "busy", "text": "and a text"}}, expect=422)
    check("Bob can't use her photo as his, and a preset can't carry a text", True)

@feature
async def group_admin():
    alice, bob, carol, dave = await new_people("alice", "bob", "carol", "dave")
    group = await new_chat(alice, bob, carol, title="Team")
    async with alice, bob, carol:
        await alice.say(group, unique("before Dave"))
        await alice.api("POST", f"/chats/{group}/members", {"username": dave.name})
        check("Bob is told live that Dave was added", await bob.got("GROUP_UPDATE", action="added", user_id=dave.id))
        text = unique("welcome Dave")
        await alice.say(group, text)
        await bob.got("MESSAGE", content=text)
        history = await dave.api("GET", f"/chats/{group}/messages")
        check("Dave sees only what was said since he joined", [m["content"] for m in history] == [text])
        await bob.api("PATCH", f"/chats/{group}", {"title": "Bob's"}, expect=403)
        check("a member can't rename the group", True)
        await alice.api("DELETE", f"/chats/{group}/members/{carol.id}")
        check("Carol hears that she was removed", await carol.got("GROUP_UPDATE", action="removed", user_id=carol.id))
        await carol.send(group, "am I still here?")
        check("and can't write any more", await carol.got("ERROR", detail="Not a member of this chat"))

    async def two_admins_leave():
        group = await new_chat(alice, bob, carol, title="Race")
        await alice.api("PUT", f"/chats/{group}/members/{bob.id}/role", {"role": "admin"})
        await asyncio.gather(alice.api("DELETE", f"/chats/{group}/members/{alice.id}"),
                             bob.api("DELETE", f"/chats/{group}/members/{bob.id}"))
        return [m["role"] for m in await carol.api("GET", f"/chats/{group}/members")] == ["admin"]
    outcomes = [await two_admins_leave() for _ in range(20)]
    check(f"two admins leaving at once always leave one behind ({sum(outcomes)} of 20)", all(outcomes))

@feature
async def new_members_and_old_messages():
    alice, bob, carol = await new_people("alice", "bob", "carol")
    group = await new_chat(alice, bob, title="Surprise party")
    async with alice, bob, carol:
        secret = await alice.say(group, unique("carol mustn't know"))
        await bob.got("MESSAGE", message_id=secret["msg_id"])
        await alice.api("POST", f"/chats/{group}/members", {"username": carol.name})
        await bob.do("REACTION", group, secret, emoji="🎉")
        check("Alice sees Bob's reaction to an old message", await alice.got("MESSAGE_UPDATED", message_id=secret["msg_id"]))
        welcome = await alice.say(group, unique("hi carol"))
        check("Carol, who joined later, gets what is said now", await carol.got("MESSAGE", message_id=welcome["msg_id"]))
        check("but the reaction doesn't show her the old message", not await carol.got("MESSAGE_UPDATED", 0))
        carol.positions[group] = secret["sent_at"]
        check("and neither does catching up", secret["msg_id"] not in [e.get("message_id") for e in await carol.sync()])

@feature
async def history_paging_and_catch_up():
    bob, *friends = await new_people("bob", *["friend"]*10)
    group = await new_chat(bob, *friends, title="Busy")
    async with AsyncExitStack() as sockets:
        for friend in friends:
            await sockets.enter_async_context(friend)
        async with bob:
            first = await friends[0].say(group, unique("before the tunnel"))
            await bob.got("MESSAGE", message_id=first["msg_id"])
        async for n in steady(80):   # Bob is in a tunnel. Together his friends stay within their rate limits
            if n == 450:
                break
            await friends[n % 10].send(group, f"{n} "+uuid.uuid4().hex[:6])
        def acks():
            return [e for friend in friends for e in friend.envelopes if e["type"] == "ACK"]
        await wait_until(lambda: len(acks()) == 451, 30)
        await friends[0].say(group, unique("the last one"))
        await friends[1].got("MESSAGE", 30, content=list(friends[0].acked)[-1])
        in_order = [e["msg_id"] for e in sorted(acks(), key=lambda e: (e["sent_at"], uuid.UUID(e["msg_id"]).time))]
        async with bob:
            caught_up = [e["message_id"] for e in await bob.sync() if e["type"] == "MESSAGE"]
            check(f"after a break, Bob gets all {len(in_order)-1} missed messages, in order, once each", caught_up == in_order[1:])
            check("a second SYNC finds nothing new", await bob.sync() == [])

    seen, cursor = [], {}
    while page := await bob.api("GET", f"/chats/{group}/messages", params={"limit": 100, **cursor}):
        seen = [m["message_id"] for m in page] + seen
        cursor = {"before": page[0]["sent_at"], "before_id": page[0]["message_id"]}
    check("paging back finds every message once, in order", seen == in_order)

@feature
async def edit_and_delete():
    alice, bob, carol = await new_people("alice", "bob", "carol")
    group = await new_chat(alice, bob, carol, title="Plans")
    phone2 = Person(alice.user, GATEWAYS[1])
    phone2.device_id = "tablet"
    async with alice, bob, phone2:
        async with carol:
            sent = await alice.say(group, unique("meet at five"))
            await carol.got("MESSAGE", message_id=sent["msg_id"])
        quick = await alice.say(group, unique("typo"))
        check("a message can be edited the moment it is sent",
              (await alice.do("EDIT", group, quick, content="fixed"))["type"] == "ACK")
        await alice.do("EDIT", group, sent, content="meet at six")
        check("Bob sees the edit", await bob.got("MESSAGE_UPDATED", message_id=sent["msg_id"], content="meet at six"))
        check("Bob can't edit it", (await bob.do("EDIT", group, sent, content="x"))["type"] == "ERROR")
        await alice.do("DELETE", group, sent)
        for person, name in ((bob, "Bob's device"), (alice, "Alice's phone"), (phone2, "Alice's tablet")):
            check(f"{name} is told about the deletion",
                  await person.got("MESSAGE_UPDATED", message_id=sent["msg_id"], deleted=True, content=None))
        async with carol:
            missed = [e for e in await carol.sync() if e.get("message_id") == sent["msg_id"]]
            check("Carol, who was away, never sees the edited text", missed and all(e["deleted"] for e in missed))
        rows = sql(f"SELECT count(*) FROM outbox_events WHERE chat_id={group} AND content LIKE 'meet%'")
        history = {m["message_id"]: m for m in await bob.api("GET", f"/chats/{group}/messages")}
        check("no copy of the text is left in Postgres or the history",
              rows == [["0"]] and history[sent["msg_id"]]["content"] is None)
        check("and the quick edit was kept", history[quick["msg_id"]]["content"] == "fixed")

@feature
async def replies_and_reactions():
    alice, bob, carol = await new_people("alice", "bob", "carol")
    group = await new_chat(alice, bob, carol, title="Lunch")
    other_chat = await new_chat(alice, bob)
    async with alice, bob:
        question = await alice.say(group, unique("pizza?"))
        await bob.got("MESSAGE", message_id=question["msg_id"])
        pointer = {"msg_id": question["msg_id"], "sent_at": question["sent_at"]}
        async def reply(chat_id:int, text:str):
            await bob.socket.send(json.dumps({"type": "MESSAGE", "chat_id": chat_id, "content": text,
                                              "client_msg_id": text, "reply_to": pointer}))
        await reply(group, "yes please")
        answer = await alice.got("MESSAGE", content="yes please")
        check("Alice sees which message Bob replied to", answer["reply_to"]["msg_id"] == question["msg_id"])
        original = await alice.api("GET", f"/chats/{group}/messages/{pointer['msg_id']}", params={"sent_at": pointer["sent_at"]})
        check("and can load the original", original["content"].startswith("pizza?"))
        await reply(other_chat, "leaked")
        check("a reply can't point into another chat", await bob.got("ERROR", client_msg_id="leaked"))

        for emoji in ("👍", "🍕"):
            await bob.do("REACTION", group, question, emoji=emoji)
        await alice.do("REACTION", group, question, emoji="🍕")
        both = {"🍕": sorted([alice.id, bob.id])}
        def reactions(message):
            return {emoji: sorted(users) for emoji, users in message["reactions"].items()}
        check("a second reaction replaces the first, on every device", await wait_until(lambda: any(
            reactions(e) == both for e in bob.envelopes if e["type"] == "MESSAGE_UPDATED"), 15))
        async with carol:
            carol.positions[group] = question["sent_at"]
            state = [e for e in await carol.sync() if e.get("message_id") == question["msg_id"]][-1]
            check("someone who was away gets the same", reactions(state) == both)
        await asyncio.gather(*[bob.do("REACTION", group, question, emoji=e) for e in ("😀", "😮", "😢", "😡")])
        await bob.do("REACTION", group, question, emoji=None)
        await alice.got("MESSAGE_UPDATED", reactions={"🍕": [alice.id]})
        history = {m["message_id"]: m for m in await alice.api("GET", f"/chats/{group}/messages")}
        check("four at once and a removal leave only Alice's", history[question["msg_id"]]["reactions"] == {"🍕": [alice.id]})

@feature
async def group_receipts():
    alice, bob, carol, dave = await new_people("alice", "bob", "carol", "dave")
    group = await new_chat(alice, bob, carol, dave, title="Trip")
    async def receipt(person, message, status):
        await person.socket.send(json.dumps({"type": "RECEIPT", "chat_id": group, "msg_id": message["msg_id"],
                                             "sent_at": message["sent_at"], "status": status}))
    async def info(message):
        return await alice.api("GET", f"/chats/{group}/messages/{message['msg_id']}/receipts",
                               params={"sent_at": message["sent_at"]})
    async with alice, bob, carol:
        first = await alice.say(group, unique("one"))
        second = await carol.say(group, unique("two"))
        third = await alice.say(group, unique("three"))
        await bob.got("MESSAGE", message_id=third["msg_id"])
        await carol.got("MESSAGE", message_id=third["msg_id"])
        await receipt(bob, third, "READ")
        await receipt(carol, first, "DELIVERED")
        check("one receipt tells every author it covers", all(await asyncio.gather(
            *[p.got("RECEIPT", user_id=bob.id, status="READ") for p in (alice, carol)])))
        await alice.got("RECEIPT", user_id=carol.id)
        check("Alice sees who read, received, and still lacks her message",
              await info(first) == {"read": [bob.id], "delivered": [carol.id], "waiting": [dave.id]})
        check("a later message has its own answer",
              await info(third) == {"read": [bob.id], "delivered": [], "waiting": [carol.id, dave.id]})
        await asyncio.gather(*[receipt(carol, m, s) for m in (third, first, second) for s in ("READ", "DELIVERED")])
        await alice.got("RECEIPT", user_id=carol.id, status="READ")
        await asyncio.sleep(1)
        check("receipts in a random order never move a mark back", (await info(third))["read"] == [bob.id, carol.id])
    async with bob:
        bob.positions[group] = third["sent_at"]
        await bob.sync()
        marks = await bob.got("RECEIPTS", chat_id=group)
        check("after a break, SYNC brings the marks", {m["user_id"] for m in marks["receipts"]} == {bob.id, carol.id})

@feature
async def blocking():
    alice, bob, carol = await new_people("alice", "bob", "carol")
    direct = await new_chat(alice, bob)
    group = await new_chat(bob, alice, carol, title="Book club")
    async with alice, bob, carol:
        before = await bob.say(group, unique("before the block"))
        await alice.got("MESSAGE", message_id=before["msg_id"])
        await alice.api("PUT", f"/users/{bob.id}/block")
        for person, name in ((bob, "Bob can't write to Alice"), (alice, "nor Alice to Bob")):
            await person.send(direct, name)
            check(name, await person.got("ERROR", client_msg_id=name))
        after = await bob.say(group, unique("after the block"))
        check("in the group, Carol still gets Bob's message", await carol.got("MESSAGE", message_id=after["msg_id"]))
        reply = await carol.say(group, unique("hi both"))
        await alice.got("MESSAGE", message_id=reply["msg_id"])  # later in the same chat, so Bob's would have come first
        check("Alice doesn't", not await alice.got("MESSAGE", 0, message_id=after["msg_id"]))
        history = {m["message_id"]: m for m in await alice.api("GET", f"/chats/{group}/messages")}
        check("her history shows what he said before, and hides what he said after",
              history[before["msg_id"]]["content"] and history[after["msg_id"]]["hidden"]
              and history[after["msg_id"]]["content"] is None)
        await bob.api("POST", "/chats", {"member_usernames": [alice.name], "is_group": True, "title": "x"}, expect=403)
        check("he can't pull her into a new group", True)
        check("and she looks offline to him", not (await bob.api("GET", f"/users/{alice.id}/presence"))["online"])
        await alice.api("DELETE", f"/users/{bob.id}/block")
        check("after unblocking, he can write again", await bob.say(direct, unique("sorry")))

@feature
async def rate_limit():
    alice, bob = await new_people("alice", "bob")
    chat = await new_chat(alice, bob)
    tablet = Person(alice.user, GATEWAYS[1])
    tablet.device_id = "tablet"
    async with alice, tablet, bob:
        flood = [f"{n} "+uuid.uuid4().hex[:6] for n in range(100)]
        async with asyncio.TaskGroup() as at_once:   # half through each gateway, all at the same time
            for n, text in enumerate(flood):
                at_once.create_task((alice, tablet)[n % 2].send(chat, text))
        def answers(kind):
            return [e for person in (alice, tablet) for e in person.envelopes if e["type"] == kind]
        await wait_until(lambda: len(answers("ACK")) + len(answers("ERROR")) == 100, 15)
        accepted, refused = len(answers("ACK")), answers("ERROR")
        check(f"of 100 at once through two gateways, {accepted} are accepted (the burst is 30)", 30 <= accepted <= 40)
        check("each refusal names its message and how long to wait",
              all(e["client_msg_id"] in flood and e["retry_after_ms"] > 0 for e in refused))
        check("Bob's own limit isn't touched", await bob.say(chat, unique("calm down")))
        await asyncio.sleep(max(e["retry_after_ms"] for e in refused)/1000 + 0.2)
        check("after waiting, a refused message goes through", await alice.say(chat, refused[0]["client_msg_id"]))

@feature
async def logins():
    (alice,) = await new_people("alice")
    async def login_again(gateway):
        async with httpx.AsyncClient(base_url=FRONT_DOOR, timeout=30) as http:
            response = await http.post("/auth/login", json={"username": alice.name, "password": "check-password"})
        return Person(response.json(), gateway)
    async def refresh(tokens):
        async with httpx.AsyncClient(base_url=FRONT_DOOR, timeout=30) as http:
            return await http.post("/auth/refresh", json={"refresh_token": tokens["refresh_token"]})
    lost, mine, third = [await login_again(g) for g in (*GATEWAYS, GATEWAYS[0])]
    lost.device_id, mine.device_id = "lost-phone", "laptop"
    async with lost, mine:
        (lost_id,) = [s["id"] for s in await lost.api("GET", "/auth/sessions") if s["current"]]
        await mine.api("DELETE", f"/auth/sessions/{lost_id}")
        await asyncio.wait_for(lost.socket.wait_closed(), 5)
        check("ending the lost phone's login closes its socket", lost.socket.close_code == 4001)
        await lost.api("GET", "/chats", expect=401)
        check("its access token stops working at once, long before it expires", (await refresh(lost.user)).status_code == 401)
        chat = await new_chat(mine, *await new_people("bob"))
        check("the laptop isn't affected", await mine.say(chat, unique("still here")))

    answers = await asyncio.gather(*[refresh(third.user) for _ in range(10)])
    winners = [a.json() for a in answers if a.status_code == 200]
    check(f"of ten uses of one refresh token at once, {len(winners)} succeeds", len(winners) == 1)
    third.user = winners[0]
    await third.api("GET", "/chats", expect=401)
    check("and since a second use means theft, that login has ended", (await refresh(winners[0])).status_code == 401)

@feature
async def token_out_of_the_url():
    alice, bob = await new_people("alice", "bob")
    chat = await new_chat(alice, bob)
    alice.base_url = bob.base_url = FRONT_DOOR   # through nginx, whose log is the one to look at
    async with alice, bob:
        text = unique("hello")
        await alice.say(chat, text)
        check("a socket that logs in with its first message works", await bob.got("MESSAGE", content=text))
    async def first_message(raw):
        async with connect(FRONT_DOOR.replace("http", "ws")+"/ws") as socket:
            start = time.perf_counter()
            if raw:
                await socket.send(raw)
            await asyncio.wait_for(socket.wait_closed(), 15)
            return socket.close_code, time.perf_counter()-start
    (bad, _), (pushy, _), (silent, waited) = await asyncio.gather(
        first_message('{"type": "AUTH", "token": "x", "device_id": "d"}'), first_message('{"type": "PING"}'), first_message(None))
    check("a bad token, or anything else first, closes the connection", bad == pushy == 4001)
    check(f"a silent stranger is disconnected after {waited:.0f} seconds", silent == 4001 and 9 < waited < 12)
    logs = compose("logs", "nginx", "gateway-a", "gateway-b", "--since", "2m")
    check("the logs show the connection but no token", "GET /ws" in logs
          and not any(p.user[kind] in logs for p in (alice, bob) for kind in ("access_token", "refresh_token")))

@feature
async def password_guessing():
    alice, bob = await new_people("alice", "bob")
    async def try_login(http, name, password, **options):
        return await http.post("/auth/login", json={"username": name, "password": password}, **options)
    async def forget(kind):   # this computer would stay locked out for five minutes
        for key in await redis_client.keys(f"login-failures:{kind}:*"):
            await redis_client.delete(key)
    async with httpx.AsyncClient(base_url=FRONT_DOOR, timeout=60) as http:
        try:
            await forget("ip")
            # Different made-up addresses. If nginx passed them on, each would get five attempts of its own
            answers = await asyncio.gather(*[try_login(http, alice.name, f"guess {n}", headers={"X-Real-IP": f"10.0.0.{n}"})
                                             for n in range(40)])
            codes = [a.status_code for a in answers]
            check(f"of 40 guesses at once, {codes.count(401)} are checked and the rest refused", codes.count(401) == 5 and codes.count(429) == 35)
            await forget("ip")
            locked = await try_login(http, alice.name, "check-password")
            check(f"even the right password must wait ({locked.headers.get('retry-after')} s)", locked.status_code == 429)
            check("another account isn't affected", (await try_login(http, bob.name, "check-password")).status_code == 200)
            await forget("ip")
            spray = [(await try_login(http, unique("nobody"), "password1")).status_code for _ in range(5)]
            blocked = (await try_login(http, bob.name, "check-password")).status_code
            check("one password tried on five accounts locks the address", spray == [401]*5 and blocked == 429)
        finally:
            await forget("ip")
            await redis_client.aclose()

async def prometheus(query:str):
    """The result of a query as {labels: value}, with the labels as a sorted tuple."""
    async with httpx.AsyncClient(base_url="http://127.0.0.1:9090", timeout=10) as http:
        answer = (await http.get("/api/v1/query", params={"query": query})).json()["data"]["result"]
    return {tuple(sorted(r["metric"].items())): float(r["value"][1]) for r in answer}

async def eventually(query:str, condition, seconds:float=30):
    """Prometheus looks every 5 seconds, so its numbers come late."""
    deadline = time.perf_counter() + seconds
    while not condition(found := await prometheus(query)) and time.perf_counter() < deadline:
        await asyncio.sleep(1)
    return found

def total(result:dict):
    return sum(result.values())

@feature
async def metrics():
    up = await eventually("up", lambda r: len(r) >= 7 and all(r.values()))
    services = {dict(labels)["service"] for labels, value in up.items() if value}
    check(f"Prometheus reaches {len(services)} services", services == {
        "gateway-a", "gateway-b", "relay", "fanout", "channel-fanout", "offline-push", "monitor"})
    names = ["whatsapp_events_accepted_total{kind='MESSAGE'}", "whatsapp_messages_delivered_total",
             "whatsapp_delivery_seconds_count", "whatsapp_rate_limited_total{limit='message'}", "whatsapp_outbox_published_total"]
    before = [total(await prometheus(name)) for name in names]
    alice, bob = await new_people("alice", "bob")
    chat = await new_chat(alice, bob)
    async with alice, bob:
        flood = [unique(str(n)) for n in range(60)]
        for text in flood:
            await alice.send(chat, text)
        await wait_until(lambda: len(alice.envelopes) >= 60, 15)
        accepted = len(alice.acked)
        await wait_until(lambda: len(bob.received) == accepted, 15)
        changes = [accepted, accepted, accepted, 60-accepted, accepted]
        for name, start, change in zip(names, before, changes):
            after = total(await eventually(name, lambda r: total(r) >= start+change))
            check(f"{name.split('{')[0]} rose by {change}", after == start+change)
        sockets = await eventually("whatsapp_open_sockets{job='gateway'}", lambda r: total(r) == 2)
        check("each gateway reports one open socket", sorted(sockets.values()) == [1, 1])
    lag = await eventually("whatsapp_consumer_lag", lambda r: len(r) == 4 and total(r) == 0)
    check("all four consumer groups have caught up", len(lag) == 4 and total(lag) == 0)
    async with httpx.AsyncClient() as http:
        check("nobody outside can read /metrics", (await http.get(FRONT_DOOR+"/metrics")).status_code == 404)

@feature
async def monitor_sees_a_dead_relay():
    alice, bob = await new_people("alice", "bob")
    chat = await new_chat(alice, bob)
    try:
        compose("stop", "relay")
        async with alice:
            await alice.say(chat, unique("stuck"))
            age = await eventually("whatsapp_outbox_oldest_seconds", lambda r: total(r) > 5)
            check(f"with the relay stopped, the outbox's age still rises ({total(age):.0f} s)", total(age) > 5)
        compose("stop", "fanout")
        compose("start", "relay")
        behind = "whatsapp_consumer_lag{group='fan-out-consumer-group'}"
        check("with the fan-out stopped, its lag is still counted", total(await eventually(behind, lambda r: total(r) >= 1)) >= 1)
    finally:
        compose("start", "relay", "fanout")
    check("and both go back to 0", total(await eventually("whatsapp_outbox_oldest_seconds or whatsapp_consumer_lag",
                                                       lambda r: len(r) == 5 and total(r) == 0, 60)) == 0)

@feature
async def dashboard():
    async with httpx.AsyncClient(base_url="http://127.0.0.1:3000", timeout=10) as http:
        found = await http.get("/api/dashboards/uid/whatsapp")
        check("Grafana has the dashboard without a login or a click", found.status_code == 200)
        check("and visitors can't change it", (await http.post("/api/dashboards/db", json={
            "dashboard": found.json()["dashboard"], "overwrite": True})).status_code in (401, 403))
        empty = []
        for panel in found.json()["dashboard"]["panels"]:
            for target in panel["targets"]:
                answer = await http.post("/api/ds/query", json={"from": "now-15m", "to": "now", "queries": [
                    {**target, "instant": True, "range": False}]})
                frames = answer.json()["results"][target["refId"]].get("frames", []) if answer.status_code == 200 else []
                if not any(frame["data"]["values"] for frame in frames):
                    empty.append(panel["title"])
        check(f"every panel's query returns numbers {empty or ''}", not empty)

async def find_trace(message_id:str, complete):
    """The spans of the trace that a message began, as (service, name, id, parent id). Spans arrive a little later."""
    [[traceparent]] = sql(f"SELECT traceparent FROM outbox_events WHERE message_id = '{message_id}'")
    trace_id, spans = traceparent.split("-")[1], []
    deadline = time.perf_counter() + 20
    async with httpx.AsyncClient(base_url="http://127.0.0.1:16686", timeout=10) as http:
        while not complete(spans) and time.perf_counter() < deadline:
            await asyncio.sleep(0.5)
            found = (await http.get(f"/api/v3/traces/{trace_id}")).json().get("result", {}).get("resourceSpans", [])
            spans = [(resource["resource"]["attributes"][0]["value"]["stringValue"], span["name"], span["spanId"],
                      span.get("parentSpanId")) for resource in found for scope in resource["scopeSpans"] for span in scope["spans"]]
    return spans

@feature
async def tracing():
    alice, bob = await new_people("alice", "bob")
    chat = await new_chat(alice, bob)
    async with alice, bob:
        sent = await alice.say(chat, unique("follow me"))
        await bob.got("MESSAGE", message_id=sent["msg_id"])
    spans = await find_trace(sent["msg_id"], lambda spans: len(spans) >= 7)
    parents = {span_id: (service, name, parent) for service, name, span_id, parent in spans}
    path = []
    step = next((span_id for _, name, span_id, _ in spans if name == "deliver"), None)
    while step in parents:
        service, name, step = parents[step]
        path.insert(0, f"{service}: {name}")
    print("        "+" > ".join(path))
    check("one trace leads from the sender's gateway to the reader's", [p.split(":")[0] for p in path] ==
          ["gateway-a", "gateway-a", "relay", "fanout", "gateway-b"] and path[0].endswith("receive MESSAGE"))
    check("it also has the push consumer and Cassandra", {("offline-push", "offline-fan-out-consumer-group"),
          ("relay", "store in Cassandra")} <= {span[:2] for span in spans})

@feature
async def json_logs():
    alice, bob = await new_people("alice", "bob")
    chat = await new_chat(alice, bob)
    text = unique("private words")
    async with alice, bob:
        sent = await alice.say(chat, text)
        await bob.got("MESSAGE", message_id=sent["msg_id"])
    [[traceparent]] = sql(f"SELECT traceparent FROM outbox_events WHERE message_id = '{sent['msg_id']}'")
    trace_id, services = traceparent.split("-")[1], ["gateway-a", "gateway-b", "relay", "fanout", "channel-fanout", "offline-push", "monitor"]
    def read_logs():
        return compose("logs", "--no-log-prefix", "--since", "1m", *services)
    await wait_until(lambda: read_logs().count(trace_id) >= 5, 10)
    lines = read_logs().splitlines()
    ours = sorted((line["time"], line["service"], line["message"]) for line in map(json.loads, lines) if line.get("trace_id") == trace_id)
    for _, service, message in ours:
        print(f"        {service}: {message}")
    check(f"all {len(lines)} lines of the last minute are JSON", True)   # or json.loads would have raised
    check("the trace id leads to a line in every process it passed", {(service, message) for _, service, message in ours} >= {
        ("gateway-a", "Accepted"), ("relay", "Event stored"), ("fanout", "Event handled"),
        ("offline-push", "Event handled"), ("gateway-b", "Delivered")})
    check("what Alice wrote is in none of them", text not in "".join(lines))

@feature
async def alerts():
    """Takes about two minutes, because an alert waits to see whether a problem lasts."""
    print(compose("exec", "prometheus", "promtool", "test", "rules", "/etc/prometheus/alerts_test.yml").strip())
    def firing(name):
        return eventually(f"ALERTS{{alertname='{name}', alertstate='firing'}}", bool, 120)
    check("nothing fires on a healthy system", not await prometheus("ALERTS{alertstate='firing'}"))
    alice, bob = await new_people("alice", "bob")
    chat = await new_chat(alice, bob)
    async def keep_sending():
        async for n in steady(3):
            await alice.send(chat, unique(str(n)))
    async with alice, bob:
        sending = asyncio.create_task(keep_sending())
        try:
            compose("stop", "relay")
            check("the relay stops: OutboxStuck", await firing("OutboxStuck"))
            compose("start", "relay")
            compose("stop", "fanout")
            check("the fan-out stops: ConsumerLagGrowing", await firing("ConsumerLagGrowing"))
            compose("start", "fanout")
            check("it delivers what waited, late: DeliverySlow", await firing("DeliverySlow"))
        finally:
            compose("start", "relay", "fanout")
            sending.cancel()
        await wait_until(lambda: set(alice.acked) <= set(bob.received), 30)
        check(f"and all {len(alice.acked)} messages arrived", set(alice.acked) <= set(bob.received))

@feature
async def web_client():
    async with httpx.AsyncClient(base_url=FRONT_DOOR, timeout=10) as http:
        page = await http.get("/")
        check("nginx serves the web client", '<div id="root">' in page.text and page.headers["content-type"].startswith("text/html"))
        check("with a policy that allows no foreign scripts", "default-src 'self'" in page.headers["content-security-policy"])
        script = next(part for part in page.text.split('"') if part.startswith("/assets/") and part.endswith(".js"))
        answer = await http.get(script)
        check("and its script, to be kept for good", "javascript" in answer.headers["content-type"] and "immutable" in answer.headers["cache-control"])
        check("a missing file is a 404, not the page", (await http.get("/assets/missing.js")).status_code == 404)
        check("the API is where it was", (await http.get("/chats")).status_code in (401, 403) and (await http.get("/docs")).status_code == 200)

@feature
async def overview():
    alice, bob, carol = await new_people("alice", "bob", "carol")
    chats = [await new_chat(alice, bob), await new_chat(alice, bob, carol, title="Trio")]
    channel = (await alice.api("POST", "/channels", {"title": unique("Ünï%")}))
    async with alice, bob:
        for chat in chats:
            for n in range(3):
                last = await alice.say(chat, unique(str(n)))
                await bob.got("MESSAGE", message_id=last["msg_id"])
        listed = {c["id"]: c for c in await bob.api("GET", "/me/chats")}
        check("the chat list shows what is unread", [listed[c]["unread"] for c in chats] == [3, 3])
        check("the latest message, and who a direct chat is with", listed[chats[1]]["last_message"]["message_id"] == last["msg_id"]
              and listed[chats[0]]["other"]["username"] == alice.name)
        await bob.socket.send(json.dumps({"type": "RECEIPT", "chat_id": chats[1], "msg_id": last["msg_id"], "sent_at": last["sent_at"], "status": "READ"}))
        await alice.got("RECEIPT", chat_id=chats[1])
        listed = {c["id"]: c for c in await bob.api("GET", "/me/chats")}
        check("reading one chat leaves the other alone", [listed[c]["unread"] for c in chats] == [3, 0])
        found = await bob.api("GET", "/channels/browse?search="+channel["title"][:4].lower().replace("%", "%25"))
        check("a channel can be found by part of its name", channel["id"] in [c["id"] for c in found])

@feature
async def moving_between_gateways():
    (alice, bob) = await new_people("alice", "bob")
    chat = await new_chat(alice, bob)
    async with alice, bob:
        elsewhere = Person(bob.user, next(g for g in GATEWAYS if g != bob.base_url))
        async with elsewhere:
            check("the old socket is closed with 4000", await wait_until(lambda: bob.socket.close_code == 4000, 5))
            sent = await alice.say(chat, unique("where are you"))
            check("and messages reach the new one", await elsewhere.got("MESSAGE", message_id=sent["msg_id"]))

# ---------------------------------------------------------------------------------------------------

async def main(wanted:list):
    for function in CHECKS:
        if not wanted or any(word in function.__name__ for word in wanted):
            print("\n"+function.__name__.replace("_", " ").capitalize())
            await function()
    print(f"\n{sum(results)} of {len(results)} passed")

if __name__ == "__main__":
    asyncio.run(main(sys.argv[1:]))
    sys.exit(0 if results and all(results) else 1)
