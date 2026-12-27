"""Tries every feature on the running system, through the same doors a real app would use.

The tests in tests/ replace the servers with fakes, so they can't show that the real ones agree.
Start everything with "docker compose up -d --build --wait", then run:
    python -m scripts.check_features              every feature
    python -m scripts.check_features push         only those whose name contains "push"
"""
import asyncio
import json
import sys
import uuid
import httpx

from scripts.live import FRONT_DOOR, GATEWAYS, Client, compose, wait_until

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
        check(f"which would have been: {line.split('PUSH (fake) ')[1]}", title in line)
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
async def history_paging_and_catch_up():
    alice, bob = await new_people("alice", "bob")
    chat = await new_chat(alice, bob)
    first = unique("before the tunnel")
    missed = [f"{n} "+uuid.uuid4().hex[:6] for n in range(450)]
    async with alice:
        async with bob:
            await alice.say(chat, first)
            await bob.got("MESSAGE", content=first)
        for text in missed:   # Bob is in a tunnel
            await alice.send(chat, text)
            await asyncio.sleep(0.01)
        await wait_until(lambda: len(alice.acked) == 451, 30)
        async def stored():
            return (await alice.api("GET", f"/chats/{chat}/messages?limit=1"))[0]["content"]
        for _ in range(60):
            if await stored() == missed[-1]:
                break
            await asyncio.sleep(0.5)
        async with bob:
            caught_up = [e["content"] for e in await bob.sync()]
            check(f"after a break, Bob gets all {len(missed)} missed messages, in order, once each", caught_up == missed)
            check("a second SYNC finds nothing new", await bob.sync() == [])

    seen, cursor = [], {}
    while page := await bob.api("GET", f"/chats/{chat}/messages", params={"limit": 100, **cursor}):
        seen = [m["content"] for m in page] + seen
        cursor = {"before": page[0]["sent_at"], "before_id": page[0]["message_id"]}
    check("paging back finds every message once, in order", seen == [first, *missed])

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
