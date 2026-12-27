# The web client: a browser as part of a distributed system

It's tempting to see the client as the place where the system ends. In truth it's one more node, and the least reliable one: it sleeps, changes networks, is copied, and loses
its memory when somebody closes a tab. **What must a client do so that the guarantees of the server reach the person in front of it?**

The code is in `web/`: React, TypeScript, and no other library. It runs at <http://localhost:8000>. To work on it, start the system, then `npm install` and `npm run dev` in `web/`.

| File | Holds |
|---|---|
| `session.ts`, `api.ts` | Tokens and REST calls |
| `socket.ts` | One connection that comes back |
| `outbox.ts` | What is sent and not yet confirmed |
| `cursors.ts` | How far this device has got, for catching up |
| `state.ts` | Everything on the screen, and pure functions that change it |
| `store.ts` | Connects all of these |

---

## 1. One origin, and tokens in a hostile place

**Problem.** The page needs a password-like secret, and runs in an environment where any script on the page can read it.

**Definitions.** An *origin* is protocol, host and port. *Cross-site scripting* (XSS) is getting your own script to run on somebody else's origin. A *content security policy* is a
list, sent with the page, of what it may load and contact.

**Design.** nginx serves the page and passes on the API from the same origin, so the server needn't allow any other. The tokens are in `localStorage`, which survives a restart of the browser and is
readable by scripts. Three layers stand before it: React shows text as text, no script comes from elsewhere, and the policy forbids foreign scripts and contact with foreign servers even if the first two fail.

**Refreshing in two tabs.** A refresh token works once, and using it twice counts as theft and ends the login (see [chapter 11](core-features.md)). Two tabs share the token, and it
expires for both at the same moment. Both would refresh, and *the user's own browser would look like a thief*. So a tab first takes a lock that the browser offers to all tabs of an origin. Then it looks
whether the token is still the one that failed. If not, somebody else was faster, and there's nothing to do.

**Why it holds.** At most one tab is between "look" and "store". Whoever comes next sees the new token. This is double-checked locking, in a browser.

**Cost.** A cookie that scripts can't read would resist XSS better, but needs protection against forged requests, and support in the server.

**Evidence.** `web/src/session.test.ts` runs two copies of the code on one storage. `reconnect.spec.ts` does it with two real tabs.

---

## 2. The state on the screen

**Problem.** Four answers and a stream of events arrive in any order. All change the same screen.

**Design.** The state is one immutable value. Events are applied by pure functions: `addMessage(state, message) → state`. No network, no clock. So every order of events can be tried in a test
that takes a millisecond.

**A real case.** Sometimes, a new chat said "Loading…" for ever. This was the reason:

```ts
this.set({ ...this.state, blocked: await api("GET", "/me/blocks") });
```

It reads like one step, and is two. `...this.state` copies the state *before* the wait, and `set` writes the copy *after* it. Whatever arrived in between is undone. JavaScript has a single thread,
and still has this race, since `await` lets everything else happen. It is the same mistake as in the first row of the table at the end of [Core features](core-features.md#looking-back-five-ideas-that-kept-returning),
now without a database. The test tries all 24 orders.

**Unread counts are derived, not stored.** A stored counter would be raised for each member at each message, and lowered by receipts from several devices. One slip and it is wrong for ever. The server
already knows the read mark, so `GET /me/chats` counts what comes after it, up to 100. *What can be computed from the truth can't disagree with it.* Channels have no read marks on the server, since they may have
50,000 readers. There the browser remembers its own.

**Loading while things happen.** A page of history can be older than an event that overtook it. So whatever changed since we asked keeps its live form. A message that arrives before its chat has
loaded waits in a list and is merged in.

**Ticks** are computed too, from the marks of all members: read by everyone, received by everyone, or only sent. People who joined later don't count, because they can't see the message and would keep it from ever being read.

**Evidence.** `state.test.ts` and `store.test.ts`.

---

## 3. A connection that comes back

**Problem.** A TCP connection can be dead without anybody noticing. If the laptop sleeps or the network changes, no error appears. *Silence and "nothing happened" look the same.*

**Definitions.** A *failure detector* decides from silence that a partner is gone. It can be *complete* (every failure is found eventually) or *accurate* (it's never wrong), and over an unreliable network
not both with certainty. *Exponential backoff* doubles the pause after each failed attempt. *Jitter* is a random part in it.

**Design.** Every 20 seconds the client sends PING. If nothing at all comes within 8 seconds, it gives the connection up. A mistake costs only one reconnection, so the detector may be impatient.

**Why jitter?** When a gateway dies, all its clients notice in the same moment. Without a random part, thousands return together after 0.5 s, again after 1 s, and so on: a *thundering herd* that hits the
remaining gateway at its worst time.

**When not to come back.** Code 4000 says that this device has connected again elsewhere, for example in a copy of the tab. If we returned, the other would be closed, would return too, and so on for ever. So the page says so, and waits
for the user to decide. *Automatic repair needs to know when it is the problem.*

**A trap.** Browsers slow down the timers of a hidden tab to once a minute. The server forgets a device after 60 seconds of silence. So a tab in the background would drop out while its socket was open. The timer therefore lives
in a web worker, where it keeps its pace.

**What this found in the server.** With two real tabs, the old one was sometimes never told that it had been replaced. That happened when the new connection reached the *other* gateway, which can't close a socket it doesn't have. Worse, the old
socket's next PING wrote its own gateway into the registry again. From then on messages went to the old tab, and the new one looked connected and got nothing. Now the new gateway announces the move, and a PING may only extend an
entry that it still owns. That comparison is a *fencing* check: *whoever has been replaced must not act as if they weren't.*

**Evidence.** `connection.test.ts`. In `reconnect.spec.ts`, nginx is frozen, not stopped, so that nothing reports an error.

---

## 4. Shown at once, sent exactly once

**Problem.** The user presses Enter and wants to see the message now. The server may confirm it in 9 ms, in a minute, or have stored it and lost the answer.

**Definitions.** An *optimistic update* shows the expected result before it's confirmed. *Stop-and-wait* means having at most one unconfirmed item on the way.

**Design.** The message gets a `client_msg_id` in the browser, appears with a clock, and enters an outbox. This is the server's [outbox](guide.md) again: *write it down, then try until it's confirmed.* It lies in `sessionStorage`, so that reloading the page
loses nothing. When the ACK comes, the message gets its real id, and moves from "on its way" to "sent" in a single step.

**Why exactly once.** The client repeats until there's an ACK: at least once. The server recognises the id: at most once. ∎

**Why only one at a time?** Suppose two are on their way and the server refuses the first for going too fast. The second arrives, the first is repeated, and they have changed places. With one at a time the order of the queue is the order of arrival. That costs
one round trip per message, which nobody types fast enough to notice.

**Order after reconnecting.** The client first repeats the oldest unconfirmed message, and only then asks what it missed. Suppose the message had been stored and only the ACK was lost. In this order, the ACK comes first and gives the message its id, and what follows is
recognised as the same. The other way round, the client would meet its own message as a stranger's, and show it twice. As only one can be unconfirmed on the server, repeating one is enough.

**Why positions stand still while catching up.** After reconnecting, live events overtake missed ones. If the position followed a live event and the connection broke again, everything in between would be skipped, silently and for good.
So positions move only after `SYNC_DONE`.

**Cost.** A closed tab takes its unsent messages with it. Edits and reactions aren't shown optimistically: they appear when the server says so, a tenth of a second later.

**Evidence.** `connection.test.ts`, and `reconnect.spec.ts`: Alice sends 24 messages while first one gateway and then the other is killed. Both screens show every message once, in order.

---

## 5. Testing what a person sees

**Problem.** 212 tests of the server passed, and the two bugs above were there. Each part was right by itself.

**Design.** Playwright drives two browsers against the real system. `chat.spec.ts` follows a message from A to B until it turns to read. The tests find things by the names that a screen reader would announce, such as "1 unread" or "read". So they
don't break when the styling does, and a control without a name can't be tested *or used*.

```powershell
cd web
npm test                 # the logic, in a second
npx playwright install chromium
npm run e2e              # two browsers, about 90 seconds. It stops and starts servers
```

**Waiting.** No test says "wait two seconds". Each waits *until* something is true. A fixed pause is too short on a slow computer and wasted on a fast one.

**Exercises.**
1. The outbox is per tab. Put it in `localStorage`, shared by all tabs. What may go wrong, and what does `client_msg_id` already prevent?
2. Remove the jitter, open ten tabs, and kill a gateway. Where do you see the herd in Grafana?
3. Show edits optimistically. What does the screen do when the edit is refused, while somebody else's reaction to the old text arrives?
4. A detector that gives up after 8 seconds is sometimes wrong. Describe a network on which this client never gets online, and repair it.

**Further reading.** Chandra and Toueg, *Unreliable Failure Detectors for Reliable Distributed Systems* (1996). Marc Brooker, *Exponential Backoff and Jitter* (2015). Saltzer, Reed and Clark, *End-to-End Arguments in System Design* (1984).
