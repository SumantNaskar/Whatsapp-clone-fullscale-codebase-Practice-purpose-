# Core features: a second course

[The guide](guide.md) follows one message from Alice to Bob and asks what can fail on the way. This
document asks a different question. Once delivery is reliable, **what does it take to build ordinary
features on top without breaking it?** Editing a message, leaving a group or logging out sounds simple.
Each turns out to rest on an idea that has its own literature.

**How each chapter is built.** The order is always the same, so you can read a chapter in one sitting,
or come back to a single part:

| Part | Answers |
|---|---|
| *Problem* | What goes wrong with the obvious solution? |
| *Definitions* | The terms, stated precisely enough to argue with |
| *Design* | What this project does, and in which file |
| *Why it holds* | An argument for the design. Not a proof, but it names its assumptions |
| *Cost* | What was given up, and when another choice would be better |
| *Evidence* | The test that would fail if the argument were wrong |
| *Exercises* | Questions whose answers aren't in the text |

**A suggested method.** Read *Problem*, then stop and design your own solution on paper. Compare it with
*Design*. Where they differ, *Cost* usually explains why. Then break the code on purpose and see whether
*Evidence* notices.

**Notation.** `a → b` means that *a* happened before *b* in Lamport's sense: *b* could have been influenced
by *a*. If neither `a → b` nor `b → a`, the two are *concurrent*, and no clock can tell you which came first.

---

## 1. Push notifications: two readers of one log

**Problem.** A live message only reaches devices that are connected. Everyone else needs a notification
from Apple or Google. The obvious place for that is the code that delivers live messages: if the user is
offline, call Google instead. But then a slow answer from Google delays *live* messages for everybody,
and a crash halfway leaves you unsure which half was done.

**Definitions.** A *consumer group* is a named reader of a Kafka topic with its own position, the
*offset*. Two groups reading the same topic each see every event, and neither can tell that the other
exists. A queue, by contrast, hands each item to one reader and then forgets it.

**Design.** Push notifications come from a separate process, `app/offline_push_consumer.py`, that reads the
same topics as the live path in groups of its own:

```mermaid
flowchart LR
    M[[message-events]] --> F[Live fan-out] --> S([Sockets])
    M --> P[Offline push]
    B[[channel-batches]] --> W[Live channel worker] --> S
    B --> P
    P --> N([Apple or Google])
```

Channel posts needed almost no new code. The fan-out consumer already cuts a post into ranges of 1,000
subscribers and publishes one small job for each (see [the guide](guide.md#one-post-50000-readers)). The
push consumer reads those same jobs. The work of splitting is done once and used twice.

The provider is chosen by a *registry*, a table from platform name to class. That is the strategy pattern:
the consumer asks for "whatever handles android" and never learns which class it got. Without Google or
Apple accounts, `PUSH_PROVIDER=fake` registers a provider that writes to the log. No other line changes.

**Why it holds.** Let *L* be the live path and *P* the push path. They share only the log, which neither of
them modifies. So nothing *P* does, including crashing or running an hour late, can affect *L*. The
independence comes from the data structure and not from careful programming, which makes it hard to break
by accident.

**Cost.** The two paths ask "is Bob online?" at different moments, and Bob may connect or disconnect in
between. He can therefore get both a live message and a notification, or, more rarely, neither. The second
case is survivable because the message is in the history. Preventing both would need the paths to
coordinate, which is exactly what we set out to avoid.

Notifications are also sent one at a time. Real Google calls take tens of milliseconds, so a channel with
many offline readers would need Google's batch call, or more push workers.

**Evidence.** `tests/test_push.py`. On the real system, run `python -m scripts.check_features push`, then
`docker compose logs offline-push`.

**Exercises.**
1. Stop `offline-push`, send ten messages, and start it again. What arrives, and is it still useful? Design a
   rule for notifications that have become too old.
2. The push consumer marks an event as done only after notifying everyone. What does an offline user see if
   it crashes in the middle of a range? Would marking each *user* be better?

**Further reading.** Jay Kreps, *The Log: What every software engineer should know about real-time data's
unifying abstraction* (2013). Gamma et al., *Design Patterns* (1994), on Strategy.

---

## 2. Photo upload: lending a key without giving it away

**Problem.** A photo is thousands of times bigger than a message. If it passes through the API, every
upload occupies a gateway that should be serving sockets. But if phones talk to storage directly, storage
has to decide who may write what, and it knows nothing about our users. Giving phones the storage password
would let anyone read and delete everything.

**Definitions.** A *capability* is a token that is itself the permission: whoever holds it may do one
specific thing. It differs from an *identity*, which says who you are and leaves the decision to an access
list. A *signed URL* is a capability written as a link.

**Design.** `app/media.py` signs a link, and the phone uses it:

```mermaid
sequenceDiagram
    participant P as Phone
    participant A as API
    participant S as Storage (MinIO)
    P->>A: I want to upload a PNG (login token)
    A->>A: choose the path, sign the request
    A-->>P: link, valid for one hour
    P->>S: PUT photo (link)
    S->>S: recompute the signature, compare
    S-->>P: 200
```

The API and storage share a secret key. The signature is an HMAC of the method, path, expiry and content
type under that key. The API never contacts storage to sign: signing is arithmetic. `app/hmac_presigned_url.py`
builds the same mechanism by hand.

The server chooses the path, `{user_id}/{random}`. If the client chose it, Mallory could ask for a link to
Alice's photo and overwrite it.

**Why it holds.** Suppose Mallory changes any signed field, such as the path. Storage recomputes the HMAC
over the changed request and gets a different value, and without the key Mallory can't compute a matching
one. This rests on two assumptions: the key stays secret, and HMAC-SHA256 can't be forged. It does *not*
need the link to be secret from the network operator in principle, but a leaked link works for whoever finds
it until it expires. That is the nature of a capability.

**Cost.** Permission is decided when the link is made, not when it is used. A link can't be taken back for
the rest of its hour, even if the user is banned a minute later. Chapter 11 meets the same problem with
login tokens. A link of this kind also can't limit the *size* of an upload.

Only images are accepted. Storage serves a file with the type it was uploaded as, so accepting `text/html`
would let anyone publish web pages from our address.

**Storage is optional.** If it's down, uploads answer 503 and everything else works. That needed short
timeouts: a request waiting on dead storage holds a database connection, and there are only fifteen.

**Evidence.** `python -m scripts.check_features photo` tries a changed type, a changed path and no signature
against the real storage server. All three get 403.

**Exercises.**
1. The API returns a download link that lasts an hour. What should the app do with a photo in a message from
   last year?
2. S3 also offers signed *POST* forms, which can limit the size. Which attack does that stop?
3. A user requests a link and never uploads. Another uploads and never sends the photo. How would you find
   and remove the second kind?

**Further reading.** Jerome Saltzer and Michael Schroeder, *The Protection of Information in Computer Systems*
(1975), for capabilities and the principle of least privilege. Krawczyk et al., *RFC 2104: HMAC* (1997).

---

## 3. User profiles: making illegal states unrepresentable

**Problem.** A status is either a preset (*available*, *busy*, *do not disturb*) or a custom text. The
obvious model is two optional fields, `preset` and `text`. But two optional fields have *four*
combinations, and only two of them mean anything:

| `preset` | `text` | Meaning |
|---|---|---|
| busy | – | Fine |
| – | "At the library" | Fine |
| busy | "At the library" | Which one is shown? |
| – | – | Nothing? Available? An error? |

Every piece of code that reads a status must now decide about the last two rows, and sooner or later two
of them will decide differently.

**Definitions.** A *sum type* (or *tagged union*) is a type whose values take exactly one of several forms,
with a tag that says which. A *product type* holds all its fields at once. The table above is what happens
when a sum is written as a product.

**Design.** `Status` in `app/schemas.py` is a union tagged by `kind`:

```python
class PresetStatus(BaseModel):
    kind: Literal["available", "busy", "do_not_disturb"]

class CustomStatus(BaseModel):
    kind: Literal["custom"]
    text: str
```

A preset with a text, or a custom status without one, isn't rejected by an `if` somewhere. There is no way
to write it down. The WebSocket envelopes use the same technique.

The database has no sum types, so there the rule is a constraint:
`CHECK ((status_kind = 'custom') = (status_text IS NOT NULL))`. It reads as "custom exactly when there is a
text".

**Three smaller decisions.**

- *Missing is not null.* In an update, a field that is absent means "leave it", and `null` means "remove
  it". The code must ask which fields were *sent* (`exclude_unset`), not which have a value.
- *Store the key, derive the link.* The database keeps the photo's path. The signed link expires in an hour,
  so it is made for each request. Storing it would store something that is soon false.
- *Your own photo only.* Uploads go to `{user_id}/...`, so the path shows the owner. The check compares with
  `"1/"`, including the slash. Without it, user 1 could claim photos of user 11.

**Do not disturb** does what it says: `app/offline_push_consumer.py` skips those users. It reads the status
when the notification is about to be sent, because that is the moment they would be disturbed.

**Why it holds.** Every status enters through `ProfileUpdate` or directly into the database. The first can't
represent an illegal value, and the second refuses it. So any status that is *read* is legal, and no reader
needs to check. This is the general benefit of validating at the boundary: the argument is made once.

**Cost.** Adding a fifth preset means changing both the type and the constraint. That is inconvenient, and
deliberate: the two can't drift apart without a test failing.

**Evidence.** `tests/test_profiles.py`, especially `test_illegal_statuses_are_refused` and
`test_the_database_refuses_them_too`.

**Exercises.**
1. WhatsApp statuses can expire ("in a meeting until 15:00"). Extend the type. Where would you check the time,
   and what happens if nobody looks at the profile for a week?
2. Should other users be told live when a status changes? Estimate the number of messages for someone with
   500 contacts who switches to *busy* and back ten times a day.

**Further reading.** Yaron Minsky, *Effective ML* (2010), where the phrase "make illegal states
unrepresentable" comes from. Alexis King, *Parse, don't validate* (2019).

---

## 4. Group admin: an invariant that two correct requests can break

**Problem.** A group must always have an admin, or nobody can ever add or remove people again. So when an
admin leaves, the code checks whether another one remains. Now let the last two admins, Alice and Bob,
leave at the same moment:

| Step | Alice's request | Bob's request |
|---|---|---|
| 1 | Is there another admin? Yes, Bob | |
| 2 | | Is there another admin? Yes, Alice |
| 3 | Remove Alice | |
| 4 | | Remove Bob |

Each request is correct on its own. Together they leave a group that nobody can run. We removed the
protection described below and ran this race 50 times on real Postgres. **It broke the group 50 times out
of 50.** With the protection, it broke none.

**Definitions.** An *invariant* is a statement that must be true whenever nobody is in the middle of a change.
*Write skew* is the anomaly above: two transactions read the same data, then write *different* rows, and the
combined result violates something both had checked. Since they never write the same row, the database sees
no conflict. *Serializable* means that the outcome equals that of running the transactions one after another
in some order.

**Design.** Every change to a group starts by locking the group's row (`lock_group` in `app/groups.py`):

```sql
SELECT * FROM chats WHERE id = 7 FOR NO KEY UPDATE
```

The row's contents aren't needed. It serves as the one thing both transactions touch, which turns an
invisible conflict into an ordinary wait. If no admin remains after somebody leaves, the member who joined
first is promoted.

**Why it holds.** Call the invariant *I*. Suppose *I* holds before a change.

1. A change holds the lock from before its first read until its commit. So for any two changes to the same
   group, one commits before the other reads.
2. Each change ends by checking for an admin and promoting one, or refuses. So a change that starts from a
   state where *I* holds ends in one where *I* holds.
3. By induction over the order of commits, *I* always holds.

Step 1 assumes that *every* change takes the lock. The database doesn't enforce that. A future endpoint that
forgets it would bring the bug back, which is the weakness of explicit locks.

**The change and its announcement.** Members should be told when somebody is added. That is the dual write
problem from [the guide](guide.md#3-saving-and-sending-the-outbox) again: a database and a message broker
have to agree. The outbox now carries events of any `kind`, and `announce` adds one *without committing*. The
endpoint then commits both together. Either Dave is in the group and everybody hears of it, or neither.

**Changing a table that is in use.** Roles need a new column, and there was already a database with 5,000 group
members in it. `create_all` only creates missing tables, so `app/migrations.py` adds the column, and
follows one rule: old and new code run side by side during a deployment, so *a step may only add things that
old code can ignore*. Existing groups had no recorded creator, so the earliest member became the admin. That
is a guess, and the migration says so.

**Two decisions about information.**
- Strangers get "No such group" both for a group that doesn't exist and for one they aren't in. Different
  answers would let anyone discover which groups exist.
- New members don't see messages from before they joined. This must hold on *every* path. The first version applied it
  only to the history, and a reaction to an old message then delivered its whole text to the newcomer. See
  [the review](review.md#finding-1-a-reaction-reveals-the-past).

**Cost.** Changes to one group now happen one at a time. Groups change rarely, so nobody notices. The lock
mode matters, though. Every new message refers to the same `chats` row, and a plain `FOR UPDATE` would make
messages wait for admin work. `FOR NO KEY UPDATE` doesn't.

The alternative is `SERIALIZABLE` isolation, where Postgres detects write skew itself and aborts one of the
transactions. Then no endpoint can forget a lock, but every caller must be ready to retry.

**Evidence.** `tests/test_groups.py` covers the rules. The race needs real row locks, so
`python -m scripts.check_features group` runs it 20 times on the real database.

**Exercises.**
1. The gateway checks membership, then saves the message in a second transaction. Construct an interleaving
   in which someone who has been removed still gets a message in. Is it a bug? What would "removed" have to
   mean for it to be one?
2. "At most 256 members per group" is another invariant. Does the existing lock protect it? What if groups
   could also be joined by an invitation link?
3. Write the migration that *renames* the column `role`, given that old and new code run together. How many
   deployments do you need?

**Further reading.** Berenson et al., *A Critique of ANSI SQL Isolation Levels* (1995), which defines write
skew. Martin Kleppmann, *Designing Data-Intensive Applications* (2017), chapter 7. Scott Ambler and Pramod
Sadalage, *Refactoring Databases* (2006).

---

## 5. Paging and catching up: where exactly were we?

**Problem.** Two features need the same thing, a *position* in a list that keeps growing.

- *Scrolling back.* "Give me page 3" fails when messages arrive while you read: everything shifts, and page 3
  now repeats part of page 2.
- *Catching up.* A phone leaves a tunnel and asks for what it missed. Missed since *when*, according to
  *whose* clock?

**Definitions.** An *offset* counts from the end of the list, so it changes meaning whenever something is
added. A *cursor* names an element, and that element stays where it is. A *total order* is one in which any two
different elements are comparable. A cursor is only exact in a total order.

**Design, scrolling back.** `GET /chats/7/messages?before=...&before_id=...` returns the page before a given
message. Why two values? `sent_at` has milliseconds, so two messages can share one. Then `sent_at` alone
isn't a total order: if a page ends between the two, "before 12:00:00.123" skips the second. The pair
`(sent_at, message_id)` never ties, and it is also the order in which Cassandra stores the rows. So this
"page" is one contiguous read, as fast at message 100,000 as at message 10.

**Design, catching up.** Cassandra now has two tables about each chat:

| Table | Holds | Answers |
|---|---|---|
| `messages` | What the chat looks like now | "Show me the conversation" |
| `chat_log` | What happened, in order, with pointers to the messages | "What changed since I left?" |

The first is a *view* of the second. The log is needed because "everything newer than *t*" can't be asked of
`messages`: if a week-old message is edited today, its place in `messages` is still a week ago.

```mermaid
sequenceDiagram
    participant D as Device
    participant G as Gateway
    participant C as chat_log
    D->>G: SYNC, my latest position in each chat
    loop each chat, page by page
        G->>C: events after that position
        G-->>D: envelopes, in order
    end
    G-->>D: SYNC_DONE
```

**Who remembers the position?** The device. The server knows what it *sent*, but only the device knows what
*arrived*. This is the *end-to-end argument*: a function that can only be done correctly with knowledge held at
the endpoints belongs at the endpoints.

**Why it holds.** We want: *after SYNC_DONE, the device has every event of the chat*. Let *p* be the device's
position in a chat. Three things could break the claim.

1. *An event enters the log behind p.* Events are stamped by the gateway that accepts them. Two gateways may
   stamp *a* before *b* and yet have them stored in the order *b*, *a*. A device that saw only *b* would then
   never ask for *a*. So the server starts 10 seconds before *p*. This assumes that no event is overtaken by
   more than 10 seconds, which is an assumption about clocks and load, and not a certainty.
2. *Live events jump ahead.* While the device catches up, new events also arrive live. If it moved *p* forward
   for one of those and then lost its connection, it would skip whatever was still missing. So *p* may only
   move after `SYNC_DONE`.
3. *Something is sent twice.* It is: both the overlap and the live events cause repeats. Every event has an
   `event_id`, and the device ignores those it knows. This is at-least-once delivery again.

Point 1 trades a possible gap for certain repeats. A gap can't be detected, and a repeat can. Prefer
errors that somebody notices.

**Current state, not old events.** The log stores only *that* a message changed. The content is read from
`messages` at the moment of catching up. A device that missed five edits gets the final text, and chapter 6
relies on this to make deletion real.

**Cost.** The log is a second write for every message. It is kept for 30 days, so that it doesn't grow forever.
A device that was away longer is told to `reload`, which means to use the scrolling endpoint. And a
reconnect reads one log per chat. If a gateway dies, thousands of devices do this at once.

**Evidence.** `test_paging_back_visits_every_message_once` puts 23 messages into *one* millisecond.
`test_only_newer_events_plus_the_overlap` checks point 1. On the real servers, Bob misses 450 messages and gets
each exactly once.

**Exercises.**
1. Could the outbox's `id`, which counts 1, 2, 3, replace the timestamp and make the overlap unnecessary? Hint:
   two transactions take ids 5 and 6. Which commits first?
2. In `test_paging_back_visits_every_message_once`, leave out `before_id`. How many messages are lost, and on
   what does the number depend?
3. A user in 2,000 chats reconnects. Design a cheaper way to find the chats in which anything happened.

**Further reading.** Saltzer, Reed and Clark, *End-to-End Arguments in System Design* (1984). Leslie Lamport,
*Time, Clocks, and the Ordering of Events in a Distributed System* (1978). Jay Kreps, *The Log* (2013), on
tables as views of logs.

---

## 6. Edit and delete: removing something from everywhere

**Problem.** Deleting a row is easy. Deleting a *message* means that every copy stops showing it, on devices
that may be offline, in a system where events are repeated and sometimes reordered. If the row is simply
removed, then:

- a device that was away has the message, asks what changed, and there's nothing left to tell it;
- the relay crashes and repeats its insert, and the message is back.

Absence carries no information. "It was deleted" and "I never heard of it" look the same.

**Definitions.** A *tombstone* is a record that says something was deleted. Two ways to send a change:
*operation transfer* sends what happened ("replace the text by X"), and *state transfer* sends the result
("the message now looks like this"). Operations must arrive in order and exactly once. States only need the
newest one to arrive.

**Design.** Editing and deleting follow the same path as sending, through the outbox (`handle_change` in
`app/websocket.py`, then `store` in `app/outbox.py`):

| | What the relay writes to Cassandra |
|---|---|
| `EDIT` | New `content`, and `edited_at` |
| `DELETE` | `content` becomes null, and `deleted_at` is set. The row stays, as the tombstone |

Every member's devices then get `MESSAGE_UPDATED` with **the whole message as it is now**. That includes the
sender's own other devices. A device that was away finds the event in the chat's log, and also gets the
present state.

**Why it holds.** Claim: *once every event has been processed, all devices show the same content*.

1. *One order.* The relay handles a chat's events in outbox order. Deleting is final: `store` skips an edit if
   the message is already deleted, so even an edit accepted in the same instant can't bring it back.
2. *Repeats are harmless.* A repeated event writes the same values with the same write timestamp, so Cassandra
   ends in the same state. The repeated *insert* is stamped with the time of sending, so it loses to any change.
3. *Devices converge.* Each device receives states, read after the change was stored. The last one it receives
   is at least as new as the last change. It needn't have seen the earlier ones.

**A trap in point 2: clocks.** Cassandra keeps, for each column, the value with the newest write timestamp. Those
timestamps come from *our* gateways. Suppose Alice sends through a gateway whose clock is one second fast and
edits through another. The edit is then stamped *earlier* than the message, loses, and disappears without an
error. `_change_message` therefore stamps a change no earlier than just after the message it changes. This
restores what we know to be true, that sending happened before editing, whatever the clocks say. It is the
central idea of Lamport's paper in one line of code.

**Reading your own writes.** After her ACK, Alice may edit within milliseconds, before the relay has stored the
message in Cassandra. Looking only there would answer "no such message" about something she just sent. So
`find_message` also looks in the outbox. The guarantee that you always see your own earlier writes has a name:
*read your writes*.

**Every copy.** Where does the text of a message live? In Cassandra, but also in the outbox, which keeps published
rows for a week. The relay erases it there in the same transaction that records the deletion. Kafka events and the
chat's log hold only ids, precisely so that there is nothing to erase in them. This is a benefit of storing
*references* instead of copies.

**Two kinds of tombstone.** Cassandra uses the word too. Setting a column to null writes an internal marker that
hides the old value until compaction removes both, normally after ten days. So the text can remain on *disk* for a
while. And nothing can force a phone, or someone with a screenshot, to forget.

**Cost.** A deleted message still takes up a row. Sending states is more bytes than sending differences, which is
irrelevant for a chat message but wouldn't be for a large document.

**Evidence.** `tests/test_changes.py`. `test_nothing_keeps_a_copy_of_deleted_content` searches every fake store for
the text. On the real servers, Carol is offline during an edit and a deletion, and never sees the edited text.

**Exercises.**
1. Alice edits on her phone and her tablet at the same moment. Which edit wins, and do all devices agree?
2. Remove the `max(...)` in `_change_message`. Which test fails? How large must the clock difference be for a real
   user to notice?
3. Group admins should be able to delete other people's messages. Which checks change, and what should the tombstone
   record?
4. Two people edit one shared *note* instead of a message. Why is last-write-wins no longer good enough?

**Further reading.** Lamport (1978), as above. Terry et al., *Session Guarantees for Weakly Consistent Replicated Data*
(1994), which defines "read your writes". Shapiro et al., *Conflict-free Replicated Data Types* (2011), on state-based
and operation-based replication.

---

## 7. Replies and reactions: let the key enforce the rule

**Problem.** The rule is "one reaction per person per message". The obvious code reads the old reaction, then
decides whether to insert or replace. Between the read and the write there is a gap, and two taps in quick succession,
through two gateways, both find nothing and both insert. Chapter 4 solved such a race with a lock. Cassandra
has no locks to offer, and here we don't need one.

**Definitions.** An *upsert* inserts a row or, if its key exists, replaces it. An operation is *idempotent* if doing
it twice has the same effect as doing it once. A *reference* names something, while a *copy* repeats its content.

**Design, reactions.** The rule becomes the primary key:

```sql
PRIMARY KEY ((chat_id), sent_at, message_id, user_id)
```

There is exactly one place where Bob's reaction to this message can be. A second reaction can only overwrite the first.
There is no check to race with, because there is no check.

The order of the columns has a purpose too. The first three are the key of `messages`. So the reactions to a page of
messages sit next to each other, in the same order as the messages, and one query fetches them all.

**Why it holds.** Claim: *after any number of concurrent reactions by one person, exactly one or none remains, and every
reader agrees which*.

1. All of them write the same row, by the definition of the key. So at most one remains.
2. Cassandra keeps the value with the newest write timestamp, whatever order the writes arrive in. Taking the newest is
   commutative, associative and idempotent, so order and repetition don't matter.
3. The timestamp is the event's own time, and not the moment of writing. So a relay that repeats its work after a
   crash writes the same value at the same time again, and changes nothing.

*Which* one remains depends on the gateways' clocks. If somebody taps two emojis within milliseconds through two gateways,
the "wrong" one may win. For a reaction that is acceptable. For money it wouldn't be.

**Taking a reaction back** stores an empty text instead of deleting the row. A deleted row becomes a tombstone that every
later read of that page has to step over, and people toggle reactions a lot.

**Design, replies.** A reply stores the original's key: `reply_to: {msg_id, sent_at}`. It could have stored the quoted text,
which would save a read. But then the text exists twice, and after "delete for everyone" the quote would still show it.
With a reference, the original's tombstone applies to every reply at once. If the original is further back than the
app has loaded, `GET /chats/{id}/messages/{msg_id}` fetches it.

**A reference is also a door.** Suppose Eve sends a reply in *her* chat that points at a message in *yours*. If the server
looked messages up by id alone, she could load your message through it. `find_message` always searches inside the chat
whose membership was just checked, so the pointer leads nowhere. Following a reference that the user supplied without
checking permission is among the most common security holes on the web. Its name is *insecure direct object reference*.

**Cost.** History needs a second query per page. A reaction sends the whole message again to every member. In a group of 200
where everybody reacts, that is 200 × 200 = 40,000 deliveries for a few bytes of news each.

**Evidence.** `tests/test_reactions.py`. On the real servers, `python -m scripts.check_features repl` sends four reactions at
once, then a removal, and reads back what is left.

**Exercises.**
1. Change the rule to "up to three *different* emojis per person". What is the key now? Can a key alone express "up to three"?
2. Design reaction *counts* for a channel with 50,000 readers. Why is `count = count + 1` neither idempotent nor safe to
   repeat, and what does that mean for our relay?
3. Reduce the 40,000 deliveries. What would you wait for, and what does the user notice?

**Further reading.** Shapiro et al. (2011), as above: a last-write-wins register is the simplest such data type. Pat Helland,
*Idempotence Is Not a Medical Condition* (2012). OWASP, *Insecure Direct Object Reference Prevention Cheat Sheet*.

---

## 8. Read receipts per member: marks that merge

**Problem.** Each message had a single `status`. In a group of 200, "read" by whom? The direct answer is a row for every
message and member. For 1,000 messages that is 200,000 rows, each written twice. Worse, receipts arrive late, repeated and
in any order, from several devices through several gateways, and a late "delivered" must not undo a "read".

**Definitions.** A *watermark* is a position with the promise "everything up to here is done". A function *merges* two values
into one. If merging is commutative (`a∨b = b∨a`), associative (`(a∨b)∨c = a∨(b∨c)`) and idempotent (`a∨a = a`), then the
result depends only on *which* values were merged, and not on their order or repetition. Taking the maximum has all three
properties.

**Design.** People read a chat from top to bottom, so one position says it all:

| Stored | Rows for 200 members and 1,000 messages |
|---|---|
| A status per member and message | 200,000 |
| Two marks per member, "delivered up to" and "read up to" | 200 |

The question "who has read message *m*?" is then answered by comparing: everyone whose mark is at *m* or further. See
`message_info` in `app/receipts.py`.

**Getting a maximum out of Cassandra.** Cassandra has no "store the larger one". It has "the newest write timestamp wins",
which is also a maximum, only over *time*. Normally that timestamp is the clock. But it is just a number that we may
choose, so `advance_receipt` passes the *message's position*:

```sql
UPDATE receipts USING TIMESTAMP <position of the message> SET read_id = ...
```

Now "the newest write wins" means "the furthest position wins". There is no read before the write, no lock, and no race. A
receipt for message 3 that arrives after one for message 7 is simply an older write, and loses.

**Why it holds.** Claim: *after any set of receipts has arrived, in any order and with any repetition, a member's mark is the
furthest position among them*. Each write carries its position as timestamp. Cassandra keeps the largest timestamp, and
taking the largest is commutative, associative and idempotent. `test_any_order_and_any_repetition_give_the_same_marks` tries
all 120 orders of five receipts.

One tie remains to be excluded: two different messages with the same position. The position comes from the message's id, which
contains the time of sending in microseconds. If two do share one, Cassandra picks the same winner on every replica, so
everybody still agrees.

**What the promise demands of the client.** A mark covers *everything* before it. A phone that catches up while new messages
arrive live must not acknowledge the live ones first, or it claims to have received messages still on their way. It
therefore sends receipts only after `SYNC_DONE`, the same rule as for positions in chapter 5. A watermark is only as true as the
claim "I have everything before this".

**Whom to tell.** If Bob jumps from message 3 to message 9, everybody who wrote one of 4 to 9 gets a tick. So `record_receipt`
reads the messages between the old mark and the new one, and tells their authors. The old mark may be out of date
if two receipts race. Then somebody is told twice, which merges to the same result.

**Cost.** We can no longer express "read message 9 but not 8". And receipts aren't logged as events, so a connected client can
miss one if Redis hiccups. The next receipt, or the marks sent at the next `SYNC`, repair it. Losing information that will be
repeated soon is cheaper than guaranteeing its delivery.

**Evidence.** `tests/test_receipts.py`. `python -m scripts.check_features receipts` sends six receipts at once through a real
gateway and Cassandra.

**Exercises.**
1. Two people tap "read" on two phones with clocks an hour apart. Why does that not matter here, although it did in chapter 6?
2. Users ask for "mark as unread". Why does it break the proof, and which property is lost? Design it anyway.
3. A gateway with a slow clock accepts a message, so that its position is *before* Bob's mark. What does Alice see, and is it
   true? Which assumption from chapter 5 returns here?

**Further reading.** Shapiro et al. (2011), as above: our marks are their "max register", a state-based CRDT. Akidau et al., *The
Dataflow Model* (2015), where watermarks organise stream processing.

---

## 9. Blocking: check when it takes effect

**Problem.** Bob presses send. The gateway checks: has Alice blocked him? No. In the next millisecond she does. Then his
message is saved, relayed, queued and delivered. Every step was correct, and yet Alice gets a message from someone she
has blocked.

There is a second problem. A message reaches a reader in five ways: live, by push notification, by scrolling back, by
catching up, and as an answer to "show me the original of this reply". Forget one, and blocking has a hole.

**Definitions.** A *time-of-check to time-of-use* race (TOCTOU) is one where a fact is checked, then changes, and is then acted on
as if it still held. *Enforcement at the point of effect* means checking where the consequence happens, however often it was
checked before.

**Design.** `app/blocking.py` states one rule: **you don't see what somebody says after you block them.** Written as a comparison:

> event *e* by *b* is hidden from *a* if and only if *a* blocked *b* at a time *t* and *t* ≤ time(*e*)

It is applied in two places:

| Where | Purpose |
|---|---|
| The gateway, on every send | Tells the sender at once, and saves work |
| Everywhere a message reaches a reader | Makes the guarantee |

The first is a courtesy, and the second is the actual rule. If the first were removed, nobody would see anything they
shouldn't.

**Why it holds.** Claim: *Alice's app never shows Bob's words from after the block, however unluckily things interleave*. Take any
message from after *t*. Its time and *t* are both stored facts that never change. Each of the five paths evaluates the
same comparison on them, after reading Alice's blocks. If the path runs after the block was saved, the message is hidden. If it
runs before, then the message was delivered before the block took effect, and nothing could have stopped it. ∎

Compare this with a rule like "hide everything while Bob is blocked". The answer would depend on *when* each path looks: a message
sent *before* the block but delivered late would be missing live, and then appear in the history. By comparing two stored
times, the result no longer depends on delays. Chapter 5's assumption returns, though: the two times may come from two
gateways with slightly different clocks.

**Three details that are easy to miss.**
- *Edits.* Bob could edit an old harmless message into something else. An edited message therefore counts as said at the
  time of the edit.
- *Deletions pass through.* If Bob takes something back, Alice's copy should go too.
- *Holes in the history.* A hidden message is returned as `hidden`, and not left out. A page full of omitted messages would be
  empty, and chapter 5 says that an empty page means "nothing older". Two correct features would together stop Alice from
  scrolling.

**Two people, or a group.** Between two people, neither can send. In a group, Carol still wants to hear both, so only Alice's
view changes.

**What does the answer reveal?** Both sides get the same error, and to Bob, Alice simply looks offline. He may still guess the
truth. WhatsApp goes further and accepts his message with a single tick forever. That hides more, and it also means lying to
the user. This is a decision about people, and no protocol makes it for you.

**Least privilege.** The first version put the endpoints and the rule in one file. The fan-out worker then imported the login code
along with the rule, and crashed, because workers aren't given the key that signs logins. The crash was the lucky outcome. Giving the
workers the key would have "fixed" it, and every worker could then have forged a login for anyone. Code was split instead.

**Cost.** One query per event in the fan-out, and one per page of history.

**Evidence.** `tests/test_blocking.py`, with one test for the race and one or more for each path. The fakes missed the crash, since
tests have the key. `python -m scripts.check_features blocking` found it, and `tests/test_workers.py` now guards it.

**Exercises.**
1. Alice blocks Bob, then unblocks him an hour later. What does her history show, and should it? Which stored fact is lost?
2. Profiles don't check blocks, so Bob still sees Alice's photo. Fix it. Which other endpoints reveal something?
3. A user with 100,000 blocks opens a chat. Which query gets slow, and what would you cache? What does a stale cache do to the
   proof?

**Further reading.** Saltzer and Schroeder, *The Protection of Information in Computer Systems* (1975): *complete mediation* means checking
every access, and *least privilege* is from the same paper. Bishop and Dilger, *Checking for Race Conditions in File Accesses*
(1996), on TOCTOU.

---

## 10. Rate limiting: one decision, taken by two gateways at once

**Problem.** One account in a loop can send thousands of messages a second. Every one is stored, relayed, queued and
delivered, so everybody else waits behind it. We want a limit per *person*, and a person may be connected to several gateways.

**Definitions.** A *token bucket* holds at most *B* tokens and refills at *r* per second. An action takes a token, and without
one it is refused. A *lost update* happens when two parties read the same value, each compute a new one, and the second write
wipes out the first. An operation is *atomic* if nobody can observe or disturb it halfway.

**Design.** `app/rate_limit.py` uses *B* = 30 and *r* = 10. Why not simply "10 per second"? Because people are bursty: five short
messages in two seconds, then nothing for a minute. The bucket permits the burst and still limits the average.

Nothing refills the bucket in the background. It stores how many tokens there were and *when*, and the next visitor works out
the rest: `tokens = min(B, tokens + elapsed × r)`. A million idle users cost nothing, and their buckets expire.

**Why the limit holds.** Claim: *in any period of T seconds, at most B + r·T messages are accepted*. At the start of the period, the
bucket holds at most *B* tokens. At most *r·T* are added during it. Every accepted message removes one, and the number of
tokens never drops below zero. So no more can be removed than were there or were added. ∎

**The proof assumes atomicity.** "Every accepted message removes one" is only true if reading, deciding and writing are one
step. We measured what happens otherwise, with 100 sends at the same moment on the real Redis:

| Implementation | Accepted, in each of 3 runs | The limit |
|---|---|---|
| Read with `HMGET`, decide in Python, write with `HSET` | **100, 100, 100** | 30 |
| The same steps in a Lua script | 30, 30, 30 | 30 |

The first isn't slightly wrong: it doesn't limit at all. All 100 read "30 tokens left" before any of them wrote. And a flood is
precisely the situation in which requests arrive together. *The naive version works in every quiet test and fails in the one case
it was built for.* Redis runs one script at a time, start to finish, so the script turns the three steps into one.

**Whose clock?** The script asks Redis for the time. If each gateway supplied its own, a gateway running a minute ahead would refill
the bucket for free on every visit.

**When Redis is down** the limit is skipped (*failing open*). It exists to protect the service, and shouldn't be the reason that
nobody can chat. For a limit on password guesses you would decide the opposite, and *fail closed*.

**What the sender hears.** A refusal contains the message's `client_msg_id` and `retry_after_ms`. Without the second, a client has to
guess, and clients that guess retry too early. An app should also hold back everything after a refused message, or the
conversation gets out of order.

**What isn't limited.** `PING`, or a busy user would seem offline. And receipts, because dropping the last one would leave a message
unread for good. A malicious client could flood those instead, see exercise 2.

**Cost.** One more trip to Redis per message, well under a millisecond. The crash test used to send 50 messages a second as
one user, more than the limit now allows, so ten users share that rate.

**Evidence.** `tests/test_rate_limit.py` runs the real script with a clock it controls, and checks the claim for two values of *T*.
`python -m scripts.check_features rate` sends 100 messages at once through both gateways.

**Exercises.**
1. The simplest limiter counts messages per calendar second. Construct the arrivals that get twice the limit through within one
   second. Why does the proof above not apply?
2. Limit receipts without ever losing the last one. Hint: what may the *server* do with ten receipts that it may not do with ten
   messages?
3. Redis is itself a shared resource, and one script blocks all others. At how many messages a second does that matter, if a script
   takes 20 microseconds?

**Further reading.** Jonathan Turner, *New Directions in Communications (or Which Way to the Information Age?)* (1986), which introduced
the leaky bucket, a close relative. Berenson et al. (1995), as in chapter 4, on lost updates.

---

## 11. Logging out: a signed token can't be unsigned

**Problem.** A login token is a signed statement: "this is user 7, until 15:00". Any gateway can verify it with the key alone, with no
lookup. That is its beauty and its flaw. When a phone is stolen at 14:10, the statement remains true and correctly signed until
15:00. Until now, "logging out" could only mean that the app forgets its token. A thief's copy doesn't forget.

**Definitions.** *Stateless* verification depends only on the token. *Stateful* verification also consults something that can change. To
*revoke* is to end a permission before it expires by itself. A *bearer token* works for whoever holds it. *Rotation* means that every use
of a token replaces it with a new one.

**The dilemma.** Stateless verification and immediate revocation exclude each other. If a verifier consults nothing that can change, then
its answer can't change either. ∎ So each system chooses where to stand:

| Design | Lookup per request | A stolen token works for |
|---|---|---|
| Stateless only | None | Up to its full lifetime |
| Short tokens, plus a stateful refresh | None, one per refresh | Up to one short lifetime |
| **Session checked every time (ours)** | One | Nothing, after revocation |

We chose the last, for a plain reason: every request already loaded the user from Postgres. Joining the session into that same query
costs next to nothing. A service that verifies millions of tokens a second without touching a database would choose the second.
*The right answer depends on what you were paying anyway.*

**Design.** A login creates a row in `login_sessions`. Two tokens refer to it:

| | Access token | Refresh token |
|---|---|---|
| Sent with | Every request | Only `POST /auth/refresh` |
| Lives for | 1 hour | 30 days, and works **once** |
| Stored on the server | No | Only its hash |

Why two? The access token travels constantly and has many chances to leak, so it is short-lived. The refresh token lasts long, so it travels
rarely.

**Theft reveals itself.** Suppose a thief copies the refresh token. Sooner or later both the thief and the owner's app use it, in some order.
The first gets a new pair, and the second presents a token that has been used. The server can't tell who is who. It knows, however, that *two
parties hold the same secret*, which must never happen. So it ends the session for both, and only the owner can log in again, because only
the owner knows the password.

This depends on noticing a second use even if both arrive at the same instant. "Look whether it's used, then mark it" would be chapter 10's
lost update. It is one statement instead, and Postgres lets a single request win:

```sql
UPDATE refresh_tokens SET used_at = now()
WHERE token_hash = ... AND used_at IS NULL AND expires_at > now() RETURNING session_id
```

**Sockets are different.** A WebSocket checks its token once, when it opens, and then stays open for days. Revoking must therefore *reach* it.
The gateway that handles the logout announces the ended session on a Redis channel that all gateways listen to, and each closes the
sockets it holds. Two gaps remain, and each needs its own answer:

1. *The socket that is just being opened.* The token is checked, then the logout looks for sockets and finds none, and then the socket is
   registered. So the gateway checks the session **again after registering**. Why is that enough? Either the registration came before the
   announcement, and then the announcement finds the socket. Or it came after, and then the second check, which comes later still, sees the
   session already ended. There is no third case. *Register first, then check* is a pattern worth remembering.
2. *The lost announcement.* Redis Pub/Sub promises nothing. So each socket's session is looked up again every five minutes. The
   announcement makes revocation fast, and the recheck makes it certain.

**Cost.** Everyone had to log in again after this change, because older tokens name no session. Rotation has a price as well: if the reply to a
refresh is lost on a bad connection, the app holds a used token, and its next attempt looks like theft. It must log in again. We accept a
false alarm over a missed theft.

**Evidence.** `tests/test_logins.py` contains a test for each gap. On the real servers, ten simultaneous uses of one refresh token give exactly
one success, and then the session ends.

**Exercises.**
1. Remove the second check in `websocket_endpoint`. Which test fails? Draw the timeline.
2. Accept a used refresh token for another 10 seconds, returning the same new pair, to fix the lost reply. What has to be stored, and what does a
   thief gain?
3. "Change password" should end all sessions except the current one. Build it. What about a login that is in progress at that moment?

**Further reading.** RFC 7519 (JSON Web Tokens) and RFC 9700, *Best Current Practice for OAuth 2.0 Security* (2025), on refresh token rotation.
Leslie Lamport, *A New Solution of Dijkstra's Concurrent Programming Problem* (1974), whose bakery algorithm rests on "announce first, then
look".

---

## 12. The WebSocket token: URLs are not private

**Problem.** Browsers can't set headers on a WebSocket, so the token went into the address: `/ws?token=eyJ...`. TLS encrypts that on the way,
which makes it look safe. But an address is *meant* to be written down. Servers and proxies log it, monitoring collects the logs,
browsers keep a history, and people paste it into bug reports. Whoever reads any of these can log in as you.

Our own configuration showed the strain. nginx's error log was nearly switched off, because every error line would have contained a token.
*A secret in the wrong place spreads its costs*: here we had given up error messages to protect it.

**Definitions.** An *ambient* channel is one that records or forwards data as a side effect. The *attack surface* is everything that somebody
who hasn't logged in can reach.

**Design.** The connection opens without any credentials, and the first message must be the login:

```mermaid
sequenceDiagram
    participant D as Device
    participant G as Gateway
    participant R as Redis
    D->>G: connect to /ws
    G-->>D: accepted, nothing promised
    D->>G: AUTH, token and device_id
    G->>G: check the signature and the session
    G->>R: this device is here
    G-->>D: READY
    D->>G: SYNC, my positions
```

**Why it holds.** Claim: *nobody acts on the server before proving who they are*. In `websocket_endpoint`, `log_in` accepts exactly one message,
and only of the type `AUTH`. Every path out of it either returns an identity or closes the connection, and `handle_envelope`, the only code
that acts, comes after. The test for this sends five different first messages and checks that Redis and the outbox stay empty.

**A moved promise.** Accepting used to mean "you are registered, and will miss nothing from here on". A client relied on that when it loaded its
history. Now a connection is accepted *before* it is registered, so the promise needed a new carrier: `READY`. When you change a protocol, list what
each message *guaranteed*, as well as what it contained. Guarantees are easily lost in moves like this.

**What it costs.** Before, a stranger was turned away during the handshake. Now a stranger gets a real connection and a little memory. So the time to
log in is limited to 10 seconds, and the size of any message to 1 MB instead of 16. Moving the secret made one attack surface smaller and
another larger. Security changes usually do, and the second half is the one that gets forgotten.

**One answer for every failure.** Expired, malformed, revoked and absent tokens all give code 4001. The app needs to know only that it must log in. An
attacker would like to know more.

**Cost.** One more round trip before the first message can be sent. Old apps can no longer connect.

**Evidence.** `tests/test_gateway.py`. On the real servers, `python -m scripts.check_features token` connects through nginx, then searches the logs of
nginx and both gateways for the tokens, and times how long a silent stranger is tolerated.

**Exercises.**
1. A *ticket* is an alternative: `POST /ws-ticket` returns a random value that works once, within 10 seconds, and goes into the URL. Why is it harmless
   in a log? What does it need that our solution doesn't?
2. One attacker opens 50,000 connections and stays silent. Calculate how many he can hold at a time, and add a limit per IP address in nginx. Who else
   does that hit?
3. Signed photo URLs (chapter 2) also carry a permission in the address. Why is that acceptable there?

**Further reading.** RFC 6750 (2012), section 5.3, on bearer tokens in URLs, and RFC 6455 (2011), section 10, on the security of WebSockets.

## 13. Guessing passwords: count first, then check

**Problem.** Anybody could try passwords at `/auth/login` without end. The usual remedy is a counter of failures and a lock after
the fifth. Written the obvious way, it reads: check the password, and if it is wrong, add one. But checking takes about 0.2
seconds, on purpose. A hundred guesses sent together all begin before the first failure is counted, and all are checked.

**Definitions.** *Brute force* tries many passwords on one account. *Password spraying* tries one common password on many accounts, so that no single
account sees many failures. To *reserve* is to pay before using, and to be paid back if it turns out not to be owed.

**Design.** `app/login_limit.py` keeps two counters in Redis, since there are two attacks:

| Counter | Stops | Doesn't stop |
|---|---|---|
| Per username | Brute force, from however many addresses | Spraying |
| Per address | Spraying from one place | An attacker with many addresses |

Every attempt is counted **before** its password is looked at. If the password is right, the attempt is given back.

**Why it holds.** Claim: *within one lock period, at most five wrong passwords are checked per account*. A password is only checked after a script
has found the counter below five and raised it. Redis runs scripts one at a time, so at most five can pass before the counter reaches
five. Only a right password lowers it. ∎ On the real servers, 40 guesses at the same moment gave 5 answers "wrong" and 35 "try later".

**Two ways around it, both closed.**
- *Your own account.* If a successful login cleared the address, an attacker could guess four times, log in to an account of their own, and
  repeat. So success clears the *account*, and gives the *address* only its one attempt back.
- *A made-up address.* The gateway sees every request coming from nginx, so the real address arrives in the header `X-Real-IP`. Anybody can send
  that header. nginx therefore overwrites it, and the gateway believes it only if the request really came from nginx. *A header is a claim. What matters is who
  makes it.*

**What the answers reveal.** Unknown names are counted and refused like known ones. They also take equally long: previously no password was checked for
them, so the answer came sooner, and a stopwatch could tell which accounts exist.

**When Redis is down**, nobody can log in. Chapter 10 chose the opposite for messages. The question is what the limit protects: there the service from
overload, here an account from its enemy.

**Cost.** The lock is itself a weapon: five wrong guesses keep Alice out for five minutes, and that can be repeated. She stays logged in on her devices,
though, as refreshing a token needs no password. And a school or an office often shares one address, so five people who mistype lock out everybody there.
Real services therefore allow far more failures per address than per account, or ask for a puzzle instead of refusing.

**Evidence.** `tests/test_login_limit.py`, and `python -m scripts.check_features password`.

**Exercises.**
1. Lower the counter only when the request *ends*, whatever the result. Which guarantee breaks?
2. The two limits have the same value. Choose better ones, and state how many accounts an attacker with 1,000 addresses can then try per day.
3. Design a lock that Alice's enemy can't use against her. Hint: what does her phone have that he hasn't?

**Further reading.** NIST SP 800-63B, on limiting guesses. Bonneau, *The Science of Guessing* (2012).

---

## Looking back: five ideas that kept returning

| Idea | Where it appeared |
|---|---|
| Between looking and acting, the world moves | Two admins leaving (4), reactions (7), receipts (8), blocking (9), rate limits (10), refresh tokens (11), wrong passwords (13) |
| Merge results, don't replay steps | Edits (6), reactions (7), watermarks (8) |
| Whose clock? | Catching up (5), edits (6), receipts (8), blocking (9), rate limits (10) |
| Announce first, then look | Reconnecting and `READY` (12), logging out (11), the overlap in catching up (5) |
| Store a reference, and look up the truth late | The log (5), deletions (6), replies (7), sessions (11) |

The first row lists seven features with one bug. In each, the cure was the same: *make looking and acting a single step*. What differs is only who
provides the step, whether a row lock, a primary key, a write timestamp, a Lua script or a conditional `UPDATE`. If you remember one thing from this
document, let it be the question: **"what if something happens between these two lines?"**

---
