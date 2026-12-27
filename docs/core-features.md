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
- New members don't see messages from before they joined.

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
