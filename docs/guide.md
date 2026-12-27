# Distributed systems, demonstrated by a chat app

Sending "hi" to a friend looks like one step. Here it crosses four processes and four data stores,
and any of them can fail halfway. This guide follows that message and stops at each place where
something can go wrong.

**How to study it.** Read a section, open the file it names, then run its test. Do the
[labs](#11-labs) once the whole path makes sense. Try each "Check yourself" question before
opening the answer.

1. [The system](#1-the-system)
2. [One message, start to finish](#2-one-message-start-to-finish)
3. [Saving and sending: the outbox](#3-saving-and-sending-the-outbox)
4. [Doing things twice safely: idempotency](#4-doing-things-twice-safely-idempotency)
5. [Kafka: order, offsets and delivery](#5-kafka-order-offsets-and-delivery)
6. [Finding the right socket](#6-finding-the-right-socket)
7. [Who is online? Detecting failure](#7-who-is-online-detecting-failure)
8. [Cassandra: designing for the read](#8-cassandra-designing-for-the-read)
9. [Async code and shared resources](#9-async-code-and-shared-resources)
10. [Trust boundaries](#10-trust-boundaries)
11. [Labs](#11-labs)
12. [What happens when each part fails](#12-what-happens-when-each-part-fails)
13. [What is still missing](#13-what-is-still-missing)
14. [Glossary](#14-glossary)

---

## 1. The system

```mermaid
flowchart LR
    Alice([Alice]) <-->|WebSocket| GA[Gateway A]
    Bob([Bob]) <-->|WebSocket| GB[Gateway B]
    GA -->|1 commit| PG[(Postgres)]
    PG -->|2 read outbox| Relay[Outbox relay]
    Relay -->|3 store| C[(Cassandra)]
    Relay -->|4 publish| K[[Kafka]]
    K -->|5| Fan[Fan-out consumer]
    K -->|5| Push[Push consumer]
    Fan -->|6 route| R[(Redis)]
    R -->|7| GB
    Push -->|if offline| Phone([FCM or APNs])
```

Each store does the job it's good at:

| Store | Holds | Why this one |
|---|---|---|
| Postgres | Users, chats, members, the outbox | Transactions and unique constraints |
| Cassandra | Message history | Spreads huge write volumes over many machines |
| Kafka | "A message was sent" events | Keeps events until each consumer has handled them |
| Redis | Who is connected where | Very fast, and keys can expire by themselves |
| MinIO | Photos and files | Users upload directly, so files never pass through the API |

Gateways are the only **stateful** processes, because an open socket can't be moved. Everything
else can be restarted freely, since its state lives in a store.

## 2. One message, start to finish

```mermaid
sequenceDiagram
    participant A as Alice
    participant G as Gateway A
    participant P as Postgres
    participant R as Outbox relay
    participant C as Cassandra
    participant K as Kafka
    participant F as Fan-out consumer
    participant B as Bob, via Redis and Gateway B
    A->>G: MESSAGE (client_msg_id)
    G->>P: check membership, commit outbox row
    G-->>A: ACK (msg_id)
    R->>P: read unpublished rows
    R->>C: insert message
    R->>K: publish event
    K-->>R: confirmed
    R->>P: mark published
    K->>F: event
    F->>C: read message
    F->>B: MESSAGE
    B-->>A: RECEIPT becomes STATUS_UPDATE
```

The **ACK is a promise**: "this is stored, and you can forget about it". So it's sent after the
commit and never before. If Alice gets no ACK, she sends the message again.

The Kafka event carries only ids. Consumers read the text from Cassandra, so the relay has to
write there *before* it publishes.

| Step | Code |
|---|---|
| Receive and check | `handle_envelope` in `app/websocket.py` |
| Commit | `enqueue_message` in `app/outbox.py` |
| Store and publish | `relay_batch` in `app/outbox.py` |
| Consume | `app/kafka_consumer.py`, `app/kafka_fanout_consumer.py` |
| Route to a socket | `send_to_user` in `app/connection_manager.py` |

**See it run:** `test_a_message_from_alice_to_bob` in `tests/test_delivery.py`

## 3. Saving and sending: the outbox

**The problem.** The obvious code saves the message, then publishes it:

```python
insert_message(...)      # Cassandra
                         # <- the process crashes here
publish_event(...)       # Kafka
```

The message is now saved, but Bob is never told. Swapping the lines only changes the failure: Bob
hears about a message that doesn't exist. This is the **dual-write problem**: two systems with no
shared transaction can always end up disagreeing.

**The solution.** Write to *one* system, atomically, and derive the rest from it. The gateway
commits a row to `outbox_events`. A separate process, the relay, keeps working on that row until
everything has been done:

```
unpublished row -> Cassandra -> Kafka -> mark published
```

A crash at any point leaves the row unpublished, so the relay starts it again. Failure now means
*late*, not *lost*.

**The cost.** Some steps will run twice, which is what section 4 is about. There is also a small
delay, since the relay polls every 0.1 seconds.

**Two relays?** `with_for_update()` locks the rows, so a second relay waits instead of sending the
same messages out of order. A spare relay is therefore safe, but it doesn't add speed.

**See it run:** `python -m app.transactional_outbox` simulates both approaches with a broker that
drops 15% of messages. The naive version loses dozens out of 200; the outbox version loses none.
The real one is tested in `tests/test_outbox.py`.

<details><summary><b>Check yourself:</b> why not mark the row published first, then publish?</summary>

A crash between the two would leave a row that looks finished but was never sent. Always do the
work first and record it second. Then the worst case is a repeat, not a loss.
</details>

## 4. Doing things twice safely: idempotency

When a request times out, you can't tell whether it was lost or only its reply was. The safe
choice is to repeat it, so every step must be **idempotent**: doing it twice has the same result
as doing it once.

| What repeats | What makes it safe | Where |
|---|---|---|
| Alice resends after a lost ACK | Unique constraint on `(sender_id, client_msg_id)` | `app/models.py` |
| The relay repeats an insert | Same primary key, so it's the same row | `app/cassandra_db.py` |
| The relay publishes an event twice | Consumers remember finished ids in Redis | `app/kafka_consumer.py` |
| The Kafka client retries internally | `enable.idempotence` | `app/kafka_producer.py` |

**Let the database decide.** Checking "does it exist?" and then inserting is a race: two requests
can both see "no". A unique constraint can't be raced, so the code catches `IntegrityError`.
Registering a username works the same way.

**A subtle one: last write wins.** Suppose the relay inserts a message with status `SENT`, Bob
reads it (`READ`), and then the relay crashes and repeats its insert. Would that reset the status
to `SENT`? Cassandra keeps whichever write has the newest *timestamp*, not the one that arrived
last. The insert is therefore stamped with the time the message was sent, so a repeat always loses
to the receipt.

**See it run:** `test_repeated_insert_does_not_undo_a_read_receipt` and
`test_racing_retries_are_settled_by_the_unique_constraint`

<details><summary><b>Check yourself:</b> can Bob still see a duplicate?</summary>

Yes. If the consumer crashes after sending to Bob but before recording the id, it sends again.
Closing that gap would take a transaction covering both Redis and Bob's phone, which doesn't exist.
So the last step is Bob's app, which should ignore a `message_id` it already has. "Exactly once" in
practice means at-least-once delivery plus a receiver that removes duplicates.
</details>

## 5. Kafka: order, offsets and delivery

**Kafka is a log, not a queue.** Reading doesn't remove anything. Each consumer *group* keeps its
own bookmark, the **offset**. That is why the fan-out and push consumers both see every message:
they are different groups.

**Order only exists inside a partition.** The producer uses `chat_id` as the key, and equal keys go
to the same partition. Each chat stays in order while different chats are handled in parallel.

**When to move the bookmark** decides what a crash does:

| Commit the offset | After a crash | Called |
|---|---|---|
| Before the work | The message is skipped | At most once |
| After the work | The message is repeated | At least once |

By default, Kafka commits on a timer, which can do either. This project turns that off and commits
after the work.

**Two kinds of failure need opposite answers:**

- *Temporary*, such as Cassandra being down: retry with growing pauses (1, 2, 4, 8 seconds). After
  five attempts the consumer stops without committing, so a restart resumes at that message.
- *Permanent*, such as broken JSON: log it and move on. Retrying a **poison message** would block
  everything behind it forever.

**Say goodbye when you can.** Kafka gives each partition to one consumer. If that consumer vanishes,
Kafka waits 45 seconds before giving its partitions to another, because it can't tell a crash from a
slow network. A planned restart doesn't need that wait: `run_consumer` catches the shutdown signal
and leaves the group. Here that cut the pause on restart from 44 seconds to 4.

**`produce()` doesn't send.** It adds to a queue in memory. Only the delivery callback, which runs
during `flush()`, says whether Kafka really has the message. `acks=all` means every in-sync replica
has it.

**Types don't survive the trip.** Kafka carries bytes, and JSON has no UUID or datetime.
`parse_event` restores the types in one place, at the edge.

**See it run:** `test_failed_event_is_retried_and_its_offset_is_not_committed`

<details><summary><b>Check yourself:</b> there are 3 partitions. What does a 4th fan-out consumer do?</summary>

Nothing, until another one stops. Within a group, each partition belongs to one consumer, so the
partition count limits how far you can scale.
</details>

## 6. Finding the right socket

Bob's socket is an object in the memory of one process. No other process can use it, not even on
the same machine. So we need to know *which* gateway has it, and a way to ask that gateway.

```mermaid
flowchart LR
    S[send_to_user Bob] --> Q{Is the socket<br/>in this process?}
    Q -->|yes| W[Write to it]
    Q -->|no| L[Look up conn:bob:phone<br/>= gateway-b]
    L --> P[Publish on<br/>gateway-channel:gateway-b]
    P --> G[Gateway B writes<br/>to the socket]
```

| Redis key | Meaning |
|---|---|
| `conn:{user}:{device}` | Which gateway has this socket. Expires after 60 seconds |
| `devices:{user}` | The devices to look up |
| `last_seen:{user}` | When they last disconnected |

**Redis Pub/Sub has no memory.** If nobody is listening at that moment, the message is gone. That
is acceptable here because the message is already in Cassandra, and Bob's app can load the history
when it reconnects. Use a durable log (Kafka) for what must not be lost, and Pub/Sub for what only
matters now. Typing notices use Pub/Sub alone.

**Who decides where Bob connects?** A load balancer. `nginx/nginx.conf` sends each new connection to
the gateway with the fewest open ones (`least_conn`). Taking turns works for short requests, but
sockets last for hours: after a restart, one gateway would stay nearly empty. Nginx doesn't need to
know who Bob is, because Redis records where he ended up.

**Reconnects race with cleanup.** Bob's phone switches networks and opens a new socket before the
server notices that the old one died. If the old connection's cleanup then deletes `conn:bob:phone`,
Bob vanishes while connected. So `disconnect` first checks that the socket is still the current one.

**Register, then accept.** Bob's gateway dies and he reconnects to another. His app loads the history,
then trusts the socket for everything newer. So the new gateway must be in Redis *before* it accepts
the socket. The other way round, a message can be routed to the dead gateway just after Bob read the
history, and he never finds out that he missed it.

**See it run:** `test_reconnecting_replaces_the_old_socket` and
`test_socket_is_registered_before_it_is_accepted` in `tests/test_gateway.py`

### One post, 50,000 readers

A **channel** has one owner who posts, and any number of subscribers. Fan-out as described above does
a few Redis calls per person. For 50,000 people that takes long enough to hold up every chat behind
it. This is **head-of-line blocking**: short jobs stuck behind a long one.

```mermaid
flowchart LR
    K[[message-events]] --> F[Fan-out consumer]
    F -->|ordinary chat: deliver now| GW[gateway-channel lane]
    F -->|channel post: 50 small jobs| B[[channel-batches]]
    B --> W[Channel worker]
    W -->|1,000 people at a time| BL[gateway-bulk lane]
    GW --> G[Gateway]
    BL -->|50 sockets, then a pause| G
```

The post passes three places where it could block others, and each has its own fix:

| Place | Fix | Code |
|---|---|---|
| Fan-out consumer | Doesn't deliver. It cuts the post into **ranges of user ids** and moves on | `split_post` in `app/channel_fanout.py` |
| Redis channel | A second lane, so chats never queue behind batches. Separating work so one kind can't sink another is a **bulkhead** | `start_pubsub_listener` in `app/connection_manager.py` |
| Gateway event loop | Writes to 50 sockets, then lets other work run. One stuck phone can't hold a chunk for more than a second | `_on_bulk_payload` |

Batches also make failure cheap: a crashed worker repeats at most 1,000 deliveries, not 50,000. And
`send_to_many` asks Redis about 1,000 people in three trips instead of thousands.

**Little else had to change.** A channel is a chat whose only member is its owner. So "only the owner
may post", the outbox, history and duplicate checks all work as they did. Subscribers live in their
own table, because the chat code loads all members of a chat at once.

Subscribers who are offline get a push notification from the same jobs. Their read receipts are refused:
telling the owner about 50,000 readers one by one would cost more than the post itself.

**See it run:** `tests/test_channels.py`. Results for 50,000 are in the
[README](../README.md#one-post-to-50000-subscribers).

<details><summary><b>Check yourself:</b> why is a job a range of ids and not a list of 1,000 ids?</summary>

A range is two numbers, so the job stays small. The worker also reads who is subscribed at that
moment, so someone who has just left gets nothing. And finding the range edges is one query that
returns 50 numbers instead of 50,000.
</details>

## 7. Who is online? Detecting failure

A process that crashes can't announce it. From outside, *crashed*, *slow* and *unreachable* look
the same: silence. So never rely on a goodbye. Make "alive" something that must be **renewed**:

- Each connection owns a `conn:` key that expires after 60 seconds.
- The client sends `PING`, and each one renews the key.
- If the gateway dies, the pings stop and the key disappears by itself.

The original code counted `devices:{user}`, which never expires. After a gateway crash, its users
looked online forever, so the push consumer never notified them. Now `is_online` trusts only the
keys that expire.

**The trade-off.** A short timeout notices crashes quickly but drops people on slow networks. A long
one is forgiving, but shows people online after they've gone.

**See it run:** `test_device_on_a_crashed_gateway_is_offline`

<details><summary><b>Check yourself:</b> why does the heartbeat use SET and not EXPIRE?</summary>

`EXPIRE` does nothing if the key is already gone. A client that was late once would then stay
"offline" for the rest of its connection. `SET` with an expiry works either way.
</details>

## 8. Cassandra: designing for the read

In Postgres you design the data, then write queries. In Cassandra you start from the query. Ours is
"the latest messages in this chat":

```sql
PRIMARY KEY ((chat_id), sent_at, message_id)
WITH CLUSTERING ORDER BY (sent_at DESC, message_id DESC)
```

- `chat_id` is the **partition key**. It decides which machine holds the data, so one chat is read
  from one place.
- `sent_at, message_id` are **clustering columns**. Rows are stored in this order, so "latest 50"
  is one short read with no sorting.

Consequences you can see in the code:

- **Updating a row needs its whole key.** That's why a receipt carries `sent_at` as well as
  `msg_id`.
- **`UPDATE` creates missing rows.** Cassandra doesn't look before it writes, so a receipt for an
  unknown message would create a ghost row. `handle_receipt` reads first.
- **Ids carry time.** Message ids are TimeUUIDs, so two messages in the same millisecond still have
  an order. A random `uuid4` would shuffle them.

**See it run:** `test_ids_sort_by_time`. `tests/fakes.py` is a tiny model of these rules, and is
worth reading.

<details><summary><b>Check yourself:</b> what goes wrong if one chat gets millions of messages?</summary>

Its partition keeps growing on one set of machines and becomes slow. The usual fix is to add a time
bucket to the partition key, such as `((chat_id, month), ...)`. Reading older history then means
moving through the buckets.
</details>

## 9. Async code and shared resources

One gateway serves thousands of sockets from a single thread. That works only while nobody holds
the thread:

- **A blocking call freezes everyone.** A 50 ms database query inside an `async` function stops
  every other user on that gateway for 50 ms. Blocking calls therefore run through
  `asyncio.to_thread`.
- **A missing `await` does nothing.** Calling an async function only creates a coroutine. Several of
  the original bugs were this one, and they failed silently.
- **Don't hold pooled resources while idle.** The original gateway kept one database session per
  socket. SQLAlchemy's pool allows 15 connections by default, so the 16th user would have hung.
  Sessions are now opened per operation.
- **When a pool is empty, wait.** The Redis client raised an error instead. With 50,000 users, a rush
  dropped sockets, and cleaning them up needed Redis too, which dropped more: a **cascading failure**
  with 65,000 errors. `BlockingConnectionPool` makes callers wait for their turn.
- **Two pools can deadlock.** A request needs a thread *and* a database connection. When 150 users
  reconnected at once, 15 requests held every connection and waited for a thread, while every thread
  waited for a connection. Nothing moved for 30 seconds. `get_db` now lets only 15 requests start,
  and the rest wait while holding nothing.
- **An async client belongs to one event loop.** `asyncio.run` creates a new loop each time, so
  calling it per message broke the Redis client. Each consumer now runs one loop for its whole life.

**Starting twice at once.** Both gateways create the database tables. "Create if missing" is a check
followed by an action, so two processes can both see "missing", and one then crashes. `init_db` takes
a Postgres advisory lock first, so they go one at a time.

**Waiting for dependencies.** Services start in any order. Connecting while Python *imports* the
module turns "Postgres is still starting" into a crash. Setup now runs in the app's `lifespan`, with
retries (`app/main.py`).

## 10. Trust boundaries

Anything from outside is a claim, not a fact.

- **Authentication is not authorisation.** A valid token proves who you are, not that you belong to
  chat 7. Every chat action checks membership.
- **Fail closed.** If a check fails or can't run, refuse. The original gateway noticed a bad token
  and carried on.
- **No default secrets.** The app won't start without `SECRET_KEY`. A default in a public repository
  would let anyone sign a token as any user.
- **Validate at the edge.** Pydantic models in `app/schemas.py` describe every message a client may
  send, so the code behind them can rely on the types.
- **Signed links.** For uploads, the API signs a link and the user talks to storage directly.
  `app/hmac_presigned_url.py` shows how it works: the signature covers the method, path and expiry,
  so changing any of them breaks it. The key id allows keys to be replaced gradually.
- **End-to-end encryption** (`app/encryption.py`) shows the building blocks: the server stores only
  public keys. The chat flow doesn't use it yet, so today the server can read messages.

**See it run:** `tests/test_api.py` and `tests/test_edges.py`

## 11. Labs

Labs 1 and 2 need no servers. For the rest, start the real system as described in the
[README](../README.md#run-the-real-system). In each lab, **write down your prediction first**.

### Lab 1: lose messages on purpose
Run `python -m app.transactional_outbox` a few times. Then change `drop_rate` in `run_demo` to
`0.5`.
**Observe:** the naive losses grow, and the outbox still delivers all 200. What does it pay instead?

### Lab 2: break a guarantee
Each of these edits undoes one safety property. Make one, run `python -m pytest`, read which test
fails, then undo it.

| Edit | Property lost |
|---|---|
| In `is_online`, return `len(devices) > 0` | Crash detection |
| In `insert_message`, use the current time for `write_timestamp` | Safe repeats |
| In `process_message`, remove the `exists` check | Duplicate removal |
| In `disconnect`, remove the first `if` | Safe reconnects |

### Lab 3: kill the relay
Run `docker compose stop relay`, then `python -m scripts.demo`.
**Expect:** Alice still gets her ACK, but the demo times out waiting for Bob. Look at the waiting row:
```powershell
docker compose exec postgres psql -U postgres -d whatsapp_clone -c "select id, content, published_at from outbox_events"
```
Run `docker compose start relay` and then the query again.

**Then kill it properly.** `python -m scripts.crash_test` crashes the relay at each step in turn.
Before you run it, predict for each crash point: how many Kafka events will 20 messages cause?
`scripts/crashing_relay.py` shows how to make a process die at an exact line.

### Lab 4: take Kafka away
Run `docker compose stop kafka`, then the demo, then `docker compose start kafka`.
**Expect:** the relay reports failures with growing pauses, then catches up without help.

### Lab 5: two gateways
Run `python -m scripts.check_two_gateways`. It puts Alice on gateway A and Bob on gateway B, sends
one message, and finds it in Redis, Kafka and Cassandra. Read the script next to
[section 2](#2-one-message-start-to-finish): each check is one arrow in the diagram.

Watch the routing with `docker compose exec redis redis-cli psubscribe "gateway-channel:*"`.
**Then:** in `docker-compose.yml`, give both gateways the same `GATEWAY_ID`, run
`docker compose up -d`, and repeat. What breaks, and why?

### Lab 6: crash a gateway
Start the demo and, while it's connected, run `docker compose kill gateway-a gateway-b`. `kill`
gives them no chance to clean up. Then run `docker compose exec redis redis-cli keys "*"` now and
again a minute later.
**Expect:** `conn:` keys disappear and `devices:` keys stay. Bring the gateways back with
`docker compose up -d`.

### Lab 7: watch consumer lag
Run `docker compose stop fanout`, run the demo a few times, then:
```powershell
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:29092 --describe --group fan-out-consumer-group
```
**Expect:** `LAG` is the number of unread events. It returns to 0 after `docker compose start fanout`.

### Lab 8: find the bottleneck
Run `python -m scripts.load_test --rates 200 400`, with `docker stats` open in another terminal.
Then add two more fan-out consumers and repeat:
```powershell
docker compose up -d --no-deps --scale fanout=3 fanout
```
**Expect:** more messages per second, but not three times as many. Which container is busy now? Why
would a fourth consumer change nothing? ([section 5](#5-kafka-order-offsets-and-delivery))
Our numbers are in the [README](../README.md#messages-per-second-and-delivery-time).

Notice that the test sends at a fixed rate even when replies are slow. A test that waits for each
reply before sending the next message slows down together with the system, and so hides the problem.

### Lab 9: lose a gateway under load
Run `python -m scripts.failover_test`. Then remove one client duty at a time from
`ReconnectingClient` in `scripts/failover_test.py`, and predict the result before each run:

| Remove | What to look for |
|---|---|
| The `_catch_up` call in `_reconnect` | *Lost* is no longer 0 |
| The loop that resends `unacked` | Messages that were never accepted, so the script fails |
| The random wait | Everyone returns at once. Does it matter with 150 users? With 100,000? |

**A trap we fell into.** After a failure, nginx tries a gateway with one request, and only sends more
when that request finishes. If it's a WebSocket, that takes hours, so a healthy gateway sat empty.
Health checks designed for short requests can misjudge long connections.

### Lab 10: one post, many readers
Run the channel test at a size that is comfortable for your computer, then the same post as a group:
```powershell
docker compose run --rm tools python -m scripts.channel_test --subscribers 5000 --posts 2
docker compose run --rm tools python -m scripts.channel_test --subscribers 5000 --posts 2 --as-group
```
**Expect:** both reach everyone, but look at the other chats.
**Then:** set `BULK_CHUNK` to `100_000` in `app/connection_manager.py` and run
`python -m pytest tests/test_channels.py`. Which test objects, and why? Undo it afterwards.

## 12. What happens when each part fails

| Down | Sending | Receiving live | Data lost? |
|---|---|---|---|
| Postgres | Fails, with no ACK | New chat actions fail | No, clients retry |
| Outbox relay | Works | Paused | No, rows wait |
| Cassandra | Works | Paused; history unavailable | No, rows wait |
| Kafka | Works | Paused | No, rows wait |
| Fan-out consumer | Works | Paused; up to 45 seconds more after a crash | No, offsets wait |
| Channel worker | Works | Channel posts paused, chats normal | No, offsets wait |
| Redis | Sockets can't connect | Stops | Live notices only |
| One gateway | Its users reconnect | Its users reconnect | No |

Notice how much still works in the middle rows. Queues between the parts turn an outage into a
delay.

**In CAP terms:** when parts of a system can't reach each other, it must give up either consistency
or availability. Membership and accounts stay consistent (Postgres). Message history may briefly be
behind (Cassandra), and presence is only ever a good guess (Redis).

## 13. What is still missing

Good next exercises, roughly easiest first:

1. **Catching up after being offline.** History has a `limit` but no way to page back. Add a
   `before` cursor based on `sent_at`.
2. **Group receipts.** One `status` per message can't say who has read it. What should the key be?
3. **Dead letters.** Malformed events are only logged. Send them to a second topic.
4. **Observability.** `print` isn't enough. Measure the outbox's oldest unpublished row and the
   consumer lag, and pass one id through every step.
5. **Tokens in URLs.** The WebSocket token is in the query string, where logs can record it. Send it
   as the first message instead.
6. **Schema changes.** `create_all` adds tables but never alters them. Use Alembic.
7. **Atomic cleanup.** `disconnect` reads a Redis key and then deletes it. Make that one step with a
   Lua script.
8. **Big groups.** Channels are split into batches, but groups aren't. Could a group with 10,000
   members use the same worker? What would happen to the order of messages?
9. **Real end-to-end encryption.** Connect `app/encryption.py` to the message flow. What can the push
   notification say then?
10. **More than one node.** Everything runs with a replication factor of 1. Try three Kafka brokers
    and stop one.
11. **Garbage collector pauses.** A gateway with 25,000 sockets sometimes freezes for 2 seconds. Run
    four gateways instead of two and measure again.
12. **A missing index.** Every message looks up `chat_members` by `chat_id`, which has no index.
    Measure the query with 100,000 rows, add the index, and measure again.

## 14. Glossary

| Term | Meaning here |
|---|---|
| ACK | The gateway's promise that a message is stored |
| At least once | Never lost, sometimes repeated |
| Backoff | Waiting longer after each failure |
| Bulkhead | Keeping kinds of work apart, so that one can't hold up another |
| Cascading failure | One failure that causes the next |
| Consumer group | Consumers that share the work and one set of offsets |
| Dual write | Updating two systems without a shared transaction |
| Fan-out | Turning one message into one delivery per recipient |
| Fencing check | Confirming you still own something before cleaning it up |
| Head-of-line blocking | Short jobs waiting behind a long one |
| Heartbeat | A regular "still here" signal |
| Idempotent | Safe to repeat |
| Last write wins | Conflicts are settled by the newest timestamp |
| Offset | A consumer group's position in a Kafka partition |
| Outbox | A table of work that is promised but not finished |
| Partition | A slice of data kept together, and in order |
| Poison message | One that fails however often you retry |
| TTL | How long a key lives before it expires |
| Upsert | A write that creates the row if it's missing |
