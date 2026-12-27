# WhatsApp clone: a distributed systems practice project

A chat backend small enough to read in an afternoon, built from the parts a large one uses:
several WebSocket gateways, Postgres, Cassandra, Kafka, Redis and object storage.

It is for learning, not production. [What it leaves out](docs/guide.md#13-what-is-still-missing)
is part of the lesson.

| Read this | For |
|---|---|
| [docs/guide.md](docs/guide.md) | The course: concepts, the code behind each, and labs that break things on purpose |
| [FEATURES.md](FEATURES.md) | Every feature, and the concept behind it |
| [docs/core-features.md](docs/core-features.md) | The second course: what it takes to build each feature well |
| [docs/observability.md](docs/observability.md) | The third course: metrics, traces, logs and alerts, and what they cost |
| [docs/web-client.md](docs/web-client.md) | The web client: what a browser must do so that the guarantees reach the user |
| [docs/review.md](docs/review.md) | The review before merging: method, findings, and what remains open |
| [app/bugs.md](app/bugs.md) | Every bug this project had, by layer, with the concept it teaches |
| [tests/](tests) | Each concept as a small runnable example |

## Setup

You need **Python 3.11** (the Cassandra driver doesn't import on 3.12 or later) and Docker.
Commands are for PowerShell.

```powershell
py -3.11 -m venv .venv
.venv\Scripts\Activate.ps1
pip install -r requirements-dev.txt
```

## Try it without Docker

```powershell
python -m app.transactional_outbox   # watch the naive approach lose messages
python -m pytest                     # the whole system, with the servers faked
```

## Run the real system

Create a `.env` file once. Compose reads it, and git ignores it:

```powershell
"SECRET_KEY=$(python -c 'import secrets; print(secrets.token_hex(32))')" | Set-Content .env
```

Then start everything. The first run takes a few minutes to download and build:

```powershell
docker compose up -d --build --wait
```

| Container | What it is | Port on this computer |
|---|---|---|
| `nginx` | The front door: serves the web client, and sends each user to the gateway with fewer connections | [8000](http://localhost:8000) |
| `gateway-a`, `gateway-b` | The same API and WebSocket gateway, twice | 8001, 8002 |
| `relay` | Outbox relay | |
| `fanout` | Fan-out consumer | |
| `channel-fanout` | Delivers channel posts in batches | |
| `offline-push` | Notifies people who aren't connected. Here it only logs what it would send | |
| `monitor` | Measures the outbox and the consumers' lag from outside | |
| `prometheus` | Collects metrics and evaluates the alerts | [9090](http://localhost:9090/alerts) |
| `grafana` | The dashboard | [3000](http://localhost:3000) |
| `jaeger` | Traces: the path of each message | [16686](http://localhost:16686) |
| `postgres`, `redis`, `cassandra`, `kafka` | The stores | 5432, 6379, 9042, 29092 |
| `minio` | Photo storage | 9000 |

Watch two users talk, then follow one message across both gateways and into every store:

```powershell
python -m scripts.demo
python -m scripts.check_two_gateways
python -m scripts.check_features     # every feature in FEATURES.md, on the real servers
```

**Open <http://localhost:8000>** and register. For a second person, use a private window.

The REST API is documented at <http://localhost:8000/docs>. `docker compose logs -f relay fanout`
shows the workers, and `docker compose down` stops everything and deletes its data.

**After editing code in `app/`**, run `docker compose up -d --build` again: containers run a copy.

**Photo uploads** use Chainguard's build of MinIO, because MinIO no longer publishes images itself. If it
ever disappears too, everything except uploads still works.

### Or run the processes yourself

This is handier while you change code. Start only the stores:

```powershell
docker compose up -d --wait postgres redis cassandra kafka minio
$env:SECRET_KEY = python -c "import secrets; print(secrets.token_hex(32))"
$env:SECRET_KEY                      # copy this: every API process needs the same key
```

Then start each process in its own terminal, with `.venv` activated:

| Process | Command | Needs |
|---|---|---|
| API and WebSocket gateway | `uvicorn app.main:app` | `SECRET_KEY` |
| Outbox relay | `python -m app.outbox` | |
| Fan-out consumer | `python -m app.kafka_fanout_consumer` | |
| Channel fan-out worker | `python -m app.channel_fanout` | |
| Offline push consumer (optional) | `python -m app.offline_push_consumer` | Firebase or Apple credentials |

The consumers may print `UNKNOWN_TOPIC_OR_PART` until the first message is sent.

## Results

Measured on 27 December 2026 with every container on one desktop (Ryzen 5 5600X, 8 GB for Docker).
They show the system before the twelve features in [FEATURES.md](FEATURES.md), except where noted.
[What the features cost](#what-the-features-cost) has the numbers since then.
Compare the numbers with each other, not with a real deployment. Each table comes from a script you
can run yourself while the system is up. Your numbers will differ, and repeats vary, most of all in
the slowest few percent.

### Crashing the outbox relay

`python -m scripts.crash_test` kills the relay with no chance to clean up. An accepted message is
one the sender got an ACK for. Measured again with all features, on 28 December.

| The relay dies | Accepted | In Cassandra | Kafka events | Received | Shown twice | Lost |
|---|---|---|---|---|---|---|
| Before writing to Cassandra | 20 | 20 | 20 | 20 | 0 | **0** |
| Between Cassandra and Kafka | 20 | 20 | 20 | 20 | 0 | **0** |
| After Kafka, before recording it | 20 | 20 | 40 | 20 | 0 | **0** |
| At 5 random moments, while 10 people send 50 messages a second | 993 | 993 | 993 | 993 | 0 | **0** |

In the third row the relay forgot that it had published, so it published all 20 again. The consumer
recognised the repeats and dropped them. The random kills never hit that short gap, which is why the
first three rows crash at exact points.

### Messages per second and delivery time

`python -m scripts.load_test` connects 300 users through nginx. Half of them send, at a fixed total
rate for 10 seconds, whether or not the system keeps up. ACK is how long the sender waits to know
the message is safe. Delivery is from sending to the friend's socket. The users connect in turn, so nginx puts
the two friends on different gateways and every message has to cross. No accepted message was lost in any run.

| Fan-out consumers | Sent per second | Delivered per second | ACK, median | Delivery, median | Delivery, 95% | Delivery, 99% |
|---|---|---|---|---|---|---|
| 1 | 25 | 25 | 6 ms | 108 ms | 146 ms | 162 ms |
| 1 | 50 | 49 | 6 ms | 104 ms | 152 ms | 162 ms |
| 1 | 100 | 99 | 7 ms | 119 ms | 175 ms | 193 ms |
| 1 | 200 | 197 | 8 ms | 165 ms | 500 ms | 706 ms |
| 1 | 300 | **272** | 9 ms | 660 ms | 1060 ms | 1128 ms |
| 1 | 400 | **250** | 802 ms | 3825 ms | 6172 ms | 8043 ms |
| 3 | 200 | 197 | 10 ms | 145 ms | 191 ms | 203 ms |
| 3 | 400 | **336** | 902 ms | 1059 ms | 1831 ms | 3483 ms |
| 3 | 600 | **336** | 3959 ms | 4107 ms | 7474 ms | 9081 ms |

- **At light load, about 0.1 seconds is mostly waiting.** The relay looks for work every 0.1 seconds,
  and an idle consumer every 0.05.
- **One fan-out consumer handles about 250 to 270 messages a second.** Beyond that a queue grows, so
  delivery time depends on how long the overload lasts. At 300 a second the ACK was still fast: the
  outbox hides the queue from the sender.
- **Three consumers move the bottleneck.** They reached 336 a second, and then the gateways became
  the limit: each used about 1.6 CPU cores, while the consumers used less than half a core each.

### Losing a gateway

`python -m scripts.failover_test` has 300 users send 100 messages a second, then kills gateway A
without warning. Times count from the kill.

| Run | Users dropped | Back online, median | Back online, last user | Slowest message | Other chats, 95% | Messages sent | Found in history | Lost |
|---|---|---|---|---|---|---|---|---|
| 1 | 150 of 300 | 1.0 s | 2.1 s | 3.2 s | 308 ms | 1500 | 37 | **0** |
| 2 | 150 of 300 | 0.7 s | 1.6 s | 2.5 s | 251 ms | 1500 | 29 | **0** |
| 3 | 150 of 300 | 0.7 s | 2.0 s | 3.1 s | 309 ms | 1500 | 38 | **0** |
| 4 | 150 of 300 | 1.1 s | 1.9 s | 3.1 s | 264 ms | 1500 | 40 | **0** |
| 5 | 150 of 300 | 0.8 s | 1.9 s | 3.0 s | 292 ms | 1500 | 27 | **0** |

- **"Lost" is 0 only because the clients help.** They reconnect, resend anything without an ACK, and
  load the history. *Found in history* counts messages that were routed to the dead gateway and
  would have been missed without that last step.
- **"Other chats"** are those where both people were on the surviving gateway. They slowed a little
  while it took in 150 extra users.
- Up to 0.5 seconds of each user's time is a random wait, so they don't all return in the same instant.

This test found four bugs, now fixed. One, a deadlock, only showed up in some runs, and made the last
user wait 38 seconds. See section 9 of [app/bugs.md](app/bugs.md).

### One post to 50,000 subscribers

`docker compose run --rm tools python -m scripts.channel_test` puts 50,000 subscribers online, each a
real WebSocket, 25,000 per gateway. It posts five times while 25 other pairs of people chat at 50
messages a second. It takes about 3 minutes and 2 GB of memory.

| Post | Reached | Half reached | 99% reached | All reached | Other chats, median | Other chats, 95% | Slowest chat |
|---|---|---|---|---|---|---|---|
| None (chats only) | | | | | 102 ms | 156 ms | 188 ms |
| 1 | 50,000 | 2.57 s | 4.27 s | **4.33 s** | 144 ms | 414 ms | 603 ms |
| 2 | 50,000 | 2.05 s | 3.89 s | **3.95 s** | 139 ms | 206 ms | 275 ms |
| 3 | 50,000 | 1.97 s | 6.41 s | **6.47 s** | 244 ms | 2084 ms | 2456 ms |
| 4 | 50,000 | 1.96 s | 3.61 s | **3.66 s** | 142 ms | 206 ms | 257 ms |
| 5 | 50,000 | 1.92 s | 3.38 s | **3.41 s** | 144 ms | 207 ms | 223 ms |

Nobody was missed and nobody got a post twice. A second run gave the same pattern: 4.2 and 3.6
seconds, then 7.9 for a post that hit the freeze described next.

**Post 3 is slow because of Python's garbage collector.** It froze each gateway for about 2 seconds,
which we confirmed by timing it. The more sockets one process holds, the longer each freeze, and it
also happens with no posts at all. The remedy is more gateways with fewer sockets each.

**Is splitting the post worth it?** The same test with 5,000 people, as a channel and then as an
ordinary group chat (`--subscribers 5000 --posts 2`, then add `--as-group`):

| 5,000 people in | All reached | Other chats, median | Other chats, 95% | Slowest chat |
|---|---|---|---|---|
| Nothing posted | | 102 ms | 154 ms | 179 ms |
| A channel | 0.36 to 0.39 s | 155 to 179 ms | 301 to 352 ms | 352 ms |
| A group chat | 2.87 to 2.98 s | **1676 to 1708 ms** | **2697 to 2795 ms** | 2977 ms |

The group post is delivered in one go, so every chat behind it waits until it's done.

### What the features cost

Measured on 28 December 2026, after all twelve. The old version was run again on the same day and the same database,
so the comparison is fair. One fan-out consumer each:

| Version | Sent per second | Delivered per second | ACK, median | Delivery, median | Delivery, 95% | Lost |
|---|---|---|---|---|---|---|
| Before | 200 | 197 | 8 ms | 183 ms | 697 ms | **0** |
| Before | 300 | **253** | 10 ms | 1094 ms | 1933 ms | **0** |
| All features, 3 runs | 200 | 190 to 196 | 10 to 11 ms | 254 to 680 ms | 374 to 865 ms | **0** |
| All features, 2 runs | 300 | **196 to 197** | 517 to 542 ms | 3819 to 3878 ms | 5154 to 5224 ms | **0** |

- **The limit fell by about a fifth**, from 253 to 197 messages a second. Each message now also gets a rate limit check, two lookups of
  blocks, and an entry in the chat's log. Measured alone, the log entry takes 0.6 ms and the lookup in the fan-out 0.4 ms.
- **At 25 to 100 messages a second the difference is small**: 114 to 149 ms from sender to reader, instead of 104 to 119.
- **Losing a gateway takes longer to recover from.** In two runs the last user was back after 3.1 and 3.6 seconds, and the slowest message took
  6.5 and 7.3 seconds, twice as long as before. Still nothing was lost.
- **50,000 subscribers** all got each of three posts within 4.3 seconds, the same as before.

The next step would be to combine the queries for members and blocks into one, or to run more fan-out consumers.

### What observability costs

Metrics, traces and JSON logs on, against the version just before them. 300 users, 7,000 messages per run, run in mirrored order on 28 December.
[How to read this](docs/observability.md#6-what-does-looking-cost).

| Variant, 2 runs each | Delivered at most | Median delivery at 100/s | Median ACK at 100/s | CPU of the app per run | Lost |
|---|---|---|---|---|---|
| Off: the version before observability | 183 and 185 /s | 157 and 152 ms | 9 ms | 187 and 192 s | **0** |
| Metrics only, with warnings in the log | 182 and 178 /s | 143 and 146 ms | 9 ms | 193 and 195 s | **0** |
| **Everything on** | **164 and 165 /s** | 153 and 159 ms | 9 and 10 ms | 211 and 208 s | **0** |

The dashboard's numbers during a load test with everything on:

| | At 50 and 100 /s | At 200 /s |
|---|---|---|
| Delivery time, 99% | under 0.3 s | 4.9 s (3.3 s when timed exactly, see the link above) |
| Oldest unpublished event | under 0.3 s | under 0.3 s |
| Live fan-out, events behind | about 0 | 611 |
| Offline push, events behind | about 0 | 219 |
| Alerts | none | `DeliverySlow` |

![The dashboard during a load test](docs/dashboard.png)

## Settings

All are environment variables. The defaults match `docker-compose.yml`.

| Variable | Default | Notes |
|---|---|---|
| `SECRET_KEY` | none | Required. Signs login tokens |
| `GATEWAY_ID` | `gateway-local` | Must be different for every API process |
| `DATABASE_URL` | local Postgres | |
| `REDIS_HOST`, `REDIS_PORT` | `127.0.0.1`, `6379` | |
| `CASSANDRA_HOSTS` | `127.0.0.1` | Comma-separated |
| `KAFKA_BOOTSTRAP_SERVERS` | `127.0.0.1:29092` | |
| `MINIO_ENDPOINT` | `localhost:9000` | How the server reaches storage |
| `MINIO_PUBLIC_ENDPOINT` | `localhost:9000` | How users reach storage |
| `PUSH_PROVIDER` | `real` | `fake` logs notifications instead of sending them |
| `SEND_RATE`, `SEND_BURST` | `10`, `30` | Messages a second one person may send for long, and in one go |
| `LOGIN_MAX_FAILURES`, `LOGIN_LOCKOUT_SECONDS` | `5`, `300` | Wrong passwords before logging in is refused, and for how long |
| `TRUSTED_PROXY` | none | Host name of the proxy whose `X-Real-IP` header is believed |
| `TRACES_URL` | none | Where to send traces. Without it there are none |
| `TRACE_RATIO` | `1` | The share of traces to record |
| `LOG_LEVEL` | `INFO` | `WARNING` leaves out the lines about each message |
| `METRICS_PORT` | `0` | Where a worker shows its metrics. 0 means nowhere |
| `FCM_CREDENTIAL_PATH` | none | Android push |
| `APNS_KEY_PATH`, `APNS_KEY_ID`, `APNS_TEAM_ID`, `APNS_TOPIC` | none | iOS push |
