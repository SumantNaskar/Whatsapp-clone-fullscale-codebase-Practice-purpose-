# WhatsApp clone: a distributed systems practice project

A chat backend small enough to read in an afternoon, built from the parts a large one uses:
several WebSocket gateways, Postgres, Cassandra, Kafka, Redis and object storage.

It is for learning, not production. [What it leaves out](docs/guide.md#13-what-is-still-missing)
is part of the lesson.

| Read this | For |
|---|---|
| [docs/guide.md](docs/guide.md) | The course: concepts, the code behind each, and labs that break things on purpose |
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
| `nginx` | The front door. Sends each user to the gateway with fewer connections | 8000 |
| `gateway-a`, `gateway-b` | The same API and WebSocket gateway, twice | 8001, 8002 |
| `relay` | Outbox relay | |
| `fanout` | Fan-out consumer | |
| `postgres`, `redis`, `cassandra`, `kafka` | The stores | 5432, 6379, 9042, 29092 |

Watch two users talk, then follow one message across both gateways and into every store:

```powershell
python -m scripts.demo
python -m scripts.check_two_gateways
```

The REST API is documented at <http://localhost:8000/docs>. `docker compose logs -f relay fanout`
shows the workers, and `docker compose down` stops everything and deletes its data.

**After editing code in `app/`**, run `docker compose up -d --build` again: containers run a copy.

**Uploads need MinIO**, which is off by default because its public image could no longer be
downloaded in December 2026. Everything else works without it.

### Or run the processes yourself

This is handier while you change code. Start only the stores:

```powershell
docker compose up -d --wait postgres redis cassandra kafka
$env:SECRET_KEY = python -c "import secrets; print(secrets.token_hex(32))"
$env:SECRET_KEY                      # copy this: every API process needs the same key
```

Then start each process in its own terminal, with `.venv` activated:

| Process | Command | Needs |
|---|---|---|
| API and WebSocket gateway | `uvicorn app.main:app` | `SECRET_KEY` |
| Outbox relay | `python -m app.outbox` | |
| Fan-out consumer | `python -m app.kafka_fanout_consumer` | |
| Offline push consumer (optional) | `python -m app.offline_push_consumer` | Firebase or Apple credentials |

The consumers may print `UNKNOWN_TOPIC_OR_PART` until the first message is sent.

## Results

Measured on 27 December 2026 with every container on one desktop (Ryzen 5 5600X, 8 GB for Docker).
Compare the numbers with each other, not with a real deployment. Each table comes from a script you
can run yourself while the system is up. Your numbers will differ.

### Crashing the outbox relay

`python -m scripts.crash_test` kills the relay with no chance to clean up. An accepted message is
one the sender got an ACK for.

| The relay dies | Accepted | In Cassandra | Kafka events | Received | Shown twice | Lost |
|---|---|---|---|---|---|---|
| Before writing to Cassandra | 20 | 20 | 20 | 20 | 0 | **0** |
| Between Cassandra and Kafka | 20 | 20 | 20 | 20 | 0 | **0** |
| After Kafka, before recording it | 20 | 20 | 40 | 20 | 0 | **0** |
| At 5 random moments, at 50 messages a second | 966 | 966 | 966 | 966 | 0 | **0** |

In the third row the relay forgot that it had published, so it published all 20 again. The consumer
recognised the repeats and dropped them. The random kills never hit that short gap, which is why the
first three rows crash at exact points.

### Messages per second and delivery time

`python -m scripts.load_test` connects 300 users through nginx. Half of them send, at a fixed total
rate for 10 seconds, whether or not the system keeps up. ACK is how long the sender waits to know
the message is safe. Delivery is from sending to the friend's socket. No accepted message was lost in any run.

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
| `FCM_CREDENTIAL_PATH` | none | Android push |
| `APNS_KEY_PATH`, `APNS_KEY_ID`, `APNS_TEAM_ID`, `APNS_TOPIC` | none | iOS push |
