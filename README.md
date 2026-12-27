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

```powershell
docker compose up -d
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

Cassandra can take a minute or two to start. The API retries while it waits; if it gives up,
start it again. The consumers may print `UNKNOWN_TOPIC_OR_PART` until the first message is sent.

Finally, watch two users talk:

```powershell
python -m scripts.demo
```

The REST API is documented at <http://localhost:8000/docs>.

## Settings

All are environment variables. The defaults match `docker-compose.yml`.

| Variable | Default | Notes |
|---|---|---|
| `SECRET_KEY` | none | Required. Signs login tokens |
| `GATEWAY_ID` | `gateway-local` | Must be different for every API process |
| `DATABASE_URL` | local Postgres | |
| `REDIS_HOST`, `REDIS_PORT` | `localhost`, `6379` | |
| `CASSANDRA_HOSTS` | `localhost` | Comma-separated |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:29092` | |
| `MINIO_ENDPOINT` | `localhost:9000` | How the server reaches storage |
| `MINIO_PUBLIC_ENDPOINT` | `localhost:9000` | How users reach storage |
| `FCM_CREDENTIAL_PATH` | none | Android push |
| `APNS_KEY_PATH`, `APNS_KEY_ID`, `APNS_TEAM_ID`, `APNS_TOPIC` | none | iOS push |
