# Observability: seeing what a distributed system does

[The guide](guide.md) made delivery reliable. [Core features](core-features.md) built on it. This document asks a third question: **when something
is slow or broken, how would you know, and how would you find out why?** On one computer you attach a debugger. Here, one message passes through five
processes and four stores, and no single place has seen all of it.

The chapters follow the same order as before: *Problem*, *Definitions*, *Design*, *Why it holds*, *Cost*, *Evidence*, *Exercises*.

**Three instruments.** They answer different questions, and none replaces another:

| Instrument | Question | Costs grow with | Here |
|---|---|---|---|
| **Metrics** | *Is* something wrong, and since when? | Number of time series, not of messages | Prometheus, port 9090, and Grafana, port 3000 |
| **Traces** | *Where* did this one message lose its time? | Messages × steps | Jaeger, port 16686 |
| **Logs** | *What* exactly happened there? | Messages × lines | `docker compose logs` |

You use them in that order. An alert, computed from metrics, says that delivery is slow. A trace of one slow message says which step. The log lines of that
step, found by the trace's id, say why.

---

## 1. Metrics: count inside, measure outside

**Problem.** "How many messages a second?" sounds like a job for a variable `messages_per_second`. But over which second? If the collector visits every
five seconds, it sees one second in five. And if it misses a visit, a peak is gone for good.

**Definitions.** A *counter* only goes up. A *gauge* is a value that goes both ways, such as open connections. A *histogram* is a set of counters, one per range
of values: "how many deliveries took at most 0.2 s?" A *label* splits a metric, for example by consumer group. Each combination of labels is a *time series*.
The *cardinality* is how many there are.

**Design.** `app/metrics.py` counts events and never computes a rate. Every process shows its totals at `/metrics`, and Prometheus fetches them every
five seconds:

```mermaid
flowchart LR
    G[gateway-a, gateway-b] -- "/metrics" --> P[(Prometheus)]
    W[relay and consumers] -- "/metrics" --> P
    M[monitor] -- "/metrics" --> P
    DB[(Postgres outbox)] --> M
    K[[Kafka offsets]] --> M
    P --> A[Alert rules]
    P --> F[Grafana]
```

| Metric | Kind | Measured by |
|---|---|---|
| Events accepted, messages delivered, rate limit refusals | Counters | The gateway that did it |
| Delivery time | Histogram | The gateway that writes to the reader's socket |
| Open sockets | Gauge | Each gateway, by counting when asked |
| Age of the oldest unpublished event, consumer lag | Gauges | **`app/monitor.py`, from outside** |

**Why counters.** Let *c(t)* be a counter. The average rate between two visits is *(c(t₂) − c(t₁)) / (t₂ − t₁)*, whatever happened in between. If a visit is missed,
the next difference spans a longer time and still includes every event. *Losing a sample costs resolution, not events.* A gauge of the rate lacks that property.
A restart sets a counter back to 0, which Prometheus recognises, since counters can't otherwise fall.

**Why histograms.** Suppose gateway A's 99th percentile is 100 ms and gateway B's is 900 ms. What is the system's? *It can't be known.* Percentiles can't be averaged. But
counts can be added: the number of deliveries under 200 ms on A plus that on B is the number for both. So each gateway exports counts per range, and the
percentile is computed after adding. The price is precision: the answer lies somewhere inside a range, and Prometheus assumes an even spread.

**Why the last two are measured from outside.** Suppose the relay reported the age of its own queue. When it crashes, messages begin to wait, and at that very
moment the number stops being reported. *A failing component is a poor witness of its own failure.* The monitor asks Postgres and Kafka instead. They keep the truth
whether or not the workers live.

**When the monitor can't ask**, it reports nothing for that store. Zero would be a lie, and the most dangerous one: it looks healthy.

**Cost.** Labels multiply. A `user_id` label would create a time series per user and bring Prometheus down before the chat. *Metrics know how many, never who.*
Delivery time compares two computers' clocks, and is only as right as they agree. And the monitor is one more process that can fail, which
[chapter 5](#5-alerts-what-deserves-a-person) must deal with.

**Evidence.** `tests/test_metrics.py`. On the real system, `python -m scripts.check_features monitor` stops the relay and shows the age still rising.

**Exercises.**
1. We count messages *delivered*, once per device. Why does accepted minus delivered not equal messages lost? Give three reasons.
2. Kafka lag is counted in events, outbox age in seconds. Which is the better thing to alert on, and what would the other need?
3. Compute the number of time series if delivery time were split by chat, with 13 ranges, two gateways and 100,000 chats.

---

## 2. Dashboards: configuration is code

**Problem.** A dashboard clicked together in a browser lives in one database, on one computer. Nobody reviews it, nobody can undo a change, and when a metric
is renamed a panel silently goes blank.

**Design.** The dashboard is a file, `grafana/dashboards/whatsapp.json`. Grafana reads it at the start, together with the address of Prometheus. Open
<http://localhost:3000>: there's no login, and visitors can only look. Changes go through git.

Read it from top to bottom. The first row answers "is everything fine?" in one second: big numbers, coloured only where there's a limit. Below are the
developments, in the order a message travels: accepted and delivered, delivery time, the outbox, the consumers.

**Why it holds.** `tests/test_dashboard.py` takes every metric name from the dashboard and the alerts, and compares them with those the code exports. A renamed metric now fails
a test, instead of emptying a panel.

**Exercise.** The test compares names. Which mistakes in a panel does it not find? What does the live check `check_features dashboard` add?

---

## 3. Tracing: carrying a thread through the labyrinth

**Problem.** A message took 0.7 seconds. The gateway says it took 6 ms, the relay 3 ms, the consumer 5 ms. All are right, and the time is still missing. Each process
measured *its own work*, and nobody measured the waiting *in between*.

**Definitions.** A *trace* is the story of one request. It is a tree of *spans*, each a piece of work with a beginning, an end and a parent. *Context propagation*
is passing the current span's identity along, so that work elsewhere can name its parent. The W3C standard writes it as a *traceparent* of 55 characters:

```text
00 - 4bf92f3577b34da6a3ce929d0e0e4736 - 00f067aa0ba902b7 - 01
     the trace, same everywhere         the parent span    recorded: yes
```

Lamport's `a → b` returns here as data. The parent is a claim about causality: *this work happened because of that*. Clocks aren't needed for it.

**Design.** Within a process, OpenTelemetry remembers the current span. Between processes, somebody has to carry it, and each border needs its own way:

| Border | Carrier |
|---|---|
| Gateway → relay | A column in the outbox row |
| Relay → consumer | A Kafka header |
| Consumer → other gateway | A field in the Redis Pub/Sub message |

The first is the interesting one. The gateway and the relay never talk to each other. They share a table, and may be hours apart if Kafka is down. The trace context
is therefore *stored*, in the same transaction as the message. The trace is as durable as the message it describes.

**A real case.** After a restart, the first message took 0.6 to 0.7 seconds instead of 0.1. The logs showed that workers connected to Cassandra only when the first message came. That
was fixed, and *the first message still took 0.6 seconds*. The explanation was plausible, and wrong. Then we read a trace:

```text
 +  0 ms    6 ms   gateway-a: receive MESSAGE
 + 52 ms    3 ms   relay: relay
 + 52 ms    2 ms   relay: store in Cassandra        2 ms. Not Cassandra
                                                    ← half a second of nothing
 +567 ms    4 ms   offline-push
 +597 ms    4 ms   fanout
```

Both consumers waited, though they share nothing except the relay before them. So the time was lost in publishing: the Kafka producer also connects at first use. The relay now
connects before it takes work, and the first message takes 0.14 to 0.19 seconds. *Look at the gaps, not only at the spans.*

**Why traces begin only at the gateway.** The relay looks for work ten times a second. If each look began a trace, Jaeger would fill up with nothing. So only something
a user does begins one, and all other code continues a trace or does nothing.

**A trap.** The web framework traces by itself once tracing is on. For a WebSocket it opens one span when the client connects, and closes it when it leaves. Every message became
a part of it, so a day of chatting was *a single trace*. A connection isn't a request. That tracing is now off, and each message starts a trace of its own.

**Cost.** Work per message, measured in [chapter 6](#6-what-does-looking-cost). The usual remedy is *sampling*: record one trace in a hundred. The gateway decides, and the last
digits of the traceparent carry the decision along. If each process decided for itself with probability *p*, a trace of five processes would be complete with probability *p⁵*. The
price is that the one trace you need may not be there.

Spans hold ids and never a message's text. Far more people may look at traces than at chats.

**Evidence.** `tests/test_tracing.py`, and `python -m scripts.check_features tracing`, which prints the path:

```text
gateway-a: receive MESSAGE > gateway-a: save to outbox > relay: relay > fanout: fan-out-consumer-group > gateway-b: deliver
```

**Exercises.**
1. The relay crashes after publishing, and publishes the event again. Draw the trace.
2. A channel post reaches 50,000 people. We record one span per batch. What would one per reader cost, and what do we lose?
3. Group changes come in over REST and have no trace. What would have to change?

**Further reading.** Sigelman et al., *Dapper* (2010). The W3C's *Trace Context* recommendation.

---

## 4. Logs: written for a program

**Problem.** `Event 81f3 failed (2): timeout` is pleasant to read. Now find all failures of one consumer group in the last hour, across seven processes. You'd need a pattern for
every sentence anybody ever wrote.

**Definitions.** A *structured* log line is a record with named fields. A *correlation id* is a value shared by all lines about the same thing.

**Design.** `app/logs.py` writes one JSON object per line. The sentence never varies, and what varies has a field:

```json
{"time": "2026-12-27T21:17:36.750Z", "level": "INFO", "service": "relay", "message": "Event stored", "trace_id": "d0c1ac5f…", "event_id": "f0696218-…", "kind": "MESSAGE", "chat_id": 3485}
```

The trace id is taken from the current span, so no caller can forget it. It works in both directions: from a line to its trace at
`http://localhost:16686/trace/<trace_id>`, and from a trace to its lines:

```powershell
docker compose logs --no-log-prefix | Select-String <trace_id>
```

**Why *every* line must be JSON.** One line that isn't can stop the program that reads them. Three sources had to be redirected: other libraries, Python's own warnings, and the
last words of a process that crashes. The check found a fourth case at once, a warning about a deprecated call in our own code that nobody had noticed.

**What must not be logged.** Tokens, passwords, and what people write. Logs get copied, sent to other services and kept for years, and they're rarely protected as well as the
database. A test sends "secret words" and searches every line for them.

**Cost.** At level INFO, each message leaves about five lines. `LOG_LEVEL=WARNING` keeps only the unusual ones.

**Evidence.** `tests/test_logs.py`, and `python -m scripts.check_features json`.

**Exercises.**
1. With sampling, a line's trace id may lead to a trace that was never recorded. Is the id then useless?
2. A line has a `user_id`, a metric must not. Why?

---

## 5. Alerts: what deserves a person?

**Problem.** An alert that comes too late is useless. One that comes for nothing is worse: after the tenth, people stop reading, and the eleventh was real.

**Definitions.** A *symptom* is what users notice, such as slow delivery. A *cause* is something that may lead there. *Precision* is the share of alerts that were justified, *recall*
the share of problems that caused an alert. Every threshold trades one for the other.

**Design.** `prometheus/alerts.yml`, shown at <http://localhost:9090/alerts>:

| Alert | Condition | For | Kind |
|---|---|---|---|
| `ConsumerLagGrowing` | More than 20 events behind **and** growing | 30 s | Cause |
| `OutboxStuck` | The oldest unpublished event is older than 10 s | at once | Cause |
| `DeliverySlow` | The 99th percentile is over 1 s | 30 s | Symptom |
| `MeasurementsMissing` | One of the numbers above doesn't exist | 1 min | The alerts themselves are blind |

**The reasoning.**
- *Lag needs two conditions.* 5,000 waiting events are fine if they're shrinking: the worker is catching up. Growth from 1 to 3 is noise. Only both together mean trouble.
- *"For" is a filter in time.* A peak of ten seconds repairs itself. The outbox needs none, because its value is itself a duration.
- *The fourth wasn't in the plan, and guards the other three.* A comparison with a missing number is neither true nor false. It yields nothing, and so does the alert. If the
  monitor died, all would look well for ever. **Silence and good news look the same unless you check for silence.**

**Why it holds.** Rules are code, so they have tests. `prometheus/alerts_test.yml` feeds them made-up series: lag that grows, lag that shrinks, an outbox at exactly 10 seconds and at 15.
Then `python -m scripts.check_features alerts` stops the real relay and the real consumer and waits for each alert. The 306 messages sent meanwhile all arrived.

**Cost.** A lag that stays high without growing raises no alert here. Nor does anybody get called: that takes Alertmanager, which sends messages, groups them and silences known problems.
And all of it runs on the computer it watches. If that fails, no alert is raised. Real systems are watched from somewhere else.

**Exercises.**
1. Write the missing rule for lag that is stuck at 5,000. How do you keep it from firing while a worker catches up?
2. At 3 messages a minute, what does the 99th percentile mean? How would you change `DeliverySlow`?
3. Who watches the watcher? Design a check for "Prometheus is down" that doesn't need a second Prometheus.

**Further reading.** Beyer et al., *Site Reliability Engineering*, chapters 4 and 6.

---

## 6. What does looking cost?

**Problem.** Measuring changes what is measured. By how much? A single comparison can't say, because repeats of the *same* version differ by several percent, and a computer gets
slower as it warms up.

**Method.** Three variants, in mirrored order: *off, metrics, all, all, metrics, off*. If the computer steadily slows down, each variant suffers equally, since the average position of
each is the same. Each run sends 7,000 messages from 300 users, at 100, 200 and 400 a second. "Off" is the version of the code from just before this document, with Prometheus, Grafana and
Jaeger stopped.

| Variant, 2 runs each | Delivered at most | Median delivery at 100/s | Median ACK at 100/s | CPU of the app per run | Lost |
|---|---|---|---|---|---|
| Off: the version before observability | 183 and 185 /s | 157 and 152 ms | 9 ms | 187 and 192 s | **0** |
| Metrics only, with warnings in the log | 182 and 178 /s | 143 and 146 ms | 9 ms | 193 and 195 s | **0** |
| **Everything on** | **164 and 165 /s** | 153 and 159 ms | 9 and 10 ms | 211 and 208 s | **0** |

**Reading it.**
- **The limit fell by 11%**, from 184 to 164 messages a second. The two runs of each variant differ by at most 4, so this is more than noise.
- **Metrics are almost free**: 2%, which *is* within the noise. Adding 1 to a number in memory costs next to nothing, and Prometheus asks only every five seconds.
- **Traces and log lines are the expensive part.** They cost work per message: about eight spans and five lines. In CPU time, metrics add about 0.7 ms per message and everything
  together about 2.9 ms. All containers share one computer here, so Jaeger's own work slows the app too.
- **At 100 messages a second nobody would notice.** Overhead takes from the reserve, and only shows when the reserve is used up.

That confirms the table at the beginning: metrics cost by the number of series, traces and logs by the number of messages. Sampling with `TRACE_RATIO=0.01` should bring most of it back. We
haven't measured that.

**The dashboard during a load test** (50, 100, then 200 messages a second, 20 seconds each):

![The dashboard during a load test](dashboard.png)

It tells the whole story without a log line. Up to 100 a second, all is calm. At 200, the outbox stays under 0.3 seconds, so the relay keeps up. But the live fan-out falls 611 events
behind, while delivery time climbs. *The bottleneck is the fan-out consumer*, and starting more copies is the remedy. `DeliverySlow` fires.

**And it is wrong in one place.** The dashboard says that the 99th percentile is 4.9 seconds. The load test, which timed every message, says 3.3. The reason is in
[chapter 1](#1-metrics-count-inside-measure-outside): the histogram only knows that these messages took between 2.5 and 5 seconds, and assumes an even spread. Around 1 second, where the alert decides, the
ranges are narrow. *Know where your instrument is precise, and make it precise where you decide.* The dashboard also averages over a minute, so it lags behind the truth.

**Exercises.**
1. Design an experiment that separates the cost of tracing from the cost of logging.
2. Choose ranges for the histogram that are off by at most 10% anywhere between 50 ms and 30 s. How many do you need?
3. The first stage of both "off" runs had a 95th percentile near 500 ms, all others near 210 ms. Look for the reason in [chapter 3](#3-tracing-carrying-a-thread-through-the-labyrinth).

**Further reading.** Mytkowicz et al., *Producing Wrong Data Without Doing Anything Obviously Wrong!* (2009).
