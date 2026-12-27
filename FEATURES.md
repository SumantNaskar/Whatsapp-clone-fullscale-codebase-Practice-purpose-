# Features

What the app does, in the order it was built. Each feature is one commit, teaches one main concept, and
has a chapter in [docs/core-features.md](docs/core-features.md). Every ticked feature has tests in
`tests/` and a check that runs on the real servers: `python -m scripts.check_features`.

## Finish what was half-built
- [x] **1. Push notifications**, also for channel posts. *Independent consumer groups*
- [x] **2. Photo upload in Docker.** *Delegated access with signed URLs*

## Everyday gaps
- [x] **3. User profiles:** display name, photo, and a preset or custom status. *Making illegal states unrepresentable*
- [x] **4. Group admin:** add, remove, leave, rename, and admin roles. *Invariants under concurrency*
- [x] **5. History paging and catch-up** after being offline. *Cursors and the log*

## Messages
- [x] **6. Edit and delete for everyone.** *Tombstones and state transfer*
- [x] **7. Replies and reactions.** *Uniqueness by key design*
- [x] **8. Per-member read receipts.** *Watermarks that merge*

## Safety
- [x] **9. Blocking a user.** *Checking at the time of effect*
- [x] **10. Rate limiting.** *Token buckets and atomic scripts*
- [x] **11. Logout, refresh tokens and revocation.** *Stateless versus stateful trust*
- [x] **12. WebSocket token out of the URL.** *Keeping secrets out of logs*
- [x] **13. Limiting login attempts**, per account and per address. *Counting before checking*

## Observability

Explained in [docs/observability.md](docs/observability.md).

- [x] **Metrics** with Prometheus, for every process. *Counting inside, measuring outside*
- [x] **Dashboard** in Grafana, from a file. *Configuration as code*
- [x] **Traces** with OpenTelemetry and Jaeger, across both gateways. *Context propagation*
- [x] **JSON logs** with the trace id. *Correlation*
- [x] **Alerts**, tested on made-up numbers and real failures. *Symptoms, duration, missing data*
- [x] **The cost of all this**, measured. *Overhead*

## Web client

Explained in [docs/web-client.md](docs/web-client.md).

- [x] **Served by nginx** from the same origin as the API. *Content security policy, one refresh for all tabs*
- [x] **Screens**: chat list with unread counts, history by scrolling, groups, channels, profile, blocking. *Derived data*
- [x] **Chat window**: ticks, typing, edits, deletions, replies, reactions. *Pure state changes*
- [x] **Connection** that comes back, and messages shown at once. *Failure detection, backoff with jitter, a client-side outbox*
- [x] **Two browsers in a test**, also while gateways are killed. *End-to-end testing*
