3. Gateway and cross-gateway routing
[x] websocket.py: on a bad token, websocket.close(4001) isn’t awaited and execution continues with no user. Fail closed.
[x] websocket.py: recieve_text() misspelled and not awaited; json.dumps used where json.loads is needed. Async I/O.
[x] websocket.py: manager.disconnect(user.id, device_id, websocket) passes three args to a two-arg method.
[x] websocket.py: handle_typing: sends to sender.id instead of member.user_id. Fan-out target.
[x] connection_manager.py: is_online: counts the devices:{user} set, which has no TTL. If a gateway crashes, its conn: keys expire but the set keeps the device, so the user shows online forever and the offline push never fires. Failure detection: derive liveness from keys that expire.
[x] connection_manager.py: start_pubsub_listener: sync for over an async iterator, and message["data"] is never json.loads-ed. Cross-gateway delivery is dead. Pub/Sub routing.
[x] connection_manager.py: _deliver_local: self.local_connection(...) calls a dict; send_json not awaited; on error calls redis_client.disconnect instead of self.disconnect. Cleanup on dead sockets.
[x] connection_manager.py: send_to_user: redis.client.publish (module, not client); smembers returns an empty set, never None. Redis client API.
[x] connection_manager.py: disconnect: smembers not awaited and given an extra arg; writes last_seen{id} with no colon. Presence and last-seen.
[x] connection_manager.py: get_last_seen: reads a string key with smembers. Redis types.
4. Cassandra
[x] insert_message: time.time(timezone.utc) isn’t valid; use datetime.now(timezone.utc). message_id = uuid stores the module; use uuid.uuid4(), or better uuid1()/TimeUUID. Time-ordered ids.
[x] insert_message: trailing comma after status in the column list. CQL syntax.
[x] websocket.py: insert_message(chat_id, sender,id, content) has a comma for a dot.
[x] get_chat_history: WHERE chat_id=%s and limit=%s should be WHERE chat_id=%s LIMIT %s. Partition reads.
[x] websocket.py: handle_reciept: calls update_message_status without new_status and with sent_at and message_id swapped; same swap for get_message. The full primary key is needed to address one row.
[x] Type mismatch: the producer sends chat_id as a string, Cassandra’s column is int. Schemas across a message boundary.
5. Kafka and consumers
[x] kafka_producer.py: producer.publish should be producer.produce; topic message_event vs consumer’s message-events. Topic contracts.
[x] kafka_producer.py: no delivery callback and no flush, so a failed publish is silent. acks and delivery reports.
[x] kafka_fanout_consumer.py: datetime.isoformat(...) should be datetime.fromisoformat(...).
[x] kafka_fanout_consumer.py: asyncio.run per message builds a new event loop each time, and the async Redis client is created at import. Event loops.
[x] kafka_fanout_consumer.py: auto-commit with no idempotency, so a crash can skip or repeat deliveries. Offset commits and at-least-once.
[x] offline_push_consumer.py: subscribe() with no topic; SessionLocal not called; db.query.filter missing the model; member.usser_id; data={"chat_id", chat_id} is a set; if "__name__" == "__main__" never runs.
6. Push, encryption and media
[x] push_notification.py: def __init(self) (one underscore short) so FCM never initialises; dict comprehension iterates v over items(); firebase_admin.apps should be _apps; get_provider forgets return. Strategy + registry.
[x] encryption.py: .decode(ascii) needs "ascii"; Depends(get_db) only works inside route functions. Dependency injection scope.
[x] media.py: ExpireIn should be ExpiresIn; bucket created with the public client instead of the internal one. Internal vs public endpoints.
7. Found while finishing the project
[x] Messages could be saved but never sent: Cassandra and Kafka were written one after the other. Now app/outbox.py. Dual writes and the transactional outbox.
[x] A client retry stored the message twice. Now a unique (sender_id, client_msg_id). Idempotency keys.
[x] connection_manager.py: send_to_user trusted GATEWAY_ID alone, so the consumer process looked for sockets it didn't have. Process memory isn't shared.
[x] connection_manager.py: after a reconnect, the old socket's cleanup removed the new one. Fencing.
[x] connection_manager.py: the Pub/Sub listener stopped for good if Redis restarted. Reconnecting.
[x] websocket.py: one database session per socket used up the connection pool, and queries blocked the event loop. Resource pooling.
[x] websocket.py: malformed JSON closed the connection; typing and receipts didn't check membership; a late DELIVERED could replace READ. Validation, authorisation and out-of-order events.
[x] The protocol said RECIEPT and Message; now RECEIPT and MESSAGE. Naming a contract.
[x] routes.py: two people registering one name at once got a 500; device keys and push tokens were duplicated; history had no maximum limit. Races, upserts and bounded queries.
[x] push_notification.py: iOS text belongs in aps.alert, and rejected notifications were ignored. Checking results.
[x] hmac_presigned_url.py: paths starting with / never verified, /A and /a shared a signature, and the real request method wasn't checked. Canonicalisation.
[x] transactional_outbox.py: broker_inbox, chat_id and deduplicated_count didn't exist, so the simulation crashed.
8. Found when it first ran on real servers
[x] docker-compose.yml: Kafka refused to start with its controller on 0.0.0.0, because it advertises that address to others. Listeners versus advertised listeners.
[x] docker-compose.yml: the MinIO image is no longer public, which stopped every other service from starting. Optional dependencies.
[x] database.py: two gateways starting together could both try to create the tables. Check-then-act races and advisory locks.
9. Found by the failover test
[x] kafka_consumer.py: a restart paused all delivery for 44 seconds, because the consumer never told Kafka it was leaving. Graceful shutdown and consumer group membership.
[x] connection_manager.py: a socket was accepted before it was registered in Redis, so a client could read its history and still miss a message sent to its old gateway. Ordering of handover steps.
[x] nginx.conf: a gateway that came back was not used again for up to 30 seconds after a failed DNS lookup. Timeouts are part of recovery time.
[x] database.py: when 150 users reconnected at once, requests holding every database connection waited for threads, and every thread waited for a connection, for 30 seconds. Deadlock and limiting concurrency.
10. Found with 50,000 connections
[x] connection_manager.py: when all Redis connections were busy, calls failed instead of waiting. Dropped sockets needed Redis for their cleanup, so each failure caused more. Backpressure and cascading failure.
11. Found while building the core features
[x] docker-compose.yml: the default stack had no photo storage. It now uses Chainguard's build of MinIO. Depending on an image somebody else can withdraw.
[x] media.py: with storage down, each upload request waited through long timeouts while holding one of 15 database connections. Short timeouts, and failing in isolation.
[x] routes.py: any content type could be uploaded and was served back as that type, including web pages. Allowlists.
[x] media.py: two first uploads at the same moment could both try to create the bucket, and one got a 500. Check-then-act races.
[x] models.py: nothing stopped somebody from being in a chat twice, and finding a chat's members read the whole table for every message. One unique index fixes both. Constraints and indexes.
[x] database.py: create_all never changes existing tables, so any new column would have broken a database already in use. Now app/migrations.py. Schema evolution.
[x] routes.py: history returned UTC times without saying so. A phone in India would show them five and a half hours off. Time zones at the boundary.
[x] routes.py: someone who was added to a group could have read everything said before they joined. Authorisation over time.
[x] outbox.py: Postgres kept microseconds and Cassandra milliseconds, so one message had two different times. One representation everywhere.
[x] websocket.py: a device that was offline during a group change never learned of it, because the history only holds messages. Now a log of everything that happens in a chat. Logs and views.
[x] models.py: listing your chats read the whole membership table. Now an index on user_id. Indexes follow queries.
[x] cassandra_db.py: every message stored a null media_url, and Cassandra keeps a tombstone for each null. Now empty columns are left out. Writing nothing versus writing null.
[x] websocket.py: an error didn't say which message it was about, so a client that had sent several couldn't tell. Correlating replies with requests.
[x] outbox.py: an edit that was accepted just as its message was deleted was ignored, but its text stayed in the outbox for a week. Finding every copy.
[x] cassandra_db.py: one status per message can't say who in a group has read it, so the first reader turned it blue for all. Now two marks per member. Modelling the question you need to answer.
[x] websocket.py: two receipts at the same moment both read the old status, and the late DELIVERED could still replace READ. Now the database takes the maximum. Read-modify-write races.
[x] tests/test_delivery.py: a failed check left consumers running, so the test run never ended instead of reporting the failure. Cleaning up on every path.
[x] blocking.py: the workers imported the login code and crashed at startup, because they aren't given the secret key. All tests passed; only the real servers showed it. Least privilege, and testing the real thing.
[x] websocket.py: one account could send without limit and slow everybody down. Now a token bucket per person. Fairness and overload protection.
[x] auth.py: logging out was impossible. A stolen token worked until it expired, and an open socket for as long as it stayed open. Stateless and stateful trust.
[x] offline_push_consumer.py: a phone kept getting notifications for an account that was no longer logged in on it. Lifetimes that belong together.
[x] websocket.py: the login token was in the WebSocket URL, where logs and browser histories keep it. nginx's error log was almost switched off to hide it. Now it's the first message. Keeping secrets out of logs.
[x] websocket.py: one binary message broke the connection with an unhandled error. Now it gets the same answer as any malformed message. Validation at the boundary.
[x] docker-compose.yml: one message could be up to 16 MB, Uvicorn's default. Now 1 MB, which matters more since strangers can send one. Attack surface.
12. Found in the review before merging
[x] kafka_fanout_consumer.py, sync.py, offline_push_consumer.py: a reaction to an old group message, or an edit of it, sent its whole text to people who joined later. History hid it, the other paths didn't. One rule on every path.
[x] routes.py: a "direct" chat could have three members or one, which the rules for blocking don't cover. Preconditions.
[x] schemas.py: the character NUL, which Postgres can't store, ended the connection or gave a 500. Validation at the boundary.
[x] routes.py: the lists of who read a message came back in no particular order, so a client that compares them sees changes that aren't there. Queries have no order unless you ask for one.
13. Found while limiting logins
[x] logins.py: passwords could be guessed without limit. Now five failures lock the account and the address for five minutes. Counting before checking.
[x] logins.py: logging in with an unknown name was answered faster than with a known one, which showed who has an account. Now both check a password. Timing side channels.
14. Found while making the system observable
[x] outbox.py, kafka_fanout_consumer.py, channel_fanout.py: after a restart the first message took 0.7 seconds, because the connections to Kafka and Cassandra were only made then. The first explanation (Cassandra alone) was wrong; a trace showed it. Cold start, and measuring instead of guessing.
[x] main.py: FastAPI traces by itself, with one span per WebSocket connection. All messages of a connection became one trace. A connection isn't a request.
[x] kafka_fanout_consumer.py: a deprecated call wrote a warning as plain text among the JSON lines. Nobody had noticed it before every line had to be readable by a program.
[x] The dashboard's tile "services down" would have shown 0 for a stopped worker, because Prometheus forgets a container that is gone. Replaced by the alerts, one of which looks for missing numbers. Missing isn't zero.
15. Found while building the web client
[x] connection_manager.py: a device that reconnected through the other gateway left its old socket open. That one's next PING took the device back, so messages went to the old socket and the new one got nothing. Fencing: whoever was replaced must not act.
[x] web/src/store.ts: a chat sometimes said "Loading..." for ever. The state was copied before an await and written back after it, undoing what had arrived meanwhile. Lost update, with a single thread.
[x] web/src/ProfilePage.tsx: the form could be used before the profile had loaded, and the answer then overwrote what the user had entered. Last writer wins, and it was the wrong one.
[x] web/src/style.css: on short received messages, the buttons for replying were hidden under the sidebar. Only a test with a real browser could notice.
