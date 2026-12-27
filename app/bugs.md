3. Gateway and cross-gateway routing
[ ] websocket.py: on a bad token, websocket.close(4001) isn’t awaited and execution continues with no user. Fail closed.
[ ] websocket.py: recieve_text() misspelled and not awaited; json.dumps used where json.loads is needed. Async I/O.
[ ] websocket.py: manager.disconnect(user.id, device_id, websocket) passes three args to a two-arg method.
[ ] websocket.py: handle_typing: sends to sender.id instead of member.user_id. Fan-out target.
[ ] connection_manager.py: is_online: counts the devices:{user} set, which has no TTL. If a gateway crashes, its conn: keys expire but the set keeps the device, so the user shows online forever and the offline push never fires. Failure detection: derive liveness from keys that expire.
[ ] connection_manager.py: start_pubsub_listener: sync for over an async iterator, and message["data"] is never json.loads-ed. Cross-gateway delivery is dead. Pub/Sub routing.
[ ] connection_manager.py: _deliver_local: self.local_connection(...) calls a dict; send_json not awaited; on error calls redis_client.disconnect instead of self.disconnect. Cleanup on dead sockets.
[ ] connection_manager.py: send_to_user: redis.client.publish (module, not client); smembers returns an empty set, never None. Redis client API.
[ ] connection_manager.py: disconnect: smembers not awaited and given an extra arg; writes last_seen{id} with no colon. Presence and last-seen.
[ ] connection_manager.py: get_last_seen: reads a string key with smembers. Redis types.
4. Cassandra
[ ] insert_message: time.time(timezone.utc) isn’t valid; use datetime.now(timezone.utc). message_id = uuid stores the module; use uuid.uuid4(), or better uuid1()/TimeUUID. Time-ordered ids.
[ ] insert_message: trailing comma after status in the column list. CQL syntax.
[ ] websocket.py: insert_message(chat_id, sender,id, content) has a comma for a dot.
[ ] get_chat_history: WHERE chat_id=%s and limit=%s should be WHERE chat_id=%s LIMIT %s. Partition reads.
[ ] websocket.py: handle_reciept: calls update_message_status without new_status and with sent_at and message_id swapped; same swap for get_message. The full primary key is needed to address one row.
[ ] Type mismatch: the producer sends chat_id as a string, Cassandra’s column is int. Schemas across a message boundary.
5. Kafka and consumers
[ ] kafka_producer.py: producer.publish should be producer.produce; topic message_event vs consumer’s message-events. Topic contracts.
[ ] kafka_producer.py: no delivery callback and no flush, so a failed publish is silent. acks and delivery reports.
[ ] kafka_fanout_consumer.py: datetime.isoformat(...) should be datetime.fromisoformat(...).
[ ] kafka_fanout_consumer.py: asyncio.run per message builds a new event loop each time, and the async Redis client is created at import. Event loops.
[ ] kafka_fanout_consumer.py: auto-commit with no idempotency, so a crash can skip or repeat deliveries. Offset commits and at-least-once.
[ ] offline_push_consumer.py: subscribe() with no topic; SessionLocal not called; db.query.filter missing the model; member.usser_id; data={"chat_id", chat_id} is a set; if "__name__" == "__main__" never runs.
6. Push, encryption and media
[ ] push_notification.py: def __init(self) (one underscore short) so FCM never initialises; dict comprehension iterates v over items(); firebase_admin.apps should be _apps; get_provider forgets return. Strategy + registry.
[ ] encryption.py: .decode(ascii) needs "ascii"; Depends(get_db) only works inside route functions. Dependency injection scope.
[ ] media.py: ExpireIn should be ExpiresIn; bucket created with the public client instead of the internal one. Internal vs public endpoints.
