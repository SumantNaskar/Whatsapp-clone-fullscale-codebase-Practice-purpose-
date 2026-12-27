import time
import threading
import queue
import random
import hmac
import hashlib
import urllib.parse
from collections import defaultdict

class MockRelationalDatabase:

    def __init__(self):

        self.message_table = []
        self.outbox_table = []
        self.lock = threading.Lock()
        self.auto_increment_id = 1

    def execute_transactional_write(self, chat_id, sender_id, content):

        with self.lock:
            msg_snapshot = list(self.message_table)
            outbox_snapshot = list(self.outbox_table)
            try:
                msg_id = self.auto_increment_id
                self.auto_increment_id += 1
                timestamp = time.time()

                msg_record = {
                    "id": msg_id,
                    "chat_id": chat_id,
                    "sender_id": sender_id,
                    "content": content,
                    "created_at": timestamp
                }
                self.message_table.append(msg_record)

                outbox_event = {
                    "event_id": f"evt_{msg_id}_{int(timestamp*1000)}",
                    "aggregate_type": "MESSAGE",
                    "aggregate_id": msg_id,
                    "payload": {
                        "chat_id": chat_id,
                        "sender_id": sender_id,
                        "content": content,
                        'sent_at': timestamp
                    },
                    "status": "PENDING"
                }
                self.outbox_table.append(outbox_event)

                return msg_id
            except Exception as e:
                self.message_table = msg_snapshot
                self.outbox_table = outbox_snapshot
                raise e

    def execute_naive_write(self, chat_id, sender_id, content, broker, kill_switch=None):

        msg_id = None
        timestamp = time.time()
        with self.lock:
            msg_id = self.auto_increment_id
            self.auto_increment_id += 1
            self.message_table.append({
                "id":msg_id, "chat_id": chat_id, "sender_id": sender_id, "content": content, "created_at": timestamp
            })

        if kill_switch == "CRASH_POST_COMMIT":
            return msg_id, False

        event = {
            "event_id": f"evt_{msg_id}_{int(timestamp*1000)}",
            "chat_id": chat_id,
            "payload": {"id": msg_id, "chat_id": chat_id, "sender_id": sender_id, "content": content, "sent_at": timestamp}
        }
        success = broker.publish_event(event["event_id"], event, chat_id)
        return msg_id, success
        
    def fetch_pending_outbox_events(self):
        with self.lock:
            return [evt for evt in self.outbox_table if evt["status"]=="PENDING"]

    def mark_event_processed(self, event_id):
        with self.lock:
            for evt in self.outbox_table:
                if evt["event_id"] == event_id:
                    evt["status"] = "PROCESSED"
                    return True

        return False

class MockMessageBroker:

    def __init__(self, drop_rate=0.15):
        self.processed_log = []
        self.drop_rate = drop_rate
        self.lock = threading.Lock()

    def publish_event(self, event_id, payload, chat_id):
        with self.lock:
            if random.random() < self.drop_rate:
                return False
            self.broker_inbox.append((event_id, payload, chat_id))
            return True

class OrderedPollingOutboxPublisher:

    def __init__(self, db: MockRelationalDatabase, broker: MockMessageBroker, kill_switch=None, kill_event_target=None):
        self.db = db
        self.broker = broker
        self.kill_switch = kill_switch
        self.kill_event_target = kill_event_target
        self.chat_locks = defaultdict(threading.Lock)

    def process_outbox_iteration(self):
        pending_events = self.db.fetch_pending_outbox_events()
        events_by_chat = defaultdict(list)
        for evt in pending_events:
            events_by_chat[evt["chat_id"]].append(evt)

        threads = []
        for chat_id, events in events_by_chat.items():
            t = threading.Thread(target=self._stream_chat_partition, args=(chat_id, events), daemon=True) 
            threads.append(t)
            t.start()

        for t in threads:
            t.join()

    def _stream_chat_partition(self, chat_id, events):
        with self.chat_locks[chat_id]:
            for event in events:                                    
                evt_id = event["event_id"]
                if self.kill_switch == "CRASH_PRE_PUBLISH" and evt_id == self.kill_event_target:
                    break

                success = self.broker.publish_event(evt_id, event, chat_id)
                if success:
                    if self.kill_switch == "CRASH_POST_PUBLISH" and evt_id == self.kill_event_target:
                        break
                    self.db.mark_event_processed(evt_id)
                else:
                    break

class IdempotentConsumer:
    def __init__(self):
        self.consumed_events = {}

    def consume(self, broker_inbox):
        for evt_id, payload, chat_id in broker_inbox:
            if evt_id in self.consumed_events:
                self.deduplicated_count += 1
            else:
                self.consumed_events[evt_id] = payload