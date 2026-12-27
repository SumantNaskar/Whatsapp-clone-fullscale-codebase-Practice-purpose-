"""Who has received and read what.

Each member has two marks per chat, "delivered up to" and "read up to". A mark covers everything before
it, so a group of 200 people stores 200 rows, however many messages they exchange. Marks only move
forward, so receipts may arrive late, twice or in any order.
"""
from app.cassandra_db import advance_receipt, get_chat_history, get_message, get_receipts, message_position
from app.events import utc, utc_iso

# After a long absence, the authors of only this many messages are told. The others see it when they next look
NOTIFY_WITHIN = 200

def _reached(receipt, mark:str):
    message_id = getattr(receipt, mark+"_id")
    return -1 if message_id is None else message_position(message_id)

def show_receipts(chat_id:int, member_ids):
    """Every member's marks. A client works out the ticks for all messages on the screen from these."""
    def show(receipt, mark):
        message_id = getattr(receipt, mark+"_id")
        return message_id and {"msg_id": str(message_id), "sent_at": utc_iso(getattr(receipt, mark+"_sent_at"))}
    return [{"user_id": r.user_id, "delivered_upto": show(r, "delivered"), "read_upto": show(r, "read")}
            for r in get_receipts(chat_id) if r.user_id in member_ids]

def message_info(message, joined:dict):
    """For one message: who has read it, who has only received it, and who has neither.
    joined maps each member to the time they joined, because newcomers can't see older messages."""
    marks = {r.user_id: r for r in get_receipts(message.chat_id)}
    position = message_position(message.message_id)
    info = {"read": [], "delivered": [], "waiting": []}
    for user_id, since in joined.items():
        if user_id == message.sender_id or utc(since) > utc(message.sent_at):
            continue
        receipt = marks.get(user_id)
        if receipt and _reached(receipt, "read") >= position:
            info["read"].append(user_id)
        elif receipt and _reached(receipt, "delivered") >= position:
            info["delivered"].append(user_id)
        else:
            info["waiting"].append(user_id)
    return info

def record_receipt(chat_id:int, user_id:int, status:str, message_id, sent_at):
    """Returns the ids of everyone whose messages this newly covers, so that they can be told."""
    # A write to Cassandra never checks anything, so look first: a client could name a message that doesn't exist
    message = get_message(chat_id, message_id, sent_at)
    if message is None:
        return set()
    mark = "read" if status == "READ" else "delivered"
    before = next(iter(get_receipts(chat_id, user_id)), None)
    reached = -1 if before is None else _reached(before, mark)
    if message_position(message_id) <= reached:
        return set()
    advance_receipt(chat_id, user_id, status, message_id, message.sent_at)

    # The messages between the old mark and the new one can have several authors
    since = getattr(before, mark+"_sent_at") if reached >= 0 else None
    earlier = get_chat_history(chat_id, NOTIFY_WITHIN, since, before=message.sent_at, before_id=message_id)
    newly_covered = [message, *(m for m in earlier if message_position(m.message_id) > reached)]
    return {m.sender_id for m in newly_covered} - {user_id}
