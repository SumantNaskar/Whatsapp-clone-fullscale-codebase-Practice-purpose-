import { expect, test } from "vitest";
import { compare } from "./order";
import { addMessage, advance, EMPTY, merge, progress, replaceMessage, setHistory, type State } from "./state";
import type { Chat, Message } from "./types";

/** A message sent n steps of 100 nanoseconds after the first. All within one millisecond. */
function message(n: number, change: Partial<Message> = {}): Message {
  return {
    chat_id: 1, message_id: `${(0xf0000000 + n).toString(16)}-023a-11f2-9f3d-28c69102f3e7`, sender_id: 2, content: `m${n}`,
    sent_at: "2026-12-27T21:00:00.000Z", edited_at: null, deleted: false, hidden: false, reply_to: null, reactions: {}, ...change,
  };
}
const chat: Chat = { id: 1, kind: "group", title: "G", created_at: "", other: null, role: "member", can_post: true, last_message: message(1), unread: 1 };
const start: State = setHistory({ ...EMPTY, chats: [{ ...chat, id: 9 }, chat] }, 1, { messages: [message(1)] });

test("messages of one millisecond are ordered by the time inside their ids", () => {
  // The low digits of the time come first in the text, so comparing texts gives the wrong order
  const earlier = "ffffffff-023a-11f2-9f3d-28c69102f3e7", later = "00000000-023b-11f2-9f3d-28c69102f3e7";
  expect(compare(earlier, later)).toBe(-1);
  expect(merge([message(3), message(1)], [message(2)]).map((m) => m.content)).toEqual(["m1", "m2", "m3"]);
});

test("a new message is counted, shown and moves its chat to the top", () => {
  const state = addMessage(start, message(2), 1, false);
  expect(state.chats!.map((c) => [c.id, c.unread])).toEqual([[1, 2], [9, 1]]);
  expect(state.histories[1]!.messages).toHaveLength(2);
  expect(addMessage(state, message(2), 1, false)).toEqual(state); // the same one again
  expect(addMessage(start, message(2, { sender_id: 1 }), 1, false).chats![0]!.unread).toBe(1); // my own
  expect(addMessage(start, message(2), 1, true).chats![0]!.unread).toBe(0); // I'm looking at it
});

test("an update replaces what is known and adds nothing that isn't", () => {
  const edited = replaceMessage(start, message(1, { content: "new" }));
  expect(edited.histories[1]!.messages[0]!.content).toBe("new");
  expect(edited.chats![1]!.last_message!.content).toBe("new");
  expect(replaceMessage(start, message(7))).toBe(start);
});

test("receipts never move a mark back", () => {
  const forward = advance(start, 1, 2, "read", message(5).message_id);
  expect(advance(forward, 1, 2, "read", message(3).message_id)).toBe(forward);
});

test("ticks wait for everyone, except those who joined later", () => {
  const mine = message(5, { sender_id: 1 });
  const members = [1, 2, 3, 4].map((user_id) => ({
    user_id, username: "", role: "member" as const, joined_at: user_id === 4 ? "2026-12-28T00:00:00Z" : "2026-01-01T00:00:00Z",
  }));
  const at = (n: number) => message(n).message_id;
  expect(progress(mine, members, {})).toBe("sent");
  expect(progress(mine, members, { 2: { read: at(5) }, 3: { delivered: at(4) } })).toBe("sent");
  expect(progress(mine, members, { 2: { read: at(5) }, 3: { delivered: at(6) } })).toBe("delivered");
  expect(progress(mine, members, { 2: { read: at(5) }, 3: { read: at(6) } })).toBe("read");
});
