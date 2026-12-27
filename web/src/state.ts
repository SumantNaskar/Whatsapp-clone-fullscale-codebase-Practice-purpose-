/** Everything the screens show, and how it changes. Pure functions: no network, no clock, no browser. */
import { compare } from "./order";
import type { Status } from "./socket";
import type { Blocked, Chat, Marks, Member, Message, Reference } from "./types";

export type History = {
  messages: Message[]; // oldest first
  complete: boolean; // nothing older is left on the server
};

/** How far somebody has got in a chat: the ids of the last message they received and read. */
export type Reached = { delivered?: string; read?: string };

/** refused: why the server didn't take it. The user can try again or give up. */
export type Pending = { client_msg_id: string; chat_id: number; content: string; reply_to: Reference | null; refused?: string };

export type State = {
  chats: Chat[] | null; // null until loaded; the most recently active first
  open: number | null;
  histories: Record<number, History>;
  members: Record<number, Member[]>;
  receipts: Record<number, Record<number, Reached>>; // chat, person
  typing: Record<number, number[]>; // chat, who is typing there
  quotes: Record<string, Message | null>; // messages that replies refer to, and that aren't on the screen
  blocked: Blocked[];
  pending: Pending[]; // my messages that the server hasn't confirmed, in the order I wrote them
  connection: Status;
  notice: string | null; // something that went wrong, for the user to read
};

export const EMPTY: State = {
  chats: null, open: null, histories: {}, members: {}, receipts: {}, typing: {}, quotes: {}, blocked: [], pending: [], connection: "connecting", notice: null,
};

export function merge(known: Message[], incoming: Message[]): Message[] {
  const byId = new Map(known.map((m) => [m.message_id, m]));
  for (const message of incoming) byId.set(message.message_id, message);
  return [...byId.values()].sort((a, b) => compare(a.message_id, b.message_id));
}

export function setHistory(state: State, chatId: number, change: Partial<History>): State {
  const now = state.histories[chatId] ?? { messages: [], complete: false };
  return { ...state, histories: { ...state.histories, [chatId]: { ...now, ...change } } };
}

export function updateChat(state: State, chatId: number, change: Partial<Chat>): State {
  return { ...state, chats: state.chats && state.chats.map((c) => (c.id === chatId ? { ...c, ...change } : c)) };
}

/** A new message, from anyone. seen: it appears on the screen in front of the user. */
export function addMessage(state: State, message: Message, me: number, seen: boolean): State {
  const id = message.chat_id;
  const history = state.histories[id];
  if (history && !history.messages.some((m) => m.message_id === message.message_id)) {
    state = setHistory(state, id, { messages: merge(history.messages, [message]) });
  }
  state = setTyping(state, id, message.sender_id, false);
  const chat = state.chats?.find((c) => c.id === id);
  // Older than what the list already shows: it was counted when the list was loaded
  if (!chat || (chat.last_message && compare(message.message_id, chat.last_message.message_id) <= 0)) return state;
  const unread = seen ? 0 : (chat.unread ?? 0) + (message.sender_id === me || message.hidden ? 0 : 1);
  const updated = { ...chat, last_message: message, unread };
  return { ...state, chats: [updated, ...state.chats!.filter((c) => c.id !== id)] };
}

/** An edit, deletion or reaction. It carries the whole message, so nothing has to be worked out. */
export function replaceMessage(state: State, message: Message): State {
  const { chat_id, message_id } = message;
  const history = state.histories[chat_id];
  // Unknown means that it's further back than we have loaded. It will be loaded in its new form
  if (history?.messages.some((m) => m.message_id === message_id)) {
    state = setHistory(state, chat_id, { messages: merge(history.messages, [message]) });
  }
  if (message_id in state.quotes) state = { ...state, quotes: { ...state.quotes, [message_id]: message } };
  const last = state.chats?.find((c) => c.id === chat_id)?.last_message;
  return last?.message_id === message_id ? updateChat(state, chat_id, { last_message: message }) : state;
}

/** Marks only move forward, so receipts can come late, twice, or in any order. */
export function advance(state: State, chatId: number, userId: number, kind: keyof Reached, messageId: string): State {
  const chat = state.receipts[chatId] ?? {};
  const before = chat[userId]?.[kind];
  if (before && compare(messageId, before) <= 0) return state;
  return { ...state, receipts: { ...state.receipts, [chatId]: { ...chat, [userId]: { ...chat[userId], [kind]: messageId } } } };
}

export function advanceAll(state: State, chatId: number, all: Marks[]): State {
  for (const marks of all) {
    if (marks.delivered_upto) state = advance(state, chatId, marks.user_id, "delivered", marks.delivered_upto.msg_id);
    if (marks.read_upto) state = advance(state, chatId, marks.user_id, "read", marks.read_upto.msg_id);
  }
  return state;
}

export function setTyping(state: State, chatId: number, userId: number, typing: boolean): State {
  const now = state.typing[chatId] ?? [];
  if (now.includes(userId) === typing) return state;
  return { ...state, typing: { ...state.typing, [chatId]: typing ? [...now, userId] : now.filter((id) => id !== userId) } };
}

/** What the ticks under my own message say. In a group, delivered or read means by everyone it was meant for. */
export function progress(message: Message, members: Member[] = [], receipts: Record<number, Reached> = {}): "sent" | "delivered" | "read" {
  // People who joined later can't see it, and would keep it from ever being read
  const readers = members.filter((m) => m.user_id !== message.sender_id && Date.parse(m.joined_at) <= Date.parse(message.sent_at));
  const everyone = (kinds: (keyof Reached)[]) =>
    readers.length > 0 && readers.every((m) => kinds.some((kind) => {
      const mark = receipts[m.user_id]?.[kind];
      return mark !== undefined && compare(mark, message.message_id) >= 0;
    }));
  // Who has read it has certainly received it, even if that receipt got lost
  return everyone(["read"]) ? "read" : everyone(["read", "delivered"]) ? "delivered" : "sent";
}
