/** Everything the screens show, and how it changes. Pure functions: no network, no clock, no browser. */
import { compare } from "./order";
import type { Blocked, Chat, Member, Message } from "./types";

export type History = {
  messages: Message[]; // oldest first
  complete: boolean; // nothing older is left on the server
};

export type State = {
  chats: Chat[] | null; // null until loaded; the most recently active first
  open: number | null;
  histories: Record<number, History>;
  members: Record<number, Member[]>;
  blocked: Blocked[];
};

export const EMPTY: State = { chats: null, open: null, histories: {}, members: {}, blocked: [] };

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
