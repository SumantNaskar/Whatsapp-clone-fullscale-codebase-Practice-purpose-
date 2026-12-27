/** Holds the state, and does what changes it. The screens read it with useStore and call its methods. */
import { createContext, useContext, useSyncExternalStore } from "react";
import { api } from "./api";
import { EMPTY, merge, setHistory, type State } from "./state";
import type { Blocked, Chat, Member, Message } from "./types";

const PAGE = 30;

export class Store {
  state: State = EMPTY;
  private listeners = new Set<() => void>();
  private loadingOlder = new Set<number>();

  constructor(readonly me: { id: number; name: string }) {}

  subscribe = (tell: () => void) => {
    this.listeners.add(tell);
    return () => this.listeners.delete(tell);
  };
  get = () => this.state;

  protected set(state: State) {
    if (state === this.state) return;
    this.state = state;
    this.listeners.forEach((tell) => tell());
  }

  async start() {
    await Promise.all([this.loadChats(), this.loadBlocked()]);
  }

  async loadChats() {
    const chats = await api<Chat[]>("GET", "/me/chats");
    this.set({ ...this.state, chats });
  }

  async loadBlocked() {
    this.set({ ...this.state, blocked: await api<Blocked[]>("GET", "/me/blocks") });
  }

  async loadMembers(chatId: number) {
    const members = await api<Member[]>("GET", `/chats/${chatId}/members`);
    this.set({ ...this.state, members: { ...this.state.members, [chatId]: members } });
  }

  async open(chatId: number | null) {
    this.set({ ...this.state, open: chatId });
    if (chatId === null) return;
    const chat = this.state.chats?.find((c) => c.id === chatId);
    await Promise.all([this.loadNewest(chatId), chat && chat.kind !== "channel" && this.loadMembers(chatId)]);
  }

  async loadNewest(chatId: number) {
    const page = await api<Message[]>("GET", `/chats/${chatId}/messages?limit=${PAGE}`);
    this.set(setHistory(this.state, chatId, { messages: page, complete: page.length < PAGE }));
  }

  async loadOlder(chatId: number) {
    const history = this.state.histories[chatId];
    const oldest = history?.messages[0];
    // Scrolling asks many times a second. One page at a time
    if (!oldest || history.complete || this.loadingOlder.has(chatId)) return;
    this.loadingOlder.add(chatId);
    try {
      const before = new URLSearchParams({ limit: `${PAGE}`, before: oldest.sent_at, before_id: oldest.message_id });
      const page = await api<Message[]>("GET", `/chats/${chatId}/messages?${before}`);
      const now = this.state.histories[chatId]?.messages ?? [];
      this.set(setHistory(this.state, chatId, { messages: merge(page, now), complete: page.length < PAGE }));
    } finally {
      this.loadingOlder.delete(chatId);
    }
  }

  async block(userId: number, blocked: boolean) {
    await api(blocked ? "PUT" : "DELETE", `/users/${userId}/block`);
    await Promise.all([this.loadBlocked(), this.loadChats()]);
    // What the blocked person said since then is hidden now, or visible again
    if (this.state.open !== null) await this.loadNewest(this.state.open);
  }
}

export const StoreContext = createContext<Store>(null!);

export function useStore(): [State, Store] {
  const store = useContext(StoreContext);
  return [useSyncExternalStore(store.subscribe, store.get), store];
}
