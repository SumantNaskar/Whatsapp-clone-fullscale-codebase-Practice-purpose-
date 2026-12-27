/** Holds the state, and does what changes it. The screens read it with useStore and call its methods. */
import { createContext, useContext, useSyncExternalStore } from "react";
import { api } from "./api";
import { Cursors } from "./cursors";
import { compare } from "./order";
import { Outbox, type Outgoing } from "./outbox";
import { Connection, type Status } from "./socket";
import { addMessage, advance, advanceAll, EMPTY, merge, replaceMessage, setHistory, setTyping, updateChat, type Pending, type State } from "./state";
import type { Blocked, Chat, Envelope, Marks, Member, Message, Reference } from "./types";

const PAGE = 30;
const TYPING_MS = 5000; // the dots disappear unless another notice comes
const TYPING_EVERY_MS = 3000;

/** Every tab is a device of its own, or the server would send each message to only one of them. */
function deviceId() {
  let id = sessionStorage.getItem("device");
  if (!id) sessionStorage.setItem("device", (id = `web-${crypto.randomUUID()}`));
  return id;
}

const asPending = ({ client_msg_id, chat_id, content, reply_to }: Outgoing): Pending => ({ client_msg_id, chat_id, content: content!, reply_to: reply_to ?? null });
const reference = (message: Message): Reference => ({ msg_id: message.message_id, sent_at: message.sent_at });

export class Store {
  state: State = EMPTY;
  private listeners = new Set<() => void>();
  private connection?: Connection;
  private loadingOlder = new Set<number>();
  private typingTimers = new Map<string, ReturnType<typeof setTimeout>>();
  private lastTyped = 0;
  private cursors = new Cursors();
  private outbox: Outbox;
  // When a message last changed by a live event, in steps of a counter. See fetchPage
  private changed = new Map<string, number>();
  private clock = 0;
  // The latest live messages. One can arrive while its chat is still loading, too late to be in the answer
  private recent: Message[] = [];

  constructor(readonly me: { id: number; name: string }) {
    // Reloading the page mustn't lose what is still waiting. It stays with this tab
    const key = `outbox:${me.id}`;
    const saved: Outgoing[] = JSON.parse(sessionStorage.getItem(key) ?? "[]");
    this.state = { ...EMPTY, pending: saved.filter((e) => e.type === "MESSAGE").map(asPending) };
    this.outbox = new Outbox(saved, {
      send: (envelope) => this.connection?.send(envelope) ?? false,
      onAck: this.confirmed,
      onRefused: this.refused,
      onSilence: () => this.connection?.lost(),
      save: (queue) => sessionStorage.setItem(key, JSON.stringify(queue)),
    });
  }

  subscribe = (tell: () => void) => {
    this.listeners.add(tell);
    return () => this.listeners.delete(tell);
  };
  get = () => this.state;

  private set(state: State) {
    if (state === this.state) return;
    this.state = state;
    this.listeners.forEach((tell) => tell());
  }

  start() {
    this.connection = new Connection(deviceId(), this.receive, this.onStatus);
    this.connection.start();
    document.addEventListener("visibilitychange", this.lookedAt);
    this.loadBlocked().catch(() => {});
  }

  stop() {
    this.connection?.stop();
    document.removeEventListener("visibilitychange", this.lookedAt);
  }

  /** Take the connection back from another tab, or stop waiting for the next attempt. */
  reconnect() {
    this.connection?.tryNow();
  }

  private onStatus = (connection: Status) => {
    if (connection !== "online") {
      this.cursors.disconnected();
      this.outbox.disconnected();
    }
    this.set({ ...this.state, connection });
  };

  dismiss() {
    this.set({ ...this.state, notice: null });
  }

  // ---- Loading

  async loadChats() {
    const chats = await api<Chat[]>("GET", "/me/chats");
    for (const chat of chats) {
      if (chat.kind === "channel") chat.unread = await this.countChannel(chat);
      // What I've just read may not have reached the server when it counted
      else if (chat.last_message && this.hasRead(chat.id, chat.last_message.message_id)) chat.unread = 0;
      if (chat.unread && chat.kind !== "channel") this.sendReceipt(chat.id, "DELIVERED", chat.last_message!);
    }
    // Events up to here are part of what was loaded
    for (const chat of chats) this.cursors.begin(chat.id, chat.last_message?.sent_at ?? chat.created_at);
    this.set({ ...this.state, chats });
    this.lookedAt();
  }

  async loadBlocked() {
    // Never await inside set(): it would copy the state from before the wait, and undo what happened meanwhile
    const blocked = await api<Blocked[]>("GET", "/me/blocks");
    this.set({ ...this.state, blocked });
  }

  async loadMembers(chatId: number) {
    const members = await api<Member[]>("GET", `/chats/${chatId}/members`);
    this.set({ ...this.state, members: { ...this.state.members, [chatId]: members } });
  }

  async loadReceipts(chatId: number) {
    const receipts = await api<Marks[]>("GET", `/chats/${chatId}/receipts`);
    this.set(advanceAll(this.state, chatId, receipts));
  }

  async open(chatId: number | null) {
    this.set({ ...this.state, open: chatId });
    if (chatId === null) return;
    const chat = this.state.chats?.find((c) => c.id === chatId);
    const social = chat && chat.kind !== "channel"; // channels keep no receipts, and don't say who reads them
    await Promise.all([this.loadNewest(chatId), social && this.loadMembers(chatId), social && this.loadReceipts(chatId)]);
    this.lookedAt();
  }

  /** A page of history, which may be older than what we've heard meanwhile: the server read it before it
   * answered, and an edit can overtake the answer. So whatever changed since we asked keeps its live form. */
  private async fetchPage(chatId: number, query: Record<string, string> = {}): Promise<Message[]> {
    const asked = this.clock;
    const page = await api<Message[]>("GET", `/chats/${chatId}/messages?${new URLSearchParams({ limit: `${PAGE}`, ...query })}`);
    const known = new Map(this.state.histories[chatId]?.messages.map((m) => [m.message_id, m]));
    return page.map((m) => ((this.changed.get(m.message_id) ?? 0) > asked && known.get(m.message_id)) || m);
  }

  async loadNewest(chatId: number) {
    const page = await this.fetchPage(chatId);
    const newest = page.at(-1);
    // Everything else is replaced: after a gap, the old pages and this one may not touch
    const known = [...this.recent.filter((m) => m.chat_id === chatId), ...(this.state.histories[chatId]?.messages ?? [])];
    const since = known.filter((m) => !newest || compare(m.message_id, newest.message_id) > 0);
    this.set(setHistory(this.state, chatId, { messages: merge(page, since), complete: page.length < PAGE }));
  }

  async loadOlder(chatId: number) {
    const history = this.state.histories[chatId];
    const oldest = history?.messages[0];
    // Scrolling asks many times a second. One page at a time
    if (!oldest || history.complete || this.loadingOlder.has(chatId)) return;
    this.loadingOlder.add(chatId);
    try {
      const page = await this.fetchPage(chatId, { before: oldest.sent_at, before_id: oldest.message_id });
      const now = this.state.histories[chatId]?.messages ?? [];
      // The list may have been replaced meanwhile, and this page would leave a hole in the new one
      if (now[0]?.message_id !== oldest.message_id) return;
      this.set(setHistory(this.state, chatId, { messages: merge(page, now), complete: page.length < PAGE }));
    } finally {
      this.loadingOlder.delete(chatId);
    }
  }

  /** The original of a reply, if it's further back than we have loaded. */
  async loadQuote(chatId: number, { msg_id, sent_at }: Reference) {
    if (msg_id in this.state.quotes) return;
    const quote = await api<Message>("GET", `/chats/${chatId}/messages/${msg_id}?${new URLSearchParams({ sent_at })}`).catch(() => null);
    this.set({ ...this.state, quotes: { ...this.state.quotes, [msg_id]: quote } });
  }

  async block(userId: number, blocked: boolean) {
    await api(blocked ? "PUT" : "DELETE", `/users/${userId}/block`);
    await Promise.all([this.loadBlocked(), this.loadChats()]);
    // What the blocked person said since then is hidden now, or visible again
    if (this.state.open !== null) await this.loadNewest(this.state.open);
  }

  // ---- What the server tells us

  private receive = (envelope: Envelope) => {
    if ("event_id" in envelope && !this.cursors.take(envelope)) return;
    switch (envelope.type) {
      case "READY":
        this.onReady().catch(() => this.connection?.lost());
        break;
      case "SYNC_DONE":
        this.onSynced(envelope);
        break;
      case "MESSAGE":
        this.onMessage(envelope);
        break;
      case "MESSAGE_UPDATED":
        this.changed.set(envelope.message_id, ++this.clock);
        this.set(replaceMessage(setTyping(this.state, envelope.chat_id, envelope.by, false), envelope));
        break;
      case "GROUP_UPDATE":
        this.loadChats().catch(() => {});
        if (this.state.members[envelope.chat_id]) this.loadMembers(envelope.chat_id).catch(() => {});
        break;
      case "RECEIPT":
        this.set(advance(this.state, envelope.chat_id, envelope.user_id, envelope.status === "READ" ? "read" : "delivered", envelope.upto.msg_id));
        break;
      case "RECEIPTS":
        this.set(advanceAll(this.state, envelope.chat_id, envelope.receipts));
        break;
      case "TYPING":
        this.showTyping(envelope.chat_id, envelope.user_id);
        break;
      case "ACK":
        this.outbox.answered(envelope);
        break;
      case "ERROR":
        // Without an id it can only be about SYNC, which costs as much as several messages
        if (!this.outbox.answered(envelope) && envelope.retry_after_ms !== undefined && !this.cursors.isSynced) {
          setTimeout(() => this.connection?.send(this.cursors.request()), envelope.retry_after_ms);
        }
        break;
    }
  };

  private async onReady() {
    // First what we have loaded, then what happened since. The other way round there would be a gap in between
    if (!this.state.chats) await this.loadChats();
    // The oldest unconfirmed message goes before SYNC. If it had arrived, its ACK comes first and gives it its
    // id. Otherwise SYNC would bring it as an unknown message, and it would be on the screen twice
    this.outbox.connected();
    this.connection?.send(this.cursors.request());
  }

  private onSynced(envelope: Extract<Envelope, { type: "SYNC_DONE" }>) {
    this.cursors.done(envelope);
    this.loadChats().catch(() => {});
    // Away for longer than the server keeps its log
    for (const chatId of envelope.reload) if (this.state.histories[chatId]) this.loadNewest(chatId).catch(() => {});
  }

  private onMessage(message: Message) {
    const chat = this.state.chats?.find((c) => c.id === message.chat_id);
    if (!chat) {
      this.loadChats().catch(() => {}); // somebody has just started a chat with us
      return;
    }
    const seen = this.isOnScreen(message.chat_id);
    this.show(message, seen);
    if (seen) this.lookedAt();
    else if (chat.kind !== "channel" && message.sender_id !== this.me.id) this.sendReceipt(chat.id, "DELIVERED", message);
  }

  private show(message: Message, seen: boolean) {
    this.recent = [...this.recent.slice(-200), message];
    this.set(addMessage(this.state, message, this.me.id, seen));
  }

  private showTyping(chatId: number, userId: number) {
    const key = `${chatId}:${userId}`;
    clearTimeout(this.typingTimers.get(key));
    this.typingTimers.set(key, setTimeout(() => this.set(setTyping(this.state, chatId, userId, false)), TYPING_MS));
    this.set(setTyping(this.state, chatId, userId, true));
  }

  // ---- Receipts

  private isOnScreen(chatId: number) {
    return this.state.open === chatId && document.visibilityState === "visible";
  }

  private hasRead(chatId: number, messageId: string) {
    const mark = this.state.receipts[chatId]?.[this.me.id]?.read;
    return mark !== undefined && compare(mark, messageId) >= 0;
  }

  /** The open chat has been read up to its latest message, if anybody is looking. */
  private lookedAt = () => {
    const chatId = this.state.open;
    if (chatId === null || !this.isOnScreen(chatId)) return;
    const chat = this.state.chats?.find((c) => c.id === chatId);
    const messages = this.state.histories[chatId]?.messages;
    if (!chat || !messages) return;
    if (chat.kind === "channel") {
      const newest = messages.at(-1);
      if (newest) localStorage.setItem(this.seenKey(chatId), newest.message_id);
    } else {
      const newest = messages.findLast((m) => m.sender_id !== this.me.id);
      if (newest && !this.hasRead(chatId, newest.message_id)) this.sendReceipt(chatId, "READ", newest);
    }
    if (chat.unread) this.set(updateChat(this.state, chatId, { unread: 0 }));
  };

  private sendReceipt(chatId: number, status: "DELIVERED" | "READ", message: Message) {
    const kind = status === "READ" ? "read" : "delivered";
    const before = this.state.receipts[chatId]?.[this.me.id]?.[kind];
    if (before && compare(message.message_id, before) <= 0) return;
    // A receipt covers everything before it, and until SYNC_DONE something before it may be missing
    if (!this.cursors.isSynced) return;
    if (this.connection?.send({ type: "RECEIPT", chat_id: chatId, status, ...reference(message) })) {
      this.set(advance(this.state, chatId, this.me.id, kind, message.message_id));
    }
  }

  /** The server keeps no read marks for a channel's many readers, so this browser remembers them. */
  private seenKey(chatId: number) {
    return `seen:${this.me.id}:${chatId}`;
  }

  private async countChannel(chat: Chat): Promise<number> {
    const newest = chat.last_message;
    if (!newest || chat.can_post) return 0;
    const seen = localStorage.getItem(this.seenKey(chat.id));
    if (!seen) {
      // Just subscribed. The posts from before aren't news
      localStorage.setItem(this.seenKey(chat.id), newest.message_id);
      return 0;
    }
    if (compare(newest.message_id, seen) <= 0) return 0;
    const page = await api<Message[]>("GET", `/chats/${chat.id}/messages?limit=100`);
    return page.filter((m) => compare(m.message_id, seen) > 0 && !m.deleted).length;
  }

  // ---- What the user does

  /** Shows the message at once, and sends it now or when we're connected again. */
  sendMessage(chatId: number, content: string, replyTo: Reference | null) {
    const envelope = { type: "MESSAGE", chat_id: chatId, content, reply_to: replyTo, client_msg_id: crypto.randomUUID() };
    this.set({ ...this.state, pending: [...this.state.pending, asPending(envelope)] });
    this.outbox.add(envelope);
  }

  /** The server has it. From now on it is a message like any other, under the id the server gave it. */
  private confirmed = (sent: Outgoing, { msg_id, sent_at }: Reference) => {
    if (sent.type !== "MESSAGE") return;
    const message = {
      chat_id: sent.chat_id, message_id: msg_id, sender_id: this.me.id, content: sent.content!, sent_at, edited_at: null,
      deleted: false, hidden: false, reply_to: sent.reply_to ?? null, reactions: {},
    };
    // Both in one step, so that it's never on the screen twice, or not at all
    this.state = withoutPending(this.state, sent.client_msg_id);
    this.show(message, true);
  };

  private refused = (sent: Outgoing, reason: string) => {
    if (sent.type !== "MESSAGE") this.set({ ...this.state, notice: reason });
    else this.set({ ...this.state, pending: this.state.pending.map((p) => (p.client_msg_id === sent.client_msg_id ? { ...p, refused: reason } : p)) });
  };

  retry(pending: Pending) {
    this.discard(pending);
    this.sendMessage(pending.chat_id, pending.content, pending.reply_to);
  }

  discard(pending: Pending) {
    this.set(withoutPending(this.state, pending.client_msg_id));
  }

  // These show when the server says so, because the message may have changed meanwhile, or it may refuse
  edit(message: Message, content: string) {
    this.change(message, { type: "EDIT", content });
  }
  remove(message: Message) {
    this.change(message, { type: "DELETE" });
  }
  react(message: Message, emoji: string | null) {
    this.change(message, { type: "REACTION", emoji });
  }
  private change(message: Message, what: { type: string } & Record<string, unknown>) {
    this.outbox.add({ ...what, chat_id: message.chat_id, ...reference(message), client_msg_id: crypto.randomUUID() });
  }

  /** Called at every keystroke, and tells the others now and then. */
  typed(chatId: number) {
    if (Date.now() - this.lastTyped < TYPING_EVERY_MS) return;
    this.lastTyped = Date.now();
    this.connection?.send({ type: "TYPING", chat_id: chatId });
  }
}

function withoutPending(state: State, clientId: string): State {
  return { ...state, pending: state.pending.filter((p) => p.client_msg_id !== clientId) };
}

export const StoreContext = createContext<Store>(null!);

export function useStore(): [State, Store] {
  const store = useContext(StoreContext);
  return [useSyncExternalStore(store.subscribe, store.get), store];
}
