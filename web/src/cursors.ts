/** How far this device has got in each chat's log, for asking what it missed. */
import type { Envelope } from "./types";

export class Cursors {
  private positions: Record<number, string> = {};
  private ahead: Record<number, string> = {};
  private seen = new Set<string>();
  private synced = false;

  /** Where a chat stood when it was loaded. A cursor that exists is better. */
  begin(chatId: number, at: string) {
    this.positions[chatId] ??= at;
  }

  /** After reconnecting, and until SYNC_DONE, live events overtake missed ones. If the positions followed them
   * and the connection broke again, the missed ones would be skipped for good. So they stay where they are. */
  disconnected() {
    this.synced = false;
    this.ahead = {};
  }

  request() {
    return { type: "SYNC", cursors: this.positions };
  }

  /** Returns false for an event that was here before. Repeats are normal: SYNC starts a little early on purpose. */
  take(event: { event_id: string; at: string; chat_id: number }): boolean {
    move(this.synced ? this.positions : this.ahead, event.chat_id, event.at);
    if (this.seen.has(event.event_id)) return false;
    this.seen.add(event.event_id);
    return true;
  }

  done({ left }: Extract<Envelope, { type: "SYNC_DONE" }>) {
    this.synced = true;
    for (const [chatId, at] of Object.entries(this.ahead)) move(this.positions, Number(chatId), at);
    for (const chatId of left) delete this.positions[chatId];
  }

  get isSynced() {
    return this.synced;
  }
}

function move(positions: Record<number, string>, chatId: number, at: string) {
  const now = positions[chatId];
  if (!now || Date.parse(at) > Date.parse(now)) positions[chatId] = at;
}
