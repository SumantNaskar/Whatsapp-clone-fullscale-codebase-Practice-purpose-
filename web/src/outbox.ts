/** What the user has sent and the server hasn't confirmed. The same idea as the server's outbox: write it down
 * first, then try until it is confirmed. Trying again is safe, because the server recognises client_msg_id.
 *
 * Only one is on its way at a time. If the second of two messages were accepted while the first is refused for
 * going too fast, they would change places.
 */
import type { Envelope, Reference } from "./types";

export type Outgoing = { client_msg_id: string; type: string; chat_id: number; content?: string; reply_to?: Reference | null; [more: string]: unknown };

/** The server answers within milliseconds. After this long, the connection must be broken. */
const ACK_MS = 10_000;

type Hooks = {
  send: (envelope: Outgoing) => boolean;
  onAck: (envelope: Outgoing, ack: Reference) => void;
  onRefused: (envelope: Outgoing, reason: string) => void;
  onSilence: () => void;
  save: (queue: Outgoing[]) => void;
};

export class Outbox {
  private inFlight = false;
  private open = false;
  private timer?: ReturnType<typeof setTimeout>;

  constructor(private queue: Outgoing[], private hooks: Hooks) {}

  add(envelope: Outgoing) {
    this.queue.push(envelope);
    this.hooks.save(this.queue);
    this.next();
  }

  /** After connecting. Whatever was on its way may or may not have arrived, so it goes again. */
  connected() {
    this.inFlight = false;
    this.open = true;
    this.next();
  }

  disconnected() {
    this.open = false;
    clearTimeout(this.timer);
  }

  private next = () => {
    const first = this.queue[0];
    if (!first || this.inFlight || !this.open) return;
    if (!this.hooks.send(first)) return;
    this.inFlight = true;
    clearTimeout(this.timer);
    this.timer = setTimeout(this.hooks.onSilence, ACK_MS);
  };

  /** Returns false if this answer isn't about anything we sent. */
  answered(answer: Extract<Envelope, { type: "ACK" | "ERROR" }>): boolean {
    const first = this.queue[0];
    if (!first || first.client_msg_id !== answer.client_msg_id) return false;
    this.inFlight = false;
    clearTimeout(this.timer);
    if (answer.type === "ERROR" && answer.retry_after_ms !== undefined) {
      this.timer = setTimeout(this.next, answer.retry_after_ms); // too fast, so it keeps its place in the queue
      return true;
    }
    this.queue.shift();
    this.hooks.save(this.queue);
    if (answer.type === "ACK") this.hooks.onAck(first, answer);
    else this.hooks.onRefused(first, answer.detail);
    this.next();
    return true;
  }
}
