/** A connection that comes back.
 *
 * A socket can be dead without either side knowing: a laptop sleeps, a phone changes networks. Nothing arrives
 * and nothing reports an error. So we ask regularly, and silence means that we connect again.
 */
import { getSession, refresh } from "./session";
import type { Envelope } from "./types";

export type Status = "connecting" | "online" | "replaced";

const PING_MS = 20_000; // the server forgets a device that is silent for 60 seconds
const ANSWER_MS = 8_000;
const SLEPT_MS = 50_000;

/** How long to wait before the nth attempt. Doubling spares a server in trouble. The random part spreads clients
 * out: they all lost the same gateway at the same moment, and would otherwise all come back together too. */
export function backoff(attempt: number, random = Math.random): number {
  const longest = Math.min(30_000, 500 * 2 ** attempt);
  return longest / 2 + (random() * longest) / 2;
}

/** Browsers slow down the timers of a tab in the background, to one tick a minute. That is too slow for the
 * server, which would stop sending us messages although the socket is open. Timers in a worker keep their pace. */
function steadyTimer(tick: () => void): () => void {
  const code = URL.createObjectURL(new Blob([`setInterval(() => postMessage(0), ${PING_MS})`]));
  const worker = new Worker(code);
  URL.revokeObjectURL(code);
  worker.onmessage = tick;
  return () => worker.terminate();
}

export class Connection {
  private socket: WebSocket | null = null;
  private attempt = 0;
  private retry?: ReturnType<typeof setTimeout>;
  private answer?: ReturnType<typeof setTimeout>;
  private lastTick = Date.now();
  private stopTimer?: () => void;

  constructor(private deviceId: string, private onEnvelope: (e: Envelope) => void, private onStatus: (status: Status) => void) {}

  start() {
    this.stopTimer = steadyTimer(this.tick);
    addEventListener("online", this.tryNow);
    addEventListener("offline", this.check);
    this.open();
  }

  stop() {
    this.stopTimer?.();
    removeEventListener("online", this.tryNow);
    removeEventListener("offline", this.check);
    clearTimeout(this.retry);
    this.drop();
  }

  send(envelope: object): boolean {
    if (this.socket?.readyState !== WebSocket.OPEN) return false;
    this.socket.send(JSON.stringify(envelope));
    return true;
  }

  /** Reconnect at once, for example because the network is back or the user asks for it. */
  tryNow = () => {
    this.attempt = 0;
    clearTimeout(this.retry);
    this.open();
  };

  /** This connection can't be trusted any more. */
  lost = () => {
    this.drop();
    this.onStatus("connecting");
    clearTimeout(this.retry);
    this.retry = setTimeout(() => this.open(), backoff(this.attempt++));
  };

  private open() {
    this.drop();
    this.onStatus("connecting");
    const token = getSession()?.access_token;
    if (!token) return;
    const socket = (this.socket = new WebSocket(`${location.origin.replace("http", "ws")}/ws`));
    this.expectAnswer(); // also limits how long connecting may take
    // Not in the address, because addresses end up in logs
    socket.onopen = () => this.send({ type: "AUTH", token, device_id: this.deviceId });
    socket.onmessage = (event) => {
      clearTimeout(this.answer); // whatever it says, it lives
      const envelope: Envelope = JSON.parse(event.data);
      if (envelope.type === "READY") {
        this.attempt = 0;
        this.onStatus("online");
      }
      this.onEnvelope(envelope);
    };
    socket.onclose = (event) => {
      if (event.code === 4001) this.renew(token);
      else if (event.code === 4000) {
        // This device connected again, most likely in a copy of this tab. If we came back, that one would be
        // closed, come back as well, and so on for ever
        this.drop();
        this.onStatus("replaced");
      } else this.lost();
    };
  }

  /** The token was refused. With a new one we try again, and if there's none, the login page appears. */
  private renew(token: string) {
    this.drop();
    refresh(token).then((stillLoggedIn) => stillLoggedIn && this.lost(), this.lost);
  }

  /** Forget a socket without waiting for it. Closing politely takes an answer, and a dead one gives none. */
  private drop() {
    clearTimeout(this.answer);
    if (!this.socket) return;
    this.socket.onopen = this.socket.onmessage = this.socket.onclose = null;
    this.socket.close();
    this.socket = null;
  }

  private tick = () => {
    const slept = Date.now() - this.lastTick > SLEPT_MS;
    this.lastTick = Date.now();
    // After a sleep the server has forgotten us, even if the socket survived
    if (slept && this.socket) this.tryNow();
    else this.check();
  };

  private check = () => {
    if (this.send({ type: "PING" })) this.expectAnswer();
  };

  private expectAnswer() {
    clearTimeout(this.answer);
    this.answer = setTimeout(this.lost, ANSWER_MS);
  }
}
