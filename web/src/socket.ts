/** One connection to a gateway. Says who we are in the first message, and passes on whatever arrives. */
import { getSession } from "./session";
import type { Envelope } from "./types";

const PING_MS = 20_000; // the server forgets a device that is silent for 60 seconds

export class Connection {
  private socket?: WebSocket;
  private timer?: ReturnType<typeof setInterval>;

  constructor(private deviceId: string, private onEnvelope: (e: Envelope) => void, private onOnline: (online: boolean) => void) {}

  start() {
    const socket = (this.socket = new WebSocket(`${location.origin.replace("http", "ws")}/ws`));
    // Not in the address, because addresses end up in logs
    socket.onopen = () => socket.send(JSON.stringify({ type: "AUTH", token: getSession()?.access_token, device_id: this.deviceId }));
    socket.onmessage = (event) => {
      const envelope: Envelope = JSON.parse(event.data);
      if (envelope.type === "READY") this.onOnline(true);
      this.onEnvelope(envelope);
    };
    socket.onclose = () => this.onOnline(false);
    this.timer = setInterval(() => this.send({ type: "PING" }), PING_MS);
  }

  stop() {
    clearInterval(this.timer);
    if (this.socket) this.socket.onclose = null;
    this.socket?.close();
  }

  send(envelope: object): boolean {
    if (this.socket?.readyState !== WebSocket.OPEN) return false;
    this.socket.send(JSON.stringify(envelope));
    return true;
  }
}
