import { beforeEach, expect, test, vi } from "vitest";
// Read as soon as session.ts is loaded, so it has to exist before the imports below run
vi.hoisted(() => void ((globalThis as any).localStorage = { getItem: () => null }));

import { Cursors } from "./cursors";
import { Outbox, type Outgoing } from "./outbox";
import { backoff, Connection, type Status } from "./socket";

test("waiting times double up to a limit, and differ between clients", () => {
  expect([0, 1, 2, 20].map((n) => backoff(n, () => 1))).toEqual([500, 1000, 2000, 30_000]);
  expect(backoff(3, () => 0)).toBe(2000);
});

// ---- Outbox
const message = (id: string): Outgoing => ({ type: "MESSAGE", chat_id: 1, content: id, client_msg_id: id });
const ack = (id: string) => ({ type: "ACK" as const, client_msg_id: id, msg_id: `server-${id}`, sent_at: "" });

function makeOutbox(waiting: Outgoing[] = []) {
  const sent: string[] = [], done: string[] = [], refused: string[] = [];
  const hooks = {
    send: (e: Outgoing) => (sent.push(e.client_msg_id), true), onAck: (e: Outgoing) => done.push(e.client_msg_id),
    onRefused: (e: Outgoing) => refused.push(e.client_msg_id), onSilence: vi.fn(), save: vi.fn(),
  };
  return { outbox: new Outbox(waiting, hooks), sent, done, refused, hooks };
}

beforeEach(() => void vi.useFakeTimers());

test("one at a time, in order, and again after a lost connection", () => {
  const { outbox, sent, done } = makeOutbox([message("saved")]);
  outbox.add(message("a"));
  expect(sent).toEqual([]); // not connected
  outbox.connected();
  expect(sent).toEqual(["saved"]);
  outbox.answered(ack("saved"));
  outbox.disconnected(); // before the answer to a
  outbox.connected();
  expect(sent).toEqual(["saved", "a", "a"]);
  outbox.answered(ack("a"));
  expect(outbox.answered(ack("a"))).toBe(false); // the answer to the first attempt, late
  expect(done).toEqual(["saved", "a"]);
});

test("too fast: the message keeps its place", () => {
  const { outbox, sent } = makeOutbox();
  outbox.connected();
  outbox.add(message("a"));
  outbox.add(message("b"));
  outbox.answered({ type: "ERROR", detail: "Too fast", client_msg_id: "a", retry_after_ms: 300 });
  expect(sent).toEqual(["a"]);
  vi.advanceTimersByTime(300);
  outbox.answered(ack("a"));
  expect(sent).toEqual(["a", "a", "b"]);
});

test("a refused message doesn't hold up the next, and silence is reported", () => {
  const { outbox, sent, refused, hooks } = makeOutbox();
  outbox.connected();
  outbox.add(message("a"));
  outbox.add(message("b"));
  outbox.answered({ type: "ERROR", detail: "No", client_msg_id: "a" });
  expect([sent, refused]).toEqual([["a", "b"], ["a"]]);
  vi.advanceTimersByTime(10_000);
  expect(hooks.onSilence).toHaveBeenCalledOnce();
});

// ---- Cursors
test("positions don't move while catching up, so a second break loses nothing", () => {
  const cursors = new Cursors();
  const at = (minute: number) => `2026-12-27T21:0${minute}:00+00:00`;
  const event = (id: string, minute: number) => ({ event_id: id, at: at(minute), chat_id: 1 });
  const position = () => cursors.request().cursors[1];
  cursors.begin(1, at(0));
  cursors.done({ type: "SYNC_DONE", reload: [], left: [] });
  cursors.take(event("a", 1));
  expect(position()).toBe(at(1));
  cursors.disconnected();
  cursors.take(event("live", 5)); // overtakes b, which we missed
  expect(position()).toBe(at(1));
  cursors.disconnected();
  expect(cursors.take(event("b", 2))).toBe(true);
  expect(cursors.take(event("live", 5))).toBe(false); // seen before, but its position counts
  cursors.done({ type: "SYNC_DONE", reload: [], left: [] });
  expect(position()).toBe(at(5));
});

// ---- Connection
class FakeSocket {
  static all: FakeSocket[] = [];
  static OPEN = 1;
  readyState = 1;
  sent: any[] = [];
  onopen: any; onmessage: any; onclose: any;
  constructor(readonly url: string) { FakeSocket.all.push(this); }
  send(text: string) { this.sent.push(JSON.parse(text)); }
  close() { this.readyState = 3; }
  says(envelope: object) { this.onmessage({ data: JSON.stringify(envelope) }); }
}

function connect() {
  FakeSocket.all = [];
  let tick = () => {};
  const session = JSON.stringify({ access_token: "t1", refresh_token: "r", user_id: 1, username: "a" });
  vi.stubGlobal("WebSocket", FakeSocket);
  vi.stubGlobal("localStorage", { getItem: () => session, setItem() {}, removeItem() {} });
  vi.stubGlobal("location", { origin: "http://x" });
  vi.stubGlobal("addEventListener", () => {});
  vi.stubGlobal("removeEventListener", () => {});
  vi.stubGlobal("Worker", class { set onmessage(f: () => void) { tick = f; } terminate() {} });
  const statuses: Status[] = [];
  const connection = new Connection("d", () => {}, (s) => statuses.push(s));
  connection.start();
  const socket = FakeSocket.all[0]!;
  socket.onopen();
  return { connection, statuses, socket, tick: () => tick() };
}

test("the token goes in the first message, not in the address", () => {
  const { socket } = connect();
  expect(socket.url).toBe("ws://x/ws");
  expect(socket.sent).toEqual([{ type: "AUTH", token: "t1", device_id: "d" }]);
});

test("a dead connection that reports nothing is noticed and replaced", () => {
  const { socket, statuses, tick } = connect();
  socket.says({ type: "READY" });
  tick();
  expect(socket.sent.at(-1)).toEqual({ type: "PING" });
  vi.advanceTimersByTime(8_000); // no answer
  expect(statuses.at(-1)).toBe("connecting");
  vi.advanceTimersByTime(500);
  expect(FakeSocket.all).toHaveLength(2);
});

test("a tab that was replaced doesn't fight for its place", () => {
  const { socket, statuses } = connect();
  socket.says({ type: "READY" });
  socket.onclose({ code: 4000 });
  vi.advanceTimersByTime(120_000);
  expect([FakeSocket.all.length, statuses.at(-1)]).toEqual([1, "replaced"]);
});
