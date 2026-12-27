import { beforeEach, expect, test, vi } from "vitest";

// Two tabs: separate copies of the code, one localStorage, one set of locks. That is what a browser gives them
const old = { access_token: "a1", refresh_token: "r1", user_id: 1, username: "alice" };
const fresh = { ...old, access_token: "a2", refresh_token: "r2" };
let used: string[];

beforeEach(() => {
  const store = new Map<string, string>([["session", JSON.stringify(old)]]);
  vi.stubGlobal("localStorage", {
    getItem: (k: string) => store.get(k) ?? null,
    setItem: (k: string, v: string) => store.set(k, v),
    removeItem: (k: string) => store.delete(k),
  });
  let last: Promise<unknown> = Promise.resolve();
  vi.stubGlobal("navigator", { locks: { request: (_: string, work: () => Promise<unknown>) => (last = last.catch(() => {}).then(work)) } });
  used = [];
});

async function openTab() {
  vi.resetModules();
  return { session: await import("./session"), api: await import("./api") };
}

test("two tabs whose token expires together use the refresh token once", async () => {
  vi.stubGlobal("fetch", async (path: string, options: any) => {
    if (path === "/auth/refresh") {
      used.push(JSON.parse(options.body).refresh_token);
      await new Promise((done) => setTimeout(done, 20));
      return Response.json(fresh);
    }
    return options.headers.Authorization === "Bearer a2" ? Response.json("ok") : Response.json({}, { status: 401 });
  });
  const tabs = [await openTab(), await openTab()];
  expect(await Promise.all(tabs.map((tab) => tab.api.api("GET", "/me/chats")))).toEqual(["ok", "ok"]);
  expect(used).toEqual(["r1"]);
});

test("a login that has ended is forgotten, one that can't be checked is kept", async () => {
  const { session } = await openTab();
  vi.stubGlobal("fetch", async () => Response.json({}, { status: 503 }));
  await expect(session.refresh("a1")).rejects.toThrow();
  expect(session.getSession()?.refresh_token).toBe("r1");
  vi.stubGlobal("fetch", async () => Response.json({}, { status: 401 }));
  expect(await session.refresh("a1")).toBe(false);
  expect(session.getSession()).toBe(null);
});
