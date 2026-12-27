import { expect, test, vi } from "vitest";

test("answers that arrive in any order don't undo each other", async () => {
  const member = { user_id: 1, username: "a", role: "member", joined_at: "" };
  const answers: Record<string, unknown> = {
    "/me/chats": [{ id: 1, kind: "direct", last_message: null, created_at: "", unread: 0, can_post: true }],
    "/chats/1/messages": [], "/chats/1/members": [member], "/chats/1/receipts": [], "/me/blocks": [{ user_id: 9, username: "b" }],
  };
  // Every order of the four answers that opening a chat waits for
  const orders = [0, 1, 2, 3].flatMap((a) => [0, 1, 2, 3].flatMap((b) => [0, 1, 2, 3].map((c) => [a, b, c, 6 - a - b - c]))).filter((o) => new Set(o).size === 4);
  vi.stubGlobal("localStorage", { getItem: () => null, setItem() {}, removeItem() {} });
  vi.stubGlobal("sessionStorage", { getItem: () => null, setItem() {} });
  vi.stubGlobal("document", { visibilityState: "visible" });
  const { Store } = await import("./store");
  for (const order of orders) {
    const paths = ["/chats/1/messages", "/chats/1/members", "/chats/1/receipts", "/me/blocks"];
    vi.stubGlobal("fetch", async (url: string) => {
      const path = url.split("?")[0]!;
      const place = paths.indexOf(path);
      if (place >= 0) await new Promise((done) => setTimeout(done, order[place]! * 3));
      return Response.json(answers[path]);
    });
    const store = new Store({ id: 1, name: "a" });
    await store.loadChats();
    await Promise.all([store.loadBlocked(), store.open(1)]);
    expect(store.state.histories[1], `order ${order}`).toBeDefined();
    expect(store.state.members[1]).toEqual([member]);
    expect(store.state.blocked).toHaveLength(1);
  }
});
