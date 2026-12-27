import { useState, type FormEvent } from "react";
import { api } from "./api";
import { useStore } from "./store";
import type { Chat } from "./types";
import { useAction } from "./useAction";

/** The members of a group. Admins can change things; the server checks that again, whatever is shown here. */
export function GroupPanel({ chat }: { chat: Chat }) {
  const [state, store] = useStore();
  const [title, setTitle] = useState(chat.title ?? "");
  const [username, setUsername] = useState("");
  const { run, busy, error } = useAction();
  const admin = chat.role === "admin";
  const path = `/chats/${chat.id}`;

  function change(work: () => Promise<unknown>) {
    return run(async () => {
      await work();
      await Promise.all([store.loadChats(), store.loadMembers(chat.id)]);
    });
  }

  async function add(event: FormEvent) {
    event.preventDefault();
    if (await change(() => api("POST", `${path}/members`, { username: username.trim() }))) setUsername("");
  }

  function leave() {
    run(async () => {
      await api("DELETE", `${path}/members/${store.me.id}`);
      await store.open(null);
      await store.loadChats();
    });
  }

  return (
    <section className="panel" aria-label="Group">
      {error && <p role="alert">{error}</p>}
      {admin && (
        <form className="inline" onSubmit={(e) => (e.preventDefault(), change(() => api("PATCH", path, { title })))}>
          <input aria-label="Name of the group" value={title} onChange={(e) => setTitle(e.target.value)} required maxLength={100} />
          <button disabled={busy}>Rename</button>
        </form>
      )}
      <ul className="rows">
        {state.members[chat.id]?.map((member) => {
          const me = member.user_id === store.me.id;
          const memberPath = `${path}/members/${member.user_id}`;
          const blocked = state.blocked.some((b) => b.user_id === member.user_id);
          return (
            <li key={member.user_id}>
              <span>
                {member.username} {member.role === "admin" && <small>admin</small>}
              </span>
              {admin && (
                <button disabled={busy} onClick={() => change(() => api("PUT", `${memberPath}/role`, { role: member.role === "admin" ? "member" : "admin" }))}>
                  {member.role === "admin" ? "Remove as admin" : "Make admin"}
                </button>
              )}
              {admin && !me && <button disabled={busy} onClick={() => change(() => api("DELETE", memberPath))}>Remove</button>}
              {!me && <button disabled={busy} onClick={() => run(() => store.block(member.user_id, !blocked))}>{blocked ? "Unblock" : "Block"}</button>}
            </li>
          );
        })}
      </ul>
      {admin && (
        <form className="inline" onSubmit={add}>
          <input aria-label="Username to add" placeholder="Username" value={username} onChange={(e) => setUsername(e.target.value)} required />
          <button disabled={busy}>Add</button>
        </form>
      )}
      <button disabled={busy} onClick={leave}>Leave group</button>
    </section>
  );
}
