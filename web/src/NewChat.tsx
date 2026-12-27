import { useState, type FormEvent } from "react";
import { api } from "./api";
import { useStore } from "./store";
import type { Chat } from "./types";
import { useAction } from "./useAction";

export function NewChat({ onCreated }: { onCreated: (chatId: number) => void }) {
  const [state, store] = useStore();
  const [username, setUsername] = useState("");
  const [title, setTitle] = useState("");
  const [members, setMembers] = useState("");
  const { run, busy, error } = useAction();

  function create(event: FormEvent, body: object) {
    event.preventDefault();
    run(async () => {
      const chat = await api<Chat>("POST", "/chats", body);
      await store.loadChats();
      onCreated(chat.id);
    });
  }

  function startDirect(event: FormEvent) {
    // The server would make a second chat with the same person
    const existing = state.chats?.find((c) => c.kind === "direct" && c.other?.username === username.trim());
    if (existing) {
      event.preventDefault();
      onCreated(existing.id);
    } else create(event, { member_usernames: [username.trim()] });
  }

  const names = members.split(",").map((name) => name.trim()).filter(Boolean);
  return (
    <section className="page">
      {error && <p role="alert">{error}</p>}
      <form onSubmit={startDirect}>
        <h2>Chat with one person</h2>
        <label>
          Their username
          <input value={username} onChange={(e) => setUsername(e.target.value)} required />
        </label>
        <button className="primary" disabled={busy}>Start chat</button>
      </form>
      <form onSubmit={(e) => create(e, { is_group: true, title, member_usernames: names })}>
        <h2>New group</h2>
        <label>
          Name of the group
          <input value={title} onChange={(e) => setTitle(e.target.value)} required maxLength={100} />
        </label>
        <label>
          Usernames, with commas in between
          <input value={members} onChange={(e) => setMembers(e.target.value)} />
        </label>
        <button className="primary" disabled={busy}>Create group</button>
      </form>
    </section>
  );
}
