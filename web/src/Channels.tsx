import { useEffect, useState, type FormEvent } from "react";
import { api } from "./api";
import { useStore } from "./store";
import type { Chat, ListedChannel } from "./types";
import { useAction } from "./useAction";

export function Channels({ onOpen }: { onOpen: (chatId: number) => void }) {
  const [, store] = useStore();
  const [search, setSearch] = useState("");
  const [found, setFound] = useState<ListedChannel[] | null>(null);
  const [title, setTitle] = useState("");
  const [version, setVersion] = useState(0);
  const { run, busy, error } = useAction();

  useEffect(() => {
    // Wait for a pause in typing. And an answer to an earlier search may come after that to a later one
    let current = true;
    const timer = setTimeout(async () => {
      const channels = await api<ListedChannel[]>("GET", `/channels/browse?${new URLSearchParams({ search })}`).catch(() => []);
      if (current) setFound(channels);
    }, 250);
    return () => {
      current = false;
      clearTimeout(timer);
    };
  }, [search, version]);

  function toggle(channel: ListedChannel) {
    run(async () => {
      await api(channel.subscribed ? "DELETE" : "PUT", `/channels/${channel.id}/subscription`);
      await store.loadChats();
      setVersion(version + 1);
    });
  }

  function create(event: FormEvent) {
    event.preventDefault();
    run(async () => {
      const chat = await api<Chat>("POST", "/channels", { title });
      await store.loadChats();
      onOpen(chat.id);
    });
  }

  return (
    <section className="page">
      <h2>Channels</h2>
      {error && <p role="alert">{error}</p>}
      <label>
        Search
        <input type="search" value={search} onChange={(e) => setSearch(e.target.value)} />
      </label>
      <ul className="rows">
        {found?.map((channel) => (
          <li key={channel.id}>
            <span>
              <strong>{channel.title}</strong> <small>by {channel.owner}, {channel.subscribers} subscribers</small>
            </span>
            {(channel.subscribed || channel.mine) && <button onClick={() => onOpen(channel.id)}>Open</button>}
            {!channel.mine && <button disabled={busy} onClick={() => toggle(channel)}>{channel.subscribed ? "Unsubscribe" : "Subscribe"}</button>}
          </li>
        ))}
      </ul>
      {found?.length === 0 && <p className="empty">No channels found</p>}
      <form onSubmit={create}>
        <h2>New channel</h2>
        <label>
          Name of the channel
          <input value={title} onChange={(e) => setTitle(e.target.value)} required maxLength={100} />
        </label>
        <button className="primary" disabled={busy}>Create channel</button>
      </form>
    </section>
  );
}
