import { useState } from "react";
import { Channels } from "./Channels";
import { ChatList } from "./ChatList";
import { ChatWindow } from "./ChatWindow";
import { NewChat } from "./NewChat";
import { ProfilePage } from "./ProfilePage";
import { useStore } from "./store";

export type Page = "chat" | "new" | "channels" | "profile";

export function Home() {
  const [state, store] = useStore();
  const [page, setPage] = useState<Page>("chat");

  function open(chatId: number) {
    setPage("chat");
    store.open(chatId).catch(() => {});
  }

  return (
    <div className="main">
      <aside>
        <header>
          <strong>{store.me.name}</strong>
        </header>
        <nav>
          <button onClick={() => setPage("new")}>New chat</button>
          <button onClick={() => setPage("channels")}>Channels</button>
          <button onClick={() => setPage("profile")}>Profile</button>
        </nav>
        <ChatList onOpen={open} />
      </aside>
      <main>
        {page === "new" && <NewChat onCreated={open} />}
        {page === "channels" && <Channels onOpen={open} />}
        {page === "profile" && <ProfilePage />}
        {page === "chat" && (state.open === null ? <p className="empty">Choose a chat</p> : <ChatWindow key={state.open} chatId={state.open} />)}
      </main>
    </div>
  );
}
