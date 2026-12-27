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

  function show(page: Page) {
    setPage(page);
    store.open(null); // or messages would count as read while another page covers them
  }

  function open(chatId: number) {
    setPage("chat");
    store.open(chatId).catch(() => {});
  }

  return (
    <div className="main">
      <aside>
        <header>
          <strong>{store.me.name}</strong> <small role="status">{state.connection === "connecting" ? "connecting…" : ""}</small>
        </header>
        <nav>
          <button onClick={() => show("new")}>New chat</button>
          <button onClick={() => show("channels")}>Channels</button>
          <button onClick={() => show("profile")}>Profile</button>
        </nav>
        <ChatList onOpen={open} />
      </aside>
      <main>
        {state.connection === "replaced" && <p className="notice" role="alert">This chat is open in another tab <button onClick={() => store.reconnect()}>Use it here</button></p>}
        {state.notice && <p className="notice" role="alert">{state.notice} <button onClick={() => store.dismiss()}>OK</button></p>}
        {page === "new" && <NewChat onCreated={open} />}
        {page === "channels" && <Channels onOpen={open} />}
        {page === "profile" && <ProfilePage />}
        {page === "chat" && (state.open === null ? <p className="empty">Choose a chat</p> : <ChatWindow key={state.open} chatId={state.open} />)}
      </main>
    </div>
  );
}
