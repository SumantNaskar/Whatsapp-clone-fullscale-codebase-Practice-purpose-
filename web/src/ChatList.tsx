import { useStore } from "./store";
import { chatName, type Chat } from "./types";

function preview(chat: Chat, me: number) {
  const last = chat.last_message;
  if (!last) return "";
  if (last.deleted) return "Message deleted";
  if (last.hidden) return "Hidden message";
  return (last.sender_id === me ? "You: " : "") + last.content;
}

export function ChatList({ onOpen }: { onOpen: (chatId: number) => void }) {
  const [state, store] = useStore();
  if (!state.chats) return <p className="empty">Loading…</p>;
  if (!state.chats.length) return <p className="empty">No chats yet</p>;
  return (
    <ul className="chats">
      {state.chats.map((chat) => (
        <li key={chat.id}>
          <button className={chat.id === state.open ? "chat open" : "chat"} onClick={() => onOpen(chat.id)}>
            <span className="name">
              {chatName(chat)}
              {chat.kind !== "direct" && <small> {chat.kind}</small>}
            </span>
            <span className="preview">{preview(chat, store.me.id)}</span>
            {!!chat.unread && (
              <span className="unread" aria-label={`${chat.unread} unread`}>
                {chat.unread >= 100 ? "99+" : chat.unread}
              </span>
            )}
          </button>
        </li>
      ))}
    </ul>
  );
}
