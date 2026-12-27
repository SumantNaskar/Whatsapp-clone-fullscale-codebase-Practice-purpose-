import { useStore } from "./store";
import type { Chat, Message } from "./types";

export function useName(chatId: number) {
  const [state, store] = useStore();
  return (userId: number) =>
    userId === store.me.id ? "You" : (state.members[chatId]?.find((m) => m.user_id === userId)?.username ?? "Former member");
}

export function MessageRow({ chat, message, mine }: { chat: Chat; message: Message; mine: boolean }) {
  const name = useName(chat.id);
  return (
    <article className={mine ? "message mine" : "message"} data-id={message.message_id}>
      {chat.kind === "group" && !mine && <strong>{name(message.sender_id)}</strong>}
      <p className={message.deleted || message.hidden ? "text gone" : "text"}>
        {message.deleted ? "This message was deleted" : message.hidden ? "You blocked this person" : message.content}
      </p>
      <footer>
        {message.edited_at && !message.deleted && "edited "}
        <time dateTime={message.sent_at}>{new Date(message.sent_at).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" })}</time>
      </footer>
    </article>
  );
}
