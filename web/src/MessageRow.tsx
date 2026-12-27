import { useEffect, useState } from "react";
import type { Draft } from "./Composer";
import { progress, type Pending } from "./state";
import { useStore } from "./store";
import type { Chat, Message, Reference } from "./types";

const EMOJI = ["👍", "❤️", "😂", "😮", "😢", "🙏"];
const TICKS = { sent: "✓", delivered: "✓✓", read: "✓✓" };

export function useName(chatId: number) {
  const [state, store] = useStore();
  return (userId: number) =>
    userId === store.me.id ? "You" : (state.members[chatId]?.find((m) => m.user_id === userId)?.username ?? "Former member");
}

export function bodyOf(message: Message) {
  return message.deleted ? "This message was deleted" : message.hidden ? "You blocked this person" : message.content;
}

function Quote({ chat, to }: { chat: Chat; to: Reference }) {
  const [state, store] = useStore();
  const name = useName(chat.id);
  const loaded = state.histories[chat.id]?.messages.find((m) => m.message_id === to.msg_id);
  const original = loaded ?? state.quotes[to.msg_id];
  useEffect(() => {
    if (!loaded) store.loadQuote(chat.id, to);
  }, [!loaded, to.msg_id]);
  // null: from before I joined, for example
  return <blockquote>{original ? <><strong>{name(original.sender_id)}</strong> {bodyOf(original)}</> : original === null ? "Message not available" : "…"}</blockquote>;
}

export function MessageRow({ chat, message, mine, onDraft }: { chat: Chat; message: Message; mine: boolean; onDraft: (draft: Draft) => void }) {
  const [state, store] = useStore();
  const [choosing, setChoosing] = useState(false);
  const name = useName(chat.id);
  const alive = !message.deleted && !message.hidden;
  const ticks = mine && chat.kind !== "channel" && progress(message, state.members[chat.id], state.receipts[chat.id]);

  function react(emoji: string) {
    setChoosing(false);
    // The one I already gave is taken back
    store.react(message, message.reactions[emoji]?.includes(store.me.id) ? null : emoji);
  }

  return (
    <article className={mine ? "message mine" : "message"} data-id={message.message_id}>
      {chat.kind === "group" && !mine && <strong>{name(message.sender_id)}</strong>}
      {message.reply_to && !message.deleted && <Quote chat={chat} to={message.reply_to} />}
      <p className={alive ? "text" : "text gone"}>{bodyOf(message)}</p>
      {Object.entries(message.reactions).map(([emoji, users]) => (
        <button key={emoji} className="reaction" disabled={!chat.can_post} title={users.map(name).join(", ")} onClick={() => react(emoji)}>
          {emoji} {users.length}
        </button>
      ))}
      <footer>
        {message.edited_at && !message.deleted && "edited "}
        <time dateTime={message.sent_at}>{new Date(message.sent_at).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" })}</time>
        {ticks && <span className={`ticks ${ticks}`} role="img" aria-label={ticks}> {TICKS[ticks]}</span>}
      </footer>
      {alive && chat.can_post && (
        <div className="actions">
          {choosing ? (
            EMOJI.map((emoji) => <button key={emoji} aria-label={`React ${emoji}`} onClick={() => react(emoji)}>{emoji}</button>)
          ) : (
            <>
              <button onClick={() => onDraft({ kind: "reply", message })}>Reply</button>
              <button onClick={() => setChoosing(true)}>React</button>
              {mine && <button onClick={() => onDraft({ kind: "edit", message })}>Edit</button>}
              {mine && <button onClick={() => confirm("Delete this message for everyone?") && store.remove(message)}>Delete</button>}
            </>
          )}
        </div>
      )}
    </article>
  );
}

/** A message that is on its way. */
export function PendingRow({ chat, pending }: { chat: Chat; pending: Pending }) {
  const [, store] = useStore();
  return (
    <article className="message mine pending" data-pending={pending.client_msg_id}>
      {pending.reply_to && <Quote chat={chat} to={pending.reply_to} />}
      <p className="text">{pending.content}</p>
      {pending.refused ? (
        <footer role="alert">
          Not sent: {pending.refused} <button onClick={() => store.retry(pending)}>Try again</button> <button onClick={() => store.discard(pending)}>Discard</button>
        </footer>
      ) : (
        <footer><span role="img" aria-label="waiting">🕓</span></footer>
      )}
    </article>
  );
}
