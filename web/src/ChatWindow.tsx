import { useLayoutEffect, useRef, useState } from "react";
import { Composer, type Draft } from "./Composer";
import { GroupPanel } from "./GroupPanel";
import { MessageRow, PendingRow, useName } from "./MessageRow";
import { OtherPerson } from "./OtherPerson";
import { useStore } from "./store";
import { chatName, type Chat } from "./types";
import { useAction } from "./useAction";

const NEAR = 150; // pixels

export function ChatWindow({ chatId }: { chatId: number }) {
  const [state, store] = useStore();
  const [showGroup, setShowGroup] = useState(false);
  const [draft, setDraft] = useState<Draft>(null);
  const chat = state.chats?.find((c) => c.id === chatId);
  if (!chat) return <p className="empty">This chat isn't available</p>;
  return (
    <section className="window">
      <header>
        <h2>
          {chatName(chat)} {chat.other && <OtherPerson userId={chat.other.user_id} />}
        </h2>
        {chat.kind === "direct" && <BlockButton chat={chat} />}
        {chat.kind === "group" && <button onClick={() => setShowGroup(!showGroup)}>Members</button>}
      </header>
      {showGroup && <GroupPanel chat={chat} />}
      <Messages chat={chat} onNearTop={() => store.loadOlder(chatId).catch(() => {})} onDraft={setDraft} />
      {chat.kind !== "channel" && <Typing chatId={chatId} />}
      {chat.can_post && <Composer chat={chat} draft={draft} onDone={() => setDraft(null)} />}
    </section>
  );
}

function BlockButton({ chat }: { chat: Chat }) {
  const [state, store] = useStore();
  const { run, busy } = useAction();
  if (!chat.other) return null;
  const { user_id } = chat.other;
  const blocked = state.blocked.some((b) => b.user_id === user_id);
  return <button disabled={busy} onClick={() => run(() => store.block(user_id, !blocked))}>{blocked ? "Unblock" : "Block"}</button>;
}

function Typing({ chatId }: { chatId: number }) {
  const [state] = useStore();
  const name = useName(chatId);
  const who = state.typing[chatId] ?? [];
  return (
    <div className="typing" role="status">
      {who.length > 0 && <>{who.map(name).join(", ")} typing <i /><i /><i /></>}
    </div>
  );
}

function Messages({ chat, onNearTop, onDraft }: { chat: Chat; onNearTop: () => void; onDraft: (draft: Draft) => void }) {
  const [state, store] = useStore();
  const history = state.histories[chat.id];
  const box = useRef<HTMLDivElement>(null);
  const before = useRef({ height: 0, first: "", atEnd: true });
  const mine = state.pending.length;
  const lastPending = useRef(mine);
  const first = history?.messages[0]?.message_id ?? "";

  // Before the browser draws: stay at the end if we were there, or keep the same messages in view when older
  // ones appear above them
  useLayoutEffect(() => {
    const element = box.current!;
    const { height, first: oldFirst, atEnd } = before.current;
    const justSent = mine > lastPending.current; // then I want to see it, wherever I was reading
    lastPending.current = mine;
    if (atEnd || justSent) element.scrollTop = element.scrollHeight;
    else if (oldFirst && first !== oldFirst) element.scrollTop += element.scrollHeight - height;
    before.current.height = element.scrollHeight;
    before.current.first = first;
    if (element.scrollTop < NEAR) onNearTop(); // also when a page is too short to scroll at all
  });

  function scrolled() {
    const element = box.current!;
    before.current.atEnd = element.scrollHeight - element.scrollTop - element.clientHeight < NEAR;
    if (element.scrollTop < NEAR) onNearTop();
  }

  if (!history) return <div className="messages" ref={box}>Loading…</div>;
  return (
    <div className="messages" ref={box} onScroll={scrolled} role="log" aria-label="Messages">
      {history.complete && <p className="empty">This is where it begins</p>}
      {history.messages.map((message) => (
        <MessageRow key={message.message_id} chat={chat} message={message} mine={message.sender_id === store.me.id} onDraft={onDraft} />
      ))}
      {state.pending.filter((p) => p.chat_id === chat.id).map((pending) => (
        <PendingRow key={pending.client_msg_id} chat={chat} pending={pending} />
      ))}
    </div>
  );
}
