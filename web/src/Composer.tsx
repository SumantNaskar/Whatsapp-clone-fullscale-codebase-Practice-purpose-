import { useEffect, useRef, useState, type KeyboardEvent } from "react";
import { useStore } from "./store";
import type { Chat, Message } from "./types";
import { useAction } from "./useAction";

export type Draft = { kind: "reply" | "edit"; message: Message } | null;

export function Composer({ chat, draft, onDone }: { chat: Chat; draft: Draft; onDone: () => void }) {
  const [, store] = useStore();
  const [text, setText] = useState("");
  const { run, busy, error } = useAction();
  const field = useRef<HTMLTextAreaElement>(null);

  useEffect(() => {
    if (draft?.kind === "edit") setText(draft.message.content ?? "");
    field.current?.focus();
  }, [draft]);

  async function submit() {
    const content = text.trim();
    if (!content) return;
    const { message, kind } = draft ?? {};
    const sent = await run(() =>
      kind === "edit" ? store.edit(message!, content) : store.sendMessage(chat.id, content, message ? { msg_id: message.message_id, sent_at: message.sent_at } : null),
    );
    if (sent) {
      setText("");
      onDone();
    }
  }

  function keyDown(event: KeyboardEvent) {
    // While a word is being composed, as in Japanese, Enter only accepts it
    if (event.key === "Enter" && !event.shiftKey && !event.nativeEvent.isComposing) {
      event.preventDefault();
      submit();
    }
    if (event.key === "Escape" && draft) cancel();
  }

  function cancel() {
    if (draft?.kind === "edit") setText("");
    onDone();
  }

  return (
    <form className="composer" onSubmit={(e) => (e.preventDefault(), submit())}>
      {error && <p role="alert">{error}</p>}
      {draft && (
        <p className="draft">
          {draft.kind === "edit" ? "Editing" : "Replying to"}: {draft.message.content?.slice(0, 80)}
          <button type="button" onClick={cancel}>Cancel</button>
        </p>
      )}
      <div className="inline">
        <textarea
          ref={field}
          rows={1}
          aria-label="Message"
          placeholder="Write a message"
          maxLength={4096}
          value={text}
          onKeyDown={keyDown}
          onChange={(e) => {
            setText(e.target.value);
            if (chat.kind !== "channel") store.typed(chat.id);
          }}
        />
        <button className="primary" disabled={busy || !text.trim()}>{draft?.kind === "edit" ? "Save" : "Send"}</button>
      </div>
    </form>
  );
}
