export type Reference = { msg_id: string; sent_at: string };

export type Message = {
  chat_id: number;
  message_id: string;
  sender_id: number;
  content: string | null; // null when deleted or hidden
  sent_at: string;
  edited_at: string | null;
  deleted: boolean;
  hidden: boolean; // sent by somebody after I blocked them
  reply_to: Reference | null;
  reactions: Record<string, number[]>;
};

export type Chat = {
  id: number;
  kind: "direct" | "group" | "channel";
  title: string | null;
  created_at: string;
  other: { user_id: number; username: string; display_name: string | null } | null;
  role: "admin" | "member" | null;
  can_post: boolean;
  last_message: Message | null;
  unread: number | null; // null for channels, where the server doesn't know
};

export type Member = { user_id: number; username: string; role: "admin" | "member"; joined_at: string };
export type Blocked = { user_id: number; username: string };
export type ListedChannel = { id: number; title: string; owner: string; subscribers: number; subscribed: boolean; mine: boolean };
export type Status = { kind: "available" | "busy" | "do_not_disturb" } | { kind: "custom"; text: string };
export type Profile = { user_id: number; username: string; display_name: string | null; photo_url: string | null; status: Status };

export function chatName(chat: Chat) {
  return chat.title ?? chat.other?.display_name ?? chat.other?.username ?? "Empty chat";
}

/** What the server sends over the WebSocket. */
export type Envelope =
  | { type: "READY" | "PONG" }
  | ({ type: "MESSAGE"; event_id: string; at: string } & Message)
  | ({ type: "MESSAGE_UPDATED"; event_id: string; at: string; by: number; change: "EDIT" | "DELETE" | "REACTION" } & Message)
  | { type: "GROUP_UPDATE"; event_id: string; at: string; chat_id: number; by: number; action: string; user_id?: number }
  | { type: "RECEIPT"; chat_id: number; user_id: number; status: "DELIVERED" | "READ"; upto: Reference }
  | { type: "RECEIPTS"; chat_id: number; receipts: Marks[] }
  | { type: "TYPING"; chat_id: number; user_id: number }
  | { type: "ACK"; client_msg_id: string; msg_id: string; sent_at: string }
  | { type: "ERROR"; detail: string; client_msg_id?: string; retry_after_ms?: number }
  | { type: "SYNC_DONE"; reload: number[]; left: number[] };

export type Marks = { user_id: number; delivered_upto: Reference | null; read_upto: Reference | null };
