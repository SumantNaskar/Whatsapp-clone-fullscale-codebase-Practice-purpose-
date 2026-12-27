import { useEffect, useState } from "react";
import { api } from "./api";
import type { Profile, Status } from "./types";

type Presence = { online: boolean; last_seen: number | null };

const LABELS = { available: "", busy: "Busy", do_not_disturb: "Do not disturb" };
const show = (status: Status) => (status.kind === "custom" ? status.text : LABELS[status.kind]);

/** Whether the other person is there, and what they say about themselves. Asked for, so up to 30 seconds old. */
export function OtherPerson({ userId }: { userId: number }) {
  const [line, setLine] = useState("");
  useEffect(() => {
    let current = true;
    async function look() {
      const [presence, profile] = await Promise.all([
        api<Presence>("GET", `/users/${userId}/presence`),
        api<Profile>("GET", `/users/${userId}/profile`),
      ]);
      const seen = presence.online ? "online" : presence.last_seen ? `last seen ${new Date(presence.last_seen * 1000).toLocaleString()}` : "";
      if (current) setLine([seen, show(profile.status)].filter(Boolean).join(" · "));
    }
    look().catch(() => {});
    const timer = setInterval(() => look().catch(() => {}), 30_000);
    return () => {
      current = false;
      clearInterval(timer);
    };
  }, [userId]);
  return <small>{line}</small>;
}
