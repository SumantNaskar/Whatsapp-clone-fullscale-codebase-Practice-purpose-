import { useEffect, useState, type FormEvent } from "react";
import { api, logOut } from "./api";
import { useStore } from "./store";
import type { Profile, Status } from "./types";
import { useAction } from "./useAction";

export function ProfilePage() {
  const [state, store] = useStore();
  const [profile, setProfile] = useState<Profile | null>(null);
  const [name, setName] = useState("");
  const [kind, setKind] = useState<Status["kind"]>("available");
  const [text, setText] = useState("");
  const [saved, setSaved] = useState(false);
  const { run, busy, error } = useAction();

  function show(profile: Profile) {
    setProfile(profile);
    setName(profile.display_name ?? "");
    setKind(profile.status.kind);
    setText(profile.status.kind === "custom" ? profile.status.text : "");
  }

  useEffect(() => {
    run(async () => show(await api<Profile>("GET", `/users/${store.me.id}/profile`)));
  }, []);

  function save(event: FormEvent) {
    event.preventDefault();
    setSaved(false);
    run(async () => {
      const status = kind === "custom" ? { kind, text } : { kind };
      show(await api<Profile>("PATCH", "/me/profile", { display_name: name.trim() || null, status }));
      setSaved(true);
    });
  }

  function changePhoto(file: File | undefined) {
    if (!file) return;
    run(async () => {
      // The photo goes straight to storage, with a link that allows just this upload
      const target = await api<{ object_key: string; upload_url: string }>("POST", "/media/upload-url", { content_type: file.type });
      const upload = await fetch(target.upload_url, { method: "PUT", headers: { "Content-Type": file.type }, body: file });
      if (!upload.ok) throw new Error("The photo couldn't be uploaded");
      show(await api<Profile>("PATCH", "/me/profile", { photo_key: target.object_key }));
    });
  }

  // No form before the answer is here, or it would overwrite what a quick user has already typed
  if (!profile) return <p className="empty">{error ?? "Loading…"}</p>;
  return (
    <section className="page">
      <h2>Profile</h2>
      {error && <p role="alert">{error}</p>}
      {profile.photo_url && <img className="photo" src={profile.photo_url} alt="Your photo" />}
      <label>
        Photo
        <input type="file" accept="image/jpeg,image/png,image/webp,image/gif" onChange={(e) => changePhoto(e.target.files?.[0])} />
      </label>
      <form onSubmit={save}>
        <label>
          Display name
          <input value={name} onChange={(e) => setName(e.target.value)} maxLength={50} />
        </label>
        <label>
          Status
          <select value={kind} onChange={(e) => setKind(e.target.value as Status["kind"])}>
            <option value="available">Available</option>
            <option value="busy">Busy</option>
            <option value="do_not_disturb">Do not disturb</option>
            <option value="custom">Something else…</option>
          </select>
        </label>
        {kind === "custom" && (
          <label>
            Your status
            <input value={text} onChange={(e) => setText(e.target.value)} required maxLength={100} />
          </label>
        )}
        <button className="primary" disabled={busy}>Save</button> {saved && <span role="status">Saved</span>}
      </form>
      <h2>Blocked people</h2>
      <ul className="rows">
        {state.blocked.map((person) => (
          <li key={person.user_id}>
            <span>{person.username}</span>
            <button disabled={busy} onClick={() => run(() => store.block(person.user_id, false))}>Unblock</button>
          </li>
        ))}
      </ul>
      {!state.blocked.length && <p className="empty">Nobody</p>}
      <button onClick={() => logOut()}>Log out</button>
    </section>
  );
}
