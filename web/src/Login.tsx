import { useState, type FormEvent } from "react";
import { enter } from "./api";
import { useAction } from "./useAction";

export function Login() {
  const [username, setUsername] = useState("");
  const [password, setPassword] = useState("");
  const [mode, setMode] = useState<"login" | "register">("login");
  const { run, busy, error } = useAction();

  function submit(event: FormEvent) {
    event.preventDefault();
    run(() => enter(mode, username, password));
  }

  return (
    <form className="login" onSubmit={submit}>
      <h1>WhatsApp clone</h1>
      <label>
        Username
        <input value={username} onChange={(e) => setUsername(e.target.value)} autoComplete="username" autoFocus required minLength={mode === "register" ? 3 : 1} maxLength={50} />
      </label>
      <label>
        Password
        <input
          type="password"
          value={password}
          onChange={(e) => setPassword(e.target.value)}
          autoComplete={mode === "login" ? "current-password" : "new-password"}
          required
          minLength={mode === "register" ? 8 : 1}
        />
      </label>
      {error && <p role="alert">{error}</p>}
      <button className="primary" disabled={busy}>
        {mode === "login" ? "Log in" : "Register"}
      </button>
      <button type="button" className="link" onClick={() => setMode(mode === "login" ? "register" : "login")}>
        {mode === "login" ? "New here? Create an account" : "I already have an account"}
      </button>
    </form>
  );
}
