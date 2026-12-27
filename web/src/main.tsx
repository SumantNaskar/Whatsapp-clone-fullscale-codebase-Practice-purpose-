import { StrictMode, useSyncExternalStore } from "react";
import { createRoot } from "react-dom/client";
import { logOut } from "./api";
import { Login } from "./Login";
import { getSession, onSessionChange } from "./session";
import "./style.css";

function App() {
  const session = useSyncExternalStore(onSessionChange, getSession);
  if (!session) return <Login />;
  return (
    <main className="page">
      <p>Logged in as {session.username}</p>
      <button onClick={() => logOut()}>Log out</button>
    </main>
  );
}

createRoot(document.getElementById("root")!).render(
  <StrictMode>
    <App />
  </StrictMode>,
);
