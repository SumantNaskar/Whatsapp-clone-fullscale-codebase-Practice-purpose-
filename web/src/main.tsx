import { StrictMode, useEffect, useMemo, useSyncExternalStore } from "react";
import { createRoot } from "react-dom/client";
import { Home } from "./Home";
import { Login } from "./Login";
import { getSession, onSessionChange } from "./session";
import { Store, StoreContext } from "./store";
import "./style.css";

function App() {
  const session = useSyncExternalStore(onSessionChange, getSession);
  // A new token isn't a new user, so only these two decide whether to begin again
  const store = useMemo(() => session && new Store({ id: session.user_id, name: session.username }), [session?.user_id, session?.username]);
  useEffect(() => {
    store?.start();
    return () => store?.stop();
  }, [store]);
  if (!store) return <Login />;
  return (
    <StoreContext.Provider value={store}>
      <Home key={store.me.id} />
    </StoreContext.Provider>
  );
}

createRoot(document.getElementById("root")!).render(
  <StrictMode>
    <App />
  </StrictMode>,
);
