/** Who is logged in, and the two tokens that prove it.
 *
 * The access token goes with every request and lasts an hour. The refresh token gets a new pair and works
 * exactly once: the server takes a second use for theft and ends the login. Two tabs share these tokens, and
 * would both refresh when the hour is over. So only one may do it at a time, and the other one takes the result.
 *
 * localStorage can be read by any script on this page, so a cross-site scripting hole would give the tokens
 * away. React escapes what it shows, and this client loads no scripts from elsewhere. A cookie that scripts
 * can't read would be safer still, but needs support in the server.
 */
export type Session = { access_token: string; refresh_token: string; user_id: number; username: string };

const KEY = "session";
const listeners = new Set<() => void>();
let text = localStorage.getItem(KEY);
let parsed: Session | null = text ? JSON.parse(text) : null;

export function getSession(): Session | null {
  // Another tab may have changed it. The same object as long as nothing did, which React relies on
  const now = localStorage.getItem(KEY);
  if (now !== text) {
    text = now;
    parsed = now ? JSON.parse(now) : null;
  }
  return parsed;
}

export function setSession(session: Session | null) {
  if (session) localStorage.setItem(KEY, JSON.stringify(session));
  else localStorage.removeItem(KEY);
  listeners.forEach((tell) => tell());
}

export function onSessionChange(tell: () => void) {
  listeners.add(tell);
  addEventListener("storage", tell); // changes made by other tabs
  return () => {
    listeners.delete(tell);
    removeEventListener("storage", tell);
  };
}

/** Get a new pair of tokens, unless somebody already replaced the one that failed.
 * Returns false if the login has ended. Throws if the server can't be reached, which says nothing about the login. */
export async function refresh(failedToken: string): Promise<boolean> {
  return navigator.locks.request("refresh-token", async () => {
    const session = getSession();
    if (!session) return false;
    if (session.access_token !== failedToken) return true; // another tab was here first
    const response = await fetch("/auth/refresh", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ refresh_token: session.refresh_token }),
    });
    if (response.status === 401) {
      setSession(null);
      return false;
    }
    if (!response.ok) throw new Error("The server has a problem");
    setSession(await response.json());
    return true;
  });
}
