/** REST calls. The access token is added here, and replaced here when it has expired. */
import { getSession, refresh, setSession, type Session } from "./session";

export class ApiError extends Error {
  constructor(readonly status: number, message: string) {
    super(message);
  }
}

function explain(status: number, body: any): string {
  if (typeof body?.detail === "string") return body.detail;
  // Validation errors come as a list, one for each field
  if (Array.isArray(body?.detail)) return body.detail.map((e: any) => `${e.loc?.at(-1)}: ${e.msg}`).join(". ");
  return `The server answered ${status}`;
}

async function send(method: string, path: string, body: unknown, token?: string) {
  const headers: Record<string, string> = {};
  if (body !== undefined) headers["Content-Type"] = "application/json";
  if (token) headers.Authorization = `Bearer ${token}`;
  try {
    return await fetch(path, { method, headers, body: body === undefined ? undefined : JSON.stringify(body) });
  } catch {
    throw new ApiError(0, "Can't reach the server");
  }
}

async function read<T>(response: Response): Promise<T> {
  const body = await response.json().catch(() => null);
  if (!response.ok) throw new ApiError(response.status, explain(response.status, body));
  return body;
}

export async function api<T = unknown>(method: "GET" | "POST" | "PUT" | "PATCH" | "DELETE", path: string, body?: unknown): Promise<T> {
  const token = getSession()?.access_token;
  let response = await send(method, path, body, token);
  if (response.status === 401 && token && (await refresh(token))) {
    response = await send(method, path, body, getSession()?.access_token);
  }
  return read<T>(response);
}

export async function enter(action: "login" | "register", username: string, password: string) {
  setSession(await read<Session>(await send("POST", `/auth/${action}`, { username, password })));
}

export async function logOut() {
  // Without a connection the server can't be told. This device forgets the tokens either way
  await api("POST", "/auth/logout").catch(() => {});
  setSession(null);
}
