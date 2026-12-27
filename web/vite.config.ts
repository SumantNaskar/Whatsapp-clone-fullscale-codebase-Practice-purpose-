import react from "@vitejs/plugin-react";
import { defineConfig } from "vite";

// For "npm run dev": the page comes from Vite, everything else from the running system, as if from one address.
// In Docker nginx does the same, so the client never needs to know where the server is
const API = /^\/(auth|chats|channels|users|me|media|health)(\/|\?|$)/;

export default defineConfig({
  plugins: [react()],
  server: {
    proxy: {
      [API.source]: "http://127.0.0.1:8000",
      "/ws": { target: "ws://127.0.0.1:8000", ws: true },
    },
  },
});
