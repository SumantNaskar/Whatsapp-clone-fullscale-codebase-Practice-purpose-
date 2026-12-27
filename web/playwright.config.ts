import { defineConfig } from "@playwright/test";

// Against the running system: docker compose up -d --build --wait
export default defineConfig({
  testDir: "e2e",
  timeout: 90_000,
  expect: { timeout: 15_000 },
  fullyParallel: true,
  // reconnect.spec.ts stops servers that the others need, so it runs afterwards and one test at a time
  projects: [
    { name: "chat", testMatch: "chat.spec.ts" },
    { name: "reconnect", testMatch: "reconnect.spec.ts", dependencies: ["chat"], fullyParallel: false },
  ],
  use: { baseURL: "http://127.0.0.1:8000", screenshot: "only-on-failure" },
});
