import { execFileSync } from "node:child_process";
import { expect, test } from "@playwright/test";
import { Person } from "./people";

const compose = (...args: string[]) => execFileSync("docker", ["compose", ...args], { cwd: "..", stdio: "pipe" });

// Whatever a test stopped
test.afterEach(() => void compose("up", "-d", "--no-build", "--wait", "nginx", "gateway-a", "gateway-b"));

test("messages written without a connection wait, and go out once and in order", async ({ browser }) => {
  const [alice, bob] = [await Person.register(browser, "alice"), await Person.register(browser, "bob")];
  await alice.startChat(bob);
  await alice.send("before");
  await bob.openChat(alice);
  await expect(bob.message("before")).toBeVisible();

  compose("stop", "nginx");
  await expect(alice.page.getByText("connecting…")).toBeVisible();
  for (const text of ["first", "second", "third"]) await alice.send(text);
  await expect(alice.message("third").getByLabel("waiting")).toBeVisible(); // at once, not when it's sent
  compose("start", "nginx");

  await expect(bob.message("third")).toBeVisible({ timeout: 40_000 });
  await expect(alice.message("third").getByLabel("read")).toBeVisible();
  for (const person of [alice, bob]) expect(await person.texts()).toEqual(["before", "first", "second", "third"]);
});

test("a gateway dies in the middle of a conversation, and neither side loses or repeats a message", async ({ browser }) => {
  const [alice, bob] = [await Person.register(browser, "alice"), await Person.register(browser, "bob")];
  await alice.startChat(bob);
  await alice.send("0");
  await bob.openChat(alice);
  await expect(bob.message("0")).toBeVisible();

  // Each is on a gateway of their own, so killing both in turn hits the sender once and the reader once
  const texts = ["0"];
  for (const gateway of ["gateway-a", "gateway-b"]) {
    for (let n = 0; n < 12; n++) {
      if (n === 4) compose("kill", gateway);
      texts.push(`${texts.length}`);
      await alice.send(texts.at(-1)!);
      await alice.page.waitForTimeout(100);
    }
    await expect.poll(() => bob.texts(), { timeout: 40_000 }).toEqual(texts);
    await expect.poll(() => alice.texts()).toEqual(texts);
    compose("up", "-d", "--no-build", "--wait", gateway);
  }
});

test("a connection that dies silently is noticed", async ({ browser }) => {
  const alice = await Person.register(browser, "alice");
  compose("pause", "nginx"); // the socket stays open, and nobody answers any more
  try {
    await expect(alice.page.getByText("connecting…")).toBeVisible({ timeout: 35_000 });
  } finally {
    compose("unpause", "nginx");
  }
  await expect(alice.page.getByText("connecting…")).toHaveCount(0, { timeout: 40_000 });
});

test("an expired token is replaced without the user noticing, in two tabs at once", async ({ browser }) => {
  const alice = await Person.register(browser, "alice");
  const second = await alice.page.context().newPage();
  await alice.page.evaluate(() => {
    const session = JSON.parse(localStorage.getItem("session")!);
    localStorage.setItem("session", JSON.stringify({ ...session, access_token: session.access_token.slice(0, -4) + "AAAA" }));
  });
  await Promise.all([alice.page.reload(), second.goto("/")]);
  for (const page of [alice.page, second]) await expect(page.getByText("No chats yet")).toBeVisible();
});

test("a copy of the tab takes over, and the first one says so instead of fighting", async ({ browser }) => {
  const alice = await Person.register(browser, "alice");
  const device = await alice.page.evaluate(() => sessionStorage.getItem("device")!);
  const copy = await alice.page.context().newPage();
  await copy.addInitScript((id) => sessionStorage.setItem("device", id), device);
  await copy.goto("/");
  await expect(alice.page.getByText("open in another tab")).toBeVisible();
  await alice.page.getByRole("button", { name: "Use it here" }).click();
  await expect(copy.getByText("open in another tab")).toBeVisible();
  await expect(alice.page.getByText("open in another tab")).toHaveCount(0);
});
