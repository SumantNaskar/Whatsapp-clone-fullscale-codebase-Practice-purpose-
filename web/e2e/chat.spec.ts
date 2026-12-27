import { expect, test } from "@playwright/test";
import { Person } from "./people";

test("a message arrives, and turns to read when it's looked at", async ({ browser }) => {
  const [alice, bob] = [await Person.register(browser, "alice"), await Person.register(browser, "bob")];
  await alice.startChat(bob);
  await alice.send("Hello Bob");

  // Bob did nothing. The chat appears by itself, and that is delivered but not read
  await expect(bob.page.getByLabel("1 unread")).toBeVisible();
  await expect(alice.message("Hello Bob").getByLabel("delivered")).toBeVisible();
  await expect(alice.message("Hello Bob").getByLabel("read")).toHaveCount(0);

  await bob.openChat(alice);
  await expect(bob.message("Hello Bob")).toBeVisible();
  await expect(alice.message("Hello Bob").getByLabel("read")).toBeVisible();
  await expect(bob.page.getByLabel("1 unread")).toHaveCount(0);
});

test("typing, a reply, a reaction, an edit and a deletion reach the other side", async ({ browser }) => {
  const [alice, bob] = [await Person.register(browser, "alice"), await Person.register(browser, "bob")];
  alice.page.on("dialog", (dialog) => dialog.accept());
  await alice.startChat(bob);
  await alice.send("one");
  await bob.openChat(alice);

  await bob.page.getByRole("textbox", { name: "Message" }).pressSequentially("tw");
  await expect(alice.page.getByText(`${bob.name} typing`)).toBeVisible();
  await bob.message("one").hover();
  await bob.message("one").getByRole("button", { name: "Reply" }).click();
  await bob.send("two");
  await expect(alice.message("two").locator("blockquote")).toContainText("one");
  await expect(alice.page.getByText("typing")).toHaveCount(0);

  await alice.message("two").hover();
  await alice.message("two").getByRole("button", { name: "React" }).click();
  await alice.page.getByRole("button", { name: "React ❤️" }).click();
  await expect(bob.message("two").getByRole("button", { name: "❤️ 1" })).toBeVisible();

  await alice.message("one").hover();
  await alice.message("one").getByRole("button", { name: "Edit" }).click();
  await alice.send("ONE");
  await expect(bob.message("ONE")).toContainText("edited");
  await expect(bob.message("two").locator("blockquote")).toContainText("ONE"); // a reply points, it doesn't copy

  await alice.message("ONE").hover();
  await alice.message("ONE").getByRole("button", { name: "Delete" }).click();
  await expect(bob.message("This message was deleted")).toBeVisible();
});

test("scrolling up loads older messages and keeps the place", async ({ browser }) => {
  const [alice, bob] = [await Person.register(browser, "alice"), await Person.register(browser, "bob")];
  await alice.startChat(bob);
  const lines = Array.from({ length: 45 }, (_, n) => `line ${n + 1}`);
  // Faster than the server allows. The client has to wait its turn, without losing one or changing the order
  for (const line of lines) await alice.send(line);
  await expect(alice.message("line 45").getByLabel("delivered")).toBeVisible();

  await expect(bob.page.getByLabel("45 unread")).toBeVisible();
  await bob.openChat(alice);
  await expect(bob.message("line 45")).toBeInViewport();
  expect(await bob.texts()).toEqual(lines.slice(-30));
  const box = bob.page.getByRole("log");
  await bob.message("line 17").scrollIntoViewIfNeeded(); // close to the top
  await expect(bob.message("line 1")).toBeAttached();
  await expect(bob.message("line 17")).toBeInViewport();
  await box.evaluate((e) => (e.scrollTop = 0));
  await expect(bob.page.getByText("This is where it begins")).toBeInViewport();
  expect(await bob.texts()).toEqual(lines);
});

test("two people who block each other can't write, and are told why", async ({ browser }) => {
  const [alice, bob] = [await Person.register(browser, "alice"), await Person.register(browser, "bob")];
  await alice.startChat(bob);
  await alice.send("hi");
  await bob.openChat(alice);
  await alice.page.getByRole("button", { name: "Block", exact: true }).click();
  await expect(alice.page.getByRole("button", { name: "Unblock" })).toBeVisible();
  await bob.send("why?");
  await expect(bob.message("why?")).toContainText("Not sent: You can't send messages in this chat");
  await alice.page.getByRole("button", { name: "Unblock" }).click();
  await expect(alice.page.getByRole("button", { name: "Block", exact: true })).toBeVisible();
  await bob.message("why?").getByRole("button", { name: "Try again" }).click();
  await expect(alice.message("why?")).toBeVisible();
});
