import { expect, test, type Browser, type BrowserContext, type Page } from "@playwright/test";

const contexts: BrowserContext[] = [];
test.afterEach(() => Promise.all(contexts.splice(0).map((context) => context.close())));

/** Somebody with a browser of their own: nothing is shared, neither storage nor connection. */
export class Person {
  private constructor(readonly name: string, readonly page: Page) {}

  static async register(browser: Browser, name: string) {
    const context = await browser.newContext();
    contexts.push(context);
    const page = await context.newPage();
    const person = new Person(`${name}-${crypto.randomUUID().slice(0, 8)}`, page);
    await page.goto("/");
    await page.getByRole("button", { name: "Create an account" }).click();
    await page.getByLabel("Username").fill(person.name);
    await page.getByLabel("Password").fill("test-password");
    await page.getByRole("button", { name: "Register" }).click();
    await expect(page.getByText("No chats yet")).toBeVisible();
    return person;
  }

  async startChat(other: Person) {
    await this.page.getByRole("button", { name: "New chat" }).click();
    await this.page.getByLabel("Their username").fill(other.name);
    await this.page.getByRole("button", { name: "Start chat" }).click();
    await expect(this.page.getByRole("heading", { name: other.name })).toBeVisible();
  }

  openChat(other: Person) {
    return this.page.getByRole("button", { name: new RegExp(other.name) }).click();
  }

  async send(text: string) {
    const field = this.page.getByRole("textbox", { name: "Message" });
    await field.fill(text);
    await field.press("Enter");
  }

  message(text: string) {
    return this.page.locator("article").filter({ has: this.page.getByText(text, { exact: true }) });
  }

  /** Every message on the screen, in order. Including any that is there twice. */
  texts() {
    return this.page.locator("article p.text").allTextContents();
  }
}
