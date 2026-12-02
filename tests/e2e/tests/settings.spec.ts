import { test, expect } from "@playwright/test";
import { readFile } from "node:fs/promises";
import { login, SCRIPTED_REPLY } from "./helpers";

test.describe("settings", () => {
  test.beforeEach(async ({ page }) => {
    await login(page);
  });

  test("opens the settings menu and closes it", async ({ page }) => {
    await expect(page.locator("#settingsMenu")).toBeHidden();
    await page.locator("#settingsBtn").click();
    await expect(page.locator("#settingsMenu")).toBeVisible();
    await page.locator("#settingsClose").click();
    await expect(page.locator("#settingsMenu")).toBeHidden();
  });

  test("switching appearance updates the document theme attribute", async ({ page }) => {
    await page.locator("#settingsBtn").click();
    const appearance = page.locator("#appearanceSel");

    await appearance.selectOption("terminal");
    await expect(page.locator("html")).toHaveAttribute("data-appearance", "terminal");

    await appearance.selectOption("bubbles");
    await expect(page.locator("html")).toHaveAttribute("data-appearance", "bubbles");

    await appearance.selectOption("ide");
    await expect(page.locator("html")).toHaveAttribute("data-appearance", "ide");
  });

  test("browser diagnostics download as a JSON file", async ({ page }) => {
    // A visibility change is recorded as a page entry of its own.
    await page.evaluate(() => document.dispatchEvent(new Event("visibilitychange")));
    await page.locator("#settingsBtn").click();
    await page.locator("#browserDiagnosticsBtn").click();
    await expect(page.locator("#browserDiagnosticsPanel")).toBeVisible();

    const [download] = await Promise.all([
      page.waitForEvent("download"),
      page.locator("#downloadBrowserDiagnosticsBtn").click(),
    ]);
    expect(download.suggestedFilename()).toMatch(/^giskard-diagnostics-.*\.json$/);
    const snapshot = JSON.parse(await readFile(await download.path(), "utf8"));
    expect(snapshot.version).toBe("browser-diagnostics-v1");
    expect(snapshot.environment.ui_version).toBeTruthy();
    expect(typeof snapshot.environment.time_zone).toBe("string");
    expect(typeof snapshot.environment.utc_offset_minutes).toBe("number");
    expect(typeof snapshot.environment.online).toBe("boolean");
    expect(snapshot.diagnostics).toContainEqual(expect.objectContaining({
      category: "page",
      reason: "page_visibility",
      detail: { state: "visible" },
    }));
  });

  test("a closed socket records how long it was open and idle", async ({ page }) => {
    await page.locator(".proj", { hasText: "Demo" }).locator(".project-add").click();
    await page.locator("#input").fill("Open a socket to close.");
    await page.locator("#sendBtn").click();
    await expect(page.locator("#transcript .msg.agent", { hasText: SCRIPTED_REPLY })).toBeVisible();

    // `state` is a top-level const of the page script, not a window property.
    await page.evaluate("state.ws.close()");
    const closed = await page.waitForFunction(() =>
      (window as any).browserDiagnosticsSnapshot().diagnostics
        .find((entry: any) => entry.reason === "ws_socket_closed")
    );
    const detail = (await closed.jsonValue()).detail;
    expect(detail.open_ms).toBeGreaterThanOrEqual(0);
    expect(detail.idle_ms).toBeGreaterThanOrEqual(0);
  });
});
