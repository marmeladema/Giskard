import { test, expect, type Page } from "@playwright/test";
import { SCRIPTED_REPLY, login } from "./helpers";

// Creating a project from the new-project modal (the sidebar "+" under "Projects") must land on
// that project's draft view, not leave the previously selected thread on screen. This drives the
// real modal — folder picker, name field, Create button — rather than creating the project
// server-side, so it guards the `newThread(id)` call in `$("pmCreate").onclick`.
//
// The replay server seeds one "Demo" project and leaves `browse.roots` unset, so the picker can
// reach the whole filesystem and `/tmp` is a valid project directory (the server-side create
// helpers in other specs use `dir: "/tmp"` for the same reason).
test.describe("new-project modal", () => {
  test.beforeEach(async ({ page }) => {
    await login(page);
  });

  // Remove a project created during a test so it does not leak into the shared server state for
  // the rest of the serial suite. Best-effort: the project is gone from the assertions' perspective
  // once the draft landed, so a failed cleanup should not fail the test.
  async function cleanupProject(page: Page, id: string): Promise<void> {
    // Swallow failures: this runs in a `finally`, so an unhandled rejection here would mask the
    // real assertion error. A delete against a valid id does not normally fail, but the test's
    // own result is what matters.
    try {
      await page.evaluate(async (projectId) => {
        await fetch(`/api/projects/${projectId}`, { method: "DELETE" });
      }, id);
    } catch {
      // Best-effort cleanup; nothing to act on here.
    }
  }

  test("creating a project opens its draft view", async ({ page }) => {
    const projectCountBefore = await page.locator(".proj").count();

    // Open the new-project modal from the sidebar header.
    await page.locator("#newProj").click();
    await expect(page.locator("#projectModal")).toHaveClass(/open/);

    // The modal asks for a folder and a name, and nothing else: a project's harness is not running
    // until it exists, so there is no model catalog to offer here. The replay server declares one
    // harness, so the harness select stays hidden too.
    await expect(page.locator("#pmModel")).toHaveCount(0);
    await expect(page.locator("#pmHarnessField")).toBeHidden();
    const createRequest = page.waitForRequest(
      (r) => r.method() === "POST" && new URL(r.url()).pathname === "/api/projects",
    );

    // Browse the picker to /tmp. The modal reopens where the browser last browsed (persisted in
    // localStorage), so the start is not fixed; `browseTo` walks up to "/" then down into the
    // target, which works from any starting directory.
    await browseTo(page, "/tmp");
    await expect(page.locator("#pmPath")).toHaveText("/tmp");

    // Give the project a unique name so we can locate its row after the sidebar reloads.
    const projectName = `Modal project ${Date.now()}`;
    await page.locator("#pmName").fill(projectName);

    // The POST creates the project and returns its id; `newThread(id)` then opens the draft.
    const created = page.waitForResponse(
      (r) => r.request().method() === "POST" && new URL(r.url()).pathname === "/api/projects",
    );
    await page.locator("#pmCreate").click();
    // Absent from the DOM is not the same as absent from the request: the payload must name no
    // model either, since a project record no longer stores one.
    const payload = (await createRequest).postDataJSON();
    expect(payload).not.toHaveProperty("default_model");
    // With a single declaration there is no choice, so the server default applies.
    expect(payload).not.toHaveProperty("harness");
    const createdJson = (await (await created).json()) as { id: string };
    const projectId = createdJson.id;

    try {
      // The modal closes and the sidebar reloads with the new project.
      await expect(page.locator("#projectModal")).not.toHaveClass(/open/);
      await expect(page.locator(".proj")).toHaveCount(projectCountBefore + 1);

      // The new project's row is present and is the active selection (a draft in that project is
      // open, so the project name is highlighted, not any thread row).
      const projectRow = page.locator(".proj", { hasText: projectName });
      await expect(projectRow).toBeVisible();
      const projectNameBtn = projectRow.locator(".project-name");
      await expect(projectNameBtn).toHaveClass(/\bactive\b/);
      await expect(projectNameBtn).toHaveAttribute("aria-current", "true");
      await expect(page.locator(".thread.active")).toHaveCount(0);

      // The view is the new project's draft: the transcript shows the draft explainer and the
      // composer is visible, focused, and ready. The title bar names the new project.
      await expect(page.locator("#composer")).toBeVisible();
      await expect(page.locator("#input")).toBeVisible();
      await expect(page.locator("#input")).toBeFocused();
      await expect(page.locator("#transcript .draft-empty")).toBeVisible();
      await expect(page.locator("#transcript")).toContainText("Start a new thread");
      await expect(page.locator("#mbTitle")).toContainText(projectName);

      // The draft's starting model is derived from the new project's catalog — a project record
      // stores none — so the picker shows the configured model and Send becomes available, the
      // same end state as the per-project "+".
      // Type first: an empty composer disables Send for its own reason, which would mask whether
      // the model resolved.
      await expect(page.locator("#modelPickerBtn")).toContainText("Replay Model");
      const message = "First message in the modal-created project";
      await page.locator("#input").fill(message);
      await expect(page.locator("#sendBtn")).toBeEnabled();

      // A message can actually be sent from this draft, proving the composer is live and the
      // project is usable, not just drawn.
      await page.locator("#sendBtn").click();
      await expect(
        page.locator("#transcript .msg.user", { hasText: message }),
      ).toBeVisible();
      await expect(
        page.locator("#transcript .msg.agent", { hasText: SCRIPTED_REPLY }),
      ).toBeVisible();
      // Sending created a real thread, so a thread row now exists and takes the active highlight.
      await expect(page.locator(".thread.active")).toHaveCount(1);
      await expect(projectNameBtn).not.toHaveClass(/\bactive\b/);
    } finally {
      await cleanupProject(page, projectId);
    }
  });

  // A server with the given `browse.roots` and folders. The replay server leaves the roots unset, so
  // narrowed ones are mocked; `browse_roots_lists_the_roots_that_exist` covers the real answer.
  async function mockRoots(page: Page, roots: string[], folders: Record<string, string[]>) {
    await page.route("**/api/browse/roots", (route) => route.fulfill({ json: { roots } }));
    await page.route("**/api/browse?*", async (route) => {
      const path = new URL(route.request().url()).searchParams.get("path") ?? "";
      if (!(path in folders)) {
        await route.fulfill({ status: 403, body: "path outside allowed roots" });
        return;
      }
      const entries = folders[path].map((name) => (
        { name, is_dir: true, size: 0, mtime: "2027-01-01T00:00:00Z" }
      ));
      await route.fulfill({ json: { path, entries } });
    });
  }

  test("with one browse root the picker opens it and goes no higher", async ({ page }) => {
    await mockRoots(page, ["/srv/one"], { "/srv/one": ["sub"], "/srv/one/sub": [] });
    const up = page.locator("#pmList .direntry[data-nav='up']");

    // Neither "/" nor a folder remembered from before is inside the root.
    await page.evaluate(() => localStorage.setItem("giskard.lastBrowse", "/srv/one-before"));
    await page.locator("#newProj").click();
    await expect(page.locator("#pmPath")).toHaveText("/srv/one");
    await expect(page.locator("#pmErr")).toBeEmpty();
    await expect(up).toHaveCount(0);

    await page.locator("#pmList .direntry", { hasText: "sub" }).click();
    await expect(page.locator("#pmPath")).toHaveText("/srv/one/sub");
    await up.click();
    await expect(page.locator("#pmPath")).toHaveText("/srv/one");

    // A remembered folder inside the root that no longer opens falls back to the root too.
    await page.locator("#pmCancel").click();
    await page.evaluate(() => localStorage.setItem("giskard.lastBrowse", "/srv/one/deleted"));
    await page.locator("#newProj").click();
    await expect(page.locator("#pmPath")).toHaveText("/srv/one");
    await expect(page.locator("#pmErr")).toBeEmpty();
  });

  test("with several browse roots the picker lists them", async ({ page }) => {
    await mockRoots(page, ["/srv/one", "/srv/two"], { "/srv/one": ["sub"], "/srv/two": [] });
    const rows = page.locator("#pmList .direntry");
    const up = page.locator("#pmList .direntry[data-nav='up']");

    await page.locator("#newProj").click();
    await expect(rows).toHaveText([/\/srv\/one/, /\/srv\/two/]);
    // The list is no folder to create anything in.
    await expect(page.locator("#pmNewFolder")).toBeDisabled();
    await page.locator("#pmName").fill("Nowhere yet");
    await page.locator("#pmCreate").click();
    await expect(page.locator("#pmErr")).toHaveText("Pick a folder first.");

    await rows.first().click();
    await expect(page.locator("#pmPath")).toHaveText("/srv/one");
    await expect(page.locator("#pmNewFolder")).toBeEnabled();

    // Reopened, it is back in the last folder, and ".." still leads to the list.
    await page.locator("#pmCancel").click();
    await page.locator("#newProj").click();
    await expect(page.locator("#pmPath")).toHaveText("/srv/one");
    await up.click();
    await expect(rows).toHaveText([/\/srv\/one/, /\/srv\/two/]);
    await expect(up).toHaveCount(0);
  });

  // "/srv/one-before" starts with "/srv/one" but is not inside it.
  test("a folder whose path only starts like a root is not inside it", async ({ page }) => {
    await mockRoots(page, ["/srv/one", "/srv/one-before/x"], { "/srv/one-before/x": [] });
    const rows = page.locator("#pmList .direntry");

    await page.locator("#newProj").click();
    await rows.filter({ hasText: "/srv/one-before/x" }).click();
    await expect(page.locator("#pmPath")).toHaveText("/srv/one-before/x");
    await page.locator("#pmList .direntry[data-nav='up']").click();
    await expect(rows).toHaveCount(2);
    await expect(page.locator("#pmErr")).toBeEmpty();
  });

  test("typing selects a root by its own folder name", async ({ page }) => {
    await mockRoots(page, ["/srv/one", "/srv/two"], { "/srv/one": [], "/srv/two": [] });
    await page.locator("#newProj").click();
    await expect(page.locator("#pmList .direntry")).toHaveCount(2);

    await page.keyboard.type("tw");
    await expect(page.locator("#pmList .direntry.selected")).toHaveText(/\/srv\/two/);
    await page.keyboard.press("Enter");
    await expect(page.locator("#pmPath")).toHaveText("/srv/two");
  });

  // A slow answer for a folder the user has since left must not take over the picker: it would
  // change what "Create project" acts on.
  test("a late answer does not replace what the picker shows", async ({ page }) => {
    await mockRoots(page, ["/srv/one", "/srv/two"], { "/srv/one": ["slow"], "/srv/two": [] });
    let release: () => void = () => {};
    const held = new Promise<void>((resolve) => { release = resolve; });
    await page.route("**/api/browse?path=*slow", async (route) => {
      await held;
      await route.fulfill({ json: { path: "/srv/one/slow", entries: [] } });
    });
    const rows = page.locator("#pmList .direntry");

    await page.locator("#newProj").click();
    await rows.filter({ hasText: "/srv/one" }).click();
    await expect(page.locator("#pmPath")).toHaveText("/srv/one");
    const slowRequest = page.waitForRequest((r) => r.url().endsWith("slow"));
    await rows.filter({ hasText: "slow" }).click();
    await slowRequest;
    await page.locator("#pmList .direntry[data-nav='up']").click();
    await rows.filter({ hasText: "/srv/two" }).click();
    await expect(page.locator("#pmPath")).toHaveText("/srv/two");
    await page.locator("#pmName").fill("My name");

    const slowResponse = page.waitForResponse((r) => r.url().endsWith("slow"));
    release();
    await (await slowResponse).finished();
    // Give the late answer's handler a chance to run before asserting it did nothing.
    await page.evaluate(() => new Promise((resolve) => setTimeout(resolve, 100)));
    await expect(page.locator("#pmPath")).toHaveText("/srv/two");
    await expect(page.locator("#pmName")).toHaveValue("My name");
  });

  test("a long root path wraps on a narrow screen", async ({ page }) => {
    await mockRoots(page, [`/srv/${"long_folder_name_".repeat(6)}`, "/srv/two"], {});
    await page.setViewportSize({ width: 360, height: 740 });
    // The sidebar, with its "+", is a drawer at this width.
    await page.evaluate(() => document.getElementById("newProj")!.click());
    await expect(page.locator("#pmList .direntry")).toHaveCount(2);
    const overflow = await page.locator("#pmList").evaluate((el) => el.scrollWidth - el.clientWidth);
    expect(overflow).toBe(0);
  });

  test("the picker reports that the roots could not be listed", async ({ page }) => {
    await page.route("**/api/browse/roots", (route) => route.fulfill({ status: 500, body: "boom" }));
    await page.locator("#newProj").click();
    await expect(page.locator("#pmErr")).toContainText("Cannot list folders");
    await expect(page.locator("#pmNewFolder")).toBeDisabled();
  });

  test("without a usable browse root the picker says so", async ({ page }) => {
    await mockRoots(page, [], {});
    await page.locator("#newProj").click();
    await expect(page.locator("#pmErr")).toContainText("No folder to browse");
    await expect(page.locator("#pmList .direntry")).toHaveCount(0);
  });

  // Closing and reopening the modal while the first harness fetch is still in flight must not
  // leave both responses' options in the select: the first open's response is stale and dropped.
  test("reopening during a harness fetch does not duplicate options", async ({ page }) => {
    const harnesses = {
      harnesses: [
        { name: "codex-stable", kind: "codex", default: true },
        { name: "codex-nightly", kind: "codex", default: false },
      ],
    };
    let releaseFirst: () => void = () => {};
    const firstHeld = new Promise<void>((resolve) => { releaseFirst = resolve; });
    let firstServed: () => void = () => {};
    const firstDone = new Promise<void>((resolve) => { firstServed = resolve; });
    let calls = 0;
    await page.route("**/api/harnesses", async (route) => {
      calls += 1;
      if (calls === 1) {
        await firstHeld;
        await route.fulfill({ json: harnesses });
        firstServed();
        return;
      }
      await route.fulfill({ json: harnesses });
    });

    await page.locator("#newProj").click();
    await expect(page.locator("#projectModal")).toHaveClass(/open/);
    await expect.poll(() => calls).toBe(1);
    await page.locator("#pmCancel").click();
    await expect(page.locator("#projectModal")).not.toHaveClass(/open/);

    await page.locator("#newProj").click();
    await expect(page.locator("#projectModal")).toHaveClass(/open/);
    await expect(page.locator("#pmHarness option")).toHaveCount(2);

    // Only now let the first open's response arrive; it must not append a second set.
    releaseFirst();
    await firstDone;
    // Give the stale response's handler a chance to run before asserting it did nothing.
    await page.evaluate(() => new Promise((resolve) => setTimeout(resolve, 100)));
    await expect(page.locator("#pmHarness option")).toHaveCount(2);
    await expect(page.locator("#pmHarnessField")).toBeVisible();
    await expect(page.locator("#pmHarness")).toHaveValue("codex-stable");
    await page.locator("#pmCancel").click();
  });
});

/**
 * Navigate the new-project folder picker to an absolute path by walking up to "/" then down into
 * the target. The picker remembers the last browsed dir in localStorage and reopens there, so the
 * starting point is not fixed; walking via ".." to the root and then into the target works from any
 * start. Directories are selected by clicking their ".direntry" row.
 */
async function browseTo(page: Page, target: string): Promise<void> {
  // Walk up to the filesystem root. Each ".." row carries data-nav="up". The modal reopens where
  // the browser last browsed (persisted in localStorage), but each Playwright test gets a fresh
  // browser context with empty localStorage, so the start is "/" anyway; the walk-up handles any
  // in-test navigation that left the picker elsewhere and makes the descent deterministic.
  while (await page.locator("#pmList .direntry[data-nav='up']").count()) {
    await page.locator("#pmList .direntry[data-nav='up']").click();
  }
  await expect(page.locator("#pmPath")).toHaveText("/");

  // Descend into each component of the target path.
  const parts = target.split("/").filter(Boolean);
  for (const part of parts) {
    await page
      .locator("#pmList .direntry", { hasText: part })
      .first()
      .click();
  }
  await expect(page.locator("#pmPath")).toHaveText(target);
}
