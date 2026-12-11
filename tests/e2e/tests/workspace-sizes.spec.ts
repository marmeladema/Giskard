import { test, expect, type Page } from "@playwright/test";
import {
  SCRIPTED_REPLY,
  SCRIPTED_SUBAGENT_TRIGGER,
  login,
  recordNotices,
  recordedNotices,
} from "./helpers";

/**
 * Workspace sizes ride on the thread list (`worktree_size` per thread, `checkout_size` per project)
 * and are refreshed by `thread_catalog_changed`. The replay server never measures anything, so the
 * real thread list is fetched and the sizes added to it: membership and revisions stay real and
 * still reconcile. `refreshKnownThreadLists()` stands in for the invalidation.
 */

const GIB = 1024 ** 3;
const MIB = 1024 ** 2;

type LargeDir = { path: string; bytes: number };
type WorkspaceSize = {
  path: string | null;
  bytes: number | null;
  measured_at: string | null;
  attempted_at: string | null;
  partial: boolean;
  unreadable_dirs: number;
  error: string | null;
  large_dirs: LargeDir[];
};

let clock = Date.parse("2026-12-11T09:00:00Z");
/** A distinct timestamp per call, so every new measurement has its own `attempted_at`. */
function stamp(): string {
  clock += 60_000;
  return new Date(clock).toISOString();
}

function size(bytes: number | null, extra: Partial<WorkspaceSize> = {}): WorkspaceSize {
  const at = stamp();
  return {
    path: "/srv/giskard/worktrees/demo",
    bytes,
    measured_at: bytes === null ? null : at,
    attempted_at: bytes === null && !extra.error ? null : at,
    partial: false,
    unreadable_dirs: 0,
    error: null,
    large_dirs: [],
    ...extra,
  };
}

/** What the patched thread lists add; `enabled: false` leaves them as the replay server sends them. */
type Sizes = { enabled: boolean; checkout: WorkspaceSize | null; worktrees: Map<string, WorkspaceSize> };

async function patchThreadLists(page: Page, sizes: Sizes): Promise<void> {
  await page.route(/\/api\/projects\/[^/]+\/threads$/, async route => {
    if (route.request().method() !== "GET") return route.fallback();
    const response = await route.fetch();
    const body = await response.json();
    if (sizes.enabled) {
      if (sizes.checkout) body.checkout_size = sizes.checkout;
      for (const thread of body.threads) {
        const worktree = sizes.worktrees.get(String(thread.id));
        if (worktree) thread.worktree_size = worktree;
      }
    }
    await route.fulfill({ response, json: body });
  });
}

async function refreshLists(page: Page): Promise<void> {
  await page.evaluate(() =>
    (window as unknown as { refreshKnownThreadLists: () => Promise<void> }).refreshKnownThreadLists(),
  );
}

async function createThread(
  page: Page,
  message: string,
  opts: { worktree?: boolean; reply?: string } = {},
): Promise<string> {
  await page.locator(".proj", { hasText: "Demo" }).locator(".project-add").click();
  if (opts.worktree) await page.locator("#gitStrategySel").selectOption("worktree");
  await page.locator("#input").fill(message);
  await page.locator("#sendBtn").click();
  if (opts.reply) {
    await expect(page.locator("#transcript .msg.agent", { hasText: opts.reply })).toBeVisible();
  } else {
    await expect(page.getByRole("button", { name: "Open linked thread" })).toBeVisible();
  }
  const tid = await page.locator(".thread.active").getAttribute("data-tid");
  expect(tid).toBeTruthy();
  return tid as string;
}

/**
 * Waits until the project's thread list stops changing (a sub-agent's turn finishing bumps its
 * thread), so a rebuild seen later is one the test caused.
 */
async function settleThreadList(page: Page, pid: string): Promise<void> {
  let previous = "";
  await expect.poll(async () => {
    const current = await page.evaluate(async pid => {
      const response = await fetch(`/api/projects/${pid}/threads`);
      return JSON.stringify((await response.json()).threads);
    }, pid);
    const settled = current === previous;
    previous = current;
    return settled;
  }, { intervals: [500] }).toBe(true);
}

function threadRow(page: Page, tid: string) {
  return page.locator(".thread-row", { has: page.locator(`.thread[data-tid="${tid}"]`) });
}

function rowBadge(page: Page, tid: string) {
  return page.locator(`.size-badge[data-tid="${tid}"]`);
}

function demoCheckoutBadge(page: Page) {
  return page.locator(".proj", { hasText: "Demo" }).locator(".size-badge[data-size-pid]");
}

function demoProjectId(page: Page): Promise<string> {
  return page.locator(".proj", { hasText: "Demo" }).getAttribute("data-pid") as Promise<string>;
}

test.describe("workspace sizes", () => {
  const sizes: Sizes = { enabled: true, checkout: null, worktrees: new Map() };
  const consoleErrors: string[] = [];

  test.beforeEach(async ({ page }) => {
    sizes.enabled = true;
    sizes.checkout = size(3 * GIB, { path: "/srv/demo" });
    sizes.worktrees = new Map();
    consoleErrors.length = 0;
    page.on("console", message => {
      if (message.type() === "error") consoleErrors.push(message.text());
    });
    await patchThreadLists(page, sizes);
    await login(page);
  });

  test("badge text and colour follow the size", async ({ page }) => {
    const views = await page.evaluate(sizes => {
      const app = window as unknown as {
        workspaceSizeView: (size: unknown, label: string) => { text: string; level: string; tooltip: string };
      };
      return sizes.map(s => app.workspaceSizeView(s, "Worktree"));
    }, [
      size(4.99 * GIB),
      size(5 * GIB),
      size(9.99 * GIB),
      size(10 * GIB),
      size(850 * MIB),
      size(null),
      size(null, { error: "permission denied" }),
      size(12.4 * GIB, { partial: true, unreadable_dirs: 2 }),
      size(12.4 * GIB, { error: "root vanished" }),
    ]);
    expect(views.map(v => [v.text, v.level])).toEqual([
      ["4.9G", "green"],
      ["5.0G", "yellow"],
      ["9.9G", "yellow"],
      ["10.0G", "red"],
      ["850M", "green"],
      ["…", "unknown"],
      ["?", "unknown"],
      ["12.4G+", "red"],
      ["12.4G!", "red"],
    ]);
    // Colour is never the only signal: the tooltip names the range, and an error says when the
    // last attempt failed and that the size is older.
    expect(views[1].tooltip).toContain("5 to 10 GiB");
    expect(views[5].tooltip).toContain("not measured yet");
    expect(views[6].tooltip).toContain("permission denied");
    expect(views[7].tooltip).toContain("2 unreadable directories were skipped");
    expect(views[8].tooltip).toMatch(/failed: root vanished\. The size is from /);
  });

  test("sidebar badges: worktree rows, the project row, archived rows", async ({ page }) => {
    const shared = await createThread(page, "Sizes: a thread in the checkout", { reply: SCRIPTED_REPLY });
    const isolated = await createThread(page, "Sizes: a thread in its own worktree", {
      worktree: true, reply: SCRIPTED_REPLY,
    });
    sizes.worktrees.set(isolated, size(12 * GIB, {
      large_dirs: [{ path: "target", bytes: 9 * GIB }],
    }));
    await refreshLists(page);

    await expect(rowBadge(page, isolated)).toHaveText("12.0G");
    await expect(rowBadge(page, isolated)).toHaveClass(/size-red/);
    await expect(rowBadge(page, isolated)).toHaveAttribute("title", /target {2}9\.0G/);
    // A thread in the checkout has no space of its own: the project row carries it.
    await expect(rowBadge(page, shared)).toHaveCount(0);
    await expect(threadRow(page, shared)).toBeVisible();
    await expect(demoCheckoutBadge(page)).toHaveText("3.0G");
    await expect(demoCheckoutBadge(page)).toHaveClass(/size-green/);

    // Archived threads are measured too, and keep their badge in the folded section.
    await threadRow(page, isolated).locator(".thread-menu-btn").click();
    await threadRow(page, isolated).locator(".thread-menu button", { hasText: "Archive" }).click();
    const demo = page.locator(".proj", { hasText: "Demo" });
    const archived = demo.locator(".archived-threads");
    await expect(archived.locator(`.thread[data-tid="${isolated}"]`)).toBeAttached();
    if ((await demo.locator(".archived-toggle").getAttribute("aria-expanded")) !== "true") {
      await demo.locator(".archived-toggle").click();
    }
    await expect(archived.locator(`.size-badge[data-tid="${isolated}"]`)).toBeVisible();
    await expect(archived.locator(`.size-badge[data-tid="${isolated}"]`)).toHaveText("12.0G");
  });

  test("header badge follows the open thread's workspace", async ({ page }) => {
    const owner = await createThread(page, SCRIPTED_SUBAGENT_TRIGGER, { worktree: true });
    const ownerTitle = (await page.locator(`.thread[data-tid="${owner}"]`).getAttribute("data-title"))!;
    sizes.worktrees.set(owner, size(6 * GIB, {
      large_dirs: [
        { path: "target", bytes: 4 * GIB },
        { path: "target/debug", bytes: 3 * GIB },
      ],
    }));
    sizes.checkout = size(1 * GIB, { path: "/srv/demo" });
    await refreshLists(page);

    const disk = page.locator("#diskBtn");
    await expect(disk).toBeVisible();
    await expect(page.locator("#diskSize")).toHaveText("6.0G");
    await expect(disk).toHaveClass(/size-yellow/);
    await disk.click();
    const menu = page.locator("#diskMenu");
    await expect(menu).toBeVisible();
    await expect(menu.locator(".disk-context")).toHaveText("This thread's worktree");
    await expect(menu.locator(".disk-dir")).toHaveCount(2);
    await expect(menu.locator(".disk-dir").nth(0)).toContainText("target");
    await expect(menu.locator(".disk-dir").nth(0)).toContainText("4.0G");
    // Nested directories are indented under their parent.
    expect(await menu.locator(".disk-dir").nth(1).evaluate(el => getComputedStyle(el).paddingLeft))
      .toBe("12px");
    await menu.locator("#diskClose").click();

    // A sub-agent works in its owner's worktree and shows that size, saying whose it is.
    await page.locator("#subagentsBtn").click();
    await page.locator("#subagentsMenu .subagent-card").first().click();
    await expect.poll(async () => page.evaluate(() =>
      JSON.parse(localStorage.getItem("giskard.lastThread") || "null")?.tid)).not.toBe(owner);
    await expect(page.locator("#diskSize")).toHaveText("6.0G");
    await disk.click();
    await expect(menu.locator(".disk-context")).toHaveText(`Worktree of ${ownerTitle}`);
    // Re-measure names the open thread; the server resolves it to its owner's worktree.
    const child = await page.evaluate(() =>
      JSON.parse(localStorage.getItem("giskard.lastThread") || "null")?.tid as string);
    const posted: string[] = [];
    await page.route(/\/workspace-size\/refresh$/, async route => {
      posted.push(new URL(route.request().url()).pathname);
      await route.fulfill({ status: 202 });
    });
    await menu.locator("#diskRemeasure").click();
    await expect(menu.locator("#diskRemeasure")).toHaveText("Re-measure requested");
    expect(posted).toHaveLength(1);
    expect(posted[0]).toContain(`/threads/${child}/workspace-size/refresh`);
    await menu.locator("#diskClose").click();

    // A thread in the checkout shows the checkout.
    await createThread(page, "Sizes: header for a checkout thread", { reply: SCRIPTED_REPLY });
    await expect(page.locator("#diskSize")).toHaveText("1.0G");
    await expect(disk).toHaveClass(/size-green/);
    await disk.click();
    await expect(menu.locator(".disk-context")).toHaveText(
      "Main checkout, shared by this project's threads without a worktree of their own",
    );
    await expect(menu.locator(".disk-path")).toHaveText("/srv/demo");
  });

  test("Re-measure posts the open thread's route and reports failures", async ({ page }) => {
    const tid = await createThread(page, "Sizes: re-measure", { worktree: true, reply: SCRIPTED_REPLY });
    const pid = await demoProjectId(page);
    sizes.worktrees.set(tid, size(null));
    await refreshLists(page);

    const statuses: number[] = [];
    const posted: string[] = [];
    await page.route(/\/workspace-size\/refresh$/, async route => {
      posted.push(new URL(route.request().url()).pathname);
      const status = statuses.shift() ?? 202;
      await route.fulfill(status === 202
        ? { status }
        : { status, contentType: "application/json", body: JSON.stringify({ error: `status ${status}` }) });
    });

    await page.locator("#diskBtn").click();
    const button = page.locator("#diskRemeasure");
    // A first walk is already pending.
    await expect(page.locator("#diskSize")).toHaveText("…");
    await expect(button).toBeDisabled();

    const measured = size(2 * GIB);
    sizes.worktrees.set(tid, measured);
    await refreshLists(page);
    await expect(page.locator("#diskSize")).toHaveText("2.0G");
    await expect(button).toBeEnabled();

    await button.click();
    await expect(button).toHaveText("Re-measure requested");
    await expect(button).toBeDisabled();
    expect(posted).toEqual([`/api/projects/${pid}/threads/${tid}/workspace-size/refresh`]);

    // A refetch that brings no new attempt leaves it waiting…
    await refreshLists(page);
    await expect(button).toHaveText("Re-measure requested");
    // …and the walk it asked for, which always publishes, ends the wait.
    sizes.worktrees.set(tid, { ...measured, measured_at: stamp(), attempted_at: stamp() });
    await refreshLists(page);
    await expect(button).toHaveText("Re-measure");
    await expect(button).toBeEnabled();

    await recordNotices(page);
    for (const status of [404, 503]) {
      statuses.push(status);
      await button.click();
      await expect(button).toBeEnabled();
      await expect(button).toHaveText("Re-measure");
    }
    const notices = await recordedNotices(page);
    expect(notices.map(n => n.text)).toEqual([
      expect.stringContaining("Re-measure failed"),
      expect.stringContaining("Re-measure failed"),
    ]);
  });

  test("the Disk popover behaves like the other header popovers", async ({ page }) => {
    const tid = await createThread(page, "Sizes: popover", { worktree: true, reply: SCRIPTED_REPLY });
    sizes.worktrees.set(tid, size(2 * GIB));
    await refreshLists(page);
    const disk = page.locator("#diskBtn");
    const menu = page.locator("#diskMenu");

    // One header popover at a time, both ways.
    await disk.click();
    await expect(menu).toBeVisible();
    await page.locator("#tasksBtn").click();
    await expect(page.locator("#tasksMenu")).toBeVisible();
    await expect(menu).toBeHidden();
    await disk.click();
    await expect(menu).toBeVisible();
    await expect(page.locator("#tasksMenu")).toBeHidden();

    // Escape and an outside click close it.
    await page.keyboard.press("Escape");
    await expect(menu).toBeHidden();
    await disk.click();
    await expect(menu).toBeVisible();
    await page.locator("#transcript").click({ position: { x: 5, y: 5 } });
    await expect(menu).toBeHidden();

    // "Re-measure requested" lasts until the popover closes.
    let answer: ((status: number) => void) | null = null;
    const held = () => expect.poll(() => answer !== null).toBe(true);
    const reply = (status: number) => { const send = answer!; answer = null; send(status); };
    await page.route(/\/workspace-size\/refresh$/, async route => {
      const status = await new Promise<number>(resolve => { answer = resolve; });
      await route.fulfill(status === 202
        ? { status }
        : { status, contentType: "application/json", body: JSON.stringify({ error: "monitor stopped" }) });
    });
    await disk.click();
    const button = page.locator("#diskRemeasure");
    await button.click();
    await expect(button).toBeDisabled();
    await held();
    reply(202);
    await expect(button).toHaveText("Re-measure requested");
    await page.locator("#diskClose").click();
    await disk.click();
    await expect(button).toHaveText("Re-measure");
    await expect(button).toBeEnabled();

    // A failure is reported even when the popover was closed while the request was out.
    await recordNotices(page);
    await button.click();
    await expect(button).toBeDisabled();
    await page.locator("#diskClose").click();
    await held();
    reply(503);
    await expect.poll(async () => (await recordedNotices(page)).map(n => n.text))
      .toEqual([expect.stringContaining("Re-measure failed")]);
  });

  test("hidden on a draft and when the list carries no sizes", async ({ page }) => {
    const tid = await createThread(page, "Sizes: hidden states", { worktree: true, reply: SCRIPTED_REPLY });
    sizes.worktrees.set(tid, size(1 * GIB));
    await refreshLists(page);
    await expect(page.locator("#diskBtn")).toBeVisible();
    await expect(rowBadge(page, tid)).toBeVisible();

    await page.locator(".proj", { hasText: "Demo" }).locator(".project-add").click();
    await expect(page.locator("#input")).toBeVisible();
    await expect(page.locator("#diskWrap")).toBeHidden();

    await page.locator(`.thread[data-tid="${tid}"]`).click();
    await expect(page.locator("#diskBtn")).toBeVisible();

    // A server that runs no monitor lists no sizes: every badge goes.
    sizes.enabled = false;
    await refreshLists(page);
    await expect(page.locator("#diskWrap")).toBeHidden();
    await expect(page.locator(".size-badge:visible")).toHaveCount(0);
    await expect(page.locator(`.thread[data-tid="${tid}"]`)).toBeVisible();
  });

  test("a size-only refetch leaves menus, popovers and renames alone", async ({ page }) => {
    const owner = await createThread(page, SCRIPTED_SUBAGENT_TRIGGER, { worktree: true });
    const other = await createThread(page, "Sizes: a second worktree", { worktree: true, reply: SCRIPTED_REPLY });
    const pid = await demoProjectId(page);
    await settleThreadList(page, pid);
    sizes.worktrees.set(owner, size(1 * GIB));
    sizes.worktrees.set(other, size(2 * GIB));
    await refreshLists(page);
    await page.locator(`.thread[data-tid="${owner}"]`).click();
    await expect(page.locator("#diskSize")).toHaveText("1.0G");

    // An open row menu.
    await threadRow(page, other).locator(".thread-menu-btn").click();
    const otherMenu = threadRow(page, other).locator(".thread-menu");
    await expect(otherMenu).toBeVisible();
    sizes.worktrees.set(owner, size(1.5 * GIB));
    await refreshLists(page);
    await expect(rowBadge(page, owner)).toHaveText("1.5G");
    await expect(page.locator("#diskSize")).toHaveText("1.5G");
    await expect(otherMenu).toBeVisible();
    await page.keyboard.press("Escape");

    // An open Agents popover keeps its very elements.
    await page.locator("#subagentsBtn").click();
    const card = page.locator("#subagentsMenu .subagent-card").first();
    await expect(card).toBeVisible();
    await card.evaluate(el => { (el as unknown as { marked: boolean }).marked = true; });
    sizes.worktrees.set(owner, size(1.6 * GIB));
    await refreshLists(page);
    await expect(rowBadge(page, owner)).toHaveText("1.6G");
    expect(await card.evaluate(el => (el as unknown as { marked?: boolean }).marked)).toBe(true);
    await page.locator("#subagentsClose").click();

    // An inline rename in progress, whose row's badge still updates.
    await threadRow(page, other).locator(".thread-menu-btn").click();
    await threadRow(page, other).locator(".thread-menu button", { hasText: "Rename" }).click();
    const input = page.locator(`.thread-title-input[data-tid="${other}"]`);
    await expect(input).toBeVisible();
    await input.fill("Sizes: renamed while measuring");
    sizes.worktrees.set(other, size(7 * GIB));
    await refreshLists(page);
    await expect(input).toBeVisible();
    await expect(input).toHaveValue("Sizes: renamed while measuring");
    await expect(rowBadge(page, other)).toHaveText("7.0G");
    await expect(rowBadge(page, other)).toHaveClass(/size-yellow/);
    // Committing the rename redraws the row from the server's answer, which carries no size; the
    // badge comes back from the side map.
    await input.press("Enter");
    await expect(page.locator(`.thread[data-tid="${other}"]`)).toHaveAttribute(
      "data-title", "Sizes: renamed while measuring",
    );
    await expect(rowBadge(page, other)).toHaveText("7.0G");

    // Any other change rebuilds the list: a rename made elsewhere.
    await page.locator(`.thread[data-tid="${owner}"]`).evaluate(el => {
      (el as unknown as { marked: boolean }).marked = true;
    });
    const renamed = await page.evaluate(async ([pid, tid]) => {
      const response = await fetch(`/api/projects/${pid}/threads/${tid}/title`, {
        method: "PATCH",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ title: "Sizes: renamed elsewhere" }),
      });
      return response.ok;
    }, [pid, other]);
    expect(renamed).toBe(true);
    await refreshLists(page);
    await expect(page.locator(`.thread[data-tid="${other}"]`)).toHaveAttribute(
      "data-title", "Sizes: renamed elsewhere",
    );
    expect(await page.locator(`.thread[data-tid="${owner}"]`).evaluate(
      el => (el as unknown as { marked?: boolean }).marked,
    )).toBeUndefined();
    await expect(rowBadge(page, other)).toHaveText("7.0G");

    // Sizes live beside the revisioned projection, so none of this was a conflicting snapshot.
    expect(consoleErrors.filter(text => text.includes("Conflicting thread"))).toEqual([]);
  });

  test("rebuilding the project list keeps every project's rows and badges", async ({ page }) => {
    const tid = await createThread(page, "Sizes: survives a project reload", {
      worktree: true, reply: SCRIPTED_REPLY,
    });
    sizes.worktrees.set(tid, size(4 * GIB));
    await refreshLists(page);
    await expect(rowBadge(page, tid)).toHaveText("4.0G");

    // What adding or removing a project does: the sidebar is rebuilt while the lists are cached,
    // and those lists come back unchanged.
    await page.evaluate(() => (window as unknown as { loadProjects: () => Promise<void> }).loadProjects());
    await expect(page.locator(`.thread[data-tid="${tid}"]`)).toBeVisible();
    await expect(rowBadge(page, tid)).toHaveText("4.0G");
    await expect(demoCheckoutBadge(page)).toHaveText("3.0G");
    await expect(page.locator("#diskSize")).toHaveText("4.0G");
  });
});
