import { type Page, expect } from "@playwright/test";

/** The app password the replay server is configured with (see playwright.config.ts). */
export const PASSWORD = process.env.GISKARD_REPLAY_PASSWORD ?? "giskard";

/**
 * The exact reply the scripted replay harness streams on every turn. Kept in sync with
 * `SCRIPTED_REPLY` in `crates/giskard-server-replay/src/main.rs`.
 */
export const SCRIPTED_REPLY = "Hello from the scripted replay harness!";
export const SCRIPTED_STEERING_TRIGGER = "Hold this turn open for scripted steering.";
export const SCRIPTED_STEERING_REPLY = "Scripted steering accepted on the active turn.";
/** A steer the replay server refuses with a `refused` row; in sync with `SCRIPTED_REFUSED_STEER`. */
export const SCRIPTED_REFUSED_STEER = "Refuse this steer.";
/** A steer the replay server holds, then drops when its turn ends; in sync with `SCRIPTED_DROPPED_STEER`. */
export const SCRIPTED_DROPPED_STEER = "Drop this steer.";
export const SCRIPTED_DIFF_TRIGGER = "Trigger two scripted lazy diffs.";
export const SCRIPTED_DIFF_PATH = "src/lazy-diff.rs";
export const SCRIPTED_SUBAGENT_TRIGGER = "Spawn the scripted linked sub-agent.";
export const SCRIPTED_NESTED_SUBAGENT_TRIGGER = "Spawn a scripted nested sub-agent.";
/** A backgrounded delegation whose outcome row reaches its turn late, after the thread's next turn. */
export const SCRIPTED_BACKGROUND_SUBAGENT_TRIGGER = "Spawn a scripted background sub-agent.";
export const SCRIPTED_BACKGROUND_OUTCOME_TITLE = "Background child finished";
/** What the outcome row says once completed a second time; it first says "completed". */
export const SCRIPTED_BACKGROUND_OUTCOME_DETAIL = "stopped at its 2-turn limit before finishing";
/** A sub-agent that edits a file with a shell command 5 s after it starts, then works 10 s more. */
export const SCRIPTED_EDITING_SUBAGENT_TRIGGER = "Spawn a sub-agent that edits a file.";
export const SCRIPTED_EDITING_SUBAGENT_FILE = "child-edit.txt";
export const SCRIPTED_SUBAGENT_PROMPT = "Review the linked child task.";
export const SCRIPTED_SUBAGENT_REPLY = "Child replay output";

/**
 * Prompt that makes the scripted replay harness raise an approval request and then hold the turn
 * open (no turn-completed). Kept in sync with `SCRIPTED_APPROVAL_TRIGGER` in
 * `crates/giskard-server-replay/src/main.rs`.
 */
export const SCRIPTED_APPROVAL_TRIGGER = "Trigger a scripted approval request.";
export const SCRIPTED_EMPTY_FILE_APPROVAL_TRIGGER = "Trigger a path-free file approval request.";

/**
 * Prompt that raises an approval and then streams a harness error in the same still-open turn, so
 * the error is the last activity-bearing event of the turn. Kept in sync with
 * `SCRIPTED_APPROVAL_THEN_ERROR_*` in `crates/giskard-server-replay/src/main.rs`.
 */
export const SCRIPTED_APPROVAL_THEN_ERROR_TRIGGER = "Trigger an approval followed by an error.";
export const SCRIPTED_APPROVAL_THEN_ERROR_MESSAGE = "Scripted non-fatal harness error.";

/**
 * Prompt that raises a `requestUserInput` server request and holds the turn open. The scripted
 * harness never emits a resolved event for it, modelling a harness whose resolved event is late or
 * absent. Kept in sync with `SCRIPTED_SERVER_REQUEST_*` in
 * `crates/giskard-server-replay/src/main.rs`.
 */
export const SCRIPTED_SERVER_REQUEST_TRIGGER = "Trigger a scripted user input request.";
export const SCRIPTED_SERVER_REQUEST_QUESTION = "Which branch should I use?";
export const SCRIPTED_SERVER_REQUEST_ID = "scripted-server-request-1";
/**
 * Prompt that raises a server request and then streams a harness error in the same still-open
 * turn, so the error is the last activity-bearing event of the turn. Kept in sync with
 * `SCRIPTED_SERVER_REQUEST_THEN_ERROR_*` in
 * `crates/giskard-server-replay/src/main.rs`.
 */
export const SCRIPTED_SERVER_REQUEST_THEN_ERROR_TRIGGER =
  "Trigger a server request followed by an error.";
export const SCRIPTED_SERVER_REQUEST_THEN_ERROR_MESSAGE = "Scripted non-fatal harness error.";

/**
 * Prompt that spawns a linked child which raises an approval and then holds its turn open, while the
 * parent turn completes normally. Kept in sync with `SCRIPTED_SUBAGENT_APPROVAL_TRIGGER` and friends
 * in `crates/giskard-server-replay/src/main.rs`.
 */
export const SCRIPTED_SUBAGENT_APPROVAL_TRIGGER = "Spawn a sub-agent that needs approval.";
export const SCRIPTED_SUBAGENT_APPROVAL_ID = "scripted-subagent-approval-1";
export const SCRIPTED_SUBAGENT_APPROVAL_COMMAND = "rm -rf ./child-build";
export const SCRIPTED_APPROVAL_SUBAGENT_NAME = "Approval child";

/**
 * Prompt that makes the scripted replay harness stream a reasoning note before the canned reply, so
 * the collapsible "thinking" row can be driven from the browser. Kept in sync with
 * `SCRIPTED_REASONING_*` in `crates/giskard-server-replay/src/main.rs`.
 */
export const SCRIPTED_REASONING_TRIGGER = "Think out loud before replying.";
export const SCRIPTED_REASONING_SUMMARY = "Weighing the scripted options";
export const SCRIPTED_REASONING_DETAIL = "Then answering with the deterministic scripted reply.";

/**
 * Prompt that makes the scripted replay harness stream and complete the canned reply, then stream
 * `SCRIPTED_REASONING_DETAIL` into a reasoning note it never completes, holding the turn open. Kept
 * in sync with `SCRIPTED_STREAMING_HOLD_TRIGGER` in
 * `crates/giskard-server-replay/src/main.rs`.
 */
export const SCRIPTED_STREAMING_HOLD_TRIGGER = "Stream a note, then hold this turn open.";

/**
 * Prompt that makes the scripted replay harness echo the prompt as a user-message item, complete
 * twenty agent messages reading `Scripted reply K of 20`, then hold the turn open on the same
 * unfinished note as {@link SCRIPTED_STREAMING_HOLD_TRIGGER}. The replay server runs with
 * `[history] turn_items = 8`, so a reload leaves the oldest items out of the live snapshot. Kept in
 * sync with `SCRIPTED_LONG_TURN_*` in `crates/giskard-server-replay/src/main.rs`.
 */
export const SCRIPTED_LONG_TURN_TRIGGER = "Stream twenty replies, then hold this turn open.";
export const SCRIPTED_LONG_TURN_REPLIES = 20;
export const REPLAY_TURN_ITEMS = 8;

/** One entry recorded by the notification stub installed by {@link stubNotifications}. */
export type RecordedNotification = {
  title: string;
  body: string;
  tag: string;
  /** `requestId` is whatever the thread is waiting on — an approval or a server request. */
  data: { threadId?: string; requestId?: string } | null;
};

export type RecordedNotice = {
  text: string;
  classes: string[];
};

declare global {
  interface Window {
    __giskardNotifications?: RecordedNotification[];
    __giskardNotices?: RecordedNotice[];
  }
}

/** Record notices even when a later render clears them before Playwright can inspect the DOM. */
export async function recordNotices(page: Page): Promise<void> {
  await page.evaluate(() => {
    const calls: RecordedNotice[] = [];
    window.__giskardNotices = calls;
    const notices = document.querySelector("#notices");
    if (!notices) throw new Error("notice container not found");
    new MutationObserver((records) => {
      for (const record of records) {
        for (const node of record.addedNodes) {
          if (!(node instanceof Element)) continue;
          const added = node.matches(".notice")
            ? [node]
            : Array.from(node.querySelectorAll(".notice"));
          for (const notice of added) {
            calls.push({
              text: notice.textContent || "",
              classes: Array.from(notice.classList),
            });
          }
        }
      }
    }).observe(notices, { childList:true, subtree:true });
  });
}

export function recordedNotices(page: Page): Promise<RecordedNotice[]> {
  return page.evaluate(() => window.__giskardNotices ?? []);
}

/**
 * Replace both notification delivery paths (the `Notification` constructor and the service-worker
 * registration's `showNotification`) with recorders, and pre-grant permission. Headless Chromium
 * gives no way to read a real notification back, and the app picks its path at runtime, so both are
 * stubbed into one array. Must be called before the page navigates.
 */
export async function stubNotifications(page: Page): Promise<void> {
  await page.addInitScript(() => {
    const calls: RecordedNotification[] = [];
    (window as Window).__giskardNotifications = calls;
    const record = (title: string, options?: NotificationOptions) => {
      calls.push({
        title,
        body: (options && options.body) || "",
        tag: (options && options.tag) || "",
        data: (options && (options.data as RecordedNotification["data"])) || null,
      });
    };
    class StubNotification {
      static permission = "granted";
      static requestPermission() { return Promise.resolve("granted"); }
      onclick: (() => void) | null = null;
      onshow: (() => void) | null = null;
      onerror: (() => void) | null = null;
      onclose: (() => void) | null = null;
      constructor(title: string, options?: NotificationOptions) { record(title, options); }
      close() {}
    }
    Object.defineProperty(window, "Notification", {
      configurable: true, writable: true, value: StubNotification,
    });
    const registration = {
      active: true,
      scope: "/",
      showNotification: (title: string, options?: NotificationOptions) => {
        record(title, options);
        return Promise.resolve();
      },
      getNotifications: () => Promise.resolve([]),
    };
    Object.defineProperty(navigator, "serviceWorker", {
      configurable: true,
      value: {
        ready: Promise.resolve(registration),
        register: () => Promise.resolve(registration),
        addEventListener: () => {},
        controller: null,
      },
    });
  });
}

/** The notifications recorded so far, in order. */
export function recordedNotifications(page: Page): Promise<RecordedNotification[]> {
  return page.evaluate(() => (window as Window).__giskardNotifications ?? []);
}

/** The browser's currently selected `{ pid, tid }`, as persisted for reload restore. */
export function selectedThread(page: Page): Promise<{ pid: string; tid: string } | null> {
  return page.evaluate(() => JSON.parse(localStorage.getItem("giskard.lastThread") || "null"));
}

/**
 * Simulate the iOS Safari on-screen keyboard: shrink the *visual* viewport without resizing the
 * layout viewport, and fire the visualViewport `resize`/`scroll` events `syncAppHeight` listens
 * for. `window.innerHeight` stays at the viewport's full height, modelling Safari overlaying the
 * keyboard rather than resizing the page; `offsetTop` models the layout-viewport pan Safari applies
 * to reveal the focused composer. Playwright's headless Chromium has a real `visualViewport`, so its
 * properties are shadowed with getters rather than replaced.
 */
export async function simulateIOSKeyboard(
  page: Page,
  visibleHeight = 400,
  offsetTop = 0,
): Promise<void> {
  await page.evaluate(([vh, ot]) => {
    const vv = window.visualViewport!;
    Object.defineProperty(vv, "height", { configurable: true, get: () => vh });
    Object.defineProperty(vv, "offsetTop", { configurable: true, get: () => ot });
    vv.dispatchEvent(new Event("resize"));
    vv.dispatchEvent(new Event("scroll"));
  }, [visibleHeight, offsetTop]);
}

/** Log in through the real login form and wait for the app shell to become visible. */
export async function login(page: Page, password: string = PASSWORD): Promise<void> {
  await page.goto("/");
  await expect(page.locator("#login")).toBeVisible();
  await page.locator("#pw").fill(password);
  await page.getByRole("button", { name: "Log in" }).click();
  // The shell only gets the `open` class after `/api/login` succeeds and startApp() runs.
  await expect(page.locator("#app")).toHaveClass(/open/);
  // …which is before the project list has loaded. A test that counts projects, or plants cached
  // state that load would then prune, races it unless it waits; the seeded "Demo" row is the sign
  // it is done. Attached rather than visible: on a phone the list sits in the closed drawer.
  await expect(page.locator(".proj", { hasText: "Demo" })).toBeAttached();
}
