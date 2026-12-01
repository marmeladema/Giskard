import { test, expect, type Page } from "@playwright/test";
import {
  SCRIPTED_DROPPED_STEER,
  SCRIPTED_REFUSED_STEER,
  SCRIPTED_REPLY,
  SCRIPTED_STREAMING_HOLD_TRIGGER,
  SCRIPTED_STEERING_REPLY,
  SCRIPTED_STEERING_TRIGGER,
  login,
} from "./helpers";

// Globals of the page's app.js, reached from `page.evaluate`.
declare let state: any;
declare let send: (frame: any) => boolean;
declare function renderHistoryPage(msg: any): void;
declare function handleServer(msg: any, ws: any): void;
declare function beginBootstrapHold(): void;
declare function beginSubscribeBootstrap(): void;
declare function pendingSteerInput(): any;

const TURN = "01KX0000000000000000000009";
const NEVER = "1970-01-01T00:00:00Z";

/** Keep this tab's sends and steers from leaving it, so their rows stay pending. */
async function holdSends(page: Page) {
  await page.evaluate(() => {
    const realSend = send;
    send = (frame: any) =>
      frame && (frame.type === "send_input" || frame.type === "steer_input")
        ? true
        : realSend(frame);
  });
}

/** Deliver a server message as if the socket had, through the browser's own dispatch. */
async function deliver(page: Page, msg: any) {
  await page.evaluate((m) => {
    m.thread_id = m.thread_id ?? state.threadId;
    if (m.agent_event) m.agent_event.thread = state.threadId;
    handleServer(m, state.ws);
  }, msg);
}

/** Answer the pending input of `kind` with a fresh id, as the server's `input_assigned` does. */
async function assign(page: Page, kind: "prompt" | "steer"): Promise<string> {
  return page.evaluate((k) => {
    const entry: any = Array.from(state.pendingInputs.values()).find((e: any) => e.kind === k);
    const inputId = crypto.randomUUID();
    handleServer(
      { type: "input_assigned", thread_id: state.threadId, request_id: entry.token, input_id: inputId },
      state.ws,
    );
    return inputId;
  }, kind);
}

const userMessage = (text: string, inputId: string) => ({
  id: "01KX0000000000000000000010",
  harness_item_id: "echo",
  payload: { kind: "user_message", text, input_id: inputId },
  created_at: NEVER,
});

/** Open a fresh thread whose first turn has completed, so the composer sends over the WebSocket. */
async function openIdleThread(page: Page, firstPrompt: string) {
  await login(page);
  await page.locator(".proj", { hasText: "Demo" }).locator(".project-add").click();
  await page.locator("#input").fill(firstPrompt);
  await page.locator("#sendBtn").click();
  const transcript = page.locator("#transcript");
  await expect(transcript.locator(".msg.agent", { hasText: SCRIPTED_REPLY })).toBeVisible();
  await expect(page.locator("#stopBtn")).toBeHidden();
  return transcript;
}

// Spec IN5: the browser reconciles its optimistic rows by input id. Matching by text let any
// `user_message` with the same text confirm the pending row, including one in an older turn that
// a history page drew while the send was still pending. The pending row then looked confirmed, and
// the real echo, finding nothing pending, drew a second row.
test("an older turn with the same text does not confirm a pending send", async ({ page }) => {
  const transcript = await openIdleThread(page, "Start the thread.");
  const text = "Say it again.";

  // Hold the send on this side of the socket so its row stays pending; the frame is kept, to be
  // let through once the older turn is on screen.
  await page.evaluate(() => {
    const realSend = send;
    (globalThis as any).__releaseHeldSend = () => {
      send = realSend;
      return realSend((globalThis as any).__heldSend);
    };
    send = (frame: any) => {
      if (frame && frame.type === "send_input") {
        (globalThis as any).__heldSend = frame;
        return true;
      }
      return realSend(frame);
    };
  });
  await page.locator("#input").fill(text);
  await page.locator("#sendBtn").click();
  await expect(transcript.locator(".msg.user.pending", { hasText: text })).toHaveCount(1);

  // Scroll-up history brings in an older turn that said the same thing.
  await page.evaluate((older) => {
    state.pendingOlder = true;
    renderHistoryPage({ turns: [older], has_more: false });
  }, {
    id: "01KX0000000000000000000000",
    user_input: { type: "text", text },
    items: [{
      id: "01KX0000000000000000000001",
      harness_item_id: "older-user",
      payload: { kind: "user_message", text },
      created_at: "2026-11-01T00:00:00Z",
    }],
    status: { kind: "completed" },
    started_at: "2026-11-01T00:00:00Z",
    completed_at: "2026-11-01T00:00:01Z",
  });

  await expect(transcript.locator(".msg.user", { hasText: text })).toHaveCount(2);
  await expect(transcript.locator(".msg.user.pending", { hasText: text })).toHaveCount(1);

  // Now let the send through: its own echo confirms the pending row, and no third row appears.
  expect(await page.evaluate(() => (globalThis as any).__releaseHeldSend())).toBe(true);
  await expect(transcript.locator(".msg.agent", { hasText: SCRIPTED_REPLY })).toHaveCount(2);
  await expect(transcript.locator(".msg.user", { hasText: text })).toHaveCount(2);
  await expect(transcript.locator(".msg.user.pending, .msg.user.failed")).toHaveCount(0);
});

// A prompt sent over the WebSocket and a steer with the very same text: each echo confirms its own
// row by id, so the transcript holds one confirmed row per input and nothing pending or failed.
test("a steer with the prompt's own text confirms its own row", async ({ page }) => {
  const transcript = await openIdleThread(page, "Start the thread.");
  const input = page.locator("#input");
  const send = page.locator("#sendBtn");

  await input.fill(SCRIPTED_STEERING_TRIGGER);
  await send.click();
  await expect(page.locator("#stopBtn")).toBeVisible();
  const rows = transcript.locator(".msg.user", { hasText: SCRIPTED_STEERING_TRIGGER });
  await expect(rows).toHaveCount(1);
  await expect(transcript.locator(".msg.user.pending")).toHaveCount(0);

  // The trigger is read only when a turn starts, so steering with it just steers.
  await input.fill(SCRIPTED_STEERING_TRIGGER);
  await expect(send).toBeEnabled();
  await send.click();

  await expect(transcript.locator(".msg.agent", { hasText: SCRIPTED_STEERING_REPLY }))
    .toBeVisible();
  await expect(rows).toHaveCount(2);
  await expect(transcript.locator(".msg.user.pending")).toHaveCount(0);
  await expect(transcript.locator(".msg.user.failed")).toHaveCount(0);
});

// The same over a draft: the first prompt goes over HTTP, so nothing is pending for it once the
// thread opens, and the steer's echo still confirms only the steer's row.
test("a steer with a draft's first prompt text confirms its own row", async ({ page }) => {
  await login(page);
  await page.locator(".proj", { hasText: "Demo" }).locator(".project-add").click();
  const input = page.locator("#input");
  const send = page.locator("#sendBtn");
  const transcript = page.locator("#transcript");

  await input.fill(SCRIPTED_STEERING_TRIGGER);
  await send.click();
  await expect(page.locator("#stopBtn")).toBeVisible();
  const rows = transcript.locator(".msg.user", { hasText: SCRIPTED_STEERING_TRIGGER });
  await expect(rows).toHaveCount(1);

  await input.fill(SCRIPTED_STEERING_TRIGGER);
  await expect(send).toBeEnabled();
  await send.click();

  await expect(transcript.locator(".msg.agent", { hasText: SCRIPTED_STEERING_REPLY }))
    .toBeVisible();
  await expect(rows).toHaveCount(2);
  await expect(transcript.locator(".msg.user.pending")).toHaveCount(0);
  await expect(transcript.locator(".msg.user.failed")).toHaveCount(0);
});

// A turn that ends without echoing its prompt (stopped before the agent took it in) fails that
// prompt's row; its entry must not outlive the turn and be failed later in another send's place.
test("a prompt its turn never echoed fails when the turn ends", async ({ page }) => {
  const transcript = await openIdleThread(page, "Start the thread.");
  await holdSends(page);
  const text = "Never taken in.";
  await page.locator("#input").fill(text);
  await page.locator("#sendBtn").click();
  const inputId = await assign(page, "prompt");
  await deliver(page, { type: "event", agent_event: { kind: "turn_started", turn: TURN, input_id: inputId } });
  await deliver(page, {
    type: "event",
    agent_event: {
      kind: "turn_completed",
      turn: TURN,
      usage: { input: 0, output: 0, total: 0 },
      status: { kind: "interrupted" },
    },
  });
  await expect(transcript.locator(".msg.user.failed", { hasText: text })).toHaveCount(1);
  expect(await page.evaluate(() => state.pendingInputs.size)).toBe(0);
});

// Reconnect (spec IN5): a send no delta turn names, on a thread the bootstrap says is idle, never
// became a turn and is failed rather than silently dropped.
test("a reconnect fails a send that never became a turn", async ({ page }) => {
  const transcript = await openIdleThread(page, "Start the thread.");
  await holdSends(page);
  const text = "Lost in the drop.";
  await page.locator("#input").fill(text);
  await page.locator("#sendBtn").click();
  await assign(page, "prompt");
  await expect(page.locator("#stopBtn")).toBeVisible();
  await page.evaluate(() => { state.threadActiveTurn = false; });
  await deliver(page, { type: "history_delta", turns: [] });
  await expect(transcript.locator(".msg.user.failed", { hasText: text })).toHaveCount(1);
  // Nothing is running any more: the composer does not wait for a turn.
  await expect(page.locator("#stopBtn")).toBeHidden();
});

// Reconnect: a delta turn whose prompt is the pending send settled it while the socket was down. The
// persisted turn draws the prompt, once, and nothing is left pending or failed.
test("a reconnect delta naming the send leaves one confirmed row", async ({ page }) => {
  const transcript = await openIdleThread(page, "Start the thread.");
  await holdSends(page);
  const text = "Settled while away.";
  await page.locator("#input").fill(text);
  await page.locator("#sendBtn").click();
  const inputId = await assign(page, "prompt");
  await expect(page.locator("#stopBtn")).toBeVisible();
  await page.evaluate(() => { state.threadActiveTurn = false; });
  await deliver(page, {
    type: "history_delta",
    turns: [{
      id: TURN,
      user_input: { type: "text", text, input_id: inputId },
      items: [userMessage(text, inputId)],
      status: { kind: "completed" },
      started_at: NEVER,
      completed_at: NEVER,
    }],
  });
  await expect(transcript.locator(".msg.user", { hasText: text })).toHaveCount(1);
  await expect(transcript.locator(".msg.user.pending, .msg.user.failed")).toHaveCount(0);
  // The send's turn is over, and no other is in view: the composer does not wait for one.
  await expect(page.locator("#stopBtn")).toBeHidden();
});

/** Run the steering trigger's turn, then steer it with `text`, kept from leaving the tab. */
async function pendingSteer(page: Page, text: string) {
  const transcript = await openIdleThread(page, "Start the thread.");
  await page.locator("#input").fill(SCRIPTED_STEERING_TRIGGER);
  await page.locator("#sendBtn").click();
  await expect(page.locator("#stopBtn")).toBeVisible();
  await holdSends(page);
  await page.locator("#input").fill(text);
  await page.locator("#sendBtn").click();
  await expect(transcript.locator(".msg.user.pending", { hasText: text })).toHaveCount(1);
  const turn = await page.evaluate(() => String(state.currentRenderTurnId));
  const token = await page.evaluate(() =>
    (Array.from(state.pendingInputs.values()).find((e: any) => e.kind === "steer") as any).token);
  return { transcript, turn, token };
}

/**
 * A reconnect's bootstrap: it begins, live frames `during` arrive while it runs (held), its turn
 * completed without an echo, and its `bootstrap_complete` lists `steers` (spec RS3, SP4).
 */
async function reconnectWith(page: Page, turn: string, steers: any[], during: any[] = []) {
  await page.evaluate(() => beginSubscribeBootstrap());
  for (const frame of during) await deliver(page, frame);
  await deliver(page, {
    type: "history_delta",
    turns: [{
      id: turn,
      user_input: { type: "text", text: SCRIPTED_STEERING_TRIGGER },
      items: [],
      status: { kind: "completed" },
      started_at: NEVER,
      completed_at: NEVER,
    }],
  });
  await deliver(page, { type: "bootstrap_complete", through: 100, steers });
}

const failedUserMessage = (id: string, text: string, inputId: string, reason: string) => ({
  id,
  harness_item_id: `failed-${inputId}`,
  payload: { kind: "user_message", text, input_id: inputId, failure: { reason } },
  created_at: NEVER,
});

// A steer's outcome is its row (spec SO1, SO4): a failed row settles this tab's pending steer,
// out of the dock, failed, with its reason.
test("a failed row settles a pending steer with its reason", async ({ page }) => {
  const text = "Stopped before it was taken in.";
  const { transcript, turn } = await pendingSteer(page, text);
  const inputId = await assign(page, "steer");
  await deliver(page, {
    type: "event",
    agent_event: {
      kind: "item_completed",
      turn,
      item: failedUserMessage("01KX0000000000000000000061", text, inputId, "interrupted"),
    },
  });
  const row = transcript.locator(".msg.user.failed", { hasText: text });
  await expect(row).toHaveCount(1);
  await expect(row.locator(".steer-failure")).toContainText("the turn was stopped first");
  await expect(transcript.locator(".steer-dock .msg")).toHaveCount(0);
  await expect(transcript.locator(".msg.user", { hasText: text })).toHaveCount(1);
  expect(await page.evaluate(() => !!pendingSteerInput())).toBe(false);
});

// The browser infers nothing at a turn's end (spec SO4): a pending steer stays pending until its
// row, which may come later (a Claude Code steer runs as the next turn).
test("a turn's end leaves a pending steer pending", async ({ page }) => {
  const text = "Still waiting for its row.";
  const { transcript, turn } = await pendingSteer(page, text);
  await assign(page, "steer");
  await deliver(page, {
    type: "event",
    agent_event: { kind: "turn_completed", turn, usage: {}, status: { kind: "completed" } },
  });
  await expect(transcript.locator(".steer-dock .msg.user.pending", { hasText: text })).toHaveCount(1);
  await expect(transcript.locator(".msg.user.failed", { hasText: text })).toHaveCount(0);
});

// A real refusal and a real reconnect: the replay server refuses a scripted steer, as an adapter
// does, with a refused row; the reconnect's snapshot draws that row once, and the tab's own row,
// unlisted, goes (spec SO1, SO4).
test("a refused steer's row survives a real reconnect once", async ({ page }) => {
  await login(page);
  await page.locator(".proj", { hasText: "Demo" }).locator(".project-add").click();
  await page.locator("#input").fill("Create a thread with one completed turn.");
  await page.locator("#sendBtn").click();
  await expect(page.locator("#transcript .msg.agent", { hasText: SCRIPTED_REPLY })).toHaveCount(1);
  await expect(page.locator("#sendBtn")).toBeVisible();
  await page.locator("#input").fill(SCRIPTED_STREAMING_HOLD_TRIGGER);
  await page.locator("#sendBtn").click();
  await expect(page.locator("#stopBtn")).toBeVisible();
  await expect(page.locator("#transcript .msg.reasoning")).toHaveCount(1);

  const text = SCRIPTED_REFUSED_STEER;
  await page.locator("#input").fill(text);
  await page.locator("#sendBtn").click();
  const failed = page.locator("#transcript .msg.user.failed", { hasText: text });
  await expect(failed).toHaveCount(1);
  await expect(failed.locator(".steer-failure")).toContainText("the agent refused it");

  await page.evaluate(() => {
    (window as unknown as { connectWs: (options: unknown) => void })
      .connectWs({ reconnect: true, reason: "test reconnect" });
  });
  await expect.poll(() => page.evaluate(() => state.bootstrapHold === null && state.sequenceFloor !== null)).toBe(true);
  await expect(page.locator("#transcript .msg.user", { hasText: text })).toHaveCount(1);
  await expect(failed).toHaveCount(1);
  await expect(page.locator("#transcript .steer-dock .msg")).toHaveCount(0);

  await page.locator("#stopBtn").click();
  await expect(page.locator("#stopBtn")).toBeHidden();
});

// Neither listed nor with a row in what the bootstrap drew: its row, delivered or failed, is in a
// part of the thread not drawn yet (a bounded snapshot's omitted items, an older page). The tab's
// own row goes, as a reload's would; nothing is inferred. The same for one that never learned its id.
test("a reconnect drops an unlisted steer with no row drawn", async ({ page }) => {
  const known = "Steer whose row is out of view.";
  const { transcript, turn } = await pendingSteer(page, known);
  await assign(page, "steer");
  await reconnectWith(page, turn, []);
  await expect(transcript.locator(".msg.user", { hasText: known })).toHaveCount(0);
});

test("a reconnect drops an unlisted steer that never learned its id", async ({ page }) => {
  const text = "Steer whose input_assigned was lost.";
  const { transcript, turn } = await pendingSteer(page, text);
  await reconnectWith(page, turn, []);
  await expect(transcript.locator(".msg.user", { hasText: text })).toHaveCount(0);
});

// A steer the server still lists stays pending across a reconnect, even one whose `input_assigned`
// was lost: its token names it in the list, and its echo then confirms it by id.
test("a reconnect keeps a listed steer pending, found by its token", async ({ page }) => {
  const text = "Steer still waiting for its tool boundary.";
  const { transcript, turn, token } = await pendingSteer(page, text);
  const inputId = crypto.randomUUID();
  await reconnectWith(page, turn, [{ input_id: inputId, turn_id: turn, text, request_id: token }]);
  await expect(transcript.locator(".steer-dock .msg.user.pending", { hasText: text })).toHaveCount(1);
  // Still this tab's own steer: the composer waits for it (TS3).
  expect(await page.evaluate(() => !!pendingSteerInput())).toBe(true);
  await deliver(page, {
    type: "event",
    sequence: 101,
    agent_event: { kind: "item_completed", turn, item: userMessage(text, inputId) },
  });
  await expect(transcript.locator(".msg.user", { hasText: text })).toHaveCount(1);
  await expect(transcript.locator(".msg.user.pending, .msg.user.failed")).toHaveCount(0);
});

// An echo that arrives while the bootstrap runs, numbered after its read, is replayed once the
// list has put the steer back, so it confirms that row rather than drawing a second one.
test("a steer echoed during the bootstrap is confirmed once", async ({ page }) => {
  const text = "Echoed while reconnecting.";
  const { transcript, turn, token } = await pendingSteer(page, text);
  const inputId = await assign(page, "steer");
  await reconnectWith(page, turn, [{ input_id: inputId, turn_id: turn, text, request_id: token }], [{
    type: "event",
    sequence: 150,
    agent_event: { kind: "item_completed", turn, item: userMessage(text, inputId) },
  }]);
  await expect(transcript.locator(".msg.user", { hasText: text })).toHaveCount(1);
  await expect(transcript.locator(".msg.user.pending, .msg.user.failed")).toHaveCount(0);
});

// A pending steer stays at the bottom of the thread until its echo (SP4): rows that arrive while it
// waits go above it, and its echo leaves it where it stood, the newest row, with later rows below.
test("a pending steer stays last until its echo", async ({ page }) => {
  const text = "Wait at the bottom.";
  const { transcript, turn } = await pendingSteer(page, text);
  const inputId = await assign(page, "steer");
  const agentMessage = (id: string, words: string) => ({
    type: "event",
    agent_event: {
      kind: "item_completed",
      turn,
      item: { id, harness_item_id: id, payload: { kind: "agent_message", text: words }, created_at: NEVER },
    },
  });
  const rowTexts = () => page.evaluate(() =>
    Array.from(document.querySelectorAll("#transcript .msg"))
      .map((row) => (row.querySelector(".body")?.textContent || "").trim())
      .filter((words) => words));

  await deliver(page, agentMessage("01KX0000000000000000000021", "Written while the steer waits."));
  await expect(transcript.locator(".steer-dock .msg.user.pending", { hasText: text })).toHaveCount(1);
  let rows = await rowTexts();
  expect(rows[rows.length - 1]).toBe(text);
  expect(rows.indexOf("Written while the steer waits.")).toBeLessThan(rows.indexOf(text));

  await deliver(page, {
    type: "event",
    agent_event: { kind: "item_completed", turn, item: userMessage(text, inputId) },
  });
  await expect(transcript.locator(".msg.user.pending", { hasText: text })).toHaveCount(0);
  await expect(transcript.locator(".steer-dock .msg")).toHaveCount(0);
  await deliver(page, agentMessage("01KX0000000000000000000022", "Answering the steer."));
  rows = await rowTexts();
  expect(rows.filter((words) => words === text)).toHaveLength(1);
  expect(rows.indexOf("Written while the steer waits.")).toBeLessThan(rows.indexOf(text));
  expect(rows.indexOf(text)).toBeLessThan(rows.indexOf("Answering the steer."));
});

// Another tab's steer (SP2): shown pending from its `steer_pending`, without holding this tab's
// composer, and settled by its row: the echo, or a failed row.
test("another tab's steer is shown pending until its row, delivered or failed", async ({ page }) => {
  const transcript = await openIdleThread(page, "Start the thread.");
  await page.locator("#input").fill(SCRIPTED_STEERING_TRIGGER);
  await page.locator("#sendBtn").click();
  await expect(page.locator("#stopBtn")).toBeVisible();
  const turn = await page.evaluate(() => String(state.currentRenderTurnId));
  const echoed = { input_id: crypto.randomUUID(), turn_id: turn, text: "From the phone.", request_id: crypto.randomUUID() };
  const refused = { input_id: crypto.randomUUID(), turn_id: turn, text: "Refused elsewhere.", request_id: crypto.randomUUID() };
  await deliver(page, { type: "steer_pending", steer: echoed });
  await deliver(page, { type: "steer_pending", steer: refused });
  await expect(transcript.locator(".msg.user.pending", { hasText: echoed.text })).toHaveCount(1);
  await expect(transcript.locator(".msg.user.pending", { hasText: refused.text })).toHaveCount(1);
  expect(await page.evaluate(() => !!pendingSteerInput())).toBe(false);

  await deliver(page, {
    type: "event",
    agent_event: { kind: "item_completed", turn, item: userMessage(echoed.text, echoed.input_id) },
  });
  await expect(transcript.locator(".msg.user", { hasText: echoed.text })).toHaveCount(1);
  await expect(transcript.locator(".msg.user.pending", { hasText: echoed.text })).toHaveCount(0);

  await deliver(page, {
    type: "event",
    agent_event: {
      kind: "item_completed",
      turn,
      item: failedUserMessage("01KX0000000000000000000062", refused.text, refused.input_id, "refused"),
    },
  });
  await expect(transcript.locator(".msg.user.failed", { hasText: refused.text })).toHaveCount(1);
  await expect(transcript.locator(".msg.user", { hasText: refused.text })).toHaveCount(1);

  // A late list naming the echoed steer does not draw it again.
  await page.evaluate(() => beginSubscribeBootstrap());
  await deliver(page, { type: "bootstrap_complete", through: 0, steers: [echoed] });
  await expect(transcript.locator(".msg.user", { hasText: echoed.text })).toHaveCount(1);
});

// Reconnect while the turn runs, before its echo: the live snapshot's turn_started names the
// pending send, so its row survives the snapshot's reconcile and the echo confirms it by id.
test("a live snapshot naming the send keeps its row for the echo", async ({ page }) => {
  const transcript = await openIdleThread(page, "Start the thread.");
  await holdSends(page);
  const text = "Echo after reconnect.";
  await page.locator("#input").fill(text);
  await page.locator("#sendBtn").click();
  const inputId = await assign(page, "prompt");
  await deliver(page, { type: "event", agent_event: { kind: "turn_started", turn: TURN, input_id: inputId } });
  await page.evaluate(() => { state.pendingLiveSnapshotReconcile = true; });
  await page.evaluate((id) => {
    handleServer({
      type: "live_turn_snapshot",
      thread_id: state.threadId,
      turn_id: "01KX0000000000000000000009",
      accumulated: [{ kind: "turn_started", thread: state.threadId, turn: "01KX0000000000000000000009", input_id: id }],
    }, state.ws);
  }, inputId);
  await expect(transcript.locator(".msg.user.pending", { hasText: text })).toHaveCount(1);
  await deliver(page, {
    type: "event",
    agent_event: { kind: "item_completed", turn: TURN, item: userMessage(text, inputId) },
  });
  await expect(transcript.locator(".msg.user", { hasText: text })).toHaveCount(1);
  await expect(transcript.locator(".msg.user.pending", { hasText: text })).toHaveCount(0);
});

// An attachment-only prompt echoes with no text of its own. Its echo still confirms the row by id,
// so the row is neither left pending nor failed when its turn completes.
test("an attachment-only send is confirmed by its echo", async ({ page }) => {
  const transcript = await openIdleThread(page, "Start the thread.");
  await page.locator("#attachmentInput").setInputFiles({
    name: "pixel.png",
    mimeType: "image/png",
    buffer: Buffer.from(
      "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNkYPhfDwAChwGA60e6kgAAAABJRU5ErkJggg==",
      "base64",
    ),
  });
  await expect(page.locator(".attachment-chip")).toHaveCount(1);
  await page.locator("#sendBtn").click();

  await expect(transcript.locator(".msg.agent", { hasText: SCRIPTED_REPLY })).toHaveCount(2);
  await expect(page.locator("#stopBtn")).toBeHidden();
  await expect(transcript.locator(".msg.user")).toHaveCount(2);
  await expect(transcript.locator(".msg.user.pending, .msg.user.failed")).toHaveCount(0);
});

// Live events against a bootstrap (spec RS3): held until `bootstrap_complete`, then applied only
// above its `through`; a late copy at or below it is dropped, and an unnumbered event always goes.
test("a bootstrap applies only the live events numbered above its through", async ({ page }) => {
  const transcript = await openIdleThread(page, "Start the thread.");
  const agentMessage = (id: string, words: string, sequence?: number) => ({
    type: "event",
    ...(sequence === undefined ? {} : { sequence }),
    agent_event: {
      kind: "item_completed",
      turn: TURN,
      item: { id, harness_item_id: id, payload: { kind: "agent_message", text: words }, created_at: NEVER },
    },
  });
  await page.evaluate(() => beginBootstrapHold());
  await deliver(page, agentMessage("01KX0000000000000000000031", "In the snapshot already.", 5));
  await deliver(page, agentMessage("01KX0000000000000000000032", "After the snapshot.", 9));
  await expect(transcript.locator(".msg", { hasText: "After the snapshot." })).toHaveCount(0);

  await deliver(page, { type: "bootstrap_complete", through: 7 });
  await expect(transcript.locator(".msg", { hasText: "After the snapshot." })).toHaveCount(1);
  await expect(transcript.locator(".msg", { hasText: "In the snapshot already." })).toHaveCount(0);

  await deliver(page, agentMessage("01KX0000000000000000000033", "A late copy.", 6));
  await deliver(page, agentMessage("01KX0000000000000000000034", "Newer.", 10));
  await deliver(page, agentMessage("01KX0000000000000000000035", "Unnumbered."));
  await expect(transcript.locator(".msg", { hasText: "A late copy." })).toHaveCount(0);
  await expect(transcript.locator(".msg", { hasText: "Newer." })).toHaveCount(1);
  await expect(transcript.locator(".msg", { hasText: "Unnumbered." })).toHaveCount(1);
});

// A bootstrap that fails draws no snapshot, so nothing it held can be dropped against one: it
// clears the floor. After a server restart the floor left by the previous process would otherwise
// drop every event the new process numbers from 1 (spec RS1, RS3).
test("a failed bootstrap clears the floor an earlier one left", async ({ page }) => {
  const transcript = await openIdleThread(page, "Start the thread.");
  const agentMessage = (id: string, words: string, sequence: number) => ({
    type: "event",
    sequence,
    agent_event: {
      kind: "item_completed",
      turn: TURN,
      item: { id, harness_item_id: id, payload: { kind: "agent_message", text: words }, created_at: NEVER },
    },
  });
  // The previous process's bootstrap left a high floor.
  await page.evaluate(() => beginBootstrapHold());
  await deliver(page, { type: "bootstrap_complete", through: 5000 });
  // The restarted process's bootstrap fails after subscribing; its events start low.
  await page.evaluate(() => beginSubscribeBootstrap());
  await deliver(page, agentMessage("01KX0000000000000000000041", "Held while it failed.", 3));
  await deliver(page, {
    type: "error",
    code: "persist_error",
    severity: "error",
    message: "History could not be read.",
    action: "subscribe_history",
  });
  await deliver(page, agentMessage("01KX0000000000000000000042", "After the failure.", 4));
  await expect(transcript.locator(".msg", { hasText: "Held while it failed." })).toHaveCount(1);
  await expect(transcript.locator(".msg", { hasText: "After the failure." })).toHaveCount(1);
});

// A real reconnect while a turn runs (spec RS1, RS3): the server's own thread_state, live snapshot
// and bootstrap_complete. Whatever the old socket held or set is forgotten when the new one opens
// (here a floor and a held frame as a dead server process would leave them), the open turn is
// redrawn once, and the turn's later events, numbered by the server, are applied.
test("a real reconnect replaces the old socket's hold and floor", async ({ page }) => {
  await login(page);
  await page.locator(".proj", { hasText: "Demo" }).locator(".project-add").click();
  await page.locator("#input").fill("Create a thread with one completed turn.");
  await page.locator("#sendBtn").click();
  await expect(page.locator("#transcript .msg.agent", { hasText: SCRIPTED_REPLY })).toHaveCount(1);
  await expect(page.locator("#sendBtn")).toBeVisible();
  await page.locator("#input").fill(SCRIPTED_STREAMING_HOLD_TRIGGER);
  await page.locator("#sendBtn").click();
  await expect(page.locator("#stopBtn")).toBeVisible();
  const note = page.locator("#transcript .msg.reasoning");
  await expect(note).toHaveCount(1);

  await page.evaluate(() => {
    state.sequenceFloor = 1e12;
    state.bootstrapHold = [{
      type: "event",
      sequence: 2e12,
      agent_event: {
        kind: "item_completed",
        turn: String(state.currentRenderTurnId),
        item: {
          id: "01KX0000000000000000000051",
          harness_item_id: "stale",
          payload: { kind: "agent_message", text: "From a dead server process." },
          created_at: "1970-01-01T00:00:00Z",
        },
      },
    }];
    (window as unknown as { connectWs: (options: unknown) => void })
      .connectWs({ reconnect: true, reason: "test reconnect" });
  });
  // The bootstrap completed: nothing held, and a floor the server set.
  await expect.poll(() => page.evaluate(() =>
    state.bootstrapHold === null && state.sequenceFloor !== null && state.sequenceFloor < 1e12)).toBe(true);
  await expect(page.locator("#transcript .msg", { hasText: "From a dead server process." })).toHaveCount(0);
  await expect(note).toHaveCount(1);
  await expect(page.locator("#stopBtn")).toBeVisible();

  // The turn's completion comes after the bootstrap, numbered above its floor: it ends the turn.
  await page.locator("#stopBtn").click();
  await expect(page.locator("#stopBtn")).toBeHidden();
});

// Finding 2 of the second review, end to end: a steer pending when the tab goes away fails while
// it is away (its turn ends without taking it in). After a real reconnect, or a reload, the
// tab shows it once, failed, with its reason, and nothing left in the dock (spec SO1–SO4).
for (const away of ["reconnect", "reload"] as const) {
  test(`a steer that fails while the tab is away shows failed once after a ${away}`, async ({ page }) => {
    const transcript = await openIdleThread(page, "Start the thread.");
    await page.locator("#input").fill(SCRIPTED_STEERING_TRIGGER);
    await page.locator("#sendBtn").click();
    await expect(page.locator("#stopBtn")).toBeVisible();
    await page.locator("#input").fill(SCRIPTED_DROPPED_STEER);
    await page.locator("#sendBtn").click();
    await expect(transcript.locator(".steer-dock .msg.user.pending", { hasText: SCRIPTED_DROPPED_STEER }))
      .toHaveCount(1);

    // Away for longer than the replay holds the steer (1.5 s), so it fails while no socket is open:
    // the tab learns of it only from what the server sends back.
    if (away === "reconnect") {
      await page.evaluate(() => {
        const w = window as unknown as Record<string, unknown>;
        w.__scheduleWsReconnect = w.scheduleWsReconnect;
        w.scheduleWsReconnect = () => {};
        state.ws.close();
      });
      await page.waitForTimeout(3000);
      // Still away: no socket opened, and nothing of the steer's fate drawn.
      expect(await page.evaluate(() => !state.ws || state.ws.readyState !== WebSocket.OPEN)).toBe(true);
      await expect(transcript.locator(".msg.user.failed", { hasText: SCRIPTED_DROPPED_STEER })).toHaveCount(0);
      await page.evaluate(() => {
        const w = window as unknown as Record<string, unknown>;
        w.scheduleWsReconnect = w.__scheduleWsReconnect;
        (w.connectWs as (options: unknown) => void)({ reconnect: true, reason: "test reconnect" });
      });
    } else {
      await page.goto("about:blank");
      await page.waitForTimeout(3000);
      await page.goBack();
    }

    const rows = page.locator("#transcript .msg.user", { hasText: SCRIPTED_DROPPED_STEER });
    await expect(page.locator("#transcript .msg.user.failed", { hasText: SCRIPTED_DROPPED_STEER }))
      .toHaveCount(1, { timeout: 15000 });
    await expect(rows).toHaveCount(1);
    await expect(rows.locator(".steer-failure")).toContainText("the turn ended without taking it in");
    await expect(page.locator("#transcript .steer-dock .msg")).toHaveCount(0);
    await expect(page.locator("#stopBtn")).toBeHidden();
  });
}
