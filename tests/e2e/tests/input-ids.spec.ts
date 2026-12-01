import { test, expect, type Page } from "@playwright/test";
import {
  SCRIPTED_REPLY,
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

// Reconnect: a steer whose turn completed in the delta without taking it in is failed, and the
// failed row stays on screen even though the live block it sat in is replaced.
test("a reconnect keeps a failed steer on screen", async ({ page }) => {
  const transcript = await openIdleThread(page, "Start the thread.");
  await page.locator("#input").fill(SCRIPTED_STEERING_TRIGGER);
  await page.locator("#sendBtn").click();
  await expect(page.locator("#stopBtn")).toBeVisible();
  await holdSends(page);
  const text = "Steer that missed its turn.";
  await page.locator("#input").fill(text);
  await page.locator("#sendBtn").click();
  await expect(transcript.locator(".msg.user.pending", { hasText: text })).toHaveCount(1);
  await assign(page, "steer");
  const turn = await page.evaluate(() => String(state.currentRenderTurnId));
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
  await expect(transcript.locator(".msg.user.failed", { hasText: text })).toHaveCount(1);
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
