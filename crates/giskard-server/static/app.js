"use strict";
const $ = (id) => document.getElementById(id);
const PROJECT_COLLAPSE_KEY = "giskard.collapsedProjects";
const ARCHIVED_EXPAND_KEY = "giskard.expandedArchivedProjects";
const WS_RECONNECT_BASE_MS = 600;
const WS_RECONNECT_MAX_MS = 8000;
const WS_PROBLEM_NOTICE_INTERVAL_MS = 30000;
const WS_BACKGROUND_CLOSE_GRACE_MS = 10000;
const WS_FOREGROUND_PROBE_TIMEOUT_MS = 1200;
const TRANSCRIPT_BOTTOM_STICKY_PX = 96;
// How close to the end a transcript must be to count as *followed* when its box changes size — the
// keyboard opening, the Git row arriving. Tighter than the sticky distance above, which decides
// whether new rows carry the view along: a reader a few lines up is somewhere on purpose, and a
// resize must not move them. See the transcript's ResizeObserver.
const TRANSCRIPT_FOLLOWED_PX = 2;
// Whether the composer is on a touch/coarse-pointer device (mobile keyboard). On touch there's no
// Shift modifier reachable while typing, so the newline key fires a plain Enter; the composer must
// let it insert a newline rather than sending the half-typed message. Detected once at load and
// cached: it does not change mid-session.
//
// `pointer: coarse` is the standard media query for "no precise pointer" and is what a phone
// reports. The maxTouchPoints fallback is only used when the primary pointer is not already known
// to be fine+hover-capable, so a touch-enabled laptop (e.g. a Surface, which reports
// maxTouchPoints > 0 but has a fine, hover-capable trackpad/mouse as the primary pointer) keeps
// desktop Enter-sends behavior.
const COMPOSER_IS_TOUCH = (() => {
  try {
    if (window.matchMedia && window.matchMedia("(pointer: coarse)").matches) return true;
  } catch { /* matchMedia unsupported; fall through */ }
  // Only fall back to maxTouchPoints when we don't have a positive desktop signal. A fine, hover-
  // capable primary pointer means a desktop-class pointing device is present; treat it as desktop
  // regardless of whether the screen also happens to accept touch.
  let finePointer = false;
  let hoverCapable = false;
  try {
    if (window.matchMedia) {
      finePointer = window.matchMedia("(pointer: fine)").matches;
      hoverCapable = window.matchMedia("(hover: hover)").matches;
    }
  } catch { /* matchMedia unsupported; assume unknown */ }
  if (finePointer && hoverCapable) return false;
  try {
    if (navigator.maxTouchPoints && navigator.maxTouchPoints > 0) return true;
  } catch { /* navigator.maxTouchPoints unavailable */ }
  return false;
})();
// Hint text shown in the composer placeholder and the draft-empty state, adapting to touch vs
// desktop so the user knows how Enter behaves on their keyboard.
const COMPOSER_HINT = COMPOSER_IS_TOUCH
  ? "Tap Send to send"
  : "Enter to send, Shift+Enter for newline";
// Keep the app shell sized to the visible area above the on-screen keyboard.
//
// The bars (`#mobileBar`, `header.thr`) and the transcript are flex children of `.center`, a
// column sized to 100vh / 100dvh. On Android and Firefox the `interactive-widget=resizes-content`
// viewport meta (see index.html) makes 100dvh shrink when the keyboard opens, so the flex reflows
// and the bars stay pinned with no JS. But iOS Safari does NOT support interactive-widget: it
// overlays the keyboard without resizing the layout, then offsets the layout viewport to reveal
// the focused composer — a visual-viewport scroll that pushes the top bars off-screen, which
// position:sticky cannot counter (sticky sticks within a scroll container, not against a
// layout-viewport shift).
//
// The portable fix is to drive the shell height from window.visualViewport.height (the visible
// region above the keyboard) via a --app-height CSS variable: the whole app fits the visible area,
// so Safari has nothing to scroll away and the bars stay put. visualViewport exists on all modern
// mobile browsers (including iOS Safari 13+); where it's missing we leave the 100vh/100dvh CSS as
// the fallback. We listen on the visualViewport (not window) resize because the keyboard shrinks
// the visual viewport without firing a window resize on iOS.
//
// The visual viewport can also PAN: when iOS Safari shifts the layout viewport to reveal the
// focused composer, visualViewport.offsetTop becomes non-zero (the layout viewport's top edge
// moves down relative to the visible region). The shell is anchored to the layout-viewport top
// (top:0), so without compensation the bars would sit above the visible area and get clipped.
// We mirror offsetTop into --app-top and the CSS translates the shell by it, keeping the bars
// aligned with the visible region's top edge. (resize alone doesn't cover the pan; the scroll
// event is what fires when offsetTop changes, so both events run apply.)
(function syncAppHeight() {
  const vv = window.visualViewport;
  if (!vv) return; // older browser; fall back to the 100vh/100dvh CSS
  const transcript = document.getElementById("transcript");
  let transcriptScrollIntent = 0;
  if (transcript) {
    const recordScrollIntent = () => { transcriptScrollIntent += 1; };
    // scrollTop can change as a consequence of the flex reflow itself, so it cannot distinguish a
    // reader gesture from browser layout. Record the input events that initiate manual scrolling.
    transcript.addEventListener("wheel", recordScrollIntent, { passive:true });
    transcript.addEventListener("touchmove", recordScrollIntent, { passive:true });
    transcript.addEventListener("pointerdown", recordScrollIntent, { passive:true });
    transcript.addEventListener("keydown", recordScrollIntent);
  }
  const apply = () => {
    // Resizing the shell also shrinks #transcript, which is its own scroll container. Browsers
    // preserve that element's scrollTop, not its distance from the bottom, so a transcript that
    // was following the latest row would otherwise appear to jump backwards as the keyboard
    // opened: the newest rows remain below the shortened scrollport and look keyboard-covered.
    // Capture the existing bottom-following intent before changing the height and restore it after
    // flex layout has reflowed. Leave readers who deliberately scrolled up exactly where they are.
    const followTranscriptBottom = !!(transcript
      && transcript.scrollHeight - transcript.scrollTop - transcript.clientHeight
        <= TRANSCRIPT_FOLLOWED_PX);
    const scrollIntentAtResize = transcriptScrollIntent;
    // Use px (not vh) so it tracks the live visual viewport, not the layout viewport. Round to
    // avoid sub-pixel jitter from the fractional heights visualViewport reports. offsetTop is
    // the layout-viewport top's offset from the visual-viewport top (the pan); 0 when the
    // layout viewport isn't shifted (the common case, including desktop and Android).
    document.documentElement.style.setProperty("--app-height", Math.round(vv.height) + "px");
    document.documentElement.style.setProperty("--app-top", Math.round(vv.offsetTop) + "px");
    // The composer's growth cap is a fraction of --app-height, so it just moved. A box already
    // taller than the new cap has to be brought back down here, or the keyboard opening would leave
    // a composer covering the transcript it was sized against. (Declared later in this file;
    // function declarations hoist, and it no-ops while the composer is still hidden.)
    autosizeComposer();
    if (followTranscriptBottom) {
      requestAnimationFrame(() => {
        // A reader can scroll between the viewport event and this frame. Only restore the bottom
        // anchor if no newer manual scroll began in the meantime.
        if (transcriptScrollIntent === scrollIntentAtResize) {
          transcript.scrollTop = transcript.scrollHeight;
        }
      });
    }
  };
  apply();
  vv.addEventListener("resize", apply);
  // The layout can change (scroll bar appearing, orientation) without a resize; scroll is the
  // reliable signal that the visible region moved — and, crucially, the event that fires when
  // visualViewport.offsetTop changes (the iOS layout-viewport pan).
  vv.addEventListener("scroll", apply);
})();
// History is paginated by turn on the server, but a turn can hold an arbitrary number of items, so a
// turn count is a poor proxy for screen height. On open we render the live turn first, then top up
// persisted history in small batches until the transcript holds roughly this many viewports of
// scrollback — measuring pixels the server can't see. `clientHeight` makes this adapt to phone vs
// desktop for free. The cap stops pathologically tiny turns from paging forever.
const HISTORY_FILL_SCREENS = 2;
const HISTORY_FILL_BATCH = 5;
const HISTORY_FILL_MAX_TURNS = 200;
const PICKER_TYPEAHEAD_RESET_MS = 1000;
const NOTIFICATION_PROMPT_NOTICE_INTERVAL_MS = 30000;
const BROWSER_DIAGNOSTIC_LIMIT = 120;
const NOTIFICATION_DEDUP_MS = 15000;
// Debounce for re-fetching thread lists after activity arrives for a thread the browser has never
// seen (a sub-agent the server just materialized). Short enough that the sidebar catches up while
// the child is still blocked, long enough that a burst of child events costs one refresh.
const STALE_THREAD_LIST_REFRESH_MS = 400;
// Refresh attempts spent on any one unresolved thread id before giving up on it.
const STALE_THREAD_LIST_REFRESH_MAX_ATTEMPTS = 3;
const BROWSER_DIAGNOSTIC_VERSION = "browser-diagnostics-v1";
const MAX_ATTACHMENTS_PER_MESSAGE = 8;
const MAX_ATTACHMENT_BYTES = 25 * 1024 * 1024;
const MAX_TOTAL_ATTACHMENT_BYTES = 25 * 1024 * 1024;
const MAX_ATTACHMENT_NAME_BYTES = 255;
const MAX_ATTACHMENT_MIME_BYTES = 127;
// Bounds only the request that runs the preflight; the cascade itself runs on the server and
// reports over the WebSocket (see `handleThreadDeletionProgress`).
const THREAD_DELETE_TIMEOUT_MS = 30000;
// A running deletion that has reported nothing for this long is resynced from the thread list
// rather than declared dead: the server bounds each of its steps, so silence means a lost
// message, not a stuck job.
const THREAD_DELETION_STALE_MS = 60000;
const THREAD_DELETION_WATCHDOG_INTERVAL_MS = 15000;
// Progress arrives over the WebSocket, and a draft has none open (deleting the open thread lands
// on a draft). While a deletion runs without a socket, its record is polled instead.
const THREAD_DELETION_POLL_INTERVAL_MS = 1000;
const THREAD_DELETION_DONE_TTL_MS = 30000;
let threadDeletionPollTimer = null;
const THREAD_LIST_RETRY_BASE_MS = 500;
const THREAD_LIST_RETRY_MAX_MS = 10000;
let state = {
  projectId:null, threadId:null, activeViewGeneration:0, mode:"build", ws:null, wsStatus:"closed", wsConnectId:0,
  wsReconnectTimer:null, wsReconnectAttempt:0, wsStatusDetail:"WebSocket disconnected",
  updateRequired:false, uiVersionCheckPending:false,
  wsLastProblem:"", wsLastProblemNotice:"", wsLastProblemNoticeAt:0,
  wsProbeTimer:null, wsProbeToken:0, wsProbeSocket:null,
  draftThread:null, firstTurnStartingThreadId:null, inputDrafts:new Map(),
  // Per-turn DOM identity (foundation for incremental reconnect): `currentRenderTurnId` is the turn
  // whose rows are being stamped right now (a persisted turn being rendered, or the live turn being
  // streamed); `newestPersistedTurnId` is the id of the newest turn known to have completed — the
  // high-water mark a future resync will use as its "give me turns after this" cursor.
  currentRenderTurnId:null, newestPersistedTurnId:null,
  // The live turn whose reconnect snapshot left its older settled items out (spec §13.6, LP4):
  // `{ turnId, oldestItemId, remaining, hasMore }`. Those items page in under the turn's marker row
  // before any older turn does.
  partialTurn:null, loadingTurnItems:false,
  models:[], modelsProject:null, modelsLoadingProject:null, streamEl:null, streamItemId:null,
  // Optimistic user rows waiting for their echo, keyed by the request token their send carried
  // (spec IN5): `{ token, kind: "prompt" | "steer", element, turnId, inputId }`, `inputId` null
  // until the server's `input_assigned` names it. At most one prompt and one steer (TS3).
  pendingInputs:new Map(),
  // Live frames against a subscribe bootstrap (spec RS3): `bootstrapHold` keeps the `event` and
  // `steer_pending` frames that arrive between the bootstrap's `thread_state` and its
  // `bootstrap_complete`; `sequenceFloor` is that bootstrap's `through`, at or below which a frame
  // is already drawn.
  bootstrapHold:null, sequenceFloor:null,
  // Pending steers across tabs and reconnects (spec SP4, SO4). `sentSteerTokens`: the request
  // tokens this page sent, so a steer listed by the server is known as its own. `echoedInputIds`:
  // the steers this thread view has seen a row for, delivered or failed. During a subscribe
  // bootstrap the tab's steer rows wait in `steersAside` until its `bootstrap_complete` settles them.
  sentSteerTokens:new Set(), echoedInputIds:new Set(),
  steersAside:null,
  // The open thread's `ThreadState.active_turn` from its latest subscribe bootstrap.
  threadActiveTurn:null,
  streamElsByItemId:new Map(), renderedItemIds:new Set(), renderedHarnessItemIds:new Set(), renderedItemBodyByKey:new Map(), itemKindsByItemId:new Map(),
  pendingApprovals:new Map(), answeredApprovals:new Map(), answeredApprovalsById:new Map(), renderedApprovalStateKeys:new Set(), pendingServerRequests:new Map(), answeredServerRequests:new Set(), requestStates:new Map(), runtimeOverviewRevision:-1, appStatus:null, appStatusTimer:null, appStatusPoll:0, appStatusSequence:0, appStatusApplied:0,
  runningCommands:new Map(), runningTasks:new Map(), runningTasksRevision:-1, serverClockOffsetMs:null, serverClockSampled:false, lateItemWatch:new Map(), commandBodyElsByItemId:new Map(), commandMsgElsByItemId:new Map(), commandStopRequestedByItemId:new Set(), selectedCommandId:null, pendingTaskNavigation:null, pendingTaskOpen:null, taskIntentSeq:0, taskHistoryLoading:false, taskHistoryOwner:0,
  commandPayloadsByItemId:new Map(), endedCommandsByItemId:new Map(),
  toolPayloadsByItemId:new Map(), toolBodyElsByItemId:new Map(),
  activeTaskGroup:null, taskGroupSeq:0, taskItemSeq:0, taskGroupsById:new Map(), taskGroupsByItemId:new Map(),
  expandedTaskGroups:new Set(), manuallyToggledTaskGroups:new Set(), expandedTaskDetails:new Map(),
  // Per-row expand/collapse choices for reasoning rows, keyed by `<turn>:<item>`. Only rows the
  // user actually toggled appear here; everything else follows the default (open while the note is
  // the newest row, folded once a row is appended after it). Outliving `resetRenderState` is the
  // point: a resync rebuilds the same items under the same keys, so the choices still apply. They
  // are dropped only when the thread they belong to is left (see clearReasoningChoices).
  reasoningChoicesByRowKey:new Map(),
  linkifyCache:new Map(), markdownCache:new Map(), codePath:null, codeLine:null, codeOverlaySource:null, outputOverlay:null, outputOverlayRequestSeq:0, activeTurn:false, turnSteering:false, interruptPending:false, compactPending:false,
  awaitingInitialThreadState:false, awaitingThreadResync:false, awaitingIncrementalResync:false, resyncStickBottom:false, contextWindow:0, contextUsed:null, permissionPreset:"ask_first", currentModel:null, harnessCapabilities:{}, harnesses:[], projectHarness:null, threadHarness:null, knownHarnesses:new Set(),
  threadAuthorities:new Map(), pendingDetailConflictResyncs:new Set(),
  pendingMetadataActions:new Map(), threadListRefreshes:new Map(),
  pendingLiveSnapshotReconcile:false,
  // True only while renderLiveTurnSnapshot replays `accumulated`: rows skip their per-event
  // scroll writes and take `replayStickBottom` as their follow state instead of measuring, streaming
  // reasoning rows wait in `replayReasoningRows` for their summary, and the replay settles both once
  // at the end.
  replayingLiveSnapshot:false,
  replayStickBottom:false,
  replayReasoningRows:null,
  diffOverlayText:null, diffSelectionToken:0,
  gitStatus:null, gitLoading:false, gitError:null, gitRequestSeq:0,
  draftGitStrategy:"shared",
  gitExpanded:false, gitRepoByWorkspace:new Map(), gitResizeTimer:null, gitBodyHtml:null, gitDiffPending:false, gitRefreshTimer:null, gitRefreshQueued:false,
  // Which commit rows are open, and the files behind the ones that have been read. Both live in
  // state rather than in the DOM because the body is re-rendered from a string on every refresh:
  // markup alone would lose an open row on the next poll.
  gitCommitOpen:new Set(), gitCommitFiles:new Map(), gitCommitPending:new Set(), gitCommitFailed:new Set(),
  mcpServers:[], mcpCapabilities:{ status:false, reload:false, oauth_login:false }, mcpLoading:false, mcpError:null, expandedMcps:new Set(),
  threadReadOnly:false, readOnlyProvider:null, readOnlyMessage:null,
  pickerRoots:[], pickerSeq:0, pickerTypeahead:"", pickerTypeaheadTimer:null, pickerSelectedRow:null, pmHarnessError:"", pmHarnessRequestSeq:0,
  currentPlan:null, planExpanded:localStorage.getItem("giskard.planExpanded")==="1",
  threadActivity:new Map(), pendingWaitingFocus:null, notifiedRequests:new Map(), bootstrapNotifiedRequests:new Set(), waitingNotifications:new Map(), browserDiagnostics:[],
  subagentImports:new Map(), projectThreads:new Map(), threadIndex:new Map(),
  lastNotificationPromptNoticeAt:0, swRegistration:null, pendingAttachments:[],
  attachmentGeneration:0, pendingAttachmentOperations:new Map(),
  collapsedProjects:new Set(loadCollapsedProjects()), pendingRemoveProject:null,
  expandedArchivedProjects:new Set(loadExpandedArchivedProjects()),
  pendingRemoveThread:null, removeThreadRequestSeq:0, projectDirs:{},
  // Root thread id → the server's latest word on a background deletion rooted there (`running`,
  // `failed`, `cancelled`), plus when it was heard. Seeded from the thread list and updated by
  // `thread_deletion_progress`; a `done` deletion removes its entry along with the thread.
  threadDeletions:new Map(),
  // Root id → when its deletion reported `done`. Consulted by this tab's own DELETE response, so a
  // `done` that beat the response does not seed a bar for a thread that is already gone. Entries
  // expire after THREAD_DELETION_DONE_TTL_MS; nothing else prunes them, so a refetch racing the
  // response cannot drop one early.
  threadDeletionsDone:new Map(),
  // Workspace sizes from the thread list (spec SZ9), kept beside the thread projection rather than
  // in it: thread id → { pid, size } for each thread holding a worktree, and project id → size for
  // each project's checkout. A project's entries are replaced as a whole by each list it applies.
  worktreeSizes:new Map(), checkoutSizes:new Map(),
  // Projects whose thread box has been rendered since `loadProjects()` last rebuilt them empty: a
  // list that changed nothing but sizes may skip the rebuild only for these.
  renderedThreadBoxes:new Set(),
  // Counts list rebuilds, so `refreshKnownThreadLists` can tell whether any list was rebuilt.
  threadListRebuilds:0,
  // The header's Re-measure request in flight or waiting for its walk: `{ tid, attemptedAt,
  // requested }`, null when none.
  diskRemeasure:null
};
// Unsent composer text — and, for a draft, the settings picked for it — outlives a reload. Each
// composer has its own localStorage entry rather than one shared map: two tabs typing into different
// threads would otherwise each write back a map without the other's text. `state.inputDrafts` holds
// only the records storage refused (unavailable, or full), so switching threads still keeps those.
// It holds nothing storage has, so an entry another tab removed — by sending that draft — stays gone.
const COMPOSER_DRAFT_PREFIX = "giskard.composerDraft.";
// A composer left untouched this long is not coming back, and nothing else knows when a thread or
// project an entry belongs to has gone away.
const COMPOSER_DRAFT_MAX_AGE_MS = 30 * 24 * 60 * 60 * 1000;
function validComposerDraft(record) {
  if (!record || typeof record !== "object" || typeof record.text !== "string") return null;
  const settings = record.settings && typeof record.settings === "object" ? record.settings : null;
  if (!record.text && !settings) return null;
  return { text:record.text, ...(settings ? { settings } : {}),
    savedAt:Number(record.savedAt) || 0 };
}
function readComposerDraft(key) {
  if (!key) return null;
  try {
    const raw = localStorage.getItem(COMPOSER_DRAFT_PREFIX + key);
    if (raw !== null) return validComposerDraft(JSON.parse(raw));
  } catch {}
  return state.inputDrafts.get(key) || null;
}
// `record` null (or holding nothing) forgets the composer's entry.
// The open composer as this tab last saved or restored it: key, and the record without its
// timestamp. Only the open composer's own saves and restores move it — writes for other keys (a
// deleted thread's cleanup, say) do not.
let composerDraftBaseline = { key:"", content:"null" };
function composerDraftContent(record) {
  const valid = validComposerDraft(record);
  return valid ? JSON.stringify({ text:valid.text, settings:valid.settings || null }) : "null";
}
function writeComposerDraft(key, record) {
  if (!key) return;
  const valid = validComposerDraft(record && { ...record, savedAt:Date.now() });
  state.inputDrafts.delete(key);
  try {
    if (valid) localStorage.setItem(COMPOSER_DRAFT_PREFIX + key, JSON.stringify(valid));
    else localStorage.removeItem(COMPOSER_DRAFT_PREFIX + key);
  } catch {
    if (valid) state.inputDrafts.set(key, valid);
    // Full: an older copy left behind would be read back over the newer one held in memory.
    try { localStorage.removeItem(COMPOSER_DRAFT_PREFIX + key); } catch {}
  }
}
function pruneComposerDrafts() {
  try {
    const cutoff = Date.now() - COMPOSER_DRAFT_MAX_AGE_MS;
    for (let i = localStorage.length - 1; i >= 0; i--) {
      const name = localStorage.key(i);
      if (!name || !name.startsWith(COMPOSER_DRAFT_PREFIX)) continue;
      let record = null;
      try { record = validComposerDraft(JSON.parse(localStorage.getItem(name))); } catch {}
      if (!record || record.savedAt < cutoff) localStorage.removeItem(name);
    }
  } catch {}
}
pruneComposerDrafts();
let attachmentIngestQueue = Promise.resolve();
const activeAttachmentReaders = new Set();
// The inline transcript row shows only a compact preview of a command's/tool's output — the most
// recent lines (its live "progress"), capped to whichever of these limits is hit first. The full
// text is always one click away in the output overlay.
const INLINE_PREVIEW_LINES = 7;
const INLINE_PREVIEW_BYTES = 2 * 1024;
// A collapsed reasoning row shows one line of its own text as the summary, capped here so the
// preview stays a single line on a narrow viewport.
const REASONING_SUMMARY_MAX = 140;
const THREAD_TITLE_MAX = 120;
const EFFORT_OPTIONS = [
  { value:"minimal", label:"Minimal" },
  { value:"low", label:"Low" },
  { value:"medium", label:"Medium" },
  { value:"high", label:"High" },
  { value:"xhigh", label:"Extra High" }
];
setInterval(updateRunningCommandDurations, 1000);
setInterval(threadDeletionWatchdogTick, THREAD_DELETION_WATCHDOG_INTERVAL_MS);

async function api(method, path, body, options) {
  const opts = { method, headers:{} };
  const timeoutMs = options && Number(options.timeoutMs) > 0 ? Number(options.timeoutMs) : 0;
  let timeoutId = null;
  let timedOut = false;
  let timeoutPromise = null;
  if (body !== undefined) { opts.headers["Content-Type"]="application/json"; opts.body=JSON.stringify(body); }
  if (timeoutMs && typeof AbortController === "function") {
    const controller = new AbortController();
    opts.signal = controller.signal;
    timeoutId = setTimeout(() => {
      timedOut = true;
      controller.abort();
    }, timeoutMs);
  } else if (timeoutMs) {
    timeoutPromise = new Promise((_, reject) => {
      timeoutId = setTimeout(() => {
        timedOut = true;
        reject(new Error(`Request timed out after ${Math.round(timeoutMs / 1000)} seconds.`));
      }, timeoutMs);
    });
  }
  try {
    const fetchPromise = fetch(path, opts);
    if (timeoutPromise) fetchPromise.catch(() => {});
    const r = timeoutPromise ? await Promise.race([fetchPromise, timeoutPromise]) : await fetchPromise;
    if (!r.ok) {
      const errorText = await r.text();
      const err = new Error(errorText || `HTTP ${r.status}`);
      err.status = r.status;
      if ((r.headers.get("content-type") || "").includes("json") && errorText) {
        try { err.payload = JSON.parse(errorText); } catch (_) {}
      }
      throw err;
    }
    const ct = r.headers.get("content-type")||"";
    return ct.includes("json") ? r.json() : r.text();
  } catch (e) {
    if (timedOut) throw new Error(`Request timed out after ${Math.round(timeoutMs / 1000)} seconds.`);
    throw e;
  } finally {
    if (timeoutId !== null) clearTimeout(timeoutId);
  }
}

// Async work tied to the selected project/thread must compare the view generation, not only the
// IDs. A user can navigate A → B → A while A's first request is still in flight; matching IDs
// alone would then let that obsolete response mutate the second visit to A.
function setActiveViewIdentity(projectId, threadId) {
  state.activeViewGeneration += 1;
  state.projectId = projectId;
  state.threadId = threadId;
}
function captureActiveViewIdentity() {
  return {
    generation:state.activeViewGeneration,
    projectId:state.projectId,
    threadId:state.threadId
  };
}
function activeViewIdentityIsCurrent(view) {
  return !!view && view.generation === state.activeViewGeneration;
}
function apiFailureMessage(e) {
  const msg = e && e.message ? e.message : String(e);
  if (e && e.status === 401) {
    return "401 unauthorized. Log in again. If you are using plain HTTP, set server.secure_cookies = false and restart Giskard.";
  }
  if (msg === "Failed to fetch" || e instanceof TypeError) {
    return `${msg}. The browser could not reach Giskard for this API request. Check that the server is still running and that you are using the same URL you logged in with.`;
  }
  return msg;
}

/* ---------- auth ---------- */
$("loginForm").onsubmit = async (e) => {
  e.preventDefault();
  try {
    const res = await api("POST","/api/login",{ password:$("pw").value });
    if (res && res.ok === false) { $("loginErr").textContent="Wrong password."; return; }
    startApp();
  } catch (err) { $("loginErr").textContent = "Login failed: "+err.message; }
};

async function startApp() {
  $("login").style.display="none";
  $("app").classList.add("open");
  initServiceWorkerNotifications();
  initNotificationSettings();
  renderModelSelect();
  // Before the project list: a failed project load must not leave the page without its poll.
  refreshAppStatus();
  await loadDeclaredHarnesses();
  await loadProjects();
}

/* ---------- app status: UI version + disk usage ---------- */

// Process-wide health lives behind `GET /api/status`, not the thread socket: the disk usage warning
// must show with no thread open, and a minute of staleness is fine for a disk-space warning. The
// poll runs on the server's own sampling interval; every socket open and draft send also reads
// it, so an open thread sees the latest sample as soon as it (re)connects.
const APP_STATUS_DEFAULT_POLL_MS = 60000;
// setTimeout treats a delay above 2^31-1 ms as zero, which would turn a very long configured
// interval into a tight request loop.
const APP_STATUS_MAX_POLL_MS = 2147483647;
// A read that never settles would otherwise hold the poll loop open for the rest of the session.
const APP_STATUS_REQUEST_TIMEOUT_MS = 15000;

function clearAppStatusTimer() {
  if (state.appStatusTimer) clearTimeout(state.appStatusTimer);
  state.appStatusTimer = null;
}

// Every status read, from the poll, a socket open or a draft send, is numbered when it starts so
// that `applyAppStatus` can refuse a response that overtook a newer one.
function fetchAppStatus() {
  const sequence = ++state.appStatusSequence;
  return api("GET", "/api/status", undefined, { timeoutMs:APP_STATUS_REQUEST_TIMEOUT_MS })
    .then(appStatus => ({ appStatus, sequence }));
}

// The one place the page decides whether its JavaScript may keep talking to this server. False
// means the update banner is up and the caller must stop whatever it was about to do.
function passesUiVersionGate(appStatus) {
  const browserVersion = browserUiVersion();
  const serverVersion = appStatus && typeof appStatus.ui_version === "string" ? appStatus.ui_version.trim() : "";
  if (!browserVersion || serverVersion !== browserVersion) {
    requireUiReload(browserVersion, serverVersion);
    return false;
  }
  return true;
}

// Returns the status when the server answered with one the page may act on, else null. Only the
// newest call re-arms the timer, so overlapping calls never leave two poll loops behind.
async function refreshAppStatus(opts) {
  opts = opts || {};
  clearAppStatusTimer();
  if (state.updateRequired) return null;
  const poll = ++state.appStatusPoll;
  let appStatus = null, sequence = 0;
  try {
    ({ appStatus, sequence } = await fetchAppStatus());
  } catch (e) {
    if (!opts.quiet) notice("Could not read the server status: " + e.message, "error");
    recordBrowserDiagnostic("status", "app_status_failed", { error:e && e.message ? e.message : String(e) });
  }
  if (poll !== state.appStatusPoll || state.updateRequired) return null;
  if (appStatus) {
    if (!passesUiVersionGate(appStatus)) return null;
    applyAppStatus(appStatus, sequence);
  }
  // Poll on the server's cadence whether or not monitoring is enabled (so a server restarted
  // with monitoring turned on is noticed), and after a failed read too: a restarting server comes
  // back on the same interval, and the last banner stays up meanwhile rather than flickering off.
  const usage = (appStatus && appStatus.disk_usage) || (state.appStatus && state.appStatus.disk_usage) || null;
  const seconds = usage && Number.isFinite(Number(usage.check_interval_seconds)) && Number(usage.check_interval_seconds) > 0
    ? Number(usage.check_interval_seconds) * 1000 : APP_STATUS_DEFAULT_POLL_MS;
  state.appStatusTimer = setTimeout(() => refreshAppStatus({ quiet:true }), Math.min(seconds, APP_STATUS_MAX_POLL_MS));
  return appStatus;
}

function applyAppStatus(appStatus, sequence) {
  if (sequence < state.appStatusApplied) return;
  state.appStatusApplied = sequence;
  state.appStatus = appStatus;
  renderDiskUsageBanner(appStatus && appStatus.disk_usage);
}

function renderDiskUsageBanner(usage) {
  const banner = $("diskUsageBanner");
  if (!banner) return;
  const expanded = banner.querySelector("details")?.open || false;
  // Re-rendering on every poll replaces the summary a keyboard user may be on.
  const summaryHadFocus = banner.querySelector("summary") === document.activeElement;
  banner.replaceChildren();
  const paths = usage && usage.enabled ? (usage.paths || []) : [];
  const affected = paths.filter(fs => fs.low || fs.error);
  banner.hidden = affected.length === 0;
  if (banner.hidden) return;
  const summary = document.createElement("div");
  const low = affected.filter(fs => fs.low);
  const gib = bytes => `${(Number(bytes) / (1024 ** 3)).toFixed(1)} GiB`;
  summary.textContent = low.length === 1
    ? `Low disk space: ${low[0].available_bytes === null ? "last reading unavailable" : gib(low[0].available_bytes) + " available"}. Warning threshold: ${gib(low[0].min_available_bytes)}.`
    : low.length > 1 ? `Low disk space at ${low.length} locations.` : "";
  if (affected.some(fs => fs.error)) {
    summary.textContent += `${summary.textContent ? " " : ""}Some locations could not be checked.`;
  }
  const details = document.createElement("details");
  details.open = expanded;
  const toggle = document.createElement("summary");
  toggle.textContent = "Affected locations";
  details.append(toggle);
  for (const fs of affected) {
    const entry = document.createElement("div");
    entry.className = "disk-usage-path";
    const path = document.createElement("div");
    path.className = "mono";
    path.textContent = fs.path || "";
    const reading = document.createElement("div");
    reading.textContent = fs.available_bytes === null ? "Capacity unavailable." :
      `${gib(fs.available_bytes)} available; warning threshold ${gib(fs.min_available_bytes)}.${fs.error ? " Last successful reading." : ""}`;
    entry.append(path, reading);
    if (fs.error) {
      const error = document.createElement("div");
      error.textContent = fs.error;
      entry.append(error);
    }
    details.append(entry);
  }
  banner.append(summary, details);
  if (summaryHadFocus) toggle.focus({ preventScroll:true });
}

// The declared harnesses, learned once at start so a sidebar row can name its thread's harness
// when there is more than one — even when the only open view is a thread scoped to its own.
// Best-effort: without the list the rows simply carry no harness in their tooltip.
async function loadDeclaredHarnesses() {
  try {
    const res = await api("GET", "/api/harnesses");
    for (const h of (res && res.harnesses) || []) noteKnownHarness(h.name);
  } catch (e) {
    console.warn("Could not load the declared harnesses", e);
  }
}

// The per-project model list is authoritative when a project is open: configured models + each
// provider's /v1/models discovery + the project harness's (Codex) friendly names, all resolved
// server-side. Loaded once per project (not per thread switch — the list is the same across a
// project's threads) unless opts.force is set (the "Reload models" button). opts.announce surfaces
// discovery warnings. Best-effort; on failure the current list stays. Guards against a stale
// project's response landing after a project switch.
let _loadingProjectModels = false;
let _pendingProjectModelLoad = null;
// A loaded catalog is keyed by project and scope: an existing thread's picker holds only its own
// harness's group, which must not be mistaken for the full list a draft of the same project needs.
function modelCatalogKey(pid, harness) {
  return JSON.stringify([String(pid), harness || null]);
}
// The harness declaration whose models the picker offers: the draft's selected group on a draft
// (the project's default until one is picked), the thread's own declaration otherwise.
function activeModelHarness() {
  if (isDraftThread()) {
    return state.draftThread.harness || state.projectHarness ||
      (state.harnesses[0] && state.harnesses[0].name) || null;
  }
  return state.threadHarness;
}
// The scope the active view loads its catalog with: none for a draft, which offers every harness.
function activeModelScope() {
  return isDraftThread() ? null : state.threadHarness;
}
function projectModelCatalogReady() {
  return !!state.projectId &&
    state.modelsProject === modelCatalogKey(state.projectId, activeModelScope()) &&
    state.modelsLoadingProject !== state.projectId;
}
function prepareProjectModelCatalog(pid, harness) {
  if (state.modelsProject === modelCatalogKey(pid, harness)) return;
  // A thread opened while its project's full list is loaded (a draft that just started) narrows
  // that list to its own group: it is exactly what the scoped request would return, and refetching
  // it would blank the picker the user just chose from.
  if (harness && state.modelsProject === modelCatalogKey(pid, null) &&
      state.harnesses.some(h => h.name === harness)) {
    state.models = state.models.filter(m => m.harness === harness);
    state.harnesses = state.harnesses.filter(h => h.name === harness);
    state.modelsProject = modelCatalogKey(pid, harness);
    renderModelSelect();
    return;
  }
  state.models = [];
  state.harnessCapabilities = {};
  state.harnesses = [];
  state.modelsProject = null;
  closeModelPicker();
  renderModelSelect();
  updateComposerControls();
}
// A flag is gated only when the harness answered. Unknown capabilities (no harness yet, or one
// that could not be reached) leave every control as it is: the read-only paths already cover a
// thread that cannot attach, and a draft must not lose its pickers to a transient failure.
function harnessCan(flag) {
  const caps = state.harnessCapabilities[activeModelHarness()];
  return !caps || caps[flag] !== false;
}
// Whether the draft offers a choice of harness, and so names the one it picked when it starts.
function draftHarnessChoice(draft) {
  return !!draft && !!draft.harness && state.harnesses.length > 1;
}
// Harness declarations seen in a models response or a thread list, for the sidebar tooltip.
function noteKnownHarness(name) {
  if (name) state.knownHarnesses.add(String(name));
}
async function loadProjectModels(pid, opts) {
  opts = opts || {};
  if (!pid) return;
  // A load is in flight: remember the latest requested project instead of dropping it, so switching
  // A→B while A is loading still fetches B's authoritative list once A settles.
  if (_loadingProjectModels) { _pendingProjectModelLoad = { pid, opts }; return; }
  const key = modelCatalogKey(pid, opts.harness);
  if (!opts.force && key === state.modelsProject) return;   // already loaded for this scope
  _loadingProjectModels = true;
  if (pid === state.projectId) {
    state.modelsLoadingProject = pid;
    updateComposerControls();
  }
  const btn = $("refreshModels"); if (btn) btn.disabled = true;
  try {
    const scope = opts.harness ? `?harness=${encodeURIComponent(opts.harness)}` : "";
    const res = await api("GET", `/api/projects/${pid}/models${scope}`);
    if (res && Array.isArray(res.models) && pid === state.projectId &&
        key === modelCatalogKey(pid, activeModelScope())) {
      state.models = res.models;
      state.harnesses = Array.isArray(res.harnesses) ? res.harnesses : [];
      state.projectHarness = res.project_harness || null;
      state.harnessCapabilities = Object.fromEntries(
        state.harnesses.filter(h => h.capabilities).map(h => [h.name, h.capabilities]));
      for (const h of state.harnesses) noteKnownHarness(h.name);
      state.modelsProject = key;
      renderModelSelect();
      updateModelButton();
      settleDraftModel();
    }
    // Only surface warnings/errors while `pid` is still the active project — a switch mid-request
    // must not misattribute the previous project's discovery failures to the new one.
    if (opts.announce && res && Array.isArray(res.warnings) && pid === state.projectId) {
      for (const w of res.warnings) {
        const where = state.harnesses.length > 1 && w.harness ? `${w.harness} · ${w.source}` : w.source;
        notice(`Model discovery — ${where}: ${w.message}`, "warning");
      }
    }
  } catch (e) {
    // Always surfaced for the active project, unlike the per-source discovery warnings above: those
    // are noise outside an explicit reload, but a hard failure leaves the picker with no options at
    // all. On a draft that means the project's default model is the only one available, and the
    // user cannot pick another — they need to know why rather than find an empty list.
    if (pid === state.projectId) {
      notice("Could not load this project's models: " + e.message, "warning");
      // A draft waiting on this list would otherwise sit on "Loading this project's model…"
      // forever; LT7 says it must not fall back to a guess, so it reports instead.
      settleDraftModel("this project's models could not be loaded: " + e.message);
    }
  } finally {
    _loadingProjectModels = false;
    if (state.modelsLoadingProject === pid) state.modelsLoadingProject = null;
    updateComposerControls();
    if (btn) btn.disabled = false;
    const pending = _pendingProjectModelLoad;
    _pendingProjectModelLoad = null;
    if (pending && pending.pid === state.projectId) {
      void loadProjectModels(pending.pid, pending.opts);
    }
  }
}
// Reload re-runs discovery and re-pulls this project's harness names for the current project.
$("refreshModels").onclick = () =>
  loadProjectModels(state.projectId, { force:true, announce:true, harness:activeModelScope() });

function initNotificationSettings() {
  const buttons = notificationPermissionButtons();
  if (!buttons.length) {
    recordNotificationDiagnostic("init_no_buttons");
    return;
  }
  if (!("Notification" in window)) {
    for (const btn of buttons) {
      setNotificationButtonState(btn, "Notifications unavailable", true);
    }
    recordNotificationDiagnostic("init_unsupported", { button_count:buttons.length });
    return;
  }
  refreshNotificationButton();
  for (const btn of buttons) btn.onclick = requestNotificationPermission;
  recordNotificationDiagnostic("init_ready", { button_count:buttons.length });
}

function notificationPermissionButtons() {
  return Array.from(document.querySelectorAll(".notify-permission-btn"));
}

// Register the notification service worker (see sw.js). Required on Chrome for Android, where
// `new Notification()` throws — notifications must be shown via registration.showNotification() and
// their clicks arrive as a postMessage from the worker. Best-effort: a non-secure context (plain
// http over a LAN IP) has no service worker, and we fall back to the Notification constructor.
function initServiceWorkerNotifications() {
  if (!("serviceWorker" in navigator)) {
    recordNotificationDiagnostic("sw_unsupported");
    return;
  }
  navigator.serviceWorker.addEventListener("message", (event) => {
    const data = event && event.data;
    if (data && data.type === "giskard-notification-click") {
      handleNotificationClick(data.notification || {});
    }
  });
  navigator.serviceWorker.register("/sw.js").then((reg) => {
    state.swRegistration = reg;
    recordNotificationDiagnostic("sw_registered", { scope: reg && reg.scope });
  }).catch((e) => {
    recordNotificationDiagnostic("sw_register_failed", { error: e && e.message ? e.message : String(e) });
  });
}

// The service-worker registration once it can show notifications, or null to fall back to the
// Notification constructor. Waits briefly for an in-flight registration so the first notification
// after startup isn't lost to the race.
async function notificationRegistration() {
  if (state.swRegistration && state.swRegistration.active) return state.swRegistration;
  if (!("serviceWorker" in navigator)) return null;
  try {
    const reg = await Promise.race([
      navigator.serviceWorker.ready,
      new Promise((resolve) => setTimeout(() => resolve(null), 1500)),
    ]);
    if (reg && typeof reg.showNotification === "function") {
      state.swRegistration = reg;
      return reg;
    }
  } catch {}
  return null;
}

// A notification was clicked — delivered by the service worker as a postMessage, or by the desktop
// Notification's onclick. The click jumps to whatever the thread is waiting on — an approval card
// or a server-request card.
function handleNotificationClick(data) {
  if (data && data.threadId && data.requestId) {
    recordNotificationDiagnostic("waiting_notify_clicked", {
      tid: data.threadId,
      request_id: data.requestId
    });
    closeWaitingNotification(data.threadId, data.requestId);
    focusWaitingRequest(data.threadId, data.requestId);
  }
}

async function requestNotificationPermission() {
  recordNotificationDiagnostic("permission_request_click");
  if (!("Notification" in window)) {
    recordNotificationDiagnostic("permission_request_unsupported");
    return;
  }
  if (Notification.permission === "granted") {
    recordNotificationDiagnostic("permission_request_already_granted");
    return;
  }
  if (!window.isSecureContext) {
    recordNotificationDiagnostic("permission_request_insecure_context");
    notice("Browser notifications require HTTPS or localhost.", "warning");
    return;
  }
  try {
    const permission = await Notification.requestPermission();
    recordNotificationDiagnostic("permission_request_resolved", { permission });
  } catch (e) {
    recordNotificationDiagnostic("permission_request_failed", { error: e && e.message ? e.message : String(e) });
    notice("Notification permission request failed: " + e.message, "warning");
  }
  refreshNotificationButton();
}

function setNotificationButtonState(btn, label, disabled) {
  if (!btn) return;
  if (btn.id === "notifyTopBtn") {
    btn.textContent = "!";
    btn.title = label;
    btn.setAttribute("aria-label", label);
    btn.hidden = label === "Notifications enabled" || label === "Notifications unavailable";
  } else {
    btn.textContent = label;
    btn.title = label;
  }
  btn.disabled = !!disabled;
}

function refreshNotificationButton() {
  const buttons = notificationPermissionButtons();
  if (!buttons.length || !("Notification" in window)) return;
  let label = "Enable notifications";
  let disabled = false;
  if (!window.isSecureContext) {
    label = "Notifications require HTTPS or localhost";
    disabled = true;
  } else if (Notification.permission === "granted") {
    label = "Notifications enabled";
    disabled = true;
  } else if (Notification.permission === "denied") {
    label = "Notifications blocked by browser";
    disabled = true;
  }
  for (const btn of buttons) {
    setNotificationButtonState(btn, label, disabled);
  }
  recordNotificationDiagnostic("permission_button_refreshed", { label, disabled, button_count:buttons.length });
}

function notificationPermissionState() {
  if (!("Notification" in window)) return "unsupported";
  return Notification.permission;
}

// The network the browser reports, where it reports one (Chromium; Safari and Firefox do not).
// `type` (wifi, cellular) is mostly Android-only; a change of it explains a dropped socket.
function browserNetworkInfo() {
  const connection = navigator.connection;
  if (!connection) return null;
  return {
    type: connection.type || null,
    effective_type: connection.effectiveType || null,
    downlink_mbps: Number.isFinite(connection.downlink) ? connection.downlink : null,
    rtt_ms: Number.isFinite(connection.rtt) ? connection.rtt : null,
    save_data: typeof connection.saveData === "boolean" ? connection.saveData : null
  };
}

// Entry times are UTC; the zone and offset let a reader match them with what the user saw.
function browserEnvironment() {
  let timeZone = null;
  try { timeZone = Intl.DateTimeFormat().resolvedOptions().timeZone || null; } catch {}
  return {
    captured_at: new Date().toISOString(),
    time_zone: timeZone,
    utc_offset_minutes: -new Date().getTimezoneOffset(),
    ui_version: browserUiVersion() || null,
    user_agent: navigator.userAgent,
    online: navigator.onLine,
    network: browserNetworkInfo()
  };
}

function browserDiagnosticsSnapshot() {
  const diagnostics = state.browserDiagnostics.slice();
  return {
    version: BROWSER_DIAGNOSTIC_VERSION,
    environment: browserEnvironment(),
    permission: notificationPermissionState(),
    secure_context: !!window.isSecureContext,
    visibility: document.visibilityState,
    focused: document.hasFocus ? document.hasFocus() : null,
    thread_id: state.threadId || null,
    ws_status: state.wsStatus,
    notified_count: state.notifiedRequests.size,
    dedup_window_ms: NOTIFICATION_DEDUP_MS,
    button_count: notificationPermissionButtons().length,
    last_waiting_notification: lastNotificationDiagnostic(isWaitingNotificationDiagnostic),
    recent_waiting_notifications: recentNotificationDiagnostics(isWaitingNotificationDiagnostic, 6),
    diagnostics
  };
}

function notificationDebugSnapshot() {
  return browserDiagnosticsSnapshot();
}

function isWaitingNotificationDiagnostic(entry) {
  const reason = entry && entry.reason ? entry.reason : "";
  const detail = entry && entry.detail ? entry.detail : {};
  return reason.startsWith("waiting_notify_") ||
    (reason.startsWith("browser_notification_") && detail.kind === "waiting_request");
}

function lastNotificationDiagnostic(predicate) {
  for (let i = state.browserDiagnostics.length - 1; i >= 0; i--) {
    const entry = state.browserDiagnostics[i];
    if (!predicate || predicate(entry)) return entry;
  }
  return null;
}

function recentNotificationDiagnostics(predicate, limit) {
  const recent = [];
  for (let i = state.browserDiagnostics.length - 1; i >= 0 && recent.length < limit; i--) {
    const entry = state.browserDiagnostics[i];
    if (!predicate || predicate(entry)) recent.push(entry);
  }
  return recent.reverse();
}

function recordBrowserDiagnostic(category, reason, detail) {
  const entry = {
    at: new Date().toISOString(),
    category: category || "browser",
    reason,
    detail: detail || {},
    permission: notificationPermissionState(),
    secure_context: !!window.isSecureContext,
    visibility: document.visibilityState,
    focused: document.hasFocus ? document.hasFocus() : null,
    thread_id: state.threadId || null,
    ws_status: state.wsStatus
  };
  state.browserDiagnostics.push(entry);
  if (state.browserDiagnostics.length > BROWSER_DIAGNOSTIC_LIMIT) {
    state.browserDiagnostics.splice(0, state.browserDiagnostics.length - BROWSER_DIAGNOSTIC_LIMIT);
  }
  console.info("[Giskard browser diagnostics]", entry);
  renderBrowserDiagnosticsPanel();
}

function recordNotificationDiagnostic(reason, detail) {
  recordBrowserDiagnostic("notification", reason, detail);
}

function browserNowMs() {
  return (window.performance && typeof window.performance.now === "function")
    ? window.performance.now()
    : Date.now();
}
function elapsedMsSince(startMs) {
  return Number.isFinite(startMs) ? Math.max(0, Math.round(browserNowMs() - startMs)) : null;
}
function wsReconnectDiagnostics(ws) {
  return ws && ws._giskardReconnectDiagnostics ? ws._giskardReconnectDiagnostics : null;
}
function reconnectDiagnosticBase(metrics) {
  if (!metrics) return {};
  return {
    connect_id: metrics.connectId,
    reconnect: !!metrics.reconnect,
    reason: metrics.reason || null,
    cursor: metrics.cursor || null,
    elapsed_ms: elapsedMsSince(metrics.startedAtMs)
  };
}
function recordReconnectDiagnostic(ws, reason, detail) {
  const metrics = wsReconnectDiagnostics(ws);
  if (!metrics) return;
  recordBrowserDiagnostic("websocket", reason, {
    ...reconnectDiagnosticBase(metrics),
    ...(detail || {})
  });
}
function recordReconnectMessageReceived(ws, msgType) {
  const metrics = wsReconnectDiagnostics(ws);
  if (!metrics) return;
  if (metrics.resyncComplete) return;
  if (!metrics.firstMessageAtMs) {
    metrics.firstMessageAtMs = browserNowMs();
    recordReconnectDiagnostic(ws, "ws_resync_first_message", { message_type:msgType });
  }
  recordReconnectDiagnostic(ws, "ws_resync_message_received", { message_type:msgType });
}
function recordReconnectMessageRendered(ws, msgType, startedAtMs, msg) {
  const metrics = wsReconnectDiagnostics(ws);
  if (!metrics) return;
  if (metrics.resyncComplete) return;
  const detail = {
    message_type:msgType,
    duration_ms: elapsedMsSince(startedAtMs)
  };
  if (msg && Array.isArray(msg.turns)) detail.turn_count = msg.turns.length;
  if (msgType === "live_turn_snapshot" && msg) {
    detail.accumulated_events = Array.isArray(msg.accumulated) ? msg.accumulated.length : 0;
  }
  if (msgType === "running_tasks" && msg) {
    detail.task_count = Array.isArray(msg.tasks) ? msg.tasks.length : 0;
  }
  recordReconnectDiagnostic(ws, "ws_resync_message_rendered", detail);
}
function reconnectResyncComplete(metrics, msgType) {
  if (!metrics) return false;
  if (metrics.subscribeMode === "incremental") return msgType === "running_tasks";
  if (metrics.subscribeMode === "full") return msgType === "running_tasks";
  return false;
}

function showBrowserDiagnostics() {
  const snapshot = browserDiagnosticsSnapshot();
  console.info("[Giskard browser diagnostics] snapshot", snapshot);
  if (console.table) console.table(snapshot.diagnostics);
  renderBrowserDiagnosticsPanel(snapshot, true);
}

function renderBrowserDiagnosticsPanel(snapshot, reveal) {
  const panel = $("browserDiagnosticsPanel");
  if (!panel) return;
  const log = $("browserDiagnosticsLog");
  if (!log) return;
  snapshot = snapshot || browserDiagnosticsSnapshot();
  const last = snapshot.diagnostics[snapshot.diagnostics.length - 1];
  const lastWaiting = snapshot.last_waiting_notification;
  const waitingDetail = lastWaiting && lastWaiting.detail ? lastWaiting.detail : {};
  const env = snapshot.environment || {};
  const network = env.network;
  const lines = [
    `version: ${snapshot.version}`,
    `ui: ${env.ui_version || "unknown"}`,
    `timeZone: ${env.time_zone || "unknown"} (UTC${env.utc_offset_minutes >= 0 ? "+" : ""}${env.utc_offset_minutes} min)`,
    `online: ${env.online}`,
    `network: ${network ? [network.type, network.effective_type].filter(Boolean).join("/") || "unknown" : "unreported"}`,
    `permission: ${snapshot.permission}`,
    `secure: ${snapshot.secure_context}`,
    `visibility: ${snapshot.visibility}`,
    `focused: ${snapshot.focused}`,
    `thread: ${snapshot.thread_id || "none"}`,
    `ws: ${snapshot.ws_status}`,
    `dedupMs: ${snapshot.dedup_window_ms}`,
    `lastRequest: ${lastWaiting ? lastWaiting.reason : "none"}`,
    `requestSource: ${waitingDetail.source || "none"}`,
    `requestId: ${waitingDetail.request_id || "none"}`,
    `last: ${last ? last.reason : "none"}`
  ];
  const recent = snapshot.recent_waiting_notifications || [];
  if (recent.length) {
    lines.push("recentRequests:");
    for (const entry of recent) {
      const detail = entry.detail || {};
      const suffix = detail.age_ms !== undefined ? ` age=${detail.age_ms}ms` : "";
      lines.push(`- ${entry.reason} source=${detail.source || "none"} id=${detail.request_id || "none"} visible=${entry.visibility} focused=${entry.focused}${suffix}`);
    }
  }
  const latest = snapshot.diagnostics.slice(-20);
  if (latest.length) {
    lines.push("recentBrowserEvents:");
    for (const entry of latest) {
      const detail = entry.detail || {};
      const fields = [];
      if (detail.source) fields.push(`source=${detail.source}`);
      if (detail.reason) fields.push(`reason=${detail.reason}`);
      if (detail.request_id !== undefined && detail.request_id !== null) fields.push(`request=${detail.request_id}`);
      if (detail.status) fields.push(`status=${detail.status}`);
      if (detail.mode) fields.push(`mode=${detail.mode}`);
      if (detail.message_type) fields.push(`message=${detail.message_type}`);
      if (detail.elapsed_ms !== undefined && detail.elapsed_ms !== null) fields.push(`elapsed=${detail.elapsed_ms}ms`);
      if (detail.duration_ms !== undefined && detail.duration_ms !== null) fields.push(`duration=${detail.duration_ms}ms`);
      if (detail.backgrounded !== undefined && detail.backgrounded !== null) fields.push(`backgrounded=${detail.backgrounded}`);
      if (detail.backgrounded_ms !== undefined && detail.backgrounded_ms !== null) fields.push(`backgrounded=${detail.backgrounded_ms}ms`);
      if (detail.open_ms !== undefined && detail.open_ms !== null) fields.push(`open=${detail.open_ms}ms`);
      if (detail.idle_ms !== undefined && detail.idle_ms !== null) fields.push(`idle=${detail.idle_ms}ms`);
      if (detail.state) fields.push(`state=${detail.state}`);
      if (detail.persisted !== undefined && detail.persisted !== null) fields.push(`persisted=${detail.persisted}`);
      if (detail.timeout_ms !== undefined && detail.timeout_ms !== null) fields.push(`timeout=${detail.timeout_ms}ms`);
      if (detail.turn_count !== undefined && detail.turn_count !== null) fields.push(`turns=${detail.turn_count}`);
      if (detail.accumulated_events !== undefined && detail.accumulated_events !== null) fields.push(`events=${detail.accumulated_events}`);
      if (detail.task_count !== undefined && detail.task_count !== null) fields.push(`tasks=${detail.task_count}`);
      if (detail.error) fields.push(`error=${detail.error}`);
      lines.push(`- ${entry.at} ${entry.category}:${entry.reason} visible=${entry.visibility} focused=${entry.focused}${fields.length ? " " + fields.join(" ") : ""}`);
    }
  }
  log.textContent = lines.join("\n");
  if (reveal || !panel.hidden) panel.hidden = false;
}

async function copyBrowserDiagnostics() {
  const snapshot = browserDiagnosticsSnapshot();
  const text = JSON.stringify(snapshot, null, 2);
  try {
    await navigator.clipboard.writeText(text);
    notice("Browser diagnostics copied.", "info");
  } catch (e) {
    console.info("[Giskard browser diagnostics] copy fallback", text);
    notice("Could not copy diagnostics; logged them to the console.", "warning");
  }
}

function downloadBrowserDiagnostics() {
  const snapshot = browserDiagnosticsSnapshot();
  const blob = new Blob([JSON.stringify(snapshot, null, 2)], { type:"application/json" });
  const url = URL.createObjectURL(blob);
  const link = document.createElement("a");
  link.href = url;
  // A filename-safe local timestamp, so two downloads never overwrite each other.
  link.download = `giskard-diagnostics-${new Date().toISOString().replace(/[:.]/g, "-")}.json`;
  document.body.appendChild(link);
  link.click();
  link.remove();
  // Revoked after the click has handed the blob to the download, not before.
  setTimeout(() => URL.revokeObjectURL(url), 0);
}

function clearBrowserDiagnostics() {
  state.browserDiagnostics = [];
  renderBrowserDiagnosticsPanel(browserDiagnosticsSnapshot(), true);
}

window.giskardBrowserDiagnostics = browserDiagnosticsSnapshot;
window.giskardNotificationDebug = notificationDebugSnapshot;
const browserDiagnosticsBtn = $("browserDiagnosticsBtn");
if (browserDiagnosticsBtn) browserDiagnosticsBtn.onclick = showBrowserDiagnostics;
const copyBrowserDiagnosticsBtn = $("copyBrowserDiagnosticsBtn");
if (copyBrowserDiagnosticsBtn) copyBrowserDiagnosticsBtn.onclick = copyBrowserDiagnostics;
const downloadBrowserDiagnosticsBtn = $("downloadBrowserDiagnosticsBtn");
if (downloadBrowserDiagnosticsBtn) downloadBrowserDiagnosticsBtn.onclick = downloadBrowserDiagnostics;
const clearBrowserDiagnosticsBtn = $("clearBrowserDiagnosticsBtn");
if (clearBrowserDiagnosticsBtn) clearBrowserDiagnosticsBtn.onclick = clearBrowserDiagnostics;
const testNotificationBtn = $("testNotificationBtn");
if (testNotificationBtn) testNotificationBtn.onclick = sendTestNotification;

async function sendTestNotification() {
  if (!("Notification" in window)) {
    recordNotificationDiagnostic("test_notify_unsupported");
    notice("Browser notifications are unavailable.", "warning");
    return;
  }
  if (Notification.permission !== "granted") {
    recordNotificationDiagnostic("test_notify_suppressed_permission");
    notice("Notification permission is not granted.", "warning");
    return;
  }
  const tag = `giskard-test-${Date.now()}`;
  let result;
  try {
    result = await showAppNotification("Giskard test notification", {
      body: "Browser notification display test.",
      tag,
      renotify: true,
      requireInteraction: true,
      data: { test:true }
    }, {
      kind: "test",
      tag
    });
  } catch (e) {
    recordNotificationDiagnostic("test_notify_constructor_failed", {
      tag,
      error: e && e.message ? e.message : String(e)
    });
    notice("Test notification failed: " + e.message, "warning");
    return;
  }
  if (result) recordNotificationDiagnostic("test_notify_created", { tag, via: result.via });
}

/* ---------- projects & threads ---------- */
async function loadProjects() {
  const { projects } = await api("GET","/api/projects");
  const box = $("projects"); box.innerHTML="";
  // Every box is rebuilt empty below, while the cache still holds the lists.
  state.renderedThreadBoxes.clear();
  state.projectNames = {};   // id → name, for the mobile "project / thread" breadcrumb
  state.projectDirs = {};     // id → workspace root, for display-only relative file-change paths
  const pending = [];
  const listedProjectIds = new Set(projects.map(p => String(p.id)));
  for (const projectId of Array.from(state.checkoutSizes.keys())) {
    if (!listedProjectIds.has(projectId)) forgetProjectWorkspaceSizes(projectId);
  }
  for (const projectId of Array.from(state.projectThreads.keys())) {
    if (listedProjectIds.has(projectId)) continue;
    if (String(state.projectId || "") === projectId) clearProjectView(projectId);
    // After the view has left it: leaving saves the composer it leaves. Projects removed while not
    // open, here or in another browser, go the same way.
    writeComposerDraft(`draft:${projectId}`, null);
    const refresh = state.threadListRefreshes.get(projectId);
    if (refresh) {
      refresh.retired = true;
      if (refresh.retryTimer) clearTimeout(refresh.retryTimer);
    }
    state.threadListRefreshes.delete(projectId);
    forgetProjectWorkspaceSizes(projectId);
    const removed = state.projectThreads.get(projectId) || [];
    state.projectThreads.delete(projectId);
    for (const thread of removed) {
      const tid = String(thread.id);
      writeComposerDraft(`thread:${tid}`, null);
      state.threadIndex.delete(tid);
      state.threadAuthorities.delete(tid);
      state.pendingDetailConflictResyncs.delete(tid);
    }
  }
  for (const p of projects) {
    state.projectNames[p.id] = p.name;
    state.projectDirs[p.id] = p.dir || "";
    const d = document.createElement("div"); d.className="proj";
    d.dataset.pid = p.id;
    const collapsed = state.collapsedProjects.has(p.id);
    d.classList.toggle("collapsed", collapsed);
    const name = document.createElement("div"); name.className="name";
    const toggle = document.createElement("button");
    toggle.type = "button"; toggle.className = "project-toggle";
    toggle.setAttribute("aria-label", collapsed ? "Expand project" : "Collapse project");
    toggle.setAttribute("aria-expanded", String(!collapsed));
    toggle.textContent = collapsed ? ">" : "v";
    toggle.title = collapsed ? "Expand project" : "Collapse project";
    toggle.onclick = (e) => {
      e.stopPropagation();
      setProjectCollapsed(p.id, !state.collapsedProjects.has(p.id));
    };
    const label = document.createElement("button");
    label.type = "button"; label.className = "project-name";
    label.textContent = p.name; label.title = p.name;
    label.onclick = () => setProjectCollapsed(p.id, !state.collapsedProjects.has(p.id));
    // The checkout's size, filled by the project's thread list (spec SZ10).
    const checkoutSize = document.createElement("span");
    checkoutSize.dataset.sizePid = p.id;
    paintWorkspaceSizeBadge(checkoutSize, state.checkoutSizes.get(String(p.id)), "Main checkout");
    const add = document.createElement("button"); add.className="project-add"; add.textContent="+";
    add.title="New thread";
    add.onclick = (e) => {
      e.stopPropagation();
      setProjectCollapsed(p.id, false);
      newThread(p.id);
    };
    const menuBtn = document.createElement("button");
    menuBtn.type = "button"; menuBtn.className = "project-menu-btn";
    menuBtn.textContent = "..."; menuBtn.title = "Project actions";
    menuBtn.setAttribute("aria-label", "Project actions");
    const menu = document.createElement("div"); menu.className = "project-menu"; menu.hidden = true;
    const remove = document.createElement("button");
    remove.type = "button"; remove.textContent = "Remove project"; remove.className = "danger";
    remove.onclick = (e) => {
      e.stopPropagation();
      closeThreadMenus();
      openRemoveProjectModal(p);
    };
    menu.append(remove);
    menuBtn.onclick = (e) => {
      e.stopPropagation();
      const wasHidden = menu.hidden;
      closeThreadMenus();
      menu.hidden = !wasHidden;
    };
    name.append(toggle, label, checkoutSize, add, menuBtn, menu); d.append(name);
    const threads = document.createElement("div");
    threads.id = "threads-"+p.id; threads.className = "project-threads";
    threads.hidden = collapsed;
    d.append(threads);
    box.append(d);
    pending.push(loadThreads(p.id));
  }
  await Promise.all(pending);
  renderDiskButton();
  restoreLastThread(listedProjectIds);
}

// Reopen the thread — or the project's draft — that was last active in this browser (H: persisted
// client-side, not on the server). Silently ignored if it no longer exists (e.g. deleted since).
function restoreLastThread(listedProjectIds) {
  // Already viewing something. A draft counts: the project list reloads under an open one when a
  // project is added or removed, and that must not swap the draft for the last thread.
  if (state.threadId || isDraftThread()) return;
  let last;
  try { last = JSON.parse(localStorage.getItem("giskard.lastThread") || "null"); } catch { last = null; }
  if (last && last.draft && last.pid) {
    if (listedProjectIds.has(String(last.pid))) openDraftThread(String(last.pid));
    else localStorage.removeItem("giskard.lastThread");
    return;
  }
  if (!last || !last.pid || !last.tid) return;
  const el = document.querySelector(`.thread[data-tid="${last.tid}"]`);
  const meta = knownProjectThreads(last.pid).find(t => String(t.id) === String(last.tid));
  if (!meta) { localStorage.removeItem("giskard.lastThread"); return; }
  openThread(last.pid, last.tid, el ? currentThreadTitle(el) : (meta.title || "Thread"), { silent:true });
}

function validThreadRevision(value) {
  const revision = Number(value);
  return Number.isSafeInteger(revision) && revision >= 0 ? revision : null;
}

function threadAuthority(tid) {
  const key = String(tid || "");
  if (!key) return null;
  let authority = state.threadAuthorities.get(key);
  if (!authority) {
    authority = { common:null, detail:null, summary:null };
    state.threadAuthorities.set(key, authority);
  }
  return authority;
}

// Detail and catalog snapshots have the same durable clock but are partial projections. Track each
// independently. `title` and `mode` are deliberately the complete intersection of the server's
// ThreadDetailProjection and ThreadCatalogProjection; keep this common set synchronized with both
// Rust projections when adding a browser-visible field.
function normalizedThreadProjection(kind, payload, threadId, revision) {
  if (kind === "detail") {
    return {
      thread_id:threadId,
      revision,
      title:payload.title,
      mode:payload.mode,
      current_model:payload.current_model,
      context_window:payload.context_window,
      permission_preset:payload.permission_preset,
      tokens:payload.tokens
    };
  }
  return {
    id:threadId,
    revision,
    title:payload.title,
    harness:payload.harness,
    workspace_root:payload.workspace_root,
    parent_thread_id:payload.parent_thread_id || null,
    spawned_by_turn_id:payload.spawned_by_turn_id || null,
    kind:payload.kind,
    mode:payload.mode,
    archived:payload.archived,
    created_at:payload.created_at,
    updated_at:payload.updated_at
  };
}

function sameThreadProjection(left, right) {
  return JSON.stringify(left) === JSON.stringify(right);
}

// The server reports `"unknown"` where a provider never told it the thread's model or mode. It is
// an authoritative "not reported", not a value to display, send, or look up in the model catalog,
// so it is rejected at the boundary and never reaches state as a model object or a mode.
const UNREPORTED_ATTRIBUTION = "unknown";
function knownModel(value) {
  return value && typeof value === "object" && value.provider && value.model ? value : null;
}
function knownMode(value) {
  return value === "plan" || value === "build" ? value : null;
}
function attributionIsUnreported(value) {
  return value === UNREPORTED_ATTRIBUTION;
}

function validThreadProjection(kind, payload) {
  if (!payload || (kind !== "detail" && kind !== "summary")) return null;
  const rawThreadId = kind === "detail" ? payload.thread_id : payload.id;
  const threadId = rawThreadId === undefined || rawThreadId === null ? "" : String(rawThreadId);
  const revision = validThreadRevision(payload.revision);
  if (!threadId || revision === null || typeof payload.title !== "string" ||
      (!knownMode(payload.mode) && !attributionIsUnreported(payload.mode))) return null;
  return { threadId, revision };
}

function reconcileThreadProjection(kind, payload) {
  const identity = validThreadProjection(kind, payload);
  if (!identity) {
    console.warn("Ignoring thread projection without a valid identity or revision", payload);
    return { accepted:false, malformed:true };
  }
  const { threadId, revision } = identity;
  const authority = threadAuthority(threadId);
  const prior = authority[kind];
  if (prior && revision < prior.revision) {
    return { accepted:false, stale:true, authority, threadId };
  }
  const projection = normalizedThreadProjection(kind, payload, threadId, revision);
  const title = projection.title;
  const mode = projection.mode;
  const previousCommon = authority.common;
  if (prior && revision === prior.revision && !sameThreadProjection(prior.value, projection)) {
    console.error("Conflicting thread snapshots for one projection revision", {
      thread_id:threadId, revision, kind
    });
    return { accepted:false, conflict:true, authority, threadId };
  }
  if (authority.common && revision === authority.common.revision &&
      (title !== authority.common.title || mode !== authority.common.mode)) {
    console.error("Conflicting thread projections at the same revision", {
      thread_id:threadId, revision, kind
    });
    return { accepted:false, conflict:true, authority, threadId };
  }
  authority[kind] = { revision, value:projection };
  if (!authority.common || revision > authority.common.revision) {
    authority.common = { revision, title, mode };
  }
  return {
    accepted:true,
    stale:!!authority.common && revision < authority.common.revision,
    conflict:false,
    equalRevision:!!prior && revision === prior.revision,
    commonValueChanged:!previousCommon ||
      previousCommon.title !== authority.common.title || previousCommon.mode !== authority.common.mode,
    authority,
    threadId
  };
}

function resetThreadAuthorityForDetailResync(tid) {
  const threadId = String(tid || "");
  if (!threadId) return;
  state.threadAuthorities.delete(threadId);
}

function resetThreadSummaryForCatalogResync(summary) {
  const identity = validThreadProjection("summary", summary);
  if (!identity) return summary;
  const authority = state.threadAuthorities.get(identity.threadId);
  if (!authority) return summary;

  // The HTTP list is authoritative for summary-only fields. Detail is authoritative for the
  // shared title/mode when it already holds this exact durable revision; preserving those values
  // makes a genuine server-side cross-projection disagreement stable instead of bouncing forever
  // between the WebSocket and HTTP lanes.
  authority.summary = null;
  if (authority.detail) {
    authority.common = {
      revision:authority.detail.revision,
      title:authority.detail.value.title,
      mode:authority.detail.value.mode
    };
  } else {
    authority.common = null;
  }
  if (authority.common && authority.common.revision === identity.revision) {
    return Object.assign({}, summary, {
      title:authority.common.title,
      mode:authority.common.mode
    });
  }
  return summary;
}

function composedThreadSummary(tid) {
  const authority = state.threadAuthorities.get(String(tid || ""));
  if (!authority || !authority.summary) return null;
  const summary = Object.assign({}, authority.summary.value);
  if (authority.common && authority.common.revision >= authority.summary.revision) {
    summary.title = authority.common.title;
    summary.mode = authority.common.mode;
  }
  return summary;
}

function composedThreadDetail(tid) {
  const authority = state.threadAuthorities.get(String(tid || ""));
  if (!authority || !authority.detail) return null;
  const detail = Object.assign({}, authority.detail.value);
  if (authority.common && authority.common.revision >= authority.detail.revision) {
    detail.title = authority.common.title;
    detail.mode = authority.common.mode;
  }
  return detail;
}

function projectThreadRefresh(pid) {
  const projectId = String(pid);
  let refresh = state.threadListRefreshes.get(projectId);
  if (!refresh) {
    refresh = {
      wantedGeneration:0, appliedGeneration:0, promise:null,
      retryTimer:null, retryAttempt:0, failureNoticed:false, retired:false,
      conflictThreadIds:new Set(), locallyDeletingThreadIds:new Set()
    };
    state.threadListRefreshes.set(projectId, refresh);
  }
  return refresh;
}

async function loadThreads(pid) {
  const projectId = String(pid);
  const refresh = projectThreadRefresh(projectId);
  refresh.wantedGeneration++;
  if (refresh.retryTimer) {
    clearTimeout(refresh.retryTimer);
    refresh.retryTimer = null;
  }
  return runProjectThreadRefresh(projectId, refresh);
}

function scheduleProjectThreadRetry(pid, refresh) {
  if (refresh.retired || refresh.retryTimer ||
      refresh.appliedGeneration >= refresh.wantedGeneration) return;
  const delay = Math.min(
    THREAD_LIST_RETRY_MAX_MS,
    THREAD_LIST_RETRY_BASE_MS * Math.pow(2, refresh.retryAttempt++)
  );
  refresh.retryTimer = setTimeout(() => {
    refresh.retryTimer = null;
    void runProjectThreadRefresh(pid, refresh);
  }, delay);
}

function failProjectThreadRefresh(refresh, logMessage, context, invalidResponse) {
  console.warn(logMessage, context);
  if (!refresh.failureNoticed) {
    refresh.failureNoticed = true;
    notice(
      invalidResponse
        ? "The thread list response was invalid. Giskard will retry."
        : "Could not refresh the thread list. Giskard will retry.",
      "warning"
    );
  }
  return false;
}

function runProjectThreadRefresh(pid, refresh) {
  if (refresh.promise) return refresh.promise;
  refresh.promise = (async () => {
    let staleCatchupAttempted = false;
    while (refresh.appliedGeneration < refresh.wantedGeneration) {
      if (refresh.retired) return false;
      const generation = refresh.wantedGeneration;
      let response;
      try {
        response = await api("GET",`/api/projects/${pid}/threads`);
      } catch (error) {
        return failProjectThreadRefresh(
          refresh, "Could not refresh project threads; retrying", { project_id:pid, error }, false
        );
      }
      if (!response || !Array.isArray(response.threads)) {
        return failProjectThreadRefresh(
          refresh, "Project thread response was malformed; retrying", { project_id:pid }, true
        );
      }
      if (refresh.retired) return false;
      // A response describes membership as well as rows. If an invalidation raced the request,
      // applying it even briefly could resurrect a deleted thread or hide a new one.
      if (generation !== refresh.wantedGeneration) continue;
      // Before the rows are reconciled, since rebuilt rows paint from the maps; but only from a
      // list whose rows are valid, as reconciliation rejects the others whole.
      if (response.threads.every(raw => validThreadProjection("summary", threadListSummary(raw)))) {
        rememberWorkspaceSizes(pid, response);
      }
      const reconciliation = rememberProjectThreads(
        pid, response.threads, refresh.conflictThreadIds, refresh.locallyDeletingThreadIds
      );
      if (reconciliation.malformed) {
        return failProjectThreadRefresh(
          refresh, "Project thread response contained an invalid row; retrying",
          { project_id:pid }, true
        );
      }
      for (const threadId of reconciliation.conflicts) {
        refresh.conflictThreadIds.add(threadId);
      }
      // A rebuilt list painted its badges; a skipped one is updated in place.
      if (!reconciliation.rebuilt) paintProjectWorkspaceSizes(pid);
      renderDiskButton();
      refresh.appliedGeneration = generation;
      refresh.failureNoticed = false;
      if (reconciliation.stale) {
        refresh.wantedGeneration++;
        if (staleCatchupAttempted) return false;
        staleCatchupAttempted = true;
      } else {
        refresh.retryAttempt = 0;
      }
    }
    return true;
  })().finally(() => {
    refresh.promise = null;
    scheduleProjectThreadRetry(pid, refresh);
  });
  return refresh.promise;
}

function renderProjectThreads(pid) {
  const box = $("threads-"+pid); if (!box) return;
  state.renderedThreadBoxes.add(String(pid));
  state.threadListRebuilds++;
  paintProjectCheckoutSize(pid);
  const renderedThreads = knownProjectThreads(pid);
  const quarantined = renderedThreads.filter(
    t => t.kind === "subagent" && !isManagedSubagentThread(t, renderedThreads)
  );
  box.innerHTML="";
  appendThreadRows(box, pid, renderedThreads.filter(
    t => !t.archived && t.kind !== "subagent"
  ));
  const archived = renderedThreads.filter(
    t => t.archived && t.kind !== "subagent"
  );
  if (archived.length) {
    // Archived threads fold away by default; the header keeps their count in view.
    const toggle = document.createElement("button");
    toggle.type = "button"; toggle.className = "thread-section-label archived-toggle";
    const caret = document.createElement("span"); caret.className = "archived-caret";
    const label = document.createElement("span");
    label.textContent = `Archived (${archived.length})`;
    toggle.append(caret, label);
    // Toggle from what is shown: the open thread may be holding the section expanded over a saved
    // "collapsed", and collapsing must save that, not flip the hidden preference.
    toggle.onclick = (e) => {
      e.stopPropagation();
      setArchivedExpanded(pid, toggle.getAttribute("aria-expanded") !== "true");
    };
    const archivedBox = document.createElement("div");
    archivedBox.className = "archived-threads";
    appendThreadRows(archivedBox, pid, archived);
    const section = document.createElement("div");
    section.className = "archived-section"; section.dataset.pid = pid;
    section.append(toggle, archivedBox);
    box.append(section);
  }
  if (quarantined.length) {
    const warning = document.createElement("div");
    warning.className = "thread-section-label";
    warning.textContent = `${quarantined.length} damaged agent-owned thread record${
      quarantined.length === 1 ? " is" : "s are"
    } hidden. Project deletion removes ${quarantined.length === 1 ? "it" : "them"}; `+
      "targeted cleanup is planned.";
    box.append(warning);
  }
  syncActiveThreadHighlight();
}

function rememberProjectThreads(pid, threads, conflictThreadIds, locallyDeletingThreadIds) {
  if (!pid || !Array.isArray(threads)) {
    return { stale:false, malformed:true, conflicts:new Set() };
  }
  const projectId = String(pid);
  const summaries = threads.map(threadListSummary);
  if (summaries.some(summary => !validThreadProjection("summary", summary))) {
    return { stale:false, malformed:true, conflicts:new Set() };
  }
  const deletionsBefore = projectThreadDeletionsKey(projectId);
  rememberProjectThreadDeletions(projectId, summaries);
  const previousThreads = state.projectThreads.get(projectId);
  const previousThreadIds = new Set(knownProjectThreads(projectId).map(t => String(t.id)));
  let stale = false;
  let activeCommonChanged = false;
  const conflicts = new Set();
  const normalized = [];
  for (const originalSummary of summaries) {
    const recoverConflict = conflictThreadIds && conflictThreadIds.has(originalSummary.id);
    const summary = recoverConflict
      ? resetThreadSummaryForCatalogResync(originalSummary)
      : originalSummary;
    const result = reconcileThreadProjection("summary", summary);
    if (!result.accepted) {
      stale = stale || !!result.stale || !!result.conflict;
      if (result.conflict) conflicts.add(result.threadId);
      const existing = composedThreadSummary(summary.id);
      const common = result.authority && result.authority.common;
      normalized.push(existing || (common ? Object.assign({}, summary, {
        title:common.title, mode:common.mode
      }) : summary));
      continue;
    }
    if (recoverConflict) conflictThreadIds.delete(originalSummary.id);
    stale = stale || result.stale || result.conflict;
    if (result.commonValueChanged && String(state.threadId || "") === result.threadId) {
      activeCommonChanged = true;
    }
    normalized.push(composedThreadSummary(summary.id) || summary);
  }
  // A list that changed nothing but sizes leaves the rows, the Agents popover and the sub-agent
  // link cache alone (spec SZ11): size changes come every few seconds, and a rebuild closes open
  // row menus and throws away an inline rename. The caller updates the badges in place.
  if (previousThreads && !activeCommonChanged && state.renderedThreadBoxes.has(projectId) &&
      projectThreadDeletionsKey(projectId) === deletionsBefore &&
      sameThreadProjection(previousThreads, normalized)) {
    return { stale, malformed:false, conflicts, rebuilt:false };
  }
  state.projectThreads.set(projectId, normalized);
  reindexProjectThreads(projectId, normalized);
  for (const thread of normalized) previousThreadIds.delete(String(thread.id));
  let removedActiveThread = null;
  let removedActiveThreadWasLocal = false;
  for (const removedThreadId of previousThreadIds) {
    state.pendingDetailConflictResyncs.delete(removedThreadId);
    if (String(state.projectId || "") === projectId &&
        String(state.threadId || "") === removedThreadId) {
      removedActiveThread = removedThreadId;
      removedActiveThreadWasLocal = !!locallyDeletingThreadIds?.has(removedThreadId);
    }
    locallyDeletingThreadIds?.delete(removedThreadId);
    state.threadAuthorities.delete(removedThreadId);
  }
  if (removedActiveThread) {
    // Membership is authoritative. Retire the vanished thread's detail authority and transition
    // the active surface in the same reconciliation step, so no caller can observe a selected
    // thread that the catalog no longer contains. A draft keeps the user in the same project and
    // is also the normal destination after deleting the open thread locally. Opening it also
    // replaces the vanished thread as the view a reload returns to.
    openDraftThread(projectId);
    if (!removedActiveThreadWasLocal) {
      notice("The open thread was removed in another browser session.", "warning");
    }
  }
  // After the view has left them: leaving saves the composer it leaves.
  for (const removedThreadId of previousThreadIds) writeComposerDraft(`thread:${removedThreadId}`, null);

  // Link results are browser-local accelerators only. Discard them when the authoritative thread
  // list reloads; a later click resolves the trusted item coordinates idempotently on the server.
  const projectPrefix = `${projectId}:`;
  for (const key of Array.from(state.subagentImports.keys())) {
    if (key.startsWith(projectPrefix)) state.subagentImports.delete(key);
  }
  renderParentThreadButton();
  renderSubagentsButton();
  renderProjectThreads(projectId);
  if (activeCommonChanged) renderCurrentThreadMetadata();
  return { stale, malformed:false, conflicts, rebuilt:true };
}

function threadListSummary(raw) {
  return Object.assign({}, raw || {}, {
    id:raw && raw.id !== undefined && raw.id !== null ? String(raw.id) : "",
    parent_thread_id:raw && raw.parent_thread_id ? String(raw.parent_thread_id) : null,
    spawned_by_turn_id:raw && raw.spawned_by_turn_id ? String(raw.spawned_by_turn_id) : null
  });
}

function knownProjectThreads(pid) {
  return state.projectThreads.get(String(pid || state.projectId)) || [];
}

// Thread id → { pid, thread }, rebuilt whenever a project's list is remembered. Activity hoisting
// resolves ids constantly — once per activity entry, then once per ancestor hop, then again for
// every sidebar row — so scanning each project's array per lookup is quadratic in thread count for
// a single repaint. The entries hold the same objects as `projectThreads`, so in-place edits (a
// renamed thread) stay visible through both.
function reindexProjectThreads(pid, threads) {
  const projectId = String(pid);
  for (const [tid, entry] of state.threadIndex) {
    if (entry.pid === projectId) state.threadIndex.delete(tid);
  }
  for (const thread of threads) state.threadIndex.set(String(thread.id), { pid:projectId, thread });
}

function appendThreadRows(box, pid, threads) {
  const byParent = new Map();
  const ids = new Set(threads.map(t => String(t.id)));
  const roots = [];
  for (const t of threads) {
    const parent = t.parent_thread_id ? String(t.parent_thread_id) : "";
    if (parent && ids.has(parent)) {
      if (!byParent.has(parent)) byParent.set(parent, []);
      byParent.get(parent).push(t);
    } else {
      roots.push(t);
    }
  }
  for (const t of threads) noteKnownHarness(t.harness);
  const rendered = new Set();
  const appendOne = (t) => {
    const id = String(t.id);
    if (rendered.has(id)) return;
    rendered.add(id);
    box.append(threadRow(pid, t));
    for (const child of byParent.get(id) || []) appendOne(child);
  };
  for (const t of roots) appendOne(t);
  // Keep this generic tree renderer total even if a caller supplies a cycle. The sidebar filters
  // graph-invalid sub-agents before calling it.
  for (const t of threads) appendOne(t);
}

// A sub-agent is managed only when its ownership chain is complete and reaches a primary root.
// Invalid chains are quarantined from ordinary thread rows and counted by the project warning.
function isManagedSubagentThread(t, threads) {
  if (!t || t.kind !== "subagent" || !t.parent_thread_id) return false;
  const byId = new Map((threads || []).map(thread => [String(thread.id), thread]));
  const seen = new Set();
  let current = t;
  while (current) {
    const id = String(current.id || "");
    if (!id || seen.has(id)) return false;
    seen.add(id);
    const parentId = current.parent_thread_id ? String(current.parent_thread_id) : "";
    // `ThreadKind::Primary` is the serde default and may be omitted from summaries.
    if (!parentId) return !current.kind || current.kind === "primary";
    if (current.kind !== "subagent") return false;
    current = byId.get(parentId);
    if (!current) return false;
  }
  return false;
}

function loadCollapsedProjects() {
  try {
    const ids = JSON.parse(localStorage.getItem(PROJECT_COLLAPSE_KEY) || "[]");
    return Array.isArray(ids) ? ids.filter(Boolean) : [];
  } catch {
    return [];
  }
}

function saveCollapsedProjects() {
  try {
    localStorage.setItem(PROJECT_COLLAPSE_KEY, JSON.stringify([...state.collapsedProjects]));
  } catch {}
}

function loadExpandedArchivedProjects() {
  try {
    const ids = JSON.parse(localStorage.getItem(ARCHIVED_EXPAND_KEY) || "[]");
    return Array.isArray(ids) ? ids.filter(Boolean).map(String) : [];
  } catch {
    return [];
  }
}

function saveExpandedArchivedProjects() {
  try {
    localStorage.setItem(ARCHIVED_EXPAND_KEY, JSON.stringify([...state.expandedArchivedProjects]));
  } catch {}
}

function setArchivedExpanded(pid, expanded) {
  if (!pid) return;
  if (expanded) state.expandedArchivedProjects.add(String(pid));
  else state.expandedArchivedProjects.delete(String(pid));
  saveExpandedArchivedProjects();
  document.querySelectorAll(".archived-section").forEach(syncArchivedSection);
  closeThreadMenus();
}

// The open thread is never folded out of sight: a section holding it shows expanded without
// changing the saved preference, and folds back once the selection moves elsewhere.
function syncArchivedSection(section) {
  const holdsActive = !!section.querySelector(".thread.active");
  const expanded = holdsActive || state.expandedArchivedProjects.has(String(section.dataset.pid));
  const rows = section.querySelector(".archived-threads");
  if (rows) rows.hidden = !expanded;
  const toggle = section.querySelector(".archived-toggle");
  if (toggle) {
    toggle.setAttribute("aria-expanded", String(expanded));
    toggle.title = expanded ? "Collapse archived threads" : "Expand archived threads";
    const caret = toggle.querySelector(".archived-caret");
    if (caret) caret.textContent = expanded ? "v" : ">";
  }
}

function setProjectCollapsed(pid, collapsed) {
  if (!pid) return;
  if (collapsed) state.collapsedProjects.add(pid);
  else state.collapsedProjects.delete(pid);
  saveCollapsedProjects();
  const project = document.querySelector(`.proj[data-pid="${pid}"]`);
  if (!project) return;
  project.classList.toggle("collapsed", collapsed);
  const threads = $("threads-"+pid);
  if (threads) threads.hidden = collapsed;
  const toggle = project.querySelector(".project-toggle");
  if (toggle) {
    toggle.textContent = collapsed ? ">" : "v";
    toggle.title = collapsed ? "Expand project" : "Collapse project";
    toggle.setAttribute("aria-label", toggle.title);
    toggle.setAttribute("aria-expanded", String(!collapsed));
  }
  closeThreadMenus();
}

/* ---- Workspace sizes (spec SZ9–SZ12) ----
   The thread list carries each worktree's and each checkout's disk usage. They are kept in
   `state.worktreeSizes` and `state.checkoutSizes`, never in the thread projection: a size there
   would be dropped by its whitelist, and a size change at an unchanged revision would read as a
   conflicting snapshot. Rename and archive responses carry no size, so nothing but a list touches
   the maps. */
const WORKSPACE_SIZE_MIB = 1024 ** 2;
const WORKSPACE_SIZE_GIB = 1024 ** 3;
const WORKSPACE_SIZE_YELLOW_BYTES = 5 * WORKSPACE_SIZE_GIB;
const WORKSPACE_SIZE_RED_BYTES = 10 * WORKSPACE_SIZE_GIB;
const WORKSPACE_SIZE_TOOLTIP_DIRS = 5;
const CHECKOUT_SIZE_CONTEXT =
  "Main checkout, shared by this project's threads without a worktree of their own";

function normalizedWorkspaceSize(raw) {
  if (!raw || typeof raw !== "object") return null;
  const count = value => {
    const n = Number(value);
    return Number.isFinite(n) && n >= 0 ? n : null;
  };
  const text = value => typeof value === "string" && value ? value : null;
  return {
    path:text(raw.path),
    bytes:raw.bytes === null || raw.bytes === undefined ? null : count(raw.bytes),
    measured_at:text(raw.measured_at),
    attempted_at:text(raw.attempted_at),
    partial:!!raw.partial,
    unreadable_dirs:count(raw.unreadable_dirs) || 0,
    error:text(raw.error),
    large_dirs:(Array.isArray(raw.large_dirs) ? raw.large_dirs : [])
      .filter(dir => dir && typeof dir.path === "string" && count(dir.bytes) !== null)
      .map(dir => ({ path:dir.path, bytes:Number(dir.bytes) }))
  };
}

// The ids of the project's threads that carry a size: a row gains or loses its badge only in a
// rebuild, so a change here forces one.
function projectWorktreeSizeIds(projectId) {
  const ids = [];
  for (const [tid, entry] of state.worktreeSizes) if (entry.pid === projectId) ids.push(tid);
  return ids.sort().join("\n");
}

function rememberWorkspaceSizes(pid, response) {
  const projectId = String(pid);
  const idsBefore = projectWorktreeSizeIds(projectId);
  for (const [tid, entry] of state.worktreeSizes) {
    if (entry.pid === projectId) state.worktreeSizes.delete(tid);
  }
  for (const raw of response.threads) {
    const size = raw && raw.id !== undefined && raw.id !== null
      ? normalizedWorkspaceSize(raw.worktree_size) : null;
    if (size) state.worktreeSizes.set(String(raw.id), { pid:projectId, size });
  }
  const checkout = normalizedWorkspaceSize(response.checkout_size);
  if (checkout) state.checkoutSizes.set(projectId, checkout);
  else state.checkoutSizes.delete(projectId);
  if (projectWorktreeSizeIds(projectId) !== idsBefore) state.renderedThreadBoxes.delete(projectId);
}

function forgetProjectWorkspaceSizes(projectId) {
  for (const [tid, entry] of state.worktreeSizes) {
    if (entry.pid === projectId) state.worktreeSizes.delete(tid);
  }
  state.checkoutSizes.delete(projectId);
  state.renderedThreadBoxes.delete(projectId);
}

function workspaceSizeLevel(bytes) {
  if (bytes >= WORKSPACE_SIZE_RED_BYTES) return "red";
  return bytes >= WORKSPACE_SIZE_YELLOW_BYTES ? "yellow" : "green";
}

// Rounded down, so a size shown as 5.0G or 10.0G is never below the colour it carries.
function workspaceSizeText(bytes) {
  if (bytes < WORKSPACE_SIZE_GIB) return `${Math.floor(bytes / WORKSPACE_SIZE_MIB)}M`;
  const gib = bytes / WORKSPACE_SIZE_GIB;
  return gib >= 100 ? `${Math.floor(gib)}G` : `${(Math.floor(gib * 10) / 10).toFixed(1)}G`;
}

// Rounded down like the badge, so the tooltip never reads "5.00 GiB (under 5 GiB)".
function workspaceSizeLongText(bytes) {
  return bytes < WORKSPACE_SIZE_GIB
    ? `${(Math.floor(bytes / WORKSPACE_SIZE_MIB * 10) / 10).toFixed(1)} MiB`
    : `${(Math.floor(bytes / WORKSPACE_SIZE_GIB * 100) / 100).toFixed(2)} GiB`;
}

// Clock time, with the date when it is not today. Nothing repaints a badge whose values have not
// changed, so a relative "3 min ago" would go stale.
function workspaceSizeClock(value) {
  const date = value ? new Date(value) : null;
  if (!date || Number.isNaN(date.getTime())) return "an unknown time";
  const time = date.toLocaleTimeString([], { hour:"2-digit", minute:"2-digit" });
  if (date.toDateString() === new Date().toDateString()) return time;
  return `${date.toLocaleDateString([], { year:"numeric", month:"short", day:"numeric" })} ${time}`;
}

// What a badge shows: `text` with its markers, `level` for the colour, and the lines of its
// tooltip. A `partial` size is a lower bound (`+`); an `error` keeps the last size (`!`).
function workspaceSizeView(size, label) {
  const lines = [];
  let text, level, markers = "";
  if (size.bytes === null) {
    level = "unknown";
    text = size.error ? "?" : "…";
    lines.push(size.error
      ? `${label}: not measured. The attempt at ${workspaceSizeClock(size.attempted_at)} failed: ${size.error}`
      : `${label}: not measured yet`);
  } else {
    level = workspaceSizeLevel(size.bytes);
    text = workspaceSizeText(size.bytes);
    const range = level === "red" ? "10 GiB or more" : (level === "yellow" ? "5 to 10 GiB" : "under 5 GiB");
    lines.push(`${label}: ${workspaceSizeLongText(size.bytes)} (${range})`);
    lines.push(`Measured ${workspaceSizeClock(size.measured_at)}`);
    if (size.partial) {
      markers += "+";
      const n = size.unreadable_dirs;
      lines.push(`At least this much: ${n} unreadable director${n === 1 ? "y was" : "ies were"} skipped`);
    }
    if (size.error) {
      markers += "!";
      lines.push(`The attempt at ${workspaceSizeClock(size.attempted_at)} failed: ${size.error}. ` +
        `The size is from ${workspaceSizeClock(size.measured_at)}.`);
    }
  }
  if (size.path) lines.push(size.path);
  const dirs = size.large_dirs.slice(0, WORKSPACE_SIZE_TOOLTIP_DIRS);
  if (dirs.length) {
    lines.push("Large directories:");
    for (const dir of dirs) lines.push(`  ${dir.path}  ${workspaceSizeText(dir.bytes)}`);
  }
  return { text:text + markers, level, tooltip:lines.join("\n") };
}

// Paints a sidebar badge; with no size it is hidden. `data-tid` / `data-size-pid` on the badge
// itself let a size-only refresh find it while a rename has the row's title element detached.
function paintWorkspaceSizeBadge(el, size, label) {
  if (!size) {
    el.hidden = true;
    el.className = "size-badge";
    el.textContent = "";
    el.removeAttribute("title");
    el.removeAttribute("aria-label");
    return;
  }
  const view = workspaceSizeView(size, label);
  el.hidden = false;
  el.className = `size-badge mono size-${view.level}`;
  el.textContent = view.text;
  el.title = view.tooltip;
  el.setAttribute("aria-label", view.tooltip.split("\n")[0]);
}

function paintProjectCheckoutSize(pid) {
  const projectId = String(pid);
  for (const el of document.querySelectorAll(".size-badge[data-size-pid]")) {
    if (el.dataset.sizePid === projectId) {
      paintWorkspaceSizeBadge(el, state.checkoutSizes.get(projectId), "Main checkout");
    }
  }
}

// After a list that changed only sizes: the rows stand, their badges are repainted in place.
function paintProjectWorkspaceSizes(pid) {
  const projectId = String(pid);
  paintProjectCheckoutSize(projectId);
  for (const el of document.querySelectorAll(".size-badge[data-tid]")) {
    const entry = state.worktreeSizes.get(el.dataset.tid);
    if (entry && entry.pid === projectId) paintWorkspaceSizeBadge(el, entry.size, "Worktree");
  }
}

// The size of the workspace the open thread works in, and which workspace that is: its own
// worktree; else the worktree of the listed thread it shares a root with (a sub-agent working in
// its owner's); else the project's checkout. `currentThreadWorkspaceRoot()` is not used: its
// fallback to the project's `dir` is not the server's `workspace_root ?? dir`. Null on a draft, for
// a thread the list does not know yet, and when the list carries no sizes.
function openThreadWorkspaceSize() {
  const pid = state.projectId ? String(state.projectId) : "";
  const tid = state.threadId ? String(state.threadId) : "";
  if (!pid || !tid || isDraftThread() || !state.checkoutSizes.has(pid)) return null;
  const own = state.worktreeSizes.get(tid);
  if (own) return { size:own.size, context:"This thread's worktree", label:"Worktree" };
  const meta = knownThreadForId(pid, tid);
  if (!meta) return null;
  const root = meta.workspace_root;
  if (root) {
    for (const thread of knownProjectThreads(pid)) {
      const entry = state.worktreeSizes.get(String(thread.id));
      if (!entry || thread.workspace_root !== root) continue;
      const owner = String(thread.title || "").trim() || String(thread.id).slice(0, 8);
      return { size:entry.size, context:`Worktree of ${owner}`, label:"Worktree" };
    }
  }
  return { size:state.checkoutSizes.get(pid), context:CHECKOUT_SIZE_CONTEXT, label:"Main checkout" };
}

function renderDiskButton() {
  const wrap = $("diskWrap");
  if (!wrap) return;
  const found = openThreadWorkspaceSize();
  wrap.hidden = !found;
  if (!found) {
    $("diskMenu").hidden = true;
    return;
  }
  const view = workspaceSizeView(found.size, found.label);
  const btn = $("diskBtn");
  btn.className = `badge disk-btn size-${view.level}`;
  btn.title = view.tooltip;
  btn.setAttribute("aria-label", `Workspace size: ${view.tooltip.split("\n")[0]}`);
  $("diskSize").textContent = view.text;
  if (!$("diskMenu").hidden) renderDiskMenu();
}

function diskRemeasureState(found) {
  const pending = state.diskRemeasure;
  if (!pending || pending.tid !== String(state.threadId || "")) return null;
  // A requested walk always publishes, with a new `attempted_at` (spec SZ7).
  if (pending.requested && pending.attemptedAt !== found.size.attempted_at) {
    state.diskRemeasure = null;
    return null;
  }
  return pending;
}

function renderDiskMenu() {
  const menu = $("diskMenu");
  const found = openThreadWorkspaceSize();
  if (!found) { menu.hidden = true; return; }
  const size = found.size;
  const pending = diskRemeasureState(found);
  const notMeasuredYet = size.bytes === null && !size.error;
  // Rebuilt only when something shown changed, so a refresh does not take focus off the button.
  const key = JSON.stringify([found, pending && pending.requested, !!pending]);
  if (menu.dataset.key === key && menu.firstChild) return;
  menu.dataset.key = key;
  const view = workspaceSizeView(size, found.label);
  let summary;
  if (size.bytes === null) {
    summary = size.error ? "Not measured: the first attempt failed." : "Not measured yet.";
  } else {
    summary = `${workspaceSizeLongText(size.bytes)} · measured ${workspaceSizeClock(size.measured_at)}`;
  }
  const notes = [];
  if (size.partial) {
    const n = size.unreadable_dirs;
    notes.push(`At least this much: ${n} unreadable director${n === 1 ? "y was" : "ies were"} skipped.`);
  }
  if (size.error) {
    notes.push(`The attempt at ${workspaceSizeClock(size.attempted_at)} failed: ${size.error}` +
      (size.bytes === null ? "" : ` The size is from ${workspaceSizeClock(size.measured_at)}.`));
  }
  const dirs = size.large_dirs.map(dir => {
    const depth = dir.path.split("/").length - 1;
    return `<div class="disk-dir" style="padding-left:${Math.min(depth, 8) * 12}px" title="${escapeAttr(dir.path)}">
      <span class="disk-dir-path mono">${escapeHtml(dir.path)}</span>
      <span class="disk-dir-size mono">${escapeHtml(workspaceSizeText(dir.bytes))}</span>
    </div>`;
  }).join("");
  const buttonText = pending && pending.requested ? "Re-measure requested" : "Re-measure";
  const buttonTitle = notMeasuredYet
    ? "The first measurement is already on its way."
    : "Measure this workspace again now";
  menu.innerHTML = `
    <div class="disk-head">
      <strong>Workspace size</strong>
      <button id="diskClose" type="button">Close</button>
    </div>
    <div class="disk-context">${escapeHtml(found.context)}</div>
    <div class="disk-summary size-${view.level}">${escapeHtml(summary)}</div>
    ${size.path ? `<div class="disk-path mono">${escapeHtml(size.path)}</div>` : ""}
    ${notes.map(note => `<div class="disk-note">${escapeHtml(note)}</div>`).join("")}
    ${size.bytes === null ? "" : `<div class="disk-section">
      <div class="disk-section-title">Large directories</div>
      ${dirs || `<div class="muted">None large enough to list.</div>`}
    </div>`}
    <div class="disk-actions">
      <button id="diskRemeasure" type="button" title="${escapeAttr(buttonTitle)}"
        ${notMeasuredYet || pending ? "disabled" : ""}>${escapeHtml(buttonText)}</button>
    </div>`;
  $("diskClose").onclick = () => { $("diskMenu").hidden = true; };
  $("diskRemeasure").onclick = requestDiskRemeasure;
}

async function requestDiskRemeasure() {
  const pid = state.projectId ? String(state.projectId) : "";
  const tid = state.threadId ? String(state.threadId) : "";
  const found = openThreadWorkspaceSize();
  if (!pid || !tid || !found) return;
  // The baseline is taken before the request: the walk it asks for may publish before the answer
  // is processed, and a later baseline would then wait for a walk that already came.
  const pending = { tid, attemptedAt:found.size.attempted_at, requested:false };
  state.diskRemeasure = pending;
  renderDiskMenu();
  try {
    await api("POST",
      `/api/projects/${encodeURIComponent(pid)}/threads/${encodeURIComponent(tid)}/workspace-size/refresh`);
    if (state.diskRemeasure !== pending) return;
    pending.requested = true;
  } catch (e) {
    // Reported even when the popover has moved on: the click still failed.
    notice("Re-measure failed: " + apiFailureMessage(e), "error");
    if (state.diskRemeasure !== pending) return;
    state.diskRemeasure = null;
  }
  if (!$("diskMenu").hidden) renderDiskMenu();
}

function toggleDiskMenu() {
  const menu = $("diskMenu");
  menu.hidden = !menu.hidden;
  if (!menu.hidden) {
    $("tasksMenu").hidden = true;
    $("subagentsMenu").hidden = true;
    $("mcpMenu").hidden = true;
    $("usageMenu").hidden = true;
    // "Re-measure requested" lasts until the walk publishes or the popover closes.
    state.diskRemeasure = null;
    delete menu.dataset.key;
    renderDiskMenu();
  }
}

function threadRow(pid, t) {
  const deletion = state.threadDeletions.get(String(t.id));
  if (deletion) return deletingThreadRow(pid, t, deletion);
  const row = document.createElement("div"); row.className="thread-row";
  const title = t.title || t.id.slice(0,8);
  const el = document.createElement("div"); el.className="thread mono";
  applyThreadTitleToElement(el, pid, t.id, title);
  if (t.harness && state.knownHarnesses.size > 1) el.title = `${title} · harness ${t.harness}`;
  markSidebarRowActive(el, !!state.threadId && String(t.id) === String(state.threadId));

  const menuBtn = document.createElement("button");
  menuBtn.type = "button"; menuBtn.className = "thread-menu-btn";
  menuBtn.textContent = "..."; menuBtn.title = "Thread actions";
  menuBtn.setAttribute("aria-label", "Thread actions");
  // The worktree's size, a sibling of the title element: renames rebuild that element's contents.
  const worktreeSize = state.worktreeSizes.get(String(t.id));
  let sizeBadge = null;
  if (worktreeSize) {
    sizeBadge = document.createElement("span");
    sizeBadge.dataset.tid = t.id;
    paintWorkspaceSizeBadge(sizeBadge, worktreeSize.size, "Worktree");
  }

  const menu = document.createElement("div"); menu.className = "thread-menu"; menu.hidden = true;
  const rename = document.createElement("button");
  rename.type = "button"; rename.textContent = "Rename";
  rename.onclick = async (e) => {
    e.stopPropagation();
    closeThreadMenus();
    beginRenameThread(el, pid, t.id);
  };
  const archive = document.createElement("button");
  archive.type = "button"; archive.textContent = t.archived ? "Unarchive" : "Archive";
  archive.onclick = async (e) => {
    e.stopPropagation();
    closeThreadMenus();
    await setThreadArchived(pid, t.id, !t.archived);
  };
  const del = document.createElement("button");
  del.type = "button"; del.textContent = "Delete"; del.className = "danger";
  del.onclick = async (e) => {
    e.stopPropagation();
    closeThreadMenus();
    await deleteThread(pid, t.id, currentThreadTitle(el));
  };
  menu.append(rename, archive, del);

  menuBtn.onclick = (e) => {
    e.stopPropagation();
    const wasHidden = menu.hidden;
    closeThreadMenus();
    menu.hidden = !wasHidden;
  };
  if (sizeBadge) row.append(el, sizeBadge, menuBtn, menu);
  else row.append(el, menuBtn, menu);
  return row;
}

/* ---- Background thread deletion ----
   Deleting a thread cascades to every sub-agent under it, and that can be more than a thousand
   threads. The server answers the DELETE as soon as its preflight passes and runs the cascade
   itself, so the row stays in the sidebar with a determinate bar until it is gone, and the user
   is free to work elsewhere meanwhile. The bar is driven by `thread_deletion_progress` messages
   (latest wins) and by the `deletion` field the thread list carries for a tab that missed them. */

// `fromList` marks a thread-list snapshot, which may predate the latest progress message: it
// never moves a running bar backwards, and when it reports nothing new it does not count as
// having heard from the server either, so the watchdog's "still working" label is not reset by
// its own resync.
function rememberThreadDeletion(pid, progress, fromList) {
  if (!progress || !progress.thread_id) return null;
  const tid = String(progress.thread_id);
  const current = state.threadDeletions.get(tid);
  const entry = {
    pid:String(pid),
    state:String(progress.state || "running"),
    deleted:Number(progress.deleted) || 0,
    total:Number(progress.total) || 0,
    error:progress.error ? String(progress.error) : "",
    heardAt:Date.now(),
    stale:false
  };
  if (fromList && current && current.state === "running" && entry.state === "running") {
    if (entry.deleted < current.deleted) return current;
    if (entry.deleted === current.deleted) {
      entry.heardAt = current.heardAt;
      entry.stale = current.stale;
    }
  }
  state.threadDeletions.set(tid, entry);
  if (entry.state === "running") ensureThreadDeletionPoll();
  return entry;
}

function ensureThreadDeletionPoll() {
  if (threadDeletionPollTimer) return;
  threadDeletionPollTimer = setInterval(threadDeletionPollTick, THREAD_DELETION_POLL_INTERVAL_MS);
}

function wsIsOpen() {
  return !!state.ws && state.ws.readyState === WebSocket.OPEN;
}

// Polls only what the socket would otherwise deliver, and stops itself once nothing is running.
// A 404 means the record is gone with the thread, which is the `done` the socket would have sent.
async function threadDeletionPollTick() {
  const running = Array.from(state.threadDeletions.entries())
    .filter(([, entry]) => entry.state === "running");
  if (!running.length) {
    clearInterval(threadDeletionPollTimer);
    threadDeletionPollTimer = null;
    return;
  }
  if (wsIsOpen()) return;
  for (const [tid, entry] of running) {
    if (entry.polling) continue;
    entry.polling = true;
    try {
      const progress = await api("GET", `/api/projects/${entry.pid}/threads/${tid}/deletion`);
      handleThreadDeletionProgress(Object.assign({ project_id:entry.pid }, progress));
    } catch (err) {
      if (err && err.status === 404) {
        handleThreadDeletionProgress({
          project_id:entry.pid, thread_id:tid, state:"done",
          deleted:entry.total, total:entry.total
        });
      } else {
        console.warn("Could not poll thread deletion progress", { thread_id:tid, error:err });
      }
    } finally {
      const current = state.threadDeletions.get(tid);
      if (current) current.polling = false;
    }
  }
}

// The thread list is authoritative: a row without a record means the server has none (the
// deletion finished, was dismissed, or predates a restart), and a thread missing from the list is
// gone along with any record of deleting it.
function rememberProjectThreadDeletions(pid, summaries) {
  const projectId = String(pid);
  const listed = new Set();
  for (const summary of summaries) {
    if (!summary || !summary.id) continue;
    listed.add(summary.id);
    if (summary.deletion) {
      rememberThreadDeletion(
        projectId, Object.assign({}, summary.deletion, { thread_id:summary.id }), /*fromList*/ true
      );
    } else {
      state.threadDeletions.delete(summary.id);
    }
  }
  for (const [tid, entry] of state.threadDeletions) {
    if (entry.pid === projectId && !listed.has(tid)) state.threadDeletions.delete(tid);
  }
}

// The project's deletion records as its rows show them (when a record was last heard from shows
// nowhere), so a list that changed nothing but sizes can tell it changed none of them either.
function projectThreadDeletionsKey(projectId) {
  const entries = [];
  for (const [tid, entry] of state.threadDeletions) {
    if (entry.pid !== projectId) continue;
    entries.push([tid, entry.state, entry.deleted, entry.total, entry.error, entry.stale]);
  }
  entries.sort((a, b) => (a[0] < b[0] ? -1 : a[0] > b[0] ? 1 : 0));
  return JSON.stringify(entries);
}

function expireThreadDeletionTombstones() {
  const cutoff = Date.now() - THREAD_DELETION_DONE_TTL_MS;
  for (const [tid, doneAt] of state.threadDeletionsDone) {
    if (doneAt < cutoff) state.threadDeletionsDone.delete(tid);
  }
}

function threadDeletionText(deletion) {
  if (deletion.state === "running") {
    return deletion.stale
      ? `Deleting ${deletion.deleted} of ${deletion.total}… still working, waiting for the server`
      : `Deleting ${deletion.deleted} of ${deletion.total}…`;
  }
  if (deletion.state === "cancelled") {
    return `Deletion cancelled after ${deletion.deleted} of ${deletion.total}.`;
  }
  return `Deletion failed after ${deletion.deleted} of ${deletion.total}: ${deletion.error}`;
}

// Progress arrives once per deleted thread. Rebuilding the whole sidebar for each would cost a
// thousand-row project a thousand repaints, so a running row is updated in place; only a change
// of state, or a row that is not there, falls back to a full render.
function applyThreadDeletionToRow(row, deletion) {
  const fill = row.querySelector(".thread-deletion-fill");
  const text = row.querySelector(".thread-deletion-text");
  const progress = row.querySelector(".thread-deletion");
  if (!fill || !text || !progress) return false;
  const pct = deletion.total > 0 ? Math.round(100 * deletion.deleted / deletion.total) : 0;
  fill.style.width = `${Math.max(0, Math.min(100, pct))}%`;
  text.textContent = threadDeletionText(deletion);
  progress.setAttribute("aria-valuemax", String(deletion.total));
  progress.setAttribute("aria-valuenow", String(deletion.deleted));
  progress.setAttribute("aria-label", text.textContent);
  return true;
}

function renderThreadDeletion(pid, tid, deletion) {
  const row = threadRowForId(tid)?.closest(".thread-row");
  if (row && row.dataset.deletionState === deletion.state &&
      applyThreadDeletionToRow(row, deletion)) return;
  renderProjectThreads(pid);
}

function handleThreadDeletionProgress(msg) {
  const pid = String(msg.project_id || "");
  const tid = String(msg.thread_id || "");
  if (!pid || !tid) return;
  const entry = rememberThreadDeletion(pid, msg);
  if (entry.state === "done") {
    // The thread is gone; the catalog refresh that follows removes the row for good, and this
    // tab started the deletion or watched it, so the removal is not news.
    state.threadDeletions.delete(tid);
    expireThreadDeletionTombstones();
    state.threadDeletionsDone.set(tid, Date.now());
    projectThreadRefresh(pid).locallyDeletingThreadIds.add(tid);
    void loadThreads(pid);
    return;
  }
  if (entry.state === "failed" || entry.state === "cancelled") {
    // The survivors are not being deleted by this tab any more. Their markers would otherwise
    // make a later removal from another session look local and go unannounced. One deletion
    // runs per project at a time, so clearing the project's set cannot touch another cascade.
    projectThreadRefresh(pid).locallyDeletingThreadIds.clear();
    const meta = knownThreadForId(pid, tid);
    const title = meta && meta.title ? meta.title : tid.slice(0,8);
    notice(
      entry.state === "failed"
        ? `Deleting "${title}" failed after ${entry.deleted} of ${entry.total}: ${entry.error}`
        : `Deleting "${title}" was cancelled after ${entry.deleted} of ${entry.total}.`,
      entry.state === "failed" ? "error" : "warning"
    );
    void loadThreads(pid);
  }
  renderThreadDeletion(pid, tid, entry);
}

// Silence from the server is resynced, never judged: each step of the cascade is bounded on the
// server, so a bar that stopped moving means this tab missed a message, and the list says where
// things really stand.
function threadDeletionWatchdogTick() {
  const now = Date.now();
  const resync = new Set();
  for (const [tid, entry] of state.threadDeletions) {
    if (entry.state !== "running") continue;
    if (now - entry.heardAt < THREAD_DELETION_STALE_MS) continue;
    if (!entry.stale) {
      entry.stale = true;
      renderProjectThreads(entry.pid);
    }
    console.warn("Thread deletion has reported no progress; resyncing the thread list", {
      project_id:entry.pid, thread_id:tid, deleted:entry.deleted, total:entry.total
    });
    resync.add(entry.pid);
  }
  for (const pid of resync) void loadThreads(pid);
}

function deletingThreadRow(pid, t, deletion) {
  const row = document.createElement("div");
  row.className = "thread-row deleting" + (deletion.state === "running" ? "" : " deletion-stopped");
  row.dataset.deletionState = deletion.state;
  const title = t.title || t.id.slice(0,8);
  const el = document.createElement("div"); el.className = "thread mono";
  el.dataset.pid = pid; el.dataset.tid = t.id; el.dataset.title = title; el.title = title;
  el.setAttribute("aria-disabled", "true");
  const status = document.createElement("span");
  status.className = "thread-status"; status.setAttribute("aria-hidden", "true");
  const label = document.createElement("span");
  label.className = "thread-title"; label.textContent = title;
  el.append(status, label);

  const progress = document.createElement("div");
  progress.className = "thread-deletion";
  progress.setAttribute("role", "progressbar");
  progress.setAttribute("aria-valuemin", "0");
  progress.setAttribute("aria-valuemax", String(deletion.total));
  progress.setAttribute("aria-valuenow", String(deletion.deleted));
  const bar = document.createElement("div"); bar.className = "thread-deletion-bar";
  const fill = document.createElement("div"); fill.className = "thread-deletion-fill";
  const pct = deletion.total > 0 ? Math.round(100 * deletion.deleted / deletion.total) : 0;
  fill.style.width = `${Math.max(0, Math.min(100, pct))}%`;
  bar.append(fill);
  const text = document.createElement("div"); text.className = "thread-deletion-text";
  text.textContent = threadDeletionText(deletion);
  progress.setAttribute("aria-label", text.textContent);
  progress.append(bar, text);

  if (deletion.state === "running") {
    const cancel = document.createElement("button");
    cancel.type = "button"; cancel.className = "thread-deletion-cancel";
    cancel.textContent = "Cancel"; cancel.title = "Stop deleting after the current thread";
    cancel.onclick = async (e) => {
      e.stopPropagation();
      cancel.disabled = true;
      try {
        await api("POST", `/api/projects/${pid}/threads/${t.id}/deletion/cancel`);
      } catch (err) {
        cancel.disabled = false;
        notice("Could not cancel the deletion: " + apiFailureMessage(err), "error");
      }
    };
    row.append(el, cancel, progress);
    return row;
  }

  const menuBtn = document.createElement("button");
  menuBtn.type = "button"; menuBtn.className = "thread-menu-btn";
  menuBtn.textContent = "..."; menuBtn.title = "Thread actions";
  menuBtn.setAttribute("aria-label", "Thread actions");
  const menu = document.createElement("div"); menu.className = "thread-menu"; menu.hidden = true;
  const retry = document.createElement("button");
  retry.type = "button"; retry.textContent = "Retry delete"; retry.className = "danger";
  retry.onclick = async (e) => {
    e.stopPropagation();
    closeThreadMenus();
    await deleteThread(pid, t.id, title);
  };
  const dismiss = document.createElement("button");
  dismiss.type = "button"; dismiss.textContent = "Keep thread";
  dismiss.title = "Forget the failed deletion and keep what is left of the thread";
  dismiss.onclick = async (e) => {
    e.stopPropagation();
    closeThreadMenus();
    try {
      await api("DELETE", `/api/projects/${pid}/threads/${t.id}/deletion`);
    } catch (err) {
      // 404: the record is already gone, which is what was asked for.
      if (!(err && err.status === 404)) {
        notice("Could not dismiss the failed deletion: " + apiFailureMessage(err), "error");
        return;
      }
    }
    state.threadDeletions.delete(String(t.id));
    renderProjectThreads(pid);
  };
  menu.append(retry, dismiss);
  menuBtn.onclick = (e) => {
    e.stopPropagation();
    const wasHidden = menu.hidden;
    closeThreadMenus();
    menu.hidden = !wasHidden;
  };
  row.append(el, menuBtn, menu, progress);
  return row;
}

function applyThreadTitleToElement(el, pid, tid, title) {
  el.innerHTML = "";
  const status = document.createElement("span");
  status.className = "thread-status";
  status.setAttribute("aria-hidden", "true");
  const label = document.createElement("span");
  label.className = "thread-title";
  label.textContent = title;
  el.append(status, label);
  el.title = title;
  el.dataset.title = title;
  el.dataset.pid = pid;
  el.dataset.tid = tid;
  el.onclick = () => openThread(pid, tid, title);
  renderThreadActivityIndicator(tid);
}

function currentThreadTitle(el) {
  const title = (el.dataset && el.dataset.title ? el.dataset.title : el.textContent || "").trim();
  return title || (el.dataset.tid || "").slice(0,8);
}

function threadRowForId(tid) {
  if (!tid) return null;
  return document.querySelector(`.thread[data-tid="${tid}"]`);
}

// Resolve a thread's project, display title, and ownership. The sidebar row is the fast path, but
// managed sub-agent threads are deliberately never rendered there, so fall back to the authoritative
// per-project thread lists. Without that fallback anything keyed off a thread id — approval
// notification naming, click-to-focus, the ancestor activity badge — silently no-ops for a
// sub-agent, which is exactly the thread the user most needs to be told about.
function threadMetaForId(tid) {
  if (!tid) return null;
  const known = knownThreadMeta(tid);
  const el = threadRowForId(tid);
  if (!el) return known;
  return {
    pid: el.dataset.pid || (known && known.pid) || "",
    tid: el.dataset.tid || String(tid),
    title: currentThreadTitle(el),
    kind: (known && known.kind) || "primary",
    parent_thread_id: (known && known.parent_thread_id) || null
  };
}

// Look a thread up across every cached project list. Managed sub-agents are present here even though
// `loadThreads` filters them out of the sidebar.
function knownThreadMeta(tid) {
  const key = String(tid || "");
  if (!key) return null;
  const entry = state.threadIndex.get(key);
  if (!entry) return null;
  const thread = entry.thread;
  return {
    pid: entry.pid,
    tid: key,
    title: threadDisplayTitle(thread),
    kind: thread.kind || "primary",
    parent_thread_id: thread.parent_thread_id ? String(thread.parent_thread_id) : null
  };
}

function threadDisplayTitle(thread) {
  if (!thread) return "";
  if (thread.kind === "subagent") return subagentDisplayName(thread);
  const title = String(thread.title || "").trim();
  return title || String(thread.id || "").slice(0,8);
}

// True when `tid` sits anywhere under `ancestorId` in the ownership tree. Bounded by a seen-set so
// corrupted parent metadata (a cycle) cannot spin.
function threadDescendsFrom(tid, ancestorId) {
  const target = String(ancestorId || "");
  if (!target) return false;
  const seen = new Set([String(tid || "")]);
  let meta = knownThreadMeta(tid);
  while (meta && meta.parent_thread_id) {
    const parentId = meta.parent_thread_id;
    if (parentId === target) return true;
    if (seen.has(parentId)) return false;
    seen.add(parentId);
    meta = knownThreadMeta(parentId);
  }
  return false;
}

// The sidebar row that must display `tid`'s activity. A managed sub-agent has no row of its own, so
// its activity is hoisted to the nearest ancestor that does — otherwise a child blocked on an
// approval produces no visible signal anywhere in the sidebar.
function activityHostThreadId(tid) {
  const key = String(tid || "");
  if (!key) return null;
  if (threadRowForId(key)) return key;
  const seen = new Set([key]);
  let meta = knownThreadMeta(key);
  while (meta && meta.parent_thread_id) {
    const parentId = meta.parent_thread_id;
    if (seen.has(parentId)) return null;
    seen.add(parentId);
    if (threadRowForId(parentId)) return parentId;
    meta = knownThreadMeta(parentId);
  }
  return null;
}

// The server materializes a sub-agent thread on its own, so activity can arrive for a thread the
// browser has never listed. Refresh the cached lists once per burst so naming, ancestor badges, and
// the sub-agents menu can resolve it; without this the first approval from a brand-new child is
// still anonymous.
let staleThreadListRefreshTimer = null;
// Attempts already spent per unresolved thread id. Some ids never resolve — trailing activity from
// a deleted thread, or one the server does not list — and an ungated retry would re-fetch every
// project list on every event for the rest of that turn. A few attempts still cover the case this
// exists for: a child whose activity beats its own persistence by a moment.
const staleThreadRefreshAttempts = new Map();

function noteUnresolvedThread(tid) {
  const key = String(tid || "");
  if (!key) return;
  const attempts = staleThreadRefreshAttempts.get(key) || 0;
  if (attempts >= STALE_THREAD_LIST_REFRESH_MAX_ATTEMPTS) return;
  staleThreadRefreshAttempts.set(key, attempts + 1);
  scheduleStaleThreadListRefresh();
}

function scheduleStaleThreadListRefresh() {
  if (staleThreadListRefreshTimer) return;
  staleThreadListRefreshTimer = setTimeout(() => {
    staleThreadListRefreshTimer = null;
    refreshKnownThreadLists();
  }, STALE_THREAD_LIST_REFRESH_MS);
}

async function refreshKnownThreadLists() {
  const ids = Array.from(state.projectThreads.keys());
  const rebuildsBefore = state.threadListRebuilds;
  await Promise.all(ids.map(pid => loadThreads(pid)));
  // Ids this refresh resolved get their budget back, so a thread that later disappears and returns
  // is not permanently barred from triggering one.
  for (const tid of Array.from(staleThreadRefreshAttempts.keys())) {
    if (knownThreadMeta(tid)) staleThreadRefreshAttempts.delete(tid);
  }
  // Lists that changed only sizes kept their rows, so their indicators and the Agents popover
  // stand; repainting the popover would reset it while it is open.
  if (state.threadListRebuilds === rebuildsBefore) return;
  renderAllThreadActivityIndicators();
  renderSubagentsButton();
}

function knownThreadForId(pid, tid) {
  const key = String(tid || "");
  if (!key) return null;
  return knownProjectThreads(pid).find(thread => String(thread.id) === key) || null;
}

function activeParentThread() {
  if (!state.projectId || !state.threadId) return null;
  const current = knownThreadForId(state.projectId, state.threadId);
  const parentId = current && current.parent_thread_id ? String(current.parent_thread_id) : "";
  if (!parentId) return null;
  const parent = knownThreadForId(state.projectId, parentId);
  return {
    id:parentId,
    title:(parent && parent.title) || "Parent thread"
  };
}

/* The viewer's "← Thread" sits in the thread header where a sub-agent thread's "← Parent" does, so
   there is one back button in one place: while the viewer is open it leads back to the thread, and
   once there, "← Parent" takes its place again. */
function setViewerOpen(open) {
  $("codeOverlay").classList.toggle("open", open);
  setViewerTitleExpanded(false);
  $("codeClose").hidden = !open;
  renderParentThreadButton();
  // Opened from a transcript link, focus would be left on an element the viewer now hides; move it
  // into the viewer so the keyboard (Tab, arrow-key scrolling) carries on from there.
  const active = document.activeElement;
  if (open && (!active || active === document.body || $("transcript").contains(active))) {
    $("codeView").focus({ preventScroll:true });
  }
}

function renderParentThreadButton() {
  const btn = $("parentThreadBtn");
  if (!btn) return;
  const parent = activeParentThread();
  btn.hidden = !parent || $("codeOverlay").classList.contains("open");
  btn.disabled = !parent;
  btn.dataset.parentThreadId = parent ? parent.id : "";
  const label = parent ? `Back to parent thread: ${parent.title}` : "Back to parent thread";
  btn.title = label;
  btn.setAttribute("aria-label", label);
}

async function openParentThread() {
  const parent = activeParentThread();
  if (!parent) return;
  const btn = $("parentThreadBtn");
  btn.disabled = true;
  try {
    await openThread(state.projectId, parent.id, parent.title);
  } finally {
    renderParentThreadButton();
  }
}

$("parentThreadBtn").onclick = openParentThread;

function clearThreadActivity(tid) {
  if (!tid) return;
  const activity = state.threadActivity.get(String(tid));
  if (activity) {
    activity.unread = false;
    state.threadActivity.set(String(tid), activity);
  }
  renderThreadActivityIndicator(tid);
  renderSubagentsButton();
}

// A thread is *waiting on the user* when it cannot proceed until the user answers something. Codex
// splits that into approvals and server requests — and already blurs the line itself, since MCP tool
// approvals arrive as `requestUserInput` and get promoted to approval cards — but to the person
// looking at the sidebar they are one state: you are being asked for something.
function activityWaitsOnUser(activity) {
  if (!activity) return false;
  return activity.kind === "approval_requested" || activity.kind === "server_request_received";
}

// The id of whatever the thread is waiting for, whichever kind it is.
function waitingRequestId(activity) {
  if (!activity) return null;
  return activity.approval_id || activity.server_request_id || null;
}

// Urgency order used when one row has to represent both its own state and its hidden sub-agents'.
// A blocked child must never be masked by a merely-running parent, so waiting-on-the-user outranks
// error outranks running.
function threadActivityRank(activity) {
  if (!activity) return -1;
  if (activityWaitsOnUser(activity)) return 3;
  if (activity.kind === "error") return 2;
  return activity.active_turn ? 1 : 0;
}

// The activity a sidebar row must display: its own, or the most urgent one belonging to a hidden
// managed sub-agent that resolves to this row. `origin` names the descendant when the winning state
// came from one, so the row can say which sub-agent it is reporting.
// Resolve every activity entry's host row once. Each resolution walks an ownership chain, so a full
// repaint that re-resolves them per row costs rows × activities × depth; sharing this makes the
// chain walking once-per-activity for the whole repaint.
function activityHostIndex() {
  const hosts = new Map();
  for (const tid of state.threadActivity.keys()) hosts.set(tid, activityHostThreadId(tid));
  return hosts;
}

function effectiveThreadActivity(tid, hosts) {
  const key = String(tid);
  let activity = state.threadActivity.get(key) || null;
  let origin = null;
  for (const [otherId, other] of state.threadActivity) {
    if (otherId === key) continue;
    if (threadActivityRank(other) <= threadActivityRank(activity)) continue;
    const host = hosts ? hosts.get(otherId) : activityHostThreadId(otherId);
    if (host !== key) continue;
    activity = other;
    origin = otherId;
  }
  return { activity, origin };
}

function threadActivityTooltip(activity, origin) {
  const summary = (activity && activity.summary) || "Thread activity";
  if (!origin) return summary;
  const meta = threadMetaForId(origin);
  const name = (meta && meta.title) || String(origin).slice(0,8);
  return `${name}: ${summary}`;
}

function renderThreadActivityIndicator(tid, hosts) {
  const el = threadRowForId(tid);
  if (!el) {
    // A managed sub-agent has no row. Repaint the ancestor that stands in for it instead; that call
    // takes the branch below, so this cannot recurse further.
    const host = (hosts && hosts.get(String(tid))) || activityHostThreadId(tid);
    if (host && host !== String(tid)) renderThreadActivityIndicator(host, hosts);
    return;
  }
  const status = el.querySelector(".thread-status");
  if (!status) return;
  const { activity, origin } = effectiveThreadActivity(tid, hosts);
  const visible = !!activity && (activity.unread || activity.active_turn || activity.approval_id || activity.kind === "error");
  el.classList.toggle("has-activity", visible);
  el.classList.toggle("activity-waiting", visible && activityWaitsOnUser(activity));
  el.classList.toggle("activity-error", visible && activity && activity.kind === "error");
  el.classList.toggle("activity-running", visible && activity && activity.active_turn && !activityWaitsOnUser(activity));
  el.classList.toggle("activity-subagent", visible && !!origin);
  if (!visible) {
    status.textContent = "";
    status.title = "";
    return;
  }
  if (activityWaitsOnUser(activity)) status.textContent = "!";
  else if (activity.kind === "error") status.textContent = "x";
  else if (activity.active_turn) status.textContent = "o";
  else status.textContent = "*";
  status.title = threadActivityTooltip(activity, origin);
}

function renderAllThreadActivityIndicators() {
  const hosts = activityHostIndex();
  document.querySelectorAll(".thread").forEach(el => renderThreadActivityIndicator(el.dataset.tid, hosts));
}

// Mark a sidebar row as the selected one (or not). `aria-current` mirrors the visual state for
// assistive tech and gives the CSS a stable hook.
function markSidebarRowActive(el, active) {
  if (!el) return;
  el.classList.toggle("active", active);
  if (active) el.setAttribute("aria-current", "true");
  else el.removeAttribute("aria-current");
}

// Derive the sidebar selection from thread/draft state rather than tracking it imperatively.
// Rows are rebuilt whenever the list reloads, so any highlight set by hand goes stale on the next
// re-render; recomputing from the single source of truth keeps persisted threads and draft project
// rows mutually exclusive.
function syncActiveThreadHighlight() {
  const tid = state.threadId ? String(state.threadId) : null;
  const draftPid = isDraftThread() && state.projectId ? String(state.projectId) : null;
  document.querySelectorAll(".thread").forEach(el =>
    markSidebarRowActive(el, tid !== null && String(el.dataset.tid) === tid));
  document.querySelectorAll(".project-name").forEach(el => {
    const project = el.closest(".proj");
    markSidebarRowActive(el, draftPid !== null && project && String(project.dataset.pid) === draftPid);
  });
  document.querySelectorAll(".archived-section").forEach(syncArchivedSection);
}

function normalizeThreadTitleInput(value) {
  return (value || "").trim().replace(/\s+/g, " ");
}

function beginRenameThread(el, pid, tid) {
  const currentTitle = currentThreadTitle(el);
  const input = document.createElement("input");
  input.type = "text";
  input.className = "thread-title-input mono";
  input.value = currentTitle;
  input.maxLength = THREAD_TITLE_MAX;
  input.dataset.tid = tid;
  input.setAttribute("aria-label", "Thread name");

  let finished = false;
  const restore = (title) => {
    applyThreadTitleToElement(el, pid, tid, title);
    input.replaceWith(el);
  };
  const cancel = () => {
    if (finished) return;
    finished = true;
    restore(currentTitle);
  };
  const commit = async () => {
    if (finished) return;
    const nextTitle = normalizeThreadTitleInput(input.value);
    if (!nextTitle) {
      notice("Thread name cannot be empty.", "error");
      input.focus();
      input.select();
      return;
    }
    if (nextTitle === currentTitle) {
      finished = true;
      restore(currentTitle);
      return;
    }
    finished = true;
    input.disabled = true;
    try {
      const updated = await renameThread(pid, tid, nextTitle);
      const reconciled = applyThreadSummary(pid, updated);
      const savedTitle = reconciled && reconciled.title ? reconciled.title : currentTitle;
      restore(savedTitle);
    } catch (e) {
      finished = false;
      input.disabled = false;
      notice("Rename thread failed: " + e.message, "error");
      input.focus();
      input.select();
    }
  };

  input.onkeydown = (e) => {
    e.stopPropagation();
    if (e.key === "Enter") {
      e.preventDefault();
      commit();
    } else if (e.key === "Escape") {
      e.preventDefault();
      cancel();
    }
  };
  input.onclick = (e) => e.stopPropagation();
  input.onblur = cancel;

  el.replaceWith(input);
  input.focus();
  input.select();
}

function closeThreadMenus() {
  document.querySelectorAll(".thread-menu, .project-menu").forEach(m => m.hidden = true);
}

document.addEventListener("click", closeThreadMenus);

async function setThreadArchived(pid, tid, archived) {
  try {
    const updated = await api("POST", `/api/projects/${pid}/threads/${tid}/archive`, { archived });
    applyThreadSummary(pid, updated);
    if (state.threadId === tid && archived) clearThreadView(tid);
  } catch (e) {
    notice((archived ? "Archive" : "Unarchive") + " thread failed: " + e.message, "error");
  }
}

async function renameThread(pid, tid, title) {
  return api("PATCH", `/api/projects/${pid}/threads/${tid}/title`, { title });
}

function applyThreadSummary(pid, summary) {
  const result = reconcileThreadProjection("summary", summary);
  if (!result.accepted) {
    if (result.stale || result.conflict) void loadThreads(pid);
    return composedThreadSummary(summary && summary.id);
  }
  const projectId = String(pid);
  const threads = knownProjectThreads(projectId).slice();
  const index = threads.findIndex(t => String(t.id) === result.threadId);
  if (index < 0) {
    void loadThreads(projectId);
    return composedThreadSummary(result.threadId);
  }
  threads[index] = composedThreadSummary(result.threadId) || threads[index];
  state.projectThreads.set(projectId, threads);
  reindexProjectThreads(projectId, threads);
  renderProjectThreads(projectId);
  renderParentThreadButton();
  renderSubagentsButton();
  renderDiskButton();
  if (state.threadId && String(state.threadId) === result.threadId) {
    renderCurrentThreadMetadata();
  }
  if (result.stale || result.conflict) void loadThreads(projectId);
  return threads[index];
}

function threadDescendantIds(pid, tid) {
  const childrenByParent = new Map();
  for (const thread of knownProjectThreads(pid)) {
    const parentId = thread.parent_thread_id ? String(thread.parent_thread_id) : "";
    if (!parentId) continue;
    if (!childrenByParent.has(parentId)) childrenByParent.set(parentId, []);
    childrenByParent.get(parentId).push(String(thread.id));
  }
  const rootId = String(tid);
  const seen = new Set([rootId]);
  const descendants = [];
  const pending = [...(childrenByParent.get(rootId) || [])];
  while (pending.length) {
    const childId = pending.pop();
    if (!childId || seen.has(childId)) continue;
    seen.add(childId);
    descendants.push(childId);
    pending.push(...(childrenByParent.get(childId) || []));
  }
  return descendants;
}

async function deleteThread(pid, tid, title) {
  const running = state.threadDeletions.get(String(tid));
  if (running && running.state === "running") {
    notice("This thread is already being deleted.", "warning");
    return;
  }
  const descendants = threadDescendantIds(pid, tid);
  const cascade = descendants.length
    ? `, its ${descendants.length} linked sub-agent thread${descendants.length === 1 ? "" : "s"}, and all corresponding harness threads`
    : " and its corresponding harness thread";
  // Open the modal instead of a native confirm() so the user gets the same confirmation card
  // style as project removal. The cascade description is mirrored into the dialog content.
  openRemoveThreadModal(pid, tid, title, cascade);
}

function openRemoveThreadModal(pid, tid, title, cascade) {
  const opener = threadRowForId(tid)?.closest(".thread-row")?.querySelector(".thread-menu-btn")
    || (document.activeElement instanceof HTMLElement ? document.activeElement : null);
  closeDrawers();
  closeThreadMenus();
  state.pendingRemoveThread = {
    pid,
    tid,
    title,
    descendants: threadDescendantIds(pid, tid),
    opener,
    deleting:false,
    requestSeq:0,
  };
  setRemoveThreadDeleting(false);
  $("removeThreadErr").textContent = "";
  $("removeThreadName").textContent = title || "this thread";
  $("removeThreadCascade").textContent = cascade || "";
  $("removeThreadWorktree").hidden = true;
  $("removeThreadWorktree").textContent = "";
  $("removeThreadModal").classList.add("open");
  $("removeThreadConfirm").focus();
  loadRemoveThreadWorktreeImpact(pid, tid);
}

/* What deleting this thread would destroy, asked before the user decides rather than reported after
   they try. A thread's worktree holds uncommitted edits, and its branch may hold commits that exist
   on no other ref; either is gone for good, so the card has to name them while the question is
   still open. Failing to load it leaves the card as it was: the server refuses the deletion on its
   own if work is at risk, so a missing warning costs a round trip, not the work. */
async function loadRemoveThreadWorktreeImpact(pid, tid) {
  try {
    const res = await api("GET", `/api/projects/${pid}/threads/${tid}/deletion-impact`);
    const pending = state.pendingRemoveThread;
    if (!pending || String(pending.pid) !== String(pid) || String(pending.tid) !== String(tid)) return;
    const losses = (res && Array.isArray(res.worktrees) ? res.worktrees : [])
      .map(w => w && w.summary)
      .filter(Boolean);
    pending.worktreeAtRisk = losses.length > 0;
    const note = $("removeThreadWorktree");
    note.textContent = losses.length ? `This also destroys ${losses.join("; ")}.` : "";
    note.hidden = !losses.length;
  } catch {
    // Left silent on purpose: see above.
  }
}

function setRemoveThreadDeleting(deleting) {
  const modal = $("removeThreadModal");
  $("removeThreadConfirm").disabled = deleting;
  $("removeThreadCancel").disabled = deleting;
  modal.setAttribute("aria-busy", deleting ? "true" : "false");
}

function removeThreadFallbackFocus(pending) {
  const rowButton = pending && pending.tid
    ? threadRowForId(pending.tid)?.closest(".thread-row")?.querySelector(".thread-menu-btn")
    : null;
  return rowButton
    || (state.threadId && threadRowForId(state.threadId)?.closest(".thread-row")?.querySelector(".thread-menu-btn"))
    || $("newProj")
    || $("btnMenu");
}

function restoreRemoveThreadFocus(pending) {
  const target = pending && pending.opener && pending.opener.isConnected
    ? pending.opener
    : removeThreadFallbackFocus(pending);
  if (target && target.isConnected && typeof target.focus === "function") target.focus();
}

function closeRemoveThreadModal(options) {
  const force = options && options.force;
  const restoreFocus = !options || options.restoreFocus !== false;
  const pending = state.pendingRemoveThread;
  if (pending && pending.deleting && !force) return false;
  $("removeThreadModal").classList.remove("open");
  setRemoveThreadDeleting(false);
  state.pendingRemoveThread = null;
  if (restoreFocus) restoreRemoveThreadFocus(pending);
  return true;
}

$("removeThreadCancel").onclick = closeRemoveThreadModal;
$("removeThreadModal").addEventListener("click", (e) => {
  if (e.target === $("removeThreadModal")) closeRemoveThreadModal();
});

$("removeThreadConfirm").onclick = async () => {
  const pending = state.pendingRemoveThread;
  if (!pending || !pending.pid || !pending.tid) return;
  const { pid, tid, descendants } = pending;
  pending.deleting = true;
  pending.requestSeq = ++state.removeThreadRequestSeq;
  const requestSeq = pending.requestSeq;
  setRemoveThreadDeleting(true);
  $("removeThreadErr").textContent = "";
  // Install the local-origin marker before sending DELETE. The server's catalog invalidation can
  // reach this tab before the HTTP response does, and reconciliation must already know that the
  // resulting removal belongs to this action. Confirmed removals consume their markers; a failed
  // request clears them below, while a failed catalog refresh retains them for its retry.
  const deletedIds = new Set([String(tid), ...descendants]);
  const refresh = projectThreadRefresh(pid);
  for (const deletedId of deletedIds) refresh.locallyDeletingThreadIds.add(deletedId);
  try {
    // Forced only when the card actually warned about a worktree. Forcing every deletion would
    // make the server's guard unreachable from the UI, and a worktree that became dirty between
    // opening the card and confirming it would be discarded without anyone having said so.
    const force = pending.worktreeAtRisk ? "?force=true" : "";
    // 202: the preflight passed and the cascade now runs on the server. Everything that could be
    // refused (a live turn, work at risk in a worktree, a deletion already running) was refused
    // before this returns, so from here the row reports progress rather than the card.
    const accepted = await api("DELETE", `/api/projects/${pid}/threads/${tid}${force}`, undefined, {
      timeoutMs: THREAD_DELETE_TIMEOUT_MS,
    });
    // A one-thread cascade can report `done` over the socket before this response lands; seeding
    // a bar then would strike through a thread that is already gone until the next refetch.
    expireThreadDeletionTombstones();
    if (state.threadDeletionsDone.has(String(tid))) {
      state.threadDeletionsDone.delete(String(tid));
    } else {
      rememberThreadDeletion(pid, {
        thread_id: tid,
        state: "running",
        deleted: 0,
        total: accepted && Number(accepted.total) > 0 ? Number(accepted.total) : deletedIds.size
      });
      renderProjectThreads(pid);
    }
    // Refetch so a cascade that already finished (one thread, fast disk) is reconciled now rather
    // than on the next invalidation; the response also carries any descendants this client never
    // listed. A deletion that outlives the request keeps the row, with its bar, until it is done.
    void loadThreads(pid);
    // Read the live view only after the await: the user may have navigated to another thread or
    // another project meanwhile, and an unrelated active view must never be cleared.
    const activeThread = state.threadId ? String(state.threadId) : null;
    const sameProject = String(state.projectId || "") === String(pid);
    // Catalog reconciliation owns the active-thread removal transition. It may already have
    // opened this draft while a refresh was applying its response.
    let openedDraft = sameProject && isDraftThread();
    // The server retired the subtree before answering: the open view can no longer run a turn,
    // so leave it now rather than when its row disappears.
    if (activeThread && sameProject && deletedIds.has(activeThread)) {
      // The active thread was just deleted (or cascaded away). Rather than leave the user staring
      // at an empty view still titled with the deleted thread's name, drop into a fresh draft in
      // the same project so the composer is ready for the next conversation. `openDraftThread`
      // tears down the WebSocket, clears `state.threadId`, and resets the title to "New thread".
      // It also points `giskard.lastThread` at the draft, so a reload cannot resurrect the deleted
      // thread.
      openDraftThread(pid);
      openedDraft = true;
    }
    pending.deleting = false;
    // Skip focus restoration only when we just opened a draft: `openDraftThread` already focuses
    // the composer input, and restoring focus to the deleted thread's row button would yank it
    // away from the input the user is now expected to type into.
    closeRemoveThreadModal({ force:true, restoreFocus: !openedDraft });
  } catch (e) {
    for (const deletedId of deletedIds) refresh.locallyDeletingThreadIds.delete(deletedId);
    if (state.pendingRemoveThread === pending && pending.requestSeq === requestSeq) {
      // A 409 here is the server refusing to discard work — either the impact request had not
      // answered yet, or the worktree became dirty while the card was open. Show what it says and
      // arm the confirmation, so the second click is a decision made with the facts rather than a
      // repeat of the same refusal.
      if (e && e.status === 409) {
        pending.worktreeAtRisk = true;
        const note = $("removeThreadWorktree");
        note.textContent = apiFailureMessage(e);
        note.hidden = false;
        $("removeThreadErr").textContent = "Confirm again to delete it anyway.";
      } else {
        $("removeThreadErr").textContent = "Delete thread failed: " + apiFailureMessage(e);
      }
    }
  } finally {
    if (state.pendingRemoveThread === pending && pending.requestSeq === requestSeq) {
      pending.deleting = false;
      setRemoveThreadDeleting(false);
    }
  }
}

function clearThreadView(tid) {
  if (state.threadId !== tid) return;
  // The viewer shows this thread's files; with the thread gone (archived, deleted, its project
  // removed) there is nothing behind it. The sidebar stays usable while it is open, so this happens.
  closeCodeOverlay();
  saveComposerDraft();
  try { localStorage.removeItem("giskard.lastThread"); } catch {}
  clearWsReconnectTimer();
  clearWsProbeTimer();
  const ws = state.ws;
  state.ws = null;
  clearPendingMetadataActions();
  if (ws) {
    ws._giskardExpectedClose = true;
    try { ws.close(); } catch {}
  }
  setActiveViewIdentity(null, null);
  renderParentThreadButton();
  state.draftThread = null;
  state.firstTurnStartingThreadId = null;
  state.pendingInputs.clear();
  state.bootstrapHold = null;
  state.sequenceFloor = null;
  clearSteerTracking();
  state.threadActiveTurn = null;
  state.turnSteering = false;
  state.compactPending = false;
  state.currentModel = null;
  state.currentModelUnreported = false;
  state.threadHarness = null;
  $("effortControl").hidden = true;
  setTurnActive(false);
  state.awaitingInitialThreadState = false;
  state.awaitingThreadResync = false;
  state.awaitingIncrementalResync = false;
  state.resyncStickBottom = false;
  state.pendingLiveSnapshotReconcile = false;
  resetGitState();
  resetRenderState();
  // A view opens at its newest row; the scroll position the last one was left at says nothing
  // about it, and replacing the content need not fire a scroll event that would say so.
  transcriptFollowed = true;
  clearReasoningChoices();
  $("thrHeader").style.display="none"; $("composer").style.display="none";
  $("pickerBar").style.display="none"; closeModelPicker(); closeTurnPicker();
  $("transcript").innerHTML="";
  restoreComposerDraft();
  setWsStatus("closed", "No thread selected.");
  // The row that was open is no longer selected; a stale highlight would also hold an archived
  // section open around it.
  syncActiveThreadHighlight();
}

function clearStoredLastThreadForProject(pid) {
  try {
    const last = JSON.parse(localStorage.getItem("giskard.lastThread") || "null");
    if (last && last.pid === pid) localStorage.removeItem("giskard.lastThread");
  } catch {
    localStorage.removeItem("giskard.lastThread");
  }
}

function clearProjectView(pid) {
  clearStoredLastThreadForProject(pid);
  if (state.projectId !== pid) return;
  clearThreadView(state.threadId);
}

/* ---------- new-project modal + directory picker ---------- */
$("newProj").onclick = () => openProjectModal();

function openProjectModal() {
  closeDrawers();
  $("pmErr").textContent = "";
  state.pmHarnessError = "";
  $("projectModal").classList.add("open");
  loadProjectModalHarnesses();
  startPicker();
}

// Fill the harness select from the declared harnesses (`[harnesses.<name>]`). It is shown only
// when there is a choice to make; with one declaration the server default is the only answer. A
// failed fetch leaves it hidden so creation falls back to the server default instead of blocking.
async function loadProjectModalHarnesses() {
  const field = $("pmHarnessField"), select = $("pmHarness");
  // One sequence number per open: a response from an earlier open (closed and reopened before it
  // returned) is discarded rather than appended alongside the current one.
  const seq = ++state.pmHarnessRequestSeq;
  field.hidden = true;
  select.innerHTML = "";
  let res;
  try { res = await api("GET", "/api/harnesses"); }
  catch (e) {
    if (seq !== state.pmHarnessRequestSeq) return;
    state.pmHarnessError = "Harness list unavailable: "+apiFailureMessage(e);
    $("pmErr").textContent = state.pmHarnessError;
    return;
  }
  if (seq !== state.pmHarnessRequestSeq) return;
  const harnesses = (res && res.harnesses) || [];
  for (const h of harnesses) {
    const opt = document.createElement("option");
    opt.value = h.name;
    opt.textContent = `${h.name} (${h.kind})`;
    if (h.default) opt.selected = true;
    select.append(opt);
  }
  field.hidden = harnesses.length <= 1;
}
function closeProjectModal() { $("projectModal").classList.remove("open"); }
$("pmCancel").onclick = closeProjectModal;
$("projectModal").addEventListener("click", (e) => { if (e.target === $("projectModal")) closeProjectModal(); });
$("projectModal").addEventListener("keydown", handleProjectModalKeydown);

function basename(p) { const s = String(p).replace(/\/+$/,""); const i = s.lastIndexOf("/"); return i>=0 ? s.slice(i+1) : s; }
function parentOf(p) { const s = String(p).replace(/\/+$/,""); const i = s.lastIndexOf("/"); return i>0 ? s.slice(0,i) : "/"; }

// The server only opens folders inside `browse.roots`. The picker starts in the folder last browsed
// if it still opens, else in the only root, else in a list of the roots.
//
// Every step takes the next `pickerSeq`, and a response that finds a later one is dropped: the user
// has moved on, and showing it would put a folder they left under "Create project".
async function startPicker() {
  const seq = ++state.pickerSeq;
  renderPicker("", [], null);
  let roots;
  try { ({ roots } = await api("GET", "/api/browse/roots")); }
  catch (e) {
    if (seq === state.pickerSeq) $("pmErr").textContent = "Cannot list folders: "+apiFailureMessage(e);
    return;
  }
  if (seq !== state.pickerSeq) return;
  state.pickerRoots = roots;
  const last = localStorage.getItem("giskard.lastBrowse");
  if (last && await browsePicker(last) !== "failed") return;
  if (roots.length === 1) { await browsePicker(roots[0]); return; }
  showPickerRoots();
  if (!roots.length) $("pmErr").textContent = "No folder to browse: [browse] roots in Giskard's config lists no existing folder.";
}
function withinPickerRoots(path) {
  return state.pickerRoots.some((root) => root === "/" || path === root || path.startsWith(root + "/"));
}
function showPickerRoots() {
  state.pickerSeq++;
  renderPicker("", state.pickerRoots.map((root) => ({ name:root, path:root, is_dir:true })), null);
}

// Open a folder in the picker. Returns "opened", "failed", or "superseded" by a later step.
async function browsePicker(path) {
  const seq = ++state.pickerSeq;
  let res;
  try { res = await api("GET", `/api/browse?path=${encodeURIComponent(path)}`); }
  catch (e) {
    if (seq !== state.pickerSeq) return "superseded";
    $("pmErr").textContent = "Cannot open folder: "+apiFailureMessage(e);
    return "failed";
  }
  if (seq !== state.pickerSeq) return "superseded";
  localStorage.setItem("giskard.lastBrowse", res.path);
  const parent = parentOf(res.path);
  let up = null;
  if (res.path !== "/" && withinPickerRoots(parent)) up = () => browsePicker(parent);
  else if (state.pickerRoots.length > 1) up = showPickerRoots;
  const prefix = res.path.replace(/\/+$/,"") + "/";
  renderPicker(res.path, res.entries.map((e) => ({ ...e, path:prefix + e.name })), up);
  return "opened";
}

// Draw a folder's entries, or the list of roots when `dir` is "": that list is no folder, so
// nothing can be created in it. `up` is what ".." does, if it is shown.
function renderPicker(dir, entries, up) {
  state.pickerDir = dir;
  $("pmNewFolder").disabled = !dir;
  $("pmPath").textContent = dir || "Choose a folder";
  // Prefill the project name from the current folder's basename (still editable).
  $("pmName").value = basename(dir) || dir;
  // Keep a harness-list failure visible: it explains why the harness select is missing.
  $("pmErr").textContent = state.pmHarnessError || "";

  resetPickerTypeahead();
  clearPickerSelection();
  const list = $("pmList"); list.tabIndex = 0; list.innerHTML = "";
  if (up) {
    const row = document.createElement("div"); row.className = "direntry";
    row.dataset.nav = "up";
    row.innerHTML = `<span class="ic">↰</span><span>..</span>`;
    row.onclick = up;
    list.append(row);
  }
  for (const e of entries) {
    const row = document.createElement("div");
    row.className = "direntry" + (e.is_dir ? "" : " file");
    row.dataset.name = e.name;
    row.dataset.isDir = String(e.is_dir);
    row.innerHTML = `<span class="ic">${e.is_dir ? "📁" : "📄"}</span><span>${escapeHtml(e.name)}</span>`;
    if (e.is_dir) {
      row.dataset.path = e.path;
      row.onclick = () => browsePicker(e.path);
    } else {
      row.onclick = () => selectPickerRow(row);
    }
    list.append(row);
  }
  list.focus({ preventScroll:true });
}

function clearPickerSelection() {
  if (state.pickerSelectedRow) state.pickerSelectedRow.classList.remove("selected");
  state.pickerSelectedRow = null;
}

function selectPickerRow(row) {
  clearPickerSelection();
  state.pickerSelectedRow = row;
  row.classList.add("selected");
  row.scrollIntoView({ block:"nearest" });
}

function resetPickerTypeahead() {
  state.pickerTypeahead = "";
  if (state.pickerTypeaheadTimer) clearTimeout(state.pickerTypeaheadTimer);
  state.pickerTypeaheadTimer = null;
}

function schedulePickerTypeaheadReset() {
  if (state.pickerTypeaheadTimer) clearTimeout(state.pickerTypeaheadTimer);
  state.pickerTypeaheadTimer = setTimeout(resetPickerTypeahead, PICKER_TYPEAHEAD_RESET_MS);
}

function activeElementAcceptsText() {
  const el = document.activeElement;
  if (!el) return false;
  const tag = el.tagName;
  return tag === "INPUT" || tag === "TEXTAREA" || tag === "SELECT" || tag === "BUTTON" || el.isContentEditable;
}

function handleProjectModalKeydown(e) {
  if (!$("projectModal").classList.contains("open")) return;
  if (activeElementAcceptsText()) return;

  if (e.key === "Enter" && state.pickerSelectedRow && state.pickerSelectedRow.dataset.path) {
    e.preventDefault();
    browsePicker(state.pickerSelectedRow.dataset.path);
    return;
  }

  if (e.key.length !== 1 || e.ctrlKey || e.metaKey || e.altKey) return;
  const char = e.key.toLocaleLowerCase();
  if (char.trim() === "") return;
  e.preventDefault();
  state.pickerTypeahead += char;
  schedulePickerTypeaheadReset();

  const prefix = state.pickerTypeahead;
  const rows = Array.from($("pmList").querySelectorAll(".direntry[data-name]"));
  // A root is listed by its whole path, so its own folder name matches too.
  const match = rows.find(row => [row.dataset.name, basename(row.dataset.name)]
    .some(name => name.toLocaleLowerCase().startsWith(prefix)));
  if (match) selectPickerRow(match);
}

$("pmNewFolder").onclick = async () => {
  const name = prompt("New folder name:"); if (!name) return;
  const seq = state.pickerSeq;
  try {
    const res = await api("POST","/api/browse/mkdir",{ parent: state.pickerDir, name });
    if (seq === state.pickerSeq) await browsePicker(res.path);   // navigate into the folder we just created
  } catch (e) { $("pmErr").textContent = "Create folder failed: "+apiFailureMessage(e); }
};

$("pmCreate").onclick = async () => {
  const dir = state.pickerDir;
  const name = $("pmName").value.trim();
  if (!dir) { $("pmErr").textContent = "Pick a folder first."; return; }
  if (!name) { $("pmErr").textContent = "Enter a project name."; return; }
  try {
    // No model is chosen here: the project's harness is not running yet, so there is no catalog
    // to choose from. The draft picks one from the project's catalog once that loads (§8.3),
    // which is also the only way to get the harness's preferred model rather than a guess.
    const body = { name, dir };
    // Only a visible select is a choice the user made; otherwise the server default applies.
    if (!$("pmHarnessField").hidden && $("pmHarness").value) body.harness = $("pmHarness").value;
    const { id } = await api("POST","/api/projects",body);
    closeProjectModal();
    await loadProjects();
    // Land on the new project's draft view rather than leaving the previously
    // selected thread on screen. `newThread` opens the draft synchronously and
    // resolves the project's default model in the background (LT6–LT9), the same
    // path the per-project "+" button uses.
    newThread(id);
  } catch (e) { $("pmErr").textContent = "Create project failed: "+apiFailureMessage(e); }
};

function openRemoveProjectModal(project) {
  closeDrawers();
  state.pendingRemoveProject = project;
  $("removeProjectErr").textContent = "";
  $("removeProjectName").textContent = project.name || "this project";
  $("removeProjectDir").textContent = project.dir || "(unknown source directory)";
  $("removeProjectModal").classList.add("open");
  $("removeProjectConfirm").focus();
}

function closeRemoveProjectModal() {
  $("removeProjectModal").classList.remove("open");
  state.pendingRemoveProject = null;
}

$("removeProjectCancel").onclick = closeRemoveProjectModal;
$("removeProjectModal").addEventListener("click", (e) => {
  if (e.target === $("removeProjectModal")) closeRemoveProjectModal();
});

$("removeProjectConfirm").onclick = async () => {
  const project = state.pendingRemoveProject;
  if (!project || !project.id) return;
  const btn = $("removeProjectConfirm");
  btn.disabled = true;
  $("removeProjectErr").textContent = "";
  try {
    await api("DELETE", `/api/projects/${project.id}`);
    clearProjectView(project.id);
    closeRemoveProjectModal();
    await loadProjects();
    notice("Project removed from Giskard.");
  } catch (e) {
    $("removeProjectErr").textContent = "Remove project failed: " + e.message;
  } finally {
    btn.disabled = false;
  }
};

// Open the draft immediately; its model settles when the project's catalog arrives.
//
// Fetching anything first left the *previous* thread on screen for a network round-trip, with its
// composer visible and editable. Anything typed in that window was destroyed when
// `openDraftThread` finally ran and reset the composer, and the Send that followed found an empty
// box and returned silently — so the click read as "nothing happened" and the message was gone.
// Nothing about drawing a draft needs the model.
function newThread(pid) {
  openDraftThread(pid);
}

// Settle a draft's starting model from the project's catalog: the model the harness marks as its
// default, else the first entry.
//
// Derived from the catalog every time rather than stored on the project. A remembered default is a
// copy of a decision made against an older provider/harness configuration and goes stale silently —
// pointing at a model the config no longer declares, or missing the one that became default. There
// is nothing to keep in sync if nothing is kept.
//
// Only applies to a draft that is still the current, untouched one. A draft is interactive from the
// moment it opens, so while the catalog was in flight the user may have sent it, switched away,
// opened another — or picked a model themselves. Their choice wins: this is a starting point, not
// an override, and replacing it would run the turn on a model they did not pick.
function settleDraftModel(failure) {
  const draft = state.draftThread;
  if (!draft || draft.modelPinned) return;
  if (!failure && state.modelsProject !== modelCatalogKey(draft.projectId, null)) return;   // catalog not in yet
  // The project's default harness first: its default model, else its first. Only a project whose
  // default declaration offers nothing starts from another harness's first model.
  const group = state.models.filter(m => m.harness === state.projectHarness);
  // A model saved with the draft is the user's earlier choice, but only while the catalog still
  // offers it — and its effort only while that model still offers the effort.
  const saved = draft.savedModel;
  const restored = failure || !saved ? null : state.models.find(m =>
    (m.harness || null) === saved.harness && m.provider === saved.provider && m.model === saved.model) || null;
  const chosen = failure ? null :
    (restored || group.find(m => m.is_default) || group[0] || state.models[0] || null);
  if (!failure && !chosen) failure = "this project has no models to choose from";
  draft.modelLoading = false;
  draft.modelError = failure || null;
  if (chosen) {
    const effort = restored && saved.reasoning_effort &&
      effortOptionsForModel(restored).some(o => o.value === saved.reasoning_effort)
      ? saved.reasoning_effort : null;
    state.currentModel = normalizeDraftModel({ ...chosen, reasoning_effort:effort });
    draft.harness = chosen.harness || null;
    draft.modelPinned = !!restored;
  }
  // Settled one way or the other: from here the draft saves what it shows. A failed catalog keeps
  // the saved model for the next visit, when the catalog may load.
  if (!failure) draft.savedModel = null;
  if (chosen) applySavedDraftMode(draft);
  syncModelControls();
  updateComposerControls();
  if (failure) notice("Cannot start a thread here — " + failure + ".", "error");
  else if (saved && !restored) {
    notice(`${saved.model}, the model this draft was saved with, is no longer offered here; ` +
      `it now uses ${chosen.model}.`, "warning");
    saveComposerDraft();
  } else if (restored && saved.reasoning_effort && !state.currentModel.reasoning_effort) {
    notice(`${saved.model} no longer offers the ${saved.reasoning_effort} reasoning effort this ` +
      "draft was saved with; it now uses the default.", "warning");
    saveComposerDraft();
  }
}

// The draft's harness is known now, so its saved mode can be applied; `updateComposerControls`
// still falls back to Build if this harness has no Plan mode.
function applySavedDraftMode(draft) {
  if (!draft.savedMode) return;
  setMode(draft.savedMode);
  draft.savedMode = null;
}

// Remember that the user chose this draft's model, so a late project default cannot replace it —
// and that the draft now has an authoritative model, so it can be sent.
function pinDraftModel() {
  if (!state.draftThread) return;
  applySavedDraftMode(state.draftThread);
  state.draftThread.modelPinned = true;
  state.draftThread.modelLoading = false;
  state.draftThread.modelError = null;
  saveComposerDraft();
  // Picking a model is what resolves a draft that was waiting on — or failed to get — its default,
  // so the Send control has to be re-evaluated here; nothing else on this path does it.
  updateComposerControls();
}

// A draft cannot send until its model has resolved to a real one.
//
// While the project's default is in flight `state.currentModel` is null rather than a placeholder:
// starting the first turn on a fallback would bind the thread to the wrong provider, and switching
// a started thread across providers is not allowed, so it is not recoverable (LT7).
function draftModelUnresolved() {
  if (!isDraftThread()) return false;
  return !state.currentModel || !state.currentModel.provider || !state.currentModel.model;
}

// Why the first send is unavailable: still resolving, or resolved to nothing usable.
function draftModelUnavailableReason() {
  const draft = state.draftThread;
  if (draft && draft.modelError) {
    return `Cannot start a thread here — ${draft.modelError}. Pick a model to continue.`;
  }
  return "Loading this project's model…";
}

// Null for anything that is not a real model, never a stand-in. A draft with no model simply
// cannot be sent (LT7); inventing one here is how a thread ends up bound to the wrong provider.
function normalizeDraftModel(model) {
  if (!model || !model.provider || !model.model) return null;
  return {
    provider:String(model.provider),
    model:String(model.model),
    reasoning_effort:model.reasoning_effort || null
  };
}

function isDraftThread() {
  return !!state.draftThread && !state.threadId;
}

// Size the composer's textarea to its content, bounded by the `max-height` CSS gives it (a fraction
// of the visible viewport — see --composer-max-height in app.css). A long prompt is the common case
// here, and a fixed one-line box showed only the last line of one.
//
// The cap is read from the computed style rather than recomputed here, so the CSS stays the single
// place the limit is expressed: a desktop/mobile split or a user preference changes only that
// property. Past the cap the box stops growing and scrolls, which is also the only state that needs
// a scrollbar — `overflow-y` is toggled rather than left on `auto`, because a permanently scrollable
// textarea reserves gutter space and shows a phantom bar on some platforms while the text still
// fits.
//
// Growing the composer takes height from the transcript above it, and a scroll container keeps its
// scrollTop (not its distance from the bottom) across a resize, so a transcript that was following
// the newest row would otherwise drift away from it as the box grows. Capture that intent before
// the reflow and restore it after, exactly as syncAppHeight does for the keyboard.
function autosizeComposer() {
  const ta = $("input");
  if (!ta) return;
  // No layout to measure while the composer is hidden (scrollHeight is 0 for a display:none
  // subtree), and sizing it to that would collapse it. The paths that reveal the composer restore
  // a draft right afterwards, which calls back here once there is a box to measure.
  if (!ta.offsetParent) return;
  const stick = transcriptShouldStickToBottom();
  const style = getComputedStyle(ta);
  // box-sizing is border-box app-wide, but scrollHeight covers only content + padding. Without the
  // borders the assigned height is 2px short of the content and the box scrolls by a hairline from
  // the very first line.
  const borders = (parseFloat(style.borderTopWidth) || 0) + (parseFloat(style.borderBottomWidth) || 0);
  const max = parseFloat(style.maxHeight);
  // `height:auto` first: scrollHeight never reports less than the current height, so measuring
  // without collapsing the box would let it grow and never shrink again.
  ta.style.height = "auto";
  const content = ta.scrollHeight + borders;
  const clamped = Number.isFinite(max) && content > max;
  ta.style.height = (clamped ? max : content) + "px";
  ta.style.overflowY = clamped ? "auto" : "hidden";
  keepTranscriptAtBottom(stick);
}

function composerDraftKey() {
  if (state.threadId) return `thread:${state.threadId}`;
  if (isDraftThread() && state.draftThread.projectId) return `draft:${state.draftThread.projectId}`;
  return "";
}

function saveComposerDraft() {
  const input = $("input");
  if (!input) return;
  const key = composerDraftKey();
  if (!key) return;
  const settings = isDraftThread() ? draftSettings(state.draftThread) : null;
  const record = { text:input.value || "", ...(settings ? { settings } : {}) };
  // Unchanged since this tab last wrote or restored it, yet gone from storage: another tab removed
  // it — by sending that draft, say. Writing it back would offer the sent message again. An edit
  // made since is new work, and is saved.
  if (composerDraftBaseline.key === key && composerDraftBaseline.content === composerDraftContent(record) &&
      !readComposerDraft(key)) return;
  writeComposerDraft(key, record);
  composerDraftBaseline = { key, content:composerDraftContent(record) };
}

// What a draft would start its thread with, where it differs from what a fresh draft offers — null
// when nothing does. The model is saved once the draft has one of its own: picked by the user, or
// restored from an earlier save. A project default is not saved, so a later visit takes the default
// as it is then.
function draftSettings(draft) {
  const settings = {};
  const model = draft.modelPinned && state.currentModel
    ? { harness:draft.harness || null, ...state.currentModel }
    : draft.savedModel;
  if (model) settings.model = model;
  if ((draft.savedMode || state.mode) === "plan") settings.mode = "plan";
  if (state.permissionPreset && state.permissionPreset !== "ask_first") {
    settings.permissionPreset = state.permissionPreset;
  }
  if (state.draftGitStrategy && state.draftGitStrategy !== GIT_STRATEGY_SHARED) {
    settings.gitStrategy = state.draftGitStrategy;
  }
  return Object.keys(settings).length ? settings : null;
}

// A saved model in the shape `settleDraftModel` matches against the catalog; anything else is null.
function savedDraftModel(model) {
  if (!model || typeof model !== "object" || typeof model.provider !== "string" ||
      typeof model.model !== "string" || !model.provider || !model.model) return null;
  return {
    harness:typeof model.harness === "string" && model.harness ? model.harness : null,
    provider:model.provider,
    model:model.model,
    reasoning_effort:typeof model.reasoning_effort === "string" && model.reasoning_effort
      ? model.reasoning_effort : null
  };
}

function restoreComposerDraft() {
  const input = $("input");
  if (!input) return;
  const key = composerDraftKey();
  const saved = readComposerDraft(key);
  input.value = saved ? saved.text : "";
  composerDraftBaseline = { key, content:composerDraftContent(saved) };
  // The restored draft is as tall as whatever was typed into it before the switch away, so the box
  // has to be re-measured for it: a thread whose draft is ten lines opens with a ten-line composer.
  autosizeComposer();
  // Last: clearing the attachments refreshes the Send button, and it has to see the restored text
  // rather than the outgoing thread's. Callers happen to refresh again afterwards (a draft when its
  // project's default model lands, a thread when its socket reports status), so the order here is
  // not currently observable — but the button's answer should not depend on that.
  clearPendingAttachments();
}

function clearComposerDraft(key) {
  writeComposerDraft(key, null);
  if (composerDraftBaseline.key === key) composerDraftBaseline = { key, content:"null" };
  const input = $("input");
  if (input && composerDraftKey() === key) { input.value = ""; autosizeComposer(); }
}

// The transcript of a brand-new (unsent) thread is empty, which left users unsure what the view is
// or what to do. Fill it with a centered explainer: what a draft thread is, and that sending the
// first message creates it. Cleared as soon as a real row is appended (see startDraftThread) or the
// user opens another thread (openThread rebuilds the transcript).
function renderDraftPlaceholder() {
  $("transcript").innerHTML =
    '<div class="draft-empty"><div class="draft-empty-inner">' +
    '<div class="draft-empty-icon" aria-hidden="true">✏️</div>' +
    '<h2 class="draft-empty-title">Start a new thread</h2>' +
    "<p class=\"draft-empty-text\">This is a <strong>draft</strong> — nothing is saved yet. " +
    "Type your first message in the composer below and send it to create the thread and start the conversation.</p>" +
    '<p class="draft-empty-hint">Pick a model and mode above the composer first. ' +
    // The Enter behaviour adapts to touch vs desktop (see COMPOSER_HINT). On touch the newline
    // key inserts a line and the Send button sends; on desktop Enter sends and Shift+Enter adds a line.
    (COMPOSER_IS_TOUCH
      ? "Tap <kbd>Send</kbd> to send · <kbd>Enter</kbd> adds a newline.</p>"
      : "<kbd>Enter</kbd> sends · <kbd>Shift</kbd>+<kbd>Enter</kbd> adds a newline.</p>") +
    "</div></div>";
}
function openDraftThread(pid) {
  saveComposerDraft();
  // Same reason as `openThread`: a draft has no workspace to read files from, so a file view left
  // over from the previous thread would have nothing behind it.
  closeCodeOverlay();
  clearWsReconnectTimer();
  clearWsProbeTimer();
  const oldWs = state.ws;
  state.ws = null;
  clearPendingMetadataActions();
  if (oldWs) {
    oldWs._giskardExpectedClose = true;
    try { oldWs.close(); } catch {}
  }

  setActiveViewIdentity(pid, null);
  // A reload comes back to this draft rather than to whichever thread was open before it.
  try { localStorage.setItem("giskard.lastThread", JSON.stringify({ pid, draft:true })); } catch {}
  renderParentThreadButton();
  // The project's draft comes back as it was left — text and settings alike — until it is sent.
  const saved = (readComposerDraft(`draft:${pid}`) || {}).settings || {};
  // `modelLoading` until the project's catalog arrives; `currentModel` stays null until then so a
  // placeholder can never reach `threads/start` (LT7). `savedModel` is checked against that catalog.
  // `savedMode` likewise waits for the harness: until the model settles, the capabilities in force
  // are the project default's, which may lack the Plan mode the saved model's harness offers.
  state.draftThread = { projectId:pid, title:"New thread", modelLoading:true, modelError:null, harness:null,
    savedModel:savedDraftModel(saved.model), savedMode:saved.mode === "plan" ? "plan" : null };
  setDraftGitStrategy(saved.gitStrategy || GIT_STRATEGY_SHARED);
  state.firstTurnStartingThreadId = null;
  state.pendingInputs.clear();
  state.bootstrapHold = null;
  state.sequenceFloor = null;
  clearSteerTracking();
  state.threadActiveTurn = null;
  state.turnSteering = false;
  state.compactPending = false;
  state.currentModel = null;
  state.currentModelUnreported = false;
  state.threadHarness = null;
  prepareProjectModelCatalog(pid);
  resetGitState();
  state.mcpServers = []; state.mcpError = null; state.expandedMcps = new Set();
  state.mcpCapabilities = { status:false, reload:false, oauth_login:false };
  $("tasksMenu").hidden = true;
  $("subagentsMenu").hidden = true;
  $("mcpMenu").hidden = true;
  $("usageMenu").hidden = true;
  $("diskMenu").hidden = true;
  state.diskRemeasure = null;
  renderDiskButton();
  renderMcpButton();
  renderSubagentsButton();
  loadProjectModels(pid);   // load this project's model list (config + discovery + Codex names)
  setMode(saved.mode || "build");
  setPermissionPreset(saved.permissionPreset || "ask_first");
  setTurnActive(false);
  state.historyLoaded = false; state.oldestTurnId = null; state.hasMoreHistory = false;
  state.loadingHistory = false; state.pendingOlder = false; state.autoFilledTurns = 0;
  state.partialTurn = null; state.loadingTurnItems = false;
  state.currentRenderTurnId = null; state.newestPersistedTurnId = null;
  state.contextUsed = null; state.contextWindow = 0; state.tokenLedger = null;
  updateGauge(null, 0);
  state.awaitingInitialThreadState = false;
  state.awaitingThreadResync = false;
  state.awaitingIncrementalResync = false;
  state.resyncStickBottom = false;
  state.pendingLiveSnapshotReconcile = false;
  resetRenderState();
  // A view opens at its newest row; the scroll position the last one was left at says nothing
  // about it, and replacing the content need not fire a scroll event that would say so.
  transcriptFollowed = true;
  clearReasoningChoices();
  syncActiveThreadHighlight();   // state.threadId is null for a draft, so this clears any selection
  $("thrHeader").style.display="flex"; $("composer").style.display="flex";
  $("pickerBar").style.display="flex";
  setThreadTitle("New thread");
  $("transcript").className=""; $("notices").innerHTML="";
  renderDraftPlaceholder();
  setWsStatus("draft", "Draft thread. Send a message to create it.");
  loadGitStatus(pid);
  syncModelControls();
  closeDrawers();
  restoreComposerDraft();
  // A no-op while the list is still loading; `loadProjectModels` settles it on arrival. This call
  // covers reopening a draft in a project whose catalog is already loaded, where that fetch is
  // skipped entirely and nothing else would resolve the draft's model. It comes last: it may add a
  // notice, which clearing the notices above would remove, and save the draft, which has to see the
  // draft's own text in the composer rather than the text of the view just left.
  settleDraftModel();
  $("input").focus();
}

/* ---------- thread view + websocket ---------- */
async function openThread(pid, tid, title, opts) {
  opts = opts || {};
  saveComposerDraft();
  // The file view belongs to the thread it was opened from, and navigation is leaving that thread —
  // a notification click can even land in another project. Close it now, not after the round trip
  // below, so the column never shows one thread's file while the sidebar shows another selected.
  closeCodeOverlay();
  if (!opts.firstTurnStarting) state.firstTurnStartingThreadId = null;
  if (opts.focusRequestId) {
    state.pendingWaitingFocus = {
      threadId:String(tid),
      requestId:String(opts.focusRequestId),
      attempts:0
    };
  }
  let res;
  try {
    res = await api("POST",`/api/projects/${pid}/threads`,{ thread_id:tid });
    tid = res.thread_id || tid;
  } catch (e) {
    if (opts.silent) { localStorage.removeItem("giskard.lastThread"); return; }
    alert("Open thread failed: "+e.message);
    return;
  }

  // Remember this thread so a browser reload resumes it (client-side only).
  try { localStorage.setItem("giskard.lastThread", JSON.stringify({ pid, tid })); } catch {}

  clearThreadActivity(tid);
  setActiveViewIdentity(pid, tid);
  state.pendingInputs.clear();
  state.bootstrapHold = null;
  state.sequenceFloor = null;
  clearSteerTracking();
  state.threadActiveTurn = null;
  state.turnSteering = !!res.turn_steering;
  renderParentThreadButton();
  state.threadReadOnly = false; state.readOnlyProvider = null; state.readOnlyMessage = null;
  updateReadOnlyBanner();
  state.draftThread = null;
  state.compactPending = false;
  state.currentModel = null;
  state.currentModelUnreported = false;
  // The thread's declaration scopes its picker, capabilities, and MCP menu; it is fixed at creation.
  state.threadHarness = res.harness || null;
  clearPendingMetadataActions();
  prepareProjectModelCatalog(pid, state.threadHarness);
  $("effortControl").hidden = true;
  resetGitState();
  state.mcpServers = []; state.mcpError = null; state.expandedMcps = new Set();
  state.mcpCapabilities = { status:false, reload:false, oauth_login:false };
  $("tasksMenu").hidden = true;
  $("subagentsMenu").hidden = true;
  $("mcpMenu").hidden = true;
  $("usageMenu").hidden = true;
  $("diskMenu").hidden = true;
  state.diskRemeasure = null;
  renderDiskButton();
  renderMcpButton();
  renderSubagentsButton();
  loadGitStatus(pid);
  loadMcpServers({ announce:false });
  // Only this thread's harness: opening a thread on one declaration must not start the others.
  loadProjectModels(pid, { harness:state.threadHarness });
  setTurnActive(false);
  state.historyLoaded = false; state.oldestTurnId = null; state.hasMoreHistory = false;
  state.loadingHistory = false; state.pendingOlder = false; state.autoFilledTurns = 0;
  state.partialTurn = null; state.loadingTurnItems = false;
  state.currentRenderTurnId = null; state.newestPersistedTurnId = null;
  state.contextUsed = null; state.contextWindow = 0; state.tokenLedger = null;
  updateGauge(null, 0);
  state.awaitingInitialThreadState = true;
  state.awaitingThreadResync = false;
  state.awaitingIncrementalResync = false; state.resyncStickBottom = false;
  state.pendingLiveSnapshotReconcile = false;
  resetRenderState();
  // A view opens at its newest row; the scroll position the last one was left at says nothing
  // about it, and replacing the content need not fire a scroll event that would say so.
  transcriptFollowed = true;
  clearReasoningChoices();
  syncActiveThreadHighlight();
  renderAllThreadActivityIndicators();
  $("thrHeader").style.display="flex"; $("composer").style.display="flex";
  $("pickerBar").style.display="flex";
  setThreadTitle(title || tid.slice(0,8));
  $("transcript").className=""; $("transcript").innerHTML=""; $("notices").innerHTML="";
  closeDrawers();   // on mobile, reveal the transcript after picking a thread
  restoreComposerDraft();
  if (res.warning) {
    // A read-only open (provider removed from config) shows a persistent banner and unlocks the
    // model picker so the user can rescue the thread by selecting a configured model; other
    // warnings stay transient toasts.
    if (res.warning.code === "thread_read_only") {
      state.threadReadOnly = true;
      state.readOnlyMessage = res.warning.message || "This thread is read-only.";
      updateReadOnlyBanner();
      syncModelOptionAvailability();
      updateComposerControls();
    } else {
      notice(res.warning.message || "warning", res.warning.severity || "warning");
    }
  }
  connectWs();
  schedulePendingWaitingFocus();
}

function clearWsReconnectTimer() {
  if (state.wsReconnectTimer) {
    clearTimeout(state.wsReconnectTimer);
    state.wsReconnectTimer = null;
  }
}
function clearWsProbeTimer() {
  if (state.wsProbeTimer) {
    clearTimeout(state.wsProbeTimer);
    state.wsProbeTimer = null;
  }
  state.wsProbeSocket = null;
}
function wsIsOpen() {
  return !!(state.ws && state.ws.readyState === WebSocket.OPEN);
}
function wsCanSend() {
  return wsIsOpen() && !state.wsProbeTimer;
}
function wsReadyStateLabel(ws) {
  if (!ws) return "none";
  switch (ws.readyState) {
    case WebSocket.CONNECTING: return "connecting";
    case WebSocket.OPEN: return "open";
    case WebSocket.CLOSING: return "closing";
    case WebSocket.CLOSED: return "closed";
    default: return String(ws.readyState);
  }
}
function wsStatusLabel(status) {
  switch (status) {
    case "open": return "Connected";
    case "draft": return "Draft";
    case "connecting": return "Connecting";
    case "reconnecting": return "Reconnecting...";
    default: return "Disconnected";
  }
}
function renderWsStatus() {
  const el = $("wsStatusBadge");
  if (!el) return;
  const label = wsStatusLabel(state.wsStatus);
  el.hidden = !state.threadId && !isDraftThread();
  const shown = el.classList.contains("show-label");
  el.className = `badge ws-badge state-${state.wsStatus}`;
  if (shown) el.classList.add("show-label");
  el.querySelector(".ws-label").textContent = label;
  el.title = state.wsStatusDetail || label;
  // The phone's tap bubble shows this (see app.css); the label itself stays in place for screen readers.
  el.dataset.label = label;
}
/* On a phone the badge shrinks to its dot, and there is no hover to show a tooltip, so a tap shows
   the state in a bubble below it for a few seconds (the bubble is CSS, from the aria-label). */
const WS_LABEL_REVEAL_MS = 3000;
let wsLabelRevealTimer = null;
$("wsStatusBadge").addEventListener("click", () => {
  const el = $("wsStatusBadge");
  el.classList.add("show-label");
  clearTimeout(wsLabelRevealTimer);
  wsLabelRevealTimer = setTimeout(() => el.classList.remove("show-label"), WS_LABEL_REVEAL_MS);
});
function recordWsProblem(message) {
  state.wsLastProblem = message || "";
  if (message) state.wsStatusDetail = message;
  renderWsStatus();
}
function surfaceWsProblem(message, severity) {
  recordWsProblem(message);
  if (!message || document.visibilityState === "hidden") return;
  const now = Date.now();
  if (state.wsLastProblemNotice !== message ||
      now - state.wsLastProblemNoticeAt > WS_PROBLEM_NOTICE_INTERVAL_MS) {
    state.wsLastProblemNotice = message;
    state.wsLastProblemNoticeAt = now;
    notice(message, severity || "warning");
  }
}
function markWsForegroundRecovered(ws) {
  if (!ws || document.visibilityState !== "visible") return;
  ws._giskardBackgroundedAt = 0;
  ws._giskardResumedAt = 0;
}
function scheduleWsReconnect(reason) {
  if (state.updateRequired) return;
  if (!state.threadId) {
    setWsStatus("closed", "No thread selected.");
    return;
  }
  if (navigator.onLine === false) {
    setWsStatus("reconnecting", "Network is offline. Reconnect will resume when the network returns.");
    surfaceWsProblem("Network is offline. Reconnect will resume when the network returns.", "warning");
    return;
  }
  clearWsReconnectTimer();
  const attempt = state.wsReconnectAttempt++;
  const delay = Math.min(WS_RECONNECT_MAX_MS, WS_RECONNECT_BASE_MS * Math.pow(2, attempt));
  const jitter = Math.floor(Math.random() * 200);
  const message = reason || `Connection lost. Reconnecting in ${Math.ceil((delay + jitter) / 1000)}s.`;
  setWsStatus("reconnecting", message);
  state.wsReconnectTimer = setTimeout(() => {
    state.wsReconnectTimer = null;
    connectWs({ reconnect:true, reason:message });
  }, delay + jitter);
}
async function connectWs(opts) {
  opts = opts || {};
  if (state.updateRequired) return;
  if (!state.threadId) {
    setWsStatus("closed", "No thread selected.");
    return;
  }
  clearWsReconnectTimer();
  clearWsProbeTimer();
  state.wsProbeToken++;
  const oldWs = state.ws;
  state.ws = null;
  clearPendingMetadataActions();
  if (oldWs) {
    oldWs._giskardExpectedClose = true;
    try { oldWs.close(); } catch {}
  }
  const connectId = ++state.wsConnectId;
  if (!opts.reconnect) {
    state.wsReconnectAttempt = 0;
    state.wsLastProblem = "";
    state.wsLastProblemNotice = "";
    state.wsLastProblemNoticeAt = 0;
  }
  setWsStatus(opts.reconnect ? "reconnecting" : "connecting", opts.reconnect ? "Reconnecting to agent..." : "Connecting to agent...");
  const proto = location.protocol==="https:" ? "wss" : "ws";
  const connectStartedAtMs = browserNowMs();
  const reconnectMetrics = {
    connectId,
    reconnect: !!opts.reconnect,
    reason: opts.reason || null,
    cursor: state.newestPersistedTurnId || null,
    startedAtMs: connectStartedAtMs,
    firstMessageAtMs: 0
  };
  recordBrowserDiagnostic("websocket", "ws_connect_started", reconnectDiagnosticBase(reconnectMetrics));
  // The status read is the version gate: a tab that predates a server upgrade must not open a
  // socket, because version-sensitive messages would reach stale JavaScript. It also refreshes
  // the disk usage banner, so a reconnect never shows a reading older than the socket. The ticket
  // does not depend on it, so both go out together and cost one round trip.
  let appStatus, sequence, ticketResponse;
  // Each request names itself on its rejection so the diagnostic says which one failed.
  const named = (request, promise) => promise.catch(e => { throw Object.assign(e instanceof Error ? e : new Error(String(e)), { giskardRequest:request }); });
  try {
    [{ appStatus, sequence }, ticketResponse] = await Promise.all([named("status", fetchAppStatus()), named("ticket", api("GET","/api/ws-ticket"))]);
  } catch (e) {
    if (connectId !== state.wsConnectId) return;
    const statusFailed = e && e.giskardRequest === "status";
    recordBrowserDiagnostic("websocket", statusFailed ? "ws_status_failed" : "ws_ticket_failed", {
      ...reconnectDiagnosticBase(reconnectMetrics),
      error:e && e.message ? e.message : String(e)
    });
    const message = (statusFailed ? "Server status check failed: " : "WebSocket authorization failed: ")+e.message;
    setWsStatus("reconnecting", message);
    surfaceWsProblem(message, "error");
    scheduleWsReconnect(message);
    return;
  }
  // A poll that ran while these were in flight may already have demanded a reload.
  if (connectId !== state.wsConnectId || state.updateRequired) return;
  if (!passesUiVersionGate(appStatus)) return;
  applyAppStatus(appStatus, sequence);
  const ticket = ticketResponse.ticket;
  recordBrowserDiagnostic("websocket", "ws_ticket_received", reconnectDiagnosticBase(reconnectMetrics));
  const ws = new WebSocket(`${proto}://${location.host}/api/ws?ticket=${encodeURIComponent(ticket)}`);
  state.ws = ws;
  ws._giskardReconnectDiagnostics = reconnectMetrics;
  ws._giskardBackgroundedAt = document.visibilityState === "hidden" ? Date.now() : 0;
  recordReconnectDiagnostic(ws, "ws_socket_created", { ready_state:wsReadyStateLabel(ws) });
  ws.onopen = () => {
    if (state.ws !== ws) return;
    state.runtimeOverviewRevision = -1;
    // Both revisions number a server-side snapshot sequence, not a global clock: a restarted
    // server numbers from zero again, and holding the old high-water mark would make us discard
    // its first snapshot — and with it the running-task set the late-item reconciliation reads.
    state.runningTasksRevision = -1;
    // The new socket may reach a server on another clock: its first sample replaces the estimate,
    // which stays in use until then.
    state.serverClockSampled = false;
    // The same for event sequences (spec RS1, RS3): a new socket starts a new bootstrap, and a
    // floor or frames held from the old socket may come from a server process that has since
    // restarted. Its bootstrap sets the floor again.
    state.bootstrapHold = null;
    state.sequenceFloor = null;
    state.wsReconnectAttempt = 0;
    state.wsLastProblem = "";
    setWsStatus("open", "Connected to agent.");
    ws._giskardOpenedAtMs = browserNowMs();
    markWsForegroundRecovered(ws);
    recordReconnectDiagnostic(ws, "ws_socket_open", { ready_state:wsReadyStateLabel(ws) });
    refreshKnownThreadLists();
    // Workspace changes announced before this socket opened are not repeated. That holds for a first
    // connection too: opening the thread read the status before the socket could hear of changes.
    scheduleGitRefresh();
    // Incremental resync: if we already have persisted history rendered, ask only for the turns
    // after our newest one (`since`). The server replies with a HistoryDelta and we keep the
    // immutable completed-turn DOM. If a live snapshot follows, the stale live DOM stays visible
    // until the snapshot handler replaces it. Without a cursor (nothing rendered yet) fall back to
    // a full resync that rewrites the transcript.
    if (state.newestPersistedTurnId) {
      state.awaitingIncrementalResync = true;
      state.awaitingThreadResync = false;
      const sent = send({ type:"subscribe", thread_id: state.threadId, since: state.newestPersistedTurnId });
      reconnectMetrics.subscribeMode = "incremental";
      recordReconnectDiagnostic(ws, "ws_subscribe_sent", { mode:"incremental", sent });
    } else {
      state.awaitingThreadResync = true;
      state.awaitingIncrementalResync = false;
      const sent = send({ type:"subscribe", thread_id: state.threadId });
      reconnectMetrics.subscribeMode = "full";
      recordReconnectDiagnostic(ws, "ws_subscribe_sent", { mode:"full", sent });
    }
  };
  ws.onmessage = (m) => {
    if (state.ws !== ws) return;
    ws._giskardLastMessageAtMs = browserNowMs();
    const receivedAtMs = browserNowMs();
    markWsForegroundRecovered(ws);
    try {
      const msg = JSON.parse(m.data);
      if (msg && msg.type === "running_tasks") noteServerClock(msg.server_time_ms, receivedAtMs);
      handleServer(msg, ws);
    } catch (e) {
      notice("Invalid WebSocket message from server: "+e.message, "error");
    }
  };
  ws.onerror = () => {
    if (state.ws !== ws) return;
    ws._giskardHadError = true;
    recordReconnectDiagnostic(ws, "ws_socket_error", { ready_state:wsReadyStateLabel(ws) });
    recordWsProblem("WebSocket connection failed. Reconnecting...");
  };
  ws.onclose = (ev) => {
    if (state.ws !== ws) return;
    clearWsProbeTimer();
    state.ws = null;
    clearPendingMetadataActions();
    if (ws._giskardExpectedClose) return;
    const reason = ev.reason ? ` ${ev.reason}` : "";
    const code = ev.code ? ` (${ev.code})` : "";
    const message = ws._giskardHadError
      ? `WebSocket connection failed${code}.${reason} Reconnecting...`
      : `Connection lost${code}.${reason} Reconnecting...`;
    const backgroundedAt = Number(ws._giskardBackgroundedAt) || 0;
    const resumedAt = Number(ws._giskardResumedAt) || 0;
    const recentlyBackgrounded =
      backgroundedAt > 0 &&
      (resumedAt === 0 || Date.now() - resumedAt < WS_BACKGROUND_CLOSE_GRACE_MS);
    const backgrounded = recentlyBackgrounded || document.visibilityState === "hidden";
    const abnormalForegroundClose = ev.code === 1006 || ev.code === 1008 || ev.code === 1011;
    if (!backgrounded && (ws._giskardHadError || abnormalForegroundClose)) {
      surfaceWsProblem(message, "warning");
    }
    recordReconnectDiagnostic(ws, "ws_socket_closed", {
      code:ev.code || null,
      reason:ev.reason || null,
      had_error:!!ws._giskardHadError,
      backgrounded,
      backgrounded_ms:backgroundedAt ? Math.max(0, Date.now() - backgroundedAt) : null,
      // How long the socket was open, and how long it had received nothing: a drop after a long
      // silence is an idle timeout on the way, a drop mid-traffic is not. Server pings are not
      // visible to the page, so `idle_ms` counts application messages only.
      open_ms: elapsedMsSince(ws._giskardOpenedAtMs),
      idle_ms: elapsedMsSince(ws._giskardLastMessageAtMs || ws._giskardOpenedAtMs)
    });
    scheduleWsReconnect(message);
  };
}
function browserUiVersion() {
  const meta = document.querySelector('meta[name="giskard-ui-version"]');
  return (meta && meta.content && meta.content.trim()) || "";
}
function requireUiReload(browserVersion, serverVersion) {
  state.updateRequired = true;
  clearWsReconnectTimer();
  clearWsProbeTimer();
  clearAppStatusTimer();
  state.wsProbeToken++;
  setWsStatus("closed", "Giskard was updated. Reload before reconnecting.");
  const banner = $("updateBanner");
  if (banner) banner.hidden = false;
  recordBrowserDiagnostic("websocket", "ui_version_mismatch", {
    browser_version:browserVersion || null,
    server_version:serverVersion || null
  });
}
function reloadUpdatedUi() {
  // Already saved on every edit; this covers anything that has not reached storage yet. The view
  // itself comes back through `giskard.lastThread`, a draft included.
  saveComposerDraft();
  location.reload();
}
function setWsStatus(status, detail) {
  const nextDetail = detail || wsStatusLabel(status);
  const changed = state.wsStatus !== status || state.wsStatusDetail !== nextDetail;
  state.wsStatus = status;
  state.wsStatusDetail = nextDetail;
  if (changed) recordBrowserDiagnostic("websocket", "ws_status_changed", { status, detail:nextDetail });
  renderWsStatus();
  updateComposerControls();
}
/// Persistent banner above the composer while a thread is read-only; hidden otherwise.
function managedThreadReadOnly() {
  if (!state.threadId || isDraftThread()) return false;
  const meta = threadMetaForId(state.threadId) || composedThreadDetail(String(state.threadId));
  return !!meta && (meta.kind === "subagent" || meta.kind === "orphan");
}

function threadMetadataPending() {
  if (!state.threadId || isDraftThread()) return false;
  return !(threadMetaForId(state.threadId) || composedThreadDetail(String(state.threadId)));
}

function updateReadOnlyBanner() {
  const banner = $("readOnlyBanner");
  if (!banner) return;
  const managedReadOnly = managedThreadReadOnly();
  banner.hidden = !state.threadReadOnly && !managedReadOnly;
  banner.textContent = managedReadOnly ? "This agent-owned thread is read-only." :
    state.threadReadOnly ? (state.readOnlyMessage || "This thread is read-only.") : "";
}

function updateComposerControls() {
  updateReadOnlyBanner();
  const ready = state.wsStatus==="open";
  const draft = isDraftThread();
  const hasThreadSurface = !!state.threadId || draft;
  const managedReadOnly = managedThreadReadOnly() && !draft;
  const readOnly = (state.threadReadOnly || managedReadOnly || threadMetadataPending()) && !draft;
  const attachmentsLoading = pendingAttachmentOperationCount() > 0;
  const attachmentInputAllowed = composerCanAcceptAttachments();
  const modelUnresolved = draftModelUnresolved();
  const steering = state.activeTurn && !draft;
  const steeringText = $("input").value.trim();
  const canSteer = steering && state.turnSteering;
  // An empty composer with nothing attached has nothing to send. That was previously a silent
  // early return in `sendInput`: the button looked live, the click did nothing, and no message
  // said why — so a composer emptied unexpectedly (as one used to be by a draft opening mid-typing)
  // read as a dead button. Disabling it puts the state on screen instead.
  const nothingToSend = !$("input").value.trim() && state.pendingAttachments.length === 0;
  $("sendBtn").disabled = steering
    ? readOnly || !canSteer || !state.currentRenderTurnId || !!pendingSteerInput() ||
      state.updateRequired || state.uiVersionCheckPending || !steeringText || !ready
    : readOnly || state.updateRequired || state.uiVersionCheckPending ||
      attachmentsLoading || modelUnresolved || nothingToSend ||
      !hasThreadSurface || (!ready && !draft);
  // A steering-capable active turn keeps Stop available and adds Send only while there is text to
  // steer with. Unsupported turns retain the single Stop control, as do empty active composers.
  $("sendBtn").hidden = steering && (!canSteer || !steeringText);
  $("sendBtn").title = managedReadOnly ? "Agent-owned threads are read-only." :
    readOnly ? "Read-only thread — pick a model from a configured provider to reactivate it." :
    steering && pendingSteerInput() ? "Wait for the current steering input to be accepted." :
    steering && !state.currentRenderTurnId ? "Wait for the running turn to be acknowledged." :
    steering ? "Send input to the running turn" :
    attachmentsLoading ? "Wait for attached files to finish loading." :
    modelUnresolved ? draftModelUnavailableReason() :
    nothingToSend ? "Type a message, or attach a file, to send." : "Send";
  $("sendBtn").setAttribute("aria-label", steering ? "Send input to the running turn" : "Send");
  $("stopBtn").hidden = !state.activeTurn || draft;
  $("stopBtn").disabled = !ready || state.interruptPending;
  // The stop button shows a Unicode black square (■) glyph; the "stopping" state is conveyed via
  // the disabled state + tooltip since the glyph itself carries no text to swap out.
  const stopLabel = state.interruptPending ? "Stopping the current turn…" : "Interrupt the running turn";
  $("stopBtn").title = stopLabel;
  // Keep the accessible name in sync with the title so assistive tech announces "Stopping…"
  // rather than the static markup label while an interrupt is pending.
  $("stopBtn").setAttribute("aria-label", stopLabel);
  $("attachBtn").disabled = !attachmentInputAllowed;
  const modelCatalogReady = projectModelCatalogReady();
  const modelMutationPending = !draft && pendingMetadataGroup(state.threadId, "model");
  // A harness without per-turn model changes fixes the model when the thread is created; a draft
  // has not been created yet, so it keeps its picker.
  const modelFixed = !draft && !harnessCan("per_turn_model");
  const modelControlsDisabled = managedReadOnly || !hasThreadSurface || !modelCatalogReady ||
    modelMutationPending || (!ready && !draft) || modelFixed;
  $("modelSel").disabled = modelControlsDisabled;
  $("modelPickerBtn").disabled = modelControlsDisabled;
  $("effortSel").disabled = modelControlsDisabled;
  $("modelPickerBtn").title = modelFixed
    ? "This harness fixes the model when a thread is created."
    : "Model & reasoning effort for this thread";
  const compactBtn = $("compactBtn");
  if (compactBtn) {
    const compactSupported = harnessCan("context_compaction");
    compactBtn.disabled = managedReadOnly || !state.threadId || draft || state.activeTurn || state.compactPending || !ready || !compactSupported;
    compactBtn.title = compactSupported
      ? "Compact this thread's context"
      : "This harness does not support context compaction.";
    compactBtn.textContent = state.compactPending ? "Compacting..." : "Compact context";
  }
  $("input").disabled = !hasThreadSurface || readOnly;
  $("input").placeholder =
    managedReadOnly ? "Agent-owned threads are read-only." :
    readOnly ? "Read-only thread — pick a model above to reactivate it." :
    state.activeTurn && state.turnSteering ? "Send input to the running turn…" :
    state.activeTurn ? "Draft your next message…" :
    draft ? `Ask Giskard…  (${COMPOSER_HINT})` :
    state.wsStatus==="open" ? `Ask Giskard…  (${COMPOSER_HINT})` :
    state.wsStatus==="connecting" ? "Connecting to agent…" :
    state.wsStatus==="reconnecting" ? "Reconnecting… keep drafting here." :
    "Disconnected from agent.";
  $("permissionPresetSel").disabled = managedReadOnly || !hasThreadSurface ||
    (!draft && pendingMetadataGroup(state.threadId, "permission")) || (!ready && !draft);
  $("modeSel").disabled = managedReadOnly || !hasThreadSurface ||
    (!draft && pendingMetadataGroup(state.threadId, "mode")) || (!ready && !draft);
  const planBuildModes = harnessCan("plan_build_modes");
  $("modeField").hidden = !planBuildModes;
  // A draft on a harness without Plan/Build starts in `build` (S7). An existing thread's mode is
  // left to the server, which already resolves it.
  if (draft && !planBuildModes && state.mode !== "build") setMode("build");
  const liveApprovals = harnessCan("live_approvals");
  $("presetAskFirst").disabled = !liveApprovals;
  // Chromium and WebKit render no tooltip for an <option> inside a native select, so the reason a
  // greyed "Ask first" is unavailable goes on the select itself.
  if (liveApprovals) $("permissionPresetSel").removeAttribute("title");
  else $("permissionPresetSel").title = "This harness cannot route approvals to the browser.";
  $("turnPickerBtn").disabled = !hasThreadSurface || (!ready && !draft);
}
function setTurnActive(active) {
  state.activeTurn = active;
  if (!active) state.interruptPending = false;
  updateComposerControls();
}
function send(obj) {
  if (wsCanSend()) {
    state.ws.send(JSON.stringify(obj));
    return true;
  }
  return false;
}
function reconnectIfNeeded(reason) {
  if (!state.threadId || wsIsOpen()) return;
  state.wsReconnectAttempt = 0;
  connectWs({ reconnect:true, reason });
}
function probeWsBeforeReconnect(reason) {
  if (!state.threadId) return;
  const ws = state.ws;
  if (!ws || ws.readyState !== WebSocket.OPEN) {
    reconnectIfNeeded(reason);
    return;
  }
  clearWsProbeTimer();
  const token = ++state.wsProbeToken;
  state.wsProbeSocket = ws;
  ws._giskardProbeStartedAtMs = browserNowMs();
  const backgroundedAt = Number(ws._giskardBackgroundedAt) || 0;
  setWsStatus("reconnecting", "Checking connection...");
  recordBrowserDiagnostic("websocket", "ws_probe_started", {
    reason:reason || "probe requested",
    ready_state:wsReadyStateLabel(ws),
    timeout_ms:WS_FOREGROUND_PROBE_TIMEOUT_MS,
    backgrounded_ms:backgroundedAt ? Math.max(0, Date.now() - backgroundedAt) : null
  });
  try {
    ws.send(JSON.stringify({ type:"ping" }));
  } catch (e) {
    recordBrowserDiagnostic("websocket", "ws_probe_send_failed", {
      reason:reason || "probe requested",
      elapsed_ms: elapsedMsSince(ws._giskardProbeStartedAtMs),
      error:e && e.message ? e.message : String(e)
    });
    connectWs({ reconnect:true, reason });
    return;
  }
  state.wsProbeTimer = setTimeout(() => {
    if (state.ws !== ws || state.wsProbeToken !== token) return;
    clearWsProbeTimer();
    recordBrowserDiagnostic("websocket", "ws_probe_timeout", {
      reason:reason || "probe requested",
      timeout_ms:WS_FOREGROUND_PROBE_TIMEOUT_MS,
      elapsed_ms: elapsedMsSince(ws._giskardProbeStartedAtMs),
      ready_state:wsReadyStateLabel(ws)
    });
    state.wsReconnectAttempt = 0;
    connectWs({ reconnect:true, reason });
  }, WS_FOREGROUND_PROBE_TIMEOUT_MS);
}
function finishWsProbe(ws, reason) {
  if (!state.wsProbeTimer || state.wsProbeSocket !== ws) return;
  recordBrowserDiagnostic("websocket", reason, {
    elapsed_ms: elapsedMsSince(ws._giskardProbeStartedAtMs),
    ready_state:wsReadyStateLabel(ws)
  });
  clearWsProbeTimer();
  markWsForegroundRecovered(ws);
  setWsStatus("open", "Connected to agent.");
}
function handleWsPong(ws) {
  finishWsProbe(ws, "ws_probe_pong");
}
document.addEventListener("visibilitychange", () => {
  // First, so the entry precedes the probe or reconnect the change starts.
  recordBrowserDiagnostic("page", "page_visibility", { state:document.visibilityState });
  if (document.visibilityState === "hidden") {
    if (state.ws) state.ws._giskardBackgroundedAt = Date.now();
    return;
  }
  if (state.ws && state.ws._giskardBackgroundedAt) {
    state.ws._giskardResumedAt = Date.now();
    probeWsBeforeReconnect("tab visible");
    return;
  }
  reconnectIfNeeded("tab visible");
});
window.addEventListener("online", () => {
  probeWsBeforeReconnect("network online");
});
window.addEventListener("offline", () => {
  if (!state.threadId || state.wsStatus === "closed") return;
  clearWsReconnectTimer();
  clearWsProbeTimer();
  setWsStatus("reconnecting", "Network is offline. Reconnect will resume when the network returns.");
  surfaceWsProblem("Network is offline. Reconnect will resume when the network returns.", "warning");
});
// Page lifecycle as entries of its own (visibility is recorded by its handler above), so a drop can
// be read against what the page went through rather than inferred from other entries.
window.addEventListener("pagehide", (ev) => recordBrowserDiagnostic("page", "page_hide", { persisted:!!ev.persisted }));
window.addEventListener("pageshow", (ev) => recordBrowserDiagnostic("page", "page_show", { persisted:!!ev.persisted }));
// Chromium freezes a background page (timers and sockets stop) and resumes it; others never fire these.
document.addEventListener("freeze", () => recordBrowserDiagnostic("page", "page_freeze"));
document.addEventListener("resume", () => recordBrowserDiagnostic("page", "page_resume"));
window.addEventListener("online", () => recordBrowserDiagnostic("page", "network_online", { network:browserNetworkInfo() }));
window.addEventListener("offline", () => recordBrowserDiagnostic("page", "network_offline"));
if (navigator.connection && navigator.connection.addEventListener) {
  navigator.connection.addEventListener("change", () => {
    recordBrowserDiagnostic("page", "network_change", { network:browserNetworkInfo() });
  });
}
// ---- Pending inputs (spec IN5) ----
// A prompt or steer is browser-local until its echo, the `user_message` carrying the input id the
// server assigned it, confirms it. Every lookup is by kind or by id, never by text.
function pendingPromptInput() {
  for (const entry of state.pendingInputs.values()) if (entry.kind === "prompt") return entry;
  return null;
}
// This tab's own pending steer, for the one-per-tab rule (TS3); other tabs' steers it shows do
// not count.
function pendingSteerInput() {
  for (const entry of state.pendingInputs.values()) if (entry.kind === "steer" && entry.own) return entry;
  return null;
}
function pendingInputById(inputId) {
  if (!inputId) return null;
  for (const entry of state.pendingInputs.values()) {
    if (entry.inputId && entry.inputId === String(inputId)) return entry;
  }
  return null;
}
function registerPendingInput(token, kind, element, turnId, own = true) {
  const entry = { token, kind, element, turnId:turnId ? String(turnId) : null, inputId:null, own };
  state.pendingInputs.set(token, entry);
  return entry;
}
// `input_assigned`: the id the server minted for one of this tab's sends.
function assignPendingInput(msg) {
  const entry = state.pendingInputs.get(String(msg.request_id || ""));
  if (!entry) return;   // the row was reset or failed since
  entry.inputId = String(msg.input_id);
  if (entry.element) entry.element.dataset.inputId = entry.inputId;
}
// A failure keeps the row, marked failed; the entry is done either way.
function failPendingInput(entry) {
  if (!entry) return;
  state.pendingInputs.delete(entry.token);
  if (entry.kind === "steer") undockSteerRow(entry);
  if (entry.element && entry.element.isConnected) {
    entry.element.classList.remove("pending");
    entry.element.classList.add("failed");
  }
  if (entry.kind === "steer") updateComposerControls();
}
// The echo confirms the row in place: it takes the item's identity, and its body unless it shows
// the attachments the echo cannot.
function confirmPendingInput(entry, item, turnId) {
  state.pendingInputs.delete(entry.token);
  if (entry.kind === "steer") {
    undockSteerRow(entry);
    // A row for a turn already over (`addLateItemToItsTurn`) joins that turn's rows, where history
    // has it too.
    const target = renderTarget();
    if (target !== $("transcript") && entry.element) target.appendChild(entry.element);
  }
  entry.element.classList.remove("pending");
  const body = entry.element.querySelector(".body");
  if (!preservesUserInputDisplay(body)) renderItemBodyForItem(body, item, turnId);
  registerRenderedItemBody(body, item, turnId);
  if (entry.kind === "steer") updateComposerControls();
}
// A row a reset removed from the page cannot be confirmed or failed any more.
function dropDetachedPendingInputs() {
  for (const [token, entry] of state.pendingInputs) {
    if (!entry.element || !entry.element.isConnected) state.pendingInputs.delete(token);
  }
}

function failPendingUserMessage(text) {
  const entry = pendingPromptInput();
  if (!entry) return;
  failPendingInput(entry);
  if (text) notice(text, "error");
}

// A prompt whose turn ended, or failed, without echoing it was never acknowledged by the agent
// (a turn stopped before the CLI took its prompt in, say): fail it, so its entry cannot outlive the
// turn and later be failed in another send's place. `turnId` null fails every pending prompt; an
// entry not yet stamped by its `turn_started` only goes with `includeUnstarted`.
function failPendingPrompts(turnId, includeUnstarted) {
  for (const entry of Array.from(state.pendingInputs.values())) {
    if (entry.kind !== "prompt") continue;
    const ofTurn = !turnId || (entry.turnId ? entry.turnId === String(turnId) : includeUnstarted);
    if (ofTurn) failPendingInput(entry);
  }
}

// A steering send is browser-local until the harness echoes it. Keep that optimistic row separate
// from the ordinary turn-start row: a steer rejection must never make the real turn look idle or
// fail the prompt that started it. `turnId` limits it to steers into that turn; null fails all.
function failPendingSteers(turnId) {
  for (const entry of Array.from(state.pendingInputs.values())) {
    if (entry.kind !== "steer") continue;
    if (turnId && entry.turnId && entry.turnId !== String(turnId)) continue;
    failPendingInput(entry);
  }
}

// ---- Pending steers across tabs and reconnects (spec SP4) ----
// A steer stays at the bottom of the thread until it is echoed, live and after a reload alike: its
// row waits in a dock that is always the transcript's last child, and every other row goes above
// it. Its echo, or its failure, takes it out of the dock as the transcript's newest row, which is
// where the echo sits in the turn's history too.
function steerDock(create) {
  const t = $("transcript");
  if (!t) return null;
  let dock = t.querySelector(":scope > .steer-dock");
  if (!dock && create) {
    dock = document.createElement("div");
    dock.className = "steer-dock";
    t.appendChild(dock);
  }
  return dock;
}
// Where a row appended to `t` goes: before the dock in the transcript, at the end elsewhere.
function transcriptEnd(t) {
  return t && t === $("transcript") ? steerDock(false) : null;
}
function dockSteerRow(element) {
  const dock = steerDock(true);
  if (!dock || !element) return;
  // Out of every turn while it waits, so no turn-row query or reconcile takes it for a turn's row.
  element.dataset.turn = "steer";
  dock.appendChild(element);
}
function undockSteerRow(entry) {
  const element = entry && entry.element;
  const dock = steerDock(false);
  if (!element || !dock || element.parentElement !== dock) return;
  element.dataset.turn = entry.turnId || "pending";
  dock.parentElement.insertBefore(element, dock);
  // The rows after it start a new group below it, not inside one that now stands above it.
  breakTaskGroup();
}
// The transcript row after `el`, or before it, ignoring the steer dock: rows that ask whether
// anything follows them, or what precedes the end, must not count the dock (SP4).
function nextTranscriptSibling(el) {
  const next = el ? el.nextElementSibling : null;
  return next && next.classList.contains("steer-dock") ? null : next;
}
function lastTranscriptChild(target) {
  const last = target ? target.lastElementChild : null;
  return last && last.classList.contains("steer-dock") ? last.previousElementSibling : last;
}
function clearSteerTracking() {
  state.echoedInputIds.clear();
  state.steersAside = null;
}
// The server recorded a steer (`steer_pending`, or listed by a bootstrap): every tab shows it
// pending until its outcome row, delivered or failed. The sending tab already has its row.
function showPendingSteer(steer) {
  const inputId = String(steer.input_id);
  const token = String(steer.request_id || "");
  const mine = token ? state.pendingInputs.get(token) : null;
  if (mine) {
    if (!mine.inputId) assignPendingInput({ request_id:token, input_id:inputId });
    return;
  }
  if (pendingInputById(inputId)) return;
  const body = bubble("user pending", "you");
  body.textContent = steer.text || "";
  const element = body.parentElement;
  dockSteerRow(element);
  const entry = registerPendingInput(token || inputId, "steer", element, steer.turn_id,
    state.sentSteerTokens.has(token));
  entry.inputId = inputId;
  element.dataset.inputId = inputId;
  updateComposerControls();
}
function handleSteerPending(steer) {
  if (!steer || steer.input_id == null) return;
  const inputId = String(steer.input_id);
  if (state.echoedInputIds.has(inputId)) return;
  showPendingSteer(steer);
}
// A subscribe bootstrap begins: take this tab's steer rows out of the transcript the bootstrap is
// about to rebuild. Its `bootstrap_complete` decides what becomes of each.
function setSteersAsideForBootstrap() {
  const aside = state.steersAside || [];
  for (const [token, entry] of Array.from(state.pendingInputs)) {
    if (entry.kind !== "steer") continue;
    state.pendingInputs.delete(token);
    if (entry.element) entry.element.remove();
    aside.push(entry);
  }
  state.steersAside = aside;
  updateComposerControls();
}
// The bootstrap's steers, after its history and live snapshot are drawn and before the frames it
// held are replayed: the steers the harness had not reported on when the snapshot was read. A
// set-aside steer that is listed goes back to the dock; any other has its outcome row somewhere in
// the thread, delivered or failed (spec SO1), drawn when that part is, and its own row goes. Nothing
// is inferred. `listed` null (the bootstrap failed) puts every set-aside steer back as it was.
function settleSteersAfterBootstrap(listed) {
  const aside = state.steersAside || [];
  state.steersAside = null;
  if (listed == null) {
    for (const entry of aside) {
      if (!entry.element) continue;
      dockSteerRow(entry.element);
      state.pendingInputs.set(entry.token, entry);
    }
    updateComposerControls();
    return;
  }
  const byId = new Map();
  for (const steer of listed) {
    if (steer && steer.input_id != null) byId.set(String(steer.input_id), steer);
  }
  const byToken = new Map();
  for (const steer of byId.values()) if (steer.request_id) byToken.set(String(steer.request_id), steer);
  for (const entry of aside) {
    // An entry still waiting for its `input_assigned` learns its id from its token.
    const steer = (entry.inputId && byId.get(entry.inputId)) || byToken.get(entry.token) || null;
    if (!steer || !entry.element) continue;
    const inputId = String(steer.input_id);
    if (state.echoedInputIds.has(inputId)) continue;   // its row is drawn
    entry.inputId = inputId;
    entry.element.dataset.inputId = inputId;
    dockSteerRow(entry.element);
    state.pendingInputs.set(entry.token, entry);
    byId.delete(inputId);
  }
  for (const steer of byId.values()) {
    if (state.echoedInputIds.has(String(steer.input_id))) continue;
    showPendingSteer(steer);
  }
  updateComposerControls();
}

function serverMessageThreadId(msg) {
  if (!msg) return null;
  if (msg.thread_id !== undefined && msg.thread_id !== null) return String(msg.thread_id);
  if (msg.error && msg.error.thread_id !== undefined && msg.error.thread_id !== null) {
    return String(msg.error.thread_id);
  }
  return null;
}
function isThreadScopedServerMessage(msg) {
  if (!msg) return false;
  switch (msg.type) {
    case "thread_state":
    case "thread_metadata_result":
    case "history_delta":
    case "live_turn_snapshot":
    case "running_tasks":
    case "event":
    case "input_assigned":
    case "bootstrap_complete":
    case "steer_pending":
      return true;
    case "request_state":
      return true;
    case "error":
      return serverMessageThreadId(msg) !== null;
    default:
      return false;
  }
}
function isCurrentThreadServerMessage(msg) {
  if (!isThreadScopedServerMessage(msg)) return true;
  const messageThreadId = serverMessageThreadId(msg);
  if (!messageThreadId || !state.threadId) return false;
  return messageThreadId === String(state.threadId);
}

function handleServer(msg, ws) {
  if (msg && msg.type === "pong") {
    handleWsPong(ws);
    return;
  }
  finishWsProbe(ws, "ws_probe_message");
  if (msg && msg.type === "thread_runtime_overview") {
    handleThreadRuntimeOverview(msg);
    return;
  }
  if (msg && msg.type === "thread_catalog_changed") {
    refreshKnownThreadLists();
    return;
  }
  if (msg && msg.type === "git_workspace_changed") {
    handleGitWorkspaceChanged(msg);
    return;
  }
  if (msg && msg.type === "thread_deletion_progress") {
    handleThreadDeletionProgress(msg);
    return;
  }
  if (!isCurrentThreadServerMessage(msg)) return;
  const messageType = msg && msg.type ? msg.type : "unknown";
  const renderStartedAtMs = browserNowMs();
  recordReconnectMessageReceived(ws, messageType);
  switch (msg.type) {
    case "thread_state": renderThreadState(msg, msg.active_turn); break;
    case "input_assigned": assignPendingInput(msg); break;
    case "steer_pending": receiveLiveEvent(msg); break;
    case "thread_metadata_result":
      applyThreadMetadata(msg);
      finishMetadataAction(msg.request_id);
      break;
    case "history_delta": renderHistoryDelta(msg); break;
    case "live_turn_snapshot": renderLiveTurnSnapshot(msg); break;
    case "running_tasks":
      if (Number(msg.revision) < state.runningTasksRevision) break;
      state.runningTasksRevision = Number(msg.revision) || 0;
      renderRunningCommandSnapshot(msg.tasks || []);
      // Running tasks is the last message of a resync; if the user was pinned to the bottom before
      // the in-flight turn was repainted, restore that now that everything has re-rendered.
      if (state.resyncStickBottom) { state.resyncStickBottom = false; keepTranscriptAtBottom(true); }
      break;
    case "event": receiveLiveEvent(msg); break;
    case "bootstrap_complete": endBootstrapHold(msg.through, msg.steers || []); break;
    case "request_state": handleRequestState(msg); break;
    case "error":
      // A bootstrap that failed sends no `bootstrap_complete`: let what it held through.
      if (state.bootstrapHold && String(msg.action || "").startsWith("subscribe")) endBootstrapHold(null, null);
      finishMetadataAction(msg.request_id);
      // A direct error names the send it answers by its token; fail exactly that input. One without
      // a token (`invalid_ws_message`) still fails by action, as before ids.
      if (msg.request_id != null) {
        const entry = state.pendingInputs.get(String(msg.request_id));
        // The code says whether the steer was recorded (spec SO4): `turn_steer_failed` only for
        // one the harness answered, whose outcome row settles it (failing it here too would draw
        // that row twice); any other code is a steer refused before it was recorded, which nothing
        // else will settle.
        const settledByItsRow = entry && entry.kind === "steer" && msg.code === "turn_steer_failed";
        if (!settledByItsRow) failPendingInput(entry);
      } else if (msg.action === "steer_input") {
        failPendingSteers(null);
      } else if (msg.action === "send_input") {
        failPendingUserMessage(null);
      }
      if (msg.code === "thread_read_only") {
        state.threadReadOnly = true;
        state.readOnlyMessage = msg.message || state.readOnlyMessage || "This thread is read-only.";
        if (!state.readOnlyProvider && state.currentModel) {
          state.readOnlyProvider = state.currentModel.provider;
        }
        updateReadOnlyBanner();
        syncModelOptionAvailability();
        updateComposerControls();
        break;   // the persistent banner replaces the transient toast
      }
      if (msg.action==="send_input") {
        setTurnActive(msg.code === "thread_turn_active");
      }
      if (msg.action==="interrupt") {
        state.interruptPending = false;
        resetTerminatingToolTasks();
        updateComposerControls();
      }
      if (msg.action==="compact_context") {
        state.compactPending = false;
        updateComposerControls();
      }
      if (msg.action==="terminate_command") resetTerminatingCommand(msg.process_id);
      if (msg.action==="server_request_response") resetResolvingServerRequests();
      if (msg.action==="approval_decision") resetResolvingApprovals();
      notice(msg.message||"error", msg.severity||"error");
      break;
  }
  recordReconnectMessageRendered(ws, messageType, renderStartedAtMs, msg);
  const metrics = wsReconnectDiagnostics(ws);
  // Once per socket: the running-task updates that keep arriving afterwards would otherwise log
  // it again each time and push older entries out of the bounded buffer.
  if (metrics && !metrics.resyncComplete && reconnectResyncComplete(metrics, messageType)) {
    recordReconnectDiagnostic(ws, "ws_resync_complete", {});
    metrics.resyncComplete = true;
  }
}

// ---- Live events against a bootstrap's snapshot (spec RS3) ----
// A bootstrap's history and live snapshot hold every event numbered through its `through`. Live
// events arrive on the same socket from the moment it subscribes, before, between and after the
// bootstrap's messages; drawn as they come, one could be wiped by the snapshot that follows, or end
// a turn the snapshot then shows running. So they wait until `bootstrap_complete`, and only those
// numbered above `through` are applied; a later one at or below it is already drawn.
// A subscribe bootstrap begins (its `thread_state`): hold live frames, and set this tab's steers
// aside for the transcript the bootstrap is about to rebuild (SP4).
function beginSubscribeBootstrap() {
  beginBootstrapHold();
  setSteersAsideForBootstrap();
}
function beginBootstrapHold() {
  if (!state.bootstrapHold) state.bootstrapHold = [];
}
function receiveLiveEvent(msg) {
  if (state.bootstrapHold) {
    state.bootstrapHold.push(msg);
    return;
  }
  const sequence = msg.sequence;
  if (sequence != null && state.sequenceFloor != null && Number(sequence) <= state.sequenceFloor) return;
  if (msg.type === "steer_pending") handleSteerPending(msg.steer);
  else handleEvent(msg.agent_event);
}
// `steers` null: the bootstrap failed, and its set-aside steers go back as they were.
function endBootstrapHold(through, steers) {
  const held = state.bootstrapHold || [];
  state.bootstrapHold = null;
  // Dropping a frame is safe only against a snapshot this tab drew. A failed bootstrap drew none,
  // and after a server restart the floor of the previous process would drop every new event
  // (RS1 numbers restart with the process), so it clears the floor instead.
  state.sequenceFloor = through != null ? Number(through) : null;
  settleSteersAfterBootstrap(steers);
  for (const msg of held) receiveLiveEvent(msg);
}

function handleThreadRuntimeOverview(overview) {
  const revision = Number(overview && overview.revision) || 0;
  if (revision < state.runtimeOverviewRevision) return;
  state.runtimeOverviewRevision = revision;
  const replacement = new Map();
  for (const summary of (overview && overview.threads) || []) {
    const tid = String(summary.thread_id || "");
    if (!tid) continue;
    const requests = summary.outstanding_requests || [];
    // The server lists both pending and responding requests. Only a pending one is waiting on the
    // user; a responding one has already been answered and must not raise a badge or notification.
    const waiting = requests.find(request => !request.responding);
    const turnState = summary.turn_state || { state:"idle" };
    // A command that outlived its turn keeps the thread working with no turn: it looks like one.
    const working = turnState.state !== "idle" || !!summary.command_running;
    let activity = null;
    if (waiting) {
      const approval = waiting.kind === "approval";
      activity = {
        kind: approval ? "approval_requested" : "server_request_received",
        active_turn: working,
        approval_id: approval ? waiting.request_id : null,
        server_request_id: approval ? null : waiting.request_id,
        summary: approval ? "Approval requested" : "Waiting for your input",
        source: "runtime_overview",
        unread: state.threadId ? String(state.threadId) !== tid : true
      };
    } else if (turnState.state === "persistence_blocked") {
      activity = { kind:"error", active_turn:true, summary:turnState.error || "Turn persistence blocked", source:"runtime_overview", unread:true };
    } else if (turnState.state === "active") {
      activity = { kind:"progress", active_turn:true, summary:"Turn running", source:"runtime_overview", unread:false };
    } else if (summary.command_running) {
      activity = { kind:"progress", active_turn:true, summary:"Command running", source:"runtime_overview", unread:false };
    }
    if (activity) {
      replacement.set(tid, activity);
      if (!knownThreadMeta(tid)) noteUnresolvedThread(tid);
    }
  }
  state.threadActivity = replacement;
  renderAllThreadActivityIndicators();
  renderSubagentsButton();
  for (const [tid, activity] of replacement) {
    if (activityWaitsOnUser(activity)) maybeNotifyWaitingRequest(tid, activity);
  }
}

function handleRequestState(requestState) {
  if (!requestState || requestState.request_id === undefined) return;
  const id = String(requestState.request_id);
  const revision = Number(requestState.revision || 0);
  const current = state.requestStates.get(id);
  if (current && Number(current.revision || 0) > revision) return;
  state.requestStates.set(id, requestState);
  const status = requestState.status;
  if (status === "resolved" || (status && status.status === "resolved")) {
    const resolution = requestState.resolution || (status && status.resolution) || {};
    if (resolution.kind === "approval") resolveApprovalRequest(id, resolution.decision);
    else resolveServerRequest(id);
    return;
  }
  const entry = state.pendingApprovals.get(id) || state.pendingServerRequests.get(id);
  if (!entry || !entry.msg) return;
  const responding = status === "responding" || (status && status.status === "responding");
  entry.msg.dataset.resolving = responding ? "true" : "false";
  entry.msg.querySelectorAll("button,input,select,textarea").forEach(el => el.disabled = responding);
}

function clearCompletedRequestState() {
  for (const [id, requestState] of state.requestStates) {
    const status = requestState && requestState.status;
    if (status === "resolved" || (status && status.status === "resolved")) {
      state.requestStates.delete(id);
    }
  }
  // Provider request IDs need only be unique while their request is alive. Do not let an answer
  // from the completed turn suppress a later turn that legitimately reuses the same native ID.
  state.answeredApprovalsById.clear();
  state.answeredServerRequests.clear();
}



// Undo a notification claim when the notification did not actually reach the user. Both records
// must be released together: leaving the session-scoped one set would silence every later replay of
// a request the user was never shown.
function releaseWaitingNotificationClaim(notificationKey) {
  state.notifiedRequests.delete(notificationKey);
  state.bootstrapNotifiedRequests.delete(notificationKey);
}

// Cross-thread activity the server replayed because we were not connected when it happened. Paints
// the badge exactly like a live event; notification is gated separately, because a reconnect is not
// news — see `maybeNotifyWaitingRequest`.


async function maybeNotifyWaitingRequest(tid, activity) {
  const notificationKey = waitingNotificationKey(tid, waitingRequestId(activity));
  if (!activityWaitsOnUser(activity) || !notificationKey) {
    recordNotificationDiagnostic("waiting_notify_skipped_invalid_call", { tid, activity });
    return;
  }
  recordNotificationDiagnostic("waiting_notify_received", {
    tid,
    request_id: waitingRequestId(activity),
    source: activity.source || "unknown",
    summary: activity.summary || ""
  });
  const focused = document.hasFocus ? document.hasFocus() : true;
  // With the viewer open the transcript is covered, so a request there would go unseen: notify as
  // for any other thread (the notification's click goes back to the thread, see
  // schedulePendingWaitingFocus).
  const viewerOpen = $("codeOverlay").classList.contains("open");
  if (document.visibilityState === "visible" && focused && String(tid) === String(state.threadId) && !viewerOpen) {
    recordNotificationDiagnostic("waiting_notify_suppressed_visible_current_thread", {
      tid,
      request_id: waitingRequestId(activity),
      source: activity.source || "unknown"
    });
    return;
  }
  if (!("Notification" in window)) {
    recordNotificationDiagnostic("waiting_notify_suppressed_unsupported", {
      tid,
      request_id: waitingRequestId(activity),
      source: activity.source || "unknown"
    });
    return;
  }
  if (Notification.permission !== "granted") {
    recordNotificationDiagnostic("waiting_notify_suppressed_permission", {
      tid,
      request_id: waitingRequestId(activity),
      source: activity.source || "unknown"
    });
    maybeNoticeNotificationPermission();
    return;
  }
  // A replayed request is not news. `notifiedRequests` cannot answer "have we ever alerted for
  // this?" because it is pruned on a 15s window, so a laptop resuming repeatedly would re-alert for
  // the same blocked approval. Track bootstrap alerts separately and permanently for this page
  // session: a reconnect stays silent, while a genuine reload starts a new session and re-alerts.
  if ((activity.source === "connect_bootstrap" || activity.source === "runtime_overview")
      && state.bootstrapNotifiedRequests.has(notificationKey)) {
    recordNotificationDiagnostic("waiting_notify_suppressed_replay", {
      tid,
      request_id: waitingRequestId(activity)
    });
    return;
  }
  const now = Date.now();
  pruneNotificationDedup(now);
  const notifiedAt = state.notifiedRequests.get(notificationKey);
  if (notifiedAt && now - notifiedAt < NOTIFICATION_DEDUP_MS) {
    recordNotificationDiagnostic("waiting_notify_suppressed_duplicate", {
      tid,
      request_id: waitingRequestId(activity),
      source: activity.source || "unknown",
      age_ms: now - notifiedAt
    });
    return;
  }
  // Claim the dedup key before any await. Two events can describe the same approval (the live
  // activity broadcast and the live-turn snapshot path), and with the refresh below between the
  // check above and the record after the notification, both would clear the gate and notify.
  // Every path that returns without notifying releases it again.
  state.notifiedRequests.set(notificationKey, now);
  state.bootstrapNotifiedRequests.add(notificationKey);
  // A sub-agent's very first approval routinely arrives before the browser has listed the thread
  // the server just materialized. Resolve it now rather than shipping an unattributable id prefix —
  // this notification is the only signal the user gets for a thread with no sidebar row.
  if (!threadMetaForId(tid)) await refreshKnownThreadLists();
  const meta = threadMetaForId(tid);
  const title = waitingNotificationLabel(meta, tid);
  const isSubagent = !!meta && meta.kind === "subagent";
  // Stable per-request tag: it dedups at the OS level and lets us close the notification by tag on
  // the service-worker path (where we never hold a Notification object) when the request resolves.
  const notificationTag = waitingNotificationTag(tid, waitingRequestId(activity));
  // The two kinds share the *state*, not the wording: telling someone an approval is needed when
  // the agent asked them a question sends them looking for a decision that does not exist.
  const needed = activity.kind === "approval_requested" ? "approval" : "input";
  const headline = isSubagent ? `Giskard: sub-agent ${needed} needed` : `Giskard: ${needed} needed`;
  let result;
  try {
    result = await showAppNotification(headline, {
      body: activity.summary ? `${title}: ${activity.summary}` : title,
      tag: notificationTag,
      renotify: true,
      requireInteraction: true,
      data: { threadId:tid, requestId:waitingRequestId(activity) }
    }, {
      kind: "waiting_request",
      tid,
      request_id: waitingRequestId(activity),
      source: activity.source || "unknown",
      tag: notificationTag
    });
  } catch (e) {
    releaseWaitingNotificationClaim(notificationKey);
    recordNotificationDiagnostic("waiting_notify_constructor_failed", {
      tid,
      request_id: waitingRequestId(activity),
      source: activity.source || "unknown",
      error: e && e.message ? e.message : String(e)
    });
    console.warn("Giskard notification failed", e);
    return;
  }
  if (!result) {
    releaseWaitingNotificationClaim(notificationKey);
    return;
  }
  // Desktop (constructor) notifications are tracked so we can close them on resolution and dispatch
  // their click; service-worker notifications are closed by tag and click via the worker postMessage.
  if (result.via === "constructor" && result.notification) {
    trackWaitingNotification(notificationKey, result.notification);
    result.notification.onclick = () => handleNotificationClick({ threadId: tid, requestId: waitingRequestId(activity) });
  }
  recordNotificationDiagnostic("waiting_notify_created", {
    tid,
    request_id: waitingRequestId(activity),
    source: activity.source || "unknown",
    title,
    tag: notificationTag,
    via: result.via
  });
}

// Show an OS notification, preferring the service worker (the only path that works on Chrome for
// Android) and falling back to the `Notification` constructor on desktop / where no worker is
// active. Returns a descriptor: `{ via: "service_worker", tag }` (clicks arrive via postMessage,
// closing is by tag) or `{ via: "constructor", notification }` (wire onclick / track for closing).
// Rejects if the fallback constructor throws (e.g. on Android with no worker) so callers can log it.
async function showAppNotification(title, options, diagnosticDetail) {
  diagnosticDetail = diagnosticDetail || {};
  const reg = await notificationRegistration();
  if (reg) {
    await reg.showNotification(title, options);
    recordNotificationDiagnostic("browser_notification_created", { ...diagnosticDetail, via: "service_worker" });
    return { via: "service_worker", tag: options && options.tag };
  }
  const notification = new Notification(title, options);
  recordNotificationDiagnostic("browser_notification_created", { ...diagnosticDetail, via: "constructor" });
  notification.onshow = () => recordNotificationDiagnostic("browser_notification_show", diagnosticDetail);
  notification.onerror = () => recordNotificationDiagnostic("browser_notification_error", diagnosticDetail);
  notification.onclose = () => {
    if (diagnosticDetail.kind === "waiting_request") {
      untrackWaitingNotification(
        waitingNotificationKey(diagnosticDetail.tid, diagnosticDetail.request_id),
        notification
      );
    }
    recordNotificationDiagnostic("browser_notification_close", diagnosticDetail);
  };
  return { via: "constructor", notification };
}

function pruneNotificationDedup(now) {
  now = now || Date.now();
  for (const [key, notifiedAt] of state.notifiedRequests) {
    if (now - notifiedAt >= NOTIFICATION_DEDUP_MS) state.notifiedRequests.delete(key);
  }
}

function waitingNotificationKey(tid, requestId) {
  const threadKey = tid === undefined || tid === null ? "" : String(tid);
  const requestKey = requestId === undefined || requestId === null ? "" : String(requestId);
  if (!threadKey || !requestKey) return "";
  return `${threadKey}:${requestKey}`;
}

// Stable OS notification tag for an approval — used to show, dedup, and (on the service-worker
// path) close the notification without holding a Notification object.
function waitingNotificationTag(tid, requestId) {
  return `giskard-waiting-${tid}-${requestId}`;
}

function trackWaitingNotification(key, notification) {
  if (!key || !notification) return;
  let notifications = state.waitingNotifications.get(key);
  if (!notifications) {
    notifications = new Set();
    state.waitingNotifications.set(key, notifications);
  }
  notifications.add(notification);
}

function untrackWaitingNotification(key, notification) {
  const notifications = state.waitingNotifications.get(key);
  if (!notifications) return;
  notifications.delete(notification);
  if (notifications.size === 0) state.waitingNotifications.delete(key);
}

function closeWaitingNotification(tid, requestId) {
  const key = waitingNotificationKey(tid, requestId);
  if (!key) return;
  // Service-worker notifications aren't held as objects: fetch them back by tag and close them.
  const reg = state.swRegistration;
  if (reg && typeof reg.getNotifications === "function") {
    const tag = waitingNotificationTag(tid, requestId);
    reg.getNotifications({ tag })
      .then((ns) => ns.forEach((n) => { try { n.close(); } catch {} }))
      .catch(() => {});
  }
  // Desktop (constructor) notifications are tracked objects.
  const notifications = state.waitingNotifications.get(key);
  if (!notifications) return;
  state.waitingNotifications.delete(key);
  for (const notification of notifications) {
    try {
      notification.close();
      recordNotificationDiagnostic("waiting_notify_closed", {
        tid,
        request_id: requestId
      });
    } catch (e) {
      recordNotificationDiagnostic("waiting_notify_close_failed", {
        tid,
        request_id: requestId,
        error: e && e.message ? e.message : String(e)
      });
    }
  }
}

function maybeNoticeNotificationPermission() {
  if (Notification.permission !== "default") return;
  const now = Date.now();
  if (now - state.lastNotificationPromptNoticeAt < NOTIFICATION_PROMPT_NOTICE_INTERVAL_MS) return;
  state.lastNotificationPromptNoticeAt = now;
  notice("Enable notifications from the sidebar alert button.", "warning");
}

// Name the thread a notification is about, whichever kind it is waiting on. A sub-agent's own title
// is often generic ("Sub-agent #2"), and it has no sidebar row to fall back on, so qualify it with
// the owning thread — an unattributable "3f2a91bc: Approval requested" says nothing about what is
// blocked.
function waitingNotificationLabel(meta, tid) {
  const fallback = String(tid).slice(0,8);
  if (!meta) return fallback;
  const title = meta.title || fallback;
  if (meta.kind !== "subagent" || !meta.parent_thread_id) return title;
  const parent = threadMetaForId(meta.parent_thread_id);
  return parent && parent.title ? `${title} (in ${parent.title})` : title;
}

async function focusWaitingRequest(tid, requestId) {
  window.focus();
  let meta = threadMetaForId(tid);
  if (!meta || !meta.pid) {
    // The thread may have been materialized after our last list load; one refresh is cheap and is
    // the difference between navigating to the blocked sub-agent and a dead-end notification.
    await refreshKnownThreadLists();
    meta = threadMetaForId(tid);
  }
  if (!meta || !meta.pid) {
    notice("That thread is not in the current project list.", "warning");
    return;
  }
  if (String(state.threadId) !== String(tid)) {
    await openThread(meta.pid, tid, meta.title, { focusRequestId:requestId });
  } else {
    state.pendingWaitingFocus = {
      threadId:String(tid),
      requestId:String(requestId),
      attempts:0
    };
    schedulePendingWaitingFocus();
  }
}

function notifyIncomingApproval(request, tid, opts) {
  opts = opts || {};
  if (!request || !request.id || !tid) {
    recordNotificationDiagnostic("incoming_approval_skipped_invalid_request", {
      tid,
      request_id: request && request.id ? String(request.id) : null
    });
    return;
  }
  maybeNotifyWaitingRequest(String(tid), {
    kind:"approval_requested",
    active_turn:true,
    approval_id:String(request.id),
    server_request_id:null,
    summary:approvalTitle(request),
    source:opts.source || "incoming_approval_request",
    unread:false
  });
}

// Resolve an approval's answer from either the live-session store (keyed by state) or the reload
// snapshot store (keyed by id, since a reload wiped the browser's state-key memory). Returns the
// answered entry ({ decision, ... }) or undefined. Single source of truth for the lookup order.
function answeredApprovalEntry(request) {
  if (!request || request.id === undefined || request.id === null) return undefined;
  return state.answeredApprovals.get(approvalStateKey(request))
    || state.answeredApprovalsById.get(String(request.id));
}
function isApprovalAnswered(request) {
  return !!answeredApprovalEntry(request);
}
function handleIncomingApprovalRequest(request, tid, opts) {
  opts = opts || {};
  // A reconnect snapshot replays already-answered approvals so their cards can be redrawn in the
  // resolved state. Those must not re-arm the waiting-on-you sidebar activity or fire a
  // notification — the user already answered them. Render the resolved card and stop.
  if (isApprovalAnswered(request)) {
    renderApprovalRequest(request);
    return;
  }
  recordNotificationDiagnostic("incoming_approval_request", {
    tid,
    request_id: request && request.id ? String(request.id) : null,
    source: opts.source || "unknown",
    notify: opts.notify !== false
  });
  if (opts.notify !== false) notifyIncomingApproval(request, tid, { source: opts.source });
  renderApprovalRequest(request);
}

function pendingMetadataOverlay(tid) {
  const threadId = String(tid || "");
  const overlay = {};
  for (const pending of state.pendingMetadataActions.values()) {
    if (pending.threadId === threadId) Object.assign(overlay, pending.overlay);
  }
  return overlay;
}

function pendingMetadataGroup(tid, group) {
  const threadId = String(tid || "");
  for (const pending of state.pendingMetadataActions.values()) {
    if (pending.threadId === threadId && pending.group === group) return true;
  }
  return false;
}

function nextRequestId() {
  if (globalThis.crypto && typeof globalThis.crypto.randomUUID === "function") {
    return globalThis.crypto.randomUUID();
  }
  return `${Date.now()}-${Math.random().toString(16).slice(2)}`;
}

function beginMetadataAction(group, overlay) {
  const requestId = nextRequestId();
  state.pendingMetadataActions.set(requestId, {
    threadId:String(state.threadId), group, overlay
  });
  renderCurrentThreadMetadata();
  return requestId;
}

function finishMetadataAction(requestId) {
  if (!requestId || !state.pendingMetadataActions.delete(String(requestId))) return false;
  renderCurrentThreadMetadata();
  return true;
}

function clearPendingMetadataActions() {
  if (!state.pendingMetadataActions.size) return;
  state.pendingMetadataActions.clear();
  renderCurrentThreadMetadata();
}

function syncDerivedThreadCommon(tid) {
  const threadId = String(tid || "");
  const authority = state.threadAuthorities.get(threadId);
  if (!authority || !authority.common) return;
  for (const [pid, threads] of state.projectThreads) {
    const index = threads.findIndex(t => String(t.id) === threadId);
    if (index < 0) continue;
    const next = threads.slice();
    next[index] = Object.assign({}, next[index], {
      title:authority.common.title,
      mode:authority.common.mode
    });
    state.projectThreads.set(pid, next);
    reindexProjectThreads(pid, next);
    renderProjectThreads(pid);
  }
  renderParentThreadButton();
  renderSubagentsButton();
  // The header's "Worktree of ‹owner›" names a thread whose title this may have changed.
  renderDiskButton();
}

function renderCurrentThreadMetadata() {
  if (!state.threadId || isDraftThread()) return;
  const threadId = String(state.threadId);
  const detail = composedThreadDetail(threadId);
  if (!detail) return;
  const effective = Object.assign({}, detail, pendingMetadataOverlay(threadId));
  setMode(knownMode(effective.mode) || "build");
  setPermissionPreset(effective.permission_preset || "ask_first");
  const currentModel = knownModel(effective.current_model);
  state.currentModelUnreported = attributionIsUnreported(effective.current_model);
  if (currentModel) {
    state.currentModel = currentModel;
    if (state.threadReadOnly) {
      if (!state.readOnlyProvider) {
        state.readOnlyProvider = currentModel.provider;
      }
    }
    if (projectModelCatalogReady()) syncModelControls();
    else renderModelSelect();
  } else if (state.currentModelUnreported) {
    // An agent-owned thread whose provider never named a model: say so rather than showing the
    // project default as though the thread were on it. The control is read-only here anyway.
    state.currentModel = null;
    renderModelSelect();
  }
  if (effective.title) setThreadTitle(effective.title);
  if (effective.tokens) renderTokens(effective.tokens);
  updateGauge(state.contextUsed, effective.context_window || 0);
  updateComposerControls();
}

function applyThreadMetadata(s, recoverConflict) {
  const identity = validThreadProjection("detail", s);
  if (recoverConflict && identity) {
    resetThreadAuthorityForDetailResync(identity.threadId);
  }
  const prior = s && composedThreadDetail(s.thread_id);
  const result = reconcileThreadProjection("detail", s);
  if (!result.accepted) {
    if (result.conflict && state.ws && state.ws.readyState === WebSocket.OPEN) {
      if (!state.pendingDetailConflictResyncs.has(result.threadId)) {
        state.pendingDetailConflictResyncs.add(result.threadId);
        resetThreadAuthorityForDetailResync(result.threadId);
        if (String(state.threadId || "") === result.threadId) {
          const request = { type:"subscribe", thread_id:result.threadId };
          if (state.newestPersistedTurnId) {
            request.since = state.newestPersistedTurnId;
            state.awaitingIncrementalResync = true;
            state.awaitingThreadResync = false;
          } else {
            state.awaitingThreadResync = true;
            state.awaitingIncrementalResync = false;
          }
          send(request);
        } else {
          state.pendingDetailConflictResyncs.delete(result.threadId);
        }
      }
    }
    return result;
  }
  if (recoverConflict) state.pendingDetailConflictResyncs.delete(result.threadId);
  const current = composedThreadDetail(result.threadId);
  if (state.threadReadOnly && state.readOnlyProvider && current && current.current_model &&
      current.current_model.provider !== state.readOnlyProvider &&
      (!prior || !prior.current_model ||
       prior.current_model.provider !== current.current_model.provider)) {
    state.threadReadOnly = false;
    state.readOnlyProvider = null;
    state.readOnlyMessage = null;
    updateReadOnlyBanner();
    notice(`Thread resumed under provider ${current.current_model.provider}.`);
  }
  if (result.commonValueChanged || result.equalRevision) syncDerivedThreadCommon(result.threadId);
  if (state.threadId && String(state.threadId) === result.threadId) {
    renderCurrentThreadMetadata();
  }
  return result;
}

function renderThreadState(s, activeTurn) {
  if (!s) return;
  const appliesBootstrap = Object.prototype.hasOwnProperty.call(s, "active_turn");
  const recoverConflict = appliesBootstrap &&
    state.pendingDetailConflictResyncs.has(String(s.thread_id || ""));
  const shouldResetTranscript = appliesBootstrap && state.awaitingThreadResync;
  // An incremental resync keeps the transcript. Remember whether the viewport was pinned to the
  // bottom now, before the in-flight turn is repainted, so we can restore that afterwards.
  if (appliesBootstrap && state.awaitingIncrementalResync) {
    state.resyncStickBottom = transcriptShouldStickToBottom();
  }
  if (appliesBootstrap) {
    state.awaitingInitialThreadState = false;
    state.awaitingThreadResync = false;
    beginSubscribeBootstrap();
  }
  applyThreadMetadata(s, recoverConflict);
  if (appliesBootstrap) {
    // Read by the history delta that follows: whether a pending send could still become a turn.
    state.threadActiveTurn = activeTurn;
    if (shouldResetTranscript) resetTranscriptForAuthoritativeSnapshot();
    releaseFirstTurnLockIfIdle(activeTurn);
  }
}

// The first turn of a draft thread is started over HTTP, before this thread's socket exists, so the
// composer locks optimistically (`firstTurnStartingThreadId`) with nothing on the wire yet to
// confirm the turn. Every other lock is released by something the socket delivers — `turn_completed`
// for a turn we watched, `error` for one that failed, a resync for one we missed. This one has no
// such release when the turn finishes *before* the socket attaches: its `turn_completed` was
// addressed to nobody and, the turn being over, no live snapshot follows to correct us. The
// composer would then stay locked until the thread is re-opened. The server's `active_turn` is the
// authority here — held from before the start request returned until the turn ends — so a `false`
// really does mean there is nothing left to wait for.
function releaseFirstTurnLockIfIdle(activeTurn) {
  if (activeTurn !== false) return;   // only an explicit "no turn is running" releases the lock
  if (!state.firstTurnStartingThreadId) return;
  if (String(state.firstTurnStartingThreadId) !== String(state.threadId)) return;
  state.firstTurnStartingThreadId = null;
  setTurnActive(false);
}
function resetTranscriptForAuthoritativeSnapshot() {
  const keepFirstTurnActive =
    state.firstTurnStartingThreadId &&
    state.threadId &&
    String(state.firstTurnStartingThreadId) === String(state.threadId);
  // Subscribe/resubscribe snapshots replay persisted history and any live turn from the server.
  // Clear transient browser-only rows first so fallback error/user bubbles cannot be appended
  // again, and so a missed turn_completed while suspended does not leave stale active-turn UI.
  $("transcript").innerHTML="";
  state.pendingInputs.clear();
  state.pendingOlder = false;
  state.loadingHistory = false;
  state.oldestTurnId = null;
  state.hasMoreHistory = false;
  state.autoFilledTurns = 0;
  state.partialTurn = null;
  state.loadingTurnItems = false;
  // The transcript is being rebuilt from an authoritative snapshot, so drop the in-flight stamp;
  // the incoming history page re-establishes the persisted high-water mark.
  state.currentRenderTurnId = null;
  state.interruptPending = false;
  state.compactPending = false;
  state.pendingLiveSnapshotReconcile = false;
  resetRenderState();
  if (keepFirstTurnActive) updateComposerControls();
  else setTurnActive(false);
}
const MODE_LABELS = { build:"Build", plan:"Plan" };
/* The `git_strategy` values `threads/start` accepts. This is the set the UI will send, so a strategy
   the server does not know must not reach it; the names the user reads are the row's own `<option>`
   elements. */
const GIT_STRATEGY_SHARED = "shared";
const GIT_STRATEGIES = new Set(["shared", "worktree"]);
const PERMISSION_PRESET_LABELS = {
  ask:"Ask first",
  read_only:"Ask first",
  ask_first:"Ask first",
  auto:"Auto approve",
  auto_approve:"Auto approve",
  full_access:"⚠ Full Access"
};
function normalizePermissionPreset(preset) {
  if (preset === "ask" || preset === "read_only") return "ask_first";
  if (preset === "auto") return "auto_approve";
  if (preset === "full_access") return "full_access";
  return preset || "ask_first";
}
// Summarise "mode · permissions" on the turn chip below the composer.
function updateTurnButton() {
  const btn = $("turnPickerBtn"); if (!btn) return;
  const mode = MODE_LABELS[state.mode] || "Build";
  const preset = PERMISSION_PRESET_LABELS[state.permissionPreset] || "Ask first";
  // The checkout choice is not summarised here: it has its own control on the Git row, which reads
  // its value outright, and repeating it would put the same fact in two places a hand's width apart.
  btn.querySelector(".mp-label").textContent = `${mode} · ${preset}`;
  renderGitStrategyControl();
}

/* The workspace choice belongs to a draft only: once a thread exists its workspace is fixed, so the
   control is absent rather than shown disabled. Every strategy but the shared checkout also needs a
   repository to branch from, and a workspace that is not one has no Git row to carry the control in
   the first place. */
function isDraftWorkspaceRepo() {
  return state.gitRepoByWorkspace.get(gitWorkspaceKey()) === true;
}

/* The control lives on the Git row, which is itself absent for a workspace that is not a repository
   — so "there is nothing to branch from" needs no wording here: there is no row to say it on, and no
   choice to make either. The two halves of the explanation land in different places, because they
   are needed at different moments: what the option *is* is the select's `title`, and what it would
   *cost* is printed under the row where a phone can read it. */
function renderGitStrategyControl() {
  const select = $("gitStrategySel");
  const warning = $("gitStrategyWarning");
  if (!select || !warning) return;
  const offered = isDraftThread() && isDraftWorkspaceRepo();

  select.hidden = !offered;
  select.title = offered ? gitStrategyHintText() : "";
  if (offered) select.value = state.draftGitStrategy;

  // Cleared as well as hidden: left in place it would be read out by the live region the next time
  // the row came back, describing a decision that is no longer on the table.
  const cost = offered ? gitStrategyWarningText() : "";
  warning.textContent = cost;
  warning.hidden = !cost;
}

/* What the option *is*. Short enough for a tooltip, and true whether or not anything is at stake. */
function gitStrategyHintText() {
  return state.draftGitStrategy === "worktree"
    ? "Starts from the last commit, on a branch of its own."
    : "Shares the project's working tree with every other thread.";
}

/* What the option would *cost*, which is why this one is printed rather than hovered: the row above
   shows the project's changed-file count at this moment, so saying nothing would let the user send
   expecting those changes to come along — and a tooltip cannot say it on a phone. Empty when there
   is nothing to lose, so the row stays quiet in the ordinary case. */
function gitStrategyWarningText() {
  if (state.draftGitStrategy !== "worktree") return "";
  return uncommittedCostText(gitDirtyCount(state.gitStatus));
}

/* The sentence itself, given a count — pure, so both of its readings can be checked without a
   working tree that happens to hold exactly that many changes. Empty when there is nothing to lose.
   The verb agrees with the count: "1 uncommitted change stay" reads as a typo at exactly the moment
   the sentence is asking to be trusted about what it will not carry across. */
function uncommittedCostText(dirty) {
  if (!dirty) return "";
  return dirty === 1
    ? "Your 1 uncommitted change stays in the project's checkout."
    : `Your ${dirty} uncommitted changes stay in the project's checkout.`;
}

function setDraftGitStrategy(strategy) {
  // Anything the server would reject is not worth holding: an unknown value here could only come
  // from a stale option, and defaulting to the shared checkout is the choice that changes nothing.
  state.draftGitStrategy = GIT_STRATEGIES.has(strategy) ? strategy : GIT_STRATEGY_SHARED;
  updateTurnButton();
}
function setMode(mode) {
  state.mode = mode === "plan" ? "plan" : "build";
  $("modeSel").value = state.mode;
  updateTurnButton();
}
function setPermissionPreset(preset) {
  state.permissionPreset = normalizePermissionPreset(preset);
  $("permissionPresetSel").value = state.permissionPreset;
  updateTurnButton();
}

// Render an authenticated HTTP history response, oldest-first.
function renderHistoryPage(msg) {
  // `older` marks a page fetched *above* what's already shown: a scroll-up HTTP request or an
  // open-time autofill top-up. The first (initial) page is the only one that is not `older`.
  const older = state.pendingOlder;
  state.pendingOlder = false;
  state.loadingHistory = false;
  state.hasMoreHistory = !!msg.has_more;
  const turns = msg.turns || [];
  if (turns.length) state.oldestTurnId = turns[0].id;   // turns are oldest-first
  // High-water cursor: the initial page ends at the newest persisted turn. Older pages are, by
  // definition, further back, so they must never lower this.
  if (!older && turns.length) state.newestPersistedTurnId = turns[turns.length - 1].id;
  state.autoFilledTurns = (state.autoFilledTurns || 0) + turns.length;
  // The gauge tracks current context occupancy. When a live turn is active it (and the thread_state
  // aggregates) own the gauge, so a staler value from the newest persisted turn must not clobber it.
  if (!older && !state.activeTurn) updateGaugeFromTurns(turns);

  // Every page renders into a detached container and is prepended above existing content, so the
  // live turn (rendered first, at the bottom) and any already-loaded history stay in place.
  const container = document.createElement("div");
  const prev = state.renderTarget;
  const prevTaskGroup = state.activeTaskGroup;
  state.renderTarget = container;
  state.activeTaskGroup = null;
  for (const turn of turns) renderPersistedTurn(turn);
  state.renderTarget = prev;
  state.activeTaskGroup = prevTaskGroup;

  const t = $("transcript");
  const heightBefore = t.scrollHeight;
  const anchor = t.firstChild;   // insert before current top-most content (or append if empty)
  while (container.firstChild) t.insertBefore(container.firstChild, anchor);
  // The page's last row now has content below it, so any note it left open is superseded.
  collapseSupersededReasoningRows(t);
  if (older) {
    // Preserve the viewport so it doesn't jump while older content is inserted (infinite scroll).
    t.scrollTop += t.scrollHeight - heightBefore;
  } else {
    // Initial page: reveal the newest content (the live turn, or the last persisted turn).
    t.scrollTop = t.scrollHeight;
  }

  // Item registration happens while rows are in the detached container above. Navigation must
  // wait until insertion so scrollIntoView can affect the transcript viewport.
  if (state.pendingTaskNavigation) fulfillPendingTaskIntent(state.pendingTaskNavigation);
  if (state.pendingTaskOpen) fulfillPendingTaskIntent(state.pendingTaskOpen);

  maybeAutoFillHistory();
}

// Incremental resync: the server sent only the turns that completed while we were disconnected
// (history-first, before the live snapshot). Completed turns are immutable, so we keep the existing
// transcript and append these new turns. If a live turn is still running, keep its old DOM visible
// until the live snapshot arrives; the snapshot handler removes and recreates the live block
// synchronously, avoiding a visible blank gap between the history-delta and live-snapshot messages.
function renderHistoryDelta(msg) {
  if (msg.reset) {
    state.awaitingIncrementalResync = false;
    state.resyncStickBottom = false;
    resetTranscriptForAuthoritativeSnapshot();
    renderHistoryPage({ turns:msg.turns || [], has_more:!!msg.has_more });
    return;
  }
  state.awaitingIncrementalResync = false;
  const turns = msg.turns || [];
  const liveId = state.activeTurn && state.currentRenderTurnId != null
    ? String(state.currentRenderTurnId)
    : null;
  const completedLiveTurn = !!(liveId && turns.some(turn => String(turn.id) === liveId));
  const { settledPrompt } = reconcilePendingInputsWithDelta(turns);
  // A prompt still waiting for its `input_assigned` when the socket dropped has no id to look for
  // (§6 of the input-ids plan): it keeps the old rule, that any completed turn settled it.
  const unassignedPrompt = pendingPromptInput();
  const completedPendingTurn = !liveId && !!unassignedPrompt && !unassignedPrompt.inputId &&
    turns.length > 0;

  if (completedLiveTurn || completedPendingTurn) {
    // The turn that was live, or still an optimistic pending row, completed while we were
    // disconnected, so there will be no live snapshot to replace it. Remove the stale live rows
    // before appending the persisted turn.
    reconcileInFlightTurn();
    state.pendingLiveSnapshotReconcile = false;
  } else {
    state.pendingLiveSnapshotReconcile = !!liveId || !!pendingPromptInput();
  }
  // `sendInput` marked a turn running. A prompt the delta settled or failed, with no live turn in
  // view, leaves nothing running that this tab knows of; a live snapshot that follows turns it
  // back on if another turn is.
  if (settledPrompt && !liveId) setTurnActive(false);

  // Append completed-since turns. If the old live turn is still visible, insert the persisted turns
  // immediately before that live block so transcript chronology stays correct until the snapshot
  // atomically replaces the live block.
  if (turns.length) {
    const container = document.createElement("div");
    const prev = state.renderTarget;
    const prevTaskGroup = state.activeTaskGroup;
    state.renderTarget = container;
    state.activeTaskGroup = null;
    for (const turn of turns) renderPersistedTurn(turn);
    state.renderTarget = prev;
    state.activeTaskGroup = prevTaskGroup;
    const t = $("transcript");
    const anchor = (!completedLiveTurn ? firstLiveTurnRow(liveId) : null) || transcriptEnd(t);
    while (container.firstChild) t.insertBefore(container.firstChild, anchor);
    collapseSupersededReasoningRows(t);
    state.newestPersistedTurnId = turns[turns.length - 1].id;   // advance the resume cursor
    updateGaugeFromTurns(turns);   // a live snapshot, if any, overrides this next
  }

  // If the user was pinned to the bottom before the repaint, keep them there. When the turn is
  // still running the live snapshot re-applies this after it renders; for an idle thread (no live
  // snapshot) this is the final position.
  if (state.resyncStickBottom) keepTranscriptAtBottom(true);
}

// Settle the pending prompts a reconnect's history delta answers, by id (spec IN5); the one reader
// of a persisted input id. A delta turn whose prompt is a pending send, or that holds its echo,
// settled it while the socket was down: the row goes, and the persisted turn about to be drawn
// shows that input in its place. A pending send no delta turn names, on a thread the bootstrap says
// is idle, never became a turn and is failed. While a turn runs it stays pending for that turn's
// `turn_started` or live snapshot, which both carry its id. Steers are not here: the bootstrap set
// them aside, and its `bootstrap_complete` settles them (SP4).
function reconcilePendingInputsWithDelta(turns) {
  dropDetachedPendingInputs();
  let settledPrompt = false;
  const promptIds = new Set();
  const echoedIds = new Set();
  for (const turn of turns) {
    if (turn.user_input && turn.user_input.input_id) promptIds.add(String(turn.user_input.input_id));
    for (const item of turn.items || []) {
      const p = item.payload || item;
      if (p.kind === "user_message" && p.input_id) echoedIds.add(String(p.input_id));
    }
  }
  for (const entry of Array.from(state.pendingInputs.values())) {
    if (entry.kind !== "prompt" || !entry.inputId) continue;
    if (promptIds.has(entry.inputId) || echoedIds.has(entry.inputId)) {
      state.pendingInputs.delete(entry.token);
      if (entry.element) entry.element.remove();
      settledPrompt = true;
    } else if (state.threadActiveTurn === false) {
      failPendingInput(entry);
      settledPrompt = true;
    }
  }
  updateComposerControls();
  return { settledPrompt };
}

// Remove the in-flight turn's DOM on an incremental resync. Completed turns are immutable and stay
// put; only the turn that was running when we disconnected can have changed, and the optimistic
// "pending" rows (a user bubble sent but never confirmed) are transient. Matching is by the
// per-turn `data-turn` stamp; removing a task-group wrapper takes its nested rows with it.
function reconcileInFlightTurn() {
  removeTurnRows("pending");
  const liveId = state.activeTurn && state.currentRenderTurnId != null
    ? String(state.currentRenderTurnId)
    : null;
  if (liveId) removeTurnRows(liveId);
  // The marker row went with the live rows; the snapshot that follows says again what it left out.
  state.partialTurn = null;
  state.loadingTurnItems = false;
  // The in-flight turn's rows are gone. Rebuild render bookkeeping from the rows that survived
  // (the DOM is the source of truth) so the live snapshot creates fresh rows for the removed turn
  // instead of deduping against stale maps or updating detached bodies.
  rebuildRenderTrackingFromDom();
  // Steers are not the live turn's rows: a bootstrap set its own aside, and one sent since waits
  // in the dock (SP4).
  for (const [token, entry] of Array.from(state.pendingInputs)) {
    if (entry.kind !== "steer") state.pendingInputs.delete(token);
  }
  state.currentRenderTurnId = null;
  setTurnActive(false);
  state.streamEl = null;
  state.streamItemId = null;
  breakTaskGroup();
}
function firstLiveTurnRow(liveId) {
  const t = $("transcript");
  if (!t) return null;
  for (const el of Array.from(t.children)) {
    if (!el.classList || !el.classList.contains("msg")) continue;
    if (el.dataset.turn === "pending" || (liveId && el.dataset.turn === liveId)) return el;
  }
  return null;
}
function rebuildRenderTrackingFromDom() {
  const t = $("transcript");
  const attached = (el) => !!(el && t && t.contains(el));
  const renderedItems = new Set();
  const renderedHarnessItems = new Set();
  const renderedBodies = new Map();

  if (t) {
    for (const row of t.querySelectorAll(".msg")) {
      const turn = row.dataset.turn || "";
      const body = row.querySelector(".body");
      for (const itemId of identityTokens(row.dataset.item)) {
        const key = scopedItemKey(turn, itemId);
        if (!key) continue;
        renderedItems.add(key);
        if (body) renderedBodies.set(key, body);
      }
      for (const harnessItemId of identityTokens(row.dataset.harnessItem)) {
        const key = scopedHarnessKey(turn, harnessItemId);
        if (!key) continue;
        renderedHarnessItems.add(key);
        if (body) renderedBodies.set(key, body);
      }
    }
  }

  state.renderedItemIds = renderedItems;
  state.renderedHarnessItemIds = renderedHarnessItems;
  state.renderedItemBodyByKey = renderedBodies;
  state.streamElsByItemId = new Map();
  state.itemKindsByItemId = new Map();

  for (const m of [state.commandBodyElsByItemId, state.commandMsgElsByItemId, state.toolBodyElsByItemId]) {
    for (const [key, el] of Array.from(m)) if (!attached(el)) m.delete(key);
  }

  const liveTaskIds = new Set(state.commandMsgElsByItemId.keys());
  for (const m of [
    state.commandPayloadsByItemId,
    state.endedCommandsByItemId,
    state.runningCommands,
    state.toolPayloadsByItemId,
    state.taskGroupsByItemId
  ]) {
    for (const key of Array.from(m.keys())) if (!liveTaskIds.has(key)) m.delete(key);
  }
  pruneKeySet(state.commandStopRequestedByItemId, liveTaskIds);

  for (const [groupId, group] of Array.from(state.taskGroupsById)) {
    if (!attached(group && group.el)) {
      state.taskGroupsById.delete(groupId);
      state.expandedTaskGroups.delete(groupId);
      state.manuallyToggledTaskGroups.delete(groupId);
      state.expandedTaskDetails.delete(groupId);
      continue;
    }
    group.itemOrder = group.itemOrder.filter(id => liveTaskIds.has(id));
    for (const key of Array.from(group.items.keys())) {
      if (!liveTaskIds.has(key)) group.items.delete(key);
    }
    const detailIds = expandedTaskDetailIds(groupId);
    pruneKeySet(detailIds, liveTaskIds);
    syncTaskGroupState(group);
  }
  if (state.selectedCommandId && !liveTaskIds.has(state.selectedCommandId)) {
    state.selectedCommandId = null;
  }

  for (const [id, entry] of Array.from(state.pendingApprovals)) {
    if (!attached(entry && entry.msg)) state.pendingApprovals.delete(id);
  }
  for (const [id, entry] of Array.from(state.pendingServerRequests)) {
    if (!attached(entry && entry.msg)) state.pendingServerRequests.delete(id);
  }
  const approvalKeys = new Set();
  if (t) {
    for (const row of t.querySelectorAll("[data-approval-state-key]")) {
      if (row.dataset.approvalStateKey) approvalKeys.add(row.dataset.approvalStateKey);
    }
  }
  state.renderedApprovalStateKeys = approvalKeys;
  renderRunningCommands();
}
function removeTurnRows(turnId) {
  const t = $("transcript");
  if (!t) return;
  // Snapshot into an array first: removing a task-group wrapper also detaches its nested `.msg`
  // children, and calling remove() on an already-detached node is a harmless no-op.
  for (const el of Array.from(t.querySelectorAll(".msg"))) {
    if (el.dataset.turn === turnId) el.remove();
  }
}

// After each history page lands, keep topping up (oldest-first, in small batches) until the
// transcript holds ~HISTORY_FILL_SCREENS viewports of scrollback, we run out of history, or we hit
// the safety cap. This reuses the scroll-up HTTP path, so pages arrive as `older` and are
// prepended without moving the viewport. Measuring pixels here is deliberate: only the browser
// knows how tall rendered turns are, so the server cannot page by screen.
function maybeAutoFillHistory() {
  if (state.renderTarget) return;   // never while rendering into a detached container
  if (state.taskHistoryLoading) return;
  const t = $("transcript");
  if (!t || !state.threadId) return;
  // The live turn's earlier items come first: older turns belong above them.
  if (state.partialTurn && state.partialTurn.hasMore) {
    if (state.loadingTurnItems) return;
    if (t.scrollHeight >= t.clientHeight * HISTORY_FILL_SCREENS) return;
    loadTurnItemsPage();
    return;
  }
  if (!state.hasMoreHistory || state.loadingHistory || !state.oldestTurnId) return;
  if ((state.autoFilledTurns || 0) >= HISTORY_FILL_MAX_TURNS) return;
  if (t.scrollHeight >= t.clientHeight * HISTORY_FILL_SCREENS) return;
  state.loadingHistory = true;
  state.pendingOlder = true;
  loadHistoryPage(state.oldestTurnId, HISTORY_FILL_BATCH, true);
}

async function loadHistoryPage(before, limit, older) {
  const view = captureActiveViewIdentity();
  const projectId = view.projectId;
  const threadId = view.threadId;
  if (!projectId || !threadId) return;
  state.loadingHistory = true;
  state.pendingOlder = !!older;
  const query = new URLSearchParams();
  if (before) query.set("before", before);
  if (limit) query.set("limit", String(limit));
  const suffix = query.toString() ? `?${query}` : "";
  try {
    const page = await api("GET", `/api/projects/${projectId}/threads/${threadId}/history${suffix}`);
    if (!activeViewIdentityIsCurrent(view)) return;
    renderHistoryPage(page);
  } catch (e) {
    if (!activeViewIdentityIsCurrent(view)) return;
    state.loadingHistory = false;
    state.pendingOlder = false;
    notice(`Could not load thread history: ${apiFailureMessage(e)}`, "error");
  }
}

// Render one persisted turn from history: its items, plus the user message and any failure that
// aren't captured as items. A turn that failed before producing output (e.g. a quota rejection)
// has no user_message item, so we render `user_input` directly; its `status.message` then explains
// why the message got no agent response — the record that a transient toast used to lose.
function renderPersistedTurn(turn) {
  breakTaskGroup();
  // Stamp this turn's rows with its id while rendering. Save/restore so rendering an older page
  // (prepended above) can't leave a stale id set for whatever renders next.
  const prevRenderTurnId = state.currentRenderTurnId;
  state.currentRenderTurnId = turn.id;
  const items = turn.items || [];
  // The turn's prompt is a delivered user message; a failed steer's row is not one (spec SO1).
  const hasUserItem = items.some(it => {
    const p = it.payload || it;
    return p.kind === "user_message" && !p.failure;
  });
  const inputText = persistedUserInputDisplayText(turn.user_input);
  const hasAttachments = !!(turn.user_input && (turn.user_input.attachments || []).length);
  if (!hasUserItem && inputText) {
    renderItemBody(bubble("user","you"), { kind:"user_message", text: inputText });
  }
  let replacedUserItem = false;
  for (const it of items) {
    const payload = it.payload || it;
    // The prompt's echo, not a failed steer's row (spec SO1).
    if (hasAttachments && !replacedUserItem && payload.kind === "user_message" && !payload.failure) {
      addItem(userMessageItemWithText(it, inputText), turn.id, true);
      replacedUserItem = true;
    } else {
      addItem(it, turn.id, true);
    }
  }
  const st = turn.status;
  if (st && (st.kind==="failed" || st.kind==="interrupted")) {
    errorBubble(st.message || (st.kind==="interrupted" ? "Turn interrupted." : "Turn failed."));
  }
  // Part of this turn's stored record could not be read. The server logged why; all the transcript
  // can honestly say is that what you are looking at may be missing something.
  if (turn.skipped_records > 0) noticeBubble(skippedRecordsNotice(turn.skipped_records));
  state.currentRenderTurnId = prevRenderTurnId;
  breakTaskGroup();
}
function skippedRecordsNotice(count) {
  const records = count === 1 ? "1 record" : count + " records";
  return records + " of this turn could not be read and were skipped; the turn may be incomplete.";
}

// A live turn's settled items older than its reconnect snapshot's tail (spec §13.6, LP4). The
// marker row sits under the turn's prompt; each page lands directly beneath it, since pages walk
// backwards and every page is older than the rows already below.
function turnGapRow(turnId) {
  const t = $("transcript");
  if (!t) return null;
  return Array.from(t.querySelectorAll(".msg.turn-gap")).find(
    row => String(row.dataset.turn || "") === String(turnId)
  ) || null;
}
function turnPromptRow(turnId) {
  const t = $("transcript");
  if (!t) return null;
  return Array.from(t.querySelectorAll(".msg.user")).find(
    row => String(row.dataset.turn || "") === String(turnId)
  ) || null;
}
function turnGapText(remaining) {
  return remaining === 1
    ? "1 earlier item in this turn is not shown"
    : `${remaining} earlier items in this turn are not shown`;
}
function renderTurnGapRow(partial) {
  const t = $("transcript");
  if (!t) return;
  const existing = turnGapRow(partial.turnId);
  if (existing) existing.remove();
  const row = document.createElement("div");
  row.className = "msg turn-gap";
  row.dataset.turn = partial.turnId;
  // Labelled like every row: the IDE and terminal appearances lay rows out as a role/body grid.
  const role = document.createElement("div");
  role.className = "role";
  role.textContent = "earlier";
  const body = document.createElement("div");
  body.className = "body";
  row.append(role, body);
  // Under the turn's prompt row, or as the turn's first row when it has none.
  const prompt = turnPromptRow(partial.turnId);
  const first = Array.from(t.querySelectorAll(".msg")).find(
    candidate => String(candidate.dataset.turn || "") === partial.turnId
  );
  if (prompt) prompt.after(row);
  else if (first) first.before(row);
  else t.insertBefore(row, transcriptEnd(t));
  const text = document.createElement("span");
  text.className = "turn-gap-text";
  text.textContent = turnGapText(partial.remaining);
  const actions = document.createElement("div");
  actions.className = "turn-gap-actions";
  const button = document.createElement("button");
  button.type = "button";
  button.textContent = "Load earlier items";
  button.addEventListener("click", () => loadTurnItemsPage());
  actions.append(button);
  body.append(text, actions);
}

async function loadTurnItemsPage() {
  const partial = state.partialTurn;
  if (!partial || !partial.hasMore || state.loadingTurnItems) return;
  const view = captureActiveViewIdentity();
  const projectId = view.projectId;
  const threadId = view.threadId;
  if (!projectId || !threadId) return;
  state.loadingTurnItems = true;
  const query = new URLSearchParams({ before: partial.oldestItemId });
  try {
    const page = await api(
      "GET",
      `/api/projects/${projectId}/threads/${threadId}/turns/${partial.turnId}/items?${query}`
    );
    if (!activeViewIdentityIsCurrent(view)) return;
    state.loadingTurnItems = false;
    // A reconnect rebuilt the live block while this page was in flight; its snapshot decides anew.
    if (state.partialTurn !== partial) return;
    renderTurnItemsPage(partial, page);
  } catch (e) {
    if (!activeViewIdentityIsCurrent(view)) return;
    state.loadingTurnItems = false;
    if (e && e.status === 404 && state.partialTurn === partial) {
      // Nothing left to page from (the turn or its cursor is gone). Drop the marker, or every
      // scroll to the top would retry this instead of paging older turns.
      const marker = turnGapRow(partial.turnId);
      if (marker) marker.remove();
      state.partialTurn = null;
    }
    notice(`Could not load earlier items: ${apiFailureMessage(e)}`, "error");
  }
}

function renderTurnItemsPage(partial, page) {
  const t = $("transcript");
  const marker = turnGapRow(partial.turnId);
  if (!t || !marker) {
    state.partialTurn = null;
    return;
  }
  const items = (page && page.items) || [];
  const hasMore = !!(page && page.has_more) && items.length > 0;
  const turnId = partial.turnId;
  // A sub-agent or orphan turn's prompt row is provisional, drawn from the snapshot's `user_input`.
  const prompt = turnPromptRow(turnId);
  const provisional = prompt && prompt.dataset.liveUserInput === "true" ? prompt : null;
  const promptBody = provisional && provisional.querySelector(":scope > .body");
  const container = document.createElement("div");
  const prevTarget = state.renderTarget;
  const prevTurnId = state.currentRenderTurnId;
  const prevTaskGroup = state.activeTaskGroup;
  state.renderTarget = container;
  state.currentRenderTurnId = turnId;
  state.activeTaskGroup = null;
  try {
    for (const item of items) {
      const p = item.payload || item;
      // The echo of a provisional prompt. `addItem` looks for that row in the render target, which
      // is the detached container here, so it would draw a second prompt; register the echo onto
      // the row the transcript already has instead. A user turn's echo rode along in the snapshot,
      // so a persisted page returning it is an ordinary upsert.
      const isPromptEcho = p.kind === "user_message" && !p.failure && promptBody && !isRenderedItem(item, turnId) &&
        (provisional.dataset.inputId && p.input_id
          ? p.input_id === provisional.dataset.inputId
          : p.text === provisional.dataset.copyText);
      if (isPromptEcho) {
        delete provisional.dataset.liveUserInput;
        registerRenderedItemBody(promptBody, item, turnId);
        markRenderedItem(item, turnId);
        continue;
      }
      addItem(item, turnId, true);
    }
    breakTaskGroup();
  } finally {
    state.renderTarget = prevTarget;
    state.currentRenderTurnId = prevTurnId;
    state.activeTaskGroup = prevTaskGroup;
  }

  const heightBefore = t.scrollHeight;
  // Rows land under the marker. With the marker above or inside the viewport they land above what
  // the reader is looking at, so the view moves down by their height, as for an older history page.
  // With the marker below it (the reader is up in older turns) they move nothing in view.
  const landsAboveView = marker.getBoundingClientRect().top < t.getBoundingClientRect().bottom;
  const anchor = marker.nextSibling;
  while (container.firstChild) t.insertBefore(container.firstChild, anchor);
  collapseSupersededReasoningRows(t);
  if (landsAboveView) t.scrollTop += t.scrollHeight - heightBefore;

  if (items.length) partial.oldestItemId = String(items[0].id);
  partial.remaining = Math.max(0, partial.remaining - items.length);
  partial.hasMore = hasMore;
  if (hasMore) {
    const text = marker.querySelector(".turn-gap-text");
    if (text) text.textContent = turnGapText(partial.remaining);
  } else {
    marker.remove();
    state.partialTurn = null;
  }

  if (state.pendingTaskNavigation) fulfillPendingTaskIntent(state.pendingTaskNavigation);
  if (state.pendingTaskOpen) fulfillPendingTaskIntent(state.pendingTaskOpen);

  // Keep topping up, as after a history page: the next items page while the screen is short and
  // the turn is partial, then older turns once it is whole.
  maybeAutoFillHistory();
}

// Load older history when the user scrolls near the top (H4/H6 infinite scroll).
function onTranscriptScroll() {
  const t = $("transcript");
  if (t.scrollTop < 80 && state.threadId && state.partialTurn && state.partialTurn.hasMore) {
    // The live turn's earlier items first; older turns only once the turn is complete.
    if (!state.loadingTurnItems) loadTurnItemsPage();
    return;
  }
  if (t.scrollTop < 80 && state.hasMoreHistory && !state.loadingHistory && state.oldestTurnId && state.threadId) {
    state.loadingHistory = true;
    state.pendingOlder = true;
    loadHistoryPage(state.oldestTurnId, null, true);
  }
}

function handleEvent(ev) {
  switch (ev.kind) {
    case "turn_started":
      state.firstTurnStartingThreadId = null;
      state.pendingLiveSnapshotReconcile = false;
      breakTaskGroup();
      state.streamEl = null;
      state.streamItemId = null;
      state.streamElsByItemId.clear();
      state.itemKindsByItemId.clear();
      clearPlanCard();   // a new turn starts a fresh plan
      // The live turn id equals its eventual persisted id, so adopt it now for row stamping and
      // upgrade any optimistic "pending" rows (the user bubble sent before the turn started). A
      // turn that names its prompt's input id restamps them only when that prompt is this tab's
      // (spec IN5): another tab's turn must not take this tab's pending send.
      state.currentRenderTurnId = ev.turn;
      if (ev.turn) {
        const prompt = ev.input_id ? pendingInputById(ev.input_id) : null;
        if (prompt && prompt.kind === "prompt") {
          prompt.turnId = String(ev.turn);
          if (prompt.element) prompt.element.dataset.turn = ev.turn;
        }
        if (!ev.input_id || (prompt && prompt.kind === "prompt")) {
          document.querySelectorAll('.msg[data-turn="pending"]').forEach(m => { m.dataset.turn = ev.turn; });
        }
      }
      renderLiveTurnUserInput(ev.turn, ev.user_input);
      setTurnActive(true);
      break;
    case "item_started":
      if (ev.item) {
        const key = scopedItemKey(ev.turn, ev.item.id);
        state.itemKindsByItemId.set(key, ev.item.kind);
        if (ev.item.kind==="command_execution" && ev.item.command) {
          startRunningCommand(ev.item, ev.turn);
        } else if (ev.item.kind==="tool_call" && ev.item.tool) {
          startToolCall(ev.item, ev.turn);
        }
      }
      break;
    case "item_delta":
      if (ev.delta && ev.delta.type==="text") {
        const key = scopedItemKey(ev.turn, ev.item_id);
        const kind = state.itemKindsByItemId.get(key);
        if (kind==="tool_call") appendToolProgress(ev.turn, ev.item_id, ev.delta.text);
        else appendStream(ev.turn, ev.delta.text, ev.item_id, ev.delta.type);
      }
      else if (ev.delta && ev.delta.type==="command_output") {
        if (!appendRunningCommandOutput(ev.turn, ev.item_id, ev.delta.chunk)) {
          appendStream(ev.turn, ev.delta.chunk, ev.item_id, ev.delta.type);
        }
      }
      break;
    case "item_completed":
      if (!finalizeStreamedItem(ev.item, ev.turn) && !addLateItemToItsTurn(ev.item, ev.turn)) {
        addItem(ev.item, ev.turn);
      }
      break;
    case "turn_usage_updated":
      // Only the turn being rendered may move the gauge. A late or replayed update for another
      // turn is ignored; turn_completed clears currentRenderTurnId for finished turns.
      if (ev.turn && ev.turn === state.currentRenderTurnId) {
        updateGaugeFromUsage(ev.usage, ev.context_window);
      }
      break;
    case "turn_completed":
      state.firstTurnStartingThreadId = null;
      // A prompt the turn never echoed was never taken in. A pending steer is not failed here: its
      // outcome is its own row, which may come later (spec SO4).
      if (ev.turn) failPendingPrompts(ev.turn, false);
      // This turn is now persisted; advance the high-water cursor and stop stamping rows to it.
      if (ev.turn) state.newestPersistedTurnId = ev.turn;
      state.currentRenderTurnId = null;
      updateGaugeFromUsage(ev.usage);
      state.streamEl=null;
      state.streamItemId=null;
      state.streamElsByItemId.clear();
      state.itemKindsByItemId.clear();
      detachRunningCommands();
      finishCompactPending();
      clearPlanCard();   // the plan ends with its turn
      setTurnActive(false);
      clearCompletedRequestState();
      breakTaskGroup();
      break;
    case "approval_requested":
      handleIncomingApprovalRequest(ev.request, ev.thread || state.threadId, {
        source: "agent_event_approval_requested"
      });
      break;
    case "server_request_received": {
      const serverRequestId = ev.request && ev.request.id ? String(ev.request.id) : null;
      // A reconnect snapshot replays every ServerRequestReceived, answered ones included. Those must
      // not re-arm the waiting-on-you activity or fire a notification — the user already answered
      // them. Mirrors the approval path's guard in `handleIncomingApprovalRequest`;
      // `renderServerRequest` settles the card into its resolved state from the same answered set.
      if (serverRequestId && state.answeredServerRequests.has(serverRequestId)) {
        renderServerRequest(ev.request);
        break;
      }
      renderServerRequest(ev.request);
      maybeNotifyWaitingRequest(String(ev.thread || state.threadId || ""), {
        kind:"server_request_received",
        active_turn:true,
        approval_id:null,
        server_request_id:serverRequestId,
        summary:"Waiting for your input",
        source:"agent_event_server_request_received",
        unread:false
      });
      break;
    }
    case "server_request_resolved": resolveServerRequest(ev.request_id); break;
    // Render errors as a persistent transcript entry (tied to the turn/message that caused them)
    // rather than a toast that vanishes — so looking back at a thread explains why a message got
    // no agent response. The matching failed turn is also persisted server-side (§7.1).
    case "error":
      if (state.firstTurnStartingThreadId) {
        state.firstTurnStartingThreadId = null;
        setTurnActive(false);
      }
      failPendingPrompts(ev.turn, true);   // resolve the optimistic bubble to a failed state
      errorBubble(errorText(ev.error));
      break;
    // A non-fatal advisory: show it as a warning, and do NOT fail the pending message — otherwise
    // the optimistic user bubble is cleared early and the real user_message item renders a duplicate.
    case "notice":
      noticeBubble(ev.message || "");
      break;
  }
}

// A persistent, transcript-anchored error entry (respects renderTarget for history prepends).
function errorBubble(message) {
  bubble("error","error").textContent = message || "error";
}
// A non-alarming, transcript-anchored warning entry.
function noticeBubble(message) {
  if (!message) return;
  bubble("notice","warning").textContent = message;
}
function errorText(e) {
  if (!e) return "error";
  if (typeof e === "string") return e;
  return e.message || e.detail || JSON.stringify(e);
}

function renderLiveTurnSnapshot(snap) {
  // Whether the reader is following the bottom, decided once for the whole replay. Measure before
  // the stale live block is removed below; an incremental resync measured before its history delta
  // shifted the content, and a full resync has just scrolled its history page to the bottom.
  const stick = state.resyncStickBottom || transcriptShouldStickToBottom();
  if (state.pendingLiveSnapshotReconcile) {
    state.pendingLiveSnapshotReconcile = false;
    // The snapshot's `turn_started` names the prompt that started the turn (spec IN1). If that is
    // this tab's pending send, its row survives the reconcile, put back where the replay starts,
    // so the replayed `turn_started` stamps it and the echo, now or later, confirms it by id.
    const started = (snap && snap.accumulated || []).find(ev => ev && ev.kind === "turn_started");
    const kept = started && started.input_id ? pendingInputById(started.input_id) : null;
    const keptPrompt = kept && kept.kind === "prompt" && kept.element ? kept : null;
    if (keptPrompt) keptPrompt.element.remove();
    reconcileInFlightTurn();
    if (keptPrompt) {
      $("transcript").insertBefore(keptPrompt.element, transcriptEnd($("transcript")));
      state.pendingInputs.set(keptPrompt.token, keptPrompt);
    }
  }
  if (snap && snap.turn_id) {
    state.firstTurnStartingThreadId = null;
    // Adopt the live turn id so its rows stamp correctly even if the accumulated events don't lead
    // with a turn_started (the turn_started handler will confirm the same id).
    state.currentRenderTurnId = snap.turn_id;
    renderLiveTurnUserInput(snap.turn_id, snap.user_input);
    setTurnActive(true);
  }
  // Seed answered approvals before replaying accumulated events: the buffer replays every
  // ApprovalRequested (answered ones included), and this reload wiped the in-memory answered state,
  // so without this the answered cards would render actionable again and re-answering errors.
  for (const answered of (snap.answered_approvals || [])) {
    if (answered && answered.request_id !== undefined && answered.request_id !== null) {
      state.answeredApprovalsById.set(String(answered.request_id), { decision: answered.decision });
    }
  }
  // Same reasoning for server requests: `accumulated` replays every ServerRequestReceived, and a
  // harness's resolved event may be late or never arrive, so without this an answered request
  // renders actionable again and re-answering routes a stale id to the harness.
  for (const answered of (snap.answered_server_requests || [])) {
    if (answered !== undefined && answered !== null) state.answeredServerRequests.add(String(answered));
  }
  // A replay is one burst of rows, so measuring and scrolling per event only forces a layout per
  // event. Measure once above, and scroll once below if the reader was following the bottom.
  try {
    state.replayingLiveSnapshot = true;
    state.replayStickBottom = stick;
    state.replayReasoningRows = new Set();
    for (const ev of (snap.accumulated||[])) handleEvent(ev);
    // Then re-assert what the turn is still waiting on the user for, approvals first. The replay
    // above already drew these cards, but later events speak for the thread too — an `error` in
    // particular overwrites the thread's activity and clears the active turn. Whatever is still
    // outstanding gets the last word, so a turn blocked on an approval that then errored still
    // reads as waiting on the user rather than "errored, idle". A turn can be blocked on several
    // approvals at once, so every unanswered approval is re-armed, not just one.
    for (const approval of outstandingApprovals(snap)) {
      handleIncomingApprovalRequest(approval, snap.thread_id || state.threadId, {
        source: "live_turn_snapshot_outstanding_approval"
      });
    }
    for (const request of outstandingServerRequests(snap)) {
      renderServerRequest(request);
    }
    // A note still streaming gets its summary and open state once, now that every row it may sit
    // above exists. A completed note (it has `copyText`) was already settled by its completion.
    for (const row of state.replayReasoningRows) {
      const body = row.querySelector(":scope > .body");
      if (row.isConnected && body && row.dataset.copyText == null) applyReasoningRow(row, body.textContent);
    }
  } finally {
    state.replayingLiveSnapshot = false;
    state.replayReasoningRows = null;
  }
  // After the replay, because a user turn's prompt row is its echo item, which only exists once
  // the riders have replayed. The marker goes directly under it.
  if (snap && snap.turn_id && snap.omitted && snap.omitted.before) {
    state.partialTurn = {
      turnId: String(snap.turn_id),
      oldestItemId: String(snap.omitted.before),
      remaining: Number(snap.omitted.count) || 0,
      hasMore: true,
    };
    renderTurnGapRow(state.partialTurn);
    // The history page that preceded this snapshot ran the autofill while no turn was partial, so
    // it could only page older turns. Now the live turn's items come first; on a screen already
    // full this does nothing. The page it may fetch lands after the scroll below.
    maybeAutoFillHistory();
  }
  if (stick) scrollTranscriptToBottom();
}

// Every approval the replayed turn is still waiting on the user for, oldest first. An approval is
// outstanding unless the user already answered it (named in `snap.answered_approvals`). A re-sent
// id is the same approval with a fresher payload, so the latest occurrence wins and the order is
// the first occurrence of each id.
function outstandingApprovals(snap) {
  const answered = new Set();
  for (const a of (snap.answered_approvals || [])) {
    if (a && a.request_id !== undefined && a.request_id !== null) answered.add(String(a.request_id));
  }
  const order = [];
  const latest = new Map();
  for (const ev of (snap.accumulated || [])) {
    if (!ev || ev.kind !== "approval_requested") continue;
    const request = ev.request;
    const id = request && request.id !== undefined && request.id !== null ? String(request.id) : null;
    if (!id) continue;
    if (!latest.has(id)) order.push(id);
    latest.set(id, request);
  }
  return order
    .map(id => latest.get(id))
    .filter(request => request && !answered.has(String(request.id)));
}

// Every server request the replayed turn is still waiting on the user for, oldest first. A
// request leaves the outstanding set when the user answered it (named in
// `snap.answered_server_requests`) or when the harness closed it (`server_request_resolved` in
// `accumulated`). A re-sent id is the same request with a fresher payload, so the latest
// `server_request_received` wins and the order is the first occurrence of each id.
function outstandingServerRequests(snap) {
  const answered = new Set();
  for (const id of (snap.answered_server_requests || [])) {
    if (id !== undefined && id !== null) answered.add(String(id));
  }
  // A `Map` keeps arrival order (iterating a Map yields entries in insertion order). `set` on
  // receive updates the payload in place when the id is already present, or appends it when it is
  // new; `delete` on resolve drops it. A re-sent id after a resolution re-inserts at the end, so a
  // reopen moves to the back rather than keeping its first-seen position. Mirrors
  // `pending_server_requests` on the server.
  const pending = new Map();
  for (const ev of (snap.accumulated || [])) {
    if (!ev || !ev.kind) continue;
    if (ev.kind === "server_request_received") {
      const request = ev.request;
      const id = request && request.id !== undefined && request.id !== null ? String(request.id) : null;
      if (!id) continue;
      pending.set(id, request);
    } else if (ev.kind === "server_request_resolved") {
      const id = ev.request_id !== undefined && ev.request_id !== null ? String(ev.request_id) : null;
      if (id) pending.delete(id);
    }
  }
  return Array.from(pending.values())
    .filter(request => request && !answered.has(String(request.id)));
}

function renderLiveTurnUserInput(turnId, userInput) {
  const text = persistedUserInputDisplayText(userInput);
  if (!turnId || !text) return;
  const exists = Array.from(document.querySelectorAll(".msg.user")).some(
    row => row.dataset && String(row.dataset.turn || "") === String(turnId)
  );
  if (exists) return;
  const body = bubble("user","you");
  body.parentElement.dataset.liveUserInput = "true";
  if (userInput && userInput.input_id) body.parentElement.dataset.inputId = userInput.input_id;
  markAttachmentUserInput(body.parentElement, userInput && userInput.attachments);
  renderItemBody(body, { kind:"user_message", text });
}

function provisionalUserBodyForTurn(turnId) {
  const target = renderTarget();
  return Array.from(target.querySelectorAll(".msg.user[data-live-user-input='true'] .body")).find(
    body => body.parentElement && String(body.parentElement.dataset.turn || "") === String(turnId || "")
  ) || null;
}

function isSyntheticSubagentPrompt(item) {
  return !!(item && String(item.harness_item_id || "").startsWith("subagent_prompt:"));
}

// A new item for a turn that already ended (a backgrounded sub-agent's outcome row, which the
// server amends into the delegating turn) joins that turn's rows rather than the end of the
// transcript, where it would be stamped with whatever turn renders now, or "pending". Returns false,
// leaving it to the usual path, for the live turn's items, an item already rendered (upserted in
// place), and a turn with no row on screen (an item ahead of its turn_started, or a turn paged out).
function addLateItemToItsTurn(item, turnId) {
  const turn = idKey(turnId);
  if (!turn || turn === idKey(state.currentRenderTurnId) || state.renderTarget) return false;
  if (isRenderedItem(item, turnId)) return false;
  const t = $("transcript");
  const rows = Array.from(t.children).filter(row =>
    row.classList && row.classList.contains("msg") && String(row.dataset.turn || "") === turn
  );
  const last = rows[rows.length - 1];
  if (!last) return false;
  // Rendered as a history page is: into a detached container, stamped with its own turn, without
  // touching the live turn's task group.
  const followBottom = transcriptShouldStickToBottom();
  const container = document.createElement("div");
  const prevTarget = state.renderTarget;
  const prevTurnId = state.currentRenderTurnId;
  const prevTaskGroup = state.activeTaskGroup;
  state.renderTarget = container;
  state.currentRenderTurnId = turnId;
  state.activeTaskGroup = null;
  try {
    addItem(item, turnId);
  } finally {
    state.renderTarget = prevTarget;
    state.currentRenderTurnId = prevTurnId;
    state.activeTaskGroup = prevTaskGroup;
  }
  const anchor = last.nextSibling;
  while (container.firstChild) t.insertBefore(container.firstChild, anchor);
  // As appendBubble does for a row at the end: a note with rows below it folds, and a reader at the
  // bottom stays there.
  collapseSupersededReasoningRows(t);
  keepTranscriptAtBottom(followBottom);
  return true;
}

function placeRowFirstInTurn(row, turnId) {
  const target = row && row.parentElement;
  if (!target || !turnId) return;
  const first = Array.from(target.children).find(candidate =>
    candidate !== row && candidate.classList && candidate.classList.contains("msg") &&
    String(candidate.dataset.turn || "") === String(turnId)
  );
  if (first) target.insertBefore(row, first);
}

function renderApprovalRequest(request) {
  if (!request || !request.id) return;
  const id = String(request.id);
  const stateKey = approvalStateKey(request);
  if (state.pendingApprovals.has(id) || state.renderedApprovalStateKeys.has(stateKey)) return;
  // An answer may be keyed by state (live session) or by id (reload snapshot, where the browser's
  // stateKey memory is gone and the server tells us which ids were already answered).
  const answered = answeredApprovalEntry(request);
  const body = bubble("approval","approval");
  const msg = body.parentElement;
  msg.dataset.approvalId = id;
  msg.dataset.approvalStateKey = stateKey;
  if (state.threadId) msg.dataset.threadId = state.threadId;
  state.renderedApprovalStateKeys.add(stateKey);
  if (!answered) state.pendingApprovals.set(id, { msg, request, stateKey });

  const title = document.createElement("div");
  title.className = "approval-title";
  title.textContent = approvalTitle(request);
  body.append(title);

  const reason = (request.reason || "").trim();
  if (reason) {
    const reasonEl = document.createElement("div");
    reasonEl.textContent = reason;
    body.append(reasonEl);
  }

  const detail = approvalDetail(request);
  if (detail) {
    const detailEl = document.createElement("div");
    detailEl.className = "approval-detail";
    detailEl.textContent = detail;
    body.append(detailEl);
  }
  renderApprovalMetadata(body, request.metadata || []);

  if (answered) {
    applyApprovalDecision(msg, answered.decision);
    return;
  }

  const actions = document.createElement("div");
  actions.className = "approval-actions";
  const available = new Set(request.available || []);
  addApprovalButton(actions, id, "accept", "Accept", "primary", available);
  addApprovalButton(actions, id, "accept_for_session", "Session", "session", available);
  addApprovalButton(actions, id, "decline", "Decline", "danger", available);
  addApprovalButton(actions, id, "cancel", "Cancel", "", available);
  body.append(actions);
  const authoritative = state.requestStates.get(id);
  if (authoritative) handleRequestState(authoritative);
  schedulePendingWaitingFocus();
}

// A notification click targets whatever the thread is waiting for, so look in both card kinds.
function waitingRequestRowById(id) {
  if (!id) return null;
  const target = String(id);
  return Array.from(document.querySelectorAll("[data-approval-id],[data-server-request-id]"))
    .find(el => String(el.dataset.approvalId || el.dataset.serverRequestId) === target) || null;
}

function schedulePendingWaitingFocus() {
  const pending = state.pendingWaitingFocus;
  if (!pending || !pending.requestId) return;
  if (!state.threadId || String(state.threadId) !== String(pending.threadId)) return;
  const row = waitingRequestRowById(pending.requestId);
  if (row) {
    state.pendingWaitingFocus = null;
    closeCodeOverlay();
    row.scrollIntoView({ block:"center", behavior:"smooth" });
    row.classList.add("waiting-target");
    row.setAttribute("tabindex", "-1");
    row.focus({ preventScroll:true });
    setTimeout(() => row.classList.remove("waiting-target"), 5000);
    return;
  }
  pending.attempts = (pending.attempts || 0) + 1;
  if (pending.attempts > 40) {
    state.pendingWaitingFocus = null;
    notice("That request is no longer pending.", "warning");
    return;
  }
  setTimeout(schedulePendingWaitingFocus, 150);
}

function approvalTitle(request) {
  const kind = request.kind || {};
  if (kind.kind==="command_execution") return "Run command?";
  if (kind.kind==="file_change") return "Apply file changes?";
  if (kind.kind==="permission") return "Grant permissions?";
  if (kind.kind==="mcp_tool_call") return "Run MCP tool?";
  return "Approval required";
}
function approvalDetail(request) {
  const kind = request.kind || {};
  if (kind.kind==="command_execution") {
    return kind.command || "(empty command)";
  }
  if (kind.kind==="file_change") {
    if (!kind.path) return "File list was not provided by the harness.";
    return [kind.change, kind.path].filter(Boolean).join(" ");
  }
  if (kind.kind==="permission") return kind.detail || "";
  if (kind.kind==="mcp_tool_call") {
    const server = kind.server ? `${kind.server}:` : "";
    return `${server}${kind.tool_name || ""}`;
  }
  return hasMeaningfulJson(kind) ? JSON.stringify(kind) : "";
}
function renderApprovalMetadata(body, metadata) {
  if (!Array.isArray(metadata) || !metadata.length) return;
  const list = document.createElement("div");
  list.className = "approval-metadata";
  let added = false;
  for (const item of metadata) {
    const row = approvalMetadataRow(item || {});
    if (!row) continue;
    list.append(row);
    added = true;
  }
  if (added) body.append(list);
}
function approvalMetadataRow(item) {
  const labelText = item.label || approvalMetadataDefaultLabel(item.kind);
  const value = approvalMetadataValue(item);
  if (!value) return null;
  const row = document.createElement("div");
  row.className = "approval-meta-row";
  const label = document.createElement("div");
  label.className = "approval-meta-label";
  label.textContent = labelText;
  const body = document.createElement("div");
  body.className = "approval-meta-value";
  if (item.kind === "path" && item.source_link) body.append(makePathLink(item.path || "", value, null));
  else body.textContent = value;
  row.append(label, body);
  return row;
}
function approvalMetadataDefaultLabel(kind) {
  if (kind === "path") return "Path";
  if (kind === "host") return "Host";
  return "Detail";
}
function approvalMetadataValue(item) {
  if (item.kind === "path") return String(item.path || "");
  if (item.kind === "host") return approvalHostValue(item);
  if (item.kind === "text") return String(item.value || "");
  return "";
}
function approvalHostValue(item) {
  const host = String(item.host || "");
  if (!host) return "";
  let value = "";
  if (item.protocol) value += `${item.protocol}://`;
  value += host;
  if (item.port !== undefined && item.port !== null) value += `:${item.port}`;
  if (item.target) value += ` (${item.target})`;
  return value;
}
function addApprovalButton(container, id, decision, label, cls, available) {
  if (available.size && !available.has(decision)) return;
  const btn = document.createElement("button");
  btn.type = "button";
  if (cls) btn.className = cls;
  btn.textContent = label;
  btn.onclick = () => respondApproval(id, decision);
  container.append(btn);
}
function respondApproval(id, decision) {
  const entry = state.pendingApprovals.get(id);
  if (!entry) return;
  const msg = entry.msg;
  msg.querySelectorAll("button").forEach(btn => btn.disabled = true);
  const threadId = (entry.request && entry.request.thread_id) || msg.dataset.threadId || state.threadId;
  if (!send({ type:"approval_decision", thread_id:threadId, request_id:id, decision })) {
    msg.querySelectorAll("button").forEach(btn => btn.disabled = false);
    notice(`Approval response not sent: WebSocket is ${state.wsStatus}.`, "error");
    return;
  }
  msg.dataset.resolving = "true";
}
function resolveApprovalRequest(id, decision) {
  if (id === undefined || id === null || String(id) === "") return;
  id = String(id);
  const entry = state.pendingApprovals.get(id);
  const msg = entry ? entry.msg : waitingRequestRowById(id);
  const tid = entry && entry.request && entry.request.thread_id
    ? entry.request.thread_id
    : (msg && msg.dataset.threadId ? msg.dataset.threadId : state.threadId);
  closeWaitingNotification(tid, id);
  if (entry) {
    state.answeredApprovals.set(entry.stateKey || (msg && msg.dataset.approvalStateKey) || approvalStateKey(id), {
      request: entry.request,
      decision
    });
  }
  state.pendingApprovals.delete(id);
  if (msg) applyApprovalDecision(msg, decision);
}
function approvalStateKey(requestOrId) {
  if (requestOrId && typeof requestOrId === "object") {
    return [
      state.threadId || "",
      String(requestOrId.id || ""),
      JSON.stringify(requestOrId.kind || {}),
      String(requestOrId.reason || ""),
      JSON.stringify(requestOrId.metadata || [])
    ].join("\n");
  }
  return `${state.threadId || ""}\n${String(requestOrId || "")}`;
}
function applyApprovalDecision(msg, decision) {
  if (!msg) return;
  msg.classList.add("resolved");
  msg.classList.remove("decision-accept", "decision-session", "decision-decline", "decision-cancel");
  msg.classList.add(approvalDecisionClass(decision));
  msg.querySelectorAll(".approval-actions").forEach(el => el.remove());
  const title = msg.querySelector(".approval-title");
  if (title && !title.dataset.baseTitle) title.dataset.baseTitle = title.textContent || "";
  if (title) title.textContent = `${approvalDecisionLabel(decision)}: ${title.dataset.baseTitle || "Approval"}`;
  const body = msg.querySelector(".body");
  if (!body) return;
  let status = body.querySelector(".approval-result");
  if (!status) {
    status = document.createElement("div");
    status.className = "approval-result";
    body.append(status);
  }
  status.textContent = `Decision: ${approvalDecisionLabel(decision)}`;
}
function approvalDecisionClass(decision) {
  if (decision==="accept") return "decision-accept";
  if (decision==="accept_for_session") return "decision-session";
  if (decision==="decline") return "decision-decline";
  if (decision==="cancel") return "decision-cancel";
  return "decision-cancel";
}
function approvalDecisionLabel(decision) {
  if (decision==="accept_for_session") return "Session";
  return decision.charAt(0).toUpperCase() + decision.slice(1);
}
function renderServerRequest(request) {
  if (!request || !request.id) return;
  const id = String(request.id);
  if (state.pendingServerRequests.has(id)) return;
  const body = bubble("server-request","request");
  const msg = body.parentElement;
  msg.dataset.serverRequestId = id;
  if (state.threadId) msg.dataset.threadId = state.threadId;
  state.pendingServerRequests.set(id, { msg, request });

  const title = document.createElement("div");
  title.className = "server-request-title";
  title.textContent = serverRequestTitle(request);
  body.append(title);

  const prompt = serverRequestPrompt(request);
  if (prompt) {
    const promptEl = document.createElement("div");
    promptEl.textContent = prompt;
    body.append(promptEl);
  }

  const detail = serverRequestDetail(request);
  if (detail) {
    const detailEl = document.createElement("div");
    detailEl.className = "server-request-detail";
    detailEl.textContent = detail;
    body.append(detailEl);
  }

  const method = String(request.method || "");
  if (method === "item/tool/requestUserInput" || method === "claude/ask_user_question") renderToolUserInputRequest(body, id, request);
  else if (method === "mcpServer/elicitation/request") renderMcpElicitationRequest(body, id, request);
  else if (method === "item/tool/call") renderDynamicToolCallRequest(body, id, request);
  else if (method === "account/chatgptAuthTokens/refresh") {
    renderUnsupportedServerRequest(body, id, request, "Giskard cannot refresh ChatGPT auth tokens.");
  }
  else if (method === "attestation/generate") {
    renderUnsupportedServerRequest(body, id, request, "Giskard cannot generate client attestation tokens.");
  }
  else renderUnknownServerRequest(body, id, request);

  // Built the card, now settle it: a request answered before this page load exists only as a
  // replayed `ServerRequestReceived`, so it must not come back actionable.
  if (state.answeredServerRequests.has(id)) resolveServerRequest(id);
  else {
    const authoritative = state.requestStates.get(id);
    if (authoritative) handleRequestState(authoritative);
  }
}
function resolveServerRequest(id) {
  id = String(id || "");
  const entry = state.pendingServerRequests.get(id);
  if (!entry) return;
  entry.msg.classList.add("resolved");
  entry.msg.querySelectorAll("button,input,select,textarea").forEach(el => el.disabled = true);
  const body = entry.msg.querySelector(".body");
  if (body && !entry.msg.dataset.resolvedLabel) {
    const status = document.createElement("div");
    status.className = "meta";
    status.textContent = "Resolved";
    body.append(status);
  }
  state.pendingServerRequests.delete(id);
}
function resetResolvingApprovals() {
  for (const { msg } of state.pendingApprovals.values()) {
    if (msg.dataset.resolving !== "true") continue;
    msg.dataset.resolving = "false";
    msg.querySelectorAll("button,input,select,textarea").forEach(el => el.disabled = false);
  }
}
function resetResolvingServerRequests() {
  for (const { msg } of state.pendingServerRequests.values()) {
    if (msg.dataset.resolving !== "true") continue;
    msg.dataset.resolving = "false";
    msg.querySelectorAll("button,input,select,textarea").forEach(el => el.disabled = false);
    const status = msg.querySelector(".server-request-sent");
    if (status) status.remove();
  }
}
function serverRequestTitle(request) {
  const method = String(request.method || "");
  if (method === "item/tool/call") return "Tool call needs a browser response";
  if (method === "item/tool/requestUserInput" || method === "claude/ask_user_question") return "Agent needs your answer";
  if (method === "mcpServer/elicitation/request") return "MCP server needs input";
  return "Harness server request";
}
function serverRequestPrompt(request) {
  const p = objectValue(request.params);
  return stringValue(p.message) || stringValue(p.reason) || stringValue(p.prompt) || "";
}
function serverRequestDetail(request) {
  const method = String(request.method || "");
  const p = objectValue(request.params);
  if (method === "item/tool/call") {
    const ns = stringValue(p.namespace);
    const name = stringValue(p.tool) || "tool";
    return `${ns ? ns + ":" : ""}${name}`;
  }
  if (method === "item/tool/requestUserInput" || method === "claude/ask_user_question") {
    const n = Array.isArray(p.questions) ? p.questions.length : 0;
    return n ? `${n} question${n===1 ? "" : "s"}` : "";
  }
  if (method === "mcpServer/elicitation/request") return stringValue(p.url) || stringValue(p.serverName);
  return method;
}
function renderDynamicToolCallRequest(body, id, request) {
  const p = objectValue(request.params);
  appendJsonPreviewIfMeaningful(body, p.arguments);
  const actions = serverRequestActions();
  addServerRequestButton(actions, id, "Fail Tool Call", "danger", () => ({
    kind:"result",
    value:{
      success:false,
      contentItems:[{ type:"inputText", text:"Tool call rejected from Giskard." }]
    }
  }));
  addServerRequestButton(actions, id, "Success Empty", "", () => ({
    kind:"result",
    value:{ success:true, contentItems:[] }
  }));
  body.append(actions);
}
function renderToolUserInputRequest(body, id, request) {
  const p = objectValue(request.params);
  const questions = Array.isArray(p.questions) ? p.questions.map(objectValue).filter(Boolean) : [];
  const fields = document.createElement("div");
  fields.className = "server-request-fields";
  // Claude Code always lets the user type their own answer; its questions carry no `isOther`.
  const alwaysOther = String(request.method || "") === "claude/ask_user_question";
  questions.forEach((q, index) => fields.append(toolQuestionField(q, `${id}:${index}`, alwaysOther)));
  if (questions.length) body.append(fields);
  const actions = serverRequestActions();
  addServerRequestButton(actions, id, "Continue", "primary", () => ({
    kind:"result",
    value:{ answers: collectToolQuestionAnswers(fields) }
  }));
  addServerRequestButton(actions, id, "Cancel", "", () => ({
    kind:"error",
    code:-32000,
    message:"User input request cancelled."
  }));
  body.append(actions);
}
/* One question of a user-input request. Options are listed as radio rows (checkboxes for a
   multi-select question) so every choice and its description can be compared at a glance; the
   free-text box belongs to the "Other" row only and is shown only while that row is checked.
   `groupName` keeps each question's radio group apart from every other card's. */
function toolQuestionField(q, groupName, alwaysOther) {
  const field = document.createElement("div");
  field.className = "server-request-field server-request-question";
  field.dataset.questionId = stringValue(q.id);
  const header = stringValue(q.header);
  const prompt = stringValue(q.question);
  if (header && header !== prompt) {
    const tag = document.createElement("div");
    tag.className = "server-request-header";
    tag.textContent = header;
    field.append(tag);
  }
  const promptEl = document.createElement("div");
  promptEl.className = "server-request-prompt";
  promptEl.textContent = prompt || header || stringValue(q.id) || "Question";
  field.append(promptEl);
  const options = Array.isArray(q.options) ? q.options.map(objectValue).filter(Boolean) : [];
  if (options.length) {
    const multi = q.multiSelect === true;
    const list = document.createElement("div");
    list.className = "server-request-options";
    list.setAttribute("role", multi ? "group" : "radiogroup");
    list.setAttribute("aria-label", promptEl.textContent);
    const addRow = (value, labelText, descText) => {
      const row = document.createElement("label");
      row.className = "server-request-option";
      const input = document.createElement("input");
      input.type = multi ? "checkbox" : "radio";
      input.name = groupName;
      input.value = value;
      input.className = "server-request-choice";
      const text = document.createElement("span");
      text.className = "server-request-option-text";
      const name = document.createElement("span");
      name.className = "server-request-option-label";
      name.textContent = labelText;
      text.append(name);
      if (descText) {
        const desc = document.createElement("span");
        desc.className = "server-request-option-desc";
        desc.textContent = descText;
        text.append(desc);
      }
      row.append(input, text);
      list.append(row);
      return input;
    };
    const choices = options.map(option =>
      addRow(stringValue(option.label), stringValue(option.label), stringValue(option.description)));
    // Agents list their recommended option first, so a single choice starts there.
    if (!multi) choices[0].checked = true;
    field.append(list);
    if (q.isOther === true || alwaysOther) {
      const otherChoice = addRow("__other__", "Other", "");
      const other = document.createElement("input");
      other.type = "text";
      other.className = "server-request-other";
      other.placeholder = "Type your answer";
      other.setAttribute("aria-label", "Other answer");
      other.hidden = true;
      // Inside the row, under its label, so the box reads as part of the "Other" choice. A click
      // on the box focuses it rather than toggling the radio: it is interactive content.
      otherChoice.closest(".server-request-option").querySelector(".server-request-option-text").append(other);
      list.addEventListener("change", () => {
        const show = otherChoice.checked;
        if (show === !other.hidden) return;
        other.hidden = !show;
        if (show) other.focus();
      });
    }
  } else {
    const input = document.createElement("input");
    input.className = "server-request-answer";
    input.type = q.isSecret === true ? "password" : "text";
    input.setAttribute("aria-label", promptEl.textContent);
    field.append(input);
  }
  return field;
}
function collectToolQuestionAnswers(fields) {
  const result = {};
  fields.querySelectorAll(".server-request-question").forEach(field => {
    const id = field.dataset.questionId || "";
    if (!id) return;
    const choices = field.querySelectorAll(".server-request-choice");
    if (!choices.length) {
      const answerEl = field.querySelector(".server-request-answer");
      const value = answerEl ? answerEl.value : "";
      result[id] = { answers: value ? [value] : [] };
      return;
    }
    const answers = [];
    for (const choice of choices) {
      if (!choice.checked) continue;
      if (choice.value !== "__other__") { answers.push(choice.value); continue; }
      const otherEl = field.querySelector(".server-request-other");
      const text = otherEl ? otherEl.value.trim() : "";
      if (!text) {
        notice("Type your answer for Other, or pick another option.", "warning");
        if (otherEl) otherEl.focus();
        throw new Error("empty Other answer");
      }
      answers.push(text);
    }
    result[id] = { answers };
  });
  return result;
}
function renderMcpElicitationRequest(body, id, request) {
  const p = objectValue(request.params);
  const url = safeHttpUrl(stringValue(p.url));
  if (url) {
    const a = document.createElement("a");
    a.href = url;
    a.target = "_blank";
    a.rel = "noopener noreferrer";
    a.textContent = url;
    body.append(a);
  }
  const fields = renderMcpSchemaFields(body, p.requestedSchema);
  const actions = serverRequestActions();
  addServerRequestButton(actions, id, "Continue", "primary", () => ({
    kind:"result",
    value:{ action:"accept", content: collectMcpElicitationContent(fields) }
  }));
  addServerRequestButton(actions, id, "Decline", "danger", () => ({
    kind:"result",
    value:{ action:"decline" }
  }));
  addServerRequestButton(actions, id, "Cancel", "", () => ({
    kind:"result",
    value:{ action:"cancel" }
  }));
  body.append(actions);
}
function renderMcpSchemaFields(body, schemaValue) {
  const schema = objectValue(schemaValue);
  const properties = objectValue(schema.properties);
  if (!properties || !Object.keys(properties).length) {
    return null;
  }
  const fields = document.createElement("div");
  fields.className = "server-request-fields";
  for (const [key, raw] of Object.entries(properties)) {
    const prop = objectValue(raw) || {};
    const field = document.createElement("div");
    field.className = "server-request-field server-request-mcp-field";
    field.dataset.fieldKey = key;
    field.dataset.fieldType = stringValue(prop.type) || "string";
    const label = document.createElement("label");
    label.textContent = stringValue(prop.title) || key;
    field.append(label);
    let input;
    if (prop.type === "boolean") {
      input = document.createElement("input");
      input.type = "checkbox";
    } else if (prop.enum && Array.isArray(prop.enum)) {
      input = document.createElement("select");
      for (const value of prop.enum) {
        const opt = document.createElement("option");
        opt.value = String(value);
        opt.textContent = String(value);
        input.append(opt);
      }
    } else {
      input = document.createElement("input");
      input.type = prop.type === "number" || prop.type === "integer" ? "number" : "text";
    }
    input.className = "server-request-mcp-value";
    field.append(input);
    if (prop.description) {
      const desc = document.createElement("div");
      desc.className = "meta";
      desc.textContent = stringValue(prop.description);
      field.append(desc);
    }
    fields.append(field);
  }
  body.append(fields);
  return fields;
}
function collectMcpElicitationContent(fields) {
  if (!fields) return {};
  const textarea = fields.querySelector(".server-request-json-content");
  if (textarea) {
    try { return JSON.parse(textarea.value || "{}"); }
    catch (e) {
      notice("MCP content JSON is invalid: "+e.message, "error");
      throw e;
    }
  }
  const content = {};
  fields.querySelectorAll(".server-request-mcp-field").forEach(field => {
    const key = field.dataset.fieldKey || "";
    if (!key) return;
    const type = field.dataset.fieldType || "string";
    const input = field.querySelector(".server-request-mcp-value");
    if (!input) return;
    if (input.type === "checkbox") content[key] = input.checked;
    else if (type === "number" || type === "integer") {
      const n = Number(input.value);
      content[key] = Number.isFinite(n) ? n : null;
    } else content[key] = input.value;
  });
  return content;
}
function renderUnknownServerRequest(body, id, request) {
  appendJsonPreviewIfMeaningful(body, request.params);
  const actions = serverRequestActions();
  addServerRequestButton(actions, id, "Return Empty Result", "primary", () => ({
    kind:"result",
    value:{}
  }));
  addServerRequestButton(actions, id, "Reject", "danger", () => ({
    kind:"error",
    code:-32000,
    message:`Giskard rejected server request ${request.method || ""}.`
  }));
  body.append(actions);
}
function renderUnsupportedServerRequest(body, id, request, message) {
  appendJsonPreviewIfMeaningful(body, request.params);
  const actions = serverRequestActions();
  addServerRequestButton(actions, id, "Report Unsupported", "danger", () => ({
    kind:"error",
    code:-32000,
    message:message || `Giskard does not support server request ${request.method || ""}.`
  }));
  body.append(actions);
}
function serverRequestActions() {
  const actions = document.createElement("div");
  actions.className = "server-request-actions";
  return actions;
}
function addServerRequestButton(container, id, label, cls, buildResponse) {
  const btn = document.createElement("button");
  btn.type = "button";
  if (cls) btn.className = cls;
  btn.textContent = label;
  btn.onclick = () => {
    let response;
    try { response = buildResponse(); }
    catch { return; }
    respondServerRequest(id, response, label);
  };
  container.append(btn);
}
function respondServerRequest(id, response, label) {
  const entry = state.pendingServerRequests.get(String(id));
  if (!entry) return;
  entry.msg.dataset.resolving = "true";
  entry.msg.querySelectorAll("button,input,select,textarea").forEach(el => el.disabled = true);
  const threadId = entry.msg.dataset.threadId || state.threadId;
  if (!send({ type:"server_request_response", thread_id:threadId, request_id:String(id), response })) {
    entry.msg.dataset.resolving = "false";
    entry.msg.querySelectorAll("button,input,select,textarea").forEach(el => el.disabled = false);
    notice(`Server request response not sent: WebSocket is ${state.wsStatus}.`, "error");
    return;
  }
  const body = entry.msg.querySelector(".body");
  const status = document.createElement("div");
  status.className = "meta server-request-sent";
  status.textContent = `Sent: ${label}`;
  if (body) body.append(status);
  // The authoritative request-state transition resolves the card and cross-thread badge. Until
  // then this tab, like every other tab, displays the request as responding.
}
function objectValue(value) {
  return value && typeof value === "object" && !Array.isArray(value) ? value : null;
}
function stringValue(value) {
  return typeof value === "string" ? value : "";
}
function safeHttpUrl(value) {
  if (!value) return "";
  try {
    const parsed = new URL(value);
    const protocol = parsed.protocol.toLowerCase();
    return protocol === "http:" || protocol === "https:" ? parsed.toString() : "";
  } catch { return ""; }
}

// Where new bubbles are appended: the live transcript, or a detached container when rendering an
// older history page for prepending (infinite scroll).
function renderTarget() { return state.renderTarget || $("transcript"); }
function transcriptShouldStickToBottom() {
  if (state.renderTarget) return false;
  const t = $("transcript");
  return t ? (t.scrollHeight - t.scrollTop - t.clientHeight) <= TRANSCRIPT_BOTTOM_STICKY_PX : false;
}
function scrollTranscriptToBottom() {
  if (state.renderTarget) return;
  const t = $("transcript");
  if (t) t.scrollTop = t.scrollHeight;
}
// The transcript also changes height while its content stays the same: the Git row arriving after
// the view opened, a notice, a banner, the composer growing. A scroll box keeps its scrollTop across
// a resize, not its distance from the bottom, so a followed transcript would let its newest row
// slide behind whatever took the height. Whether it is followed is read from its own scroll events —
// a resize fires none, so the flag still holds the state from before it — and kept after each one.
//
// "Followed" here means at the very bottom, not the looser "near it" that decides whether new rows
// carry the view along: a reader a few lines up, or a row the app has just scrolled into view near
// the end, is somewhere on purpose, and a keyboard opening must not move them.
//
// A resize can itself move the view: content sized to the box (a draft's placeholder) shrinks with
// it, and the browser's scroll anchoring shifts scrollTop to keep what is on screen in place. That
// scroll is not the reader's, and it reaches the scroll handler before the observer. So a scroll
// made at a different box height from the last observed one only counts when reader input — the
// same events syncAppHeight treats as intent — came before it; otherwise the observer settles it.
let transcriptFollowed = true;
let transcriptObservedHeight = $("transcript").clientHeight;
let transcriptReaderInput = false;
for (const type of ["wheel", "touchmove", "pointerdown", "keydown"]) {
  $("transcript").addEventListener(type, () => { transcriptReaderInput = true; }, { passive:true });
}
$("transcript").addEventListener("scroll", () => {
  const t = $("transcript");
  if (t.clientHeight !== transcriptObservedHeight && !transcriptReaderInput) return;
  transcriptReaderInput = false;
  transcriptFollowed = t.scrollHeight - t.scrollTop - t.clientHeight <= TRANSCRIPT_FOLLOWED_PX;
}, { passive:true });
new ResizeObserver(() => {
  transcriptObservedHeight = $("transcript").clientHeight;
  if (transcriptFollowed) scrollTranscriptToBottom();
}).observe($("transcript"));
function keepTranscriptAtBottom(shouldStick) {
  if (!shouldStick || state.renderTarget) return;
  scrollTranscriptToBottom();
  requestAnimationFrame(scrollTranscriptToBottom);
}
function keepTranscriptRowAnchored(el) {
  const msg = el && el.closest ? el.closest(".msg") : null;
  keepTranscriptAtBottom(!!(msg && msg.dataset.followBottom === "true"));
}
function appendBubble(cls, role) {
  const followBottom = state.replayingLiveSnapshot ? state.replayStickBottom : transcriptShouldStickToBottom();
  const el = document.createElement("div"); el.className="msg "+cls;
  // Tag every transcript row with the turn it belongs to. Persisted and live turns supply a real id
  // via `currentRenderTurnId`; optimistic rows created before `turn_started` (the pending user
  // bubble) are marked "pending" and upgraded to the real id when the turn actually starts. This is
  // the sole creation site for top-level rows, so this one stamp covers messages, task-group
  // wrappers, and command/tool bubbles; nested task-detail panels ride along inside their wrapper.
  el.dataset.turn = state.currentRenderTurnId || "pending";
  const r = document.createElement("div"); r.className="role"; r.textContent=role;
  const body = document.createElement("div"); body.className="body";
  el.append(r, body);
  // The task-group container is a wrapper, not a message; its child rows get their own buttons.
  if (!cls.includes("task-group")) attachRowCopy(el);
  if (followBottom) el.dataset.followBottom = "true";
  const t = renderTarget();
  t.insertBefore(el, transcriptEnd(t));
  // This row now stands below any open reasoning note, which is what folds the note away.
  collapseSupersededReasoningRows(t);
  if (!state.replayingLiveSnapshot) keepTranscriptAtBottom(followBottom);
  return body;
}
// Give a transcript row a small copy button. It copies the row's raw source when we have it
// (`dataset.copyText`, set for Markdown messages so they paste back as Markdown), otherwise the
// rendered text. On touch devices the button is revealed by tapping the row (see revealRowCopy).
function attachRowCopy(el) {
  const btn = document.createElement("button");
  btn.type = "button";
  btn.className = "row-copy";
  btn.textContent = "Copy";
  btn.title = "Copy this message";
  btn.setAttribute("aria-label", "Copy this message");
  let resetTimer = 0;
  btn.onclick = async (e) => {
    e.stopPropagation();
    if (el.dataset.reasoningTruncated) {
      const loaded = await fetchReasoningNote(el);
      if (!loaded) return;
    }
    const raw = el.dataset.copyText != null
      ? el.dataset.copyText
      : (el.querySelector(".body") ? el.querySelector(".body").textContent : "");
    const ok = await copyToClipboard(raw);
    btn.textContent = ok ? "Copied" : "Failed";
    btn.classList.toggle("ok", ok);
    btn.classList.toggle("err", !ok);
    clearTimeout(resetTimer);
    resetTimer = setTimeout(() => { btn.textContent = "Copy"; btn.classList.remove("ok", "err"); }, 1500);
  };
  el.append(btn);
  // Touch reveal: a tap on the row (not on a link/button/other control) shows this row's button.
  el.addEventListener("click", (e) => {
    if (e.target.closest("button, a, input, select, textarea")) return;
    revealRowCopy(el);
  });
}
function revealRowCopy(el) {
  document.querySelectorAll(".msg.copy-revealed").forEach(m => { if (m !== el) m.classList.remove("copy-revealed"); });
  el.classList.toggle("copy-revealed");
}
// A tap away from any row dismisses the revealed copy button on touch devices.
document.addEventListener("click", (e) => {
  if (e.target.closest(".msg")) return;
  document.querySelectorAll(".msg.copy-revealed").forEach(m => m.classList.remove("copy-revealed"));
});
function bubble(cls, role) {
  breakTaskGroup();
  return appendBubble(cls, role);
}
function isTaskPayloadKind(kind) {
  return kind==="command_execution" || kind==="tool_call";
}
function breakTaskGroup() {
  state.activeTaskGroup = null;
}
function currentTaskGroup() {
  const target = renderTarget();
  const active = state.activeTaskGroup;
  if (active && active.target === target && active.el.parentElement === target) return active;
  return createTaskGroup(target);
}
function createTaskGroup(target) {
  const groupId = "task-group-" + (++state.taskGroupSeq);
  const body = appendBubble("tasks task-group state-running expanded", "tasks");
  body.classList.add("task-group-body");
  const el = body.parentElement;
  el.dataset.taskGroupId = groupId;

  const head = document.createElement("div");
  head.className = "task-group-head";
  head.tabIndex = 0;
  head.setAttribute("role", "button");
  head.title = "Show or hide the task rows";
  head.setAttribute("aria-label", "Show or hide the task rows");
  const caret = document.createElement("span");
  caret.className = "task-group-caret";
  const title = document.createElement("div");
  title.className = "task-group-title";
  const status = document.createElement("div");
  status.className = "task-group-status";
  head.append(caret, title, status);
  const list = document.createElement("div");
  list.className = "task-group-list";
  body.append(head, list);

  const group = {
    id:groupId, target, el, body, head, caret, title, status, list,
    items:new Map(), itemOrder:[]
  };
  state.taskGroupsById.set(groupId, group);
  state.activeTaskGroup = group;
  state.expandedTaskGroups.add(groupId);
  head.onclick = (e) => {
    if (e.defaultPrevented || e.target.closest("button,a,input,select,textarea")) return;
    toggleTaskGroup(groupId);
  };
  head.onkeydown = (e) => {
    if (e.key === "Enter" || e.key === " ") {
      e.preventDefault();
      toggleTaskGroup(groupId);
    }
  };
  syncTaskGroupState(group);
  return group;
}
function taskBubble(itemId, kind, cls, role) {
  let key = idKey(itemId);
  if (!key) key = "anonymous-task-" + (++state.taskItemSeq);
  const existingGroup = state.taskGroupsByItemId.get(key);
  const existing = existingGroup && existingGroup.items.get(key);
  if (existing) return existing.body;

  const group = currentTaskGroup();
  const entry = document.createElement("div");
  entry.className = "task-group-entry";
  const row = document.createElement("div");
  row.className = "task-group-item state-running";
  row.tabIndex = 0;
  row.setAttribute("role", "button");
  const symbol = document.createElement("span");
  symbol.className = "task-group-item-symbol";
  const title = document.createElement("span");
  title.className = "task-group-item-title mono";
  const status = document.createElement("span");
  status.className = "task-group-item-status";
  row.append(symbol, title, status);
  wireTaskGroupItemRow(row, group.id, key);

  const msg = document.createElement("div");
  msg.className = "msg " + cls;
  msg.hidden = true;
  if (kind==="tool_call") msg.dataset.toolItemId = key;
  else msg.dataset.commandItemId = key;
  const roleEl = document.createElement("div");
  roleEl.className = "role";
  roleEl.textContent = role;
  const body = document.createElement("div");
  body.className = "body";
  msg.append(roleEl, body);

  entry.append(row, msg);
  const task = { id:key, kind, entry, row, symbol, title, status, msg, body };
  group.items.set(key, task);
  group.itemOrder.push(key);
  state.taskGroupsByItemId.set(key, group);
  group.list.append(entry);
  syncTaskGroupItem(key);
  return body;
}
function wireTaskGroupItemRow(row, groupId, itemId) {
  const key = idKey(itemId);
  row.onclick = (e) => { e.stopPropagation(); selectTaskGroupItem(groupId, key); };
  row.onkeydown = (e) => {
    if (e.key === "Enter" || e.key === " ") {
      e.preventDefault();
      selectTaskGroupItem(groupId, key);
    }
  };
}
function selectTaskGroupItem(groupId, itemId) {
  const key = idKey(itemId);
  const group = state.taskGroupsById.get(groupId);
  if (!group || !key) return;
  state.manuallyToggledTaskGroups.add(groupId);
  state.expandedTaskGroups.add(groupId);
  const detailIds = expandedTaskDetailIds(groupId);
  if (detailIds.has(key)) {
    detailIds.delete(key);
    if (state.selectedCommandId === key) state.selectedCommandId = null;
    clearTaskSelection();
    syncTaskGroupState(group);
    renderRunningCommands();
    return;
  }
  detailIds.add(key);
  state.selectedCommandId = key;
  clearTaskSelection();
  const msg = state.commandMsgElsByItemId.get(key);
  if (msg) msg.classList.add("selected");
  syncTaskGroupState(group);
  syncTaskGroupItem(key);
  renderRunningCommands();
}
function expandedTaskDetailIds(groupId) {
  let ids = state.expandedTaskDetails.get(groupId);
  if (!(ids instanceof Set)) {
    ids = new Set(ids ? [ids] : []);
    state.expandedTaskDetails.set(groupId, ids);
  }
  return ids;
}
function toggleTaskGroup(groupId) {
  const group = state.taskGroupsById.get(groupId);
  if (!group) return;
  state.manuallyToggledTaskGroups.add(groupId);
  // The group summary toggles the visibility of the task rows themselves. Each row is expanded to
  // its detail (the inline command/tool output snippet) separately, by clicking the row. Collapsing
  // the group only hides the rows; their individual expanded/collapsed state is preserved.
  if (state.expandedTaskGroups.has(groupId)) {
    state.expandedTaskGroups.delete(groupId);
    if (group.itemOrder.includes(state.selectedCommandId)) {
      state.selectedCommandId = null;
      clearTaskSelection();
      // Drop the stale highlight from the running-task panel too (clearTaskSelection only touches
      // transcript rows), matching selectTaskGroupItem's selection-change handling.
      renderRunningCommands();
    }
  } else {
    state.expandedTaskGroups.add(groupId);
  }
  syncTaskGroupState(group);
}
function taskVisualStateFromElement(msg) {
  if (!msg) return "running";
  if (msg.classList.contains("state-failed")) return "failed";
  if (msg.classList.contains("state-terminated")) return "terminated";
  if (msg.classList.contains("state-succeeded")) return "succeeded";
  return "running";
}
function taskStatusText(msg) {
  const text = msg && (msg.querySelector(".cmd-status span:last-child") || msg.querySelector(".cmd-status"));
  return text ? text.textContent.trim() : "";
}
function syncTaskGroupItem(itemId) {
  const key = idKey(itemId);
  const group = state.taskGroupsByItemId.get(key);
  const task = group && group.items.get(key);
  if (!task) return;
  const stateName = taskVisualStateFromElement(task.msg);
  task.row.className = `task-group-item state-${stateName}` + (state.selectedCommandId===key ? " selected" : "");
  task.symbol.className = `task-group-item-symbol cmd-symbol state-${stateName}`;
  task.symbol.textContent = commandStateSymbol(stateName);
  const title = task.msg.querySelector(".cmd-title");
  const label = title ? title.textContent.trim() : (task.kind==="tool_call" ? "tool" : "command");
  // A described row reads as prose; hovering it shows the exact command line or tool name, which
  // its expanded detail also heads with.
  const description = task.msg.dataset.taskDescription || "";
  task.title.textContent = description || label;
  task.title.classList.toggle("mono", !description);
  if (description) task.title.title = label;
  else task.title.removeAttribute("title");
  task.status.textContent = taskStatusText(task.msg);
  syncTaskGroupState(group);
}
function syncTaskGroupState(group) {
  if (!group) return;
  const items = group.itemOrder.map(id => group.items.get(id)).filter(Boolean);
  const count = items.length;
  const runningCount = items.filter(item => taskVisualStateFromElement(item.msg)==="running").length;
  const failedCount = items.filter(item => taskVisualStateFromElement(item.msg)==="failed").length;
  const terminatedCount = items.filter(item => taskVisualStateFromElement(item.msg)==="terminated").length;
  const commandCount = items.filter(item => item.kind !== "tool_call").length;
  const toolCount = items.filter(item => item.kind === "tool_call").length;
  const allTerminal = count > 0 && runningCount === 0;
  if (!state.manuallyToggledTaskGroups.has(group.id)) {
    if (allTerminal) state.expandedTaskGroups.delete(group.id);
    else state.expandedTaskGroups.add(group.id);
  }
  const stateName = runningCount ? "running" : failedCount ? "failed" : terminatedCount ? "terminated" : "succeeded";
  const expanded = state.expandedTaskGroups.has(group.id);
  group.el.classList.remove("state-running", "state-succeeded", "state-failed", "state-terminated", "expanded", "collapsed");
  group.el.classList.add(`state-${stateName}`, expanded ? "expanded" : "collapsed");
  group.caret.textContent = expanded ? "▾" : "▸";
  group.head.setAttribute("aria-expanded", expanded ? "true" : "false");
  group.title.textContent = `${count} task${count === 1 ? "" : "s"} · ${commandCount} command${commandCount === 1 ? "" : "s"} · ${toolCount} tool${toolCount === 1 ? "" : "s"}`;
  const statusLabel = runningCount ? `${runningCount} running` :
    failedCount ? `${failedCount} failed` :
    terminatedCount ? `${terminatedCount} terminated` : "succeeded";
  group.status.replaceChildren(commandStatusNode(statusLabel, stateName));
  group.list.hidden = !expanded;
  const detailIds = expandedTaskDetailIds(group.id);
  for (const item of items) {
    item.msg.hidden = !(expanded && detailIds.has(item.id));
    item.row.classList.toggle("selected", state.selectedCommandId===item.id);
    item.entry.classList.toggle("expanded", expanded && detailIds.has(item.id));
  }
}
function removeTaskGroupItem(itemId) {
  const key = idKey(itemId);
  const group = state.taskGroupsByItemId.get(key);
  const task = group && group.items.get(key);
  if (!task) return false;
  task.entry.remove();
  group.items.delete(key);
  group.itemOrder = group.itemOrder.filter(id => id !== key);
  state.taskGroupsByItemId.delete(key);
  state.commandBodyElsByItemId.delete(key);
  state.commandMsgElsByItemId.delete(key);
  state.toolBodyElsByItemId.delete(key);
  const detailIds = expandedTaskDetailIds(group.id);
  detailIds.delete(key);
  if (!group.itemOrder.length) {
    group.el.remove();
    state.taskGroupsById.delete(group.id);
    state.expandedTaskGroups.delete(group.id);
    state.manuallyToggledTaskGroups.delete(group.id);
    state.expandedTaskDetails.delete(group.id);
    if (state.activeTaskGroup === group) state.activeTaskGroup = null;
  } else {
    syncTaskGroupState(group);
  }
  return true;
}
function startRunningCommand(item, turnId) {
  const key = scopedItemKey(turnId, item.id); if (!key) return;
  const command = item.command || {};
  const existing = state.runningCommands.get(key);
  const cmd = commandFromParts({
    id:key,
    turnId:idKey(turnId),
    harnessItemId:item.harness_item_id || "",
    command:command.command || "",
    description:command.description || "",
    cwd:command.cwd || "",
    status:command.status || "in_progress",
    processId:command.process_id || "",
    startedAtMs:normalizeTimestampMs(command.started_at_ms, existing ? existing.startedAtMs : runningTaskStartedAtMs(key)),
    output:existing ? existing.output : "",
    afterTurn:existing ? existing.afterTurn : false,
    terminating:existing ? existing.terminating : false
  });
  state.runningCommands.set(key, cmd);
  let body = commandBodyFor(key);
  if (!body) body = taskBubble(key, "command_execution", "cmd running-command", "command");
  state.streamElsByItemId.set(key, body);
  state.commandBodyElsByItemId.set(key, body);
  state.commandMsgElsByItemId.set(key, body.parentElement);
  registerRenderedItemBody(body, item, turnId);
  renderCommandBody(body, cmd);
  renderRunningCommands();
}
// When a task started, as the server's running-task snapshot has it, or null before the snapshot
// lists it. A row rebuilt from a saved item has no start time of its own (a command that outlived
// its turn), and the browser never makes one up: a guessed one restarts the elapsed time whenever
// the thread is reopened.
function runningTaskStartedAtMs(key) {
  const task = state.runningTasks.get(key);
  return task ? normalizeTimestampMs(task.startedAtMs, null) : null;
}
function runningTaskAfterTurn(key) {
  const task = state.runningTasks.get(key);
  return !!(task && task.afterTurn);
}
// A transcript row can be drawn before the snapshot that knows when its command started and that
// it outlived its turn: reopening such a thread draws the row from the saved item, which has
// neither. The server's values are the ones to show. It re-renders an existing row and never draws
// one: task state does not synthesize transcript rows.
function adoptRunningTaskState(key, task) {
  const cmd = state.runningCommands.get(key);
  if (!cmd) return;
  const startedAtMs = task.startedAtMs || cmd.startedAtMs;
  const afterTurn = cmd.afterTurn || task.afterTurn;
  if (cmd.startedAtMs === startedAtMs && cmd.afterTurn === afterTurn) return;
  cmd.startedAtMs = startedAtMs;
  cmd.afterTurn = afterTurn;
  const body = commandBodyFor(key);
  if (body) renderCommandBody(body, cmd);
}
function commandFromParts(parts) {
  return {
    id:parts.id,
    kind:parts.kind === "tool" ? "tool" : "command",
    turnId:parts.turnId || "",
    harnessItemId:parts.harnessItemId || "",
    command:parts.command || "",
    description:parts.description || "",
    cwd:parts.cwd || "",
    server:parts.server || "",
    status:parts.status || "in_progress",
    processId:parts.processId || "",
    startedAtMs:normalizeTimestampMs(parts.startedAtMs, null),
    output:parts.output || "",
    afterTurn:!!parts.afterTurn,
    terminating:!!parts.terminating
  };
}
// Right-panel label for a running task: its description when it has one, else "$ cmd" for a shell
// command and "server:tool" for a tool.
function taskTitleText(cmd) {
  return cmd.description || taskDetailText(cmd);
}
// What a described task's title hides: the exact command line, or the tool's name.
function taskDetailText(cmd) {
  return cmd.kind === "tool" ? toolNameText(cmd.server, cmd.command) : commandLineText(cmd.command);
}
// The client accumulates the full running output from command_output deltas, while replayed item
// payloads may carry only a bounded preview. Keep whichever is longer so replay never shrinks the
// overlay's output during an uninterrupted live session.
function mergeRunningOutput(prev, next) {
  prev = prev || "";
  const descriptor = commandOutputDescriptor(next);
  next = descriptor ? String(descriptor.preview || "") : (next || "");
  return prev.length >= next.length ? prev : next;
}
function commandFromItem(item, p, turnId, key, existing) {
  return commandFromParts({
    id:existing ? existing.id : key,
    turnId:existing ? existing.turnId : idKey(turnId),
    harnessItemId:(item && item.harness_item_id) || (existing && existing.harnessItemId) || "",
    command:p.command || "",
    description:p.description || (existing && existing.description) || "",
    cwd:p.cwd || "",
    status:p.status || "in_progress",
    processId:p.process_id || (existing && existing.processId) || "",
    startedAtMs:(existing && existing.startedAtMs) || runningTaskStartedAtMs(key),
    output:mergeRunningOutput(existing && existing.output, p.output),
    afterTurn:existing ? existing.afterTurn : runningTaskAfterTurn(key),
    terminating:existing ? existing.terminating : false
  });
}
function commandBodyFor(id) {
  return state.commandBodyElsByItemId.get(id) || state.streamElsByItemId.get(id);
}
function toolBodyFor(id) {
  return state.toolBodyElsByItemId.get(id) || state.streamElsByItemId.get(id);
}
function commandOutputStats(output) {
  const text = String(output || "");
  let lineCount = text ? 1 : 0;
  for (let i = 0; i < text.length; i++) {
    if (text.charCodeAt(i) === 10 && i < text.length - 1) lineCount++;
  }
  let bytes = text.length;
  try { bytes = new TextEncoder().encode(text).length; } catch {}
  return { chars:text.length, bytes, lineCount };
}
function commandOutputDescriptor(output) {
  return output && typeof output === "object" && !Array.isArray(output) ? output : null;
}
function descriptorNumber(descriptor, name, fallback) {
  const value = descriptor && Number(descriptor[name]);
  return Number.isFinite(value) && value >= 0 ? value : fallback;
}
function commandDescriptorStats(descriptor) {
  const preview = String((descriptor && descriptor.preview) || "");
  const fallback = commandOutputStats(preview);
  return {
    chars:descriptorNumber(descriptor, "original_bytes", fallback.bytes),
    bytes:descriptorNumber(descriptor, "original_bytes", fallback.bytes),
    lineCount:descriptorNumber(descriptor, "original_lines", fallback.lineCount)
  };
}
function commandOutputStatsLabel(stats, phase) {
  if (!stats.chars) return phase === "running" ? "No output yet" : "No output";
  const lineWord = stats.lineCount === 1 ? "line" : "lines";
  return `${stats.lineCount.toLocaleString()} ${lineWord} · ${formatBytes(stats.bytes)}`;
}
function outputByteLen(text) {
  try { return new TextEncoder().encode(text).length; } catch { return text.length; }
}
function tailByLines(text, maxLines) {
  let i = text.length - 1;
  if (i >= 0 && text.charCodeAt(i) === 10) i--; // ignore a single trailing newline when counting
  let count = 0;
  for (; i >= 0; i--) {
    if (text.charCodeAt(i) === 10) {
      count++;
      if (count >= maxLines) return text.slice(i + 1);
    }
  }
  return text;
}
function headByLines(text, maxLines) {
  let count = 0;
  for (let i = 0; i < text.length; i++) {
    if (text.charCodeAt(i) === 10) {
      count++;
      if (count >= maxLines) return text.slice(0, i + 1);
    }
  }
  return text;
}
function clampTailBytes(text, maxBytes) {
  if (outputByteLen(text) <= maxBytes) return text;
  let t = text.length > maxBytes ? text.slice(text.length - maxBytes) : text;
  const nl = t.indexOf("\n"); // drop the partial leading line so the preview starts cleanly
  if (nl >= 0 && nl < t.length - 1) t = t.slice(nl + 1);
  return t;
}
function clampHeadBytes(text, maxBytes) {
  if (outputByteLen(text) <= maxBytes) return text;
  let t = text.slice(0, maxBytes);
  const nl = t.lastIndexOf("\n"); // drop the partial trailing line
  if (nl > 0) t = t.slice(0, nl + 1);
  return t;
}
// Compact the inline preview to the freshest INLINE_PREVIEW_LINES / INLINE_PREVIEW_BYTES. Commands
// and tool output keep the tail (latest progress); tool input keeps the head (the call arguments).
function inlineOutputPreview(text, mode) {
  text = String(text || "");
  const stats = commandOutputStats(text);
  if (stats.lineCount <= INLINE_PREVIEW_LINES && stats.bytes <= INLINE_PREVIEW_BYTES) {
    return { text, truncated: false };
  }
  let preview = mode === "head" ? headByLines(text, INLINE_PREVIEW_LINES) : tailByLines(text, INLINE_PREVIEW_LINES);
  preview = mode === "head" ? clampHeadBytes(preview, INLINE_PREVIEW_BYTES) : clampTailBytes(preview, INLINE_PREVIEW_BYTES);
  return { text: preview, truncated: true };
}
function commandOutputPhaseForId(id) {
  const cmd = state.runningCommands.get(id);
  if (cmd && commandIsRunningStatus(cmd.status)) return "running";
  return "completed";
}
function commandOutputForId(id) {
  const cmd = state.runningCommands.get(id);
  if (cmd) return cmd.output || "";
  const ended = state.endedCommandsByItemId.get(id);
  if (ended && ended.command) return ended.command.output || "";
  const payload = state.commandPayloadsByItemId.get(id);
  const descriptor = commandOutputDescriptor(payload && payload.output);
  return descriptor ? String(descriptor.preview || "") : (payload ? payload.output || "" : "");
}
function makeCommandHead() {
  const head = document.createElement("div");
  head.className = "cmd-head";
  return { head };
}
// The expanded detail of a command or tool heads with exactly what ran (`label`: the "$ command"
// line, or "server:tool"). Its description titles only the task row above it, so the detail keeps
// it on `msg` for `syncTaskGroupItem` rather than repeating it.
function detailTitleNode(msg, description, label) {
  if (description) msg.dataset.taskDescription = description;
  else delete msg.dataset.taskDescription;
  const title = document.createElement("div");
  title.className = "cmd-title mono";
  title.textContent = label;
  return title;
}
// A later payload for the same item that brings no description keeps the one an earlier record had
// (its start, a running record, a previous render), so a row's title does not flip back.
function keepEarlierDescription(p, ...earlier) {
  if (p.description) return p;
  const found = earlier.find(record => record && record.description);
  return found ? { ...p, description: found.description } : p;
}
function commandLineText(command) {
  return "$ " + (command || "(command)");
}
function toolNameText(server, name) {
  return (server ? server + ":" : "") + (name || "tool");
}
function clearRowToggle(msg) {
  msg.classList.remove("toggleable", "collapsed", "expanded");
  msg.removeAttribute("title");
  msg.removeAttribute("tabindex");
  msg.removeAttribute("role");
  msg.removeAttribute("aria-expanded");
  msg.onclick = null;
  msg.onkeydown = null;
}

// ===== Collapsible reasoning rows (spec §7.3) =====
// A reasoning note is a "thinking" block: useful on demand, noise in bulk. The row keeps the full
// note in its `.body` and puts a one-line summary in a toggle button beside it, so collapsing only
// hides the body — the text stays in the DOM for the row copy button and re-expands without a
// re-render. The toggle is its own button rather than a whole-row click handler (as command/tool
// rows once used) because the body is rendered Markdown: clicking a path link or selecting text
// inside a note must not collapse it.
//
// Default state: a note is open while it is the newest row in the transcript — the live turn's
// thinking is worth watching, and it stays readable after its item completes — and folds to its
// summary as soon as any row is appended after it. Auto-collapse is one-way: a row is never
// re-opened on its own, so removing the rows below one (a resync) does not pop it back open. A row
// the user opened stays open for the rest of the session, superseded or not.
function reasoningSummaryText(text) {
  for (const raw of String(text || "").split(/\r?\n/)) {
    const line = raw
      .trim()
      .replace(/^#{1,6}\s+/, "")          // heading marker
      .replace(/^>\s?/, "")               // quote marker
      .replace(/^([-*+]|\d+[.)])\s+/, "") // list marker
      .replace(/[*`~]/g, "")              // emphasis, code and strike marks
      // Underscores too, but not the ones holding an identifier or path together.
      .replace(/_+/g, (mark, at, whole) =>
        /\w/.test(whole[at - 1] || "") && /\w/.test(whole[at + mark.length] || "") ? mark : "")
      .trim();
    if (!line) continue;
    return line.length > REASONING_SUMMARY_MAX
      ? line.slice(0, REASONING_SUMMARY_MAX - 1).trimEnd() + "…"
      : line;
  }
  return "Thinking";
}
// Identity for remembering a row's expand/collapse choice. Rows are re-created on resync and on
// reopening a thread, so the key is the item identity the row carries, not the element.
function reasoningRowKey(msg) {
  const turn = msg.dataset.turn || "";
  const item = identityTokens(msg.dataset.item)[0] || "";
  if (item) return scopedItemKey(turn, item);
  const harness = identityTokens(msg.dataset.harnessItem)[0] || "";
  return scopedHarnessKey(turn, harness);
}
// Drop the toggle from a row that is no longer a reasoning note (an item id re-rendered as another
// kind). Rows without one are left alone: `collapsed`/`expanded` mean other things elsewhere.
function removeReasoningToggle(msg) {
  const toggle = msg.querySelector(":scope > .reasoning-toggle");
  if (!toggle) return;
  toggle.remove();
  msg.classList.remove("reasoning-collapsible", "collapsed", "expanded");
}
function setReasoningExpanded(msg, expanded, opts) {
  const manual = !!(opts && opts.manual);
  msg.classList.toggle("expanded", expanded);
  msg.classList.toggle("collapsed", !expanded);
  const toggle = msg.querySelector(":scope > .reasoning-toggle");
  if (toggle) {
    toggle.setAttribute("aria-expanded", expanded ? "true" : "false");
    toggle.title = expanded ? "Collapse this reasoning note" : "Expand this reasoning note";
    const caret = toggle.querySelector(".reasoning-caret");
    if (caret) caret.textContent = expanded ? "▾" : "▸";
  }
  if (expanded && msg.dataset.reasoningTruncated) fetchReasoningNote(msg);
  if (!manual) return;
  const key = reasoningRowKey(msg);
  if (key) state.reasoningChoicesByRowKey.set(key, expanded);
}
// Re-apply the reader's stored choice for a row whose identity arrived after it was rendered.
function restoreReasoningChoice(msg) {
  const key = reasoningRowKey(msg);
  const choice = key ? state.reasoningChoicesByRowKey.get(key) : undefined;
  if (choice === undefined) return;
  setReasoningExpanded(msg, choice, { manual:false });
}
// Collapse every reasoning row that something has been appended after. Only ever collapses, and
// only rows the reader has not opened by hand. `root` is the container rows are being rendered
// into: the transcript, or the detached container a history page is built in.
function collapseSupersededReasoningRows(root) {
  const scope = root || $("transcript");
  if (!scope) return;
  for (const msg of scope.querySelectorAll(".msg.reasoning-collapsible.expanded")) {
    if (!nextTranscriptSibling(msg)) continue;
    const key = reasoningRowKey(msg);
    if (key && state.reasoningChoicesByRowKey.get(key) === true) continue;
    setReasoningExpanded(msg, false, { manual:false });
  }
}
// Give a reasoning row its summary toggle and apply the row's current expand/collapse state.
// `text` is the note as it stands (streaming buffer or completed payload). Re-rendering a row that
// already has a toggle — a delta, an `ItemCompleted`, a resync — never changes what it shows: the
// state is decided once, when the row first becomes a reasoning row, and afterwards only by an
// appended row or by the reader.
function applyReasoningRow(msg, text) {
  const body = msg.querySelector(":scope > .body");
  if (!body) return;
  let toggle = msg.querySelector(":scope > .reasoning-toggle");
  // The row's state is carried by the toggle's `aria-expanded`, not by the row's classes: a
  // re-render resets `className` before this runs, so the classes are already gone by now.
  const previous = toggle ? toggle.getAttribute("aria-expanded") === "true" : null;
  if (!toggle) {
    toggle = document.createElement("button");
    toggle.type = "button";
    toggle.className = "reasoning-toggle";
    const caret = document.createElement("span");
    caret.className = "reasoning-caret";
    caret.setAttribute("aria-hidden", "true");
    const label = document.createElement("span");
    label.className = "reasoning-summary";
    toggle.append(caret, label);
    toggle.onclick = (e) => {
      e.stopPropagation();
      // Toggling changes the row's height. Read whether the view is at the bottom *now* — not from
      // the row's creation-time follow flag — so a transcript being followed stays followed and one
      // scrolled back to an older note is left where the reader put it.
      const stick = transcriptShouldStickToBottom();
      setReasoningExpanded(msg, !msg.classList.contains("expanded"), { manual:true });
      keepTranscriptAtBottom(stick);
    };
    msg.insertBefore(toggle, body);
  }
  msg.classList.add("reasoning-collapsible");
  const label = toggle.querySelector(".reasoning-summary");
  if (label) label.textContent = reasoningSummaryText(text);
  const key = reasoningRowKey(msg);
  const choice = key ? state.reasoningChoicesByRowKey.get(key) : undefined;
  const expanded = choice !== undefined
    ? choice
    : (previous === null ? !nextTranscriptSibling(msg) : previous);
  setReasoningExpanded(msg, expanded, { manual:false });
}
function renderCommandOutputBlock(body, opts) {
  const itemId = idKey(opts.itemId);
  const phase = opts.phase || "completed";
  const descriptor = commandOutputDescriptor(opts.output);
  const output = descriptor ? String(descriptor.preview || "") : String(opts.output || "");
  const stats = descriptor ? commandDescriptorStats(descriptor) : commandOutputStats(output);
  // The command's output snippet is shown whenever the command row itself is visible — there is no
  // second collapse level. The full log lives in the overlay via the "Open" button.
  const msg = body.parentElement;
  clearRowToggle(msg);

  const summary = document.createElement("div");
  summary.className = "meta cmd-output-summary";
  const label = commandOutputStatsLabel(stats, phase);
  const text = document.createElement("span");
  text.className = "cmd-output-summary-text";
  text.textContent = stats.chars ? `Output · ${label}` : label;
  summary.append(text);
  const localLateOutput = descriptor && descriptor.output_available === false &&
    state.runningCommands.has(itemId) && !!state.runningCommands.get(itemId).output;
  if (phase === "running" || (!descriptor && stats.chars) ||
      (descriptor && (descriptor.output_available || localLateOutput))) {
    summary.append(makeOutputOverlayButton(itemId, "command"));
  }
  body.append(summary);

  if (!stats.chars) return;
  const preview = descriptor
    ? { text:output, truncated:!!descriptor.preview_truncated }
    : inlineOutputPreview(output, "tail");
  if (preview.truncated) {
    const note = document.createElement("div");
    note.className = "meta cmd-output-truncated";
    note.textContent = descriptor && descriptor.durable_truncated
      ? "Showing the latest output — retained output is truncated"
      : "Showing the latest output — Open ⤢ for the full log";
    body.append(note);
  }
  const out = document.createElement("pre");
  out.className = "out";
  body.append(out);
  if (opts.linkify) renderLinkedText(out, preview.text);
  else out.textContent = preview.text;
}
function renderCommandBody(body, cmd) {
  const msg = body.parentElement;
  const stateName = commandVisualStateFromCommand(cmd);
  msg.className = `msg cmd running-command state-${stateName}`;
  if (state.selectedCommandId === cmd.id) msg.classList.add("selected");
  msg.dataset.commandItemId = cmd.id;
  setCommandStartedAtMs(msg, cmd.startedAtMs);
  body.replaceChildren();

  const { head } = makeCommandHead();
  const title = detailTitleNode(msg, cmd.description, commandLineText(cmd.command));
  const status = commandStatusNode(commandStatusLabel(cmd), stateName);
  const actions = document.createElement("div");
  actions.className = "cmd-actions";
  const term = document.createElement("button");
  term.className = "danger";
  term.textContent = cmd.terminating ? "Stop requested" : "Stop";
  term.disabled = cmd.terminating || !cmd.processId;
  term.title = cmd.processId ? "Ask the harness to stop this running command" : commandStopUnsupportedTitle();
  // Some browsers show no tooltip on a disabled button; its action group carries the reason too.
  if (!cmd.processId) actions.title = term.title;
  term.onclick = (e) => { e.stopPropagation(); terminateCommand(cmd.id); };
  actions.append(term);
  head.append(title, status, actions);
  body.append(head);

  if (cmd.cwd) {
    const cwd = document.createElement("div");
    cwd.className = "meta mono";
    cwd.textContent = cmd.cwd;
    body.append(cwd);
  }
  renderCommandOutputBlock(body, { itemId:cmd.id, output:cmd.output || "", phase:"running" });
  syncTaskGroupItem(cmd.id);
  refreshOutputOverlay(cmd.id);
}
// Why a running command's Stop is disabled: the harness gave no handle to stop it by (rule R6
// forbids falling back to interrupting the turn), so the turn's own Stop is the remedy.
function commandStopUnsupportedTitle() {
  return `Not supported by ${state.threadHarness || "this harness"}; stop the turn instead`;
}
function setCommandStartedAtMs(msg, startedAtMs) {
  if (startedAtMs) msg.dataset.commandStartedAtMs = String(startedAtMs);
  else delete msg.dataset.commandStartedAtMs;
}
// Without a start time (a rebuilt row before the running-task snapshot arrives) the label leaves
// the elapsed time out rather than counting from now.
function commandStatusLabel(cmd) {
  const elapsed = cmd.startedAtMs ? formatDuration(serverNowMs() - cmd.startedAtMs) : null;
  if (cmd.terminating) return elapsed ? `stop requested after ${elapsed}` : "stop requested";
  if (cmd.afterTurn) return elapsed ? `still running for ${elapsed}` : "still running";
  if (!commandIsRunningStatus(cmd.status)) return cmd.status || "running";
  return elapsed ? `running for ${elapsed}` : "running";
}
function commandVisualStateFromCommand(cmd) {
  if (!cmd) return "running";
  if (commandIsRunningStatus(cmd.status)) return "running";
  return commandVisualStateFromStatus(cmd.status);
}
function commandVisualStateFromStatus(status) {
  const s = commandStatusKey(status);
  if (s==="completed" || s==="succeeded" || s==="success") return "succeeded";
  if (s==="failed" || s==="error") return "failed";
  if (s==="terminated" || s==="declined" || s==="canceled" || s==="cancelled" || s==="interrupted" || s==="unknown") return "terminated";
  if (commandIsRunningStatus(status)) return "running";
  return s ? "failed" : "running";
}
function commandStateSymbol(stateName) {
  if (stateName==="succeeded") return "✓";
  if (stateName==="failed") return "✕";
  if (stateName==="terminated") return "■";
  return "●";
}
function commandStatusNode(label, stateName) {
  const status = document.createElement("span");
  const visualState = stateName || "running";
  status.className = `cmd-status state-${visualState}`;
  const symbol = document.createElement("span");
  symbol.className = `cmd-symbol state-${visualState}`;
  symbol.textContent = commandStateSymbol(visualState);
  const text = document.createElement("span");
  text.textContent = label || "";
  status.append(symbol, text);
  return status;
}
function appendCommandMetaPart(meta, part) {
  if (meta.childNodes.length) meta.append(document.createTextNode(" · "));
  if (part instanceof Node) meta.append(part);
  else meta.append(document.createTextNode(part));
}
function commandStatusKey(status) {
  return String(status || "").toLowerCase().replace(/-/g, "_");
}
function commandIsRunningStatus(status) {
  const s = commandStatusKey(status);
  return s==="in_progress" || s==="inprogress" || s==="running";
}
// The server's clock, as this device's clock plus the offset between them. Every start time the
// server sends (`started_at_ms`) is on the server's clock, so an elapsed time measured from one
// against `Date.now()` is off by however far this device's clock is: a device ten minutes fast
// showed every command as taking ten minutes. `running_tasks` carries the server's clock.
// The offset is kept against the browser's monotonic clock (`browserNowMs`), which a step of the
// device's wall clock (an NTP sync, a hand correction) never moves; the wall clock stands in only
// until the first sample.
function serverNowMs() {
  return state.serverClockOffsetMs === null ? Date.now() : browserNowMs() + state.serverClockOffsetMs;
}
// A sample is the server's clock when it sent the message minus our monotonic clock when it
// arrived (`browserNowMs`). Delivery delay only ever makes a sample smaller than the true offset,
// so the largest seen on this socket is the best estimate; a monotonic clock that stood still
// while the device slept makes later samples larger, and the largest heals that too.
function noteServerClock(serverTimeMs, receivedAtMs) {
  const serverTime = Number(serverTimeMs);
  if (!Number.isFinite(serverTime) || serverTime <= 0) return;
  const sample = serverTime - receivedAtMs;
  state.serverClockOffsetMs = state.serverClockSampled ? Math.max(state.serverClockOffsetMs, sample) : sample;
  state.serverClockSampled = true;
}
function normalizeTimestampMs(value, fallback) {
  const n = Number(value);
  return Number.isFinite(n) && n > 0 ? n : fallback;
}
function formatDuration(ms) {
  const total = Math.max(0, Math.round(Number(ms || 0) / 1000));
  const hours = Math.floor(total / 3600);
  const minutes = Math.floor((total % 3600) / 60);
  const seconds = total % 60;
  const parts = [];
  if (hours) parts.push(`${hours} ${hours===1 ? "hour" : "hours"}`);
  if (minutes) parts.push(`${minutes} ${minutes===1 ? "minute" : "minutes"}`);
  if (!hours && (!minutes || seconds)) parts.push(`${seconds} ${seconds===1 ? "second" : "seconds"}`);
  return parts.join(" ");
}
function terminalCommandStatus(status, durationMs, opts) {
  const s = commandStatusKey(status);
  const label = s==="completed" ? "Succeeded" :
    s==="failed" ? "Failed" :
    s==="declined" ? "Declined" :
    s==="interrupted" ? "Interrupted" :
    s==="terminated" ? "Terminated" :
    s==="unknown" ? "No longer tracked" :
    status ? String(status) : "Finished";
  const text = durationMs === null || durationMs === undefined ? label : `${label} after ${formatDuration(durationMs)}`;
  return opts && opts.stopRequested ? `${text} (stop requested)` : text;
}
function updateRunningCommandDurations() {
  if (!state.runningCommands.size) return;
  for (const cmd of state.runningCommands.values()) {
    if (cmd.kind === "tool") {
      const body = toolBodyFor(cmd.id);
      const payload = state.toolPayloadsByItemId.get(cmd.id);
      if (body && payload && commandIsRunningStatus(payload.status)) renderItemBody(body, payload);
      continue;
    }
    const body = commandBodyFor(cmd.id);
    if (body) renderCommandBody(body, cmd);
  }
  renderRunningCommands();
}
function appendRunningCommandOutput(turnId, itemId, chunk) {
  const key = scopedItemKey(turnId, itemId);
  const cmd = state.runningCommands.get(key);
  if (!cmd) return false;
  // Retain the full streamed output (not just a tail): the inline row renders only a bounded
  // preview, but the output overlay shows the complete log as it streams. The server still keeps
  // the authoritative full output and sends it on completion.
  cmd.output = (cmd.output || "") + (chunk || "");
  const body = commandBodyFor(key);
  if (body) renderCommandBody(body, cmd);
  else refreshOutputOverlay(key);
  renderRunningCommands();
  return true;
}
function detachRunningCommands() {
  for (const cmd of state.runningCommands.values()) {
    if (commandIsRunningStatus(cmd.status)) {
      cmd.afterTurn = true;
    }
  }
  renderRunningCommands();
}
function finishRunningCommand(item, turnId) {
  const key = scopedItemKey(turnId, item && item.id);
  if (!key) return;
  // Seen settle for ourselves; nothing left to go and ask about.
  state.lateItemWatch.delete(key);
  const p = item && item.payload;
  if (p && p.kind==="command_execution" && commandIsRunningStatus(p.status)) {
    const cmd = commandFromItem(item, p, turnId, key, state.runningCommands.get(key));
    state.runningCommands.set(key, cmd);
    state.endedCommandsByItemId.delete(key);
    let body = commandBodyFor(key);
    if (body) {
      state.commandBodyElsByItemId.set(key, body);
      state.commandMsgElsByItemId.set(key, body.parentElement);
      renderCommandBody(body, cmd);
    }
  } else {
    const existing = state.runningCommands.get(key);
    const descriptor = commandOutputDescriptor(p && p.output);
    // A late terminal completion cannot be fetched until M9. Preserve output already observed by
    // this browser for the rest of the session, but release ordinary completed accumulation.
    if (existing && existing.output && descriptor && descriptor.output_available === false) {
      existing.status = (p && p.status) || existing.status;
      state.endedCommandsByItemId.set(key, { command:existing, status:existing.status, lateLocalOutput:true });
    } else {
      state.endedCommandsByItemId.delete(key);
    }
    state.runningCommands.delete(key);
    refreshOutputOverlay(key);
  }
  renderRunningCommands();
}
function renderRunningCommandSnapshot(commands) {
  const seen = new Set();
  for (const info of commands) {
    const key = scopedItemKey(info.turn_id, info.item_id);
    if (!key) continue;
    seen.add(key);
    const existing = state.runningTasks.get(key);
    const cmd = commandFromParts({
      id:key,
      kind:info.kind,
      turnId:idKey(info.turn_id),
      harnessItemId:info.harness_item_id || "",
      command:info.command || "",
      description:info.description || "",
      cwd:info.cwd || "",
      server:info.server || "",
      status:info.status || "in_progress",
      processId:info.process_id || "",
      startedAtMs:normalizeTimestampMs(info.started_at_ms, existing ? existing.startedAtMs : null),
      output:"",
      afterTurn:!!info.after_turn,
      terminating:info.terminating !== undefined ? !!info.terminating : !!(existing && existing.terminating)
    });
    if (cmd.terminating) state.commandStopRequestedByItemId.add(key);
    else state.commandStopRequestedByItemId.delete(key);
    state.runningTasks.set(key, cmd);
    // The server says this task outlived its turn, so its turn is already persisted and the item
    // will only ever reach us late. Remember it: this map is our own, not a projection of the
    // snapshot, because it has to survive the disconnect that loses the snapshot.
    if (cmd.afterTurn) state.lateItemWatch.set(key, { turnId:cmd.turnId, itemId:info.item_id });
    adoptRunningTaskState(key, cmd);
  }

  for (const [id] of Array.from(state.runningTasks.entries())) {
    if (seen.has(id)) continue;
    state.runningTasks.delete(id);
    state.commandStopRequestedByItemId.delete(id);
    if (state.pendingTaskNavigation === id || state.pendingTaskOpen === id) {
      state.pendingTaskNavigation = null;
      state.pendingTaskOpen = null;
      state.taskIntentSeq++;
    }
  }
  // A watched item the snapshot no longer lists has settled. If it settled while we were connected
  // the transcript event already landed and the entry is long gone; if it settled while we were
  // away, this is the only notice we get, so go and read it.
  for (const [key, watch] of Array.from(state.lateItemWatch.entries())) {
    if (seen.has(key)) continue;
    reconcileLateItem(key, watch);
  }
  renderRunningCommands();
}
// Fetch one settled item that completed while this client was not listening, and upsert it.
//
// The entry stays in the watch set unless the item comes back `completed`: a failed request or a
// still-`started` answer means try again on the next snapshot, and dropping it would make one lost
// response a stale row until the page is reloaded.
async function reconcileLateItem(key, watch) {
  const projectId = state.projectId;
  const threadId = state.threadId;
  const generation = state.activeViewGeneration;
  if (!projectId || !threadId || !watch.turnId || !watch.itemId) return;
  // Snapshots can arrive faster than this request completes, and every one of them finds the same
  // entry missing. One request per watched item at a time.
  if (watch.pending) return;
  watch.pending = true;
  try {
    const response = await fetch(turnItemUrl(projectId, threadId, watch.turnId, watch.itemId));
    if (!response.ok) return;
    const body = await response.json();
    if (body.state !== "completed" || !body.item) return;
    if (state.activeViewGeneration !== generation ||
        state.projectId !== projectId || state.threadId !== threadId) return;
    state.lateItemWatch.delete(key);
    addItem(body.item, watch.turnId, true);
  } catch (e) {
    // Reconciliation is best-effort: the row stays as it is and the next snapshot retries.
    console.warn("Giskard could not reconcile a late item completion.", { key, error:String(e) });
  } finally {
    watch.pending = false;
  }
}
function renderRunningCommands() {
  const cmds = Array.from(state.runningTasks.values());
  renderTasksButton(cmds);
  if (!$("tasksMenu").hidden) renderTasksMenu(cmds);
}

/* Git status line (above the composer).
 *
 * Status is fetched per thread open, so `gitRepoByWorkspace` remembers only whether a workspace is a
 * repository at all: that is what decides whether the row exists, and caching just that much keeps
 * the composer from shifting down when you move between threads of a project already known to be
 * one. The status itself is always refetched.
 *
 * The key is the workspace, not the project, because a thread isolated in a Git worktree has its
 * own: keying by project would answer for one workspace under the name of another the moment you
 * moved between an isolated thread and an ordinary one. */

/* Every Git read is scoped to the thread on screen, so the row, its file list and the diffs it
   opens all describe one tree. A draft has no thread yet and reads the project's workspace, which
   is what the server does with an absent `thread_id`. */
function gitScopeQuery() {
  return state.threadId ? `thread_id=${encodeURIComponent(state.threadId)}` : "";
}

function gitWorkspaceKey() {
  return `${state.projectId || ""}:${state.threadId || ""}`;
}
const GIT_SECTIONS = [
  { key:"conflicted", label:"Conflicts" },
  { key:"staged", label:"Staged" },
  { key:"unstaged", label:"Not staged" },
  { key:"untracked", label:"Untracked" }
];
/* Below this many characters a branch name is more confusing than absent, so the line stops
   shrinking it and drops whole segments instead. */
const GIT_BRANCH_MIN_CHARS = 10;
/* Directory length in a file row past which leading path segments are dropped. */
const GIT_PATH_DIR_MAX = 34;

function cancelGitRefresh() {
  clearTimeout(state.gitRefreshTimer);
  state.gitRefreshTimer = null;
  state.gitRefreshQueued = false;
}

function resetGitState() {
  cancelGitRefresh();
  state.gitStatus = null;
  state.gitBodyHtml = null;
  state.gitLoading = false;
  state.gitError = null;
  state.gitExpanded = false;
  state.gitCommitOpen.clear();
  state.gitCommitFiles.clear();
  state.gitCommitPending.clear();
  state.gitCommitFailed.clear();
  state.gitRequestSeq += 1;
  renderGitLine();
}

function gitDirtyCount(status) {
  return status && Array.isArray(status.files) ? status.files.length : 0;
}

function gitBranchName(status) {
  if (!status || !status.is_repository) return "";
  if (status.branch) return status.branch;
  if (status.head) return status.head;
  return status.detached ? "detached" : "HEAD";
}

/* Split a branch name into a dimmable leading path and the segment that identifies it, shortening
   to fit `budget` characters. Segments are shed in order — the prefix first, then the head of the
   tail — because the tail is what distinguishes one branch from another. */
function gitBranchParts(name, budget) {
  name = String(name || "");
  const cut = name.lastIndexOf("/");
  const prefix = cut >= 0 ? name.slice(0, cut + 1) : "";
  const tail = cut >= 0 ? name.slice(cut + 1) : name;
  if (name.length <= budget) return { prefix, tail };
  if (tail.length <= budget) return { prefix: prefix ? "…/" : "", tail };
  const keep = Math.max(GIT_BRANCH_MIN_CHARS, budget - 1);
  return { prefix:"", tail: "…" + tail.slice(tail.length - keep) };
}

/* Character budget for the branch, by viewport tier. The row's real width also depends on the
   sidebar, so this is an approximation with `overflow:hidden` on .git-branch as the backstop —
   deliberately preferred over measuring, which would need a layout pass on every render. */
function gitBranchBudget() {
  const width = window.innerWidth || 1024;
  if (width < 480) return 22;
  if (width < 820) return 34;
  return 60;
}

function gitLineState() {
  if (state.gitError) return "error";
  const status = state.gitStatus;
  if (!status || !status.is_repository) return state.gitLoading ? "loading" : "unavailable";
  if (status.conflicted_count) return "conflicted";
  return status.dirty ? "dirty" : "clean";
}

function gitFileSections(status) {
  const files = status && Array.isArray(status.files) ? status.files : [];
  const sections = { conflicted:[], staged:[], unstaged:[], untracked:[] };
  for (const file of files) {
    if (!file) continue;
    if (file.kind === "unmerged") { sections.conflicted.push(file); continue; }
    if (file.kind === "untracked") { sections.untracked.push(file); continue; }
    // A file edited both in the index and in the worktree is genuinely in two states, so it is
    // listed under each — the same way `git status` reports it twice.
    if (file.index_status && file.index_status !== "unmodified") sections.staged.push(file);
    if (file.worktree_status && file.worktree_status !== "unmodified") sections.unstaged.push(file);
  }
  return sections;
}

/* The line is hidden until the project is known to be a repository, so it never appears and then
   vanishes on a workspace that isn't one. A project already seen this session is known before its
   fetch returns, so from the second thread open onward the row renders at its final height and the
   composer doesn't move. */
function gitLineVisible(stateName) {
  if (!state.projectId) return false;
  if (stateName === "error") return true;
  if (stateName === "unavailable") return false;
  if (stateName === "loading") return state.gitRepoByWorkspace.get(gitWorkspaceKey()) === true;
  return true;
}

function renderGitLine() {
  const line = $("gitLine");
  if (!line) return;
  const status = state.gitStatus;
  const stateName = gitLineState();
  const visible = gitLineVisible(stateName);
  line.hidden = !visible;
  if (!visible) { setGitExpanded(false, { skipRender:true }); return; }

  line.className = `git-line state-${stateName}${state.gitExpanded ? " expanded" : ""}`;
  const loadingFirst = stateName === "loading";
  const commitCount = gitCommitCount(status);
  // A branch whose work is committed has a clean tree and still has something to list, so the line
  // opens on commits too. Without this the section would disappear the moment the last edit was
  // committed — the state it exists to describe.
  const expandable = stateName === "dirty" || stateName === "conflicted" || commitCount > 0;
  const dirty = gitDirtyCount(status);

  $("gitIcon").firstElementChild.setAttribute("href", status && status.detached ? "#gi-detached" : "#gi-branch");
  $("gitCaret").hidden = !expandable;

  const branch = $("gitBranch");
  if (loadingFirst) {
    branch.innerHTML = `<span class="git-skeleton" style="width:104px"></span>`;
    branch.removeAttribute("title");
  } else if (stateName === "error") {
    branch.textContent = "Git status unavailable";
    branch.title = state.gitError || "";
  } else {
    const name = gitBranchName(status);
    const parts = gitBranchParts(name, gitBranchBudget());
    // A detached HEAD is named by its commit, with the state itself as a dim note after it — so it
    // reads as "this revision, detached" rather than as a branch called "detached".
    const note = status && status.detached ? `<span class="git-branch-note">detached</span>` : "";
    branch.innerHTML = `${parts.prefix ? `<span class="git-branch-prefix">${escapeHtml(parts.prefix)}</span>` : ""}${escapeHtml(parts.tail)}${note}`;
    branch.title = status && status.detached ? `Detached HEAD at ${name}` : name;
  }

  const sync = $("gitSync");
  const ahead = status && status.ahead ? status.ahead : 0;
  const behind = status && status.behind ? status.behind : 0;
  sync.hidden = loadingFirst || (!ahead && !behind);
  if (!sync.hidden) {
    sync.innerHTML = [
      ahead ? `<span class="git-ahead">↑${ahead}</span>` : "",
      behind ? `<span class="git-behind">↓${behind}</span>` : ""
    ].join("");
    sync.title = [
      ahead ? `${ahead} commit${ahead === 1 ? "" : "s"} ahead of upstream` : "",
      behind ? `${behind} commit${behind === 1 ? "" : "s"} behind upstream` : ""
    ].filter(Boolean).join(" · ");
  }

  // The working tree's figures live in one of two nodes: a button while there is a diff behind them
  // to open, and a plain span while there is not — still loading, unreadable, or clean. Two nodes
  // rather than one button that disables, so a clean row carries no control at all.
  const countLabel = gitCountLabel(status, stateName, dirty);
  const reviewTree = $("gitReviewTree");
  const countStatic = $("gitCountStatic");
  // Dirty is not the same as reviewable: an untracked-only tree is dirty, but `git diff` and
  // `git diff --cached` do not report untracked files, so the whole-tree diff comes back empty.
  const reviewable = expandable && !loadingFirst && gitHasWorkingDiff(status);
  reviewTree.hidden = !reviewable;
  countStatic.hidden = reviewable || !countLabel;
  if (loadingFirst) countStatic.innerHTML = `<span class="git-skeleton" style="width:26px"></span>`;
  else if (reviewable) $("gitCount").textContent = countLabel;
  else countStatic.textContent = countLabel;

  const diffstat = $("gitDiffstat");
  const added = status && status.added_total ? status.added_total : 0;
  const deleted = status && status.deleted_total ? status.deleted_total : 0;
  // Hidden outright below 820px too — see app.css. The count beside it is what keeps the button
  // itself on screen at every width.
  diffstat.hidden = !reviewable || (!added && !deleted);
  if (!diffstat.hidden) diffstat.innerHTML = gitDiffstatHtml(added, deleted);
  // The chip is figures alone, so what it opens is said in its name and its tooltip rather than on
  // its face. Set on the button, not on the diffstat inside it, so one hover gives one answer.
  if (reviewable) {
    const label = gitReviewTreeLabel(dirty, added, deleted);
    reviewTree.title = label;
    reviewTree.setAttribute("aria-label", label);
  }

  // The commits scope is independent of the working tree's: a branch with both shows both counts,
  // and a clean branch with commits shows only this one.
  const reviewCommits = $("gitReviewCommits");
  reviewCommits.hidden = loadingFirst || !commitCount;
  if (!reviewCommits.hidden) {
    $("gitCommitCount").textContent = String(commitCount);
    const label = gitReviewCommitsLabel(status, commitCount);
    reviewCommits.title = label;
    reviewCommits.setAttribute("aria-label", label);
  }

  const toggle = $("gitLineToggle");
  toggle.disabled = !expandable;
  toggle.setAttribute("aria-expanded", state.gitExpanded && expandable ? "true" : "false");
  toggle.title = gitLineTitle(status, stateName, dirty);
  $("gitRefresh").hidden = false;

  if (!expandable && state.gitExpanded) setGitExpanded(false, { skipRender:true });
  $("gitLineBody").hidden = !state.gitExpanded;
  if (state.gitExpanded) renderGitLineBody();
}

function gitCountLabel(status, stateName, dirty) {
  if (stateName === "loading") return "…";
  if (stateName === "error") return "";
  if (stateName === "conflicted") {
    const conflicts = status.conflicted_count;
    const label = `${conflicts} conflict${conflicts === 1 ? "" : "s"}`;
    // The total is only worth showing when there is something beyond the conflicts.
    return conflicts === dirty ? label : `${label} · ${dirty}`;
  }
  return status && status.dirty ? String(dirty) : "clean";
}

/* Whether the whole-tree diff has anything in it. `dirty` is not that question: it is
   `!files.is_empty()`, and untracked files are in `files` — but the diff endpoint runs
   `git diff --cached` and `git diff`, and neither reports a file Git is not tracking. So a tree
   holding nothing but new files is dirty, lists its rows, and has an empty diff behind them.
   The three tracked counts are exactly what those two commands can show, and the parser already
   excludes untracked entries from each of them. */
function gitHasWorkingDiff(status) {
  if (!status) return false;
  return ((status.staged_count || 0) + (status.unstaged_count || 0) + (status.conflicted_count || 0)) > 0;
}

/* How many commits this branch holds that its base does not. The server's own total, never the
   length of the listed commits: the list is capped, and the row reports the truth. */
function gitCommitCount(status) {
  return status && status.commit_count ? status.commit_count : 0;
}

/* The commits count is a node and a number, so its name carries the words — including the base it
   is counted against, which is detected rather than configured and so is worth stating wherever
   there is room for it. */
function gitReviewCommitsLabel(status, count) {
  const base = status && status.base ? status.base : "the base branch";
  return `Review ${count} commit${count === 1 ? "" : "s"} on top of ${base}`;
}

/* What the figures open, spelled out for the tooltip and the accessible name — the row has no width
   for it, and a number on its own does not say it can be clicked. The line counts are dropped when
   there are none to report (a binary-only or wholly untracked change) rather than printed as a pair
   of zeroes. */
function gitReviewTreeLabel(dirty, added, deleted) {
  const files = `${dirty} changed file${dirty === 1 ? "" : "s"}`;
  const lines = added || deleted
    ? `, ${added} line${added === 1 ? "" : "s"} added, ${deleted} removed`
    : "";
  return `Review the working tree — ${files}${lines}`;
}

function gitLineTitle(status, stateName, dirty) {
  if (stateName === "loading") return "Loading Git status…";
  if (stateName === "error") return "Git status unavailable: " + (state.gitError || "");
  if (stateName === "conflicted") return `${status.conflicted_count} conflicted file${status.conflicted_count === 1 ? "" : "s"} — click to list the changes`;
  const commits = gitCommitCount(status);
  // A clean tree with commits is still worth opening, so the tooltip has to say so rather than
  // reporting "clean" on a row whose caret invites a click.
  if (!status || !status.dirty) {
    return commits
      ? `Working tree clean — click to list ${commits} commit${commits === 1 ? "" : "s"}`
      : "Working tree clean";
  }
  const changed = `${dirty} changed file${dirty === 1 ? "" : "s"}`;
  return commits
    ? `${changed} and ${commits} commit${commits === 1 ? "" : "s"} — click to list them`
    : `${changed} — click to list them`;
}

function renderGitLineBody() {
  const body = $("gitLineBody");
  const status = state.gitStatus;
  if (!status || !status.is_repository) { body.innerHTML = ""; state.gitBodyHtml = null; return; }
  const sections = gitFileSections(status);
  const files = GIT_SECTIONS
    .filter(section => sections[section.key].length)
    .map(section => renderGitSection(section, sections[section.key]))
    .join("");
  // Commits sit last: the working tree is what the next turn will touch, so it keeps the top of the
  // list, and settled work reads as history below it.
  const commits = renderGitCommitSection(status);
  const html = (files + commits) || `<div class="git-empty">No changed files.</div>`;
  // The collapsed line re-renders on refresh and on every viewport tier change, and rebuilding an
  // unchanged list would throw away the reader's scroll position in it. Which commit rows are open
  // is part of the markup this compares, so a refresh that changes nothing leaves them open.
  if (state.gitBodyHtml === html) return;
  state.gitBodyHtml = html;
  body.innerHTML = html;
  body.querySelectorAll("[data-git-diff]").forEach(row => {
    row.onclick = () => openGitDiff(row.dataset.gitDiff, row.dataset.gitSide);
  });
  // An untracked row opens the file itself, in the same overlay a path link uses: there is nothing
  // to diff it against, and reading a new file is what the row is for.
  body.querySelectorAll("[data-git-file]").forEach(row => {
    row.onclick = () => openCodeOverlay(row.dataset.gitFile, null);
  });
  body.querySelectorAll("[data-git-commit]").forEach(row => {
    row.onclick = () => toggleGitCommit(row.dataset.gitCommit);
  });
  body.querySelectorAll("[data-git-commit-all]").forEach(row => {
    row.onclick = () => openGitCommitDiff(row.dataset.gitCommitAll, null);
  });
  body.querySelectorAll("[data-git-commit-file]").forEach(row => {
    row.onclick = () => openGitCommitDiff(row.dataset.gitCommitFile, row.dataset.gitPath);
  });
}

/* The commits on this branch that its base does not have, newest first. Absent entirely when there
   are none — on the base branch itself, or on a branch whose work is all merged. */
function renderGitCommitSection(status) {
  const count = gitCommitCount(status);
  if (!count) return "";
  const commits = Array.isArray(status.commits) ? status.commits : [];
  const base = status.base ? `<span class="git-section-base">on top of ${escapeHtml(status.base)}</span>` : "";
  const rows = commits.map(commit => renderGitCommitRow(commit)).join("");
  // The list is capped, so when it does not reach the count it says so rather than just ending.
  const more = status.commits_truncated
    ? `<div class="git-empty">${commits.length} of ${count} shown</div>`
    : "";
  return `<div class="git-section-title">Commits <span class="muted">${count}</span>${base}<span class="git-section-rule"></span></div>${rows}${more}`;
}

function renderGitCommitRow(commit) {
  const sha = String(commit && commit.sha ? commit.sha : "");
  if (!sha) return "";
  const title = String(commit.title || "");
  const open = state.gitCommitOpen.has(sha);
  const files = state.gitCommitFiles.get(sha);
  const failed = state.gitCommitFailed.has(sha);
  // Two commits have nothing behind them, and neither gets a control: a merge, whose diffstat
  // against any single parent would be a fiction, and an empty commit, which changed nothing at
  // all. The same "no diff, no button" rule the clean working tree follows, and the row is a label
  // rather than a disclosure in both cases.
  const inert = commit.is_merge || !commit.files_changed;
  const figures = inert
    ? `<span class="git-commit-static">${commit.is_merge ? "merge" : "empty"}</span>`
    : `<button type="button" class="git-review" data-git-commit-all="${escapeAttr(sha)}"
        title="${escapeAttr(gitCommitReviewLabel(commit))}" aria-label="${escapeAttr(gitCommitReviewLabel(commit))}">
        <span class="git-commit-files">${commit.files_changed} file${commit.files_changed === 1 ? "" : "s"}</span>
        <span class="git-file-stat">${gitDiffstatHtml(commit.added || 0, commit.deleted || 0)}</span>
      </button>`;
  // A read that failed says so and stays retryable, rather than being remembered as a commit with
  // no files — which would be indistinguishable from the truth and could never be corrected.
  const body = open
    ? `<div class="git-commit-body">${failed
        ? `<div class="git-commit-loading">Could not list this commit's files — click the row to retry.</div>`
        : files
        ? (files.length ? files.map(file => renderGitCommitFileRow(sha, file)).join("") : `<div class="git-commit-loading">No files in this commit.</div>`)
        : `<div class="git-commit-loading">Loading…</div>`}</div>`
    : "";
  return `<div class="git-commit${open ? " expanded" : ""}">
    <div class="git-commit-head">
      <button type="button" class="git-commit-toggle" data-git-commit="${escapeAttr(sha)}"
              aria-expanded="${open ? "true" : "false"}"${inert ? " disabled" : ""}
              title="${escapeAttr(gitCommitRowTitle(commit))}">
        <span class="git-caret" aria-hidden="true">▸</span>
        <span class="git-commit-node" aria-hidden="true"></span>
        <span class="git-commit-sha">${escapeHtml(sha)}</span>
        <span class="git-commit-title">${escapeHtml(title)}</span>
      </button>
      ${figures}
    </div>
    ${body}
  </div>`;
}

/* A file as one commit changed it. Unlike a working-tree row this always opens: the diff is read
   from history, so a path the commit deleted still has one, and no thread is needed to read a file
   that is not on disk. Binary files are the exception — there is nothing to render. */
function renderGitCommitFileRow(sha, file) {
  const path = String(file.path || "");
  const name = file.old_path ? `${file.old_path} → ${path}` : path;
  // Only a file the server marked binary is inert. Absent counts are not the same thing: a numstat
  // read that failed leaves every file without them, and treating that as binary would make a whole
  // commit's files unopenable rather than merely unmeasured.
  const action = file.binary
    ? ` disabled title="${escapeAttr(name)} — binary file"`
    : ` data-git-commit-file="${escapeAttr(sha)}" data-git-path="${escapeAttr(path)}" title="${escapeAttr(name)}"`;
  const counted = typeof file.added === "number" || typeof file.deleted === "number";
  const stat = file.binary ? `<span class="muted">bin</span>`
    : counted ? gitDiffstatHtml(file.added || 0, file.deleted || 0)
    : "";
  return `<button type="button" class="git-file"${action}>
    <span class="git-file-status status-${escapeAttr(file.status || "modified")}">${escapeHtml(gitStatusCode(file.status))}</span>
    <span class="git-file-path">${renderGitPath(path)}</span>
    <span class="git-file-stat">${stat}</span>
  </button>`;
}

function gitCommitReviewLabel(commit) {
  const files = `${commit.files_changed} file${commit.files_changed === 1 ? "" : "s"}`;
  return `Review ${commit.sha} — ${files}, ${commit.added || 0} line${commit.added === 1 ? "" : "s"} added, ${commit.deleted || 0} removed`;
}

function gitCommitRowTitle(commit) {
  const name = `${commit.sha} ${commit.title}`;
  if (commit.is_merge) return `${name} — a merge, so it has no diffstat of its own`;
  if (!commit.files_changed) return `${name} — an empty commit, with no files to list`;
  return `${name} — click to list its files`;
}

/* Open or close one commit's file list, reading it the first time. The files are cached per sha:
   history does not change under a rebase of someone else's making, and the list re-renders on every
   status poll, so a second read would be pure cost. */
async function toggleGitCommit(sha) {
  if (!sha) return;
  if (state.gitCommitOpen.has(sha)) {
    state.gitCommitOpen.delete(sha);
    state.gitBodyHtml = null;
    renderGitLineBody();
    return;
  }
  state.gitCommitOpen.add(sha);
  // Re-opening a row whose read failed is the retry: the failure is cleared here so the row shows
  // "Loading…" again and the request below runs a second time.
  state.gitCommitFailed.delete(sha);
  state.gitBodyHtml = null;
  renderGitLineBody();
  if (state.gitCommitFiles.has(sha) || state.gitCommitPending.has(sha)) return;

  // The whole view, not just the project: switching threads within one project keeps the project id,
  // and a commit read is scoped to a thread's workspace, so a project-only guard would file one
  // thread's commit under a sha the reader is now looking at in another.
  const view = captureActiveViewIdentity();
  state.gitCommitPending.add(sha);
  try {
    const scope = gitScopeQuery();
    const res = await api("GET", `/api/projects/${view.projectId}/git/commit?sha=${encodeURIComponent(sha)}${scope ? `&${scope}` : ""}`);
    if (!activeViewIdentityIsCurrent(view)) return;
    state.gitCommitFiles.set(sha, Array.isArray(res && res.files) ? res.files : []);
    state.gitBodyHtml = null;
    renderGitLine();
  } catch (e) {
    if (!activeViewIdentityIsCurrent(view)) return;
    // Recorded as a failure, never as an empty commit: caching `[]` here would be indistinguishable
    // from a commit that really changed nothing, and the row could never be corrected.
    state.gitCommitFailed.add(sha);
    state.gitBodyHtml = null;
    renderGitLine();
    notice("Could not list that commit's files: " + apiFailureMessage(e), "error");
  } finally {
    state.gitCommitPending.delete(sha);
  }
}

function renderGitSection(section, files) {
  const rows = files.map(file => renderGitFileRow(file, section.key)).join("");
  return `<div class="git-section-title">${escapeHtml(section.label)} <span class="muted">${files.length}</span><span class="git-section-rule"></span></div>${rows}`;
}

function renderGitFileRow(file, sectionKey) {
  const path = String(file.path || "");
  const status = gitRowStatus(file, sectionKey);
  // Untracked files have nothing to diff against, so the row never opens a diff — an overlay that
  // could only report an empty one. It opens the file instead; see gitFileOpenable.
  const canDiff = sectionKey !== "untracked";
  const canOpen = !canDiff && gitFileOpenable(path, !!state.threadId);
  const title = gitRowTitle(file, path, canDiff, canOpen);
  // The row carries its own side, so a path listed under both Staged and Not staged opens the diff
  // that matches the row's line counts rather than the two concatenated.
  const side = gitSectionSide(sectionKey);
  const action = canDiff
    ? ` data-git-diff="${escapeAttr(path)}" data-git-side="${escapeAttr(side)}"`
    : (canOpen ? ` data-git-file="${escapeAttr(path)}"` : " disabled");
  return `<button type="button" class="git-file" title="${escapeAttr(title)}"${action}>
    <span class="git-file-status status-${escapeAttr(status.kind)}">${escapeHtml(status.code)}</span>
    <span class="git-file-path">${renderGitPath(path)}</span>
    <span class="git-file-stat">${renderGitFileStat(file, sectionKey, canDiff)}</span>
  </button>`;
}

/* A conflict lives in the worktree, so it reads the unstaged side — same as its line counts. */
function gitSectionSide(sectionKey) {
  return sectionKey === "staged" ? "staged" : "unstaged";
}

/* An untracked path has nothing to diff, but it is still a file worth reading — a new source file,
   an uncommitted plan — so its row opens the source overlay rather than staying inert. Two paths
   are not files to open: a collapsed untracked directory, which git reports with a trailing slash,
   and any path while no thread is open, since the overlay reads a file as one thread's workspace
   sees it and a draft has no thread to read it through yet. */
function gitFileOpenable(path, hasThread) {
  return !!hasThread && !!path && !String(path).endsWith("/");
}

/* A row that does nothing when clicked has to say why, so the two inert untracked cases name their
   reason after the path; every other row is titled by the path alone. */
function gitRowTitle(file, path, canDiff, canOpen) {
  const name = file.old_path ? `${file.old_path} → ${path}` : path;
  if (canDiff || canOpen) return name;
  if (path.endsWith("/")) return `${name} — untracked directory`;
  return `${name} — opens once this draft has a thread to read the file through`;
}

/* The basename is the identifier and the directory is context, so the directory is dimmed and
   shortened from the left when it is long — the tail of a path is what you are reading. */
function renderGitPath(path) {
  // An untracked directory is reported collapsed, with a trailing slash. Its own name is the
  // identifier, so the slash is set aside before splitting and put back on the name — otherwise
  // the whole entry reads as a directory with no file in it.
  const isDirectory = path.endsWith("/");
  const bare = isDirectory ? path.slice(0, -1) : path;
  const cut = bare.lastIndexOf("/");
  const name = escapeHtml((cut < 0 ? bare : bare.slice(cut + 1)) + (isDirectory ? "/" : ""));
  if (cut < 0) return `<span class="git-file-name">${name}</span>`;
  let dir = bare.slice(0, cut + 1);
  if (dir.length > GIT_PATH_DIR_MAX) {
    const segments = dir.split("/").filter(Boolean);
    while (segments.length > 1 && segments.join("/").length + 2 > GIT_PATH_DIR_MAX) segments.shift();
    const shortened = "…/" + segments.join("/") + "/";
    // A single long directory name can't be shortened by dropping segments — prefixing it would
    // only make it longer — so it is left to the row's own overflow handling.
    if (shortened.length < dir.length) dir = shortened;
  }
  return `<span class="git-file-dir">${escapeHtml(dir)}</span><span class="git-file-name">${name}</span>`;
}

/* Line counts for the side of the file this row represents — a file staged and then modified again
   appears in two sections, and each row reports only its own side rather than repeating a combined
   figure. A conflict lives in the worktree, so it reads the unstaged side. */
function renderGitFileStat(file, sectionKey, canDiff) {
  if (!canDiff) return `<span class="muted">new</span>`;
  // A conflict is diffed against each merge stage, so there is no single count to show; the row's
  // `U` and its section already say what it is.
  if (sectionKey === "conflicted") return "";
  const staged = sectionKey === "staged";
  const added = staged ? file.staged_added : file.unstaged_added;
  const deleted = staged ? file.staged_deleted : file.unstaged_deleted;
  if (typeof added !== "number" && typeof deleted !== "number") return `<span class="muted">bin</span>`;
  return gitDiffstatHtml(added || 0, deleted || 0);
}

function gitDiffstatHtml(added, deleted) {
  return `<span class="git-added${added ? "" : " git-zero"}">+${added}</span><span class="git-deleted${deleted ? "" : " git-zero"}">−${deleted}</span>`;
}

function gitRowStatus(file, sectionKey) {
  if (sectionKey === "untracked") return { code:"?", kind:"untracked" };
  if (sectionKey === "conflicted") return { code:"U", kind:"unmerged" };
  const name = sectionKey === "staged" ? file.index_status : file.worktree_status;
  return { code:gitStatusCode(name), kind:name || "modified" };
}

function gitStatusCode(status) {
  if (status === "modified") return "M";
  if (status === "added") return "A";
  if (status === "deleted") return "D";
  if (status === "renamed") return "R";
  if (status === "copied") return "C";
  if (status === "typechange") return "T";
  if (status === "unmerged") return "U";
  if (status === "untracked") return "?";
  return "•";
}

async function loadGitStatus(pid) {
  pid = pid || state.projectId;
  if (!pid) return;
  const requestSeq = ++state.gitRequestSeq;
  cancelGitRefresh();   // this read covers every change announced so far
  state.gitLoading = true;
  state.gitError = null;
  renderGitLine();
  try {
    const scope = gitScopeQuery();
    const res = await api("GET", `/api/projects/${pid}/git/status${scope ? `?${scope}` : ""}`);
    if (requestSeq !== state.gitRequestSeq || state.projectId !== pid) return;
    state.gitStatus = res;
    state.gitError = res && res.error ? res.error : null;
    state.gitRepoByWorkspace.set(gitWorkspaceKey(), !!(res && res.is_repository));
  } catch (e) {
    if (requestSeq !== state.gitRequestSeq || state.projectId !== pid) return;
    state.gitStatus = null;
    state.gitError = apiFailureMessage(e) || "Could not load git status.";
  } finally {
    if (requestSeq === state.gitRequestSeq && state.projectId === pid) {
      state.gitLoading = false;
      renderGitLine();
      // The draft's worktree field reads this status twice over: whether the project is a
      // repository at all, and how much uncommitted work would stay behind.
      renderGitStrategyControl();
      // The tree changed while it was being read, so this answer may predate the change.
      if (state.gitRefreshQueued) {
        state.gitRefreshQueued = false;
        scheduleGitRefresh();
      }
    }
  }
}

/* The working tree moves while agents work, so the line follows it rather than showing what was
   true when the thread was opened. The server announces a workspace that may have changed, whichever
   thread changed it (spec GW1): a sub-agent works in its parent's workspace, and threads without a
   worktree share the project's checkout, so the events of the thread on screen are not enough. */
function handleGitWorkspaceChanged(msg) {
  if (!state.projectId || String(msg.project_id) !== String(state.projectId)) return;
  // Until a first status says which workspace this view reads, any of the project's may be it.
  if (state.gitStatus
      && (msg.worktree_thread_id || null) !== (state.gitStatus.worktree_thread_id || null)) return;
  scheduleGitRefresh();
}

/* One request answers every change announced in this window. The window starts at the first and is
   not extended by later ones: an agent running one command after another would otherwise postpone
   the refresh for as long as it works. Nothing is scheduled for a workspace that is not a
   repository. */
const GIT_REFRESH_DELAY_MS = 1200;

function scheduleGitRefresh() {
  if (!state.projectId) return;
  // Checked before the line's visibility: a first load keeps the line hidden until it answers.
  if (state.gitLoading) { state.gitRefreshQueued = true; return; }
  if (state.gitRefreshTimer || $("gitLine").hidden) return;
  state.gitRefreshTimer = setTimeout(() => {
    state.gitRefreshTimer = null;
    if (state.projectId && !$("gitLine").hidden) loadGitStatus(state.projectId);
  }, GIT_REFRESH_DELAY_MS);
}

function setGitExpanded(expanded, opts) {
  expanded = !!expanded;
  if (state.gitExpanded === expanded) {
    if (!(opts && opts.skipRender)) renderGitLine();
    return;
  }
  state.gitExpanded = expanded;
  if (!(opts && opts.skipRender)) renderGitLine();
}

/* Both diff openers capture the project up front and drop the response if the user has moved on,
   the same guard `loadGitStatus` uses — otherwise switching projects mid-request opens an overlay
   holding the previous project's diff. */
async function openGitDiff(path, side) {
  const pid = state.projectId;
  if (!pid || !path || state.gitDiffPending) return;
  const scope = gitScopeQuery();
  const query = `path=${encodeURIComponent(path)}${side ? `&side=${encodeURIComponent(side)}` : ""}${scope ? `&${scope}` : ""}`;
  state.gitDiffPending = true;
  try {
    const res = await api("GET", `/api/projects/${pid}/git/diff?${query}`);
    if (state.projectId !== pid) return;
    if (!res || res.is_empty || !String(res.diff || "").trim()) {
      notice(`No ${side === "staged" ? "staged " : ""}diff available for ${path}.`, "warning");
      return;
    }
    openDiffOverlay(path, res.diff, { label: side === "staged" ? "Staged diff" : "Diff" });
  } catch (e) {
    if (state.projectId !== pid) return;
    notice("Could not load git diff: " + apiFailureMessage(e), "error");
  } finally {
    state.gitDiffPending = false;
  }
}

/* One commit's diff, whole or for a single file within it. History, not the working tree: the
   viewer's details line carries the sha ("Diff at <sha>", "Commit <sha>"), which is the only thing
   separating this from the working-tree diff of the same path. */
async function openGitCommitDiff(sha, path) {
  if (!state.projectId || !sha || state.gitDiffPending) return;
  // Captured whole, because a diff is read through one thread's workspace: a project-only guard
  // would let a response for the thread that was open when it was requested open over another.
  const view = captureActiveViewIdentity();
  const scope = gitScopeQuery();
  const query = `commit=${encodeURIComponent(sha)}${path ? `&path=${encodeURIComponent(path)}` : ""}${scope ? `&${scope}` : ""}`;
  state.gitDiffPending = true;
  try {
    const res = await api("GET", `/api/projects/${view.projectId}/git/diff?${query}`);
    if (!activeViewIdentityIsCurrent(view)) return;
    if (!res || res.is_empty || !String(res.diff || "").trim()) {
      notice(path ? `No diff for ${path} in ${sha}.` : `No diff in ${sha}.`, "warning");
      return;
    }
    if (path) openDiffOverlay(path, res.diff, { label: `Diff at ${sha}` });
    else openDiffOverlay(gitCommitTitle(sha) || sha, res.diff, { label: `Commit ${sha}`, isPath: false });
  } catch (e) {
    if (!activeViewIdentityIsCurrent(view)) return;
    notice("Could not load git diff: " + apiFailureMessage(e), "error");
  } finally {
    state.gitDiffPending = false;
  }
}

/* Everything this branch added on top of its base, as one diff. The range is resolved on the
   server — the browser asks for "branch", not for a revision — so this cannot name a revision the
   server did not choose. */
async function openGitBranchDiff() {
  if (!state.projectId || state.gitDiffPending) return;
  const view = captureActiveViewIdentity();
  const status = state.gitStatus;
  const count = gitCommitCount(status);
  state.gitDiffPending = true;
  try {
    const scope = gitScopeQuery();
    const res = await api("GET", `/api/projects/${view.projectId}/git/diff?range=branch${scope ? `&${scope}` : ""}`);
    if (!activeViewIdentityIsCurrent(view)) return;
    if (!res || res.is_empty || !String(res.diff || "").trim()) {
      notice("No commits to review on this branch.", "warning");
      return;
    }
    const base = status && status.base ? status.base : "base";
    openDiffOverlay(`${base}…HEAD`, res.diff, { label: `${count} commit${count === 1 ? "" : "s"}`, isPath: false });
  } catch (e) {
    if (!activeViewIdentityIsCurrent(view)) return;
    notice("Could not load git diff: " + apiFailureMessage(e), "error");
  } finally {
    state.gitDiffPending = false;
  }
}

/* The subject of a listed commit, for an overlay title. Absent when the commit is past the list's
   cap, in which case the sha alone names it. */
function gitCommitTitle(sha) {
  const status = state.gitStatus;
  const commits = status && Array.isArray(status.commits) ? status.commits : [];
  const found = commits.find(commit => commit && commit.sha === sha);
  return found ? found.title : "";
}

async function openGitWorkingDiff() {
  const pid = state.projectId;
  if (!pid || state.gitDiffPending) return;
  state.gitDiffPending = true;
  try {
    const scope = gitScopeQuery();
    const res = await api("GET", `/api/projects/${pid}/git/diff${scope ? `?${scope}` : ""}`);
    if (state.projectId !== pid) return;
    if (!res || res.is_empty || !String(res.diff || "").trim()) {
      notice("No tracked changes to review.", "warning");
      return;
    }
    openDiffOverlay("Working tree", res.diff, { isPath: false });
  } catch (e) {
    if (state.projectId !== pid) return;
    notice("Could not load git diff: " + apiFailureMessage(e), "error");
  } finally {
    state.gitDiffPending = false;
  }
}

$("gitLineToggle").onclick = () => setGitExpanded(!state.gitExpanded);
$("gitRefresh").onclick = () => loadGitStatus(state.projectId);
$("gitReviewTree").onclick = () => openGitWorkingDiff();
$("gitReviewCommits").onclick = () => openGitBranchDiff();
/* The branch's character budget is width-tiered, so re-render the collapsed line when the viewport
   crosses a tier. Debounced because this also fires continuously while dragging a window edge. */
window.addEventListener("resize", () => {
  clearTimeout(state.gitResizeTimer);
  state.gitResizeTimer = setTimeout(() => { if (!$("gitLine").hidden) renderGitLine(); }, 150);
});

function renderTasksButton(cmds) {
  cmds = cmds || Array.from(state.runningTasks.values());
  const btn = $("tasksBtn");
  const count = cmds.length;
  const stateName = taskButtonState(cmds);
  btn.className = `badge tasks-btn state-${stateName}`;
  btn.disabled = !state.threadId;
  btn.title = count ? `${count} running task${count === 1 ? "" : "s"}` : "No running tasks";
  $("tasksCount").textContent = String(count);
}

function subagentThreadsForActiveProject() {
  const activeThreadId = state.threadId ? String(state.threadId) : "";
  const threads = knownProjectThreads(state.projectId);
  return threads.filter(t =>
    isManagedSubagentThread(t, threads) && String(t.parent_thread_id || "") === activeThreadId
  );
}

// Everything a card reports about the subtree it owns, from one walk of the activity map. A card
// stands for its whole subtree — a nested grandchild is not listed separately, since the menu lists
// direct children of the open thread — so an unreported descendant is reported nowhere.
//
// `running` and `waitingOnUser` are separate flags rather than reads of the winning activity: a
// request for the user also sets `active_turn`, so a blocked child would otherwise be
// indistinguishable from a busy one, and an erroring descendant outranks a running sibling without
// cancelling it. `activity`
// is the ranked winner that names the card's state, with `origin` set when it belongs to a
// descendant, so the summary can describe that descendant rather than this thread.
function subagentSubtreeState(threadId) {
  const key = String(threadId);
  let running = false;
  let waitingOnUser = false;
  let activity = null;
  let origin = null;
  for (const [otherId, other] of state.threadActivity) {
    if (otherId !== key && !threadDescendsFrom(otherId, key)) continue;
    if (other.active_turn) running = true;
    if (activityWaitsOnUser(other)) waitingOnUser = true;
    if (threadActivityRank(other) <= threadActivityRank(activity)) continue;
    activity = other;
    origin = otherId === key ? null : otherId;
  }
  return { running, waitingOnUser, activity, origin };
}

function subagentCounts() {
  const agents = subagentThreadsForActiveProject();
  let running = 0;
  let waitingOnUser = 0;
  for (const thread of agents) {
    const subtree = subagentSubtreeState(thread.id);
    if (subtree.running) running += 1;
    if (subtree.waitingOnUser) waitingOnUser += 1;
  }
  return { total:agents.length, running, waitingOnUser };
}

function renderSubagentsButton() {
  const btn = $("subagentsBtn");
  if (!btn) return;
  const counts = subagentCounts();
  const stateName = counts.waitingOnUser ? "waiting" : (counts.running ? "running" : "idle");
  btn.className = `badge subagents-btn state-${stateName}`;
  btn.disabled = !state.projectId || (!counts.total && !counts.running);
  const runningLabel = `${counts.running} running sub-agent${counts.running === 1 ? "" : "s"} · ${counts.total} total`;
  btn.title = counts.total
    ? (counts.waitingOnUser
        ? `${counts.waitingOnUser} sub-agent${counts.waitingOnUser === 1 ? "" : "s"} waiting on you · ${runningLabel}`
        : runningLabel)
    : "No sub-agents";
  $("subagentsCount").textContent = String(counts.waitingOnUser || counts.running || counts.total);
  if (!$("subagentsMenu").hidden) renderSubagentsMenu();
}

function renderSubagentsMenu() {
  const menu = $("subagentsMenu");
  const agents = subagentThreadsForActiveProject();
  const counts = subagentCounts();
  const rows = agents.map(renderSubagentCard).join("");
  const waitingSummary = counts.waitingOnUser ? `${counts.waitingOnUser} waiting on you · ` : "";
  const summary = agents.length
    ? `<div class="subagents-summary${counts.waitingOnUser ? " waiting" : ""}">${waitingSummary}${counts.running} running · ${counts.total} total</div>`
    : "";
  menu.innerHTML = `
    <div class="subagents-head">
      <strong>Sub-agents</strong>
      <button id="subagentsClose" type="button">Close</button>
    </div>
    ${summary}
    <div class="subagents-list">${rows || `<div class="muted">No sub-agents for this thread yet.</div>`}</div>`;
  $("subagentsClose").onclick = () => { $("subagentsMenu").hidden = true; };
  menu.querySelectorAll("[data-subagent-thread-id]").forEach(btn => {
    btn.onclick = () => {
      const tid = btn.dataset.subagentThreadId;
      const meta = threadMetaForId(tid) || agents.find(t => String(t.id) === String(tid));
      openThread(state.projectId, tid, (meta && meta.title) || "Sub-agent");
    };
  });
}

function renderSubagentCard(thread) {
  const { running, waitingOnUser, activity, origin } = subagentSubtreeState(thread.id);
  const stateLabel = waitingOnUser
    ? "Waiting on you"
    : (running ? "Running" : (activity && activity.kind === "error" ? "Error" : "Idle"));
  const parent = thread.parent_thread_id ? knownProjectThreads(state.projectId).find(t => String(t.id) === String(thread.parent_thread_id)) : null;
  const parentLabel = parent && parent.title ? `Parent: ${parent.title}` : "Parent thread";
  const summary = activity && activity.summary
    ? threadActivityTooltip(activity, origin)
    : parentLabel;
  const active = state.threadId && String(state.threadId) === String(thread.id);
  const name = subagentDisplayName(thread);
  const stateClass = waitingOnUser ? " waiting" : (running ? " running" : "");
  return `<button type="button" class="subagent-card${active ? " active" : ""}${waitingOnUser ? " waiting" : ""}" data-subagent-thread-id="${escapeAttr(thread.id)}">
    <span class="subagent-card-title">
      <span class="subagent-card-name">${escapeHtml(name)}</span>
      <span class="subagent-card-state${stateClass}">${stateLabel}</span>
    </span>
    <span class="subagent-card-meta">${escapeHtml(summary)}</span>
  </button>`;
}

function subagentDisplayName(thread) {
  const title = String((thread && thread.title) || "").trim();
  const name = title.replace(/^Sub-agent:\s*/i, "").trim();
  return name && !subagentNameLooksLikeId(name) ? name : "Sub-agent";
}

function subagentNameLooksLikeId(name) {
  return /^[0-9a-f]{8,}(?:-[0-9a-f]{4,})+$/i.test(String(name || "").trim());
}

function toggleSubagentsMenu() {
  const menu = $("subagentsMenu");
  menu.hidden = !menu.hidden;
  if (!menu.hidden) {
    $("tasksMenu").hidden = true;
    $("mcpMenu").hidden = true;
    $("usageMenu").hidden = true;
    $("diskMenu").hidden = true;
    renderSubagentsMenu();
  }
}

function taskButtonState(cmds) {
  if (!cmds.length) return "idle";
  if (cmds.some(cmd => cmd.terminating)) return "stopping";
  return "running";
}
function renderTasksMenu(cmds) {
  cmds = cmds || Array.from(state.runningTasks.values());
  const menu = $("tasksMenu");
  const count = cmds.length;
  const commandTasks = cmds.filter(cmd => cmd.kind !== "tool");
  const toolTasks = cmds.filter(cmd => cmd.kind === "tool");
  const summaryHtml = count
    ? `<div class="tasks-summary">${count} running task${count === 1 ? "" : "s"} · ${commandTasks.length} commands · ${toolTasks.length} tools</div>`
    : "";
  const sectionsHtml = count ? `
    <div class="tasks-section">
      <div class="tasks-section-title">Commands</div>
      <div id="tasksCommandList"></div>
    </div>
    <div class="tasks-section">
      <div class="tasks-section-title">Tools</div>
      <div id="tasksToolList"></div>
    </div>` : `<div id="tasksList"></div>`;
  menu.innerHTML = `
    <div class="tasks-head">
      <strong>Tasks</strong>
      <button id="tasksClose" type="button">Close</button>
    </div>
    ${summaryHtml}
    ${sectionsHtml}`;
  $("tasksClose").onclick = () => { $("tasksMenu").hidden = true; };
  if (count) {
    renderTaskCards($("tasksCommandList"), commandTasks, "No running commands.");
    renderTaskCards($("tasksToolList"), toolTasks, "No running tools.");
  } else {
    renderTaskCards($("tasksList"), cmds, "No running tasks.");
  }
}
function renderTaskCards(box, cmds, emptyText) {
  if (!cmds.length) {
    box.className = "muted";
    box.textContent = emptyText || "No running tasks.";
    return;
  }
  box.className = "cmd-summary";
  box.replaceChildren();
  for (const cmd of cmds) {
    const stateName = commandVisualStateFromCommand(cmd);
    const row = document.createElement("div");
    row.className = `cmd-card state-${stateName}` + (state.selectedCommandId===cmd.id ? " selected" : "");
    row.tabIndex = 0;
    row.setAttribute("role", "button");
    row.onclick = () => navigateToTask(cmd.id);
    row.onkeydown = (e) => {
      if (e.key==="Enter" || e.key===" ") { e.preventDefault(); navigateToTask(cmd.id); }
    };
    const title = document.createElement("div");
    title.className = cmd.description ? "cmd-title" : "cmd-title mono";
    title.textContent = taskTitleText(cmd);
    if (cmd.description) title.title = taskDetailText(cmd);
    const meta = document.createElement("div");
    meta.className = "meta cmd-meta";
    appendCommandMetaPart(meta, commandStatusNode(commandStatusLabel(cmd), stateName));
    if (cmd.kind !== "tool" && cmd.cwd) appendCommandMetaPart(meta, cmd.cwd);
    const actions = document.createElement("div");
    actions.className = "cmd-actions";
    if (cmd.kind !== "tool") {
      const open = document.createElement("button");
      open.type = "button";
      open.textContent = "Open ⤢";
      open.title = "Open live command output";
      open.onclick = (e) => { e.stopPropagation(); openTaskCommandOutput(cmd.id); };
      actions.append(open);
    }
    const term = document.createElement("button");
    term.className = "danger";
    term.textContent = cmd.terminating ? "Stop requested" : "Stop";
    // Commands stop by process id; tools have no process, so stopping interrupts the owning turn.
    term.disabled = cmd.terminating || (cmd.kind !== "tool" && !cmd.processId);
    term.title = cmd.kind === "tool" ? "Interrupt the turn running this tool call" : (cmd.processId ? "Ask the harness to stop this running command" : commandStopUnsupportedTitle());
    if (cmd.kind !== "tool" && !cmd.processId) actions.title = term.title;
    term.onclick = (e) => { e.stopPropagation(); stopTask(cmd.id); };
    actions.append(term);
    row.append(title, meta, actions);
    box.append(row);
  }
}
function toggleTasksMenu() {
  const menu = $("tasksMenu");
  menu.hidden = !menu.hidden;
  if (!menu.hidden) {
    $("subagentsMenu").hidden = true;
    $("mcpMenu").hidden = true;
    $("usageMenu").hidden = true;
    $("diskMenu").hidden = true;
    renderTasksMenu();
  }
}
$("tasksBtn").onclick = (e) => { e.stopPropagation(); toggleTasksMenu(); };
$("tasksMenu").onclick = (e) => e.stopPropagation();
$("subagentsBtn").onclick = (e) => { e.stopPropagation(); toggleSubagentsMenu(); };
$("subagentsMenu").onclick = (e) => e.stopPropagation();
$("diskBtn").onclick = (e) => { e.stopPropagation(); toggleDiskMenu(); };
$("diskMenu").onclick = (e) => e.stopPropagation();
document.addEventListener("click", (e) => {
  const menu = $("diskMenu");
  if (menu.hidden) return;
  if (e.target.closest && e.target.closest(".disk-wrap")) return;
  menu.hidden = true;
});
document.addEventListener("click", (e) => {
  const menu = $("subagentsMenu");
  if (menu.hidden) return;
  if (e.target.closest && e.target.closest(".subagents-wrap")) return;
  menu.hidden = true;
});
document.addEventListener("click", (e) => {
  const menu = $("tasksMenu");
  if (menu.hidden) return;
  if (e.target.closest && e.target.closest(".tasks-wrap")) return;
  menu.hidden = true;
});
// A tool task can't be stopped individually (Codex has no per-call cancel), so stopping it
// interrupts the owning turn; commands terminate by process id.
function stopTask(id) {
  const cmd = state.runningTasks.get(id);
  if (!cmd || cmd.terminating) return;
  if (cmd.kind === "tool") {
    setToolTasksTerminating(true);
    renderRunningCommands();
    if (!send({ type:"interrupt", thread_id: state.threadId })) {
      setToolTasksTerminating(false);
      renderRunningCommands();
      notice(`Interrupt not sent: WebSocket is ${state.wsStatus}.`, "error");
    }
    return;
  }
  requestCommandTermination(cmd.processId);
}
function clearTaskSelection() {
  document.querySelectorAll(".msg.selected").forEach(el => el.classList.remove("selected"));
  document.querySelectorAll(".task-group-item.selected").forEach(el => el.classList.remove("selected"));
}
function navigateToTask(id) {
  $("tasksMenu").hidden = true;
  const key = idKey(id);
  const task = key && state.runningTasks.get(key);
  if (!task) return;
  // The task's row is in the transcript, which the viewer covers.
  closeCodeOverlay();
  state.pendingTaskOpen = null;
  const intent = ++state.taskIntentSeq;
  if (state.commandMsgElsByItemId.has(key)) {
    state.pendingTaskNavigation = null;
    selectCommand(key);
  } else {
    state.pendingTaskNavigation = key;
    if (task.afterTurn) loadTaskHistoryUntilVisible(key, "navigate", intent);
  }
}
function selectCommand(id) {
  const key = idKey(id);
  state.selectedCommandId = key;
  clearTaskSelection();
  const group = state.taskGroupsByItemId.get(key);
  if (group) {
    state.manuallyToggledTaskGroups.add(group.id);
    state.expandedTaskGroups.add(group.id);
    expandedTaskDetailIds(group.id).add(key);
    syncTaskGroupState(group);
  }
  const msg = state.commandMsgElsByItemId.get(key);
  if (msg) {
    state.pendingTaskNavigation = null;
    msg.classList.add("selected");
    const task = group && group.items.get(key);
    (task ? task.entry : msg).scrollIntoView({ block:"center", behavior:"smooth" });
  } else if (state.runningTasks.has(key)) state.pendingTaskNavigation = key;
  if (group) syncTaskGroupItem(key);
  renderRunningCommands();
}
function openTaskCommandOutput(id) {
  const key = idKey(id);
  const task = key && state.runningTasks.get(key);
  if (!task) return;
  state.pendingTaskNavigation = null;
  const intent = ++state.taskIntentSeq;
  if (outputOverlayModel(key, "command")) {
    state.pendingTaskOpen = null;
    openOutputOverlay(key, "command");
  } else {
    state.pendingTaskOpen = key;
    if (task.afterTurn) loadTaskHistoryUntilVisible(key, "open", intent);
  }
}
function fulfillPendingTaskIntent(id) {
  const key = idKey(id);
  if (!key) return;
  const msg = state.commandMsgElsByItemId.get(key);
  if (state.pendingTaskNavigation === key && msg && msg.isConnected) selectCommand(key);
  if (state.pendingTaskOpen === key && outputOverlayModel(key, "command")) {
    state.pendingTaskOpen = null;
    openOutputOverlay(key, "command");
  }
}
function taskIntentIsCurrent(key, action, intent, view) {
  if (intent !== state.taskIntentSeq || !activeViewIdentityIsCurrent(view) || !state.runningTasks.has(key)) return false;
  return action === "navigate" ? state.pendingTaskNavigation === key : state.pendingTaskOpen === key;
}
async function waitForOrdinaryHistoryLoad(key, action, intent, view) {
  while (state.loadingHistory && taskIntentIsCurrent(key, action, intent, view)) {
    await new Promise(resolve => setTimeout(resolve, 25));
  }
  return taskIntentIsCurrent(key, action, intent, view);
}
async function loadTaskHistoryUntilVisible(key, action, intent) {
  const view = captureActiveViewIdentity();
  if (!view.projectId || !view.threadId) return;
  while (state.taskHistoryOwner && state.taskHistoryOwner !== intent && taskIntentIsCurrent(key, action, intent, view)) {
    await new Promise(resolve => setTimeout(resolve, 25));
  }
  if (!taskIntentIsCurrent(key, action, intent, view)) return;
  state.taskHistoryOwner = intent;
  state.taskHistoryLoading = true;
  try {
    while (taskIntentIsCurrent(key, action, intent, view)) {
      fulfillPendingTaskIntent(key);
      if (!taskIntentIsCurrent(key, action, intent, view)) return;
      if (!(await waitForOrdinaryHistoryLoad(key, action, intent, view))) return;
      if (!state.hasMoreHistory || !state.oldestTurnId) {
        notice("The running task's transcript row is not available in loaded history.", "warning");
        state.pendingTaskNavigation = null;
        state.pendingTaskOpen = null;
        return;
      }
      state.loadingHistory = true;
      state.pendingOlder = true;
      const before = state.oldestTurnId;
      let page;
      try {
        page = await api("GET", `/api/projects/${view.projectId}/threads/${view.threadId}/history?before=${encodeURIComponent(before)}`);
      } catch (e) {
        if (taskIntentIsCurrent(key, action, intent, view)) {
          state.loadingHistory = false;
          state.pendingOlder = false;
          state.pendingTaskNavigation = null;
          state.pendingTaskOpen = null;
          notice(`Could not load the running task's history: ${apiFailureMessage(e)}`, "error");
        }
        return;
      }
      if (!taskIntentIsCurrent(key, action, intent, view)) return;
      renderHistoryPage(page);
      const targetTurn = key.slice(0, key.indexOf(":"));
      const targetWasReturned = (page.turns || []).some(turn => String(turn.id) === targetTurn);
      if (targetWasReturned && taskIntentIsCurrent(key, action, intent, view)) {
        state.pendingTaskNavigation = null;
        state.pendingTaskOpen = null;
        notice("The running task's transcript row could not be read from its owning turn.", "warning");
        return;
      }
      if (state.oldestTurnId === before && taskIntentIsCurrent(key, action, intent, view)) {
        state.pendingTaskNavigation = null;
        state.pendingTaskOpen = null;
        notice("The running task's history did not advance to its owning turn.", "warning");
        return;
      }
    }
  } finally {
    if (state.taskHistoryOwner === intent) {
      state.loadingHistory = false;
      state.pendingOlder = false;
      state.taskHistoryOwner = 0;
      state.taskHistoryLoading = false;
      maybeAutoFillHistory();
    }
  }
}
function terminateCommand(id) {
  const cmd = state.runningCommands.get(id);
  if (!cmd) return;
  requestCommandTermination(cmd.processId);
}
function setCommandTerminating(processId, terminating) {
  if (!processId) return false;
  let changed = false;
  for (const commands of [state.runningTasks, state.runningCommands]) {
    for (const cmd of commands.values()) {
      if (cmd.kind === "tool" || cmd.processId !== processId || cmd.terminating === terminating) continue;
      cmd.terminating = terminating;
      if (terminating) state.commandStopRequestedByItemId.add(cmd.id);
      else state.commandStopRequestedByItemId.delete(cmd.id);
      if (commands === state.runningCommands) {
        const body = commandBodyFor(cmd.id);
        if (body) renderCommandBody(body, cmd);
      }
      changed = true;
    }
  }
  return changed;
}
function requestCommandTermination(processId) {
  if (!setCommandTerminating(processId, true)) return;
  renderRunningCommands();
  if (!send({ type:"terminate_command", thread_id: state.threadId, process_id: processId })) {
    setCommandTerminating(processId, false);
    renderRunningCommands();
    notice(`Terminate not sent: WebSocket is ${state.wsStatus}.`, "error");
  }
}
function resetTerminatingCommand(processId) {
  if (processId) {
    setCommandTerminating(processId, false);
  } else {
    const processes = new Set();
    for (const commands of [state.runningTasks, state.runningCommands]) {
      for (const cmd of commands.values()) {
        if (cmd.kind !== "tool" && cmd.terminating && cmd.processId) processes.add(cmd.processId);
      }
    }
    for (const process of processes) setCommandTerminating(process, false);
  }
  renderRunningCommands();
}
function setToolTasksTerminating(terminating) {
  for (const cmd of state.runningTasks.values()) {
    if (cmd.kind !== "tool" || cmd.terminating === terminating) continue;
    cmd.terminating = terminating;
    if (terminating) state.commandStopRequestedByItemId.add(cmd.id);
    else state.commandStopRequestedByItemId.delete(cmd.id);
  }
}
function resetTerminatingToolTasks() {
  setToolTasksTerminating(false);
  renderRunningCommands();
}
function startToolCall(item, turnId) {
  const key = scopedItemKey(turnId, item.id); if (!key) return;
  const tool = item.tool || {};
  let body = state.streamElsByItemId.get(key);
  if (!body) body = taskBubble(key, "tool_call", "tool running-tool state-running", "tool");
  state.streamElsByItemId.set(key, body);
  state.toolBodyElsByItemId.set(key, body);
  state.commandMsgElsByItemId.set(key, body.parentElement);
  body.parentElement.dataset.toolItemId = key;
  const toolStartedAtMs = normalizeTimestampMs(tool.started_at_ms, runningTaskStartedAtMs(key));
  if (toolStartedAtMs) body.parentElement.dataset.toolStartedAtMs = String(toolStartedAtMs);
  registerRenderedItemBody(body, item, turnId);
  renderItemBody(body, {
    kind:"tool_call",
    name:tool.name || "tool",
    description:tool.description || null,
    input:tool.input,
    output:null,
    server:tool.server || null,
    status:tool.status || "in_progress",
    metadata:tool.metadata || null,
    subagent:tool.subagent || null,
    error:null
  });
}
function appendToolProgress(turnId, itemId, text) {
  const key = scopedItemKey(turnId, itemId);
  let body = state.streamElsByItemId.get(key);
  if (!body) {
    body = taskBubble(key, "tool_call", "tool running-tool state-running", "tool");
    state.streamElsByItemId.set(key, body);
    state.toolBodyElsByItemId.set(key, body);
    state.commandMsgElsByItemId.set(key, body.parentElement);
    body.parentElement.dataset.toolItemId = key;
    renderItemBody(body, {
      kind:"tool_call",
      name:"tool",
      input:null,
      output:null,
      server:null,
      status:"in_progress",
      metadata:null,
      subagent:null,
      error:null
    });
  }
  registerRenderedItemBody(body, { id:itemId }, turnId);
  const chunk = String(text || "");
  const payload = state.toolPayloadsByItemId.get(key);
  if (payload) {
    const current = typeof payload.output === "string" ? payload.output : "";
    payload.output = current ? current + "\n" + chunk : chunk;
    state.toolPayloadsByItemId.set(key, payload);
    renderItemBody(body, payload);
    if (!state.replayingLiveSnapshot) $("transcript").scrollTop = $("transcript").scrollHeight;
    return;
  }
  let progress = body.querySelector(".tool-progress");
  if (!progress) {
    progress = document.createElement("div");
    progress.className = "meta tool-progress";
    body.append(progress);
  }
  progress.textContent += (progress.textContent ? "\n" : "") + chunk;
  if (!state.replayingLiveSnapshot) $("transcript").scrollTop = $("transcript").scrollHeight;
}
function appendStream(turnId, text, itemId, deltaType) {
  const key = scopedItemKey(turnId, itemId);
  if (key && state.renderedItemIds.has(key)) return;
  // Identified items always own distinct rows. The global stream fallback exists only for legacy
  // deltas without an item identity; using it for a new key can merge interleaved items.
  let body = key ? state.streamElsByItemId.get(key) : state.streamEl;
  if (!body) {
    const kind = key ? state.itemKindsByItemId.get(key) : null;
    if (key && (isTaskPayloadKind(kind) || deltaType==="command_output")) {
      const taskKind = kind==="tool_call" ? "tool_call" : "command_execution";
      body = taskBubble(key, taskKind, classForStream(taskKind, deltaType), roleForStream(taskKind, deltaType));
      if (taskKind==="command_execution") {
        state.commandBodyElsByItemId.set(key, body);
        state.commandMsgElsByItemId.set(key, body.parentElement);
        body.parentElement.dataset.commandItemId = key;
      } else {
        state.toolBodyElsByItemId.set(key, body);
        state.commandMsgElsByItemId.set(key, body.parentElement);
        body.parentElement.dataset.toolItemId = key;
      }
    } else {
      body = bubble(classForStream(kind, deltaType), roleForStream(kind, deltaType));
    }
    if (key) state.streamElsByItemId.set(key, body);
  }
  if (key) registerRenderedItemBody(body, { id:itemId }, turnId);
  state.streamEl = body;
  state.streamItemId = key || null;
  const kind = key ? state.itemKindsByItemId.get(key) : null;
  if (deltaType==="command_output" || kind==="command_execution") {
    let out = body.querySelector("pre.out");
    if (!out) {
      out = document.createElement("pre");
      out.className = "out";
      body.append(out);
    }
    out.append(document.createTextNode(text));
  } else {
    body.textContent += text;
    // A streaming reasoning note keeps its summary line in step with the text arriving under it.
    const row = body.parentElement;
    if (row && row.classList.contains("reasoning")) {
      if (state.replayingLiveSnapshot) state.replayReasoningRows.add(row);
      else applyReasoningRow(row, body.textContent);
    }
  }
  if (!state.replayingLiveSnapshot) $("transcript").scrollTop = $("transcript").scrollHeight;
}
function finalizeStreamedItem(item, turnId) {
  if (!item || !item.payload) return false;
  // The echo of this tab's own send is confirmed by `addItem` (spec IN5), even with no text of its
  // own: an attachment-only prompt echoes empty, and taken as invisible here its row would never
  // be confirmed, then failed at `turn_completed` as a prompt the turn never echoed.
  if (item.payload.kind === "user_message" && pendingInputById(item.payload.input_id)) return false;
  const key = scopedItemKey(turnId, item.id);
  const body = state.streamElsByItemId.get(key) ||
    state.commandBodyElsByItemId.get(key) ||
    state.toolBodyElsByItemId.get(key) ||
    renderedItemBody(item, turnId) ||
    (state.streamItemId===key ? state.streamEl : null);
  if (!hasVisiblePayload(item.payload)) {
    if (body && !body.textContent.trim()) {
      if (!removeTaskGroupItem(key)) body.parentElement.remove();
    }
    markRenderedItem(item, turnId);
    if (state.streamEl === body) {
      state.streamEl = null;
      state.streamItemId = null;
    }
    return true;
  }
  if (!body) return false;
  if (item.payload.kind==="command_execution") {
    state.commandBodyElsByItemId.set(key, body);
    state.commandMsgElsByItemId.set(key, body.parentElement);
    body.parentElement.dataset.commandItemId = key;
  }
  if (item.payload.kind==="tool_call") {
    state.toolBodyElsByItemId.set(key, body);
    state.commandMsgElsByItemId.set(key, body.parentElement);
    body.parentElement.dataset.toolItemId = key;
  }
  renderItemBodyForItem(body, item, turnId);
  registerRenderedItemBody(body, item, turnId);
  if (item.payload.kind==="command_execution") finishRunningCommand(item, turnId);
  markRenderedItem(item, turnId);
  if (state.streamEl === body) {
    state.streamEl = null;
    state.streamItemId = null;
  }
  if (!state.replayingLiveSnapshot) $("transcript").scrollTop = $("transcript").scrollHeight;
  return true;
}
function addItem(item, turnId, fromHistory) {
  const p = item && item.payload ? item.payload : item;
  if (!p) return;
  // Plan updates are shown in the pinned plan card above the composer, not as transcript rows. Live
  // updates drive the card; persisted (history) plan rows are simply dropped — a finished plan's
  // card has already disappeared, so there is nothing to replay.
  if (isPlanItem(item)) {
    if (!fromHistory) updatePlanCard(item);
    return;
  }
  const key = scopedItemKey(turnId, item && item.id);
  if (p.kind === "user_message" && p.input_id != null) {
    // Seen echoed, in history, a snapshot or live: a pending steer list read earlier may still
    // name it (spec SP4).
    state.echoedInputIds.add(String(p.input_id));
  }
  const echoedInput = p.kind === "user_message" ? pendingInputById(p.input_id) : null;
  // A failed steer's row is not the turn's prompt (spec SO1).
  const isDeliveredUserMessage = p.kind === "user_message" && !p.failure;
  const hasPreservedUserDisplay = p.kind === "user_message" &&
    ((echoedInput && echoedInput.element && preservesUserInputDisplay(echoedInput.element)) ||
     (isDeliveredUserMessage && !!provisionalUserBodyForTurn(turnId)));
  const visible = hasVisiblePayload(p) || hasPreservedUserDisplay;
  if (isRenderedItem(item, turnId)) {
    // Upsert: a repeated item id within the same turn refreshes the existing row.
    const existing = renderedItemBody(item, turnId);
    const harnessExisting = renderedHarnessItemBody(item, turnId);
    if (existing && harnessExisting && existing!==harnessExisting) {
      console.error("Giskard item identity invariant violated; refusing conflicting item upsert.", {
        turnId:idKey(turnId),
        itemId:idKey(item && item.id),
        harnessItemId:idKey(item && item.harness_item_id)
      });
      return;
    }
    if (!existing && harnessExisting) {
      console.error("Giskard item identity invariant violated; refusing harness-only item upsert.", {
        turnId:idKey(turnId),
        itemId:idKey(item && item.id),
        harnessItemId:idKey(item && item.harness_item_id)
      });
      return;
    }
    if (existing) {
      if (!visible) {
        markRenderedItem(item, turnId);
        return;
      }
      registerRenderedItemBody(existing, item, turnId);
      if (!(p.kind === "user_message" && preservesUserInputDisplay(existing))) {
        renderItemBodyForItem(existing, item, turnId);
      }
      if (p.kind==="user_message" && isSyntheticSubagentPrompt(item)) {
        placeRowFirstInTurn(existing.parentElement, turnId);
      }
      if (p.kind==="command_execution") finishRunningCommand(item, turnId);
      markRenderedItem(item, turnId);
      return;
    }
    if (!visible) {
      markRenderedItem(item, turnId);
      return;
    }
    // A previous invisible item can mark this identity rendered without creating a body. Let the
    // now-visible upsert fall through and create its first transcript row.
  } else if (!visible) {
    markRenderedItem(item, turnId);
    return;
  }
  if (p.kind==="user_message") {
    // The echo of one of this tab's sends carries the id the server assigned it (spec IN5), which
    // no other item has: a pending id is fresh, so history cannot take a pending row.
    dropDetachedPendingInputs();
    const pending = pendingInputById(p.input_id);
    if (pending) {
      confirmPendingInput(pending, item, turnId);
      markRenderedItem(item, turnId);
      return;
    }
    const provisionalBody = isDeliveredUserMessage ? provisionalUserBodyForTurn(turnId) : null;
    if (provisionalBody) {
      delete provisionalBody.parentElement.dataset.liveUserInput;
      if (!preservesUserInputDisplay(provisionalBody)) {
        renderItemBodyForItem(provisionalBody, item, turnId);
      }
      registerRenderedItemBody(provisionalBody, item, turnId);
      placeRowFirstInTurn(provisionalBody.parentElement, turnId);
      markRenderedItem(item, turnId);
      return;
    }
    const body = bubble("user","you");
    renderItemBody(body, p);
    registerRenderedItemBody(body, item, turnId);
    if (isSyntheticSubagentPrompt(item)) placeRowFirstInTurn(body.parentElement, turnId);
  }
  else {
    if (p.kind==="file_change") {
      const mergedRow = mergeFileChangeWithPrevious(p, item, turnId);
      if (mergedRow) {
        registerRenderedItemBody(mergedRow.querySelector(".body"), item, turnId);
        markRenderedItem(item, turnId);
        return;
      }
    }
    const body = isTaskPayloadKind(p.kind)
      ? taskBubble(key, p.kind, classForPayload(p), roleForPayload(p))
      : bubble(classForPayload(p), roleForPayload(p));
    if (p.kind==="command_execution") {
      state.commandBodyElsByItemId.set(key, body);
      state.commandMsgElsByItemId.set(key, body.parentElement);
      body.parentElement.dataset.commandItemId = key;
    }
    if (p.kind==="tool_call") {
      state.toolBodyElsByItemId.set(key, body);
      state.commandMsgElsByItemId.set(key, body.parentElement);
      body.parentElement.dataset.toolItemId = key;
    }
    renderItemBodyForItem(body, item, turnId);
    registerRenderedItemBody(body, item, turnId);
  }
  if (p.kind==="command_execution") finishRunningCommand(item, turnId);
  markRenderedItem(item, turnId);
}
// A reasoning row's expand/collapse choice belongs to its thread: leaving or opening a thread
// drops it, while rebuilding the current thread's transcript (a resync) keeps it.
function clearReasoningChoices() {
  state.reasoningChoicesByRowKey = new Map();
}
function resetRenderState() {
  clearPlanCard();   // dropping/switching threads clears any pinned plan
  state.streamEl = null;
  state.streamItemId = null;
  state.streamElsByItemId = new Map();
  state.renderedItemIds = new Set();
  state.renderedHarnessItemIds = new Set();
  state.renderedItemBodyByKey = new Map();
  state.itemKindsByItemId = new Map();
  state.pendingApprovals = new Map();
  state.answeredApprovalsById = new Map();
  state.renderedApprovalStateKeys = new Set();
  state.pendingServerRequests = new Map();
  state.answeredServerRequests = new Set();
  state.requestStates = new Map();
  state.runningCommands = new Map();
  state.runningTasks = new Map();
  state.runningTasksRevision = -1;
  state.lateItemWatch = new Map();
  state.pendingTaskNavigation = null;
  state.pendingTaskOpen = null;
  state.taskIntentSeq++;
  state.taskHistoryLoading = false;
  state.taskHistoryOwner = 0;
  state.commandBodyElsByItemId = new Map();
  state.commandMsgElsByItemId = new Map();
  state.commandStopRequestedByItemId = new Set();
  state.commandPayloadsByItemId = new Map();
  state.endedCommandsByItemId = new Map();
  state.toolPayloadsByItemId = new Map();
  state.toolBodyElsByItemId = new Map();
  state.activeTaskGroup = null;
  state.taskGroupSeq = 0;
  state.taskItemSeq = 0;
  state.taskGroupsById = new Map();
  state.taskGroupsByItemId = new Map();
  state.expandedTaskGroups = new Set();
  state.manuallyToggledTaskGroups = new Set();
  state.expandedTaskDetails = new Map();
  state.selectedCommandId = null;
  renderRunningCommands();
}
function idKey(id) {
  return id === undefined || id === null ? "" : String(id);
}
function scopedItemKey(turnId, itemId) {
  const turn = idKey(turnId);
  const item = idKey(itemId);
  return turn && item ? `${turn}:${item}` : "";
}
function scopedHarnessKey(turnId, harnessItemId) {
  const turn = idKey(turnId);
  const harness = idKey(harnessItemId);
  return turn && harness ? `${turn}:${harness}` : "";
}
function identityTokens(value) {
  return String(value || "").split(" ").filter(Boolean);
}
function addIdentityToken(existing, token) {
  const value = idKey(token);
  if (!value) return existing || "";
  const tokens = new Set(identityTokens(existing));
  tokens.add(value);
  return Array.from(tokens).join(" ");
}
function pruneKeySet(set, allowed) {
  for (const key of Array.from(set)) if (!allowed.has(key)) set.delete(key);
}
function itemIdentityKeys(item, turnId) {
  return {
    itemKey: scopedItemKey(turnId, item && item.id),
    harnessKey: scopedHarnessKey(turnId, item && item.harness_item_id)
  };
}
function renderedItemBody(item, turnId) {
  const keys = itemIdentityKeys(item, turnId);
  return (keys.itemKey && state.renderedItemBodyByKey.get(keys.itemKey)) || null;
}
function renderedHarnessItemBody(item, turnId) {
  const keys = itemIdentityKeys(item, turnId);
  return (keys.harnessKey && state.renderedItemBodyByKey.get(keys.harnessKey)) || null;
}
function registerRenderedItemBody(body, item, turnId) {
  if (!body || !item) return;
  const row = body.parentElement;
  if (!row) return;
  if (turnId) row.dataset.turn = idKey(turnId);
  const keys = itemIdentityKeys(item, turnId);
  if (item && item.id) row.dataset.item = addIdentityToken(row.dataset.item, item.id);
  if (item && item.harness_item_id) {
    row.dataset.harnessItem = addIdentityToken(row.dataset.harnessItem, item.harness_item_id);
  }
  if (keys.itemKey) state.renderedItemBodyByKey.set(keys.itemKey, body);
  if (keys.harnessKey) state.renderedItemBodyByKey.set(keys.harnessKey, body);
  if (keys.itemKey) fulfillPendingTaskIntent(keys.itemKey);
  // A row is rendered before it is identified (see addItem), so a reasoning row rebuilt by a
  // resync cannot look up the reader's expand/collapse choice while it renders. Apply it here,
  // where the identity that keys the choice has just been stamped.
  if (row.classList.contains("reasoning-collapsible")) restoreReasoningChoice(row);
}
function isRenderedItem(item, turnId) {
  const keys = itemIdentityKeys(item, turnId);
  return (keys.itemKey && state.renderedItemIds.has(keys.itemKey)) ||
    (keys.harnessKey && state.renderedHarnessItemIds.has(keys.harnessKey));
}
function markRenderedItem(item, turnId) {
  const keys = itemIdentityKeys(item, turnId);
  if (keys.itemKey) {
    state.renderedItemIds.add(keys.itemKey);
    state.streamElsByItemId.delete(keys.itemKey);
    state.itemKindsByItemId.delete(keys.itemKey);
  }
  if (keys.harnessKey) {
    state.renderedHarnessItemIds.add(keys.harnessKey);
  }
}
function hasVisiblePayload(p) {
  if (!p || !p.kind) return false;
  if (p.kind==="command_execution") {
    const descriptor = commandOutputDescriptor(p.output);
    return Boolean((p.command||"").trim() || (descriptor ? descriptor.preview : p.output || ""));
  }
  if (p.kind==="agent_message" || p.kind==="reasoning" || p.kind==="user_message") return Boolean((p.text||"").trim());
  if (p.kind==="file_change") return Boolean((p.path||"").trim() || (p.changes||[]).length || p.status);
  if (p.kind==="tool_call") return Boolean((p.name||"").trim() || (p.server||"").trim() || p.status || p.error || p.input || p.output);
  if (p.kind==="activity") return Boolean((p.title||"").trim() || (p.detail||"").trim() || visibleActivityMetadata(p));
  return false;
}
function renderItemBody(body, p) {
  const msg = body.parentElement;
  msg.className = "msg " + classForPayload(p);
  renderSteerFailure(msg, p);
  msg.querySelector(".role").textContent = roleForPayload(p);
  clearRowToggle(msg);
  // Markdown messages keep their raw source so the row copy button yields Markdown, not rendered
  // text; other rows fall back to the rendered text.
  if (p.kind==="reasoning") {
    const prev = msg.dataset.copyText || "";
    const incoming = p.text || "";
    const text = (p.preview && prev.length > incoming.length) ? prev : incoming;
    msg.dataset.copyText = text;
    if (p.preview && text === incoming) msg.dataset.reasoningTruncated = "1";
    else delete msg.dataset.reasoningTruncated;
  } else if (p.kind==="agent_message" || p.kind==="user_message") {
    msg.dataset.copyText = p.text || "";
    delete msg.dataset.reasoningTruncated;
  } else {
    delete msg.dataset.copyText;
    delete msg.dataset.reasoningTruncated;
  }
  body.replaceChildren();
  if (p.kind==="command_execution") {
    const itemId = msg.dataset.commandItemId || "";
    if (itemId) {
      const running = state.runningCommands.get(itemId);
      p = keepEarlierDescription(p, running, state.commandPayloadsByItemId.get(itemId));
      state.commandPayloadsByItemId.set(itemId, p);
      state.commandBodyElsByItemId.set(itemId, body);
      state.commandMsgElsByItemId.set(itemId, msg);
    }
    const stopRequested = !!(itemId && (state.commandStopRequestedByItemId.has(itemId) || (state.runningCommands.get(itemId) && state.runningCommands.get(itemId).terminating)));
    const displayStatus = p.status;
    const stateName = commandVisualStateFromStatus(displayStatus);
    msg.classList.add(`state-${stateName}`);
    if (commandIsRunningStatus(displayStatus)) msg.classList.add("running-command");
    const startedAtMs = normalizeTimestampMs(msg.dataset.commandStartedAtMs, null);
    const durationMs = normalizeCommandDuration(p.duration_ms, startedAtMs);
    const outputPhase = commandIsRunningStatus(displayStatus) ? "running" : "completed";
    const { head } = makeCommandHead();
    const cmd = detailTitleNode(msg, p.description, commandLineText(p.command));
    const meta = document.createElement("div");
    meta.className = "meta cmd-meta";
    if (p.cwd) appendCommandMetaPart(meta, `cwd: ${p.cwd}`);
    if (displayStatus && !commandIsRunningStatus(displayStatus)) {
      appendCommandMetaPart(meta, commandStatusNode(terminalCommandStatus(displayStatus, durationMs, { stopRequested }), stateName));
    }
    if (displayStatus && commandIsRunningStatus(displayStatus)) {
      appendCommandMetaPart(meta, commandStatusNode(`status: ${displayStatus}`, stateName));
    }
    if (p.exit_code!==undefined && p.exit_code!==null) appendCommandMetaPart(meta, `exit: ${p.exit_code}`);
    head.append(cmd);
    body.append(head);
    if (meta.childNodes.length) body.append(meta);
    renderCommandOutputBlock(body, {
      itemId,
      output:p.output || "",
      phase:outputPhase,
      linkify:true
    });
  } else if (p.kind==="agent_message" || p.kind==="reasoning" || p.kind==="user_message") {
    // User messages get the same server-rendered, sanitized Markdown as agent text, so pasted code
    // fences, lists and emphasis format the same on both sides of the conversation.
    renderMarkdown(body, p.kind==="reasoning" ? msg.dataset.copyText : (p.text || ""));
  } else if (p.kind==="file_change") {
    renderFileChange(body, p);
  } else if (p.kind==="tool_call") {
    const stateName = toolDisplayVisualState(p);
    msg.classList.add(`state-${stateName}`);
    if (stateName==="running") msg.classList.add("running-tool");
    renderToolBody(body, p);
  } else if (p.kind==="activity") {
    body.innerHTML = renderActivity(p);
    attachSubagentLinkActions(body, p);
  }
  // A reasoning note keeps whatever state its row already has; a fresh one opens if it is the
  // newest row. Completion is not what folds it — the next appended row is.
  if (p.kind==="reasoning") applyReasoningRow(msg, msg.dataset.copyText || "");
  else removeReasoningToggle(msg);
  const taskItemId = msg.dataset.commandItemId || msg.dataset.toolItemId || "";
  if (taskItemId) {
    syncTaskGroupItem(taskItemId);
    refreshOutputOverlay(taskItemId);
  }
}
function renderItemBodyForItem(body, item, turnId) {
  const p = item && item.payload ? item.payload : item;
  if (p && p.kind==="file_change") {
    renderFileChangeContribution(body, p, item, turnId);
    return;
  }
  renderItemBody(body, p);
}
function normalizeCommandDuration(durationMs, startedAtMs) {
  const provided = Number(durationMs);
  if (durationMs != null && Number.isFinite(provided) && provided >= 0) return provided;
  const started = Number(startedAtMs);
  if (Number.isFinite(started) && started > 0) return serverNowMs() - started;
  return null;
}
// A failed steer's reason, under its text (spec SO1). A child of the row, not of the body, which
// the server's rendered Markdown replaces when it arrives.
function renderSteerFailure(msg, p) {
  const existing = msg.querySelector(":scope > .steer-failure");
  const failure = p && p.kind === "user_message" ? p.failure : null;
  if (!failure) {
    if (existing) existing.remove();
    return;
  }
  const note = existing || document.createElement("div");
  note.className = "steer-failure";
  note.textContent = steerFailureText(failure);
  if (!existing) msg.append(note);
}
// What a failed steer's row says (spec SO1).
function steerFailureText(failure) {
  const reason = failure && failure.reason;
  const said = {
    refused: "Not delivered: the agent refused it.",
    interrupted: "Not delivered: the turn was stopped first.",
    not_taken_in: "Not delivered: the turn ended without taking it in.",
    withdrawn: "Not delivered: withdrawn, the agent never reported it.",
    lost: "Unknown: the agent stopped before reporting it; it may have reached it.",
  }[reason] || "Not delivered.";
  return failure && failure.detail ? `${said} (${failure.detail})` : said;
}
function classForPayload(p) {
  if (p.kind==="user_message") return p.failure ? "user failed" : "user";
  if (p.kind==="reasoning") return "reasoning";
  if (p.kind==="command_execution") return "cmd";
  if (p.kind==="file_change") return "file";
  if (p.kind==="tool_call") return "tool";
  if (p.kind==="activity") return "activity";
  return "agent";
}
function roleForPayload(p) {
  if (p.kind==="user_message") return "you";
  if (p.kind==="reasoning") return "reasoning";
  if (p.kind==="command_execution") return "command";
  if (p.kind==="file_change") return "files";
  if (p.kind==="tool_call") return "tool";
  if (p.kind==="activity") return "activity";
  return "agent";
}
function classForStream(kind, deltaType) {
  if (deltaType==="command_output" || kind==="command_execution") return "cmd";
  if (kind==="reasoning") return "reasoning";
  if (kind==="file_change") return "file";
  if (kind==="tool_call") return "tool";
  if (kind==="activity") return "activity";
  return "agent";
}
function roleForStream(kind, deltaType) {
  if (deltaType==="command_output" || kind==="command_execution") return "command";
  if (kind==="reasoning") return "reasoning";
  if (kind==="file_change") return "files";
  if (kind==="tool_call") return "tool";
  if (kind==="activity") return "activity";
  return "agent";
}
// Agent/reasoning text is Markdown. Render it to sanitized HTML on the server (which also embeds
// path-link buttons), then inject it. The raw text is shown as-is until the render resolves, so
// streaming stays readable and a failed request degrades to plain text.
function renderMarkdown(el, text) {
  text = String(text || "");
  el.classList.remove("md");
  el.textContent = text;
  const projectId = state.projectId;
  const threadId = state.threadId;
  // Keyed by thread as well as project: the render resolves paths against the thread's workspace,
  // so a project-wide cache would hand one thread's link set to another.
  const cacheKey = (projectId || "") + "\n" + (threadId || "") + "\n" + text;
  el._markdownRenderKey = cacheKey;
  if (!text.trim() || !projectId || !threadId) return;

  const apply = (html) => {
    if (el._markdownRenderKey !== cacheKey) return;
    if (projectId !== state.projectId || threadId !== state.threadId) return;
    if (typeof html !== "string") return;
    el.innerHTML = html;
    el.classList.add("md");
    wirePathLinks(el);
    wireCodeCopy(el);
    keepTranscriptRowAnchored(el);
  };

  if (state.markdownCache.has(cacheKey)) {
    apply(state.markdownCache.get(cacheKey));
    return;
  }

  api("POST", `/api/projects/${projectId}/threads/${threadId}/render`, { text })
    .then((res) => {
      const html = res && typeof res.html === "string" ? res.html : "";
      state.markdownCache.set(cacheKey, html);
      apply(html);
    })
    .catch((e) => {
      console.warn("Giskard markdown render failed; keeping plain text fallback.", e);
    });
}
// Wire the server-emitted `.path-link` buttons (they arrive with data attributes but no handler).
function wirePathLinks(el) {
  el.querySelectorAll("button.path-link[data-path]").forEach((btn) => {
    const path = btn.dataset.path || "";
    const line = normalizeLine(btn.dataset.line, null);
    btn.title = line ? `Open source at line ${line}` : "Open source";
    btn.onclick = (e) => {
      e.stopPropagation();
      openCodeOverlay(path, line);
    };
  });
}
// Copy text to the clipboard, falling back to a hidden-textarea + execCommand when the async
// Clipboard API is unavailable (e.g. the app served over plain HTTP, a non-secure context).
async function copyToClipboard(text) {
  try {
    if (navigator.clipboard && window.isSecureContext) {
      await navigator.clipboard.writeText(text);
      return true;
    }
  } catch (e) { /* fall through to the legacy path */ }
  try {
    const ta = document.createElement("textarea");
    ta.value = text;
    ta.setAttribute("readonly", "");
    ta.style.position = "fixed";
    ta.style.top = "-1000px";
    ta.style.opacity = "0";
    document.body.appendChild(ta);
    ta.select();
    const ok = document.execCommand("copy");
    ta.remove();
    return ok;
  } catch (e) {
    return false;
  }
}
// Add a "Copy" button to each rendered code block's header so the raw (un-highlighted) source can
// be lifted straight into an editor or shell. The button reads textContent off the <code>, which
// strips the syntax-highlight markup and yields the original text.
function wireCodeCopy(el) {
  el.querySelectorAll(".code-block").forEach((block) => {
    const head = block.querySelector(".code-block-head");
    const code = block.querySelector("pre code") || block.querySelector("pre");
    if (!head || !code || head.querySelector(".code-copy")) return;
    const btn = document.createElement("button");
    btn.type = "button";
    btn.className = "code-copy";
    btn.textContent = "Copy";
    btn.title = "Copy code to clipboard";
    let resetTimer = 0;
    btn.onclick = async (e) => {
      e.stopPropagation();
      const ok = await copyToClipboard(code.textContent);
      btn.textContent = ok ? "Copied" : "Failed";
      btn.classList.toggle("ok", ok);
      btn.classList.toggle("err", !ok);
      clearTimeout(resetTimer);
      resetTimer = setTimeout(() => {
        btn.textContent = "Copy";
        btn.classList.remove("ok", "err");
      }, 1500);
    };
    head.appendChild(btn);
  });
}
function renderLinkedText(el, text) {
  text = String(text || "");
  el.textContent = text;
  if (!text.trim() || !state.projectId || !state.threadId) return;

  const projectId = state.projectId;
  const threadId = state.threadId;
  const cacheKey = projectId + "\n" + threadId + "\n" + text;
  const apply = (links) => {
    if (!el.isConnected || projectId !== state.projectId || threadId !== state.threadId) return;
    applyLinkedText(el, text, links || []);
    keepTranscriptRowAnchored(el);
  };

  if (state.linkifyCache.has(cacheKey)) {
    apply(state.linkifyCache.get(cacheKey));
    return;
  }

  api("POST", `/api/projects/${projectId}/threads/${threadId}/linkify`, { text })
    .then((res) => {
      const links = Array.isArray(res.links) ? res.links : [];
      state.linkifyCache.set(cacheKey, links);
      apply(links);
    })
    .catch((e) => {
      console.warn("Giskard linkification failed; keeping plain text fallback.", e);
    });
}
function applyLinkedText(el, text, links) {
  const sorted = links.slice().sort((a, b) => (a.start || 0) - (b.start || 0));
  const frag = document.createDocumentFragment();
  let pos = 0;
  let added = false;
  for (const link of sorted) {
    const start = byteOffsetToIndex(text, Number(link.start) || 0);
    const end = byteOffsetToIndex(text, Number(link.end) || 0);
    if (!link.path || start < pos || end <= start) continue;
    frag.append(document.createTextNode(text.slice(pos, start)));
    frag.append(makePathLink(link.path, text.slice(start, end), link.line));
    pos = end;
    added = true;
  }
  if (!added) return;
  frag.append(document.createTextNode(text.slice(pos)));
  el.replaceChildren(frag);
}
function byteOffsetToIndex(text, offset) {
  let bytes = 0;
  for (let i = 0; i < text.length;) {
    if (bytes >= offset) return i;
    const code = text.codePointAt(i);
    const step = code > 0xffff ? 2 : 1;
    bytes += code <= 0x7f ? 1 : code <= 0x7ff ? 2 : code <= 0xffff ? 3 : 4;
    i += step;
  }
  return text.length;
}
function makePathLink(path, label, line) {
  const value = String(path || "");
  if (!value) return document.createTextNode(label || "");
  const btn = document.createElement("button");
  btn.type = "button";
  btn.className = "path-link";
  btn.textContent = label || value;
  const targetLine = normalizeLine(line, null);
  btn.title = targetLine ? `Open source at line ${targetLine}` : "Open source";
  btn.onclick = (e) => {
    e.stopPropagation();
    openCodeOverlay(value, targetLine);
  };
  return btn;
}
function currentProjectDir() {
  return (state.projectDirs && state.projectId && state.projectDirs[state.projectId]) || "";
}
function currentThreadWorkspaceRoot() {
  const meta = state.threadId && state.threadIndex && state.threadIndex.get(String(state.threadId));
  return (meta && meta.thread && meta.thread.workspace_root) || currentProjectDir();
}
function trimTrailingSlash(path) {
  const value = String(path || "");
  return value === "/" ? value : value.replace(/\/+$/,"");
}
function displayPathForWorkspace(path) {
  const value = String(path || "");
  if (!value) return "";
  if (!value.startsWith("/")) return value;
  const root = trimTrailingSlash(currentThreadWorkspaceRoot());
  if (!root || !root.startsWith("/")) return value;
  if (value === root) return ".";
  if (root === "/") return value.slice(1);
  const prefix = root + "/";
  return value.startsWith(prefix) ? value.slice(prefix.length) : value;
}
function fileChangeEntries(p) {
  if (p && p.changes && p.changes.length) return p.changes;
  return [{ path:p && p.path, change:p && p.change, diff:p && p.diff }];
}
function normalizedFileChangePayload(p) {
  const entries = fileChangeEntries(p).map(c => ({
    path:c && c.path,
    change:c && c.change,
    diff:c && c.diff,
    status:(c && c.status) || (p && p.status)
  }));
  const first = entries[0] || {};
  return {
    kind:"file_change",
    path:first.path || (p && p.path) || "",
    change:first.change || (p && p.change) || "modified",
    changes:entries
  };
}
function mergeFileChangePayload(existing, next) {
  const current = normalizedFileChangePayload(existing);
  const incoming = normalizedFileChangePayload(next);
  const changes = [];
  const indexByDiffId = new Map();
  for (const change of current.changes.concat(incoming.changes)) {
    const diffId = change && change.diff && typeof change.diff === "object"
      ? String(change.diff.id || "")
      : "";
    if (diffId && indexByDiffId.has(diffId)) {
      // A later cumulative file-change item can repeat an earlier captured diff. Keep its newest
      // status without showing the same immutable snapshot twice in the collapsed summary row.
      changes[indexByDiffId.get(diffId)] = change;
    } else {
      if (diffId) indexByDiffId.set(diffId, changes.length);
      changes.push(change);
    }
  }
  return {
    kind:"file_change",
    path:current.path,
    change:current.change,
    changes
  };
}
function fileChangeContributionKey(item, turnId) {
  const keys = itemIdentityKeys(item, turnId);
  return keys.itemKey;
}
function renderFileChangeContribution(body, p, item, turnId) {
  const row = body && body.parentElement;
  const key = fileChangeContributionKey(item, turnId);
  if (!row || !key) {
    renderFileChange(body, p);
    return;
  }
  if (!row._fileChangePayloadsByItemKey) row._fileChangePayloadsByItemKey = new Map();
  row._fileChangePayloadsByItemKey.set(key, normalizedFileChangePayload(p));
  const contributions = Array.from(row._fileChangePayloadsByItemKey.values());
  const merged = contributions.reduce((current, next) => (
    current ? mergeFileChangePayload(current, next) : next
  ), null);
  renderFileChange(body, merged || p);
}
function mergeFileChangeWithPrevious(p, item, turnId) {
  if (!fileChangeContributionKey(item, turnId)) return null;
  breakTaskGroup();
  const target = renderTarget();
  const prev = lastTranscriptChild(target);
  if (
    !prev ||
    !prev.classList ||
    !prev.classList.contains("file") ||
    prev.dataset.turn!==idKey(turnId) ||
    !prev._fileChangePayload
  ) return null;
  const body = prev.querySelector(".body");
  if (!body) return null;
  renderFileChangeContribution(body, p, item, turnId);
  keepTranscriptRowAnchored(prev);
  return prev;
}
function renderFileChange(body, p) {
  const normalized = normalizedFileChangePayload(p);
  body.parentElement._fileChangePayload = normalized;
  body.replaceChildren();
  const changes = normalized.changes;
  const title = document.createElement("div");
  title.textContent = `File change${changes.length===1 ? "" : "s"}`;
  const list = document.createElement("ul");
  list.className = "item-list";
  for (const c of changes) {
    const li = document.createElement("li");
    li.className = "file-change-entry";
    const row = document.createElement("div");
    row.className = "file-change-row";
    const kind = document.createElement("span");
    kind.className = "mono";
    kind.textContent = c.change || "modified";
    row.append(kind, document.createTextNode(" "), makePathLink(c.path || "", displayPathForWorkspace(c.path), null));
    if (c.diff && c.diff.available === false) {
      // The server has this change but not its diff body, which the saved turn no longer holds
      // (spec BR2). Say so where the button would be: a button that opened nothing would not.
      const gone = document.createElement("span");
      gone.className = "muted diff-unavailable";
      gone.textContent = "Diff unavailable";
      gone.title = "The content of this diff could not be read from the saved turn";
      row.append(document.createTextNode(" "), gone);
    } else if (c.diff) {
      row.append(document.createTextNode(" "));
      const diffBtn = document.createElement("button");
      diffBtn.type = "button";
      diffBtn.className = "diff-open";
      diffBtn.textContent = "View diff";
      diffBtn.title = "Open rendered diff";
      diffBtn.onclick = async (e) => {
        e.stopPropagation();
        await openCapturedDiff(
          c.diff,
          body.parentElement && body.parentElement.dataset.turn,
          body.parentElement
        );
      };
      row.append(diffBtn);
    }
    if (c.status) {
      const status = document.createElement("span");
      status.className = "badge file-change-status";
      status.textContent = c.status;
      row.append(document.createTextNode(" "), status);
    }
    li.append(row);
    list.append(li);
  }
  body.append(title, list);
}

function structuredCapturedDiffText(diff) {
  if (!diff) return "";
  const supplied = String(diff.new_text || "");
  const hasUnifiedHeaders = /(?:^|\n)--- [^\r\n]*\r?\n\+\+\+ [^\r\n]*\r?\n/.test(supplied);
  const hasUnifiedHunk = /(?:^|\n)@@ /.test(supplied);
  if (hasUnifiedHeaders && hasUnifiedHunk) return supplied;
  const path = String(diff.path || "file");
  const lines = [`--- a/${path}`, `+++ b/${path}`];
  const hunks = diff.hunks || [];
  for (const hunk of hunks) {
    lines.push(`@@ -${hunk.old_start},${hunk.old_lines} +${hunk.new_start},${hunk.new_lines} @@`);
    for (const line of hunk.lines || []) {
      const kind = line.type || "context";
      lines.push((kind === "added" ? "+" : kind === "removed" ? "-" : " ") + String(line.text || ""));
    }
  }
  if (!hunks.length && (diff.old_text != null || diff.new_text != null)) {
    const textLines = value => {
      const text = String(value == null ? "" : value);
      const split = text.split(/\r?\n/);
      if (split.length > 1 && split[split.length - 1] === "") split.pop();
      return split.length === 1 && split[0] === "" ? [] : split;
    };
    const oldLines = textLines(diff.old_text);
    const newLines = textLines(diff.new_text);
    lines.push(`@@ -${oldLines.length ? 1 : 0},${oldLines.length} +${newLines.length ? 1 : 0},${newLines.length} @@`);
    for (const line of oldLines) lines.push("-" + line);
    for (const line of newLines) lines.push("+" + line);
  }
  return lines.join("\n");
}

function rowAdvertisesCapturedDiff(row, diffId) {
  if (!row) return true;
  if (!row.isConnected || !row._fileChangePayload) return false;
  return (row._fileChangePayload.changes || []).some(change => (
    change.diff && String(change.diff.id) === String(diffId)
  ));
}

async function openCapturedDiff(descriptor, turnId, sourceRow) {
  const pid = state.projectId;
  const threadId = state.threadId;
  const diffId = descriptor && descriptor.id;
  if (!pid || !threadId || !turnId || !diffId || descriptor.available === false) return;
  const token = ++state.diffSelectionToken;
  try {
    const response = await api("GET", `/api/projects/${encodeURIComponent(pid)}/threads/${encodeURIComponent(threadId)}/turns/${encodeURIComponent(turnId)}/diffs/${encodeURIComponent(diffId)}`);
    if (token !== state.diffSelectionToken || state.projectId !== pid || state.threadId !== threadId || String(response.diff_id) !== String(diffId) || !rowAdvertisesCapturedDiff(sourceRow, diffId)) return;
    const content = response.content || {};
    const text = content.kind === "unified" ? String(content.text || "") : structuredCapturedDiffText(content.diff);
    if (!text.trim()) {
      notice("This captured diff has no displayable text.", "warning");
      return;
    }
    openDiffOverlay(descriptor.path || "File change", text);
  } catch (e) {
    if (token !== state.diffSelectionToken || state.projectId !== pid || state.threadId !== threadId || !rowAdvertisesCapturedDiff(sourceRow, diffId)) return;
    if (e && e.status === 409) {
      notice("That diff was replaced while it was loading. Open the current diff to retry.", "warning");
      return;
    }
    notice("Could not load captured diff: " + apiFailureMessage(e), "error");
  }
}
// Tool calls (esp. MCP results) can return very large input/output payloads. Render them with the
// same row-owned collapse model as command output: running rows start expanded while small, large
// running payloads auto-collapse, and completed payloads collapse by default.
function renderToolBody(body, p) {
  const stateName = toolDisplayVisualState(p);
  const msg = body.parentElement;
  const itemId = idKey(msg.dataset.toolItemId);
  if (itemId) {
    p = keepEarlierDescription(p, state.toolPayloadsByItemId.get(itemId));
    state.toolPayloadsByItemId.set(itemId, p);
    state.toolBodyElsByItemId.set(itemId, body);
    state.commandMsgElsByItemId.set(itemId, msg);
  }
  const head = document.createElement("div");
  head.className = "cmd-head";
  head.append(detailTitleNode(msg, p.description, toolNameText(p.server, p.name)));
  body.append(head);

  const statusLabel = toolStatusLabel(p.status, p.error, p.duration_ms, msg, stateName);
  if (statusLabel) {
    const meta = document.createElement("div");
    meta.className = "meta cmd-meta";
    appendCommandMetaPart(meta, commandStatusNode(statusLabel, stateName));
    body.append(meta);
  }

  renderToolIoBlocks(body, {
    itemId,
    phase:stateName === "running" ? "running" : "completed",
    blocks:toolIoBlocks(p),
    descriptor:toolOutputDescriptor(p)
  });
  attachSubagentLinkActions(body, p);
  if (p.error) {
    const err = document.createElement("div");
    err.className = "meta";
    err.textContent = "error: " + p.error;
    body.append(err);
  }
}
function toolIoBlocks(p) {
  const blocks = [];
  const input = toolIoText(p.input);
  // A terminal tool output is an addressable descriptor, not a JSON preview. Running tool output
  // is temporary MCP progress and remains inline until an authoritative completion replaces it.
  const output = toolOutputDescriptor(p) ? "" : toolIoText(p.output);
  if (input) blocks.push({ label:"Input", text:input });
  if (output) blocks.push({ label:"Output", text:output });
  return blocks;
}
function toolOutputDescriptor(p) {
  if (!p) return null;
  const output = p.output;
  if (!output || typeof output !== "object" || Array.isArray(output)) return null;
  const serializedBytes = Number(output.serialized_bytes);
  return Number.isFinite(serializedBytes) && serializedBytes >= 0 && typeof output.version === "string" && output.version
    ? output
    : null;
}
function toolDisplayVisualState(p) {
  const stateName = toolVisualStateFromStatus(p && p.status, p && p.error);
  return stateName === "running" && toolOutputDescriptor(p) ? "succeeded" : stateName;
}
function toolIoText(value) {
  if (!hasMeaningfulJson(value)) return "";
  return jsonPreview(value);
}
function toolIoStats(blocks) {
  return commandOutputStats(blocks.map(block => `${block.label}\n${block.text}`).join("\n\n"));
}
function renderToolIoBlocks(body, opts) {
  const blocks = opts.blocks || [];
  const descriptor = opts.descriptor || null;
  if (!blocks.length && !descriptor) {
    clearRowToggle(body.parentElement);
    return;
  }
  const itemId = idKey(opts.itemId);
  const phase = opts.phase || "completed";
  const stats = toolIoStats(blocks);
  // Like command output, the tool input/output preview is shown whenever the tool row is visible —
  // there is no second collapse level. The full input/output lives in the overlay via "Open".
  const msg = body.parentElement;
  clearRowToggle(msg);

  const summary = document.createElement("div");
  summary.className = "meta cmd-output-summary";
  const text = document.createElement("span");
  text.className = "cmd-output-summary-text";
  text.textContent = descriptor
    ? `Output · ${formatBytes(descriptorNumber(descriptor, "serialized_bytes", 0))}`
    : (stats.chars ? `Tool data · ${commandOutputStatsLabel(stats, phase)}` : commandOutputStatsLabel(stats, phase));
  summary.append(text);
  if (descriptor || stats.chars || phase === "running") {
    summary.append(makeOutputOverlayButton(itemId, "tool"));
  }
  body.append(summary);

  let anyTruncated = false;
  for (const block of blocks) {
    const section = document.createElement("div");
    section.className = "tool-io";
    const heading = document.createElement("div");
    heading.className = "meta";
    heading.textContent = block.label;
    // Input keeps its head (the call arguments); output keeps its tail (latest result/progress).
    const preview = inlineOutputPreview(block.text, block.label === "Input" ? "head" : "tail");
    if (preview.truncated) anyTruncated = true;
    const pre = document.createElement("pre");
    pre.className = "out";
    pre.textContent = preview.text;
    section.append(heading, pre);
    body.append(section);
  }
  if (anyTruncated) {
    const note = document.createElement("div");
    note.className = "meta cmd-output-truncated";
    note.textContent = "Preview trimmed — Open ⤢ for the full input/output";
    body.append(note);
  }
}
function toolVisualStateFromStatus(status, error) {
  if (error) return "failed";
  const s = commandStatusKey(status);
  if (s==="completed" || s==="succeeded" || s==="success") return "succeeded";
  if (s==="failed" || s==="error") return "failed";
  if (s==="terminated" || s==="declined" || s==="canceled" || s==="cancelled" || s==="interrupted" || s==="unknown") return "terminated";
  if (commandIsRunningStatus(status)) return "running";
  return s ? "failed" : "running";
}
function toolStatusLabel(status, error, durationMs, msg, stateName) {
  const startedAtMs = normalizeTimestampMs(msg && msg.dataset.toolStartedAtMs, null);
  if (stateName === "running") {
    return startedAtMs ? `running for ${formatDuration(serverNowMs() - startedAtMs)}` : "running";
  }
  const terminalMs = toolTerminalDurationMs(durationMs, msg, startedAtMs);
  return terminalCommandStatus(error && !status ? "failed" : status, terminalMs, null);
}
// The harness's own duration when it reported one; a call saved before durations were recorded
// falls back to its start on the server's clock, measured once and kept on the row.
function toolTerminalDurationMs(durationMs, msg, startedAtMs) {
  const provided = Number(durationMs);
  if (durationMs != null && Number.isFinite(provided) && provided >= 0) return provided;
  if (!msg || !startedAtMs) return null;
  const stored = normalizeTimestampMs(msg.dataset.toolDurationMs, null);
  if (stored !== null) return stored;
  const measured = serverNowMs() - startedAtMs;
  msg.dataset.toolDurationMs = String(measured);
  return measured;
}
function renderActivity(p) {
  if (isImageViewActivity(p)) return renderImageViewActivity(p);
  if (subagentLinkInfo(p)) return renderSubagentActivity(p);
  const detail = p.detail ? `<div>${escapeHtml(p.detail)}</div>` : "";
  const metadata = visibleActivityMetadata(p);
  const meta = metadata ? `<pre class="out">${escapeHtml(jsonPreview(metadata))}</pre>` : "";
  return `<div>${escapeHtml(p.title||"Activity")}</div>${detail}${meta}`;
}
function subagentLinkInfo(p) {
  const link = p && p.subagent;
  if (!link) return null;
  return {
    agentPath:String(link.path || ""),
    title:p.title || "Sub-agent"
  };
}
function renderSubagentActivity(p) {
  const info = subagentLinkInfo(p);
  if (!info) return "";
  const detail = p.detail ? `<div>${escapeHtml(p.detail)}</div>` : "";
  return [
    `<div>${escapeHtml(info.title)}</div>`,
    detail,
    `<button type="button" class="subagent-open-btn" data-agent-path="${escapeAttr(info.agentPath)}">Open linked thread</button>`
  ].join("");
}
function attachSubagentLinkActions(body, p) {
  const info = subagentLinkInfo(p);
  if (!info) return;
  let btn = body.querySelector(".subagent-open-btn");
  if (!btn) {
    btn = document.createElement("button");
    btn.type = "button";
    btn.className = "subagent-open-btn";
    btn.textContent = "Open linked thread";
    body.append(btn);
  }
  const parentTid = state.threadId;
  btn.dataset.agentPath = info.agentPath;
  btn.onclick = () => openSubagentThreadFromActivity(btn, info, {
    focus:true,
    parentTid,
    itemId:subagentActivityItemId(btn)
  });
}

function validGiskardItemId(value) {
  const itemId = value === undefined || value === null ? "" : String(value).trim();
  return /^[0-7][0-9A-HJKMNP-TV-Z]{25}$/i.test(itemId) ? itemId : null;
}

function subagentActivityItemId(btn) {
  const row = btn && btn.closest ? btn.closest(".msg") : null;
  const ids = identityTokens(row && row.dataset ? row.dataset.item : null);
  return ids.map(validGiskardItemId).find(Boolean) || null;
}
function subagentImportKey(pid, parentTid, itemId) {
  return [pid || "", parentTid || "", itemId || ""].join(":");
}
async function importSubagentThread(parentTid, itemId) {
  const pid = state.projectId;
  const res = await api(
    "POST",
    `/api/projects/${pid}/threads/${parentTid}/subagent-links/${itemId}/open`
  );
  return { threadId:res.thread_id, title:res.title || "Sub-agent" };
}
async function openSubagentThreadFromActivity(btn, info, opts) {
  opts = opts || {};
  const itemId = validGiskardItemId(opts.itemId);
  if (!state.projectId || !opts.parentTid || !info || !itemId) return;
  btn.dataset.linkItemId = itemId;
  const key = subagentImportKey(state.projectId, opts.parentTid, itemId);
  let imported = state.subagentImports.get(key);
  if (!imported || !imported.threadId) {
    btn.disabled = true;
    btn.textContent = "Opening...";
    try {
      const result = await importSubagentThread(opts.parentTid, itemId);
      imported = { status:"ready", threadId:result.threadId, title:result.title };
      state.subagentImports.set(key, imported);
      await loadThreads(state.projectId);
    } catch (e) {
      btn.disabled = false;
      btn.textContent = "Open linked thread";
      notice("Open linked thread failed: " + apiFailureMessage(e), "error");
      return;
    }
  }
  await openThread(state.projectId, imported.threadId, imported.title || "Sub-agent");
}
function isImageViewActivity(p) {
  return !!(p && p.kind === "activity" && p.title === "Image viewed" && imageViewPath(p));
}
function imageViewPath(p) {
  const detail = String((p && p.detail) || "").trim();
  if (detail) return detail;
  const md = p && p.metadata;
  return md && typeof md.path === "string" ? md.path.trim() : "";
}
function renderImageViewActivity(p) {
  const path = imageViewPath(p);
  const src = threadFileUrl("image", path);
  return [
    `<div class="activity-image-title">${escapeHtml(p.title || "Image viewed")}</div>`,
    `<a class="activity-image-link" href="${escapeAttr(src)}" target="_blank" rel="noopener" title="Open image">`,
    `<img class="activity-image-preview" src="${escapeAttr(src)}" alt="${escapeAttr(path)}" loading="lazy" decoding="async">`,
    `</a>`,
    `<div class="activity-image-caption">${escapeHtml(path)}</div>`
  ].join("");
}
// A plan-update activity carries its steps as a `[{ step, status }]` metadata array (status is one
// of "pending" | "inProgress" | "completed"). Detect it by shape so the check is independent of the
// activity title.
function planFromActivity(p) {
  const md = p && p.metadata;
  if (!Array.isArray(md) || !md.length) return null;
  const ok = md.every(it => it && typeof it === "object"
    && typeof it.step === "string" && typeof it.status === "string");
  return ok ? md : null;
}
function isPlanItem(item) {
  const p = item && (item.payload || item);
  return !!(p && p.kind === "activity" && planFromActivity(p));
}
const PLAN_STEP_STATES = { completed:"done", inProgress:"doing", pending:"todo" };
const PLAN_STEP_ICONS = { done:"✓", doing:"◐", todo:"○" };
// The "current" step is the one being worked on: the first in-progress step, or the first pending
// step if none is in progress. Returns null once every step is completed (the plan is finished).
function currentPlanStepIndex(steps) {
  const doing = steps.findIndex(s => s.status === "inProgress");
  if (doing !== -1) return doing;
  const pending = steps.findIndex(s => s.status !== "completed");
  return pending === -1 ? null : pending;
}
// The plan activity `detail` is "explanation\n<status>: <step>\n…"; strip the trailing step lines
// (which duplicate the checklist) to isolate the agent's explanation.
function planExplanation(p, steps) {
  const stepLines = steps.map(s => `${s.status}: ${s.step}`);
  const lines = String(p && p.detail || "").split("\n");
  for (let i = stepLines.length - 1; i >= 0 && lines.length; i--) {
    if (lines[lines.length - 1] === stepLines[i]) lines.pop();
    else break;
  }
  return lines.join("\n").trim();
}
function renderPlanSteps(steps) {
  const items = steps.map(s => {
    const cls = PLAN_STEP_STATES[s.status] || "todo";
    return `<li class="plan-step ${cls}"><span class="plan-step-icon" aria-hidden="true">${PLAN_STEP_ICONS[cls]}</span><span class="plan-step-text">${escapeHtml(s.step)}</span></li>`;
  }).join("");
  return `<ul class="plan-steps">${items}</ul>`;
}

/* ---------- plan card (pinned above the composer) ---------- */
// Take a live plan-update activity and reflect it in the card. A plan whose steps are all completed
// is finished, so the card is cleared instead of shown.
function updatePlanCard(item) {
  const p = item && (item.payload || item);
  const steps = planFromActivity(p);
  if (!steps) return;
  if (currentPlanStepIndex(steps) === null) { clearPlanCard(); return; }
  state.currentPlan = { steps, explanation: planExplanation(p, steps) };
  renderPlanCard();
}
function clearPlanCard() {
  state.currentPlan = null;
  renderPlanCard();
}
function setPlanExpanded(expanded) {
  state.planExpanded = !!expanded;
  localStorage.setItem("giskard.planExpanded", state.planExpanded ? "1" : "0");
  renderPlanCard();
}
function renderPlanCard() {
  const card = $("planCard");
  if (!card) return;
  const plan = state.currentPlan;
  const idx = plan ? currentPlanStepIndex(plan.steps) : null;
  if (!plan || idx === null) { card.hidden = true; return; }
  const steps = plan.steps;
  $("planCardCount").textContent = `${idx + 1}/${steps.length}`;
  $("planCardCurrent").textContent = steps[idx].step;
  const body = $("planCardBody");
  const expl = plan.explanation ? `<div class="plan-explanation">${escapeHtml(plan.explanation)}</div>` : "";
  body.innerHTML = expl + renderPlanSteps(steps);
  card.classList.toggle("expanded", state.planExpanded);   // CSS rotates the caret when expanded
  body.hidden = !state.planExpanded;
  $("planCardToggle").setAttribute("aria-expanded", state.planExpanded ? "true" : "false");
  card.hidden = false;
}
$("planCardToggle").onclick = () => setPlanExpanded(!state.planExpanded);
function visibleActivityMetadata(p) {
  if (!p || !p.metadata) return null;
  if (isContextCompactionPayload(p)) return null;
  return p.metadata;
}
// Presentation choice owned by the UI: rows persisted before S11 carry the raw Codex payload as
// activity metadata and this hides it; rows written since then carry no metadata at all.
function isContextCompactionPayload(p) {
  if (!p || p.kind !== "activity") return false;
  const metadata = p.metadata || {};
  if (metadata.type === "contextCompaction") return true;
  if (metadata.threadId && metadata.turnId && String(p.title || "").toLowerCase().includes("context compact")) return true;
  const title = String(p.title || "").toLowerCase();
  return title.includes("context compaction") || title.includes("context compacted");
}
function finishCompactPending() {
  if (!state.compactPending) return;
  state.compactPending = false;
  updateComposerControls();
}
function appendJsonPreviewIfMeaningful(body, value) {
  if (!hasMeaningfulJson(value)) return;
  const pre = document.createElement("pre");
  pre.className = "out";
  pre.textContent = jsonPreview(value);
  body.append(pre);
}
function hasMeaningfulJson(value) {
  if (value === undefined || value === null) return false;
  if (typeof value === "string") return value.trim() !== "";
  if (Array.isArray(value)) return value.length > 0;
  if (typeof value === "object") return Object.keys(value).length > 0;
  return true;
}
function jsonPreview(v) {
  try { return typeof v==="string" ? v : JSON.stringify(v, null, 2); }
  catch { return String(v); }
}

/* ---------- MCP servers ---------- */
// A harness that cannot list resources omits `resources` (and `resource_templates`): absent means
// "not reported", an empty array means "none".
function mcpReportsResources(server) {
  return Array.isArray(server.resources);
}
function mcpResourceCount(server) {
  return (server.resources || []).length + (server.resource_templates || []).length;
}
function mcpConnectionState(server) {
  return server.connection && server.connection.state ? server.connection.state : null;
}
function mcpCounts() {
  const servers = state.mcpServers || [];
  const tools = servers.reduce((n, s) => n + ((s.tools || []).length), 0);
  const reporting = servers.filter(mcpReportsResources);
  const resources = reporting.reduce((n, s) => n + mcpResourceCount(s), 0);
  const needsAuth = servers.filter(s => s.auth_status === "not_logged_in"
    || mcpConnectionState(s) === "authentication_required").length;
  const failed = servers.filter(s => mcpConnectionState(s) === "failed").length;
  return { servers:servers.length, tools, resources, resourcesReported:reporting.length > 0, needsAuth, failed };
}
function mcpOverallState() {
  if (state.mcpError) return "err";
  if (state.mcpLoading) return "";
  const counts = mcpCounts();
  if (!counts.servers) return "";
  if (counts.failed) return "err";
  if (counts.needsAuth) return "warn";
  return "ok";
}
function renderMcpButton() {
  const dot = $("mcpDot");
  dot.className = "mcp-dot";
  const visual = mcpOverallState();
  if (visual) dot.classList.add(visual);
  $("mcpCount").textContent = String((state.mcpServers || []).length);
  const caps = state.mcpCapabilities || {};
  $("mcpBtn").disabled = !state.projectId || (!caps.status && !state.mcpLoading && !state.mcpError && !(state.mcpServers || []).length);
  if (!$("mcpMenu").hidden) renderMcpMenu();
}
// MCP servers belong to one harness instance: the active thread's. A view with none yet (a draft)
// has no instance to ask, so the menu stays hidden rather than guessing one. The open thread's id
// rides along as a hint: a harness with one process per thread reports that thread's process.
async function loadMcpServers(opts) {
  opts = opts || {};
  if (!state.projectId || state.mcpLoading) return;
  const harness = activeModelScope();
  if (!harness) { $("mcpMenu").hidden = true; return; }
  const projectId = state.projectId;
  state.mcpLoading = true;
  state.mcpError = null;
  renderMcpButton();
  try {
    const thread = state.threadId;
    const query = thread ? `?thread=${encodeURIComponent(thread)}` : "";
    const res = await api("GET",
      `/api/projects/${projectId}/harnesses/${encodeURIComponent(harness)}/mcp${query}`);
    if (state.projectId !== projectId) return;
    state.mcpServers = Array.isArray(res.servers) ? res.servers : [];
    state.mcpCapabilities = res.capabilities || { status:true, reload:false, oauth_login:false };
  } catch (e) {
    if (state.projectId !== projectId) return;
    state.mcpError = e.message || "Could not load MCP servers.";
    if (opts.announce !== false) notice("Could not load MCP servers: "+state.mcpError, "warning");
  } finally {
    if (state.projectId === projectId) {
      state.mcpLoading = false;
      renderMcpButton();
    }
  }
}
async function reloadMcpServers() {
  if (!state.projectId || state.mcpLoading) return;
  const caps = state.mcpCapabilities || {};
  if (!caps.reload) { await loadMcpServers(); return; }
  const harness = activeModelScope();
  if (!harness) { $("mcpMenu").hidden = true; return; }
  try {
    await api("POST",
      `/api/projects/${state.projectId}/harnesses/${encodeURIComponent(harness)}/mcp/reload`, {});
    await loadMcpServers();
    notice("MCP servers reloaded.", "info");
  } catch (e) {
    notice("Could not reload MCP servers: "+e.message, "error");
  }
}
async function startMcpOauthLogin(name) {
  if (!state.projectId || !name) return;
  const harness = activeModelScope();
  if (!harness) { $("mcpMenu").hidden = true; return; }
  try {
    const res = await api("POST",
      `/api/projects/${state.projectId}/harnesses/${encodeURIComponent(harness)}/mcp/oauth-login`,
      { name });
    if (!res.authorization_url) {
      notice(`No OAuth URL returned for ${name}.`, "error");
      return;
    }
    window.open(res.authorization_url, "_blank", "noopener");
  } catch (e) {
    notice(`Could not start MCP login for ${name}: ${e.message}`, "error");
  }
}
function toggleMcpMenu() {
  const menu = $("mcpMenu");
  menu.hidden = !menu.hidden;
  if (!menu.hidden) {
    $("tasksMenu").hidden = true;
    $("subagentsMenu").hidden = true;
    $("usageMenu").hidden = true;
    $("diskMenu").hidden = true;
    renderMcpMenu();
    loadMcpServers({ announce:false });
  }
}
function renderMcpMenu() {
  const menu = $("mcpMenu");
  const counts = mcpCounts();
  const caps = state.mcpCapabilities || {};
  const rows = (state.mcpServers || []).map(renderMcpServerCard).join("");
  const reloadLabel = caps.reload ? "Reload" : "Refresh";
  const body = state.mcpError
    ? `<div class="meta">Error: ${escapeHtml(state.mcpError)}</div>`
    : caps.status === false
      ? `<div class="muted">MCP status is not supported by this harness.</div>`
    : state.mcpLoading && !state.mcpServers.length
      ? `<div class="muted">Loading MCP servers...</div>`
      : rows || `<div class="muted">No MCP servers reported by the harness.</div>`;
  menu.innerHTML = `
    <div class="mcp-head">
      <strong>MCP Servers</strong>
      <button id="mcpRefresh" type="button">${reloadLabel}</button>
      <button id="mcpClose" type="button">Close</button>
    </div>
    <div class="mcp-summary">${counts.servers} servers · ${counts.tools} tools${counts.resourcesReported ? ` · ${counts.resources} resources` : ""}${counts.needsAuth ? ` · ${counts.needsAuth} need auth` : ""}</div>
    <div class="mcp-list">${body}</div>`;
  $("mcpRefresh").onclick = reloadMcpServers;
  $("mcpClose").onclick = () => { $("mcpMenu").hidden = true; };
  menu.querySelectorAll("[data-mcp-toggle]").forEach(btn => {
    btn.onclick = () => {
      const name = btn.dataset.mcpToggle;
      if (state.expandedMcps.has(name)) state.expandedMcps.delete(name);
      else state.expandedMcps.add(name);
      renderMcpMenu();
    };
  });
  menu.querySelectorAll("[data-mcp-login]").forEach(btn => {
    btn.onclick = () => startMcpOauthLogin(btn.dataset.mcpLogin);
  });
}
function renderMcpServerCard(server) {
  const name = server.name || "(unnamed)";
  const expanded = state.expandedMcps.has(name);
  const tools = server.tools || [];
  const reportsResources = mcpReportsResources(server);
  const resources = server.resources || [];
  const templates = server.resource_templates || [];
  const connection = mcpConnectionView(server.connection);
  const authLabel = mcpAuthLabel(server.auth_status);
  // With a connection state the dot and first chip say whether the server is connected; the auth
  // chip follows only when it states something ("Unknown" does not, nor a repeated "Needs auth").
  // Without one (a harness that does not report it) the auth status leads, as it always did.
  const chipClass = connection ? connection.tone : mcpAuthTone(server.auth_status);
  const leadLabel = connection ? connection.label : authLabel;
  const authChip = connection && server.auth_status && server.auth_status !== "unknown"
    && authLabel !== connection.label
    ? `<span class="mcp-chip ${server.auth_status === "not_logged_in" ? "warn" : ""}">${escapeHtml(authLabel)}</span>` : "";
  const resourceChip = reportsResources
    ? `<span class="mcp-chip">${mcpResourceCount(server)} resources</span>` : "";
  const login = server.auth_status === "not_logged_in" && (state.mcpCapabilities || {}).oauth_login
    ? `<button type="button" data-mcp-login="${escapeAttr(name)}">Authenticate</button>` : "";
  const connectionDetail = connection && connection.detail
    ? `<div class="meta">${escapeHtml(connection.detail)}</div>` : "";
  const detail = expanded ? `
    <div class="mcp-card-detail">
      ${connectionDetail}
      ${server.server_info && server.server_info.description ? `<div>${escapeHtml(server.server_info.description)}</div>` : ""}
      <div class="meta">${tools.length} tools${reportsResources ? ` · ${mcpResourceCount(server)} resources` : ""}</div>
      ${reportsResources ? "" : `<div class="muted">Resources: not reported by this harness</div>`}
      ${mcpListSection("Tools", tools.map(mcpToolName))}
      ${mcpListSection("Resources", resources.map(mcpResourceName))}
      ${mcpListSection("Resource templates", templates.map(mcpTemplateName))}
      <div class="mcp-actions">${login}</div>
    </div>` : "";
  return `<div class="mcp-card">
    <button class="mcp-card-top" type="button" data-mcp-toggle="${escapeAttr(name)}">
      <span class="mcp-dot ${chipClass}"></span>
      <span class="mcp-name mono">${escapeHtml(name)}</span>
      <span class="mcp-chip ${chipClass}">${escapeHtml(leadLabel)}</span>
      ${authChip}
      <span class="mcp-chip">${tools.length} tools</span>
      ${resourceChip}
      <span>${expanded ? "⌃" : "⌄"}</span>
    </button>
    ${detail}
  </div>`;
}
function mcpListSection(title, entries) {
  const filtered = (entries || []).filter(Boolean);
  if (!filtered.length) return "";
  return `<div class="mcp-section">
    <div class="mcp-section-title">${escapeHtml(title)}</div>
    <pre class="out">${escapeHtml(filtered.join("\n"))}</pre>
  </div>`;
}
function mcpToolName(tool) {
  return tool.title || tool.name;
}
function mcpResourceName(resource) {
  return resource.title || resource.name || resource.uri;
}
function mcpTemplateName(template) {
  return template.title || template.name || template.uri_template;
}
// The harness's connection to a server as the card shows it: the dot/chip tone, the chip label,
// and what the expanded detail adds (a failure's reason, an unrecognised state's raw name).
function mcpConnectionView(connection) {
  if (!connection || !connection.state) return null;
  const error = connection.error || "";
  switch (connection.state) {
    case "connected": return { tone:"ok", label:"Connected", detail:"" };
    case "starting":
    case "not_started": return { tone:"warn", label:"Starting", detail:"" };
    case "authentication_required": return { tone:"warn", label:"Needs auth", detail:error };
    case "failed": return { tone:"err", label:"Failed", detail:error };
    case "cancelled":
    case "disabled": return { tone:"", label:"Disabled", detail:"" };
    case "unknown": return { tone:"", label:"Unknown", detail:error ? `Status: ${error}` : "" };
    default: return { tone:"", label:"Unknown", detail:`Status: ${connection.state}` };
  }
}
function mcpAuthTone(status) {
  if (status === "not_logged_in") return "warn";
  return "ok";
}
function mcpAuthLabel(status) {
  if (status === "not_logged_in") return "Needs auth";
  if (status === "bearer_token") return "Bearer token";
  if (status === "oauth") return "OAuth";
  if (status === "unsupported") return "No auth";
  if (status === "unknown") return "Unknown";
  return status || "Unknown";
}
$("mcpBtn").onclick = (e) => { e.stopPropagation(); toggleMcpMenu(); };
$("mcpMenu").onclick = (e) => e.stopPropagation();
document.addEventListener("click", (e) => {
  const menu = $("mcpMenu");
  if (menu.hidden) return;
  if (e.target.closest && e.target.closest(".mcp-wrap")) return;
  menu.hidden = true;
});

/* ---------- source overlay ---------- */
/* File reads are answered from the thread's workspace, so the thread is part of the URL rather than
   left implicit — the request says which thread's view of the file it wants. */
function threadFileUrl(kind, path) {
  return `/api/projects/${state.projectId}/threads/${state.threadId}/${kind}?path=${encodeURIComponent(path)}`;
}
function diffStats(diff) {
  let added = 0;
  let removed = 0;
  const lines = String(diff || "").split(/\r?\n/);
  for (const line of lines) {
    if (line.startsWith("+++") || line.startsWith("---")) continue;
    if (line.startsWith("+")) added += 1;
    else if (line.startsWith("-")) removed += 1;
  }
  return { added, removed, lines: lines.length };
}
function isMarkdownSourcePath(path, language) {
  const lower = String(path || "").toLowerCase();
  return lower.endsWith(".md") || lower.endsWith(".markdown") || String(language || "").toLowerCase() === "markdown";
}
/* The viewer's title is one line on a phone. A path is cut at the start when it doesn't fit, since
   the file name at its end is what identifies it; anything else (a command line) at the end. */
function setViewerTitle(text, isPath) {
  const el = $("codePath");
  el.textContent = text;
  el.title = text;
  el.classList.toggle("path-title", !!isPath);
}
/* On a phone there is no hover for the title's tooltip, so a tap (or Enter/Space) on a cut title
   shows it in full. The state survives a view repainting its title (a running command's output does
   every second) and is reset when a view opens (setViewerOpen). */
function setViewerTitleExpanded(expanded) {
  const el = $("codePath");
  el.classList.toggle("expanded", expanded);
  el.setAttribute("aria-expanded", String(expanded));
}
$("codePath").addEventListener("click", () => setViewerTitleExpanded(!$("codePath").classList.contains("expanded")));
$("codePath").addEventListener("keydown", (e) => {
  if (e.key !== "Enter" && e.key !== " ") return;
  e.preventDefault();
  setViewerTitleExpanded(!$("codePath").classList.contains("expanded"));
});
function setCodeSourceToggle(visible, label) {
  const btn = $("codeSourceToggle");
  btn.hidden = !visible;
  btn.disabled = !visible;
  if (visible) {
    btn.textContent = label || "Source";
    // On a phone the button is an icon, so it carries which view it switches to.
    btn.dataset.icon = btn.textContent === "Rendered" ? "rendered" : "source";
  }
}
function codeOverlayRequestMatches(path, projectId, requestId) {
  return state.codePath === path &&
    state.projectId === projectId &&
    $("codeOverlay").dataset.requestId === requestId;
}
/* The overlay reads files as one thread in one project sees them, so it pins both when it opens.
   Reading the live values again later would let a navigation mid-flight — a notification click can
   move to a thread in another project without touching the overlay — download or re-render the file
   under an identity that never existed: this thread, that project. */
function overlayFileUrl(kind, path) {
  const data = $("codeOverlay").dataset;
  if (!data.projectId || !data.threadId) return "";
  return `/api/projects/${data.projectId}/threads/${data.threadId}/${kind}?path=${encodeURIComponent(path)}`;
}
async function openCodeOverlay(path, line) {
  // A thread as well as a project: the file is read as that thread sees it, and the route says so.
  if (!state.projectId || !state.threadId || !path) return;
  state.diffSelectionToken++;
  // Taking over the shared overlay also means dropping the output view's state: a command still
  // streaming would otherwise repaint its output over this file on the next delta. Do this before
  // initializing the source view, because releaseOutputOverlay clears the shared body and controls.
  releaseOutputOverlay();
  cancelOutputOverlayRefresh();
  const requestId = Math.random().toString(36).slice(2);
  $("codeOverlay").dataset.projectId = state.projectId;
  $("codeOverlay").dataset.threadId = state.threadId;
  state.codePath = path;
  state.codeLine = normalizeLine(line, null);
  state.codeOverlaySource = null;
  setViewerOpen(true);
  $("codeOverlay").dataset.requestId = requestId;
  // The raw path is kept for `state.codePath` (download/file API) but the title bar shows the
  // workspace-relative form, the same truncation the transcript diff row uses, so the leading
  // checkout/worktree prefix is not carried in the overlay header.
  const displayPath = displayPathForWorkspace(path);
  setViewerTitle(state.codeLine ? `${displayPath}#${state.codeLine}` : displayPath, true);
  $("codeMeta").textContent = "Loading…";
  $("codeView").innerHTML = `<div class="code-empty">Loading source…</div>`;
  $("codeDownload").disabled = false;
  setCodeSourceToggle(false);
  setCodeCopyDiff(false);
  state.diffOverlayText = null;

  const projectId = state.projectId;
  const threadId = state.threadId;
  try {
    const res = await api("GET", overlayFileUrl("highlight", path));
    if (!codeOverlayRequestMatches(path, projectId, requestId)) return;
    const bits = [];
    if (res.language) bits.push(res.language);
    if (res.file_size !== undefined) bits.push(formatBytes(res.file_size));
    if (res.total_lines) bits.push(`${res.total_lines.toLocaleString()} lines`);
    $("codeMeta").textContent = bits.join(" · ") || "Source file";
    if (res.is_binary) {
      $("codeView").innerHTML = `<div class="code-empty">Binary file. Download to inspect it.</div>`;
    } else if (!res.html) {
      $("codeView").innerHTML = `<div class="code-empty">Preview unavailable for this file size. Download to inspect it.</div>`;
    } else {
      renderCodeHtml(res, state.codeLine);
      if (isMarkdownSourcePath(path, res.language)) {
        await renderMarkdownCodeOverlay(path, res, projectId, threadId, requestId);
      }
    }
  } catch (e) {
    if (!codeOverlayRequestMatches(path, projectId, requestId)) return;
    $("codeMeta").textContent = "Could not load source";
    $("codeView").innerHTML = `<div class="code-empty">${escapeHtml(e.message || "Could not load file.")}</div>`;
    $("codeDownload").disabled = true;
    setCodeSourceToggle(false);
  }
}
async function renderMarkdownCodeOverlay(path, highlightRes, projectId, threadId, requestId) {
  const line = state.codeLine;
  try {
    const source = await api(
      "GET",
      `/api/projects/${projectId}/threads/${threadId}/raw?path=${encodeURIComponent(path)}`,
    );
    if (!codeOverlayRequestMatches(path, projectId, requestId)) return;
    const cacheKey = projectId + "\n" + threadId + "\n" + String(source || "");
    let html;
    if (state.markdownCache.has(cacheKey)) {
      html = state.markdownCache.get(cacheKey);
    } else {
      const rendered = await api("POST", `/api/projects/${projectId}/threads/${threadId}/render`, {
        text: source,
      });
      if (!rendered || typeof rendered.html !== "string") {
        throw new Error("Markdown renderer returned an invalid response");
      }
      html = rendered.html;
      state.markdownCache.set(cacheKey, html);
    }
    if (typeof html !== "string") throw new Error("Markdown renderer returned an invalid response");
    if (!codeOverlayRequestMatches(path, projectId, requestId)) return;
    state.codeOverlaySource = { path, line, requestId, highlightRes, markdownHtml:html, rendered:true };
    showMarkdownCodeOverlay();
  } catch (e) {
    console.warn("Giskard markdown file render failed; keeping highlighted source.", e);
    if (codeOverlayRequestMatches(path, projectId, requestId)) {
      showCodeOverlayWarning("Markdown preview unavailable; showing source.");
      setCodeSourceToggle(false);
    }
  }
}
function showCodeOverlayWarning(message) {
  const view = $("codeView");
  const existing = view.querySelector(".code-overlay-warning");
  if (existing) existing.remove();
  const banner = document.createElement("div");
  banner.className = "code-overlay-warning";
  banner.textContent = message;
  view.prepend(banner);
}
function showMarkdownCodeOverlay() {
  const source = state.codeOverlaySource;
  if (!source || !source.rendered) return;
  const view = $("codeView");
  view.innerHTML = `<div class="code-markdown md">${source.markdownHtml}</div>`;
  wirePathLinks(view);
  wireCodeCopy(view);
  setCodeSourceToggle(true, "Source");
}
function showSourceCodeOverlay() {
  const source = state.codeOverlaySource;
  if (!source) return;
  renderCodeHtml(source.highlightRes, source.line);
  setCodeSourceToggle(true, "Rendered");
}
/* Split a unified diff into rows the overlay can lay out.
 *
 * Each row carries the file line numbers it belongs to on either side: a hunk header resets both
 * counters, an added line advances only the new side, a removed line only the old, and context
 * advances both. File headers and the "\ No newline" marker belong to neither side and get no
 * number. Combined diffs (`@@@`, from a conflicted path) use two columns of markers rather than
 * one; leading `+`/`-` still classifies them correctly, which is enough to read them by. */
/* Beyond this many lines the diff stops being something anyone scrolls, and building three DOM
   nodes per line starts to block the tab — a regenerated lockfile can run to six figures. The rows
   are capped and the shortfall is stated; Copy still hands back the whole thing. */
const DIFF_MAX_ROWS = 20000;

function parseUnifiedDiff(diff) {
  const lines = String(diff || "").split(/\r?\n/);
  // `split` leaves an empty final element for the trailing newline every diff ends with.
  if (lines.length && lines[lines.length - 1] === "") lines.pop();
  const rows = [];
  let oldNo = 0;
  let newNo = 0;
  let inHunk = false;
  // How many marker columns each line carries. A plain diff has one; a combined diff — which is
  // what `git diff` gives for a conflicted path — has one per parent, so `@@@` means two.
  let markers = 1;
  for (const text of lines) {
    if (rows.length >= DIFF_MAX_ROWS) {
      rows.push({ kind:"meta", text:`… ${(lines.length - rows.length).toLocaleString()} more lines not shown. Use Copy for the whole patch.` });
      break;
    }
    // `@@ -old +new @@`, or `@@@ -p1 -p2 +result @@@` with one range per parent plus the result.
    const hunk = /^(@{2,}) (.+?) \1/.exec(text);
    if (hunk) {
      markers = hunk[1].length - 1;
      const ranges = hunk[2].split(" ");
      // With several parents there is no single "old" side to number, so only the result is
      // counted and the old gutter stays blank. A header without ranges is an edit whose place in
      // the file is unknown: NaN stays NaN as it is counted, so both gutters stay blank.
      oldNo = markers === 1 ? Number(/^-(\d+)/.exec(ranges[0])?.[1] ?? NaN) : 0;
      newNo = Number(/^\+(\d+)/.exec(ranges[ranges.length - 1])?.[1] ?? NaN);
      inHunk = true;
      rows.push({ kind:"hunk", text });
      continue;
    }
    if (text.startsWith("\\")) {
      // "\ No newline at end of file" belongs to the line above, not to either side.
      rows.push({ kind:"meta", text });
      continue;
    }
    if (!inHunk) {
      // Before the first hunk comes the file header, where `---` and `+++` are filenames rather
      // than changes. An agent can also hand over a diff with no `@@` at all, though: colour those
      // lines by their marker rather than greying out the whole thing, without inventing line
      // numbers we have no header to count from.
      if (text.startsWith("---") || text.startsWith("+++")) rows.push({ kind:"meta", text });
      else if (text.startsWith("+")) rows.push({ kind:"add", text });
      else if (text.startsWith("-")) rows.push({ kind:"del", text });
      else rows.push({ kind:"meta", text });
      continue;
    }
    // A combined diff marks a line against each parent, so the line is an addition if any column
    // says so — `+ SIDE` is a change brought in by one side, not context.
    const marks = text.slice(0, markers);
    if (marks.includes("+")) rows.push({ kind:"add", text, newNo: newNo++ });
    else if (marks.includes("-")) rows.push({ kind:"del", text, oldNo: markers === 1 ? oldNo++ : 0 });
    else {
      rows.push({ kind:"context", text, oldNo: markers === 1 ? oldNo++ : 0, newNo: newNo++ });
    }
  }
  return rows;
}

/* Lay the rows out the way the source view lays out a file: a column per gutter and a column of
   lines, so the gutters keep their own background and the line heights stay locked together. */
function renderDiffRows(rows) {
  const table = document.createElement("div");
  table.className = "code-table diff-table";

  const oldNos = document.createElement("div");
  oldNos.className = "code-line-nos diff-line-nos";
  const newNos = document.createElement("div");
  newNos.className = "code-line-nos diff-line-nos";
  const source = document.createElement("div");
  source.className = "diff-source";

  for (const row of rows) {
    const oldCell = document.createElement("div");
    oldCell.className = "code-line-no";
    if (row.oldNo) oldCell.textContent = String(row.oldNo);
    const newCell = document.createElement("div");
    newCell.className = "code-line-no";
    if (row.newNo) newCell.textContent = String(row.newNo);
    const line = document.createElement("div");
    line.className = `diff-line diff-${row.kind}`;
    // textContent, so a diff of HTML is shown rather than interpreted.
    line.textContent = row.text || " ";
    oldNos.append(oldCell);
    newNos.append(newCell);
    source.append(line);
  }

  // One wrapper for both gutters, so they stay pinned side by side when the diff scrolls sideways.
  const gutters = document.createElement("div");
  gutters.className = "diff-gutters";
  gutters.append(oldNos, newNos);
  table.append(gutters, source);
  return table;
}

/* The diff is rendered directly, like source: line numbers down the side and one row per line,
   rather than a markdown code block nested in the overlay. That also drops a server round trip —
   the colouring is by line kind, which is all the previous markdown rendering gave it. */
/* `title` names what the diff is of: a path (cut at the start on a phone, to keep the file name) or
   other text (`isPath:false`, cut at the end). Which diff it is (staged, at a commit) goes in the
   details line through `label`, so a cut title never loses it. */
function openDiffOverlay(path, diff, opts) {
  opts = opts || {};
  diff = String(diff || "");
  if (!state.projectId || !diff.trim()) return;
  state.diffSelectionToken++;
  state.codePath = null;
  state.codeLine = null;
  state.codeOverlaySource = null;
  releaseOutputOverlay();
  cancelOutputOverlayRefresh();
  state.diffOverlayText = diff;
  setViewerOpen(true);
  delete $("codeOverlay").dataset.requestId;
  setCodeSourceToggle(false);
  setCodeCopyDiff(true);
  // Truncate the workspace prefix from the title the same way the transcript diff row does, so
  // the overlay header does not carry the checkout/worktree path.
  const isPath = opts.isPath !== false;
  const titlePath = isPath ? displayPathForWorkspace(path) || "File change" : path;
  setViewerTitle(titlePath, isPath);
  const stats = diffStats(diff);
  $("codeMeta").textContent =
    `${opts.label || "Diff"} · +${stats.added} −${stats.removed} · ${stats.lines.toLocaleString()} lines`;
  $("codeDownload").disabled = true;
  $("codeView").replaceChildren(renderDiffRows(parseUnifiedDiff(diff)));
  $("codeView").scrollTop = 0;
  $("codeView").scrollLeft = 0;
}

function setCodeCopyDiff(visible) {
  const btn = $("codeCopyDiff");
  btn.hidden = !visible;
  btn.disabled = !visible;
  // Whether shown or hidden, the button starts from no copy result: a ✓/✕ icon from an earlier
  // copy must not outlive the view it was for.
  delete btn.dataset.result;
  if (!visible) btn.textContent = "Copy";
}
function closeCodeOverlay() {
  state.diffSelectionToken++;
  setViewerOpen(false);
  delete $("codeOverlay").dataset.requestId;
  delete $("codeOverlay").dataset.projectId;
  delete $("codeOverlay").dataset.threadId;
  state.codePath = null;
  state.codeLine = null;
  state.codeOverlaySource = null;
  releaseOutputOverlay();
  state.diffOverlayText = null;
  setCodeSourceToggle(false);
  setCodeCopyDiff(false);
  cancelOutputOverlayRefresh();
}
function releaseOutputOverlay() {
  if (state.outputOverlay && state.outputOverlay.controller) state.outputOverlay.controller.abort();
  if (state.outputOverlay && state.outputOverlay.linkController) state.outputOverlay.linkController.abort();
  state.outputOverlayRequestSeq++;
  state.outputOverlay = null;
  $("codeView").replaceChildren();
  $("codeView").scrollTop = 0;
  $("codeView").scrollLeft = 0;
  $("codeDownload").disabled = true;
  setCodeCopyDiff(false);
}

/* The rendered diff is a grid of separate cells, so selecting it by hand would drag the line
   numbers in with the text; the button hands back exactly what git produced. */
$("codeCopyDiff").onclick = async () => {
  const btn = $("codeCopyDiff");
  const ov = state.outputOverlay;
  const diffText = state.diffOverlayText;
  const model = ov && outputOverlayModel(ov.itemId, ov.kind);
  const outputText = model && model.blocks.length === 1 && model.blocks[0].label === "Output"
      ? model.blocks[0].text
      : model && model.blocks.length
        ? model.blocks.map((b) => `# ${b.label}\n${b.text}`).join("\n\n")
        : null;
  const copyText = outputText != null ? outputText : diffText;
  if (!copyText) return;
  const ok = await copyToClipboard(copyText);
  const stillCurrent = outputText != null
    ? state.outputOverlay === ov
    : state.outputOverlay == null && state.diffOverlayText === diffText;
  if (!stillCurrent) return;
  btn.textContent = ok ? "Copied" : "Copy failed";
  // On a phone the button is an icon and its word is hidden, so the result shows as the icon.
  btn.dataset.result = ok ? "ok" : "err";
  setTimeout(() => {
    const sameView = outputText != null
      ? state.outputOverlay === ov
      : state.outputOverlay == null && state.diffOverlayText === diffText;
    if (sameView && !btn.hidden) {
      btn.textContent = "Copy";
      delete btn.dataset.result;
    }
  }, 1500);
};

/* ---------- command / tool output overlay ----------
   Reuses the #codeOverlay viewer (same head/back/escape plumbing as the source and diff views) to
   show a command's or tool's full output in the thread column instead of an inline collapsible
   block. While the underlying command is still running, the view live-updates: every render path
   that refreshes the inline row also calls refreshOutputOverlay, so the viewer tracks the
   command's state and streaming output in place. */
// Stable core of the server's live_buffer truncation marker (see live_buffer.rs). When a client
// reconnects mid-command, the server can only replay a compacted head+tail snapshot with this
// marker spliced into the output; the full log is restored on completion. We detect the marker to
// show a clear "truncated" banner in the overlay rather than relying on the reader spotting it.
const LIVE_OUTPUT_TRUNCATED_MARKER = "command output truncated in the live reconnect snapshot";
function outputHasTruncationMarker(blocks) {
  return blocks.some((b) => String(b.text || "").includes(LIVE_OUTPUT_TRUNCATED_MARKER));
}
function makeOutputOverlayButton(itemId, kind) {
  const btn = document.createElement("button");
  btn.type = "button";
  btn.className = "output-overlay-btn";
  btn.textContent = "Open ⤢";
  btn.title = kind === "tool" ? "Open tool input/output in a full card" : "Open command output in a full card";
  btn.onclick = (e) => {
    e.stopPropagation();
    openOutputOverlay(itemId, kind);
  };
  return btn;
}
function commandLabelForId(id) {
  const cmd = state.runningCommands.get(id);
  if (cmd) return cmd.command || "";
  const ended = state.endedCommandsByItemId.get(id);
  if (ended && ended.command) return ended.command.command || "";
  const payload = state.commandPayloadsByItemId.get(id);
  return payload ? payload.command || "" : "";
}
function outputOverlayModel(itemId, kind) {
  const key = idKey(itemId);
  if (!key) return null;
  if (kind === "tool") {
    const payload = state.toolPayloadsByItemId.get(key);
    if (!payload) return null;
    const descriptor = toolOutputDescriptor(payload);
    const overlay = state.outputOverlay && state.outputOverlay.itemId === key ? state.outputOverlay : null;
    const blocks = toolIoBlocks(payload);
    if (descriptor && overlay && overlay.outputLoaded && overlay.outputVersion === descriptor.version) {
      blocks.push({ label:"Output", text:JSON.stringify(overlay.loadedJson, null, 2) });
    }
    const stateName = toolDisplayVisualState(payload);
    const running = stateName === "running";
    const stats = descriptor
      ? { chars:0, bytes:descriptorNumber(descriptor, "serialized_bytes", 0), lineCount:0 }
      : toolIoStats(blocks);
    return {
      kind,
      title: taskTitleText({ kind: "tool", server: payload.server || "", command: payload.name || "tool" }),
      phase: running ? "running" : "completed",
      running,
      stateLabel: running ? "Running" : (stateName === "succeeded" ? "Completed" : stateName === "failed" ? "Failed" : "Ended"),
      blocks,
      stats,
      hasOutput:!!descriptor || !!stats.chars,
      statsLabel:descriptor
        ? formatBytes(stats.bytes)
        : commandOutputStatsLabel(stats, running ? "running" : "completed"),
      linkify: false,
      truncated: outputHasTruncationMarker(blocks),
      available:!!descriptor,
      loading:!!(overlay && overlay.loading),
      errors:[overlay && overlay.error, payload.error].filter(Boolean),
      retryable:!!(overlay && overlay.error)
    };
  }
  const phase = commandOutputPhaseForId(key);
  const running = phase === "running";
  const cmd = state.runningCommands.get(key);
  const ended = state.endedCommandsByItemId.get(key);
  const payload = state.commandPayloadsByItemId.get(key);
  const descriptor = commandOutputDescriptor(payload && payload.output);
  const overlay = state.outputOverlay && state.outputOverlay.itemId === key ? state.outputOverlay : null;
  const lateLocalOutput = ended && ended.lateLocalOutput ? ended.command.output || "" : "";
  const loadedText = overlay && overlay.loadedPayload === payload ? overlay.loadedText : null;
  const output = running
    ? commandOutputForId(key)
    : (loadedText != null ? loadedText : lateLocalOutput);
  let stateLabel = running ? "Running" : "Completed";
  if (!running) {
    const status = (ended && ended.status) || (payload && payload.status) || (cmd && cmd.status) || "";
    const stateName = commandVisualStateFromStatus(status);
    stateLabel = stateName === "succeeded" ? "Completed" : stateName === "failed" ? "Failed" :
      stateName === "terminated" ? "Stopped" : "Completed";
  }
  const blocks = output ? [{ label: "Output", text: output }] : [];
  const stats = descriptor ? commandDescriptorStats(descriptor) : commandOutputStats(output);
  return {
    kind: "command",
    title: "$ " + (commandLabelForId(key) || "(command)"),
    phase,
    running,
    stateLabel,
    blocks,
    stats,
    hasOutput:!!stats.chars,
    statsLabel:commandOutputStatsLabel(stats, phase),
    linkify: true,
    truncated:!!(descriptor && descriptor.durable_truncated) || outputHasTruncationMarker(blocks),
    available:!!(descriptor && descriptor.output_available),
    loading:!!(overlay && overlay.loading),
    errors:[overlay && overlay.error].filter(Boolean),
    retryable:!!(overlay && overlay.error)
  };
}
function commandOutputIdentity(itemId) {
  const key = idKey(itemId);
  const split = key.indexOf(":");
  return split > 0 ? { turnId:key.slice(0, split), itemId:key.slice(split + 1) } : null;
}
function commandOutputUrl(projectId, threadId, turnId, itemId) {
  return `/api/projects/${encodeURIComponent(projectId)}/threads/${encodeURIComponent(threadId)}/turns/${encodeURIComponent(turnId)}/items/${encodeURIComponent(itemId)}/command-output`;
}
/* The output version a response carries in its ETag. The server sends a strong tag, but a proxy that
   compresses the body — Cloudflare, nginx with gzip — downgrades it to weak (`W/"…"`) without
   touching the value. Compare and send back the value alone, or every load through such a proxy
   reads as an output that changed while it was loading. */
function responseOutputVersion(response) {
  return (response.headers.get("etag") || "").replace(/^W\//, "");
}
function toolOutputUrl(projectId, threadId, turnId, itemId) {
  return `/api/projects/${encodeURIComponent(projectId)}/threads/${encodeURIComponent(threadId)}/turns/${encodeURIComponent(turnId)}/items/${encodeURIComponent(itemId)}/tool-output`;
}
function turnItemUrl(projectId, threadId, turnId, itemId) {
  return `/api/projects/${encodeURIComponent(projectId)}/threads/${encodeURIComponent(threadId)}/turns/${encodeURIComponent(turnId)}/items/${encodeURIComponent(itemId)}`;
}
async function fetchReasoningNote(msg) {
  if (msg._reasoningFetch) return msg._reasoningFetch;
  const turnId = msg.dataset.turn || "";
  const itemId = identityTokens(msg.dataset.item)[0] || "";
  const projectId = state.projectId;
  const threadId = state.threadId;
  const generation = state.activeViewGeneration;
  if (!turnId || !itemId || !projectId || !threadId) return false;
  const request = (async () => {
    try {
      const response = await fetch(turnItemUrl(projectId, threadId, turnId, itemId));
      if (!response.ok) throw new Error(await response.text() || `HTTP ${response.status}`);
      if ((response.headers.get("content-type") || "") !== "application/json") {
        throw new Error("Reasoning item response had an invalid Content-Type.");
      }
      const body = await response.json();
      if (body.state !== "completed" || !body.item || !body.item.payload ||
          body.item.payload.kind !== "reasoning") {
        throw new Error("Reasoning item response had an invalid body.");
      }
      if (!msg.isConnected || state.activeViewGeneration !== generation ||
          state.projectId !== projectId || state.threadId !== threadId ||
          msg.dataset.turn !== turnId || identityTokens(msg.dataset.item)[0] !== itemId) return false;
      const full = body.item.payload.text || "";
      const noteBody = msg.querySelector(":scope > .body");
      if (!noteBody) return false;
      msg.dataset.copyText = full;
      delete msg.dataset.reasoningTruncated;
      renderMarkdown(noteBody, full);
      applyReasoningRow(msg, full);
      return true;
    } catch (e) {
      notice("Could not load reasoning note: " + apiFailureMessage(e), "error");
      return false;
    } finally {
      delete msg._reasoningFetch;
    }
  })();
  msg._reasoningFetch = request;
  return request;
}
function commandOutputLinksUrl(projectId, threadId, turnId, itemId) {
  return commandOutputUrl(projectId, threadId, turnId, itemId) + "-links";
}
async function loadCommandOutputOverlay(overlay) {
  const identity = commandOutputIdentity(overlay.itemId);
  const projectId = state.projectId;
  const threadId = state.threadId;
  const generation = state.activeViewGeneration;
  if (!identity || !projectId || !threadId || overlay.kind !== "command") return;
  if (overlay.controller) overlay.controller.abort();
  const requestId = ++state.outputOverlayRequestSeq;
  const controller = typeof AbortController === "function" ? new AbortController() : null;
  overlay.controller = controller;
  overlay.loading = true;
  overlay.error = "";
  overlay.loadedText = null;
  overlay.loadedPayload = null;
  const payload = state.commandPayloadsByItemId.get(overlay.itemId);
  overlay.loadingPayload = payload;
  renderOutputOverlay();
  try {
    const response = await fetch(commandOutputUrl(projectId, threadId, identity.turnId, identity.itemId), {
      signal:controller ? controller.signal : undefined
    });
    if (!response.ok) throw new Error(await response.text() || `HTTP ${response.status}`);
    if ((response.headers.get("content-type") || "") !== "text/plain; charset=utf-8") {
      throw new Error("Command output response had an invalid Content-Type.");
    }
    const text = await response.text();
    if (state.outputOverlay !== overlay || requestId !== state.outputOverlayRequestSeq ||
        state.activeViewGeneration !== generation || state.projectId !== projectId ||
        state.threadId !== threadId || overlay.itemId !== scopedItemKey(identity.turnId, identity.itemId) ||
        !$("codeOverlay").classList.contains("open") ||
        state.commandPayloadsByItemId.get(overlay.itemId) !== payload) return;
    overlay.loadedText = text;
    overlay.loadedPayload = payload;
    overlay.outputVersion = responseOutputVersion(response);
    overlay.loading = false;
    overlay.loadingPayload = null;
    overlay.controller = null;
    setCodeCopyDiff(true);
    $("codeCopyDiff").textContent = "Copy";
    renderOutputOverlay();
  } catch (e) {
    if (controller && controller.signal.aborted) return;
    if (state.outputOverlay !== overlay || requestId !== state.outputOverlayRequestSeq ||
        state.activeViewGeneration !== generation || state.projectId !== projectId || state.threadId !== threadId ||
        state.commandPayloadsByItemId.get(overlay.itemId) !== payload) return;
    overlay.loading = false;
    overlay.loadingPayload = null;
    overlay.controller = null;
    overlay.error = apiFailureMessage(e) || "Could not load command output.";
    renderOutputOverlay();
  }
}
async function loadToolOutputOverlay(overlay) {
  const identity = commandOutputIdentity(overlay.itemId);
  const projectId = state.projectId;
  const threadId = state.threadId;
  const generation = state.activeViewGeneration;
  if (!identity || !projectId || !threadId || overlay.kind !== "tool") return;
  if (overlay.controller) overlay.controller.abort();
  const requestId = ++state.outputOverlayRequestSeq;
  const controller = typeof AbortController === "function" ? new AbortController() : null;
  overlay.controller = controller;
  overlay.loading = true;
  overlay.error = "";
  overlay.outputLoaded = false;
  overlay.loadedJson = null;
  renderOutputOverlay();
  try {
    // One replacement can race a fetch. Retry once against the currently selected descriptor;
    // repeated churn becomes a visible retryable error instead of an unbounded request loop.
    for (let attempt = 0; attempt < 2; attempt++) {
      const payload = state.toolPayloadsByItemId.get(overlay.itemId);
      const descriptor = toolOutputDescriptor(payload);
      if (!descriptor) throw new Error("Tool output is no longer available.");
      overlay.loadingVersion = descriptor.version;
      const response = await fetch(toolOutputUrl(projectId, threadId, identity.turnId, identity.itemId), {
        signal:controller ? controller.signal : undefined
      });
      if (!response.ok) throw new Error(await response.text() || `HTTP ${response.status}`);
      if ((response.headers.get("content-type") || "") !== "application/json") {
        throw new Error("Tool output response had an invalid Content-Type.");
      }
      const value = await response.json();
      const responseVersion = responseOutputVersion(response);
      const currentDescriptor = toolOutputDescriptor(state.toolPayloadsByItemId.get(overlay.itemId));
      const selected = state.outputOverlay === overlay && requestId === state.outputOverlayRequestSeq &&
        state.activeViewGeneration === generation && state.projectId === projectId && state.threadId === threadId &&
        overlay.itemId === scopedItemKey(identity.turnId, identity.itemId) && $("codeOverlay").classList.contains("open");
      if (!selected) return;
      if (currentDescriptor && responseVersion === currentDescriptor.version) {
        overlay.loadedJson = value;
        overlay.outputLoaded = true;
        overlay.outputVersion = responseVersion;
        overlay.loading = false;
        overlay.loadingVersion = "";
        overlay.controller = null;
        setCodeCopyDiff(true);
        $("codeCopyDiff").textContent = "Copy";
        renderOutputOverlay();
        return;
      }
      if (attempt === 1) throw new Error("Tool output changed while it was loading.");
    }
  } catch (e) {
    if (controller && controller.signal.aborted) return;
    const currentDescriptor = toolOutputDescriptor(state.toolPayloadsByItemId.get(overlay.itemId));
    if (state.outputOverlay !== overlay || requestId !== state.outputOverlayRequestSeq ||
        state.activeViewGeneration !== generation || state.projectId !== projectId || state.threadId !== threadId ||
        !currentDescriptor || currentDescriptor.version !== overlay.loadingVersion) return;
    overlay.loading = false;
    overlay.loadingVersion = "";
    overlay.controller = null;
    overlay.error = apiFailureMessage(e) || "Could not load tool output.";
    renderOutputOverlay();
  }
}
function openOutputOverlay(itemId, kind) {
  const key = idKey(itemId);
  if (!key) return;
  // Take over the shared overlay from any source/diff view: null codePath + no requestId means the
  // async highlight/diff callbacks bail instead of overwriting our content.
  state.codePath = null;
  state.codeLine = null;
  state.codeOverlaySource = null;
  delete $("codeOverlay").dataset.requestId;
  releaseOutputOverlay();
  state.outputOverlay = {
    itemId:key, kind, loadedText:null, loadedPayload:null, loadingPayload:null, loadedJson:null, outputLoaded:false, loading:false, error:"", controller:null,
    loadingVersion:"",
    outputVersion:"", links:null, linksVersion:"", linkResolvedVersion:"", linkController:null
  };
  cancelOutputOverlayRefresh();
  setViewerOpen(true);
  $("codeDownload").disabled = false;
  setCodeSourceToggle(false);
  setCodeCopyDiff(false);
  state.diffOverlayText = null;
  // Clear any leftover source/diff content so the first render's scroll-pin check starts from an
  // empty view (and a running command opens scrolled to its streaming tail).
  $("codeView").replaceChildren();
  renderOutputOverlay();
  const model = outputOverlayModel(key, kind);
  if (kind === "command" && model && !model.running && model.available) {
    loadCommandOutputOverlay(state.outputOverlay);
  } else if (kind === "tool" && model && !model.running && model.available) {
    loadToolOutputOverlay(state.outputOverlay);
  } else if (kind === "command" && model && !model.running && model.blocks.length) {
    setCodeCopyDiff(true);
    $("codeCopyDiff").textContent = "Copy";
  }
}
function renderOutputOverlay() {
  const ov = state.outputOverlay;
  if (!ov) return;
  const model = outputOverlayModel(ov.itemId, ov.kind);
  if (!model) {
    setViewerTitle(ov.kind === "tool" ? "Tool" : "Command", false);
    $("codeMeta").textContent = "No data available.";
    $("codeView").innerHTML = `<div class="code-empty">No output to show.</div>`;
    $("codeDownload").disabled = true;
    return;
  }
  setViewerTitle(model.title, false);
  const statLabel = model.statsLabel;
  const spinner = model.running ? "⟳ " : "";
  const truncSuffix = model.truncated ? " · retained output truncated" : "";
  $("codeMeta").textContent = model.hasOutput
    ? `${spinner}${model.stateLabel} · ${statLabel}${truncSuffix}`
    : `${spinner}${model.stateLabel} · ${model.running ? "no output yet" : "no output"}`;
  $("codeDownload").disabled = model.loading || !model.blocks.length;

  const view = $("codeView");
  // Preserve the reader's scroll unless they're pinned to the bottom, in which case follow the
  // streaming tail like a terminal.
  const pinned = view.scrollHeight - view.scrollTop - view.clientHeight < 32;
  const prevScroll = view.scrollTop;

  const wrap = document.createElement("div");
  wrap.className = "output-overlay";
  if (model.loading) {
    const loading = document.createElement("div");
    loading.className = "code-empty";
    loading.textContent = ov.kind === "tool" ? "Loading tool output…" : "Loading command output…";
    wrap.append(loading);
  } else if (model.truncated) {
    const banner = document.createElement("div");
    banner.className = "output-overlay-banner";
    banner.textContent = model.running
      ? "⚠ Truncated reconnect snapshot — the middle of the output was dropped when this session reconnected. The full log will appear when the command finishes."
      : "⚠ Retained output is truncated — the middle exceeded this project's retention limit.";
    wrap.append(banner);
  }
  if (!model.loading && !model.blocks.length && !model.errors.length) {
    const empty = document.createElement("div");
    empty.className = "code-empty";
    empty.textContent = model.running ? "Waiting for output…" : "No output.";
    wrap.append(empty);
  } else {
    for (const block of model.blocks) {
      const section = document.createElement("div");
      section.className = "output-overlay-block";
      if (model.blocks.length > 1 || block.label !== "Output") {
        const heading = document.createElement("div");
        heading.className = "meta output-overlay-heading";
        heading.textContent = block.label;
        section.append(heading);
      }
      const pre = document.createElement("pre");
      pre.className = "out";
      // Linkify only for completed commands: while streaming, re-linkifying on every delta would
      // hammer the link-resolution endpoint, so we show plain text until the command settles.
      if (model.linkify && !model.running && ov.kind === "command") {
        renderCommandOutputLinkedText(pre, block.text, ov);
      }
      else pre.textContent = block.text;
      section.append(pre);
      wrap.append(section);
    }
  }
  for (const message of model.errors) {
    const err = document.createElement("div");
    err.className = "meta output-overlay-error";
    err.textContent = "error: " + message;
    wrap.append(err);
  }
  if (model.retryable && model.available) {
    const retry = document.createElement("button");
    retry.type = "button";
    retry.className = "output-overlay-btn";
    retry.textContent = "Retry";
    retry.onclick = () => model.kind === "tool" ? loadToolOutputOverlay(ov) : loadCommandOutputOverlay(ov);
    wrap.append(retry);
  }
  view.replaceChildren(wrap);
  // Follow the tail when pinned; otherwise hold the reader's place so a delta doesn't yank them to
  // the top. New output is appended at the end, so the earlier lines keep their offset.
  view.scrollTop = pinned ? view.scrollHeight : prevScroll;
}
async function renderCommandOutputLinkedText(el, text, overlay) {
  text = String(text || "");
  el.textContent = text;
  const version = overlay.outputVersion;
  const identity = commandOutputIdentity(overlay.itemId);
  const projectId = state.projectId;
  const threadId = state.threadId;
  const generation = state.activeViewGeneration;
  if (!text.trim() || !version || !identity || !projectId || !threadId) return;
  if (overlay.linksVersion === version && Array.isArray(overlay.links)) {
    applyLinkedText(el, text, overlay.links);
    return;
  }
  if (overlay.linkResolvedVersion === version || overlay.linkController) return;

  const controller = typeof AbortController === "function" ? new AbortController() : null;
  overlay.linkController = controller;
  try {
    const response = await fetch(
      commandOutputLinksUrl(projectId, threadId, identity.turnId, identity.itemId),
      {
        headers:{ "If-Output-Match":version },
        signal:controller ? controller.signal : undefined
      }
    );
    if (response.status === 412) {
      overlay.linkResolvedVersion = version;
      overlay.linkController = null;
      return;
    }
    if (!response.ok) throw new Error(await response.text() || `HTTP ${response.status}`);
    const result = await response.json();
    if (state.outputOverlay !== overlay || state.activeViewGeneration !== generation ||
        state.projectId !== projectId || state.threadId !== threadId ||
        overlay.outputVersion !== version || !$('codeOverlay').classList.contains('open')) return;
    overlay.links = Array.isArray(result.links) ? result.links : [];
    overlay.linksVersion = version;
    overlay.linkResolvedVersion = version;
    overlay.linkController = null;
    renderOutputOverlay();
  } catch (e) {
    if (controller && controller.signal.aborted) return;
    if (state.outputOverlay !== overlay || overlay.outputVersion !== version) return;
    overlay.linkController = null;
    overlay.linkResolvedVersion = version;
    console.warn("Giskard command-output linkification failed; keeping plain text fallback.", e);
  }
}
let outputOverlayRaf = 0;
function cancelOutputOverlayRefresh() {
  if (!outputOverlayRaf) return;
  (window.cancelAnimationFrame || clearTimeout)(outputOverlayRaf);
  outputOverlayRaf = 0;
}
function refreshOutputOverlay(itemId) {
  const ov = state.outputOverlay;
  if (!ov) return;
  if (idKey(itemId) !== ov.itemId) return;
  if (!$("codeOverlay").classList.contains("open")) return;
  // Coalesce bursts of streaming deltas into at most one repaint per frame: rebuilding the whole
  // <pre> from the full retained output on every chunk would be O(n²) over a chatty command.
  if (outputOverlayRaf) return;
  const schedule = window.requestAnimationFrame || ((cb) => setTimeout(cb, 16));
  outputOverlayRaf = schedule(() => {
    outputOverlayRaf = 0;
    if (!state.outputOverlay || !$("codeOverlay").classList.contains("open")) return;
    const current = state.outputOverlay;
    const payload = current.kind === "tool"
      ? state.toolPayloadsByItemId.get(current.itemId)
      : state.commandPayloadsByItemId.get(current.itemId);
    const descriptor = current.kind === "tool"
      ? toolOutputDescriptor(payload)
      : commandOutputDescriptor(payload && payload.output);
    const stale = current.kind === "tool"
      ? (current.outputLoaded && (!descriptor || current.outputVersion !== descriptor.version)) ||
        (current.loading && (!descriptor || current.loadingVersion !== descriptor.version))
      : (current.loadedText != null && current.loadedPayload !== payload) ||
        (current.loading && current.loadingPayload !== payload);
    if (stale) {
      if (current.controller) current.controller.abort();
      if (current.linkController) current.linkController.abort();
      current.controller = null;
      current.linkController = null;
      current.loadedText = null;
      current.loadedPayload = null;
      current.loadedJson = null;
      current.outputLoaded = false;
      current.loading = false;
      current.loadingPayload = null;
      current.loadingVersion = "";
      current.outputVersion = "";
      current.links = null;
      current.linksVersion = "";
      current.linkResolvedVersion = "";
      current.error = "";
      if (current.kind === "command") setCodeCopyDiff(false);
    }
    renderOutputOverlay();
    const model = outputOverlayModel(current.itemId, current.kind);
    if (current.kind === "command" && model && !model.running && model.available &&
        current.loadedText == null && !current.loading && !current.error) {
      loadCommandOutputOverlay(current);
    } else if (current.kind === "tool" && model && !model.running && model.available &&
        !current.outputLoaded && !current.loading && !current.error) {
      loadToolOutputOverlay(current);
    }
  });
}
function renderCodeHtml(res, targetLine) {
  const totalLines = Number(res.total_lines) || 0;
  const line = normalizeLine(targetLine, totalLines);
  const table = document.createElement("div");
  table.className = "code-table";

  const gutter = document.createElement("div");
  gutter.className = "code-line-nos";
  for (let i = 1; i <= totalLines; i++) {
    const row = document.createElement("div");
    row.className = "code-line-no" + (line === i ? " focused" : "");
    row.dataset.line = String(i);
    row.textContent = String(i);
    gutter.append(row);
  }

  const source = document.createElement("div");
  source.className = "code-source";
  source.innerHTML = res.html;

  table.append(gutter, source);
  $("codeView").replaceChildren(table);
  // A new file (or the Source toggle) starts at the left edge rather than keeping the sideways
  // scroll of whatever was shown before, which would open it with only the pinned gutter in view.
  $("codeView").scrollLeft = 0;
  if (line) requestAnimationFrame(() => requestAnimationFrame(() => scrollToCodeLine(line)));
}
function scrollToCodeLine(line) {
  const view = $("codeView");
  const row = view.querySelector(`.code-line-no[data-line="${line}"]`);
  if (!row) return;
  const rowRect = row.getBoundingClientRect();
  const viewRect = view.getBoundingClientRect();
  const target = view.scrollTop + (rowRect.top - viewRect.top) - (view.clientHeight / 2) + (rowRect.height / 2);
  const max = Math.max(0, view.scrollHeight - view.clientHeight);
  view.scrollTop = Math.max(0, Math.min(max, target));
}
function normalizeLine(value, max) {
  const n = Number(value);
  if (!Number.isFinite(n) || n < 1) return null;
  const line = Math.trunc(n);
  return max && max > 0 ? Math.min(line, max) : line;
}
function formatBytes(value) {
  const n = Number(value) || 0;
  if (n >= 1024 * 1024) return (n / (1024 * 1024)).toFixed(1) + " MiB";
  if (n >= 1024) return (n / 1024).toFixed(1) + " KiB";
  return n.toLocaleString() + " B";
}
$("codeClose").onclick = closeCodeOverlay;
$("codeSourceToggle").onclick = () => {
  const source = state.codeOverlaySource;
  if (!source) return;
  source.rendered = !source.rendered;
  if (source.rendered) showMarkdownCodeOverlay();
  else showSourceCodeOverlay();
};
$("codeDownload").onclick = () => {
  if (state.outputOverlay) { downloadOutputOverlay(); return; }
  const raw = state.codePath ? overlayFileUrl("raw", state.codePath) : "";
  if (raw) window.location.href = raw;
};
function downloadOutputOverlay() {
  const ov = state.outputOverlay;
  if (!ov) return;
  const model = outputOverlayModel(ov.itemId, ov.kind);
  if (!model || !model.blocks.length) return;
  const text = model.blocks.length === 1 && model.blocks[0].label === "Output"
    ? model.blocks[0].text
    : model.blocks.map((b) => `# ${b.label}\n${b.text}`).join("\n\n");
  const blob = new Blob([text], { type: "text/plain;charset=utf-8" });
  const url = URL.createObjectURL(blob);
  const a = document.createElement("a");
  a.href = url;
  a.download = ov.kind === "tool" ? "tool-output.txt" : "command-output.txt";
  document.body.append(a);
  a.click();
  a.remove();
  setTimeout(() => URL.revokeObjectURL(url), 0);
}

/* ---------- composer + controls ---------- */
function sendInput() {
  const ta = $("input");
  const text = ta.value.trim();
  if (state.activeTurn) {
    steerInput(text);
    return;
  }
  const attachments = state.pendingAttachments.slice();
  if (pendingAttachmentOperationCount() > 0) {
    notice("Wait for attached files to finish loading.", "warning");
    return;
  }
  // Nothing to send. The Send button is disabled in this state, so this only catches Enter, where
  // doing nothing is the right answer — an empty composer is not an error to report.
  if (!text && attachments.length === 0) return;
  // No thread surface at all. The composer is hidden until a thread or draft is open, so this is
  // unreachable in practice; it stays as a guard rather than a case worth explaining to the user.
  // The Send control carries the same condition, so reaching it by clicking is not possible either
  // — no title is set for it, since a hidden button's tooltip is not something a user can read.
  if (!state.threadId && !isDraftThread()) return;
  if (state.updateRequired || state.uiVersionCheckPending) return;
  if (isDraftThread()) {
    startDraftThread(text, attachments);
    return;
  }
  if (!wsCanSend()) {
    notice(`Message not sent: WebSocket is ${state.wsStatus}.`, "warning");
    reconnectIfNeeded("send requested while disconnected");
    return;
  }
  const draftKey = composerDraftKey();
  // The viewer covers the transcript; sending is asking for a reply, so go back to where it (or a
  // failure to send) appears.
  closeCodeOverlay();
  const body = bubble("user pending","you");
  body.textContent = pendingUserDisplayText(text, attachments);
  const msgEl = body.parentElement;
  markAttachmentUserInput(msgEl, attachments);
  const requestId = nextRequestId();
  if (!send({ type:"send_input", thread_id: state.threadId, request_id: requestId, text, attachments })) {
    msgEl.classList.remove("pending");
    msgEl.classList.add("failed");
    notice(`Message not sent: WebSocket is ${state.wsStatus}.`, "error");
    return;
  }
  setTurnActive(true);
  registerPendingInput(requestId, "prompt", msgEl, null);
  clearComposerDraft(draftKey);
  clearPendingAttachments();
}

function steerInput(text) {
  if (!text || !state.threadId || isDraftThread()) return;
  if (!state.turnSteering) {
    notice("This agent does not support input during an active turn.", "warning");
    return;
  }
  if (!state.currentRenderTurnId) {
    notice("Wait for the running turn to be acknowledged before sending more input.", "warning");
    return;
  }
  if (pendingSteerInput()) {
    notice("Wait for the current steering input to be accepted.", "warning");
    return;
  }
  if (!wsCanSend()) {
    notice(`Steering input not sent: WebSocket is ${state.wsStatus}.`, "warning");
    reconnectIfNeeded("steering requested while disconnected");
    return;
  }
  const turnId = String(state.currentRenderTurnId);
  const draftKey = composerDraftKey();
  closeCodeOverlay();
  const body = bubble("user pending", "you");
  body.textContent = text;
  const element = body.parentElement;
  dockSteerRow(element);
  const requestId = nextRequestId();
  state.sentSteerTokens.add(requestId);
  if (!send({ type:"steer_input", thread_id:state.threadId, request_id:requestId, turn_id:turnId, text })) {
    undockSteerRow({ element, turnId });
    element.classList.remove("pending");
    element.classList.add("failed");
    notice(`Steering input not sent: WebSocket is ${state.wsStatus}.`, "error");
    return;
  }
  registerPendingInput(requestId, "steer", element, turnId);
  clearComposerDraft(draftKey);
  updateComposerControls();
}
$("sendBtn").onclick = sendInput;
$("input").addEventListener("keydown", (e) => {
  if (e.key !== "Enter") return;
  // On a touch/mobile keyboard the newline key fires a plain Enter (no Shift reachable), so plain
  // Enter must insert a newline rather than send — otherwise the user can never type a newline.
  // Send with the Send button, or with Ctrl/Cmd+Enter (works for an external keyboard on a tablet).
  // On desktop, plain Enter sends and Shift+Enter inserts a newline.
  const isModifierSend = e.ctrlKey || e.metaKey;
  if (COMPOSER_IS_TOUCH) {
    if (isModifierSend) { e.preventDefault(); sendInput(); }
    return;
  }
  if (!e.shiftKey || isModifierSend) { e.preventDefault(); sendInput(); }
});
$("input").addEventListener("input", () => {
  saveComposerDraft();
  autosizeComposer();         // fires for typing, paste, cut, drop, undo and IME commits alike
  updateComposerControls();   // the Send button tracks whether there is anything to send
});
// Where visualViewport exists, syncAppHeight's own handler re-clamps the composer when the visible
// area changes. Without it the shell falls back to the 100vh/100dvh CSS and nothing else notices a
// resize, so the window event is the signal there.
if (!window.visualViewport) window.addEventListener("resize", autosizeComposer);
$("gitStrategySel").onchange = (e) => {
  setDraftGitStrategy(e.target.value);
  saveComposerDraft();
};
$("attachBtn").onclick = () => $("attachmentInput").click();
$("attachmentInput").addEventListener("change", attachSelectedFiles);
initComposerFileTransfers();

// Whether the draft this send was issued for is no longer the one on screen: the user has since
// opened another draft (same project or not), switched to a persisted thread, or changed projects.
// The continuation must then touch nothing, or it acts on someone else's composer.
function staleDraftContinuation(draft, draftKey, pid) {
  return state.draftThread !== draft ||
    composerDraftKey() !== draftKey ||
    !isDraftThread() ||
    state.projectId !== pid;
}

async function startDraftThread(text, attachments) {
  const pid = state.projectId;
  if (!pid || !isDraftThread()) return;
  const draft = state.draftThread;

  // The Send button is disabled while this is true, but Enter reaches here directly, so the refusal
  // lives here too. Nothing is drawn yet, so there is no optimistic row to unwind.
  if (draftModelUnresolved()) {
    notice(draftModelUnavailableReason(), "error");
    return;
  }

  state.uiVersionCheckPending = true;
  renderPendingAttachments();
  try {
    const { appStatus, sequence } = await fetchAppStatus();
    if (state.updateRequired || !passesUiVersionGate(appStatus)) return;
    applyAppStatus(appStatus, sequence);
  } catch (e) {
    notice("Could not verify the Giskard UI version: " + e.message, "error");
    return;
  } finally {
    state.uiVersionCheckPending = false;
    renderPendingAttachments();
  }

  if (state.updateRequired || state.draftThread !== draft ||
      state.projectId !== pid || !isDraftThread()) return;

  text = $("input").value.trim();
  attachments = state.pendingAttachments.slice();
  if (!text && attachments.length === 0) return;

  const draftKey = composerDraftKey();
  // The draft object itself, not just its key: two successive drafts in the same project share
  // `draft:<pid>`, so the key cannot tell them apart. Without this a slow `threads/start` for the
  // first draft would come back after the user opened a second one and clear its composer, open
  // over it, or mark its rows failed — losing whatever they had typed in the meantime.
  $("transcript").innerHTML = "";   // drop the draft placeholder before the first real row
  // The viewer covers the transcript; sending is asking for a reply, so go back to where it (or a
  // failure to send) appears.
  closeCodeOverlay();
  const body = bubble("user pending","you");
  body.textContent = pendingUserDisplayText(text, attachments);
  const msgEl = body.parentElement;
  markAttachmentUserInput(msgEl, attachments);
  // Started over HTTP: the token is never sent, only used to fail this row. On success
  // `openThread` clears it with the row, and the first turn's prompt is drawn by whatever arrives
  // for it (spec IN5); nothing is pending for it on the new thread.
  const pendingToken = nextRequestId();
  registerPendingInput(pendingToken, "prompt", msgEl, null);
  setTurnActive(true);

  try {
    const res = await api("POST", `/api/projects/${pid}/threads/start`, {
      text,
      attachments,
      model_ref: state.currentModel,
      mode: state.mode || "build",
      permission_preset: state.permissionPreset || "ask_first",
      // Gated on the workspace still being a repository, not just on the flag. The toggle renders
      // unchecked once it isn't one, so sending `true` here would ask for isolation the user can no
      // longer see they requested — and the start would fail rather than the box simply being off.
      git_strategy: isDraftWorkspaceRepo() ? state.draftGitStrategy : GIT_STRATEGY_SHARED,
      // Named only when the picker offered a choice of harness; otherwise the project's default
      // applies, and the request is the one a single-declaration server has always received.
      ...(draftHarnessChoice(draft) ? { harness: draft.harness } : {})
    });
    const tid = res && res.thread_id;
    if (!tid) throw new Error("new thread response did not include thread_id");
    if (staleDraftContinuation(draft, draftKey, pid)) {
      // The thread exists, but leaving the draft saved it again, message and settings included.
      // Left there, reopening the draft would offer to send the same message a second time. Text
      // typed since — into a newer draft of the same project — is a different message, and stays.
      const left = readComposerDraft(draftKey);
      if (left && left.text.trim() === text) clearComposerDraft(draftKey);
      await loadThreads(pid);
      return;
    }
    state.firstTurnStartingThreadId = String(tid);
    state.turnSteering = !!res.turn_steering;
    state.threadHarness = res.harness || null;
    clearComposerDraft(draftKey);
    clearPendingAttachments();
    state.draftThread = null;
    await loadThreads(pid);
    await openThread(pid, tid, res.title || "New thread", { firstTurnStarting:true });
    state.firstTurnStartingThreadId = String(tid);
    setTurnActive(true);
    if (res.warning) notice(res.warning.message || "warning", res.warning.severity || "warning");
  } catch (e) {
    if (staleDraftContinuation(draft, draftKey, pid)) return;
    state.pendingInputs.delete(pendingToken);
    msgEl.classList.remove("pending");
    msgEl.classList.add("failed");
    setTurnActive(false);
    notice("Message not sent: " + e.message, "error");
  }
}

async function attachSelectedFiles() {
  const input = $("attachmentInput");
  const files = Array.from(input.files || []);
  input.value = "";
  await attachFiles(files);
}

function attachFiles(files) {
  const batch = Array.from(files || []);
  if (!batch.length) return Promise.resolve();
  if (!composerCanAcceptAttachments()) return Promise.resolve();
  const generation = state.attachmentGeneration;
  const draftKey = composerDraftKey();
  state.pendingAttachmentOperations.set(
    generation,
    (state.pendingAttachmentOperations.get(generation) || 0) + 1
  );
  updateComposerControls();
  renderPendingAttachments();
  const operation = attachmentIngestQueue.then(() =>
    ingestAttachmentBatch(batch, generation, draftKey));
  attachmentIngestQueue = operation.catch(() => {});
  return operation.finally(() => {
    const remaining = Math.max(0,
      (state.pendingAttachmentOperations.get(generation) || 0) - 1);
    if (remaining > 0) state.pendingAttachmentOperations.set(generation, remaining);
    else state.pendingAttachmentOperations.delete(generation);
    updateComposerControls();
    renderPendingAttachments();
  });
}

function pendingAttachmentOperationCount() {
  return state.pendingAttachmentOperations.get(state.attachmentGeneration) || 0;
}

async function ingestAttachmentBatch(files, generation, draftKey) {
  if (!attachmentOperationIsCurrent(generation, draftKey)) return;
  const eligible = files.filter((file) => {
    const name = file.name || "attachment";
    if (new TextEncoder().encode(name).length > MAX_ATTACHMENT_NAME_BYTES || /[\u0000-\u001f\u007f-\u009f]/.test(name)) {
      notice(`${name} has an invalid or overlong file name.`, "error");
      return false;
    }
    if (file.size <= 0) {
      notice(`${name} is empty.`, "error");
      return false;
    }
    if (file.size > MAX_ATTACHMENT_BYTES) {
      notice(`${name} exceeds the 25 MB limit.`, "error");
      return false;
    }
    return true;
  });
  if (state.pendingAttachments.length + eligible.length > MAX_ATTACHMENTS_PER_MESSAGE) {
    notice(`Attach at most ${MAX_ATTACHMENTS_PER_MESSAGE} files per message.`, "error");
    return;
  }
  const pendingBytes = state.pendingAttachments.reduce(
    (total, attachment) => total + attachment.size, 0);
  const addedBytes = eligible.reduce((total, file) => total + file.size, 0);
  if (pendingBytes + addedBytes > MAX_TOTAL_ATTACHMENT_BYTES) {
    notice("Attachments exceed the 25 MB total limit.", "error");
    return;
  }
  for (const file of eligible) {
    try {
      const [data_base64, header] = await Promise.all([
        fileToBase64(file),
        file.slice(0, 16).arrayBuffer()
      ]);
      if (!attachmentOperationIsCurrent(generation, draftKey)) return;
      const declaredMime = normalizedAttachmentMime(file.type);
      const detectedMime = detectSupportedImageMime(new Uint8Array(header));
      const imageMime = detectedMime;
      const fileMime = declaredMime.startsWith("image/")
        ? "application/octet-stream" : declaredMime;
      state.pendingAttachments.push({
        name: file.name || "attachment",
        mime_type: imageMime || fileMime,
        size: file.size,
        kind: imageMime ? "image" : "file",
        data_base64
      });
    } catch (e) {
      if (!attachmentOperationIsCurrent(generation, draftKey)) return;
      notice(`Could not attach ${file.name || "file"}: ${e.message}`, "error");
    }
  }
  renderPendingAttachments();
}

function attachmentOperationIsCurrent(generation, draftKey) {
  return generation === state.attachmentGeneration && draftKey === composerDraftKey();
}

function composerCanAcceptAttachments() {
  const draft = isDraftThread();
  const hasThreadSurface = !!state.threadId || draft;
  const managedReadOnly = managedThreadReadOnly() && !draft;
  const readOnly = (state.threadReadOnly || managedReadOnly || threadMetadataPending()) && !draft;
  return hasThreadSurface && !readOnly && !state.updateRequired &&
    !state.uiVersionCheckPending && !state.activeTurn;
}

function initComposerFileTransfers() {
  const composer = $("composer");
  const input = $("input");
  let dragDepth = 0;
  const clearDrag = () => {
    dragDepth = 0;
    composer.classList.remove("drag-over");
  };

  input.addEventListener("paste", async (e) => {
    const files = clipboardFiles(e);
    if (!files.length || !composerCanAcceptAttachments()) return;
    // Once files are present, own the whole paste so mixed clipboard content inserts only its
    // plain-text representation. This avoids rich HTML or browser-specific file labels while
    // keeping useful copied text alongside the attachments.
    e.preventDefault();
    const text = e.clipboardData ? e.clipboardData.getData("text/plain") : "";
    if (text) {
      input.setRangeText(text, input.selectionStart, input.selectionEnd, "end");
      input.dispatchEvent(new Event("input", { bubbles: true }));
    }
    await attachFiles(files);
  });

  composer.addEventListener("dragenter", (e) => {
    if (!dragEventHasFiles(e) || !composerCanAcceptAttachments()) return;
    e.preventDefault();
    dragDepth += 1;
    composer.classList.add("drag-over");
  });
  composer.addEventListener("dragover", (e) => {
    if (!dragEventHasFiles(e) || !composerCanAcceptAttachments()) return;
    e.preventDefault();
    e.dataTransfer.dropEffect = "copy";
    composer.classList.add("drag-over");
  });
  composer.addEventListener("dragleave", (e) => {
    if (!dragEventHasFiles(e)) return;
    dragDepth = Math.max(0, dragDepth - 1);
    if (dragDepth === 0) composer.classList.remove("drag-over");
  });
  composer.addEventListener("drop", async (e) => {
    if (!dragEventHasFiles(e) || !composerCanAcceptAttachments()) return;
    e.preventDefault();
    clearDrag();
    await attachFiles(Array.from(e.dataTransfer.files || []));
  });
  composer.addEventListener("dragend", clearDrag);
}

function clipboardFiles(e) {
  const clipboard = e.clipboardData;
  if (!clipboard) return [];
  const files = Array.from(clipboard.files || []);
  if (files.length) return files;
  return Array.from(clipboard.items || [])
    .filter(item => item.kind === "file")
    .map(item => item.getAsFile())
    .filter(Boolean);
}

function dragEventHasFiles(e) {
  const types = e.dataTransfer && e.dataTransfer.types;
  return !!types && Array.from(types).includes("Files");
}

function fileToBase64(file) {
  return new Promise((resolve, reject) => {
    const reader = new FileReader();
    activeAttachmentReaders.add(reader);
    const finish = (callback, value) => {
      activeAttachmentReaders.delete(reader);
      callback(value);
    };
    reader.onerror = () => finish(reject, reader.error || new Error("file read failed"));
    reader.onabort = () => finish(reject, new Error("file read canceled"));
    reader.onload = () => {
      const result = typeof reader.result === "string" ? reader.result : "";
      const separator = result.indexOf(",");
      if (separator < 0) finish(reject, new Error("file encoding failed"));
      else finish(resolve, result.slice(separator + 1));
    };
    reader.readAsDataURL(file);
  });
}

function detectSupportedImageMime(bytes) {
  const prefix = (...values) => values.every((byte, index) => bytes[index] === byte);
  if (bytes.length >= 8 && prefix(0x89,0x50,0x4e,0x47,0x0d,0x0a,0x1a,0x0a)) {
    return "image/png";
  }
  if (bytes.length >= 3 && prefix(0xff,0xd8,0xff)) return "image/jpeg";
  if (bytes.length >= 6 &&
      (prefix(0x47,0x49,0x46,0x38,0x37,0x61) ||
       prefix(0x47,0x49,0x46,0x38,0x39,0x61))) {
    return "image/gif";
  }
  if (bytes.length >= 12 && prefix(0x52,0x49,0x46,0x46) &&
      bytes[8] === 0x57 && bytes[9] === 0x45 && bytes[10] === 0x42 && bytes[11] === 0x50) {
    return "image/webp";
  }
  return null;
}

function normalizedAttachmentMime(value) {
  const mime = (value || "").trim().toLowerCase();
  const token = "[a-z0-9!#$&^_.+-]+";
  return mime.length <= MAX_ATTACHMENT_MIME_BYTES && new RegExp(`^${token}/${token}$`).test(mime)
    ? mime : "application/octet-stream";
}

function renderPendingAttachments() {
  // Every attachment mutation routes through here, and attachments are half of "is there anything
  // to send", so this is where the Send button learns about them.
  updateComposerControls();
  const tray = $("attachmentTray");
  tray.innerHTML = "";
  const loading = pendingAttachmentOperationCount() > 0;
  tray.hidden = state.pendingAttachments.length === 0 && !loading;
  state.pendingAttachments.forEach((attachment, index) => {
    const chip = document.createElement("div");
    chip.className = "attachment-chip";
    const name = document.createElement("span");
    name.className = "attachment-chip-name";
    name.textContent = attachment.name;
    const size = document.createElement("span");
    size.className = "attachment-chip-size";
    size.textContent = formatAttachmentSize(attachment.size);
    const remove = document.createElement("button");
    remove.type = "button";
    remove.title = `Remove ${attachment.name}`;
    remove.setAttribute("aria-label", `Remove ${attachment.name}`);
    remove.textContent = "×";
    remove.disabled = state.uiVersionCheckPending;
    remove.onclick = () => {
      state.pendingAttachments.splice(index, 1);
      renderPendingAttachments();
    };
    chip.append(name, size, remove);
    tray.append(chip);
  });
  if (loading) {
    const status = document.createElement("span");
    status.className = "attachment-loading";
    status.textContent = "Loading attachments…";
    tray.append(status);
  }
}

function clearPendingAttachments() {
  state.attachmentGeneration += 1;
  for (const reader of activeAttachmentReaders) reader.abort();
  activeAttachmentReaders.clear();
  attachmentIngestQueue = Promise.resolve();
  state.pendingAttachments = [];
  renderPendingAttachments();
}

function formatAttachmentSize(size) {
  if (size >= 1024 * 1024) return `${(size / (1024 * 1024)).toFixed(1)} MB`;
  if (size >= 1024) return `${Math.ceil(size / 1024)} KB`;
  return `${size} B`;
}

function pendingUserDisplayText(text, attachments) {
  const names = (attachments || []).map(a => a.name).filter(Boolean);
  if (!names.length) return text;
  const suffix = names.length === 1 ? `[Attached: ${names[0]}]` : `[Attached: ${names.length} files]`;
  return text ? `${text}\n\n${suffix}` : suffix;
}

function markAttachmentUserInput(msg, attachments) {
  if (msg && attachments && attachments.length) msg.dataset.preserveUserInputDisplay = "true";
}

function preservesUserInputDisplay(element) {
  const msg = element && element.classList && element.classList.contains("msg")
    ? element : element && element.parentElement;
  return !!(msg && msg.dataset.preserveUserInputDisplay === "true");
}

function persistedUserInputDisplayText(userInput) {
  if (!userInput) return "";
  return pendingUserDisplayText(userInput.text || "", userInput.attachments || []);
}

function userMessageItemWithText(item, text) {
  if (item && item.payload) {
    return { ...item, payload:{ ...item.payload, text } };
  }
  return { ...item, text };
}

function interruptTurn() {
  if (!state.threadId || !state.activeTurn || state.interruptPending) return;
  state.interruptPending = true;
  updateComposerControls();
  if (!send({ type:"interrupt", thread_id: state.threadId })) {
    state.interruptPending = false;
    updateComposerControls();
    notice(`Interrupt not sent: WebSocket is ${state.wsStatus}.`, "error");
  }
}
$("stopBtn").onclick = interruptTurn;

function compactContext() {
  if (!state.threadId || state.compactPending) return;
  if (state.activeTurn) {
    notice("Wait for the current turn to finish before compacting context.", "warning");
    return;
  }
  state.compactPending = true;
  updateComposerControls();
  if (!send({ type:"compact_context", thread_id: state.threadId })) {
    state.compactPending = false;
    updateComposerControls();
    notice(`Compaction not started: WebSocket is ${state.wsStatus}.`, "error");
  }
}

$("modeSel").onchange = () => {
  const mode = $("modeSel").value === "plan" ? "plan" : "build";
  if (isDraftThread()) {
    state.draftThread.savedMode = null;   // the user's pick replaces the one waiting on the harness
    setMode(mode);
    saveComposerDraft();
    return;
  }
  if (!state.threadId) {
    setMode("build");
    return;
  }
  const requestId = beginMetadataAction("mode", { mode });
  if (!send({ type:"switch_mode", request_id:requestId, thread_id:state.threadId, mode })) {
    finishMetadataAction(requestId);
    notice(`Mode not changed: WebSocket is ${state.wsStatus}.`, "error");
  }
};

$("permissionPresetSel").onchange = () => {
  const preset = $("permissionPresetSel").value || "ask_first";
  if (isDraftThread()) {
    setPermissionPreset(preset);
    saveComposerDraft();
    return;
  }
  if (!state.threadId) {
    setPermissionPreset("ask_first");
    return;
  }
  const requestId = beginMetadataAction("permission", { permission_preset:preset });
  if (!send({
    type:"set_permission_preset", request_id:requestId, thread_id:state.threadId, preset
  })) {
    finishMetadataAction(requestId);
    notice(`Permission preset not changed: WebSocket is ${state.wsStatus}.`, "error");
  }
};

function renderModelSelect() {
  const sel = $("modelSel");
  const prev = state.currentModel ? modelKey(state.currentModel, activeModelHarness()) : sel.value;
  sel.innerHTML="";
  if (state.currentModelUnreported) {
    const unreported = document.createElement("option");
    unreported.value = UNREPORTED_MODEL_OPTION;
    unreported.textContent = "(model unreported)";
    unreported.disabled = true;
    unreported.selected = true;
    sel.append(unreported);
  }
  const option = (m) => {
    const o = document.createElement("option");
    o.value = modelKey(m);
    o.textContent = modelOptionLabel(m);
    o.dataset.harness = m.harness || "";
    o.dataset.provider=m.provider;
    o.dataset.model=m.model;
    o.dataset.supportsReasoningEffort = m.supports_reasoning_effort ? "true" : "false";
    return o;
  };
  // Grouped by harness only when there is a choice of one; an existing thread's list is already
  // scoped to its own harness by the server.
  if (state.harnesses.length > 1) {
    const grouped = new Set();
    for (const h of state.harnesses) {
      const group = document.createElement("optgroup");
      group.label = h.name;
      for (const m of state.models) if (m.harness === h.name) group.append(option(m));
      grouped.add(h.name);
      sel.append(group);
    }
    for (const m of state.models) if (!grouped.has(m.harness)) sel.append(option(m));
  } else {
    for (const m of state.models) sel.append(option(m));
  }
  if (!state.models.length) {
    const o=document.createElement("option");
    if (state.currentModel && state.currentModel.provider && state.currentModel.model) {
      o.value = modelKey(state.currentModel, activeModelHarness());
      o.textContent = modelOptionLabel(state.currentModel);
      o.dataset.harness = activeModelHarness() || "";
      o.dataset.provider = state.currentModel.provider;
      o.dataset.model = state.currentModel.model;
    } else {
      o.textContent = state.projectId ? "(loading models...)" : "(no models configured)";
    }
    sel.append(o);
  }
  if (prev) sel.value = prev;   // preserve the current selection across a refresh
  syncModelOptionAvailability();
  syncEffortControl();
  sel.onchange = sendSelectedModel;
}
function modelOptionLabel(m) {
  if (!m) return "Model";
  const name = m.display_name || m.model || "Model";
  return m.provider ? `${name} [${m.provider}]` : name;
}
const UNREPORTED_MODEL_OPTION = "__unreported__";
// The picker option value for one model of one harness declaration. A declaration name is an
// arbitrary TOML key, so no separator is safe; a JSON array of the three parts cannot collide.
// A catalog entry carries its own `harness`; a `ModelRef` (the current model) never does, so its
// callers pass the active harness.
function modelKey(m, harness) {
  if (!m || !m.provider || !m.model) return "";
  return JSON.stringify([harness === undefined ? (m.harness || "") : (harness || ""), m.provider, m.model]);
}
function findModelDescriptor(provider, model, harness) {
  return state.models.find(m => m.provider === provider && m.model === model &&
    (!harness || !m.harness || m.harness === harness)) || null;
}
function effortOptionsForModel(desc) {
  if (!desc || !desc.supports_reasoning_effort) return [];
  if (Array.isArray(desc.reasoning_efforts) && desc.reasoning_efforts.length) {
    const known = new Map(EFFORT_OPTIONS.map(o => [o.value, o]));
    return desc.reasoning_efforts
      .map(e => known.get(String(e)) || { value:String(e), label:String(e) })
      .filter(o => o.value);
  }
  return EFFORT_OPTIONS;
}
function syncModelControls() {
  if (state.currentModelUnreported) setModel(UNREPORTED_MODEL_OPTION);
  else if (state.currentModel) setModel(modelKey(state.currentModel, activeModelHarness()));
  syncModelOptionAvailability();
  syncEffortControl();
}
function modelProviderLocked(provider) {
  if (state.threadReadOnly) return false;
  return !!state.threadId &&
    !isDraftThread() &&
    !!state.currentModel &&
    !!state.currentModel.provider &&
    provider !== state.currentModel.provider;
}
// A thread's harness is fixed at creation like its provider: its native id exists in one harness
// home only. The server scopes an existing thread's list to its harness, so this is a backstop.
function modelHarnessLocked(harness) {
  return !!state.threadId &&
    !isDraftThread() &&
    !!state.threadHarness &&
    !!harness &&
    harness !== state.threadHarness;
}
function syncModelOptionAvailability() {
  const sel = $("modelSel"); if (!sel) return;
  const lockedProvider = state.currentModel && state.currentModel.provider;
  for (const o of sel.options) {
    if (!o.dataset || !o.dataset.provider) continue;
    const harnessLocked = modelHarnessLocked(o.dataset.harness);
    const locked = harnessLocked || modelProviderLocked(o.dataset.provider);
    o.disabled = locked;
    o.title = harnessLocked
      ? `This thread runs on harness ${state.threadHarness}. Create a new thread to use ${o.dataset.harness}.`
      : locked
        ? `This thread is bound to provider ${lockedProvider}. Create a new thread to use ${o.dataset.provider}.`
        : "";
  }
}
// Summarise the current model (and effort, when set) on the picker chip below the composer.
function updateModelButton() {
  const btn = $("modelPickerBtn"); if (!btn) return;
  const label = btn.querySelector(".mp-label");
  const m = state.currentModel;
  if (!m || !m.model) {
    const draft = isDraftThread() ? state.draftThread : null;
    label.textContent = draft
      ? (draft.modelError ? "Model unavailable" : "Loading model…")
      : "Model";
    return;
  }
  const desc = findModelDescriptor(m.provider, m.model, activeModelHarness());
  let txt = modelOptionLabel(desc || m);
  // Models that support reasoning effort always show it — "Default" when left unset — so the chip
  // reflects the same two settings the popover holds. Models without an effort concept show nothing.
  if (effortOptionsForModel(desc).length) {
    const eff = EFFORT_OPTIONS.find(o => o.value === m.reasoning_effort);
    txt += " · " + (m.reasoning_effort ? (eff ? eff.label : m.reasoning_effort) : "Default");
  }
  label.textContent = txt;
}
function syncEffortControl() {
  updateModelButton();
  const control = $("effortControl");
  const sel = $("effortSel");
  const model = selectedModelFromControl();
  const desc = model ? findModelDescriptor(model.provider, model.model, model.harness) : null;
  const efforts = effortOptionsForModel(desc);
  sel.innerHTML = "";
  if (!efforts.length || !harnessCan("reasoning_effort")) {
    control.hidden = true;
    return;
  }
  control.hidden = false;
  const unset = document.createElement("option");
  unset.value = "";
  unset.textContent = "Default";
  sel.append(unset);
  for (const effort of efforts) {
    const o = document.createElement("option");
    o.value = effort.value;
    o.textContent = effort.label;
    sel.append(o);
  }
  sel.value = state.currentModel &&
    modelKey(state.currentModel, activeModelHarness()) === modelKey(model, model.harness)
    ? (state.currentModel.reasoning_effort || "")
    : "";
  sel.onchange = sendSelectedEffort;
}
function selectedModelFromControl() {
  const opt = $("modelSel").selectedOptions[0];
  if (!opt || !opt.dataset.model) return null;
  return { harness:opt.dataset.harness || null, provider:opt.dataset.provider, model:opt.dataset.model };
}
function sendSelectedModel() {
  const model = selectedModelFromControl();
  if (!model) {
    syncEffortControl();
    return;
  }
  if (modelHarnessLocked(model.harness)) {
    syncModelControls();
    notice(`Create a new thread to use models from harness ${model.harness}.`, "warning");
    return;
  }
  if (modelProviderLocked(model.provider)) {
    syncModelControls();
    notice(`Create a new thread to use models from provider ${model.provider}.`, "warning");
    return;
  }
  const next = { provider:model.provider, model:model.model, reasoning_effort:null };
  if (isDraftThread()) {
    state.currentModel = next;
    // Picking a model picks its harness: the thread is created on that instance.
    state.draftThread.harness = model.harness;
    pinDraftModel();
    syncEffortControl();
    return;
  }
  if (!state.threadId) return;
  const requestId = beginMetadataAction("model", { current_model:next });
  if (!send({
    type:"select_model", request_id:requestId, thread_id:state.threadId, model_ref:next
  })) {
    finishMetadataAction(requestId);
    notice(`Model not changed: WebSocket is ${state.wsStatus}.`, "error");
  }
}
function sendSelectedEffort() {
  const model = selectedModelFromControl();
  if (!model) return;
  const effort = $("effortSel").value || null;
  const next = { provider:model.provider, model:model.model, reasoning_effort:effort };
  if (isDraftThread()) {
    state.currentModel = next;
    pinDraftModel();
    syncEffortControl();
    return;
  }
  if (!state.threadId) return;
  const requestId = beginMetadataAction("model", { current_model:next });
  if (!send({
    type:"select_model", request_id:requestId, thread_id:state.threadId, model_ref:next
  })) {
    finishMetadataAction(requestId);
    notice(`Reasoning effort not changed: WebSocket is ${state.wsStatus}.`, "error");
  }
}
function setModel(key) { const sel=$("modelSel"); for (const o of sel.options) if (o.value===key) { o.selected=true; break; } }

/* ---------- mobile drawers ---------- */
// The thread name lives in the sidebar (highlighted) and, on mobile where the sidebar is hidden,
// in the top bar as a "project / thread" breadcrumb that makes the current project clear.
function setThreadTitle(t) {
  const proj = state.projectNames && state.projectNames[state.projectId];
  $("mbTitle").innerHTML = proj
    ? `<span class="crumb">${escapeHtml(proj)}</span> / ${escapeHtml(t)}`
    : escapeHtml(t);
}
const ESCAPABLE_MENUS = ["settingsMenu", "modelPickerMenu", "turnPickerMenu", "tasksMenu", "subagentsMenu", "diskMenu", "mcpMenu", "usageMenu"];
function escapableMenuOpen() {
  // The drawer class can outlive a resize from phone to desktop width, where the drawer isn't shown.
  // #mobileBar, not #btnMenu: the breakpoint hides the bar, and a hidden ancestor doesn't change a
  // child's own computed display.
  const drawer = $("app").classList.contains("drawer-left") && getComputedStyle($("mobileBar")).display !== "none";
  const sidebarMenu = [...document.querySelectorAll(".thread-menu, .project-menu")].some((m) => !m.hidden);
  return drawer || sidebarMenu || ESCAPABLE_MENUS.some((id) => !$(id).hidden);
}
function closeDrawers() { $("app").classList.remove("drawer-left"); }
function toggleDrawer(side) {
  if (side !== "left") return;
  $("app").classList.toggle("drawer-left");
}
$("btnMenu").onclick = () => toggleDrawer("left");
$("backdrop").onclick = closeDrawers;
document.addEventListener("keydown", (e) => {
  // An Escape that only dismisses an input method's candidate list belongs to the IME.
  if (e.key!=="Escape" || e.isComposing) return;
  if ($("removeThreadModal").classList.contains("open")) closeRemoveThreadModal();
  // The viewer sits in the thread column rather than over the whole app, so a dialog, a menu or the
  // drawer can be open on top of it, and Escape deals with that first. The project dialogs don't
  // close on Escape, but the viewer under them mustn't close either.
  else if ($("projectModal").classList.contains("open") || $("removeProjectModal").classList.contains("open")) return;
  else if (escapableMenuOpen()) {
    closeSettingsMenu();
    closeModelPicker();
    closeTurnPicker();
    for (const id of ESCAPABLE_MENUS) $(id).hidden = true;
    closeThreadMenus();
    closeDrawers();
  }
  else if ($("codeOverlay").classList.contains("open")) closeCodeOverlay();
});

function renderTokens(led) {
  state.tokenLedger = led && led.total ? led : null;
  if (!$("usageMenu").hidden) renderUsageMenu();
}
function renderTokenStats(led) {
  if (!led || !led.total) return `<div class="muted">No token usage recorded for this thread yet.</div>`;
  const t = led.total;
  const tile = (label, val) =>
    `<div class="stat"><div class="statlabel">${label}</div><div class="statval">${Number(val || 0).toLocaleString()}</div></div>`;
  return `<div class="stats">${tile("Cumulative Input", t.input)}${tile("Output", t.output)}${tile("Total", t.total)}</div>`;
}
function updateGauge(used, window) {
  state.contextWindow = window || state.contextWindow || 0;
  if (used !== undefined && used !== null) state.contextUsed = used;
  const w = state.contextWindow;
  const u = state.contextUsed;
  $("gauge").textContent = w
    ? `${u === null ? "…" : fmt(u)} / ${fmt(w)}`
    : `${u === null ? "…" : fmt(u)} tokens`;
  $("usageBtn").disabled = !state.threadId;
  if (!$("usageMenu").hidden) renderUsageMenu();
}
function updateGaugeFromTurns(turns) {
  if (!turns.length) {
    updateGauge(null, state.contextWindow);
    return;
  }
  const latest = turns[turns.length - 1];
  updateGaugeFromUsage(latest && latest.usage);
}
function updateGaugeFromUsage(usage, window) {
  if (!usage) return;
  // Codex currently exposes `last.input_tokens` rather than a dedicated context-used field;
  // input tokens are the best available proxy for current context occupancy (spec §10.3).
  const used = Number.isFinite(usage.input) ? usage.input : usage.total;
  if (Number.isFinite(used)) updateGauge(used, window || state.contextWindow);
}
function fmt(n) { return n>=1000 ? (n/1000).toFixed(1)+"k" : String(n); }
function usagePercent() {
  if (!state.contextWindow || state.contextUsed === null) return null;
  return Math.max(0, Math.min(100, (state.contextUsed / state.contextWindow) * 100));
}
function toggleUsageMenu() {
  const menu = $("usageMenu");
  menu.hidden = !menu.hidden;
  if (!menu.hidden) {
    $("tasksMenu").hidden = true;
    $("subagentsMenu").hidden = true;
    $("mcpMenu").hidden = true;
    $("diskMenu").hidden = true;
    renderUsageMenu();
  }
}
function renderUsageMenu() {
  const menu = $("usageMenu");
  const pct = usagePercent();
  const used = state.contextUsed === null ? "…" : fmt(state.contextUsed);
  const window = state.contextWindow ? fmt(state.contextWindow) : "unknown";
  const pctLabel = pct === null ? "unknown" : `${pct.toFixed(1)}%`;
  const meterWidth = pct === null ? 0 : pct;
  menu.innerHTML = `
    <div class="usage-head">
      <strong>Context Usage</strong>
      <button id="usageClose" type="button">Close</button>
    </div>
    <div class="usage-section">
      <div class="usage-section-title">Current Context</div>
      <div class="usage-line"><span class="muted">Used</span><span class="mono">${escapeHtml(used)} / ${escapeHtml(window)}</span></div>
      <div class="usage-meter" aria-hidden="true"><span style="width:${meterWidth}%"></span></div>
      <div class="usage-line"><span class="muted">Window filled</span><span class="mono">${escapeHtml(pctLabel)}</span></div>
    </div>
    <div class="usage-section">
      <div class="usage-section-title">Actions</div>
      <button id="compactBtn" class="btn" type="button" title="Compact this thread's context">Compact context</button>
    </div>
    <div class="usage-section">
      <div class="usage-section-title">Cumulative Tokens</div>
      ${renderTokenStats(state.tokenLedger)}
    </div>`;
  $("usageClose").onclick = () => { $("usageMenu").hidden = true; };
  $("compactBtn").onclick = compactContext;
  updateComposerControls();
}
$("usageBtn").onclick = (e) => { e.stopPropagation(); toggleUsageMenu(); };
$("usageMenu").onclick = (e) => e.stopPropagation();
document.addEventListener("click", (e) => {
  const menu = $("usageMenu");
  if (menu.hidden) return;
  if (e.target.closest && e.target.closest(".usage-wrap")) return;
  menu.hidden = true;
});
function notice(text, severity) {
  const cls = severity===true || severity==="error" ? " err" : severity==="warning" ? " warn" : "";
  const el = document.createElement("div"); el.className="notice"+cls; el.textContent=text;
  el.setAttribute("role", cls ? "alert" : "status");
  $("notices").prepend(el); setTimeout(()=>el.remove(), 8000);
}
function escapeHtml(s){ return String(s).replace(/&/g,"&amp;").replace(/</g,"&lt;").replace(/>/g,"&gt;"); }
function escapeAttr(s){ return escapeHtml(s).replace(/"/g,"&quot;").replace(/'/g,"&#39;"); }

/* Infinite scroll: load older history when the transcript is scrolled near the top. */
$("transcript").addEventListener("scroll", onTranscriptScroll);

/* ---------- resizable side columns (persisted client-side) ---------- */
function initResizers() {
  const app = $("app");
  const savedL = localStorage.getItem("giskard.colLeft");
  if (savedL) app.style.setProperty("--col-left", savedL);
  setupResizer($("resizeLeft"), "--col-left", "giskard.colLeft", true, 260);
}
function setupResizer(handle, cssVar, storeKey, isLeft, fallback) {
  handle.addEventListener("mousedown", (e) => {
    e.preventDefault();
    handle.classList.add("active");
    const app = $("app");
    const startX = e.clientX;
    const startW = parseInt(getComputedStyle(app).getPropertyValue(cssVar)) || fallback;
    const onMove = (ev) => {
      // Left handle grows the left column as you drag right; right handle grows the right
      // column as you drag left. Clamp so neither side can crowd out the center transcript.
      const delta = ev.clientX - startX;
      const w = Math.max(180, Math.min(560, isLeft ? startW + delta : startW - delta));
      app.style.setProperty(cssVar, w + "px");
    };
    const onUp = () => {
      handle.classList.remove("active");
      localStorage.setItem(storeKey, getComputedStyle(app).getPropertyValue(cssVar).trim());
      document.removeEventListener("mousemove", onMove);
      document.removeEventListener("mouseup", onUp);
      document.body.style.userSelect = "";
    };
    document.body.style.userSelect = "none";
    document.addEventListener("mousemove", onMove);
    document.addEventListener("mouseup", onUp);
  });
}
initResizers();

/* ---------- settings menu ---------- */
function closeSettingsMenu() {
  $("settingsMenu").hidden = true;
}
function toggleSettingsMenu() {
  const menu = $("settingsMenu");
  menu.hidden = !menu.hidden;
}
$("settingsBtn").onclick = (e) => { e.stopPropagation(); toggleSettingsMenu(); };
$("settingsMenu").onclick = (e) => e.stopPropagation();
$("settingsClose").onclick = closeSettingsMenu;

// Show the running build (git short hash, stamped into the served HTML by the server via a
// CSP-safe <meta> tag) so it's easy to confirm which Giskard version — and which cached assets —
// are live. Click to copy.
function initVersionLabel() {
  const el = $("giskardVersion");
  if (!el) return;
  const meta = document.querySelector('meta[name="giskard-version"]');
  const version = (meta && meta.content && meta.content.trim()) || "unknown";
  el.textContent = version;
  el.onclick = async (e) => {
    e.stopPropagation();
    const ok = await copyToClipboard(version);
    const prev = el.textContent;
    el.textContent = ok ? "Copied" : version;
    setTimeout(() => { el.textContent = prev; }, 1200);
  };
}
initVersionLabel();
$("reloadUpdateBtn").onclick = reloadUpdatedUi;

/* ---------- turn + model pickers (below the composer) ---------- */
function closeModelPicker() { $("modelPickerMenu").hidden = true; }
function closeTurnPicker() { $("turnPickerMenu").hidden = true; }
// Only one picker open at a time: opening one closes the other.
$("modelPickerBtn").onclick = (e) => {
  e.stopPropagation();
  closeTurnPicker();
  const menu = $("modelPickerMenu");
  menu.hidden = !menu.hidden;
};
$("turnPickerBtn").onclick = (e) => {
  e.stopPropagation();
  closeModelPicker();
  const menu = $("turnPickerMenu");
  menu.hidden = !menu.hidden;
};
$("modelPickerMenu").onclick = (e) => e.stopPropagation();
$("turnPickerMenu").onclick = (e) => e.stopPropagation();
document.addEventListener("click", (e) => {
  const menu = $("modelPickerMenu");
  if (menu.hidden) return;
  if (e.target.closest && e.target.closest("#modelPicker")) return;
  menu.hidden = true;
});
document.addEventListener("click", (e) => {
  const menu = $("turnPickerMenu");
  if (menu.hidden) return;
  if (e.target.closest && e.target.closest("#turnPicker")) return;
  menu.hidden = true;
});
document.addEventListener("click", (e) => {
  const menu = $("settingsMenu");
  if (menu.hidden) return;
  if (e.target.closest && e.target.closest(".sidebar-settings")) return;
  menu.hidden = true;
});

/* ---------- appearance theme (persisted client-side) ---------- */
const APPEARANCES = ["ide","bubbles","terminal"];
function applyAppearance(a) {
  if (!APPEARANCES.includes(a)) a = "ide";
  document.documentElement.setAttribute("data-appearance", a);
  localStorage.setItem("giskard.appearance", a);
  const sel = $("appearanceSel"); if (sel) sel.value = a;
}
$("appearanceSel").onchange = () => applyAppearance($("appearanceSel").value);
applyAppearance(localStorage.getItem("giskard.appearance") || "ide");

/* Try to enter the app directly if already authenticated. */
(async () => { try { await api("GET","/api/projects"); startApp(); } catch {} })();
