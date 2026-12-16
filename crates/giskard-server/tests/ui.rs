//! Smoke test: the desktop UI page is served at `/`, is public, and is self-contained (§13).

use giskard_core::HarnessError;
use giskard_testenv::{TestServer, factory};

async fn start_ui_server() -> TestServer {
    TestServer::builder(factory::failing(HarnessError::Spawn("unused".into())))
        .unauthenticated()
        .start()
        .await
}

#[tokio::test]
async fn index_page_is_served_and_public() {
    let server = start_ui_server().await;
    let port = server.addr.port();

    // No cookie: the page and its same-origin assets must load without authentication. The UI's
    // script/stylesheet are separate assets (CSP: `script-src 'self'`) served under content-hashed
    // URLs (cache-busting); the served HTML points at the current ones. The favicon is same-origin
    // app chrome.
    let index_html = reqwest::get(format!("http://127.0.0.1:{port}/"))
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    let js_url = between(&index_html, "<script src=\"", "\"").to_string();
    let css_url = between(&index_html, "<link rel=\"stylesheet\" href=\"", "\"").to_string();
    assert!(
        js_url.starts_with("/app.") && js_url.ends_with(".js"),
        "script is served from a content-hashed URL: {js_url}"
    );
    assert!(
        css_url.starts_with("/app.") && css_url.ends_with(".css"),
        "stylesheet is served from a content-hashed URL: {css_url}"
    );

    let mut body = index_html.clone();
    for path in ["/favicon.svg".to_string(), js_url, css_url] {
        body.push('\n');
        body.push_str(
            &reqwest::get(format!("http://127.0.0.1:{port}{path}"))
                .await
                .unwrap()
                .text()
                .await
                .unwrap(),
        );
    }
    assert!(body.contains("<title>Giskard</title>"));
    assert!(
        body.contains(
            r#"<img class="sidebar-logo" src="/favicon.svg" width="24" height="24" alt="" aria-hidden="true" />"#
        ),
        "sidebar shows the Giskard icon"
    );
    assert!(body.contains("/api/ws"), "app talks to the WS endpoint");
    assert!(
        body.contains("/api/ws-ticket"),
        "app fetches a WS auth ticket"
    );
    assert!(
        body.contains("/api/status")
            && body.contains("appStatus.ui_version")
            && body.contains("serverVersion !== browserVersion")
            && body.contains("requireUiReload(browserVersion, serverVersion);")
            && body.find("serverVersion !== browserVersion") < body.find("new WebSocket("),
        "the UI refuses to open a socket when its embedded assets are stale"
    );
    assert!(
        body.contains("if (state.updateRequired) return;")
            && body.contains("id=\"updateBanner\"")
            && body.contains("function reloadUpdatedUi() {")
            && body.contains("localStorage.setItem(COMPOSER_DRAFT_PREFIX + key"),
        "an update mismatch stops reconnecting and offers a draft-preserving reload"
    );
    assert!(
        body.contains("ws.onmessage = (m) => {\n    if (state.ws !== ws) return;"),
        "stale websocket frames from a replaced connection are ignored"
    );
    assert!(
        body.contains("function serverMessageThreadId(msg)")
            && body.contains("function isThreadScopedServerMessage(msg)")
            && body.contains("function isCurrentThreadServerMessage(msg)")
            && body.contains("if (!isCurrentThreadServerMessage(msg)) return;"),
        "thread-scoped server messages are gated by the active thread before rendering"
    );
    assert!(
        !body.contains("case \"token_update\":")
            && body.contains("if (effective.tokens) renderTokens(effective.tokens);"),
        "thread tokens come only from revisioned thread metadata"
    );
    assert!(body.contains("send_input"), "composer wired to SendInput");
    assert!(
        body.contains("type:\"steer_input\"") && body.contains("turn_steering"),
        "composer is wired to capability-gated same-turn steering"
    );
    assert!(
        body.contains("initComposerFileTransfers()")
            && body.contains("composer.addEventListener(\"drop\"")
            && body.contains("await attachFiles(Array.from(e.dataTransfer.files || []))")
            && body.contains(".composer.drag-over"),
        "composer accepts dragged files through the attachment pipeline"
    );
    assert!(
        body.contains("input.addEventListener(\"paste\"")
            && body.contains("const files = clipboardFiles(e);")
            && body.contains("await attachFiles(files);"),
        "composer accepts pasted files through the attachment pipeline"
    );
    assert!(
        body.contains("id=\"stopBtn\""),
        "UI exposes a stop button for live turns"
    );
    assert!(
        body.contains("type:\"interrupt\""),
        "stop button sends the Interrupt client message"
    );
    assert!(
        body.contains("msg.action===\"interrupt\""),
        "interrupt errors are handled explicitly"
    );
    assert!(
        body.contains("state.interruptPending = false"),
        "interrupt errors re-enable the stop control"
    );
    assert!(
        body.contains("activeTurn"),
        "UI tracks active turns for interrupt controls"
    );
    assert!(
        body.contains("renderApprovalRequest"),
        "UI renders approval requests as actionable transcript cards"
    );
    assert!(
        !body.contains("approval_resolved")
            && body.contains("if (resolution.kind === \"approval\") resolveApprovalRequest(id, resolution.decision);")
            && body.contains("function resolveApprovalRequest(id, decision)")
            && body.contains("closeWaitingNotification(tid, id)")
            && body.contains("const msg = entry ? entry.msg : waitingRequestRowById(id)")
            && body.contains("state.pendingApprovals.delete(id)"),
        "an approval answered in another tab resolves the card here through the revision-gated \
         request state, and through nothing else — a second, unrevisioned resolution message would \
         be a second authority the browser could not order against the first"
    );
    assert!(
        body.contains("type:\"approval_decision\""),
        "approval cards send approval decisions over the WebSocket"
    );
    assert!(
        body.contains("accept_for_session"),
        "approval cards expose session-scoped approval"
    );
    assert!(
        body.contains("addApprovalButton(actions, id, \"accept_for_session\", \"Session\", \"session\", available)")
            && body.contains("button.session {")
            && body.contains("button.session:hover"),
        "approval cards style session separately from the default cancel button"
    );
    assert!(
        body.contains("id=\"permissionPresetSel\""),
        "permission preset is exposed as a selector"
    );
    assert!(
        body.contains("<label for=\"permissionPresetSel\">Permissions</label>"),
        "permission preset selector has a visible label"
    );
    assert!(
        body.contains("<option id=\"presetAskFirst\" value=\"ask_first\">Ask first</option>")
            && body.contains("<option value=\"auto_approve\">Auto approve</option>")
            && body.contains("<option value=\"full_access\">⚠ Full Access</option>"),
        "permission preset selector uses the wire values and action-oriented labels"
    );
    assert!(
        body.contains(
            "type:\"set_permission_preset\", request_id:requestId, thread_id:state.threadId, preset"
        ),
        "permission preset changes target the active thread"
    );
    assert!(
        body.contains("setPermissionPreset(effective.permission_preset || \"ask_first\")"),
        "thread state hydrates the permission preset selector"
    );
    assert!(
        !body.contains("id=\"pmApproval\""),
        "permission preset is not configured at project creation"
    );
    assert!(
        body.contains("pendingApprovals"),
        "UI de-duplicates pending approval cards"
    );
    assert!(
        body.contains("answeredApprovals")
            && body.contains("approvalStateKey(request)")
            && body.contains("const answered = answeredApprovalEntry(request)")
            && body.contains("state.answeredApprovals.get(approvalStateKey(request))")
            && body.contains("JSON.stringify(requestOrId.kind")
            && body.contains("String(requestOrId.reason")
            && body.contains("JSON.stringify(requestOrId.metadata")
            && body.contains("state.answeredApprovals.set")
            && body.contains("request: entry.request"),
        "UI remembers answered approvals and matches them only to the replayed request"
    );
    assert!(
        !body.contains("renderAnsweredApprovalDecisionsForThread")
            && !body.contains("renderApprovalRequest(answered.request)")
            && body.contains("state.renderedApprovalStateKeys"),
        "UI does not append answered approval cards outside transcript replay order"
    );
    assert!(
        body.contains("applyApprovalDecision")
            && body.contains(".approval-actions")
            && body.contains("approval-result")
            && body.contains("approvalDecisionClass"),
        "UI renders answered approvals as decision cards instead of disabled prompts"
    );
    assert!(
        body.contains(
            "msg.querySelectorAll(\".approval-actions\").forEach(el => el.remove());\n  const title = msg.querySelector(\".approval-title\");"
        ),
        "resolved approvals keep the row copy button enabled"
    );
    assert!(
        body.contains("decision-decline") && body.contains("decision-cancel"),
        "UI styles declined and cancelled approvals distinctly from accepted approvals"
    );
    assert!(
        body.contains("if (decision===\"accept\") return \"decision-accept\"")
            && body.contains("if (decision===\"accept_for_session\") return \"decision-session\"")
            && body.contains("if (decision===\"decline\") return \"decision-decline\"")
            && body.contains("if (decision===\"cancel\") return \"decision-cancel\""),
        "UI maps every approval decision to an explicit resolved-card class"
    );
    assert!(
        body.contains("if (decision===\"accept_for_session\") return \"Session\"")
            && body.contains("return decision.charAt(0).toUpperCase() + decision.slice(1)"),
        "UI labels session approvals explicitly and labels other decisions predictably"
    );
    assert!(
        body.contains(".msg.approval.resolved.decision-accept")
            && body.contains(".msg.approval.resolved.decision-session")
            && body.contains(".msg.approval.resolved.decision-decline")
            && body.contains(".msg.approval.resolved.decision-cancel"),
        "UI has distinct resolved approval styles for accept, session, decline, and cancel"
    );
    assert!(
        body.contains("renderApprovalMetadata(body, request.metadata || [])"),
        "approval cards render structured approval metadata"
    );
    assert!(
        body.contains("approval-meta-row"),
        "approval metadata is rendered as dedicated rows"
    );
    assert!(
        body.contains("return kind.command || \"(empty command)\"")
            && !body.contains("const cwd = kind.cwd ? `\\n${kind.cwd}` : \"\""),
        "command approval cwd is rendered as metadata, not as a second detail line"
    );
    assert!(
        body.contains("if (!kind.path) return \"File list was not provided by the harness.\";"),
        "file approvals must explain when the harness omitted the changed paths"
    );
    assert!(
        body.contains("item.kind === \"path\" && item.source_link"),
        "approval path metadata only links explicit source paths"
    );
    assert!(
        body.contains("if (item.kind === \"host\") return approvalHostValue(item)"),
        "approval host metadata is routed through the host formatter"
    );
    assert!(
        body.contains("if (item.kind === \"text\") return String(item.value || \"\")"),
        "approval text metadata is rendered from the value field"
    );
    assert!(
        body.contains("if (item.protocol) value += `${item.protocol}://`;"),
        "approval host metadata renders the protocol"
    );
    assert!(
        body.contains(
            "if (item.port !== undefined && item.port !== null) value += `:${item.port}`;"
        ),
        "approval host metadata renders the port"
    );
    assert!(
        body.contains("if (item.target) value += ` (${item.target})`;"),
        "approval host metadata renders the target URL/detail"
    );
    assert!(
        body.contains("body.textContent = value"),
        "plain approval metadata stays visible without source-overlay behavior"
    );
    assert!(
        body.contains("pendingServerRequests"),
        "UI de-duplicates pending server request cards"
    );
    assert!(
        body.contains("renderServerRequest"),
        "UI renders non-approval server requests as transcript cards"
    );
    assert!(
        body.contains("case \"server_request_received\""),
        "UI consumes server request events"
    );
    assert!(
        body.contains("case \"server_request_resolved\""),
        "UI consumes server request resolution events"
    );
    assert!(
        body.contains("function outstandingServerRequests(snap)")
            && body.contains("for (const request of outstandingServerRequests(snap))"),
        "the UI derives outstanding server requests from the replayed rows, which carry their \
         own answers, rather than from a companion list"
    );
    assert!(
        body.contains("type:\"server_request_response\""),
        "server request cards send responses over the WebSocket"
    );
    assert!(
        body.contains("item/tool/call"),
        "UI has first-class dynamic tool-call request handling"
    );
    assert!(
        body.contains("item/tool/requestUserInput"),
        "UI has first-class user-input tool request handling"
    );
    assert!(
        body.contains("mcpServer/elicitation/request"),
        "UI has first-class MCP elicitation handling"
    );
    assert!(
        body.contains("if (!fields) return {}"),
        "MCP elicitation cards with no schema fields submit empty content without a JSON editor"
    );
    assert!(
        body.contains("appendJsonPreviewIfMeaningful(body, p.arguments)"),
        "dynamic tool-call requests suppress empty argument previews"
    );
    assert!(
        body.contains("appendJsonPreviewIfMeaningful(body, request.params)"),
        "unknown and unsupported server requests suppress empty params previews"
    );
    assert!(
        body.contains("hasMeaningfulJson(kind) ? JSON.stringify(kind) : \"\""),
        "unknown approval kinds suppress empty JSON detail"
    );
    assert!(
        body.contains("if (questions.length) body.append(fields)"),
        "user-input request cards do not append empty field containers"
    );
    assert!(
        !body.contains("Content JSON"),
        "MCP elicitation cards should not show a confusing empty content section"
    );
    assert!(
        body.contains("account/chatgptAuthTokens/refresh"),
        "UI explicitly handles ChatGPT auth refresh requests"
    );
    assert!(
        body.contains("attestation/generate"),
        "UI explicitly handles client attestation requests"
    );
    assert!(
        body.contains("renderUnsupportedServerRequest"),
        "known unsupported server requests use an explicit error response"
    );
    assert!(
        body.contains("Giskard cannot refresh ChatGPT auth tokens."),
        "auth refresh requests cannot accidentally return empty success"
    );
    assert!(
        body.contains("Giskard cannot generate client attestation tokens."),
        "attestation requests cannot accidentally return empty success"
    );
    assert!(
        body.contains("Return Empty Result"),
        "UI exposes an intentional unknown-request fallback"
    );
    assert!(
        body.contains("resetResolvingServerRequests"),
        "server request response errors re-enable pending cards"
    );
    assert!(
        body.contains("awaitingInitialThreadState"),
        "UI distinguishes initial thread snapshots from metadata refreshes"
    );
    assert!(
        body.contains("contextUsed"),
        "UI tracks context gauge usage separately from cumulative token totals"
    );
    assert!(
        body.contains("updateGaugeFromUsage(ev.usage)"),
        "turn completion updates the context gauge from per-turn usage"
    );
    assert!(
        body.contains("updateGaugeFromTurns(turns)"),
        "initial history updates the context gauge from the latest persisted turn"
    );
    assert!(
        body.contains("input tokens are the best available proxy for current context occupancy"),
        "UI documents the selected Codex context-usage source"
    );
    assert!(
        !body.contains("updateGauge(t.total"),
        "cumulative token totals must not drive the context gauge"
    );
    assert!(
        body.contains("id=\"usageBtn\"") && body.contains("id=\"usageMenu\""),
        "context usage is exposed as a header button with a popover menu"
    );
    assert!(
        body.contains("id=\"effortSel\"")
            && body.contains("EFFORT_OPTIONS")
            && body.contains("supports_reasoning_effort")
            && body.contains("reasoning_effort:effort")
            && body.contains("unset.textContent = \"Default\""),
        "reasoning models expose a thread-header effort selector"
    );
    assert!(
        body.contains("function modelOptionLabel")
            && body.contains("`${name} [${m.provider}]`")
            && body.contains("o.textContent = modelOptionLabel(m)"),
        "model choices show their provider next to the model name"
    );
    assert!(
        body.contains("function modelProviderLocked(provider)")
            && body.contains("o.disabled = locked")
            && body.contains("Create a new thread to use"),
        "provider-bound threads gray out models from other providers"
    );
    assert!(
        body.contains("if (state.threadReadOnly) return false;"),
        "read-only threads unlock the picker so a replacement provider can be selected"
    );
    assert!(
        body.contains("state.threadReadOnly = true;") && body.contains("thread_read_only"),
        "the thread_read_only warning marks the thread read-only in client state"
    );
    assert!(
        body.contains("const UNREPORTED_ATTRIBUTION = \"unknown\";")
            && body.contains("function knownModel(value)")
            && body.contains("function knownMode(value)"),
        "the client rejects unreported model/mode attribution at its boundary"
    );
    assert!(
        body.contains("(model unreported)"),
        "a thread whose provider never named a model says so instead of showing the project default"
    );
    assert!(
        body.contains("!knownMode(payload.mode) && !attributionIsUnreported(payload.mode)"),
        "an unreported mode must not make the client discard the whole thread projection"
    );
    assert!(
        body.contains("Thread resumed under provider"),
        "a confirmed provider switch clears the read-only state and announces the new provider"
    );
    assert!(
        body.contains("id=\"readOnlyBanner\"") && body.contains("function updateReadOnlyBanner"),
        "read-only threads show a persistent banner instead of only a transient toast"
    );
    assert!(
        body.contains("Read-only thread — pick a model above to reactivate it."),
        "the composer is disabled with an actionable placeholder on read-only threads"
    );
    assert!(
        body.contains("pendingMetadataActions:new Map()")
            && body.contains("finishMetadataAction(msg.request_id);")
            && body.contains("case \"thread_metadata_result\":"),
        "metadata controls keep pending display separate and settle it by request id"
    );
    assert!(
        body.contains("id=\"compactBtn\"")
            && body.contains("function compactContext")
            && body.contains("type:\"compact_context\", thread_id: state.threadId")
            && body.contains("state.compactPending ? \"Compacting")
            && body.contains("msg.action===\"compact_context\""),
        "context menu exposes a manual context compaction action with pending/error recovery"
    );
    assert!(
        body.contains("function renderUsageMenu")
            && body.contains("Current Context")
            && body.contains("Cumulative Tokens"),
        "context menu renders context occupancy and cumulative token totals"
    );
    assert!(
        body.contains("state.tokenLedger = led && led.total ? led : null")
            && body.contains("renderTokenStats(state.tokenLedger)"),
        "token updates populate the context usage menu"
    );
    assert!(
        !body.contains("id=\"ctxTokens\"") && !body.contains("$(\"ctxTokens\")"),
        "cumulative token totals are not rendered as a permanent right-column section"
    );
    assert!(
        body.contains("id=\"settingsBtn\"")
            && body.contains("id=\"settingsMenu\"")
            && body.contains("id=\"appearanceSel\"")
            && body.contains("function toggleSettingsMenu"),
        "appearance is exposed from the sidebar settings popover"
    );
    assert!(
        body.contains("PROJECT_COLLAPSE_KEY = \"giskard.collapsedProjects\"")
            && body.contains("collapsedProjects:new Set(loadCollapsedProjects())")
            && body.contains("className = \"project-toggle\"")
            && body.contains("aria-expanded")
            && body.contains("setProjectCollapsed(p.id, !state.collapsedProjects.has(p.id))")
            && body.contains(".project-threads[hidden]")
            && body.contains("localStorage.setItem(PROJECT_COLLAPSE_KEY"),
        "project rows can collapse and persist their thread-list visibility"
    );
    assert!(
        body.contains("className = \"project-menu-btn\"")
            && body.contains("Remove project")
            && body.contains("Remove project from Giskard?")
            && body.contains("Your source directory will not be touched:")
            && body.contains("Remove from Giskard")
            && body.contains(
                "including\n          its saved threads, transcripts, and project metadata"
            )
            && body.contains("openRemoveProjectModal(p)")
            && body.contains("api(\"DELETE\", `/api/projects/${project.id}`)")
            && body.contains("Project removed from Giskard.")
            && body.contains("function clearProjectView(pid)")
            && body.contains("clearStoredLastThreadForProject(pid)")
            && body.contains("querySelectorAll(\".thread-menu, .project-menu\")"),
        "project rows expose a remove action with source-directory-safe confirmation"
    );
    let remove_thread_confirm = between(
        &body,
        "$(\"removeThreadConfirm\").onclick = async () => {",
        "function clearThreadView",
    );
    assert!(
        body.contains("function threadDescendantIds(pid, tid)")
           && body.contains("linked sub-agent thread")
           && body.contains("all corresponding harness threads")
           && body.contains("This cannot be undone")
           // The DELETE is accepted (202) once the preflight passed; the cascade runs on the
           // server and the row reports it, so the card closes and the deleted active view drops
           // into a fresh draft in the same project right away.
           && remove_thread_confirm.contains("rememberThreadDeletion(pid, {")
           && remove_thread_confirm.contains("void loadThreads(pid)")
           && remove_thread_confirm.contains("deletedIds.has(activeThread)")
           && remove_thread_confirm.contains("openDraftThread(pid)")
           && !remove_thread_confirm.contains("clearThreadView("),
        "thread deletion warns about and lands on a draft in the same project"
    );
    assert!(
        body.contains("function handleThreadDeletionProgress(msg)")
            && body.contains("msg.type === \"thread_deletion_progress\"")
            && body.contains("function deletingThreadRow(pid, t, deletion)")
            && body.contains("role\", \"progressbar\"")
            && body.contains("/deletion/cancel`")
            && body.contains("api(\"DELETE\", `/api/projects/${pid}/threads/${t.id}/deletion`)")
            && body.contains("function applyThreadDeletionToRow(row, deletion)")
            && body.contains("function threadDeletionWatchdogTick()")
            && body.contains("function threadDeletionPollTick()")
            && body.contains(".thread-row.deleting { flex-wrap:wrap; }")
            && body.contains(".thread-deletion-fill"),
        "a background thread deletion shows a progress bar in its sidebar row, can be cancelled, \
         and is resynced rather than declared dead when its messages stop"
    );
    assert!(
        body.contains("overflow:visible")
            && body.contains("z-index:40")
            && body.contains("z-index:70"),
        "settings popover is not clipped behind the thread column"
    );
    assert!(
        body.contains("grid-template-columns:var(--col-left,260px) 6px minmax(360px,1fr)")
            && !body.contains("id=\"resizeRight\"")
            && !body.contains("id=\"btnInfo\"")
            && !body.contains("col ctx")
            && !body.contains("drawer-right")
            && !body.contains("giskard.colRight"),
        "the permanent right column and right mobile drawer are removed"
    );
    assert!(
        body.contains("scrollbar-color:var(--scroll-thumb) var(--scroll-track)")
            && body.contains("scrollbar-gutter:stable")
            && body.contains("#transcript::-webkit-scrollbar")
            && body.contains("#transcript::-webkit-scrollbar-thumb:hover")
            && body.matches("--scroll-track:#").count() >= 4
            && body.matches("--scroll-thumb:#").count() >= 4
            && body.matches("--scroll-thumb-hover:#").count() >= 4
            && !body.contains("body::-webkit-scrollbar")
            && !body.contains("*::-webkit-scrollbar"),
        "the transcript scrollbar is scoped and appearance-aware"
    );
    assert!(
        body.contains("function renderDraftPlaceholder")
            && body.contains("renderDraftPlaceholder();")
            && body.contains("draft-empty-title")
            && body.contains(".draft-empty {"),
        "an unsent draft thread shows an explainer in the empty transcript instead of a blank view"
    );
    assert!(
        between(&body, "async function startDraftThread", "api(\"POST\"")
            .contains("$(\"transcript\").innerHTML = \"\";"),
        "sending the first message clears the draft placeholder before the user row is appended"
    );
    assert!(
        body.contains(
            "const appliesBootstrap = Object.prototype.hasOwnProperty.call(s, \"active_turn\");"
        ) && body.contains("const shouldResetTranscript = appliesBootstrap &&")
            && body.contains("if (appliesBootstrap) {")
            && body
                .contains("if (shouldResetTranscript) resetTranscriptForAuthoritativeSnapshot();"),
        "UI only clears the transcript for initial snapshots or subscribe resyncs"
    );
    assert!(
        body.contains("function resetTranscriptForAuthoritativeSnapshot()")
            && body.contains("state.pendingInputs.clear();")
            && body.contains("state.oldestTurnId = null")
            && body.contains("state.hasMoreHistory = false")
            && body.contains("setTurnActive(false);"),
        "subscribe resync clears transient browser-only state before replaying history"
    );
    assert!(
        body.contains("beginRenameThread(el, pid, t.id)"),
        "thread rename starts from the sidebar row title next to the actions menu"
    );
    assert!(
        body.contains("`/api/projects/${pid}/threads/${tid}/title`"),
        "thread rename is persisted through the server API"
    );
    assert!(
        body.contains("const reconciled = applyThreadSummary(pid, updated);"),
        "rename responses enter the revisioned summary reconciler"
    );
    assert!(
        body.contains(
            "if (result.commonValueChanged || result.equalRevision) syncDerivedThreadCommon(result.threadId);"
        ),
        "thread detail updates derive sidebar and header titles from one authority"
    );
    assert!(
        !body.contains(
            "// History now arrives separately via `history_page` (H6); clear the transcript ready for it.\n  $(\"transcript\").innerHTML=\"\";\n  resetRenderState();"
        ),
        "thread_state metadata broadcasts must not unconditionally clear the transcript"
    );
    assert!(
        body.contains("id=\"tasksBtn\"") && body.contains("id=\"tasksMenu\""),
        "thread header exposes a running-task summary button and menu"
    );
    assert!(
        body.contains("id=\"subagentsBtn\"") && body.contains("id=\"subagentsMenu\""),
        "thread header exposes a sub-agent monitor button and menu"
    );
    assert!(
        body.contains("function renderTasksButton")
            && body.contains("taskButtonState")
            && body.contains("$(\"tasksCount\").textContent = String(count)"),
        "task button shows the current running-task count and state"
    );
    assert!(
        body.contains("projectThreads:new Map()")
            && body.contains("function rememberProjectThreads(pid, threads")
            && body.contains("function isManagedSubagentThread(t, threads)")
            && body.contains("function subagentThreadsForActiveProject()")
            && body.contains("function renderSubagentsButton()"),
        "sub-agent monitor derives known child threads from project thread summaries"
    );
    assert!(
        body.contains("const rendered = new Set();")
            && body.contains("if (rendered.has(id)) return;")
            && body.contains("for (const t of threads) appendOne(t);"),
        "sidebar keeps rootless (cyclic/malformed) threads visible for repair instead of \
         dropping them"
    );
    assert!(
        remove_thread_confirm.contains("activeThread && sameProject && deletedIds.has(activeThread)")
            && body.contains("String(state.projectId || \"\") === String(pid)")
            // Descendants the client never listed are reconciled by the catalog: a thread that
            // vanishes from the authoritative list retires its view, locally-started deletions
            // silently.
            && body.contains("removedActiveThreadWasLocal = !!locallyDeletingThreadIds?.has(removedThreadId)"),
        "cascade delete clears the active view as soon as the deletion is accepted, scoped to the \
         deleted thread's project so unrelated views survive"
    );
    assert!(
        body.contains("function renderSubagentsMenu()")
            && body.contains("function renderSubagentCard(thread)")
            && body.contains("function subagentDisplayName(thread)")
            && body.contains("title.replace(/^Sub-agent:\\s*/i, \"\").trim()")
            && body.contains("data-subagent-thread-id")
            && body.contains("openThread(state.projectId, tid"),
        "sub-agent monitor renders child-thread cards that open the child transcript"
    );
    assert!(
        body.contains(".tasks-btn.state-idle")
            && body.contains(".tasks-btn.state-running")
            && body.contains(".tasks-btn.state-stopping"),
        "task button has distinct visual states for idle, running, and stop-requested tasks"
    );
    assert!(
        body.contains(".subagents-btn.state-idle")
            && body.contains(".subagents-btn.state-running")
            && body.contains(".subagent-card")
            && body.contains(".subagent-card-state.running"),
        "sub-agent monitor has button and card styling for idle/running states"
    );
    assert!(
        body.contains("function knownThreadMeta(tid)")
            && body.contains("const known = knownThreadMeta(tid);")
            && body.contains("if (!el) return known;"),
        "thread metadata falls back to the cached project thread lists, so managed sub-agents \
         (never rendered in the sidebar) can still be named and navigated to"
    );
    assert!(
        body.contains("function activityHostThreadId(tid)")
            && body.contains("function effectiveThreadActivity(tid, hosts)")
            && body.contains("function threadActivityRank(activity)")
            && body.contains("el.classList.toggle(\"activity-subagent\", visible && !!origin);"),
        "a hidden sub-agent's activity is hoisted onto the nearest visible ancestor row, ranked \
         so an approval is never masked by a merely-running thread"
    );
    assert!(
        body.contains("function waitingNotificationLabel(meta, tid)")
            && body.contains("`Giskard: sub-agent ${needed} needed`")
            && body.contains("await refreshKnownThreadLists();"),
        "an approval notification names the sub-agent and its parent, and clicking it refreshes \
         a stale thread list rather than dead-ending"
    );
    assert!(
        body.contains("function subagentSubtreeState(threadId)")
            && body.contains("if (activityWaitsOnUser(other)) waitingOnUser = true;")
            && body.contains("\"Waiting on you\"")
            && body.contains(".subagent-card.waiting")
            && body.contains(".subagents-btn.state-waiting")
            && body.contains(".subagent-card-state.waiting"),
        "a sub-agent waiting on an approval is visually distinct from one that is merely running, \
         tracked as its own flag because an approval also marks the turn active"
    );
    assert!(
        body.contains("answeredServerRequests:new Set()")
            && body.contains("for (const answered of (snap.answered_server_requests || []))")
            && body.contains("if (state.answeredServerRequests.has(id)) resolveServerRequest(id);"),
        "an answered server request is seeded from the reconnect snapshot before the accumulated \
         events replay, so the replayed ServerRequestReceived renders resolved instead of \
         re-prompting — a harness resolved event may be late or never arrive"
    );
    assert!(
        body.contains("msg.type === \"thread_runtime_overview\"")
            && body.contains("function handleThreadRuntimeOverview(overview)")
            && body.contains("source: \"runtime_overview\"")
            && body.contains("bootstrapNotifiedRequests:new Set()")
            && body.contains("function releaseWaitingNotificationClaim(notificationKey)"),
        "activity the client missed while disconnected is replayed on connect and repaints the \
         badge, but alerts at most once per page session — the 15s dedup window cannot answer \
         \"have we ever alerted for this?\", so a resuming laptop would otherwise re-alert for the \
         same blocked approval"
    );
    assert!(
        body.contains("const waiting = requests.find(request => !request.responding);")
            && !body.contains("!request.responding) || requests[0]"),
        "the overview lists pending and responding requests alike, so the waiting badge picks a \
         pending one and never falls back to a responding request — the user already answered \
         that one, and treating it as waiting would both misreport it and burn its one-shot \
         notification claim"
    );
    assert!(
        body.contains("if (!knownThreadMeta(tid)) noteUnresolvedThread(tid);")
            && body.contains("function noteUnresolvedThread(tid)")
            && body.contains("if (attempts >= STALE_THREAD_LIST_REFRESH_MAX_ATTEMPTS) return;")
            && body.contains("if (knownThreadMeta(tid)) staleThreadRefreshAttempts.delete(tid);"),
        "activity for a thread the browser has never listed (a just-materialized sub-agent) \
         refreshes the cached lists so it can be attributed, but a permanently unresolvable id \
         (say, trailing activity from a deleted thread) spends a bounded number of attempts \
         instead of re-fetching every project list for the rest of the turn"
    );
    assert!(
        body.contains("threadIndex:new Map()")
            && body.contains("function reindexProjectThreads(pid, threads)")
            && body.contains("const entry = state.threadIndex.get(key);"),
        "thread ids resolve through an index rather than scanning every project's list, because \
         hoisting resolves ids once per activity, per ancestor hop, and per sidebar row"
    );
    assert!(
        body.contains(
            "const { running, waitingOnUser, activity, origin } = subagentSubtreeState(thread.id);"
        ) && body.contains("? threadActivityTooltip(activity, origin)"),
        "a sub-agent card's summary comes from the same subtree activity that sets its state, so \
         a card reading \"Waiting on you\" because a descendant is blocked describes that \
         descendant instead of its own unrelated activity — and both come from one walk of the \
         activity map rather than one per question asked"
    );
    assert!(
        body.contains("function activityHostIndex()")
            && body.contains("const hosts = activityHostIndex();")
            && body.contains(
                "const host = hosts ? hosts.get(otherId) : activityHostThreadId(otherId);"
            ),
        "a full sidebar repaint resolves each activity's host row once instead of re-walking the \
         ownership chain for every row"
    );
    assert!(
        body.contains("function renderProjectThreads(pid) {")
            && body.contains("appendThreadRows(archivedBox, pid, archived);")
            && body.contains("syncActiveThreadHighlight();"),
        "reloading a project's threads re-derives the selection highlight, so a reload not driven \
         by opening a thread cannot leave the sidebar with nothing selected"
    );
    assert!(
        body.contains("const ARCHIVED_EXPAND_KEY = \"giskard.expandedArchivedProjects\";")
            && body.contains("label.textContent = `Archived (${archived.length})`;")
            && body.contains("const holdsActive = !!section.querySelector(\".thread.active\");")
            && body.contains(
                "setArchivedExpanded(pid, toggle.getAttribute(\"aria-expanded\") !== \"true\");"
            )
            && body.contains(
                "document.querySelectorAll(\".archived-section\").forEach(syncArchivedSection);"
            ),
        "a project's archived threads start folded under a counted header, remember an explicit \
         expansion, and unfold while the open thread is one of them; the header toggles from the \
         shown state, so collapsing a section the open thread holds open saves \"collapsed\""
    );
    assert!(
        body.contains("function renderTaskCards")
            && body.contains("renderTaskCards($(\"tasksCommandList\"), commandTasks")
            && body.contains("renderTaskCards($(\"tasksToolList\"), toolTasks"),
        "running-task cards render inside the task menu"
    );
    assert!(
        body.contains("tasks-section-title")
            && body.contains("Commands</div>")
            && body.contains("Tools</div>")
            && body.contains("No running commands.")
            && body.contains("No running tools."),
        "task menu separates running commands from running tools"
    );
    assert!(
        body.contains("const summaryHtml = count")
            && body.contains(": \"\";")
            && body.contains("${summaryHtml}"),
        "empty task menus should not duplicate the no-running-tasks empty state"
    );
    assert!(
        body.contains("taskGroupsById:new Map()")
            && body.contains("taskGroupsByItemId:new Map()")
            && body.contains("expandedTaskDetails:new Map()"),
        "UI tracks transcript task groups and selected task details by item id"
    );
    assert!(
        body.contains("function expandedTaskDetailIds")
            && body.contains("ids = new Set(ids ? [ids] : [])"),
        "task groups track a set of expanded task details per group"
    );
    assert!(
        body.contains("if (kind===\"tool_call\") msg.dataset.toolItemId = key")
            && body.contains("else msg.dataset.commandItemId = key"),
        "task groups give every nested task detail row a selectable item id"
    );
    assert!(
        body.contains("entry.append(row, msg)")
            && body.contains("group.list.append(entry)")
            && body.contains("item.entry.classList.toggle(\"expanded\""),
        "clicking a task summary expands the detail inline inside that task entry"
    );
    assert!(
        body.contains("if (detailIds.has(key))")
            && body.contains("detailIds.delete(key)")
            && body.contains("clearTaskSelection();"),
        "clicking an expanded task summary collapses that task detail again"
    );
    assert!(
        body.contains("head.title = \"Show or hide the task rows\"")
            && body.contains("head.setAttribute(\"aria-label\", \"Show or hide the task rows\")")
            && body.contains("if (state.expandedTaskGroups.has(groupId)) {")
            && body.contains("state.expandedTaskGroups.delete(groupId);")
            && body.contains("state.expandedTaskGroups.add(groupId);"),
        "the task group summary toggles the visibility of the task rows, not every row's detail"
    );
    let toggle_group = between(
        &body,
        "function toggleTaskGroup(",
        "function taskVisualStateFromElement(",
    );
    assert!(
        !toggle_group.contains("detailIds"),
        "toggling a task group's row visibility preserves each row's expanded detail state"
    );
    assert!(
        toggle_group.contains("state.selectedCommandId = null;")
            && toggle_group.contains("renderRunningCommands();"),
        "collapsing a task group clears the selected row and refreshes the running-task panel"
    );
    let wire_group_item = between(
        &body,
        "function wireTaskGroupItemRow(row, groupId, itemId)",
        "function selectTaskGroupItem(groupId, itemId)",
    );
    assert!(
        body.contains("wireTaskGroupItemRow(row, group.id, key)")
            && wire_group_item.contains("selectTaskGroupItem(groupId, key);")
            && !wire_group_item.contains("selectCommand(key);"),
        "in-thread task summary clicks toggle inline details without scrolling the transcript, \
         including after item-id migration"
    );
    assert!(
        body.contains(".task-group-body { white-space:normal; font-size:12px; }")
            && body.contains(".task-group-item-status { color:var(--muted); font-size:11px;")
            && body.contains(".task-group-entry > .msg .role { font-size:10px; }"),
        "task group summaries and details use tighter typography than normal transcript rows"
    );
    assert!(
        body.contains(".task-group-list[hidden] { display:none; }"),
        "collapsing a task group actually hides its rows (the flex display must not defeat [hidden])"
    );
    assert!(
        body.contains("function appendBubble")
            && body.contains("function bubble(cls, role)")
            && body.contains("breakTaskGroup();")
            && body.contains("function taskBubble"),
        "normal transcript rows close active task groups while task rows append inside them"
    );
    assert!(
        body.contains("if (allTerminal) state.expandedTaskGroups.delete(group.id)")
            && body.contains("else state.expandedTaskGroups.add(group.id)")
            && body.contains("manuallyToggledTaskGroups"),
        "task groups auto-expand while running and auto-collapse after terminal states"
    );
    assert!(
        body.contains(
            "taskBubble(key, \"command_execution\", \"cmd running-command\", \"command\")"
        ) && body.contains(
            "taskBubble(key, \"tool_call\", \"tool running-tool state-running\", \"tool\")"
        ),
        "live command and tool starts render inside transcript task groups"
    );
    assert!(
        body.contains("? taskBubble(key, p.kind, classForPayload(p), roleForPayload(p))")
            && body.contains("isTaskPayloadKind(p.kind)"),
        "persisted command/tool items are grouped even when they are singletons"
    );
    assert!(
        body.contains("expandedTaskDetailIds(group.id).add(key)")
            && body.contains("(task ? task.entry : msg).scrollIntoView"),
        "header task-menu selection expands inline detail before scrolling to the task entry"
    );
    assert!(
        body.contains("const prevTaskGroup = state.activeTaskGroup")
            && body.contains("state.activeTaskGroup = prevTaskGroup")
            && body.contains("active.el.parentElement === target")
            && body.contains("function renderPersistedTurn(turn) {\n  breakTaskGroup();"),
        "history rendering preserves live grouping state and breaks groups at turn boundaries"
    );
    let running_snapshot = between(
        &body,
        "function renderRunningCommandSnapshot(commands) {",
        "function renderRunningCommands() {",
    );
    assert!(
        !running_snapshot.contains("renderItemBody")
            && !running_snapshot.contains("state.streamElsByItemId.set"),
        "running task snapshots are menu-only and never synthesize transcript rows"
    );
    assert!(
        !body.contains("id=\"ctxCommands\""),
        "running tasks are not rendered as a permanent right-column section"
    );
    assert!(
        body.contains("case \"running_tasks\""),
        "UI consumes server-owned running task snapshots"
    );
    assert!(
        body.contains("taskTitleText") && body.contains("cmd.kind === \"tool\""),
        "UI shows tool calls as running tasks alongside commands"
    );
    assert!(
        body.contains("function stopTask"),
        "UI can stop a running task (command terminate or tool turn-interrupt)"
    );
    assert!(
        body.contains("commandBodyElsByItemId"),
        "UI tracks running command transcript rows after finalization"
    );
    assert!(
        body.contains("commandIsRunningStatus"),
        "UI keeps in-progress completed command items visible"
    );
    assert!(
        body.contains("setInterval(updateRunningCommandDurations, 1000)"),
        "UI refreshes running command durations once per second"
    );
    assert!(
        body.contains("terminalCommandStatus"),
        "UI renders terminal command status with elapsed duration"
    );
    assert!(
        body.contains("commandStopRequestedByItemId"),
        "UI remembers stop requests until terminal command status arrives"
    );
    assert!(
        body.contains("stop requested after"),
        "UI labels pending command termination as a stop request"
    );
    assert!(
        body.contains("(stop requested)"),
        "UI annotates terminal command status after a stop request"
    );
    assert!(
        body.contains("No longer tracked"),
        "UI labels a command the harness reports as `unknown`"
    );
    assert!(
        !body.contains("terminatedByUser && p.status"),
        "UI must not rewrite successful terminal status to terminated"
    );
    assert!(
        body.contains("commandVisualStateFromStatus"),
        "UI maps command statuses to visual states"
    );
    assert!(
        body.contains("commandStateSymbol"),
        "UI renders command state symbols"
    );
    assert!(
        body.contains("cmd-symbol"),
        "UI includes a non-color command state cue"
    );
    assert!(
        body.contains("state-running"),
        "UI styles running command state"
    );
    assert!(
        body.contains("state-succeeded"),
        "UI styles succeeded command state"
    );
    assert!(
        body.contains("state-failed"),
        "UI styles failed command state"
    );
    assert!(
        body.contains("state-terminated"),
        "UI styles terminated command state"
    );
    assert!(
        body.contains("s===\"completed\" || s===\"succeeded\" || s===\"success\""),
        "UI maps successful command statuses to succeeded state"
    );
    assert!(
        body.contains("s===\"failed\" || s===\"error\""),
        "UI maps failed command statuses to failed state"
    );
    assert!(
        body.contains("s===\"terminated\" || s===\"declined\""),
        "UI maps terminated and declined command statuses to terminated state"
    );
    assert!(
        body.contains("if (stateName===\"succeeded\") return \"✓\""),
        "UI renders the succeeded command symbol"
    );
    assert!(
        body.contains("if (stateName===\"failed\") return \"✕\""),
        "UI renders the failed command symbol"
    );
    assert!(
        body.contains("if (stateName===\"terminated\") return \"■\""),
        "UI renders the terminated command symbol"
    );
    assert!(
        body.contains("return \"●\""),
        "UI renders the running command symbol"
    );
    assert!(
        !body.contains(".cmd-status::before"),
        "command state symbols are DOM content, not CSS-only decoration"
    );
    assert!(
        body.contains("startedAtMs"),
        "UI tracks command start timestamps for elapsed duration"
    );
    assert!(
        body.contains("selectCommand"),
        "running command summary can select transcript command rows"
    );
    assert!(
        body.contains("type:\"terminate_command\""),
        "running command controls send terminate requests"
    );
    assert!(
        body.contains("running-command"),
        "transcript command rows expose running command state"
    );
    assert!(
        body.contains("function scheduleWsReconnect(reason)")
            && body.contains("WS_RECONNECT_BASE_MS")
            && body.contains("WS_RECONNECT_MAX_MS"),
        "UI reconnects the WebSocket with bounded backoff"
    );
    assert!(
        body.contains("visibilitychange")
            && body.contains("window.addEventListener(\"online\"")
            && body.contains("window.addEventListener(\"offline\""),
        "UI reconnects on tab focus and network recovery"
    );
    assert!(
        body.contains("id=\"wsStatusBadge\"")
            && body.contains("function renderWsStatus()")
            && body.contains("state-reconnecting")
            && body.contains("state-draft")
            && body.contains("case \"draft\": return \"Draft\"")
            && body.contains("el.hidden = !state.threadId && !isDraftThread()"),
        "UI exposes persistent connection status without toast spam"
    );
    assert!(
        body.contains("setWsStatus(\"draft\", \"Draft thread. Send a message to create it.\")"),
        "draft threads use a neutral status rather than disconnected"
    );
    assert!(
        body.contains("header.thr button.badge:disabled"),
        "disabled header buttons share the same muted style"
    );
    assert!(
        body.contains("Connecting to agent"),
        "UI exposes WS connecting state"
    );
    assert!(
        body.contains("Reconnecting to agent"),
        "UI exposes WS reconnecting state"
    );
    assert!(
        body.contains("const attachmentsLoading = pendingAttachmentOperationCount() > 0")
            && body.contains("const steering = state.activeTurn && !draft")
            && body.contains("? readOnly || !canSteer || !state.currentRenderTurnId")
            && body.contains("readOnly || state.updateRequired || state.uiVersionCheckPending ||")
            && body.contains("attachmentsLoading || modelUnresolved || nothingToSend ||")
            && body.contains("!hasThreadSurface || (!ready && !draft)")
            && body.contains("if (isDraftThread()) {")
            && body.contains("startDraftThread(text, attachments);")
            && body.contains("const { appStatus, sequence } = await fetchAppStatus();")
            && body.contains("state.draftThread !== draft"),
        "UI allows draft first sends without a WebSocket, blocks existing-thread sends until open, \
         rejects stale draft sends, and blocks sends on read-only threads"
    );
    assert!(
        body.contains("inputDrafts:new Map()")
            && body.contains("function composerDraftKey()")
            && body.contains("return `thread:${state.threadId}`")
            && body.contains("return `draft:${state.draftThread.projectId}`")
            && body.contains("function saveComposerDraft()")
            && body.contains("function restoreComposerDraft()")
            && body.contains("$(\"input\").addEventListener(\"input\", () => {")
            && body.contains("  saveComposerDraft();"),
        "pending composer text is kept per existing thread and per project draft"
    );
    assert!(
        body.contains(
            "state.awaitingIncrementalResync = true;\n      state.awaitingThreadResync = false;"
        ) && body.contains("send({ type:\"subscribe\", thread_id: state.threadId, since: state.newestPersistedTurnId });")
            && body.contains("recordReconnectDiagnostic(ws, \"ws_subscribe_sent\", { mode:\"incremental\", sent });")
            && body.contains("state.awaitingThreadResync = true;\n      state.awaitingIncrementalResync = false;")
            && body.contains("send({ type:\"subscribe\", thread_id: state.threadId });")
            && body.contains("recordReconnectDiagnostic(ws, \"ws_subscribe_sent\", { mode:\"full\", sent });")
            && body.contains("awaitingThreadResync:false")
            && body.contains("awaitingIncrementalResync:false"),
        "reconnect asks for an incremental delta when it has a cursor, else a full authoritative resync"
    );
    assert!(
        body.contains("const WS_BACKGROUND_CLOSE_GRACE_MS = 10000")
            && body.contains(
                "ws._giskardBackgroundedAt = document.visibilityState === \"hidden\" ? Date.now() : 0"
            )
            && body.contains("if (state.ws) state.ws._giskardBackgroundedAt = Date.now()")
            && body.contains("state.ws._giskardResumedAt = Date.now()")
            && body.contains(
                "Date.now() - resumedAt < WS_BACKGROUND_CLOSE_GRACE_MS"
            ),
        "recently backgrounded sockets do not toast for lifecycle disconnects on resume"
    );
    let onerror_start = body
        .find("ws.onerror = () => {")
        .expect("websocket onerror handler exists");
    let onclose_start = body
        .find("ws.onclose = (ev) => {")
        .expect("websocket onclose handler exists");
    let onerror = &body[onerror_start..onclose_start];
    assert!(
        onerror.contains("recordWsProblem(\"WebSocket connection failed. Reconnecting...\")")
            && !onerror.contains("surfaceWsProblem"),
        "websocket onerror updates status without directly emitting a notice"
    );
    assert!(onerror.contains("recordReconnectDiagnostic(ws, \"ws_socket_error\""));
    assert!(
        body.contains("surfaceWsProblem(message, \"warning\")")
            && body.contains("abnormalForegroundClose"),
        "foreground connection failures remain visible from the close path"
    );
    assert!(
        body.contains("Invalid WebSocket message from server"),
        "UI surfaces malformed WS frames"
    );
    assert!(
        body.contains("renderedHarnessItemIds"),
        "UI de-duplicates rendered harness items"
    );
    assert!(
        body.contains("streamElsByItemId"),
        "UI tracks streamed items independently"
    );
    assert!(
        body.contains("renderedItemIds"),
        "UI de-duplicates completed items by Giskard item id"
    );
    assert!(
        body.contains("finalizeStreamedItem"),
        "UI finalizes streamed agent messages instead of duplicating them"
    );
    assert!(
        body.contains("hasVisiblePayload"),
        "UI has an explicit visibility gate for transcript items"
    );
    assert!(
        body.contains("p.kind===\"file_change\""),
        "UI has explicit file-change transcript handling"
    );
    assert!(
        body.contains("renderFileChange"),
        "UI renders file-change items"
    );
    assert!(
        body.contains("mergeFileChangeWithPrevious")
            && body.contains("mergeFileChangePayload")
            && body.contains("body.parentElement._fileChangePayload"),
        "UI merges consecutive file-change transcript rows"
    );
    assert!(
        body.contains("file-change-status")
            && body.contains("status.className = \"badge file-change-status\"")
            && body.contains("status.textContent = c.status")
            && body.contains("status:(c && c.status) || (p && p.status)")
            && !body.contains("status:p && p.status")
            && !body.contains("status:incoming.status || current.status")
            && !body.contains("status.textContent = \"status: \" + c.status")
            && !body.contains("status.textContent = \"status: \" + normalized.status"),
        "UI renders file-change statuses as per-entry badges"
    );
    assert!(
        body.contains("openDiffOverlay")
            && body.contains("diff-open")
            && body.contains("parseUnifiedDiff")
            && body.contains("renderDiffRows")
            && body.contains("diff-line-nos")
            // The diff is laid out directly rather than wrapped in a fence and sent to the
            // markdown renderer, so no code block and no round trip.
            && !body.contains("markdownCodeFence"),
        "UI opens file-change diffs in the diff overlay, rendered as source"
    );
    assert!(
        body.contains("c.diff && c.diff.available === false")
            && body.contains("gone.textContent = \"Diff unavailable\"")
            && body.contains("gone.className = \"muted diff-unavailable\""),
        "UI says a file change's diff is unavailable instead of offering a button that opens \
         nothing"
    );
    assert!(
        body.contains("openCapturedDiff(")
            && body.contains("rowAdvertisesCapturedDiff(sourceRow, diffId)")
            && body.contains(
                "/turns/${encodeURIComponent(turnId)}/diffs/${encodeURIComponent(diffId)}"
            )
            && body.contains("token !== state.diffSelectionToken")
            && body.contains("e.status === 409"),
        "UI lazily fetches captured diffs and rejects stale or superseded responses"
    );
    assert!(
        body.contains("renderToolBody"),
        "UI renders tool-call items"
    );
    assert!(
        body.contains("toolPayloadsByItemId"),
        "UI tracks tool-call payloads by item"
    );
    assert!(
        body.contains(".msg.tool.state-succeeded") && body.contains(".msg.tool.state-failed"),
        "UI styles succeeded and failed tool-call rows distinctly"
    );
    assert!(
        body.contains("function toolVisualStateFromStatus")
            && body.contains("if (error) return \"failed\"")
            && body.contains("if (s===\"completed\" || s===\"succeeded\" || s===\"success\") return \"succeeded\"")
            && body.contains("if (s===\"failed\" || s===\"error\") return \"failed\""),
        "UI maps tool-call success and failure statuses to distinct visual states"
    );
    assert!(
        body.contains("toolStatusLabel(p.status, p.error, p.duration_ms, msg, stateName)")
            && body.contains("terminalCommandStatus(error && !status ? \"failed\" : status"),
        "tool-call rows use the same terminal status wording as command rows"
    );
    assert!(
        body.contains("meta.className = \"meta cmd-meta\"")
            && body
                .contains("appendCommandMetaPart(meta, commandStatusNode(statusLabel, stateName))"),
        "tool-call status is rendered in the same meta row position as command status"
    );
    assert!(
        body.contains("if (body && payload && commandIsRunningStatus(payload.status)) renderItemBody(body, payload)"),
        "running tool-call transcript durations refresh on the shared running-task timer"
    );
    assert!(
        !body.contains("wireToolRowToggle") && !body.contains("toggleToolOutput"),
        "the tool input/output row no longer carries a collapse toggle"
    );
    assert!(
        !body.contains("expandedToolOutputs") && !body.contains("manuallyToggledToolOutputs"),
        "tool input/output expansion state is no longer tracked"
    );
    assert!(
        body.contains("Tool data · ${commandOutputStatsLabel(stats, phase)}")
            && body.contains(
                "Output · ${formatBytes(descriptorNumber(descriptor, \"serialized_bytes\", 0))}"
            ),
        "tool rows summarize inline data and addressable completed output"
    );
    assert!(
        !body.contains("tool-io-toggle"),
        "tool-call input/output must not use a separate toggle button"
    );
    assert!(
        body.contains("startToolCall"),
        "UI renders pending tool-call starts before completion"
    );
    assert!(
        body.contains("ev.item.kind===\"tool_call\" && ev.item.tool"),
        "UI recognizes tool-call start metadata"
    );
    assert!(
        body.contains("appendToolProgress"),
        "UI appends tool progress deltas to the pending tool row"
    );
    assert!(
        body.contains("payload.output = current ? current + \"\\n\" + chunk : chunk")
            && body.contains("renderItemBody(body, payload)"),
        "UI preserves tool progress through collapsed-row re-renders"
    );
    assert!(
        body.contains("resetTerminatingToolTasks"),
        "failed tool-task interrupts roll back the stop-request state"
    );
    assert!(
        body.contains("toolVisualStateFromStatus"),
        "UI gives tool-call rows lifecycle state styling"
    );
    assert!(
        body.contains("renderActivity"),
        "UI renders generic activity items"
    );
    assert!(
        body.contains("function subagentLinkInfo")
            && body.contains("function attachSubagentLinkActions")
            && body.contains("function openSubagentThreadFromActivity")
            && body.contains("function subagentActivityItemId")
            && body.contains("btn.dataset.linkItemId = itemId")
            && body.contains("/subagent-links/${itemId}/open")
            && !body.contains("link.harness_thread_id")
            && !body.contains("subagent_action:info.kind")
            && !body.contains("subagent_status:info.status")
            && !body.contains("subagent_message:info.message")
            && !body.contains("function autoImportSubagentThread")
            && body.contains("Open linked thread"),
        "UI opens harness-neutral sub-agent links through trusted item coordinates"
    );
    assert!(
        body.contains("!isManagedSubagentThread(t, renderedThreads)")
            && body.contains("subagent-open-btn"),
        "UI hides valid managed sub-agents while keeping malformed graphs recoverable"
    );
    assert!(
        body.contains("function isImageViewActivity")
            && body.contains("p.title === \"Image viewed\"")
            && body.contains("function renderImageViewActivity")
            && body.contains("threadFileUrl(\"image\", path)")
            && body.contains("activity-image-preview"),
        "UI renders ImageView activity rows as inline image previews"
    );
    assert!(
        body.contains("function planFromActivity")
            && body.contains("completed:\"done\", inProgress:\"doing\", pending:\"todo\"")
            && body.contains("class=\"plan-step"),
        "plan steps are detected by shape and rendered as a status checklist"
    );
    assert!(
        body.contains("id=\"planCard\"")
            && body.contains("function renderPlanCard")
            && body.contains("if (isPlanItem(item)) {")
            && body.contains("if (!fromHistory) updatePlanCard(item);"),
        "plan updates drive a card above the composer instead of a transcript row"
    );
    assert!(
        body.contains("function currentPlanStepIndex")
            && body.contains("`${idx + 1}/${steps.length}`")
            && body.contains("planCardCurrent")
            && body.contains("if (!plan || idx === null) { card.hidden = true; return; }"),
        "collapsed plan card shows current/total and the current step, and hides when finished"
    );
    assert!(
        body.contains("clearPlanCard();   // the plan ends with its turn")
            && body.contains("clearPlanCard();   // a new turn starts a fresh plan"),
        "the plan card is cleared when the turn starts and ends"
    );
    assert!(
        body.contains("visibleActivityMetadata")
            && body.contains("if (isContextCompactionPayload(p)) return null"),
        "UI hides protocol-only context compaction metadata from old persisted activity rows"
    );
    assert!(
        body.contains("/threads/${threadId}/linkify"),
        "UI calls the server-side path linkifier"
    );
    assert!(
        body.contains("renderCommandOutputBlock"),
        "UI renders command output through the collapsible output block"
    );
    assert!(
        body.contains("second collapse level"),
        "command output has no second collapse level; the snippet shows whenever the row is visible"
    );
    assert!(
        body.contains("inlineOutputPreview"),
        "command output is shown as a bounded latest-lines preview inline"
    );
    assert!(
        body.contains("INLINE_PREVIEW_LINES"),
        "UI has a line threshold for the inline output preview"
    );
    assert!(
        !body.contains("toggleCommandOutput") && !body.contains("wireCommandRowToggle"),
        "the command output row no longer carries a collapse toggle"
    );
    assert!(
        !body.contains("expandedCommandOutputs") && !body.contains("manuallyToggledCommandOutputs"),
        "command output expansion state is no longer tracked"
    );
    assert!(
        !body.contains("cmd-toggle"),
        "command output must not use a separate arrow-style toggle button"
    );
    assert!(
        body.contains("grid-template-columns:78px minmax(0,1fr)"),
        "IDE transcript grid cannot be widened by command output"
    );
    assert!(
        body.contains("grid-template-columns:66px minmax(0,1fr)"),
        "terminal transcript grid cannot be widened by command output"
    );
    assert!(
        body.contains("overflow-x:hidden"),
        "the transcript column suppresses horizontal overflow"
    );
    assert!(
        body.contains("overflow-wrap:anywhere"),
        "long command output can wrap instead of widening the row"
    );
    assert!(
        body.contains("`Output · ${label}`"),
        "visible command rows summarize their output with line/byte stats"
    );
    assert!(
        body.contains("if (opts.linkify) renderLinkedText(out, preview.text)"),
        "UI linkifies the command output preview only when the output block is expanded"
    );
    assert!(
        body.contains("makeOutputOverlayButton") && body.contains("openOutputOverlay"),
        "command/tool rows expose an affordance to open full output in the overlay card"
    );
    assert!(
        body.contains("LIVE_OUTPUT_TRUNCATED_MARKER") && body.contains("output-overlay-banner"),
        "the output overlay flags reconnect-truncated snapshots with a visible banner"
    );
    assert!(
        body.contains("No data available.") && body.contains("No output to show."),
        "the output overlay handles a missing item with an empty-state message"
    );
    assert!(
        body.contains("Waiting for output…") && body.contains("No output."),
        "the output overlay distinguishes a running item awaiting output from an empty one"
    );
    assert!(
        body.contains("requestAnimationFrame") && body.contains("cancelOutputOverlayRefresh"),
        "streaming overlay refreshes are coalesced to one repaint per frame"
    );
    let task_snapshot = between(
        &body,
        "function renderRunningCommandSnapshot(commands) {",
        "function renderRunningCommands() {",
    );
    assert!(
        body.contains("function mergeRunningOutput(prev, next)")
            && body.contains("return prev.length >= next.length ? prev : next;")
            && !task_snapshot.contains("mergeRunningOutput")
            && !task_snapshot.contains("info.output"),
        "task snapshots never merge output into the event-owned running command"
    );
    assert!(
        body.contains("renderMarkdown(body, p.kind===\"reasoning\" ? msg.dataset.copyText"),
        "UI renders completed agent/reasoning text as Markdown through the server"
    );
    assert!(
        body.contains("p.kind===\"agent_message\" || p.kind===\"user_message\"")
            && !body.contains("if (p.kind===\"user_message\") body.textContent"),
        "user messages render as Markdown like agent text, not as plain text"
    );
    assert!(
        body.contains("/threads/${threadId}/render`, { text }"),
        "UI requests server-rendered Markdown for agent text"
    );
    assert!(
        body.contains(
            "if (!preservesUserInputDisplay(body)) renderItemBodyForItem(body, item, turnId);"
        ),
        "completed optimistic user messages must use the Markdown rendering path"
    );
    let append_stream = between(
        &body,
        "function appendStream(turnId, text, itemId, deltaType) {",
        "function finalizeStreamedItem(item, turnId) {",
    );
    assert!(
        append_stream
            .contains("let body = key ? state.streamElsByItemId.get(key) : state.streamEl;")
            && !append_stream.contains("state.streamElsByItemId.get(key) || state.streamEl"),
        "identified streamed items must not share the global fallback row"
    );
    let live_replay = between(
        &body,
        "function renderLiveTurnSnapshot(snap) {",
        "function transcriptShouldStickToBottom() {",
    );
    assert!(
        live_replay.contains("try {\n    state.replayingLiveSnapshot = true;")
            && live_replay.contains("} finally {\n    state.replayingLiveSnapshot = false;")
            && live_replay.contains("  if (stick) scrollTranscriptToBottom();\n}"),
        "a live snapshot replay suppresses per-event scrolling inside a try whose finally clears \
         the flag, then scrolls once, and only for a reader who was following the bottom"
    );
    assert_order(
        live_replay,
        "const stick = state.resyncStickBottom || transcriptShouldStickToBottom();",
        "reconcileInFlightTurn();",
    );
    assert!(
        live_replay.contains("state.replayStickBottom = stick;"),
        "replayed rows take the measured follow state instead of assuming the reader follows"
    );
    assert!(
        append_stream
            .contains("if (state.replayingLiveSnapshot) state.replayReasoningRows.add(row);")
            && live_replay.contains("applyReasoningRow(row, body.textContent);"),
        "a streaming reasoning note's summary is applied once after the replay, not per delta"
    );
    assert!(
        append_stream.contains(
            "if (!state.replayingLiveSnapshot) $(\"transcript\").scrollTop = $(\"transcript\").scrollHeight;"
        ),
        "a streamed delta does not force a layout per event while a snapshot replays"
    );
    assert!(
        body.contains("function wireCodeCopy")
            && body.contains("wireCodeCopy(el)")
            && body.contains(".code-block-head")
            && body.contains("code.textContent"),
        "rendered code blocks get a copy-to-clipboard button reading the raw source"
    );
    for code_rule in [".md pre code {", ".md .code-block pre code {"] {
        let rule = between(&body, code_rule, "}");
        assert!(
            rule.contains("min-width:max-content") && rule.contains("background:#0b0e13"),
            "markdown code (`{code_rule}`) carries the background and grows to the widest line, so \
             long lines that scroll horizontally stay on the dark background on mobile"
        );
    }
    assert!(
        body.contains("navigator.clipboard.writeText")
            && body.contains("document.execCommand(\"copy\")"),
        "clipboard copy has an async-API path with a legacy execCommand fallback"
    );
    assert!(
        body.contains("function attachRowCopy")
            && body.contains("btn.className = \"row-copy\"")
            && body.contains("el.dataset.copyText != null")
            && body.contains("msg.dataset.copyText = p.text"),
        "transcript rows get a copy button that prefers the raw message source"
    );
    assert!(
        body.contains("function revealRowCopy")
            && body.contains(".msg.copy-revealed")
            && body.contains("@media (hover:none)")
            && body.contains("@media (hover:hover)"),
        "the row copy button reveals on hover (pointer) and on tap (touch)"
    );
    assert!(
        body.contains("openCodeOverlay"),
        "UI opens a source overlay for linked paths"
    );
    assert!(
        body.contains("openCodeOverlay(value, targetLine)"),
        "UI passes linkified line targets into the source overlay"
    );
    assert!(
        body.contains("displayPathForWorkspace(c.path)")
            && body.contains("makePathLink(c.path || \"\", displayPathForWorkspace(c.path), null)"),
        "UI displays workspace-local file-change paths relatively while preserving source targets"
    );
    assert!(
        body.contains("return value === \"/\" ? value : value.replace")
            && body.contains("if (root === \"/\") return value.slice(1);"),
        "project-root path display keeps / as a valid root"
    );
    assert!(
        body.contains("$(\"codeOverlay\").dataset.projectId = state.projectId;")
            && body.contains("$(\"codeOverlay\").dataset.threadId = state.threadId;")
            && body.contains("overlayFileUrl(\"raw\", state.codePath)")
            && body.contains("overlayFileUrl(\"highlight\", path)")
            // The URL is built from the pinned pair, not from whatever is live now — reading either
            // half from `state` reintroduces the mismatch this exists to prevent.
            && {
                let helper = between(
                    &body,
                    "function overlayFileUrl(kind, path) {",
                    "async function openCodeOverlay",
                );
                helper.contains("${data.projectId}/threads/${data.threadId}")
                    && !helper.contains("state.")
            },
        "the source overlay pins the project and thread it opened for, so navigating away cannot \
         download or re-render the file under an identity it was never read from"
    );
    assert!(
        between(
            &body,
            "async function openThread(",
            "setActiveViewIdentity(pid, tid);"
        )
        .contains("closeCodeOverlay();")
            && between(
                &body,
                "function openDraftThread(pid) {",
                "setActiveViewIdentity(pid, null);"
            )
            .contains("closeCodeOverlay();"),
        "navigating to another thread closes the file view, which belongs to the thread it was \
         opened from"
    );
    assert!(
        body.contains("overlayFileUrl(\"highlight\""),
        "UI requests server-side syntax highlighted source"
    );
    assert!(
        body.contains("id=\"codeSourceToggle\"")
            && body.contains("function renderMarkdownCodeOverlay")
            && body.contains("function showSourceCodeOverlay")
            && body.contains("isMarkdownSourcePath(path, res.language)")
            && body.contains(
                "`/api/projects/${projectId}/threads/${threadId}/raw?path=${encodeURIComponent(path)}`"
            )
            && body.contains("/threads/${threadId}/render`, {")
            && body.contains(
                "showCodeOverlayWarning(\"Markdown preview unavailable; showing source.\")"
            )
            && body.contains(".code-overlay-warning"),
        "Markdown files in the source overlay render as Markdown with a source toggle and visible fallback"
    );
    assert!(
        body.contains("overlayFileUrl(\"raw\""),
        "UI exposes raw file downloads"
    );
    assert!(
        body.contains("threadFileUrl(\"image\""),
        "UI exposes confined image preview URLs"
    );
    assert!(
        body.contains("codeDownload"),
        "UI has a download button for source files"
    );
    assert!(
        body.contains("code-line-nos"),
        "UI renders source line numbers in the code overlay"
    );
    assert!(
        between(&body, ".code-source pre {", "}").contains("width:max-content")
            && between(&body, ".code-source pre {", "}").contains("min-width:100%"),
        "the source <pre> (which carries the syntax theme background inline) is sized directly to \
         the widest line, so the theme background follows a horizontally-scrolled long line \
         regardless of how the browser resolves grid track sizing"
    );
    assert!(
        between(&body, ".code-line-nos, .diff-gutters {", "}").contains("position:sticky")
            && between(&body, ".code-table {", "}").contains("width:max-content"),
        "the line-number gutters stay pinned while a long line scrolls sideways, and the table is \
         as wide as its widest line so the sticky gutters are never carried off with it"
    );
    assert!(
        body.contains("scrollToCodeLine"),
        "UI scrolls the code overlay to a requested line"
    );
    assert!(
        body.contains("view.clientHeight / 2"),
        "UI centers requested source lines in the code overlay"
    );
    assert!(
        body.contains("live_turn_snapshot"),
        "UI replays active-turn snapshots on reconnect"
    );
    assert!(
        body.contains("itemKindsByItemId"),
        "UI tracks item kinds for streamed deltas"
    );
    assert!(
        body.contains("addItem(ev.item, ev.turn)"),
        "UI renders completed events with full item metadata"
    );
    assert!(
        body.contains("addItem(it, turn.id, true)"),
        "UI replays persisted history with full item metadata"
    );
    assert!(
        body.contains("id=\"mcpBtn\""),
        "thread header exposes an MCP status/menu button"
    );
    assert!(
        body.contains("/mcp/reload"),
        "UI can request an MCP config reload"
    );
    assert!(
        body.contains("/mcp/oauth-login"),
        "UI can start MCP OAuth login when supported"
    );
    assert!(
        body.contains("renderMcpServerCard"),
        "UI renders per-server MCP details"
    );
    assert!(
        body.contains("mcpAuthTone"),
        "UI maps MCP auth status to visual state separately from server availability"
    );
    assert!(
        body.contains("No auth"),
        "Codex unsupported auth status is not shown as a failed MCP server"
    );
    assert!(
        body.contains("if (status === \"unknown\") return \"Unknown\";"),
        "Codex unknown auth status is rendered as a neutral MCP auth state"
    );
    assert!(
        body.contains("Resource templates"),
        "expanded MCP details label resource template lists"
    );
    assert!(
        body.contains("data-mcp-login"),
        "MCP servers that need auth render an authenticate action"
    );
    // Self-contained: no external script/style hosts. SVG XML namespaces are allowed to use
    // `http://` identifiers; asset-bearing `src`/`href` attributes must stay same-origin.
    assert!(!body.contains(r#"src="http"#), "no external script refs");
    assert!(
        !body.contains(r#"href="http"#),
        "no external stylesheet refs"
    );
    assert!(!body.contains("cdn"), "no CDN references");
}

#[test]
fn browser_has_no_model_list_outside_a_project() {
    let body = app_js();

    // There is no browser-side model list outside a project. A model belongs to a project's
    // catalog, which needs that project's harness, so nothing fetches models before one is open.
    assert!(
        !body.contains("state.globalModels") && !body.contains("/api/models/refresh"),
        "no no-project model list survives in the browser"
    );
    assert!(
        !body.contains("pmModel"),
        "the new-project modal does not ask for a model it has no catalog to offer"
    );

    // The draft's starting model comes from the project's catalog, never from a stored project
    // field: a remembered default is a copy of an older configuration that goes stale unseen.
    let settle = between(
        body,
        "function settleDraftModel(failure) {",
        "// Remember that the user",
    );
    assert!(
        settle.contains(
            "const group = state.models.filter(m => m.harness === state.projectHarness);"
        ) && settle.contains(
            "(restored || group.find(m => m.is_default) || group[0] || state.models[0] || null)"
        ) && settle.contains("draft.harness = chosen.harness || null;")
            && settle.contains("draft.modelPinned")
            && !settle.contains("default_model"),
        "the draft model is derived from the live catalog, and a user's own pick still wins"
    );
    // A saved Plan mode waits for the harness: before the model settles, the capabilities in force
    // are the project default's, which may coerce it to Build.
    assert!(
        settle.contains("if (chosen) applySavedDraftMode(draft);")
            && body.contains("applySavedDraftMode(state.draftThread);")
            && body.contains(
                "if ((draft.savedMode || state.mode) === \"plan\") settings.mode = \"plan\";"
            ),
        "a draft's saved mode is applied once its harness is known, and kept until then"
    );
    assert!(
        !body.contains("applyProjectDefaultModel") && !body.contains("project.default_model"),
        "no project-record default survives in the browser"
    );

    let create_project = between(
        body,
        "$(\"pmCreate\").onclick",
        "function openRemoveProjectModal",
    );
    assert!(
        !create_project.contains("default_model"),
        "project creation names no model: there is no catalog to choose from yet"
    );
    assert!(
        !create_project.contains("gpt-5.5"),
        "no hardcoded model stands in for a catalog the browser cannot see"
    );
    // The harness is sent only when the select is visible, i.e. when more than one declaration
    // gives the user a choice; otherwise the server's default declaration applies.
    assert!(
        create_project.contains(
            "if (!$(\"pmHarnessField\").hidden && $(\"pmHarness\").value) body.harness = \
             $(\"pmHarness\").value;"
        ) && create_project.matches("harness =").count() == 1
            && !create_project.contains("harness:"),
        "project creation names a harness only under the select's visibility condition"
    );
    let load_harnesses = between(
        body,
        "async function loadProjectModalHarnesses() {",
        "function closeProjectModal()",
    );
    assert!(
        load_harnesses.contains("api(\"GET\", \"/api/harnesses\")")
            && load_harnesses.contains("field.hidden = harnesses.length <= 1;")
            && load_harnesses.contains("Harness list unavailable: "),
        "the harness select is filled from /api/harnesses, shown only with a choice, and a \
         failed fetch is reported without blocking creation"
    );
    // Reopening the modal while an earlier fetch is in flight must not append its options too:
    // both the success and the failure path drop a response from a superseded open.
    assert_order(
        load_harnesses,
        "const seq = ++state.pmHarnessRequestSeq;",
        "await api(\"GET\", \"/api/harnesses\")",
    );
    assert_eq!(
        load_harnesses
            .matches("if (seq !== state.pmHarnessRequestSeq) return;")
            .count(),
        2,
        "a stale harness response is discarded on both the success and the failure path"
    );
    assert_order(
        load_harnesses,
        "if (seq !== state.pmHarnessRequestSeq) return;\n  const harnesses",
        "select.append(opt);",
    );
    let index = include_str!("../static/index.html");
    assert!(
        index.contains("id=\"pmHarness\"") && index.contains("id=\"pmHarnessField\" hidden"),
        "the new-project modal carries a harness select, hidden by default"
    );

    let prepare_catalog = between(
        body,
        "function prepareProjectModelCatalog(pid, harness) {",
        "async function loadProjectModels(pid, opts) {",
    );
    assert_order(
        prepare_catalog,
        "state.models = [];",
        "closeModelPicker();\n  renderModelSelect();",
    );
    // Opening a thread from its project's full list (a draft's first send) narrows that list to the
    // thread's harness instead of refetching and blanking the picker.
    assert!(
        prepare_catalog.contains("state.models = state.models.filter(m => m.harness === harness);")
            && prepare_catalog.contains("state.modelsProject = modelCatalogKey(pid, harness);"),
        "a loaded full catalog is narrowed to a thread's harness in place"
    );
    assert!(
        prepare_catalog
            .contains("if (state.modelsProject === modelCatalogKey(pid, harness)) return;")
            && prepare_catalog.contains("state.modelsProject = null;")
            && prepare_catalog.contains("updateComposerControls();"),
        "switching projects invalidates and disables the previous project catalog immediately"
    );

    let load_catalog = between(
        body,
        "async function loadProjectModels(pid, opts) {",
        "// Reload re-runs discovery",
    );
    assert!(
        load_catalog.contains("pid === state.projectId")
            && load_catalog.contains("state.models = res.models;")
            && load_catalog.contains("state.modelsProject = key;")
            && !load_catalog.contains("populateModalModels();"),
        "project responses stay scoped to the active project and cannot replace modal options"
    );

    let open_draft = between(
        body,
        "function openDraftThread(pid) {",
        "/* ---------- thread view + websocket ---------- */",
    );
    // The draft opens with no model at all (LT7) — the project's default is resolved afterwards —
    // and that has to be settled before the catalog work, which would otherwise repaint the picker
    // from a model this draft has not chosen yet.
    assert_order(
        open_draft,
        "state.currentModel = null;",
        "prepareProjectModelCatalog(pid);",
    );
    assert_order(
        open_draft,
        "prepareProjectModelCatalog(pid);",
        "loadProjectModels(pid);",
    );

    let open_thread = between(
        body,
        "async function openThread(pid, tid, title, opts) {",
        "function clearWsReconnectTimer()",
    );
    assert_order(
        open_thread,
        "state.currentModel = null;",
        "prepareProjectModelCatalog(pid, state.threadHarness);",
    );
    assert_order(
        open_thread,
        "prepareProjectModelCatalog(pid, state.threadHarness);",
        "loadProjectModels(pid, { harness:state.threadHarness });",
    );

    let composer_controls = between(
        body,
        "function updateComposerControls() {",
        "function setTurnActive(active) {",
    );
    assert!(
        composer_controls.contains("const modelCatalogReady = projectModelCatalogReady();")
            && composer_controls.matches("!modelCatalogReady").count() == 1
            && composer_controls.contains("$(\"modelSel\").disabled = modelControlsDisabled;")
            && composer_controls
                .contains("$(\"modelPickerBtn\").disabled = modelControlsDisabled;")
            && composer_controls.contains("$(\"effortSel\").disabled = modelControlsDisabled;"),
        "model, picker, and effort controls remain disabled until the active catalog is ready"
    );

    let render_models = between(
        body,
        "function renderModelSelect() {",
        "function modelOptionLabel(m) {",
    );
    assert!(
        render_models.contains("o.value = modelKey(state.currentModel, activeModelHarness());")
            && render_models.contains("o.textContent = modelOptionLabel(state.currentModel);")
            && render_models.contains("(loading models...)"),
        "catalog invalidation preserves the current model display while hiding old options"
    );

    let thread_state = between(
        body,
        "function renderCurrentThreadMetadata() {",
        "function applyThreadMetadata(s, recoverConflict) {",
    );
    assert!(
        thread_state.contains("if (projectModelCatalogReady()) syncModelControls();")
            && thread_state.contains("else renderModelSelect();"),
        "a current model received before the catalog replaces the generic loading placeholder"
    );
}

#[tokio::test]
async fn version_meta_and_immutable_asset_caching() {
    let server = start_ui_server().await;
    let port = server.addr.port();

    // The index is served no-cache so it always revalidates and points at the current asset URLs.
    let index_resp = reqwest::get(format!("http://127.0.0.1:{port}/"))
        .await
        .unwrap();
    assert_eq!(
        index_resp.headers().get("cache-control").unwrap(),
        "no-cache"
    );
    let index_html = index_resp.text().await.unwrap();

    // The running build is exposed via a CSP-safe meta tag and surfaced in the Settings panel.
    let version = between(
        &index_html,
        "<meta name=\"giskard-version\" content=\"",
        "\"",
    )
    .to_string();
    assert!(
        !version.is_empty() && version != "__GISKARD_VERSION__",
        "the build version is stamped into the served HTML: {version:?}"
    );
    assert!(
        index_html.contains("id=\"giskardVersion\""),
        "the Settings panel has a version row"
    );

    // Asset URLs are content-hashed and served immutably, so a browser cache can't shadow an upgrade.
    let js_url = between(&index_html, "<script src=\"", "\"").to_string();
    let ui_version = between(
        &index_html,
        "<meta name=\"giskard-ui-version\" content=\"",
        "\"",
    );
    assert!(
        !ui_version.is_empty()
            && ui_version != "__GISKARD_UI_VERSION__"
            && js_url == format!("/app.{ui_version}.js"),
        "the page compatibility identity matches its JavaScript asset: {ui_version:?} {js_url:?}"
    );
    let js_resp = reqwest::get(format!("http://127.0.0.1:{port}{js_url}"))
        .await
        .unwrap();
    assert!(
        js_resp
            .headers()
            .get("cache-control")
            .unwrap()
            .to_str()
            .unwrap()
            .contains("immutable"),
        "hashed assets are cached immutably"
    );
    assert!(
        js_resp
            .text()
            .await
            .unwrap()
            .contains("function initVersionLabel()"),
        "the hashed URL serves the app script"
    );

    // The old unhashed path no longer serves the asset — nothing can pin a stale /app.js.
    let stale = reqwest::get(format!("http://127.0.0.1:{port}/app.js"))
        .await
        .unwrap();
    assert!(
        !stale.status().is_success(),
        "the unhashed /app.js must not serve content (got {})",
        stale.status()
    );
}

#[test]
fn browser_resubscribe_replaces_transient_transcript_state() {
    let body = app_js();
    let onopen = between(body, "ws.onopen = () => {", "  };\n  ws.onmessage");
    assert_order(
        onopen,
        "state.awaitingThreadResync = true;",
        "send({ type:\"subscribe\", thread_id: state.threadId });",
    );

    let render_thread_state = between(
        body,
        "function renderThreadState(s, activeTurn) {",
        "function resetTranscriptForAuthoritativeSnapshot() {",
    );
    assert!(render_thread_state.contains(
        "const appliesBootstrap = Object.prototype.hasOwnProperty.call(s, \"active_turn\");"
    ));
    assert!(render_thread_state.contains("const shouldResetTranscript = appliesBootstrap &&"));
    assert!(render_thread_state.contains("state.awaitingInitialThreadState = false;"));
    assert!(render_thread_state.contains("state.awaitingThreadResync = false;"));
    assert!(
        render_thread_state
            .contains("if (shouldResetTranscript) resetTranscriptForAuthoritativeSnapshot();")
    );
    assert!(
        !render_thread_state.contains("$(\"transcript\").innerHTML=\"\""),
        "metadata-only ThreadState updates must not clear the transcript directly"
    );
    assert!(
        !render_thread_state.contains("resetRenderState();"),
        "metadata-only ThreadState updates must not reset rendered item de-dupe state directly"
    );

    let reset = between(
        body,
        "function resetTranscriptForAuthoritativeSnapshot() {",
        "const MODE_LABELS",
    );
    for expected in [
        "$(\"transcript\").innerHTML=\"\";",
        "state.pendingInputs.clear();",
        "state.pendingOlder = false;",
        "state.loadingHistory = false;",
        "state.oldestTurnId = null;",
        "state.hasMoreHistory = false;",
        "state.interruptPending = false;",
        "state.compactPending = false;",
        "resetRenderState();",
        "setTurnActive(false);",
    ] {
        assert!(
            reset.contains(expected),
            "authoritative resync reset is missing `{expected}`"
        );
    }
    assert_order(
        reset,
        "$(\"transcript\").innerHTML=\"\";",
        "resetRenderState();",
    );
    assert_order(reset, "resetRenderState();", "setTurnActive(false);");
}

#[test]
fn browser_marks_turn_active_when_send_is_accepted() {
    let body = app_js();
    let send_input = between(
        body,
        "function sendInput() {",
        "$(\"sendBtn\").onclick = sendInput;",
    );
    assert_order(
        send_input,
        "if (!send({ type:\"send_input\", thread_id: state.threadId, request_id: requestId, text, attachments }))",
        "setTurnActive(true);",
    );
    assert_order(
        send_input,
        "setTurnActive(true);",
        "registerPendingInput(requestId, \"prompt\", msgEl, null);",
    );

    let error_case = between(body, "case \"error\":", "      break;\n  }");
    assert!(
        error_case.contains(
            "if (msg.action===\"send_input\") {\n        setTurnActive(msg.code === \"thread_turn_active\");\n      }"
        ),
        "send_input errors must reconcile optimistic active-turn state"
    );
    // A send refused as read-only is failed too: the token lookup runs before that branch's
    // early `break`, which used to leave the row pending forever.
    assert_order(
        error_case,
        "if (!settledByItsRow) failPendingInput(entry);",
        "if (msg.code === \"thread_read_only\") {",
    );
}

#[test]
fn browser_steers_only_an_acknowledged_supported_active_turn() {
    let body = app_js();
    let open_thread = between(
        body,
        "async function openThread(pid, tid, title, opts) {",
        "function clearWsReconnectTimer()",
    );
    assert!(open_thread.contains("state.turnSteering = !!res.turn_steering;"));

    let controls = between(
        body,
        "function updateComposerControls() {",
        "function setTurnActive(active) {",
    );
    assert!(controls.contains(
        "? readOnly || !canSteer || !state.currentRenderTurnId || !!pendingSteerInput() ||"
    ));
    assert!(controls.contains("$(\"sendBtn\").hidden = steering && (!canSteer || !steeringText);"));
    assert!(controls.contains("$(\"stopBtn\").hidden = !state.activeTurn || draft;"));

    let send_input = between(
        body,
        "function sendInput() {",
        "$(\"sendBtn\").onclick = sendInput;",
    );
    assert_order(
        send_input,
        "if (state.activeTurn) {",
        "const attachments = state.pendingAttachments.slice();",
    );
    assert!(send_input.contains(
        "send({ type:\"steer_input\", thread_id:state.threadId, request_id:requestId, turn_id:turnId, text })"
    ));
    assert!(send_input.contains("if (!state.currentRenderTurnId)"));
    assert!(send_input.contains("if (pendingSteerInput())"));
    assert!(send_input.contains("registerPendingInput(requestId, \"steer\", element, turnId);"));

    let attachment_gate = between(
        body,
        "function composerCanAcceptAttachments() {",
        "function initComposerFileTransfers()",
    );
    assert!(attachment_gate.contains("!state.uiVersionCheckPending && !state.activeTurn"));
}

#[test]
fn browser_reconciles_pending_steering_without_clearing_the_active_turn() {
    let body = app_js();
    let fail_input = between(
        body,
        "function failPendingInput(entry) {",
        "function confirmPendingInput(",
    );
    assert!(fail_input.contains("entry.element.classList.add(\"failed\");"));
    assert!(fail_input.contains("state.pendingInputs.delete(entry.token);"));
    assert!(!fail_input.contains("setTurnActive("));
    let fail_steers = between(
        body,
        "function failPendingSteers(turnId) {",
        "function serverMessageThreadId(msg)",
    );
    assert!(fail_steers.contains("if (entry.kind !== \"steer\") continue;"));
    assert!(!fail_steers.contains("setTurnActive("));
    // Nothing but a direct error without a token calls it: a turn's end or error fails no steer,
    // whose outcome is its own row (spec SO4).
    assert_eq!(
        body.matches("failPendingSteers(").count(),
        2,
        "its definition and one caller"
    );
    assert!(body.contains(
        "} else if (msg.action === \"steer_input\") {\n        failPendingSteers(null);"
    ));
    // A steer the harness answered is settled by its row, not by the direct error (SO3).
    assert!(body.contains(
        "const settledByItsRow = entry && entry.kind === \"steer\" && msg.code === \"turn_steer_failed\";"
    ));

    // A direct error fails exactly the input its token names; one without a token by action.
    let error_case = between(body, "case \"error\":", "      break;\n  }");
    assert_order(
        error_case,
        "if (!settledByItsRow) failPendingInput(entry);",
        "} else if (msg.action === \"steer_input\") {",
    );

    let reset = between(
        body,
        "function resetTranscriptForAuthoritativeSnapshot() {",
        "const MODE_LABELS",
    );
    let reconcile = between(
        body,
        "function reconcileInFlightTurn() {",
        "function firstLiveTurnRow",
    );
    assert!(reset.contains("state.pendingInputs.clear();"));
    // The live turn's reconcile keeps steers: they are not its rows (SP4).
    assert!(!reconcile.contains("state.pendingInputs.clear();"));
    assert!(reconcile.contains("if (entry.kind !== \"steer\") state.pendingInputs.delete(token);"));
}

#[test]
fn browser_reconciles_optimistic_rows_by_input_id_not_text() {
    let body = app_js();
    let add_item = between(
        body,
        "function addItem(item, turnId, fromHistory) {",
        "function scopedItemKey",
    );

    // An echo confirms the row its input id names (spec IN5); identical text, in another turn or
    // in a prompt and a steer, decides nothing.
    assert!(add_item.contains("const pending = pendingInputById(p.input_id);"));
    assert!(add_item.contains("confirmPendingInput(pending, item, turnId);"));
    assert!(!add_item.contains("p.text===state"));
    assert!(!add_item.contains("p.text === state"));

    let assigned = between(
        body,
        "function assignPendingInput(msg) {",
        "function failPendingInput(entry) {",
    );
    assert!(assigned.contains("entry.inputId = String(msg.input_id);"));
    assert!(body.contains("case \"input_assigned\": assignPendingInput(msg); break;"));
}

#[test]
fn browser_scopes_unsent_composer_text_to_thread() {
    let body = app_js();

    let open_draft = between(
        body,
        "function openDraftThread(pid) {",
        "/* ---------- thread view + websocket ---------- */",
    );
    assert_order(
        open_draft,
        "saveComposerDraft();",
        "setActiveViewIdentity(pid, null);",
    );
    assert_order(
        open_draft,
        "state.draftThread = { projectId:pid",
        "restoreComposerDraft();",
    );

    let open_thread = between(
        body,
        "async function openThread(pid, tid, title, opts) {",
        "function clearWsReconnectTimer()",
    );
    assert_order(
        open_thread,
        "saveComposerDraft();",
        "setActiveViewIdentity(pid, tid);",
    );
    assert_order(
        open_thread,
        "state.draftThread = null;",
        "restoreComposerDraft();",
    );

    // `clearPendingAttachments` refreshes the Send button, which reads the composer's text, so the
    // restore has to write the text first — otherwise the button is evaluated against the outgoing
    // thread's composer. Callers refresh again afterwards, so only the source order records this.
    let restore_draft = between(
        body,
        "function restoreComposerDraft() {",
        "function clearComposerDraft(key) {",
    );
    assert_order(
        restore_draft,
        "input.value = saved ? saved.text : \"\";",
        "clearPendingAttachments();",
    );

    let send_input = between(
        body,
        "function sendInput() {",
        "$(\"sendBtn\").onclick = sendInput;",
    );
    assert_order(
        send_input,
        "const draftKey = composerDraftKey();",
        "clearComposerDraft(draftKey);",
    );

    let start_draft = between(
        body,
        "async function startDraftThread(text, attachments) {",
        "function interruptTurn()",
    );
    assert_order(
        start_draft,
        "const draftKey = composerDraftKey();",
        "clearComposerDraft(draftKey);",
    );
    assert_order(
        start_draft,
        "clearComposerDraft(draftKey);",
        "state.draftThread = null;",
    );
}

#[test]
fn browser_scopes_async_http_results_to_an_active_view_generation() {
    let body = app_js();
    assert!(body.contains("function setActiveViewIdentity(projectId, threadId) {"));
    assert!(body.contains("state.activeViewGeneration += 1;"));
    assert!(body.contains("function captureActiveViewIdentity() {"));
    assert!(body.contains("function activeViewIdentityIsCurrent(view) {"));

    let history_loader = between(
        body,
        "async function loadHistoryPage(before, limit, older) {",
        "// Render one persisted turn from history",
    );
    assert!(history_loader.contains("const view = captureActiveViewIdentity();"));
    assert!(
        history_loader
            .matches("if (!activeViewIdentityIsCurrent(view)) return;")
            .count()
            >= 2
    );

    let history_renderer = between(
        body,
        "function renderHistoryPage(msg) {",
        "function renderHistoryDelta(msg) {",
    );
    assert!(
        !history_renderer.contains("awaitingIncrementalResync")
            && !history_renderer.contains("resetTranscriptForAuthoritativeSnapshot()"),
        "an independent HTTP page must never be interpreted as WebSocket bootstrap state"
    );
    let delta_renderer = between(
        body,
        "function renderHistoryDelta(msg) {",
        "function reconcileInFlightTurn()",
    );
    assert!(delta_renderer.contains("if (msg.reset)"));
    assert!(delta_renderer.contains("resetTranscriptForAuthoritativeSnapshot();"));
}

/// A live turn whose snapshot left items out pages them in before any older turn (spec LP4):
/// both the scroll handler and the autofill test the partial turn before the history gates.
#[test]
fn browser_pages_a_partial_live_turn_before_older_history() {
    let body = app_js();
    for (start, end) in [
        (
            "function onTranscriptScroll() {",
            "function handleEvent(ev) {",
        ),
        (
            "function maybeAutoFillHistory() {",
            "async function loadHistoryPage(before, limit, older) {",
        ),
    ] {
        let handler = between(body, start, end);
        let partial = handler
            .find("state.partialTurn")
            .unwrap_or_else(|| panic!("`{start}` must consult state.partialTurn"));
        let history = handler
            .find("state.hasMoreHistory")
            .unwrap_or_else(|| panic!("`{start}` must still page history"));
        assert!(
            partial < history,
            "`{start}` must page the partial turn before older history"
        );
        assert!(handler.contains("loadTurnItemsPage();"));
    }

    let loader = between(
        body,
        "async function loadTurnItemsPage() {",
        "function renderTurnItemsPage(partial, page) {",
    );
    assert!(loader.contains("const view = captureActiveViewIdentity();"));
    assert!(
        loader
            .matches("if (!activeViewIdentityIsCurrent(view)) return;")
            .count()
            >= 2
    );
    // A cursor the server cannot page from must not leave the marker blocking older history.
    assert!(loader.contains("e.status === 404"));
    assert!(loader.contains("state.partialTurn = null;"));
}

/// A task the server said outlived its turn is remembered, and when a reconnect's snapshot no
/// longer lists it the browser reads the settled item itself. That is how a late completion
/// reaches a client that was disconnected when it happened: nothing in the index or the resync
/// delta records the amendment.
#[test]
fn browser_reconciles_an_item_that_settled_while_it_was_away() {
    let body = app_js();
    assert!(
        body.contains("lateItemWatch:new Map()")
            && body.contains("state.lateItemWatch = new Map();"),
        "the watch set is declared with the rest of the per-thread state and reset with it"
    );

    let snapshot = between(
        body,
        "function renderRunningCommandSnapshot(commands) {",
        "async function reconcileLateItem(",
    );
    assert!(
        snapshot.contains(
            "if (cmd.afterTurn) state.lateItemWatch.set(key, { turnId:cmd.turnId, itemId:info.item_id });"
        ),
        "the server's own after_turn flag is what puts an item in the watch set"
    );
    assert!(
        snapshot
            .contains("for (const [key, watch] of Array.from(state.lateItemWatch.entries())) {")
            && snapshot.contains("reconcileLateItem(key, watch);"),
        "a watched item the snapshot no longer lists is reconciled"
    );
    assert_order(
        snapshot,
        "state.lateItemWatch.set(key,",
        "reconcileLateItem(key, watch);",
    );

    let reconcile = between(
        body,
        "async function reconcileLateItem(key, watch) {",
        "function renderRunningCommands() {",
    );
    assert!(
        reconcile.contains("fetch(turnItemUrl(projectId, threadId, watch.turnId, watch.itemId))"),
        "it asks the item endpoint, which reads the amended payload"
    );
    assert!(
        reconcile.contains("addItem(body.item, watch.turnId, true)"),
        "and lands the settled item through the ordinary upsert"
    );
    assert!(
        reconcile.contains("if (body.state !== \"completed\" || !body.item) return;")
            && reconcile.contains("state.activeViewGeneration !== generation"),
        "a still-running item, or a response for a view the user has left, changes nothing"
    );
    assert_order(
        reconcile,
        "if (!response.ok) return;",
        "state.lateItemWatch.delete(key);",
    );

    // Seeing a completion live retires the entry, so no request is made for it.
    let finish = between(
        body,
        "function finishRunningCommand(item, turnId) {",
        "function renderRunningCommandSnapshot(",
    );
    assert!(finish.contains("state.lateItemWatch.delete(key);"));
}

/// A turn whose stored record could not be read in full says so in the transcript: the count is on
/// the turn, the reasons are in the server log.
#[test]
fn browser_warns_under_a_turn_whose_payload_records_were_skipped() {
    let body = app_js();
    assert!(
        body.contains("function skippedRecordsNotice(count) {"),
        "one place composes the warning text"
    );
    let renderer = between(
        body,
        "function renderPersistedTurn(turn) {",
        "function skippedRecordsNotice(count) {",
    );
    assert!(
        renderer.contains(
            "if (turn.skipped_records > 0) noticeBubble(skippedRecordsNotice(turn.skipped_records));"
        ),
        "the warning row is rendered inside the turn, with its rows"
    );
    assert_order(
        renderer,
        "errorBubble(st.message",
        "noticeBubble(skippedRecordsNotice(turn.skipped_records))",
    );
    assert!(
        body.contains("could not be read and were skipped; the turn may be incomplete."),
        "the row says what it can: something is missing, not why"
    );
}

#[test]
fn browser_keeps_appended_transcript_rows_anchored_to_bottom() {
    let body = app_js();
    assert!(
        body.contains("const TRANSCRIPT_BOTTOM_STICKY_PX = 96;"),
        "UI defines a bottom-stickiness threshold for transcript rows"
    );
    assert!(
        body.contains("function transcriptShouldStickToBottom()")
            && body.contains("function keepTranscriptAtBottom(shouldStick)")
            && body.contains("requestAnimationFrame(scrollTranscriptToBottom)")
            && body.contains("function keepTranscriptRowAnchored(el)"),
        "UI has shared sticky-scroll helpers for expanded transcript rows"
    );

    let append = between(
        body,
        "function appendBubble(cls, role) {",
        "function bubble(cls, role)",
    );
    assert_order(
        append,
        "const followBottom = state.replayingLiveSnapshot ? state.replayStickBottom : transcriptShouldStickToBottom();",
        "t.insertBefore(el, transcriptEnd(t));",
    );
    assert_order(
        append,
        "t.insertBefore(el, transcriptEnd(t));",
        "keepTranscriptAtBottom(followBottom);",
    );
    assert!(
        append.contains("if (followBottom) el.dataset.followBottom = \"true\";"),
        "new rows remember whether they should stay anchored after content expands"
    );

    let markdown = between(
        body,
        "function renderMarkdown(el, text) {",
        "// Wire the server-emitted",
    );
    assert!(
        markdown.contains("keepTranscriptRowAnchored(el);"),
        "async markdown rendering keeps newly appended rows visible"
    );
    assert!(
        markdown.contains("el._markdownRenderKey = cacheKey;")
            && markdown.contains("if (el._markdownRenderKey !== cacheKey) return;")
            && !markdown.contains("!el.isConnected"),
        "detached history rows must render while stale responses cannot overwrite newer text"
    );
    assert!(
        markdown.contains("projectId !== state.projectId || threadId !== state.threadId"),
        "Markdown responses must remain scoped to the active project and thread"
    );
    let linkify = between(
        body,
        "function renderLinkedText(el, text) {",
        "function applyLinkedText",
    );
    assert!(
        linkify.contains("keepTranscriptRowAnchored(el);"),
        "async path linkification keeps newly appended rows visible"
    );
}

#[test]
fn browser_applies_cached_markdown_to_detached_history_rows() {
    let body = app_js();
    let history = between(
        body,
        "function renderHistoryPage(msg) {",
        "function renderHistoryDelta(msg) {",
    );
    assert_order(
        history,
        "const container = document.createElement(\"div\");",
        "for (const turn of turns) renderPersistedTurn(turn);",
    );
    assert_order(
        history,
        "for (const turn of turns) renderPersistedTurn(turn);",
        "while (container.firstChild) t.insertBefore(container.firstChild, anchor);",
    );

    let markdown = between(
        body,
        "function renderMarkdown(el, text) {",
        "// Wire the server-emitted",
    );
    assert!(
        markdown.contains("if (state.markdownCache.has(cacheKey)) {")
            && markdown.contains("apply(state.markdownCache.get(cacheKey));")
            && !markdown.contains("!el.isConnected"),
        "a synchronous Markdown cache hit must apply before detached history is inserted"
    );
    assert_order(
        markdown,
        "el._markdownRenderKey = cacheKey;",
        "if (!text.trim() || !projectId || !threadId) return;",
    );
}

#[test]
fn browser_stamps_transcript_rows_with_their_turn_id() {
    let body = app_js();

    // Every top-level row is stamped at the single creation site with the turn it belongs to.
    let append = between(
        body,
        "function appendBubble(cls, role) {",
        "function bubble(cls, role)",
    );
    assert!(
        append.contains("el.dataset.turn = state.currentRenderTurnId || \"pending\";"),
        "appendBubble stamps each row with the current turn id (or 'pending' before turn_started)"
    );

    // Persisted turns stamp their rows with the turn's own id, saved/restored around rendering.
    let persisted = between(
        body,
        "function renderPersistedTurn(turn) {",
        "// Load older history",
    );
    assert_order(
        persisted,
        "const prevRenderTurnId = state.currentRenderTurnId;",
        "state.currentRenderTurnId = turn.id;",
    );
    assert!(persisted.contains("addItem(userMessageItemWithText(it, inputText), turn.id, true);"));
    assert!(persisted.contains("addItem(it, turn.id, true);"));
    assert_order(
        persisted,
        "for (const it of items) {",
        "state.currentRenderTurnId = prevRenderTurnId;",
    );

    // A starting live turn adopts its id and upgrades the optimistic "pending" rows to it.
    let started = between(body, "case \"turn_started\":", "case \"item_started\":");
    assert!(started.contains("state.currentRenderTurnId = ev.turn;"));
    assert!(
        started.contains("document.querySelectorAll('.msg[data-turn=\"pending\"]')"),
        "turn_started re-stamps optimistic pending rows with the real turn id"
    );
    // ...but only for a turn without an id or one this tab's pending prompt started (spec IN5).
    assert!(started.contains("const prompt = ev.input_id ? pendingInputById(ev.input_id) : null;"));
    assert!(started.contains("if (!ev.input_id || (prompt && prompt.kind === \"prompt\")) {"));

    // A completing turn advances the high-water cursor and stops stamping rows to it.
    let completed = between(
        body,
        "case \"turn_completed\":",
        "case \"approval_requested\":",
    );
    assert!(completed.contains("if (ev.turn) state.newestPersistedTurnId = ev.turn;"));
    assert!(completed.contains("state.currentRenderTurnId = null;"));

    // The initial history page seeds the high-water cursor; older pages must not lower it.
    let history = between(
        body,
        "function renderHistoryPage(msg) {",
        "function maybeAutoFillHistory",
    );
    assert!(history.contains(
        "if (!older && turns.length) state.newestPersistedTurnId = turns[turns.length - 1].id;"
    ));
}

#[test]
fn browser_tracks_rendered_items_by_scoped_dom_identity() {
    let body = app_js();

    let scoped_item = between(
        body,
        "function scopedItemKey(turnId, itemId) {",
        "function scopedHarnessKey(turnId, harnessItemId) {",
    );
    assert!(scoped_item.contains("return turn && item ? `${turn}:${item}` : \"\";"));
    let scoped_harness = between(
        body,
        "function scopedHarnessKey(turnId, harnessItemId) {",
        "function identityTokens(value) {",
    );
    assert!(scoped_harness.contains("return turn && harness ? `${turn}:${harness}` : \"\";"));

    let register = between(
        body,
        "function registerRenderedItemBody(body, item, turnId) {",
        "function isRenderedItem(item, turnId) {",
    );
    for expected in [
        "if (turnId) row.dataset.turn = idKey(turnId);",
        "row.dataset.item = addIdentityToken(row.dataset.item, item.id);",
        "row.dataset.harnessItem = addIdentityToken(row.dataset.harnessItem, item.harness_item_id);",
        "if (keys.itemKey) state.renderedItemBodyByKey.set(keys.itemKey, body);",
        "if (keys.harnessKey) state.renderedItemBodyByKey.set(keys.harnessKey, body);",
    ] {
        assert!(
            register.contains(expected),
            "rendered item body registration is missing `{expected}`"
        );
    }

    let add_item = between(
        body,
        "function addItem(item, turnId, fromHistory) {",
        "function resetRenderState()",
    );
    for expected in [
        "const hasPreservedUserDisplay = p.kind === \"user_message\" &&",
        "const visible = hasVisiblePayload(p) || hasPreservedUserDisplay;",
        "const existing = renderedItemBody(item, turnId);",
        "const harnessExisting = renderedHarnessItemBody(item, turnId);",
        "if (existing && harnessExisting && existing!==harnessExisting) {",
        "Giskard item identity invariant violated; refusing conflicting item upsert.",
        "if (!existing && harnessExisting) {",
        "Giskard item identity invariant violated; refusing harness-only item upsert.",
        "if (!visible) {\n        markRenderedItem(item, turnId);\n        return;\n      }",
        "registerRenderedItemBody(existing, item, turnId);",
        "confirmPendingInput(pending, item, turnId);",
        "registerRenderedItemBody(body, item, turnId);",
        "registerRenderedItemBody(mergedRow.querySelector(\".body\"), item, turnId);",
    ] {
        assert!(
            add_item.contains(expected),
            "addItem must register scoped DOM identity: `{expected}`"
        );
    }
    assert_order(
        add_item,
        "registerRenderedItemBody(existing, item, turnId);",
        "renderItemBodyForItem(existing, item, turnId);",
    );
    assert!(
        add_item.contains("now-visible upsert fall through")
            && add_item.contains("dropDetachedPendingInputs();"),
        "visible upserts without a body render normally, and detached pending rows are ignored"
    );
    assert!(
        !add_item.contains("state.renderedItemBodyByKey.set(key, body)"),
        "new and upserted rows must not rely on item-id-only body lookup"
    );

    assert!(!body.contains("function moveTaskStateKey("));
    assert!(!body.contains("function moveTaskGroupItem("));
    assert!(!body.contains("function taskKeyForBody("));

    let merge = between(
        body,
        "function fileChangeContributionKey(item, turnId) {",
        "function renderFileChange(body, p)",
    );
    for expected in [
        "return keys.itemKey;",
        "if (!row._fileChangePayloadsByItemKey) row._fileChangePayloadsByItemKey = new Map();",
        "row._fileChangePayloadsByItemKey.set(key, normalizedFileChangePayload(p));",
        "const contributions = Array.from(row._fileChangePayloadsByItemKey.values());",
        "if (!fileChangeContributionKey(item, turnId)) return null;",
        "prev.dataset.turn!==idKey(turnId)",
        "renderFileChangeContribution(body, p, item, turnId);",
        "return prev;",
    ] {
        assert!(
            merge.contains(expected),
            "file-change upsert must preserve merged item contributions: `{expected}`"
        );
    }
    assert!(
        add_item.contains("mergeFileChangeWithPrevious(p, item, turnId)"),
        "merged file changes must retain the incoming scoped item identity"
    );

    let finalize = between(
        body,
        "function finalizeStreamedItem(item, turnId) {",
        "function addItem(item, turnId, fromHistory)",
    );
    assert!(
        finalize.contains("renderItemBodyForItem(body, item, turnId);"),
        "stream completion must use contribution-aware file-change rendering"
    );
}

/// Live events against a bootstrap (spec RS3): held from its `thread_state` to its
/// `bootstrap_complete`, then applied only above its `through`, and late ones at or below it
/// dropped.
#[test]
fn browser_holds_live_events_until_the_bootstrap_completes() {
    let body = app_js();
    let dispatch = between(
        body,
        "function handleServer(msg, ws) {",
        "function handleThreadRuntimeOverview(",
    );
    assert!(dispatch.contains("case \"event\": receiveLiveEvent(msg); break;"));
    assert!(dispatch.contains(
        "case \"bootstrap_complete\": endBootstrapHold(msg.through, msg.steers || []); break;"
    ));
    assert!(!dispatch.contains("case \"event\": handleEvent(msg.agent_event); break;"));
    // A failed bootstrap sends no completion: what it held goes through.
    assert!(dispatch.contains(
        "if (state.bootstrapHold && String(msg.action || \"\").startsWith(\"subscribe\")) endBootstrapHold(null, null);"
    ));
    let scoped = between(
        body,
        "function isThreadScopedServerMessage(msg) {",
        "function isCurrentThreadServerMessage(",
    );
    assert!(scoped.contains("case \"bootstrap_complete\":"));
    let thread_state = between(
        body,
        "if (appliesBootstrap) {",
        "applyThreadMetadata(s, recoverConflict);",
    );
    assert!(thread_state.contains("beginSubscribeBootstrap();"));
    let receive = between(
        body,
        "function receiveLiveEvent(msg) {",
        "function endBootstrapHold(",
    );
    assert_order(
        receive,
        "state.bootstrapHold.push(msg);",
        "else handleEvent(msg.agent_event);",
    );
    assert!(receive.contains("Number(sequence) <= state.sequenceFloor) return;"));
    let end = between(
        body,
        "function endBootstrapHold(through, steers) {",
        "function handleThreadRuntimeOverview(",
    );
    assert_order(
        end,
        "state.bootstrapHold = null;",
        "for (const msg of held) receiveLiveEvent(msg);",
    );
    // A failed bootstrap clears the floor rather than keep one from an earlier process (RS3).
    assert!(end.contains("state.sequenceFloor = through != null ? Number(through) : null;"));
    assert_order(
        end,
        "state.sequenceFloor = through != null ? Number(through) : null;",
        "for (const msg of held) receiveLiveEvent(msg);",
    );
    // A new socket forgets the old one's hold and floor: its server may have restarted (RS1).
    let open = between(body, "ws.onopen = () => {", "ws.onmessage = (m) => {");
    assert!(open.contains("state.bootstrapHold = null;"));
    assert!(open.contains("state.sequenceFloor = null;"));
}

/// Pending steers are the server's to tell, and outcomes the adapter's (spec SP1–SP4, SO1–SO4):
/// every tab shows a steer at the bottom of the thread until its outcome row, delivered or failed,
/// and a bootstrap settles the tab's own against the list in its `bootstrap_complete`.
#[test]
fn browser_settles_pending_steers_from_the_server() {
    let body = app_js();
    let dispatch = between(
        body,
        "function handleServer(msg, ws) {",
        "function handleThreadRuntimeOverview(",
    );
    assert!(dispatch.contains("case \"steer_pending\": receiveLiveEvent(msg); break;"));
    assert!(
        !body.contains("\"steer_failed\""),
        "a failure is a row, not a frame"
    );
    assert!(!body.contains("handleSteerFailed"));
    assert!(!body.contains("failedSteerIds"));
    let scoped = between(
        body,
        "function isThreadScopedServerMessage(msg) {",
        "function isCurrentThreadServerMessage(",
    );
    assert!(scoped.contains("case \"steer_pending\":"));
    let begin = between(
        body,
        "function beginSubscribeBootstrap() {",
        "function beginBootstrapHold() {",
    );
    assert!(begin.contains("beginBootstrapHold();"));
    assert!(begin.contains("setSteersAsideForBootstrap();"));
    let end = between(
        body,
        "function endBootstrapHold(through, steers) {",
        "function handleThreadRuntimeOverview(",
    );
    assert_order(
        end,
        "settleSteersAfterBootstrap(steers);",
        "for (const msg of held) receiveLiveEvent(msg);",
    );

    // Settling infers nothing: listed back to the dock, any other dropped (its row is in the thread).
    let settle = between(
        body,
        "function settleSteersAfterBootstrap(listed) {",
        "function serverMessageThreadId(",
    );
    assert_order(settle, "if (listed == null) {", "const byId = new Map();");
    assert!(
        settle.contains("byToken.get(entry.token)"),
        "an entry without its id learns it from its token"
    );
    assert!(settle.contains("if (!steer || !entry.element) continue;"));
    assert!(!settle.contains("\"failed\""), "no failure is inferred");

    // Turn end and turn error leave pending steers alone.
    let completed = between(
        body,
        "    case \"turn_completed\":",
        "    case \"approval_requested\":",
    );
    assert!(!completed.contains("failPendingSteers"));

    let own = between(
        body,
        "function pendingSteerInput() {",
        "function pendingInputById(",
    );
    assert!(own.contains("entry.kind === \"steer\" && entry.own"));
    let steer_input = between(
        body,
        "function steerInput(text) {",
        "$(\"sendBtn\").onclick = sendInput;",
    );
    assert_order(
        steer_input,
        "state.sentSteerTokens.add(requestId);",
        "if (!send({ type:\"steer_input\",",
    );
    assert!(steer_input.contains("dockSteerRow(element);"));
    let show = between(
        body,
        "function showPendingSteer(steer) {",
        "function handleSteerPending(",
    );
    assert!(show.contains("state.sentSteerTokens.has(token)"));
    assert!(show.contains("dockSteerRow(element);"));
    let add_item = between(
        body,
        "function addItem(item, turnId, fromHistory) {",
        "const echoedInput =",
    );
    assert!(add_item.contains("state.echoedInputIds.add(String(p.input_id));"));

    // A failed row: drawn failed with its reason, and never taken for the turn's prompt.
    assert!(
        body.contains(
            "if (p.kind===\"user_message\") return p.failure ? \"user failed\" : \"user\";"
        )
    );
    // The reason is a child of the row: the server's Markdown replaces the body when it arrives.
    let note = between(
        body,
        "function renderSteerFailure(msg, p) {",
        "function steerFailureText(",
    );
    assert!(note.contains("note.textContent = steerFailureText(failure);"));
    assert!(note.contains("if (!existing) msg.append(note);"));
    let render = between(
        body,
        "function renderItemBody(body, p) {",
        "body.replaceChildren();",
    );
    assert!(render.contains("renderSteerFailure(msg, p);"));
    assert!(body.contains("const provisionalBody = isDeliveredUserMessage ? provisionalUserBodyForTurn(turnId) : null;"));
    assert!(body.contains("return p.kind === \"user_message\" && !p.failure;"));
    assert!(
        body.contains(
            "const isPromptEcho = p.kind === \"user_message\" && !p.failure && promptBody"
        )
    );

    // The dock: rows go above it; leaving it breaks the task group; a row settled late joins its
    // turn; rows asking what follows or precedes the end skip it.
    let append = between(
        body,
        "function appendBubble(cls, role) {",
        "function attachRowCopy(el) {",
    );
    assert!(append.contains("t.insertBefore(el, transcriptEnd(t));"));
    let undock = between(
        body,
        "function undockSteerRow(entry) {",
        "function nextTranscriptSibling(el) {",
    );
    assert_order(
        undock,
        "dock.parentElement.insertBefore(element, dock);",
        "breakTaskGroup();",
    );
    let confirm = between(
        body,
        "function confirmPendingInput(entry, item, turnId) {",
        "function dropDetachedPendingInputs()",
    );
    assert_order(
        confirm,
        "undockSteerRow(entry);",
        "if (target !== $(\"transcript\") && entry.element) target.appendChild(entry.element);",
    );
    let fail = between(
        body,
        "function failPendingInput(entry) {",
        "function confirmPendingInput(",
    );
    assert!(fail.contains("if (entry.kind === \"steer\") undockSteerRow(entry);"));
    assert!(body.contains("if (!nextTranscriptSibling(msg)) continue;"));
    assert!(body.contains("const prev = lastTranscriptChild(target);"));
}

#[test]
fn browser_incremental_resync_reconciles_in_flight_turn() {
    let body = app_js();

    // Reconnect asks for a delta when it has a cursor, else a full resync.
    let onopen = between(body, "ws.onopen = () => {", "ws.onmessage = (m) => {");
    assert!(onopen.contains(
        "send({ type:\"subscribe\", thread_id: state.threadId, since: state.newestPersistedTurnId });"
    ));
    assert!(onopen.contains("state.awaitingIncrementalResync = true;"));

    // A delta keeps the old live turn visible until the live snapshot arrives, appending any
    // completed turns before that live block so the transcript never goes blank between messages.
    let delta = between(
        body,
        "function renderHistoryDelta(msg) {",
        "function reconcileInFlightTurn()",
    );
    assert_order(
        delta,
        "const completedLiveTurn =",
        "const completedPendingTurn =",
    );
    assert_order(
        delta,
        "const completedPendingTurn =",
        "for (const turn of turns) renderPersistedTurn(turn);",
    );
    // Pending inputs with an id are settled by id first (spec IN5); only a prompt still waiting for
    // its id keeps the "any completed turn settled it" rule.
    assert_order(
        delta,
        "reconcilePendingInputsWithDelta(turns);",
        "const completedPendingTurn =",
    );
    assert!(delta.contains(
        "const completedPendingTurn = !liveId && !!unassignedPrompt && !unassignedPrompt.inputId &&"
    ));
    assert!(delta.contains("if (completedLiveTurn || completedPendingTurn)"));
    assert!(
        delta.contains("state.pendingLiveSnapshotReconcile = !!liveId || !!pendingPromptInput();")
    );
    let settle = between(
        body,
        "function reconcilePendingInputsWithDelta(turns) {",
        "function reconcileInFlightTurn()",
    );
    assert!(settle.contains("if (turn.user_input && turn.user_input.input_id)"));
    // Only prompts: the bootstrap set steers aside, and its `bootstrap_complete` settles them (SP4).
    assert!(settle.contains("if (entry.kind !== \"prompt\" || !entry.inputId) continue;"));
    assert!(settle.contains("} else if (state.threadActiveTurn === false) {"));
    assert!(body.contains("state.threadActiveTurn = activeTurn;"));
    assert!(delta.contains(
        "const anchor = (!completedLiveTurn ? firstLiveTurnRow(liveId) : null) || transcriptEnd(t);"
    ));
    assert!(delta.contains("state.newestPersistedTurnId = turns[turns.length - 1].id;"));
    assert!(delta.contains("t.insertBefore(container.firstChild, anchor)"));
    let snapshot = between(
        body,
        "function renderLiveTurnSnapshot(snap) {",
        "for (const ev of (snap.accumulated||[])) handleEvent(ev);",
    );
    assert_order(
        snapshot,
        "state.pendingLiveSnapshotReconcile = false;",
        "reconcileInFlightTurn();",
    );
    // A pending send the snapshot's turn_started names keeps its row across that reconcile (IN5).
    assert_order(
        snapshot,
        "if (keptPrompt) keptPrompt.element.remove();",
        "reconcileInFlightTurn();",
    );
    assert_order(
        snapshot,
        "reconcileInFlightTurn();",
        "state.pendingInputs.set(keptPrompt.token, keptPrompt);",
    );
    let turn_started = between(body, "case \"turn_started\":", "case \"item_started\":");
    assert!(
        turn_started.contains("state.pendingLiveSnapshotReconcile = false;"),
        "a normal live stream taking over must clear deferred snapshot reconciliation"
    );

    // Reconcile removes only the in-flight turn's rows (by data-turn) and the optimistic pending rows.
    let reconcile = between(
        body,
        "function reconcileInFlightTurn() {",
        "function removeTurnRows(turnId)",
    );
    assert!(reconcile.contains("removeTurnRows(\"pending\");"));
    assert!(reconcile.contains("state.activeTurn && state.currentRenderTurnId != null"));
    assert_order(
        reconcile,
        "if (liveId) removeTurnRows(liveId);",
        "rebuildRenderTrackingFromDom();",
    );
    assert!(reconcile.contains("if (entry.kind !== \"steer\") state.pendingInputs.delete(token);"));
    assert!(reconcile.contains("setTurnActive(false);"));
    let first_live = between(
        body,
        "function firstLiveTurnRow(liveId) {",
        "function rebuildRenderTrackingFromDom()",
    );
    assert!(first_live.contains("el.dataset.turn === \"pending\""));
    assert!(first_live.contains("el.dataset.turn === liveId"));
    let remove = between(
        body,
        "function removeTurnRows(turnId) {",
        "function maybeAutoFillHistory",
    );
    assert!(remove.contains("if (el.dataset.turn === turnId) el.remove();"));

    // Rebuild uses the surviving DOM as source of truth so removed live rows cannot leave stale
    // de-dupe sets or body maps pointing at detached elements.
    assert!(body.contains("rebuildRenderTrackingFromDom();"));
    let rebuild = between(
        body,
        "function rebuildRenderTrackingFromDom() {",
        "function removeTurnRows(turnId)",
    );
    for expected in [
        "const renderedBodies = new Map();",
        "for (const row of t.querySelectorAll(\".msg\"))",
        "const turn = row.dataset.turn || \"\";",
        "for (const itemId of identityTokens(row.dataset.item))",
        "const key = scopedItemKey(turn, itemId);",
        "for (const harnessItemId of identityTokens(row.dataset.harnessItem))",
        "const key = scopedHarnessKey(turn, harnessItemId);",
        "state.renderedItemIds = renderedItems;",
        "state.renderedHarnessItemIds = renderedHarnessItems;",
        "state.renderedItemBodyByKey = renderedBodies;",
        "state.streamElsByItemId = new Map();",
        "state.itemKindsByItemId = new Map();",
    ] {
        assert!(
            rebuild.contains(expected),
            "incremental resync rebuild is missing `{expected}`"
        );
    }
    for expected in [
        "state.commandPayloadsByItemId",
        "state.endedCommandsByItemId",
        "state.runningCommands",
        "state.toolPayloadsByItemId",
        "state.taskGroupsByItemId",
        "pruneKeySet(state.commandStopRequestedByItemId, liveTaskIds);",
        "state.pendingApprovals.delete(id)",
        "state.pendingServerRequests.delete(id)",
        "state.renderedApprovalStateKeys = approvalKeys;",
    ] {
        assert!(
            rebuild.contains(expected),
            "incremental resync cleanup is missing `{expected}`"
        );
    }

    // Delta is dispatched, and only an explicit reset delta owns stale-cursor rebuilding.
    assert!(body.contains("case \"history_delta\": renderHistoryDelta(msg); break;"));
    let delta = between(
        body,
        "function renderHistoryDelta(msg) {",
        "function reconcileInFlightTurn()",
    );
    assert_order(
        delta,
        "if (msg.reset) {",
        "resetTranscriptForAuthoritativeSnapshot();",
    );

    // Running-tasks is the last resync frame; it restores bottom-stick if the user was pinned there.
    assert!(body.contains(
        "if (state.resyncStickBottom) { state.resyncStickBottom = false; keepTranscriptAtBottom(true); }"
    ));
}

#[test]
fn browser_scopes_running_command_completion_identity_to_turn() {
    let body = app_js();

    let command_from_item = between(
        body,
        "function commandFromItem(item, p, turnId, key, existing) {",
        "function commandBodyFor(id) {",
    );
    assert!(command_from_item.contains("id:existing ? existing.id : key,"));
    assert!(command_from_item.contains("turnId:existing ? existing.turnId : idKey(turnId),"));
    assert!(
        !command_from_item.contains("idKey(item && item.id)"),
        "completed commands must not fall back to a bare item id"
    );

    let finish = between(
        body,
        "function finishRunningCommand(item, turnId) {",
        "function renderRunningCommandSnapshot(commands) {",
    );
    for expected in [
        "const key = scopedItemKey(turnId, item && item.id);",
        "if (!key) return;",
        "commandFromItem(item, p, turnId, key, state.runningCommands.get(key))",
    ] {
        assert!(
            finish.contains(expected),
            "finishRunningCommand must use scoped command identity: `{expected}`"
        );
    }

    let finalize = between(
        body,
        "function finalizeStreamedItem(item, turnId) {",
        "function addItem(item, turnId, fromHistory)",
    );
    assert!(finalize.contains("finishRunningCommand(item, turnId);"));
    let add_item = between(
        body,
        "function addItem(item, turnId, fromHistory) {",
        "function resetRenderState()",
    );
    assert!(add_item.contains("finishRunningCommand(item, turnId);"));
    assert!(
        !add_item.contains("finishRunningCommand(item);"),
        "addItem must pass the owning turn into command completion"
    );

    let snapshot = between(
        body,
        "function renderRunningCommandSnapshot(commands) {",
        "function renderRunningCommands() {",
    );
    for expected in [
        "const key = scopedItemKey(info.turn_id, info.item_id);",
        "const existing = state.runningTasks.get(key);",
        "state.runningTasks.set(key, cmd);",
        "state.runningTasks.delete(id);",
        "renderRunningCommands();",
    ] {
        assert!(
            snapshot.contains(expected),
            "running task snapshots must keep scoped DOM identity: `{expected}`"
        );
    }
    assert!(!snapshot.contains("registerRenderedItemBody"));
    assert!(!snapshot.contains("commandBodyFor"));
    // The snapshot corrects the start time of a row already drawn (a reopened thread draws a
    // command that outlived its turn from the saved item, which has none), but never draws one.
    assert!(snapshot.contains("adoptRunningTaskState(key, cmd);"));
    let adopt = between(
        body,
        "function adoptRunningTaskState(key, task) {",
        "function commandFromParts(parts) {",
    );
    assert!(adopt.contains("if (body) renderCommandBody(body, cmd);"));
    for forbidden in [
        "taskBubble",
        "bubble(",
        "addItem(",
        "registerRenderedItemBody",
        "state.runningCommands.set",
        "ElsByItemId.set",
        "createElement",
        "document.",
    ] {
        assert!(
            !adopt.contains(forbidden),
            "a running-task snapshot must not synthesize a row: `{forbidden}`"
        );
    }

    let start = between(
        body,
        "function startRunningCommand(item, turnId) {",
        "function commandFromParts(parts) {",
    );
    assert!(start.contains("const key = scopedItemKey(turnId, item.id);"));
    assert!(start.contains("const existing = state.runningCommands.get(key);"));
    assert!(start.contains("let body = commandBodyFor(key);"));
    assert!(start.contains("registerRenderedItemBody(body, item, turnId);"));
}

#[test]
fn browser_loads_completed_command_output_only_in_the_overlay() {
    let body = app_js();

    let output_block = between(
        body,
        "function renderCommandOutputBlock(body, opts) {",
        "function renderCommandBody(body, cmd) {",
    );
    assert!(output_block.contains("commandOutputDescriptor(opts.output)"));
    assert!(output_block.contains("String(descriptor.preview || \"\")"));
    assert!(output_block.contains("commandDescriptorStats(descriptor)"));

    let load = between(
        body,
        "async function loadCommandOutputOverlay(overlay) {",
        "function openOutputOverlay(itemId, kind) {",
    );
    for expected in [
        "new AbortController()",
        "commandOutputUrl(projectId, threadId, identity.turnId, identity.itemId)",
        "state.activeViewGeneration !== generation",
        "state.projectId !== projectId",
        "state.threadId !== threadId",
        "state.outputOverlay !== overlay",
        "response.headers.get(\"content-type\")",
        "state.commandPayloadsByItemId.get(overlay.itemId) !== payload",
        "overlay.loadedText = text;",
        "overlay.loadedPayload = payload;",
        "overlay.outputVersion = responseOutputVersion(response);",
    ] {
        assert!(
            load.contains(expected),
            "lazy command-output load is missing `{expected}`"
        );
    }
    assert!(body.contains("Loading command output…"));
    assert!(body.contains(
        "retry.onclick = () => model.kind === \"tool\" ? loadToolOutputOverlay(ov) : loadCommandOutputOverlay(ov);"
    ));

    let close = between(
        body,
        "function closeCodeOverlay() {",
        "/* The rendered diff is a grid",
    );
    assert!(close.contains("releaseOutputOverlay();"));
    assert!(body.contains("state.outputOverlay.controller.abort();"));
    assert!(body.contains("state.outputOverlay.linkController.abort();"));
    assert!(body.contains("state.outputOverlay = null;"));
    let source = between(
        body,
        "async function openCodeOverlay(path, line) {",
        "async function renderMarkdownCodeOverlay",
    );
    assert_order(source, "releaseOutputOverlay();", "Loading source…");
    assert!(
        body.contains(
            "commandOutputLinksUrl(projectId, threadId, identity.turnId, identity.itemId)"
        )
    );
    assert!(body.contains("headers:{ \"If-Output-Match\":version }"));

    let finish = between(
        body,
        "function finishRunningCommand(item, turnId) {",
        "function renderRunningCommandSnapshot(commands) {",
    );
    assert!(finish.contains("descriptor.output_available === false"));
    assert!(finish.contains("lateLocalOutput:true"));
    assert!(finish.contains("state.runningCommands.delete(key);"));

    let download = between(
        body,
        "function downloadOutputOverlay() {",
        "/* ---------- composer + controls ---------- */",
    );
    assert!(download.contains("outputOverlayModel(ov.itemId, ov.kind)"));
    assert!(download.contains("model.blocks[0].text"));
    assert!(body.contains("copyToClipboard(copyText)"));
    let copy = between(
        body,
        "$(\"codeCopyDiff\").onclick = async () => {",
        "/* ---------- command / tool output overlay ----------",
    );
    assert!(copy.contains("outputOverlayModel(ov.itemId, ov.kind)"));
    assert!(copy.contains("model.blocks[0].text"));
}

#[test]
fn browser_loads_completed_tool_json_only_in_the_overlay() {
    let body = app_js();

    let tool_blocks = between(
        body,
        "function toolIoBlocks(p) {",
        "function toolIoText(value) {",
    );
    assert!(tool_blocks.contains("toolOutputDescriptor(p) ? \"\" : toolIoText(p.output)"));
    assert!(body.contains(
        "`Output · ${formatBytes(descriptorNumber(descriptor, \"serialized_bytes\", 0))}`"
    ));

    let load = between(
        body,
        "async function loadToolOutputOverlay(overlay) {",
        "function openOutputOverlay(itemId, kind) {",
    );
    for expected in [
        "new AbortController()",
        "toolOutputUrl(projectId, threadId, identity.turnId, identity.itemId)",
        "for (let attempt = 0; attempt < 2; attempt++)",
        "const responseVersion = responseOutputVersion(response);",
        "response.headers.get(\"content-type\")",
        "responseVersion === currentDescriptor.version",
        "state.outputOverlay === overlay",
        "state.activeViewGeneration === generation",
        "overlay.outputLoaded = true;",
        "overlay.loadedJson = value;",
    ] {
        assert!(
            load.contains(expected),
            "lazy tool-output load is missing `{expected}`"
        );
    }
    assert!(body.contains("outputLoaded:false"));
    assert!(body.contains("Loading tool output…"));
    assert!(body.contains("JSON.stringify(overlay.loadedJson, null, 2)"));
    assert!(body.contains("overlay.outputVersion === descriptor.version"));
    assert!(body.contains("retryable:!!(overlay && overlay.error)"));
    assert!(body.contains("loadToolOutputOverlay(state.outputOverlay)"));
    assert!(body.contains("model.kind === \"tool\" ? loadToolOutputOverlay(ov)"));
}

#[test]
fn browser_fetches_complete_reasoning_before_expand_or_copy() {
    let body = app_js();
    for expected in [
        "function turnItemUrl",
        "/items/${encodeURIComponent(itemId)}`",
        "async function fetchReasoningNote",
        "dataset.reasoningTruncated",
        "body.state !== \"completed\"",
        "await fetchReasoningNote(el)",
        "prev.length > incoming.length",
        "p.kind===\"agent_message\" || p.kind===\"user_message\") {\n    msg.dataset.copyText = p.text || \"\";\n    delete msg.dataset.reasoningTruncated;",
    ] {
        assert!(
            body.contains(expected),
            "reasoning fetch is missing `{expected}`"
        );
    }
}

#[test]
fn browser_websocket_lifecycle_errors_are_not_toasted_directly() {
    let body = app_js();

    let onerror = between(body, "ws.onerror = () => {", "  };\n  ws.onclose");
    assert!(onerror.contains("ws._giskardHadError = true;"));
    assert!(onerror.contains("recordWsProblem(\"WebSocket connection failed. Reconnecting...\")"));
    assert!(
        !onerror.contains("surfaceWsProblem") && !onerror.contains("notice("),
        "WebSocket.onerror must update status only; close decides whether a notice is actionable"
    );

    let onclose = between(body, "ws.onclose = (ev) => {", "function setWsStatus");
    for expected in [
        "const backgroundedAt = Number(ws._giskardBackgroundedAt) || 0;",
        "const resumedAt = Number(ws._giskardResumedAt) || 0;",
        "Date.now() - resumedAt < WS_BACKGROUND_CLOSE_GRACE_MS",
        "const backgrounded = recentlyBackgrounded || document.visibilityState === \"hidden\";",
        "const abnormalForegroundClose = ev.code === 1006 || ev.code === 1008 || ev.code === 1011;",
        "if (!backgrounded && (ws._giskardHadError || abnormalForegroundClose))",
        "surfaceWsProblem(message, \"warning\");",
        "scheduleWsReconnect(message);",
    ] {
        assert!(
            onclose.contains(expected),
            "WebSocket close handler is missing `{expected}`"
        );
    }
    assert_order(onclose, "const backgrounded =", "if (!backgrounded");
    assert_order(
        onclose,
        "surfaceWsProblem(message, \"warning\");",
        "scheduleWsReconnect(message);",
    );
    assert!(onclose.contains("recordReconnectDiagnostic(ws, \"ws_socket_closed\""));

    let visibility = between(
        body,
        "document.addEventListener(\"visibilitychange\", () => {",
        "});\nwindow.addEventListener(\"online\"",
    );
    assert!(visibility.contains("if (state.ws) state.ws._giskardBackgroundedAt = Date.now();"));
    assert!(visibility.contains("state.ws._giskardResumedAt = Date.now();"));
    assert_order(
        visibility,
        "document.visibilityState === \"hidden\"",
        "state.ws._giskardResumedAt = Date.now();",
    );
    assert_order(
        visibility,
        "state.ws._giskardResumedAt = Date.now();",
        "probeWsBeforeReconnect(\"tab visible\");",
    );
}

#[test]
fn browser_backgrounded_socket_recovery_restores_foreground_errors() {
    let body = app_js();

    let recover = between(
        body,
        "function markWsForegroundRecovered(ws) {",
        "function scheduleWsReconnect",
    );
    assert!(recover.contains("if (!ws || document.visibilityState !== \"visible\") return;"));
    assert!(recover.contains("ws._giskardBackgroundedAt = 0;"));
    assert!(recover.contains("ws._giskardResumedAt = 0;"));

    let onopen = between(body, "ws.onopen = () => {", "  };\n  ws.onmessage");
    assert_order(
        onopen,
        "setWsStatus(\"open\", \"Connected to agent.\");",
        "markWsForegroundRecovered(ws);",
    );
    assert_order(
        onopen,
        "markWsForegroundRecovered(ws);",
        "state.awaitingThreadResync = true;",
    );

    let onmessage = between(body, "ws.onmessage = (m) => {", "  };\n  ws.onerror");
    assert_order(
        onmessage,
        "markWsForegroundRecovered(ws);",
        "handleServer(msg, ws);",
    );
    // The server's clock is sampled on arrival, before handling can delay it, against the
    // monotonic clock, which a step of the device's wall clock never moves.
    assert_order(
        onmessage,
        "const receivedAtMs = browserNowMs();",
        "noteServerClock(msg.server_time_ms, receivedAtMs);",
    );
    assert_order(
        onmessage,
        "noteServerClock(msg.server_time_ms, receivedAtMs);",
        "handleServer(msg, ws);",
    );
}

#[test]
fn browser_diagnostics_panel_is_exposed_from_settings() {
    let body = app_js();

    assert!(body.contains("browserDiagnostics:[]"));
    assert!(body.contains("BROWSER_DIAGNOSTIC_VERSION"));
    assert!(body.contains("browser-diagnostics-v1"));
    assert!(body.contains("BROWSER_DIAGNOSTIC_LIMIT"));
    assert!(body.contains("function browserDiagnosticsSnapshot()"));
    assert!(body.contains("function notificationDebugSnapshot()"));
    assert!(body.contains("last_waiting_notification: lastNotificationDiagnostic"));
    assert!(body.contains("recent_waiting_notifications: recentNotificationDiagnostics"));
    assert!(body.contains("function isWaitingNotificationDiagnostic(entry)"));
    // One prefix test, not an enumeration: a per-reason list silently omits whatever reason is
    // added next, which is how several waiting diagnostics fell out of the panel.
    assert!(body.contains("return reason.startsWith(\"waiting_notify_\") ||"));
    assert!(body.contains("detail.kind === \"waiting_request\""));
    assert!(body.contains("function lastNotificationDiagnostic(predicate)"));
    assert!(body.contains("function recentNotificationDiagnostics(predicate, limit)"));
    assert!(body.contains("function recordBrowserDiagnostic(category, reason, detail)"));
    assert!(body.contains("category: category || \"browser\""));
    assert!(body.contains("function recordNotificationDiagnostic(reason, detail)"));
    assert!(body.contains("recordBrowserDiagnostic(\"notification\", reason, detail);"));
    assert!(body.contains("function browserNowMs()"));
    assert!(body.contains("function elapsedMsSince(startMs)"));
    assert!(body.contains("function reconnectDiagnosticBase(metrics)"));
    assert!(body.contains("function recordReconnectDiagnostic(ws, reason, detail)"));
    assert!(body.contains("function recordReconnectMessageReceived(ws, msgType)"));
    assert!(
        body.contains("function recordReconnectMessageRendered(ws, msgType, startedAtMs, msg)")
    );
    assert!(body.contains("function reconnectResyncComplete(metrics, msgType)"));
    assert!(
        body.contains(
            "if (metrics.subscribeMode === \"incremental\") return msgType === \"running_tasks\";"
        ),
        "incremental reconnect diagnostics should complete after the server's final resync message"
    );
    assert!(
        body.contains(
            "if (metrics.subscribeMode === \"full\") return msgType === \"running_tasks\";"
        ),
        "full reconnect diagnostics should complete after the server's final snapshot message"
    );
    assert!(body.contains("ws_connect_started"));
    assert!(body.contains("ws_ticket_received"));
    assert!(body.contains("ws_socket_open"));
    assert!(body.contains("ws_resync_first_message"));
    assert!(body.contains("ws_resync_message_rendered"));
    assert!(body.contains("ws_resync_complete"));
    assert!(body.contains("metrics.resyncComplete"));
    assert!(body.contains("reconnectMetrics.subscribeMode = \"incremental\""));
    assert!(body.contains("reconnectMetrics.subscribeMode = \"full\""));
    assert!(body.contains("function renderBrowserDiagnosticsPanel(snapshot, reveal)"));
    assert!(body.contains("log.textContent = lines.join(\"\\n\");"));
    assert!(body.contains("`lastRequest: ${lastWaiting ? lastWaiting.reason : \"none\"}`"));
    assert!(body.contains("`dedupMs: ${snapshot.dedup_window_ms}`"));
    assert!(body.contains("recentRequests:"));
    assert!(body.contains("recentBrowserEvents:"));
    assert!(body.contains("visible=${entry.visibility} focused=${entry.focused}"));
    assert!(body.contains("fields.push(`mode=${detail.mode}`)"));
    assert!(body.contains("fields.push(`elapsed=${detail.elapsed_ms}ms`)"));
    assert!(body.contains("fields.push(`duration=${detail.duration_ms}ms`)"));
    assert!(body.contains("fields.push(`backgrounded=${detail.backgrounded}`)"));
    assert!(body.contains("fields.push(`backgrounded=${detail.backgrounded_ms}ms`)"));
    assert!(body.contains("fields.push(`message=${detail.message_type}`)"));
    assert!(body.contains("`requestSource: ${waitingDetail.source || \"none\"}`"));
    assert!(body.contains("window.giskardBrowserDiagnostics = browserDiagnosticsSnapshot;"));
    assert!(body.contains("window.giskardNotificationDebug = notificationDebugSnapshot;"));
    assert!(body.contains("function showBrowserDiagnostics()"));
    assert!(body.contains("function copyBrowserDiagnostics()"));
    assert!(body.contains("await navigator.clipboard.writeText(text);"));
    assert!(body.contains("function clearBrowserDiagnostics()"));
    assert!(body.contains("state.browserDiagnostics = [];"));
    assert!(body.contains("ws_status_changed"));
    assert!(body.contains("recordBrowserDiagnostic(\"websocket\", \"ws_status_changed\""));

    let index = include_str!("../static/index.html");
    assert!(index.contains("id=\"browserDiagnosticsBtn\""));
    assert!(index.contains("id=\"browserDiagnosticsPanel\""));
    assert!(index.contains("id=\"browserDiagnosticsLog\""));
    assert!(index.contains("id=\"copyBrowserDiagnosticsBtn\""));
    assert!(index.contains("id=\"clearBrowserDiagnosticsBtn\""));
    assert!(index.contains("id=\"testNotificationBtn\""));
    assert!(index.contains("class=\"browser-diagnostics\""));
    assert!(index.contains("Browser diagnostics"));
    assert!(index.contains("Test notification"));
    assert!(!index.contains("notificationDebugBtn"));
    assert!(!index.contains("notificationDebugPanel"));

    let css = include_str!("../static/app.css");
    assert!(css.contains(".browser-diagnostics"));
    assert!(css.contains(".browser-diagnostics-actions"));
}

#[test]
fn sidebar_activity_notifications_target_approval_rows() {
    let body = app_js();

    assert!(body.contains("threadActivity:new Map()"));
    assert!(body.contains("pendingWaitingFocus:null"));
    assert!(body.contains("notifiedRequests:new Map()"));
    assert!(body.contains("waitingNotifications:new Map()"));
    assert!(body.contains("lastNotificationPromptNoticeAt:0"));
    assert!(body.contains("NOTIFICATION_DEDUP_MS"));
    assert!(body.contains("function handleThreadRuntimeOverview(overview)"));
    assert!(body.contains("if (msg && msg.type === \"thread_runtime_overview\")"));
    assert!(body.contains("function renderThreadActivityIndicator(tid, hosts)"));
    assert!(body.contains("activity.kind === \"approval_requested\""));
    assert!(
        body.contains(
            "if (activityWaitsOnUser(activity)) maybeNotifyWaitingRequest(tid, activity);"
        )
    );
    assert!(body.contains("server_request_id: approval ? null : waiting.request_id"));
    // "Running" is now the complement of "waiting on the user", not of "approval" specifically —
    // a thread waiting on a server request must not also read as merely running.
    assert!(body.contains("activity.active_turn && !activityWaitsOnUser(activity)"));
    assert!(body.contains("else if (activity.active_turn) status.textContent = \"o\""));
    assert!(!body.contains("else if (activity.active_turn) status.textContent = \">\""));
    assert!(body.contains("state.threadActivity = replacement;"));
    assert!(body.contains("source: \"runtime_overview\""));
    assert!(!body.contains("!!activity && !current &&"));
    assert!(body.contains("function initNotificationSettings()"));
    assert!(body.contains("function notificationPermissionButtons()"));
    assert!(body.contains("document.querySelectorAll(\".notify-permission-btn\")"));
    assert!(body.contains("async function requestNotificationPermission()"));
    assert!(body.contains("await Notification.requestPermission()"));
    assert!(body.contains("Browser notifications require HTTPS or localhost."));
    assert!(body.contains("function refreshNotificationButton()"));
    assert!(body.contains("label = \"Notifications enabled\""));
    assert!(body.contains("label = \"Notifications blocked by browser\""));
    assert!(body.contains("label = \"Notifications require HTTPS or localhost\""));
    assert!(body.contains("function maybeNoticeNotificationPermission()"));
    assert!(body.contains("Notification.permission !== \"default\""));
    assert!(body.contains("Enable notifications from the sidebar alert button."));
    assert!(body.contains(
        "const notificationKey = waitingNotificationKey(tid, waitingRequestId(activity));"
    ));
    assert!(body.contains("pruneNotificationDedup(now);"));
    assert!(body.contains("const notifiedAt = state.notifiedRequests.get(notificationKey);"));
    assert!(body.contains("now - notifiedAt < NOTIFICATION_DEDUP_MS"));
    assert!(body.contains("state.notifiedRequests.set(notificationKey, now);"));
    // The dedup key is claimed before the thread-list refresh await, not after the notification is
    // shown: otherwise the live activity broadcast and the live-turn snapshot path can both clear
    // the gate while one is awaiting and notify twice for the same approval. Paths that return
    // without notifying release it again.
    assert!(body.contains(
        "  state.notifiedRequests.set(notificationKey, now);\n  state.bootstrapNotifiedRequests.add(notificationKey);\n  // A sub-agent's very first approval"
    ));
    // Both paths that give up without showing anything must release the claim, or the approval is
    // silenced for the rest of the page session.
    assert!(
        body.matches("releaseWaitingNotificationClaim(notificationKey);")
            .count()
            >= 2
    );
    assert!(body.contains("trackWaitingNotification(notificationKey, result.notification);"));
    assert!(body.contains("function pruneNotificationDedup(now)"));
    assert!(body.contains("function waitingNotificationKey(tid, requestId)"));
    assert!(body.contains("const requestKey = requestId === undefined || requestId === null"));
    assert!(body.contains("if (!threadKey || !requestKey) return \"\";"));
    assert!(body.contains("return `${threadKey}:${requestKey}`;"));
    assert!(body.contains("function trackWaitingNotification(key, notification)"));
    assert!(body.contains("notifications = new Set();"));
    assert!(body.contains("notifications.add(notification);"));
    assert!(body.contains("function untrackWaitingNotification(key, notification)"));
    assert!(body.contains("notifications.delete(notification);"));
    assert!(body.contains("if (notifications.size === 0) state.waitingNotifications.delete(key);"));
    assert!(body.contains("function closeWaitingNotification(tid, requestId)"));
    assert!(body.contains("const notifications = state.waitingNotifications.get(key);"));
    assert!(body.contains("state.waitingNotifications.delete(key);"));
    assert!(body.contains("for (const notification of notifications)"));
    assert!(body.contains("waiting_notify_closed"));
    assert!(!body.contains("closeAllApprovalNotifications"));
    assert!(body.contains(
        "const notificationTag = waitingNotificationTag(tid, waitingRequestId(activity));"
    ));
    assert!(body.contains("return `giskard-waiting-${tid}-${requestId}`;"));
    assert!(body.contains("tag: notificationTag"));
    assert!(body.contains("function notifyIncomingApproval(request, tid, opts)"));
    assert!(body.contains("function handleIncomingApprovalRequest(request, tid, opts)"));
    assert!(body.contains(
        "if (opts.notify !== false) notifyIncomingApproval(request, tid, { source: opts.source });"
    ));
    assert!(body.contains("source: \"agent_event_approval_requested\""));
    assert!(body.contains("source: \"live_turn_snapshot_outstanding_approval\""));
    assert!(body.contains("source: \"runtime_overview\""));
    assert!(body.contains("waiting_notify_received"));
    assert!(body.contains("waiting_notify_suppressed_visible_current_thread"));
    assert!(body.contains("waiting_notify_constructor_failed"));
    assert!(body.contains("waiting_notify_created"));
    assert!(body.contains("async function showAppNotification(title, options, diagnosticDetail)"));
    // Prefer the service worker (works on Android); fall back to the Notification constructor.
    assert!(body.contains("const reg = await notificationRegistration();"));
    assert!(body.contains("await reg.showNotification(title, options);"));
    assert!(body.contains("const notification = new Notification(title, options);"));
    assert!(body.contains("browser_notification_created"));
    assert!(body.contains("browser_notification_show"));
    assert!(body.contains("browser_notification_error"));
    assert!(body.contains("browser_notification_close"));
    assert!(body.contains("notification.onshow = () => recordNotificationDiagnostic"));
    assert!(body.contains("notification.onerror = () => recordNotificationDiagnostic"));
    assert!(body.contains("notification.onclose = () => {"));
    assert!(body.contains("diagnosticDetail.kind === \"waiting_request\""));
    assert!(
        body.contains("waitingNotificationKey(diagnosticDetail.tid, diagnosticDetail.request_id),")
    );
    assert!(body.contains("untrackWaitingNotification("));
    assert!(body.contains(
        "recordNotificationDiagnostic(\"browser_notification_close\", diagnosticDetail);"
    ));
    assert!(body.contains("function isWaitingNotificationDiagnostic(entry)"));
    assert!(body.contains("detail.kind === \"waiting_request\""));
    assert!(body.contains("last_waiting_notification: lastNotificationDiagnostic"));
    assert!(body.contains("recent_waiting_notifications: recentNotificationDiagnostics"));
    assert!(body.contains("`lastRequest: ${lastWaiting ? lastWaiting.reason : \"none\"}`"));
    assert!(body.contains("function sendTestNotification()"));
    assert!(body.contains("Giskard test notification"));
    assert!(body.contains("test_notify_created"));
    assert!(body.contains("test_notify_constructor_failed"));
    assert!(body.contains("requireInteraction: true"));
    assert!(!body.contains("waiting_notify_skipped_invalid_activity"));
    assert!(body.contains("waiting_notify_skipped_invalid_call"));
    assert!(body.contains("`lastRequest: ${lastWaiting ? lastWaiting.reason : \"none\"}`"));
    assert!(!body.contains("notifyIncomingApproval(ev.request"));
    assert!(!body.contains("notifyIncomingApproval(msg.request"));
    // `notifyIncomingApproval` is called from exactly one place: inside
    // `handleIncomingApprovalRequest`. The reconnect re-arm must route through it rather than
    // notifying directly, so a reload does not fire a notification for an approval the user already
    // answered (or just raised in a thread they are already watching).
    assert_eq!(
        body.matches("notifyIncomingApproval").count(),
        2,
        "`notifyIncomingApproval` should appear only as the definition plus one call site"
    );
    // A sub-agent's approval gets its own headline: it has no sidebar row, so the notification is
    // the only place the user learns a delegated thread — not this one — is blocked.
    assert!(body.contains(
        "const needed = activity.kind === \"approval_requested\" ? \"approval\" : \"input\";"
    ));
    assert!(body.contains("const focused = document.hasFocus ? document.hasFocus() : true;"));
    assert!(body.contains(
        "if (document.visibilityState === \"visible\" && focused && String(tid) === String(state.threadId) && !viewerOpen)"
    ));
    // The viewer covers the transcript, so a request in the current thread isn't seen while it is open.
    assert!(body.contains("const viewerOpen = $(\"codeOverlay\").classList.contains(\"open\");"));
    // Desktop notifications wire their click; service-worker clicks arrive via the worker postMessage.
    assert!(body.contains(
        "result.notification.onclick = () => handleNotificationClick({ threadId: tid, requestId: waitingRequestId(activity) });"
    ));
    assert!(body.contains("closeWaitingNotification(data.threadId, data.requestId);"));
    assert!(body.contains("openThread(meta.pid, tid, meta.title, { focusRequestId:requestId })"));
    assert!(body.contains("function waitingRequestRowById(id)"));
    assert!(body.contains("row.scrollIntoView({ block:\"center\", behavior:\"smooth\" });"));
    assert!(body.contains("row.classList.add(\"waiting-target\")"));

    let index = include_str!("../static/index.html");
    assert!(index.contains("id=\"notifyTopBtn\""));
    assert!(index.contains("class=\"notify-permission-btn\""));
    assert!(index.contains("id=\"notifyBtn\""));
    assert!(index.contains("Enable notifications"));

    let css = include_str!("../static/app.css");
    assert!(css.contains(".sidebar-head"));
    assert!(css.contains(".sidebar-logo"));
    assert!(css.contains("flex:0 0 24px"));
    assert!(css.contains("max-width:24px"));
    assert!(css.contains(".notify-permission-btn"));
}

#[test]
fn browser_uses_service_worker_for_android_notifications() {
    let body = app_js();

    // The service worker is registered on startup, and its click messages are dispatched.
    assert!(body.contains("initServiceWorkerNotifications();"));
    let init = between(
        body,
        "function initServiceWorkerNotifications() {",
        "async function notificationRegistration()",
    );
    assert!(init.contains("navigator.serviceWorker.register(\"/sw.js\")"));
    assert!(init.contains("navigator.serviceWorker.addEventListener(\"message\""));
    assert!(init.contains("data.type === \"giskard-notification-click\""));
    assert!(init.contains("handleNotificationClick(data.notification || {})"));

    // Readiness waits (bounded) for the worker so the first notification isn't lost to the race.
    let ready = between(
        body,
        "async function notificationRegistration() {",
        "function handleNotificationClick(data)",
    );
    assert!(ready.contains("navigator.serviceWorker.ready"));
    assert!(ready.contains("typeof reg.showNotification === \"function\""));

    // Resolution closes service-worker notifications by tag (no Notification object is held).
    let close = between(
        body,
        "function closeWaitingNotification(tid, requestId) {",
        "function maybeNoticeNotificationPermission()",
    );
    assert!(close.contains("reg.getNotifications({ tag })"));

    // The service worker handles the click where `new Notification()` can't exist (Android).
    let sw = include_str!("../static/sw.js");
    assert!(sw.contains("addEventListener(\"notificationclick\""));
    assert!(sw.contains("self.clients.matchAll"));
    assert!(sw.contains("client.postMessage({ type: \"giskard-notification-click\""));
    assert!(sw.contains("self.skipWaiting()"));
}

#[tokio::test]
async fn service_worker_is_served_from_root_no_cache() {
    let server = start_ui_server().await;
    let port = server.addr.port();

    // The worker must be reachable unauthenticated, at a stable root path, served no-cache and with
    // a JS content type — otherwise the browser refuses to register it.
    let resp = reqwest::get(format!("http://127.0.0.1:{port}/sw.js"))
        .await
        .unwrap();
    assert!(resp.status().is_success());
    assert_eq!(resp.headers().get("cache-control").unwrap(), "no-cache");
    assert!(
        resp.headers()
            .get("content-type")
            .unwrap()
            .to_str()
            .unwrap()
            .contains("javascript"),
        "service worker needs a JavaScript content type"
    );
    assert!(resp.text().await.unwrap().contains("notificationclick"));
}

/// The UI script, as served at `/app.js`. The page's JS is a separate same-origin asset so the
/// Content-Security-Policy can enforce `script-src 'self'` (no inline execution).
fn app_js() -> &'static str {
    include_str!("../static/app.js")
}

/// Where a thread's working tree comes from is decided once, on the draft. The choice belongs to the
/// Git row — the row that describes the very tree it changes — rather than to the mode/permissions
/// popover, where it was filed under a card about neither.
#[test]
fn browser_offers_the_git_strategy_choice_on_drafts_only() {
    let source = app_js();
    let markup = include_str!("../static/index.html");

    let row = between(
        markup,
        "class=\"git-line-actions\"",
        "class=\"git-line-body\"",
    );
    assert!(
        row.contains("id=\"gitStrategySel\""),
        "the checkout choice sits on the Git row, beside the branch and counts it changes"
    );
    let turn_picker = between(markup, "id=\"turnPickerMenu\"", "id=\"modelPicker\"");
    assert!(
        !turn_picker.contains("gitStrategy"),
        "and no longer in the mode/permission card, which is about neither"
    );
    // A select, not a checkbox: the set of strategies is open, and the next one has to be an option
    // here rather than a second control. It is also the control itself rather than a chip that opens
    // one — the choice is one click from the row, not two.
    assert!(
        row.contains("<option value=\"shared\"") && row.contains("<option value=\"worktree\""),
        "both strategies are offered by their wire value, on the row"
    );
    // The row is 27px of chips with no width for a sentence, so what an option *is* rides on the
    // select's own tooltip, refreshed per choice.
    assert!(
        source.contains("select.title = offered ? gitStrategyHintText() : \"\";"),
        "what the option is, is the control's tooltip rather than a line on the row"
    );
    // What it would *cost* is printed instead: a tooltip does not exist on a phone, and this is the
    // one fact a user needs before sending.
    assert!(
        between(markup, "class=\"git-line-head\"", "class=\"git-line-body\"")
            .contains("id=\"gitStrategyWarning\""),
        "the cost is printed on its own line under the row, where touch can read it"
    );
    assert!(
        markup.contains("id=\"gitStrategyWarning\" role=\"status\" aria-live=\"polite\""),
        "and announced, since it appears in response to a choice made elsewhere on the row"
    );
    // Pinned as the adjacent pair rather than as one line: a lone `contains` of the assignment still
    // matches when a guard is prepended to it, which is exactly the regression that would leave a
    // stale cost sitting in the live region.
    assert!(
        source.contains(concat!(
            "  const cost = offered ? gitStrategyWarningText() : \"\";\n",
            "  warning.textContent = cost;\n",
            "  warning.hidden = !cost;"
        )),
        "the line is cleared as well as hidden, so a stale cost is never announced later"
    );
    // No visible label fits either, so the control still has to name itself to a screen reader.
    assert!(
        row.contains("aria-label=\"Git checkout\""),
        "the control names itself where no visible label fits"
    );
    assert!(
        source.contains("const offered = isDraftThread() && isDraftWorkspaceRepo();"),
        "a thread's workspace is fixed once it exists, and a non-repository has nothing to branch \
         from — so the control is absent in both cases rather than shown dead"
    );
    assert!(
        source.contains(
            "git_strategy: isDraftWorkspaceRepo() ? state.draftGitStrategy : GIT_STRATEGY_SHARED"
        ),
        "the draft's choice reaches threads/start gated on the workspace still being a repository, \
         so a request can never ask for a strategy the control no longer shows as chosen"
    );
    assert!(
        source.contains("setDraftGitStrategy(saved.gitStrategy || GIT_STRATEGY_SHARED);"),
        "a draft keeps its own choice until it is sent, and a fresh draft starts from the shared \
         checkout rather than inheriting the last thread's choice"
    );
    assert!(
        source.contains("GIT_STRATEGIES.has(strategy) ? strategy : GIT_STRATEGY_SHARED"),
        "a value the server would refuse never becomes the draft's choice"
    );
    // Pinned positively rather than as the absence of the old suffix: "no longer contains that exact
    // fragment" would pass again the moment a suffix came back spelled any other way.
    assert!(
        source.contains("textContent = `${mode} · ${preset}`;"),
        "and the turn chip summarises mode and preset only — the checkout choice is on the row, and \
         one fact belongs in one place"
    );
    assert!(
        source.contains("Your 1 uncommitted change stays in the project's checkout.")
            && source.contains("uncommitted changes stay in the project's checkout."),
        "the warning names the work that stays behind, with the verb agreeing with the count"
    );
    // Nothing is at stake without a worktree, or without uncommitted work, and a line that appeared
    // every time would stop being read.
    let warning = between(
        source,
        "function gitStrategyWarningText()",
        "function setDraftGitStrategy",
    );
    assert!(
        warning.contains("if (state.draftGitStrategy !== \"worktree\") return \"\";")
            && warning.contains("if (!dirty) return \"\";"),
        "and it is absent when there is nothing to lose"
    );
}

#[test]
fn browser_applies_revisioned_thread_metadata_to_the_gauge() {
    let source = app_js();
    let reconcile = between(
        source,
        "function reconcileThreadProjection(kind, payload) {",
        "function composedThreadSummary(tid) {",
    );
    let render = between(
        source,
        "function renderThreadState(s, activeTurn) {",
        "function resetTranscriptForAuthoritativeSnapshot() {",
    );
    assert!(reconcile.contains("if (prior && revision < prior.revision)"));
    assert!(reconcile.contains("revision === prior.revision && !sameThreadProjection"));
    assert!(reconcile.contains("authority[kind] = { revision"));
    assert!(source.contains("updateGauge(state.contextUsed, effective.context_window || 0);"));
    assert!(!source.contains("case \"context_window_updated\":"));
    assert!(source.contains("case \"turn_usage_updated\":"));
    assert!(source.contains("ev.turn === state.currentRenderTurnId"));
    assert!(render.contains(
        "const appliesBootstrap = Object.prototype.hasOwnProperty.call(s, \"active_turn\");"
    ));
    assert!(render.contains("if (appliesBootstrap) {"));
    assert!(render.contains("releaseFirstTurnLockIfIdle(activeTurn);"));
}

#[test]
fn browser_serializes_project_catalog_invalidation_and_repairs_reconnects() {
    let source = app_js();
    let load = between(
        source,
        "async function loadThreads(pid) {",
        "function scheduleProjectThreadRetry(pid, refresh) {",
    );
    let run = between(
        source,
        "function runProjectThreadRefresh(pid, refresh) {",
        "function renderProjectThreads(pid) {",
    );
    assert!(load.contains("refresh.wantedGeneration++;"));
    assert!(run.contains("if (generation !== refresh.wantedGeneration) continue;"));
    assert!(run.contains("scheduleProjectThreadRetry(pid, refresh);"));
    assert!(source.contains("msg.type === \"thread_catalog_changed\""));

    let onopen = between(source, "ws.onopen = () => {", "  };\n  ws.onmessage");
    assert!(onopen.contains("refreshKnownThreadLists();"));
    assert!(source.contains("authority = { common:null, detail:null, summary:null }"));
    assert!(source.contains("revision < authority.common.revision"));
}

#[test]
fn browser_projection_conflict_and_malformed_catalog_recovery_is_bounded() {
    let source = app_js();
    let apply_detail = between(
        source,
        "function applyThreadMetadata(s, recoverConflict) {",
        "function renderThreadState(s, activeTurn) {",
    );
    assert!(
        apply_detail.contains("state.pendingDetailConflictResyncs.add(result.threadId);")
            && apply_detail.contains("resetThreadAuthorityForDetailResync(result.threadId);")
            && apply_detail.contains("send(request);")
            && !apply_detail.contains("state.ws.close(")
            && apply_detail.contains("resetThreadAuthorityForDetailResync(identity.threadId);")
            && apply_detail.contains("state.pendingDetailConflictResyncs.delete(result.threadId);")
    );

    let remember = between(
        source,
        "function rememberProjectThreads(pid, threads, conflictThreadIds, locallyDeletingThreadIds) {",
        "function knownProjectThreads(pid) {",
    );
    assert!(
        remember
            .contains("summaries.some(summary => !validThreadProjection(\"summary\", summary))")
            && remember.contains("return { stale:false, malformed:true, conflicts:new Set() };")
            && remember.contains("resetThreadSummaryForCatalogResync(originalSummary)")
            && remember.contains("state.threadAuthorities.delete(removedThreadId);")
            && remember.contains("openDraftThread(projectId);")
    );

    let refresh = between(
        source,
        "function runProjectThreadRefresh(pid, refresh) {",
        "function renderProjectThreads(pid) {",
    );
    assert!(
        refresh.contains("for (const threadId of reconciliation.conflicts)")
            && refresh.contains("refresh.conflictThreadIds.add(threadId);")
            && refresh.contains("if (reconciliation.malformed)")
            && refresh.contains("scheduleProjectThreadRetry(pid, refresh);")
    );

    let projects = between(
        source,
        "async function loadProjects() {",
        "function restoreLastThread(listedProjectIds) {",
    );
    assert!(
        projects.contains(
            "if (String(state.projectId || \"\") === projectId) clearProjectView(projectId);"
        ) && projects.contains("state.threadAuthorities.delete(tid);")
            && projects.contains("state.pendingDetailConflictResyncs.delete(tid);")
    );
}

#[test]
fn browser_displays_root_project_file_changes_relatively() {
    let source = app_js();
    let display = between(
        source,
        "function trimTrailingSlash(path) {",
        "function fileChangeEntries(p) {",
    );
    assert!(
        display.contains(r#"return value === "/" ? value : value.replace(/\/+$/,"");"#),
        "trailing slash trimming must preserve / as a valid project root"
    );
    assert!(
        display.contains("if (root === \"/\") return value.slice(1);"),
        "absolute files under a / project root should display without the leading slash"
    );
}

#[test]
fn browser_displays_worktree_file_changes_relatively() {
    let source = app_js();
    let display = between(
        source,
        "function currentThreadWorkspaceRoot() {",
        "function fileChangeEntries(p) {",
    );
    assert!(
        display.contains("state.threadIndex.get(String(state.threadId))")
            && display.contains("meta.thread.workspace_root")
            && display.contains("|| currentProjectDir()"),
        "file-change display should strip the active thread workspace root, falling back to the project root"
    );
}

#[test]
fn browser_surfaces_markdown_overlay_fallback_warning() {
    let source = app_js();
    let markdown_overlay = between(
        source,
        "async function renderMarkdownCodeOverlay(path, highlightRes, projectId, threadId, requestId) {",
        "function showMarkdownCodeOverlay() {",
    );
    assert!(
        markdown_overlay
            .contains("showCodeOverlayWarning(\"Markdown preview unavailable; showing source.\")")
            && markdown_overlay.contains("setCodeSourceToggle(false);"),
        "Markdown preview fallback should be visible while keeping source fallback usable"
    );
    assert!(
        markdown_overlay.contains(
            "if (!rendered || typeof rendered.html !== \"string\") {\n        throw new Error(\"Markdown renderer returned an invalid response\");\n      }"
        ) && markdown_overlay
            .contains("if (typeof html !== \"string\") throw new Error(\"Markdown renderer returned an invalid response\");"),
        "invalid Markdown render payloads should take the visible fallback path"
    );
    let warning = between(
        source,
        "function showCodeOverlayWarning(message) {",
        "function showMarkdownCodeOverlay() {",
    );
    assert!(
        warning.contains("view.prepend(banner);")
            && warning.contains("banner.className = \"code-overlay-warning\"")
            && warning.contains("if (existing) existing.remove();"),
        "overlay warning should be rendered as a visible, deduplicated banner"
    );
}

#[test]
fn browser_scopes_source_overlay_async_results_to_open_request() {
    let source = app_js();
    let open = between(
        source,
        "async function openCodeOverlay(path, line) {",
        "async function renderMarkdownCodeOverlay",
    );
    assert!(
        open.contains("const requestId = Math.random().toString(36).slice(2);")
            && open.contains("$(\"codeOverlay\").dataset.requestId = requestId;")
            && open.contains("if (!codeOverlayRequestMatches(path, projectId, requestId)) return;")
            && open.contains(
                "await renderMarkdownCodeOverlay(path, res, projectId, threadId, requestId);"
            ),
        "source overlay opens should stamp and validate a per-open request token"
    );
    let markdown_overlay = between(
        source,
        "async function renderMarkdownCodeOverlay(path, highlightRes, projectId, threadId, requestId) {",
        "function showCodeOverlayWarning(message) {",
    );
    assert!(
        markdown_overlay
            .matches("codeOverlayRequestMatches(path, projectId, requestId)")
            .count()
            >= 3
            && markdown_overlay.contains("state.codeOverlaySource = { path, line, requestId,"),
        "Markdown overlay async raw/render completions should reject stale request tokens"
    );
}

fn between<'a>(haystack: &'a str, start: &str, end: &str) -> &'a str {
    let start_index = haystack
        .find(start)
        .unwrap_or_else(|| panic!("start marker not found: {start}"));
    let content_start = start_index + start.len();
    let end_index = haystack[content_start..]
        .find(end)
        .map(|offset| content_start + offset)
        .unwrap_or_else(|| panic!("end marker not found after {start}: {end}"));
    &haystack[content_start..end_index]
}

fn assert_order(haystack: &str, first: &str, second: &str) {
    let first_index = haystack
        .find(first)
        .unwrap_or_else(|| panic!("first marker not found: {first}"));
    let second_index = haystack
        .find(second)
        .unwrap_or_else(|| panic!("second marker not found: {second}"));
    assert!(
        first_index < second_index,
        "`{first}` should appear before `{second}`"
    );
}

/// The picker groups models by harness only when the draft has a choice of one; an existing thread
/// loads its own harness's group alone; and a draft names its harness only when it picked one.
#[test]
fn browser_groups_the_picker_by_harness_only_with_a_choice() {
    let source = app_js();
    let render_models = between(
        source,
        "function renderModelSelect() {",
        "function modelOptionLabel(m) {",
    );
    assert_order(
        render_models,
        "if (state.harnesses.length > 1) {",
        "const group = document.createElement(\"optgroup\");",
    );
    assert!(
        render_models.contains("group.label = h.name;")
            && render_models.contains("o.dataset.harness = m.harness || \"\";"),
        "each group is labelled with its declaration and each option names its harness"
    );

    let open_thread = between(
        source,
        "async function openThread(pid, tid, title, opts) {",
        "function clearWsReconnectTimer()",
    );
    assert_order(
        open_thread,
        "state.threadHarness = res.harness || null;",
        "loadProjectModels(pid, { harness:state.threadHarness });",
    );
    let load_catalog = between(
        source,
        "async function loadProjectModels(pid, opts) {",
        "// Reload re-runs discovery",
    );
    assert!(
        load_catalog.contains(
            "const scope = opts.harness ? `?harness=${encodeURIComponent(opts.harness)}` : \"\";"
        ) && load_catalog.contains("api(\"GET\", `/api/projects/${pid}/models${scope}`)"),
        "an existing thread's catalog request is scoped to its harness"
    );

    let start = between(
        source,
        "async function startDraftThread(text, attachments) {",
        "const tid = res && res.thread_id;",
    );
    assert!(
        start.contains("...(draftHarnessChoice(draft) ? { harness: draft.harness } : {})"),
        "the start request names the draft's harness only when there was a choice"
    );
    assert!(
        source.contains("return !!draft && !!draft.harness && state.harnesses.length > 1;"),
        "a choice exists only with more than one declaration"
    );
    assert!(
        source.contains("`Create a new thread to use models from harness ${model.harness}.`"),
        "an existing thread refuses another harness's model"
    );
    assert!(
        source.contains("/harnesses/${encodeURIComponent(harness)}/mcp${query}`"),
        "MCP requests address the active thread's harness instance"
    );
    assert!(
        source.contains("?thread=${encodeURIComponent(thread)}"),
        "MCP status names the open thread as a hint"
    );
    // The sidebar names a thread's harness only when there is more than one to tell apart, and
    // learns the declarations at start so a view scoped to one thread still knows them all.
    let thread_row = between(source, "function threadRow(pid, t) {", "const menuBtn");
    assert!(
        thread_row.contains(
            "if (t.harness && state.knownHarnesses.size > 1) el.title = `${title} · harness ${t.harness}`;"
        ),
        "a sidebar row names its harness only when several are known"
    );
    assert!(
        source.contains("harness:payload.harness,")
            && source.contains("await loadDeclaredHarnesses();"),
        "thread summaries keep their harness and the declarations load at start"
    );
}

/// The harness's capability flags arrive with the project model list, and the composer's mode,
/// permission, model, effort, and compaction controls are gated on them (spec §13.5).
#[test]
fn browser_gates_controls_on_harness_capabilities() {
    let source = app_js();
    for needle in [
        "state.harnessCapabilities = Object.fromEntries(",
        "function harnessCan(flag)",
        "harnessCan(\"plan_build_modes\")",
        "harnessCan(\"reasoning_effort\")",
        "harnessCan(\"per_turn_model\")",
        "harnessCan(\"context_compaction\")",
        "harnessCan(\"live_approvals\")",
        // An <option> title is not rendered inside a native select; the reason sits on the select.
        "else $(\"permissionPresetSel\").title = \"This harness cannot route approvals to the browser.\";",
    ] {
        assert!(source.contains(needle), "app.js must contain {needle:?}");
    }

    let index = include_str!("../static/index.html");
    assert!(
        index.contains("id=\"modeField\""),
        "the mode field has a stable hook to hide"
    );
    assert!(
        index.contains("id=\"presetAskFirst\""),
        "the ask-first preset option has a stable hook to disable"
    );
}

/// A grid track sized `1fr` is `minmax(auto, 1fr)`: it cannot shrink below the min-content width of
/// its widest item, so a single unwrappable line (a one-line summary, a long path) widens the track
/// and pushes the row off the right edge of a phone screen. Every flexible track must state its
/// minimum explicitly — `minmax(0,1fr)`, or another deliberate floor such as `minmax(360px,1fr)`.
#[test]
fn css_flexible_grid_tracks_state_their_minimum() {
    let css = strip_css_comments(include_str!("../static/app.css"));
    let mut offenders = Vec::new();
    for property in [
        "grid-template-columns",
        "grid-template-rows",
        "grid-auto-columns",
        "grid-auto-rows",
    ] {
        let mut rest = css.as_str();
        while let Some(at) = rest.find(property) {
            rest = &rest[at + property.len()..];
            let Some(value) = rest.trim_start().strip_prefix(':') else {
                continue;
            };
            let end = value.find([';', '}']).unwrap_or(value.len());
            let value = &value[..end];
            if has_bare_fr_track(value) {
                offenders.push(format!("{property}:{}", value.trim()));
            }
        }
    }
    assert!(
        offenders.is_empty(),
        "flexible grid tracks must be wrapped in minmax(<min>, <n>fr), e.g. minmax(0,1fr): {offenders:?}"
    );
}

fn strip_css_comments(css: &str) -> String {
    let mut out = String::with_capacity(css.len());
    let mut rest = css;
    while let Some(start) = rest.find("/*") {
        out.push_str(&rest[..start]);
        rest = rest[start + 2..]
            .find("*/")
            .map_or("", |end| &rest[start + 2 + end + 2..]);
    }
    out.push_str(rest);
    out
}

/// Whether `value` has an `<n>fr` track outside any `minmax(...)`.
fn has_bare_fr_track(value: &str) -> bool {
    let mut outside = String::new();
    let mut rest = value;
    while let Some(start) = rest.find("minmax(") {
        outside.push_str(&rest[..start]);
        let mut depth = 0usize;
        let mut close = rest.len();
        for (i, c) in rest[start..].char_indices() {
            match c {
                '(' => depth += 1,
                ')' => {
                    depth -= 1;
                    if depth == 0 {
                        close = start + i + 1;
                        break;
                    }
                }
                _ => {}
            }
        }
        outside.push(' ');
        rest = &rest[close..];
    }
    outside.push_str(rest);
    outside
        .split(|c: char| !(c.is_ascii_alphanumeric() || c == '.'))
        .any(|token| {
            token
                .strip_suffix("fr")
                .is_some_and(|n| !n.is_empty() && n.chars().all(|c| c.is_ascii_digit() || c == '.'))
        })
}

#[test]
fn browser_keeps_workspace_sizes_beside_the_thread_projection() {
    let source = app_js();
    // Sizes are read off the list response in one place, into the side maps, after the generation
    // check and whatever reconciliation decides; no summary field ever carries one.
    assert_eq!(source.matches("worktree_size").count(), 1);
    assert_eq!(source.matches("checkout_size").count(), 1);
    let run = between(
        source,
        "function runProjectThreadRefresh(pid, refresh) {",
        "function renderProjectThreads(pid) {",
    );
    assert_order(
        run,
        "if (generation !== refresh.wantedGeneration) continue;",
        "rememberWorkspaceSizes(pid, response);",
    );
    assert_order(
        run,
        "rememberWorkspaceSizes(pid, response);",
        "const reconciliation = rememberProjectThreads(",
    );
    assert!(run.contains("if (!reconciliation.rebuilt) paintProjectWorkspaceSizes(pid);"));

    // A list that changed nothing but sizes returns before the rows, the Agents popover and the
    // sub-agent link cache are touched.
    let remember = between(
        source,
        "function rememberProjectThreads(pid, threads, conflictThreadIds, locallyDeletingThreadIds) {",
        "function knownProjectThreads(pid) {",
    );
    assert!(
        remember.contains("state.renderedThreadBoxes.has(projectId)")
            && remember.contains("projectThreadDeletionsKey(projectId) === deletionsBefore")
            && remember.contains("sameThreadProjection(previousThreads, normalized)")
    );
    assert_order(
        remember,
        "return { stale, malformed:false, conflicts, rebuilt:false };",
        "state.projectThreads.set(projectId, normalized);",
    );
    assert_order(
        remember,
        "return { stale, malformed:false, conflicts, rebuilt:false };",
        "renderSubagentsButton();",
    );
    let projects = between(
        source,
        "async function loadProjects() {",
        "function restoreLastThread(listedProjectIds) {",
    );
    assert!(projects.contains("state.renderedThreadBoxes.clear();"));
    let refresh_all = between(
        source,
        "async function refreshKnownThreadLists() {",
        "function knownThreadForId(pid, tid) {",
    );
    assert_order(
        refresh_all,
        "if (state.threadListRebuilds === rebuildsBefore) return;",
        "renderSubagentsButton();",
    );

    // The row badge is a sibling of the title element, which renames rebuild; a row being deleted
    // shows none.
    let row = between(
        source,
        "function threadRow(pid, t) {",
        "function deletingThreadRow(",
    );
    assert!(row.contains("paintWorkspaceSizeBadge(sizeBadge, worktreeSize.size, \"Worktree\");"));
    assert!(row.contains("row.append(el, sizeBadge, menuBtn, menu);"));
    let deleting = between(
        source,
        "function deletingThreadRow(",
        "function applyThreadTitleToElement(",
    );
    assert!(!deleting.contains("paintWorkspaceSizeBadge") && !deleting.contains("worktreeSizes"));

    // Sizes come only from a list whose rows are all valid, as reconciliation rejects the others.
    assert!(run.contains(
        "if (response.threads.every(raw => validThreadProjection(\"summary\", threadListSummary(raw)))) {"
    ));
}
