use std::fmt;
use std::path::{Component, Path, PathBuf};
use std::sync::LazyLock;
use std::time::Duration;

use axum::{
    Router,
    extract::{DefaultBodyLimit, Path as AxumPath, Query, State},
    middleware::{self, Next},
    response::{IntoResponse, Json, Response},
    routing::{delete, get, patch, post},
};
use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64_STANDARD};
use chrono::Utc;
use futures::{StreamExt, future::join_all};
use serde::Deserialize;
use tracing::{debug, error, info, warn};

use crate::log_fields::display_opt;

use giskard_core::error::{HarnessError, PersistError};
use giskard_core::ids::{InputId, ProjectId, ThreadId};
use giskard_core::model::{ModelDescriptor, ModelRef};
use giskard_core::thread::ThreadKind;
use giskard_core::turn::{TurnMode, TurnModel, TurnOverrides};
use giskard_core::user_input::UserInput;
use giskard_git_parser::{
    GitNumstatEntry, apply_numstat_counts, index_numstat, parse_git_log_numstat,
    parse_git_name_status, parse_git_numstat, parse_git_ref_listing, parse_git_status,
};
use giskard_harness::{HarnessCapabilities, HarnessProvider};
use giskard_persist::Config;
use giskard_persist::store::{
    ProjectConfig, ThreadFile, ThreadGitWorkspace, ThreadRecency, ThreadWorktree,
};
use giskard_proto::*;
use tokio::io::AsyncReadExt;
use tokio::process::Command as TokioCommand;

use crate::AppState;
use crate::auth::{SESSION_COOKIE, auth_middleware, create_session_cookie};
use crate::file_scope::{FileScope, within_browse_roots};
use crate::thread_graph::{
    descendant_deletion_order, effective_thread_workspace_root as effective_workspace_root,
    graph_issue, inherited_git_workspace_owner, load_thread_graph, project_workspace_root,
};
use crate::workspace_sizes::{RefreshError, RootRef};

const PROJECT_LIFECYCLE_LOCK_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_THREAD_TITLE_CHARS: usize = 120;
const GENERATED_THREAD_TITLE_CHARS: usize = 72;
const GENERATED_THREAD_TITLE_WORDS: usize = 8;
const MAX_ATTACHMENTS_PER_MESSAGE: usize = 8;
const MAX_ATTACHMENT_BYTES: usize = 25 * 1024 * 1024;
const MAX_TOTAL_ATTACHMENT_BYTES: usize = 25 * 1024 * 1024;
const MAX_ATTACHMENT_HTTP_BODY_BYTES: usize = 40 * 1024 * 1024;
const MAX_ATTACHMENT_NAME_BYTES: usize = 255;
const MAX_ATTACHMENT_MIME_BYTES: usize = 127;
const GIT_COMMAND_TIMEOUT: Duration = Duration::from_secs(3);
const MAX_HISTORY_PAGE_TURNS: usize = 100;
const MAX_ITEM_PAGE_ITEMS: usize = 100;

#[derive(Clone)]
struct HttpRequestContext {
    method: axum::http::Method,
    path: String,
}

tokio::task_local! {
    static HTTP_REQUEST_CONTEXT: HttpRequestContext;
}

pub(crate) async fn http_request_context_middleware(
    request: axum::extract::Request,
    next: Next,
) -> Response {
    let context = HttpRequestContext {
        method: request.method().clone(),
        path: request.uri().path().to_owned(),
    };
    HTTP_REQUEST_CONTEXT.scope(context, next.run(request)).await
}

pub fn protected_routes(state: AppState) -> Router<AppState> {
    Router::new()
        .route("/api/projects", get(list_projects).post(create_project))
        .route("/api/harnesses", get(list_harnesses))
        .route(
            "/api/projects/{id}",
            get(get_project).delete(delete_project),
        )
        .route(
            "/api/projects/{id}/threads",
            get(list_threads).post(open_thread),
        )
        .route(
            "/api/projects/{id}/threads/start",
            post(start_thread_with_message)
                .layer(DefaultBodyLimit::max(MAX_ATTACHMENT_HTTP_BODY_BYTES)),
        )
        .route(
            "/api/projects/{id}/threads/{parent_thread_id}/subagent-links/{item_id}/open",
            post(open_subagent_link),
        )
        .route(
            "/api/projects/{id}/threads/{thread_id}",
            delete(delete_thread),
        )
        .route(
            "/api/projects/{id}/threads/{thread_id}/title",
            patch(rename_thread),
        )
        .route(
            "/api/projects/{id}/threads/{thread_id}/archive",
            post(archive_thread),
        )
        .route(
            "/api/projects/{id}/threads/{thread_id}/workspace-size/refresh",
            post(refresh_thread_workspace_size),
        )
        .route(
            "/api/projects/{id}/workspace-size/refresh",
            post(refresh_checkout_size),
        )
        .route(
            "/api/projects/{id}/threads/{thread_id}/deletion-impact",
            get(thread_deletion_impact),
        )
        .route(
            "/api/projects/{id}/threads/{thread_id}/deletion",
            get(thread_deletion_progress).delete(dismiss_thread_deletion),
        )
        .route(
            "/api/projects/{id}/threads/{thread_id}/deletion/cancel",
            post(cancel_thread_deletion),
        )
        .route(
            "/api/projects/{id}/threads/{thread_id}/history",
            get(thread_history),
        )
        .route(
            "/api/projects/{id}/threads/{thread_id}/turns/{turn_id}/diffs/{diff_id}",
            get(captured_diff),
        )
        .route(
            "/api/projects/{id}/threads/{thread_id}/turns/{turn_id}/items/{item_id}/command-output",
            get(command_output),
        )
        .route(
            "/api/projects/{id}/threads/{thread_id}/turns/{turn_id}/items/{item_id}/command-output-links",
            get(command_output_links),
        )
        .route(
            "/api/projects/{id}/threads/{thread_id}/turns/{turn_id}/items/{item_id}/tool-output",
            get(tool_output),
        )
        .route(
            "/api/projects/{id}/threads/{thread_id}/turns/{turn_id}/items/{item_id}",
            get(turn_item),
        )
        .route(
            "/api/projects/{id}/threads/{thread_id}/turns/{turn_id}/items",
            get(turn_items),
        )
        // File reads name their thread in the path rather than leaving it implicit. The workspace a
        // read is answered from is the thread's, so the thread has to be part of the request; a
        // caller that could omit it would be answered from somewhere it never asked about.
        .route(
            "/api/projects/{id}/threads/{thread_id}/highlight",
            get(highlight_file),
        )
        .route(
            "/api/projects/{id}/threads/{thread_id}/raw",
            get(download_file),
        )
        .route(
            "/api/projects/{id}/threads/{thread_id}/image",
            get(image_file),
        )
        .route("/api/projects/{id}/git/status", get(git_status))
        .route("/api/projects/{id}/git/diff", get(git_diff))
        .route("/api/projects/{id}/git/commit", get(git_commit_files))
        .route(
            "/api/projects/{id}/threads/{thread_id}/linkify",
            post(linkify),
        )
        .route(
            "/api/projects/{id}/threads/{thread_id}/render",
            post(render_markdown),
        )
        .route("/api/browse", get(browse))
        .route("/api/browse/roots", get(browse_roots))
        .route("/api/browse/mkdir", post(browse_mkdir))
        .route("/api/projects/{id}/models", get(project_list_models))
        .route(
            "/api/projects/{id}/harnesses/{name}/mcp",
            get(list_mcp_servers),
        )
        .route(
            "/api/projects/{id}/harnesses/{name}/mcp/reload",
            post(reload_mcp_servers),
        )
        .route(
            "/api/projects/{id}/harnesses/{name}/mcp/oauth-login",
            post(start_mcp_oauth_login),
        )
        .route("/api/status", get(app_status))
        .route("/api/tokens", get(global_tokens))
        .route("/api/projects/{id}/tokens", get(project_tokens))
        .route("/api/logout", post(logout))
        .route("/api/ws-ticket", get(crate::ws::ws_ticket))
        .route("/api/ws", get(crate::ws::ws_handler))
        .layer(middleware::from_fn_with_state(state, auth_middleware))
}

pub fn public_routes() -> Router<AppState> {
    Router::new()
        .route("/", get(index))
        .route("/favicon.svg", get(favicon_svg))
        // Assets are served under content-hashed paths (see build.rs) so they can be cached
        // immutably: the URL changes exactly when the bytes do, so an upgraded binary can never be
        // shadowed by a stale browser cache. `index.html` (served no-cache) points at the current
        // hashes.
        .route(APP_JS_PATH, get(app_js))
        .route(APP_CSS_PATH, get(app_css))
        // The service worker must live at a stable root path so it controls the whole origin and so
        // the browser's update check can re-fetch the same URL — hence not content-hashed.
        .route("/sw.js", get(service_worker))
        .route("/api/login", post(login))
}

/// Build/version identity, stamped in by `build.rs`: a human-readable git short hash (with a
/// `-dirty` suffix for uncommitted builds) shown in the Settings panel, and content hashes of the
/// two assets used as cache-busting path segments.
const GIT_HASH: &str = env!("GISKARD_GIT_HASH");
const UI_VERSION: &str = env!("GISKARD_JS_HASH");
const APP_JS_PATH: &str = concat!("/app.", env!("GISKARD_JS_HASH"), ".js");
const APP_CSS_PATH: &str = concat!("/app.", env!("GISKARD_CSS_HASH"), ".css");

/// Immutable caching is safe because the asset URL carries a content hash.
const ASSET_CACHE_CONTROL: &str = "public, max-age=31536000, immutable";

/// `index.html` with its placeholders resolved once at startup: the hashed asset URLs and the build
/// version (exposed to the browser as a `<meta>` tag, which the strict CSP allows where an inline
/// script would be blocked).
static INDEX_HTML: LazyLock<String> = LazyLock::new(|| {
    include_str!("../static/index.html")
        .replace("__APP_CSS__", APP_CSS_PATH)
        .replace("__APP_JS__", APP_JS_PATH)
        .replace("__GISKARD_VERSION__", GIT_HASH)
        .replace("__GISKARD_UI_VERSION__", UI_VERSION)
});

/// Serve the single-page desktop UI (§13). Self-contained HTML/CSS/JS (no npm); it authenticates
/// via `/api/login` and drives the app through the same REST + WS API as any client. The script
/// and stylesheet ship as separate same-origin assets (below) so the Content-Security-Policy can
/// enforce a strict `script-src 'self'` with no inline execution. Served `no-cache` so the browser
/// always revalidates the HTML and thus always picks up the current hashed asset URLs.
async fn index() -> impl IntoResponse {
    (
        [(axum::http::header::CACHE_CONTROL, "no-cache")],
        axum::response::Html(INDEX_HTML.as_str()),
    )
}

async fn app_js() -> impl IntoResponse {
    (
        [
            (
                axum::http::header::CONTENT_TYPE,
                "application/javascript; charset=utf-8",
            ),
            (axum::http::header::CACHE_CONTROL, ASSET_CACHE_CONTROL),
        ],
        include_str!("../static/app.js"),
    )
}

async fn app_css() -> impl IntoResponse {
    (
        [
            (axum::http::header::CONTENT_TYPE, "text/css; charset=utf-8"),
            (axum::http::header::CACHE_CONTROL, ASSET_CACHE_CONTROL),
        ],
        include_str!("../static/app.css"),
    )
}

/// The notification service worker. Served no-cache from the root so it controls the whole origin
/// and the browser revalidates it on each update check (the service-worker lifecycle then rolls it
/// over). It carries no version-specific content, so unlike the app assets it isn't content-hashed.
async fn service_worker() -> impl IntoResponse {
    (
        [
            (
                axum::http::header::CONTENT_TYPE,
                "text/javascript; charset=utf-8",
            ),
            (axum::http::header::CACHE_CONTROL, "no-cache"),
        ],
        include_str!("../static/sw.js"),
    )
}

async fn favicon_svg() -> impl IntoResponse {
    (
        [(axum::http::header::CONTENT_TYPE, "image/svg+xml")],
        include_str!("../static/favicon.svg"),
    )
}

/// Best-effort client identity for login audit logs. The socket peer is not threaded through the
/// router, so this reports `X-Forwarded-For` — meaningful exactly when Giskard sits behind a
/// trusted reverse proxy that sets it (the recommended deployment), and attacker-controlled
/// otherwise, so treat it as diagnostic only.
fn login_client(headers: &axum::http::HeaderMap) -> String {
    headers
        .get("x-forwarded-for")
        .and_then(|v| v.to_str().ok())
        .map(|v| v.to_string())
        .unwrap_or_else(|| "unknown".into())
}

async fn login(
    State(state): State<AppState>,
    headers: axum::http::HeaderMap,
    Json(req): Json<LoginRequest>,
) -> Result<axum::response::Response, (axum::http::StatusCode, String)> {
    // Brute-force lockout runs before the (memory-hard) Argon2 verification so a flood of wrong
    // passwords can neither guess the password nor burn server CPU/RAM.
    if let Err(remaining) = state.login_throttle.check() {
        let retry_after = remaining.as_secs().max(1);
        warn!(
            client = %login_client(&headers),
            retry_after_secs = retry_after,
            "login rejected: throttled after repeated failures"
        );
        let mut response = (
            axum::http::StatusCode::TOO_MANY_REQUESTS,
            format!("too many failed login attempts; retry in {retry_after}s"),
        )
            .into_response();
        if let Ok(value) = axum::http::HeaderValue::from_str(&retry_after.to_string()) {
            response
                .headers_mut()
                .insert(axum::http::header::RETRY_AFTER, value);
        }
        return Ok(response);
    }

    let config = state
        .store
        .load_config()
        .await
        .map_err(|e| (axum::http::StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;

    let hash = if let Some(h) = config.auth.password_hash.as_deref() {
        Some(h.to_string())
    } else {
        std::env::var("GISKARD_PASSWORD_HASH").ok()
    };

    let ok = match hash.as_deref() {
        Some(h) => verify_password(&req.password, h),
        None => {
            warn!("no password hash configured, denying login");
            false
        }
    };

    if !ok {
        let (failures, lockout) = state.login_throttle.record_failure();
        // Stable, greppable line for external log watchers (e.g. fail2ban on the proxy host).
        warn!(
            client = %login_client(&headers),
            consecutive_failures = failures,
            lockout_secs = lockout.map(|d| d.as_secs()).unwrap_or(0),
            "login failed: invalid password"
        );
        return Ok(Json(LoginResponse { ok: false }).into_response());
    }

    state.login_throttle.record_success();
    info!(client = %login_client(&headers), "login succeeded");

    let lifetime_secs = (config.auth.session_days as u64) * 86400;
    let expiry = (Utc::now().timestamp() as u64) + lifetime_secs;
    let cookie = create_session_cookie(
        expiry,
        &state.session_key,
        config.server.secure_cookies,
        lifetime_secs,
    )
    .map_err(|e| {
        error!("failed to sign session cookie: {e}");
        (
            axum::http::StatusCode::INTERNAL_SERVER_ERROR,
            "failed to create session cookie".to_string(),
        )
    })?;

    let mut response = Json(LoginResponse { ok: true }).into_response();
    let cookie = axum::http::HeaderValue::from_str(&cookie).map_err(|e| {
        error!("failed to create session cookie header: {e}");
        (
            axum::http::StatusCode::INTERNAL_SERVER_ERROR,
            "failed to create session cookie".to_string(),
        )
    })?;
    response
        .headers_mut()
        .insert(axum::http::header::SET_COOKIE, cookie);
    Ok(response)
}

async fn logout() -> impl IntoResponse {
    let expired = format!("{SESSION_COOKIE}=expired; HttpOnly; SameSite=Strict; Path=/; Max-Age=0");
    (
        [(axum::http::header::SET_COOKIE, expired)],
        Json(LoginResponse { ok: false }),
    )
}

fn verify_password(password: &str, hash: &str) -> bool {
    use argon2::{Argon2, PasswordHash, PasswordVerifier};
    match PasswordHash::new(hash) {
        Ok(parsed) => Argon2::default()
            .verify_password(password.as_bytes(), &parsed)
            .is_ok(),
        Err(e) => {
            error!("invalid password hash: {e}");
            false
        }
    }
}

async fn list_projects(
    State(state): State<AppState>,
) -> Result<Json<ListProjectsResponse>, ApiError> {
    let index = state.store.load_project_index().await?;
    let projects = index
        .projects
        .iter()
        .map(|e| ProjectSummary {
            id: e.id,
            name: e.name.clone(),
            dir: e.dir.clone(),
            created_at: e.created_at,
        })
        .collect();
    Ok(Json(ListProjectsResponse { projects }))
}

async fn create_project(
    State(state): State<AppState>,
    Json(req): Json<CreateProjectRequest>,
) -> Result<Json<CreateProjectResponse>, ApiError> {
    let id = ProjectId::new();
    let config = state.store.load_config().await?;
    // `browse.roots` must confine more than the folder picker: a project's directory becomes the
    // agent's workspace, which the file endpoints may always read, so an arbitrary `dir` in this
    // API request would bypass the picker's confinement entirely.
    ensure_dir_within_browse_roots(&req.dir, &config.browse.roots)?;
    if let Some(ws_root) = &req.workspace_root {
        ensure_dir_within_browse_roots(ws_root, &config.browse.roots)?;
    }
    let catalog = state.registry.harness_catalog();
    let harness = req
        .harness
        .as_deref()
        .unwrap_or_else(|| catalog.default_name());
    if catalog.get(harness).is_none() {
        let declared = catalog.names().collect::<Vec<_>>().join(", ");
        debug!(
            harness,
            declared = %declared,
            action = "create_project",
            "rejecting project creation on an undeclared harness"
        );
        return Err(ApiError::BadRequest(format!(
            "unknown harness {harness:?}; declared: {declared}"
        )));
    }
    state
        .store
        .create_project(id, &req.name, &req.dir, harness)
        .await?;

    if let Some(ws_root) = &req.workspace_root {
        let mut config = state
            .store
            .load_project(id)
            .await?
            .ok_or(ApiError::NotFound)?;
        config.workspace_root = Some(ws_root.clone());
        state.store.save_project(&config).await?;
    }

    Ok(Json(CreateProjectResponse { id }))
}

/// `GET /api/harnesses` — the declared harnesses in declaration order, the default marked.
async fn list_harnesses(State(state): State<AppState>) -> Json<ListHarnessesResponse> {
    let catalog = state.registry.harness_catalog();
    Json(ListHarnessesResponse {
        harnesses: catalog
            .iter()
            .map(|(name, declaration)| HarnessDeclarationSummary {
                name: name.to_owned(),
                kind: declaration.kind().to_string(),
                default: declaration.default,
            })
            .collect(),
    })
}

async fn get_project(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<ProjectId>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let config = state
        .store
        .load_project(id)
        .await?
        .ok_or(ApiError::NotFound)?;
    let value = serde_json::to_value(config)
        .map_err(|e| ApiError::Internal(format!("failed to serialize project: {e}")))?;
    Ok(Json(value))
}

async fn delete_project(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<ProjectId>,
) -> Result<axum::http::StatusCode, ApiError> {
    // The cascade holds the lifecycle lock below; waiting on it would only time out.
    if state.thread_deletions.project_has_running(id) {
        return Err(deletion_running_conflict());
    }
    let _lifecycle_guard = state
        .registry
        .lock_project_lifecycle_with_timeout(id, PROJECT_LIFECYCLE_LOCK_TIMEOUT)
        .await
        .map_err(harness_api_error)?;
    state
        .store
        .load_project(id)
        .await?
        .ok_or(ApiError::NotFound)?;
    let thread_ids = state.store.list_threads(id).await?;
    for thread_id in thread_ids {
        let runtime = state.registry.thread_runtime(thread_id).await;
        if runtime
            .as_ref()
            .is_some_and(|runtime| runtime.live_is_active())
            || runtime
                .as_ref()
                .is_some_and(|runtime| runtime.has_active_turn())
        {
            return Err(ApiError::Conflict(
                "project has a thread with an active turn; stop it before removing the project"
                    .into(),
            ));
        }
        if runtime
            .as_ref()
            .is_some_and(|runtime| runtime.has_running_tasks())
        {
            return Err(ApiError::Conflict(
                "project has a thread with running commands; stop them before removing the project"
                    .into(),
            ));
        }
    }
    state
        .registry
        .delete_project(id)
        .await
        .map_err(harness_api_error)?;
    state.registry.remove_project_model_catalog(id).await;
    // Forced: the user confirmed a project-scope deletion, and a thread whose worktree still holds
    // work must not be able to strand the whole project half-deleted.
    //
    // Placed between the two deletions on purpose. After the registry, because that is what shuts
    // the agents down, and a checkout must not be pulled out from under a session still running in
    // it — and because a registry failure returns early, which would otherwise leave every thread
    // file naming a checkout that is already gone. Before the thread files, because they are the
    // only record of where each checkout is.
    for thread_id in state.store.list_threads(id).await? {
        let Some(worktree) = state
            .store
            .load_thread(id, thread_id)
            .await?
            .and_then(|tf| tf.git_workspace)
            .and_then(|ws| ws.as_worktree().cloned())
        else {
            continue;
        };
        // Deliberately ignored, unlike the per-thread route: this confirmation is project-scoped and
        // already forced, so one thread whose checkout will not come down must not strand the whole
        // project half-deleted. The helper logs what it could not remove.
        let _ = remove_worktree_for_deleted_thread(
            &worktree,
            thread_id,
            "delete_project",
            /*force*/ true,
        )
        .await;
    }
    state.store.delete_project(id).await?;
    state.thread_deletions.forget_project(id);
    Ok(axum::http::StatusCode::NO_CONTENT)
}

/// A thread inside a running deletion is retired and about to lose its files; nothing may
/// change it, open it, or delete it a second time until the cascade stops.
async fn reject_thread_mutation_if_deleting(
    state: &AppState,
    thread_id: ThreadId,
) -> Result<(), ApiError> {
    if state.thread_deletions.deleting_root(thread_id).is_some() {
        return Err(ApiError::Conflict("thread is being deleted".into()));
    }
    Ok(())
}

async fn reject_thread_mutation_if_live(
    state: &AppState,
    thread_id: ThreadId,
) -> Result<(), ApiError> {
    reject_thread_mutation_if_deleting(state, thread_id).await?;
    reject_thread_mutation_if_live_ignoring_fence(state, thread_id).await
}

/// The liveness half of [`reject_thread_mutation_if_live`], for the deletion handler re-checking
/// a subtree it has already fenced itself.
async fn reject_thread_mutation_if_live_ignoring_fence(
    state: &AppState,
    thread_id: ThreadId,
) -> Result<(), ApiError> {
    let runtime = state.registry.thread_runtime(thread_id).await;
    if runtime
        .as_ref()
        .is_some_and(|runtime| runtime.has_active_turn())
        || runtime
            .as_ref()
            .is_some_and(|runtime| runtime.live_is_active())
    {
        return Err(ApiError::Conflict(
            "thread has an active turn; stop it before archiving or deleting".into(),
        ));
    }
    if runtime
        .as_ref()
        .is_some_and(|runtime| !runtime.tasks_snapshot().1.is_empty())
    {
        return Err(ApiError::Conflict(
            "thread has running commands; stop them before archiving or deleting".into(),
        ));
    }
    Ok(())
}

async fn list_threads(
    State(state): State<AppState>,
    AxumPath(project_id): AxumPath<ProjectId>,
) -> Result<Json<ListThreadsResponse>, ApiError> {
    // Deletion records are read on both sides of the thread reads, and a listed thread carries one
    // if either read found it. A deletion that finishes in between removes the thread first and its
    // record second, so a read taken only after could list the thread with no deletion running; one
    // that starts in between registers its record after a read taken only before. Either way the
    // response would show a state that never existed, and the browser, which takes the list as
    // authoritative, would drop its own record and stop polling — leaving the row behind in a tab
    // with no socket open, such as the draft that replaces a deleted open thread.
    let mut deletions_before = state.thread_deletions.project_progress(project_id);
    let thread_ids = state.store.list_threads(project_id).await?;
    let mut loaded = Vec::new();
    for tid in thread_ids {
        match state.store.load_thread(project_id, tid).await {
            Ok(Some(tf)) => loaded.push(tf),
            Ok(None) => {}
            Err(e) => {
                warn!(
                    %project_id,
                    thread_id = %tid,
                    error = %e,
                    "failed to load thread while listing project; omitting thread"
                );
            }
        }
    }
    let graph = loaded
        .iter()
        .cloned()
        .map(|thread| (thread.id, thread))
        .collect();
    for thread in &loaded {
        if let Some(issue) = graph_issue(&graph, thread) {
            error!(
                %project_id,
                thread_id = %thread.id,
                parent_thread_id = display_opt(thread.parent_thread_id),
                kind = ?thread.kind,
                issue,
                action = "list_threads",
                "invalid persisted thread graph"
            );
        }
    }
    let project = state
        .store
        .load_project(project_id)
        .await?
        .ok_or(ApiError::NotFound)?;
    let mut deletions_after = state.thread_deletions.project_progress(project_id);
    let mut threads = Vec::with_capacity(loaded.len());
    for thread in &loaded {
        if thread.kind == ThreadKind::Orphan {
            continue;
        }
        let workspace_root = effective_workspace_root(&state.store, &project, thread).await?;
        let mut summary = thread_summary(thread, workspace_root);
        // The later read is the more current one when both have a record.
        summary.deletion = deletions_after
            .remove(&thread.id)
            .or_else(|| deletions_before.remove(&thread.id));
        // The size of the worktree this thread holds, read from the monitor's in-memory table
        // like the deletion records above. A sub-agent working in its owner's worktree has none.
        if thread.git_workspace.is_some() {
            summary.worktree_size = state.workspace_sizes.worktree_size(project_id, thread.id);
        }
        threads.push(summary);
    }
    threads.sort_by_key(|t| std::cmp::Reverse(t.updated_at));
    Ok(Json(ListThreadsResponse {
        threads,
        checkout_size: state.workspace_sizes.checkout_size(project_id),
    }))
}

async fn open_thread(
    State(state): State<AppState>,
    AxumPath(project_id): AxumPath<ProjectId>,
    Json(req): Json<OpenThreadRequest>,
) -> Result<Json<OpenThreadResponse>, ApiError> {
    let app_config = state.store.load_config().await?;
    let project_config = state
        .store
        .load_project(project_id)
        .await?
        .ok_or(ApiError::NotFound)?;
    debug!(
        %project_id,
        thread_id = %req.thread_id,
        action = "open_thread",
        "open thread request"
    );

    let thread_id = req.thread_id;
    reject_thread_mutation_if_deleting(&state, thread_id).await?;
    let Some(persisted) = state.store.load_thread(project_id, thread_id).await? else {
        return Err(ApiError::NotFound);
    };
    // Before anything starts a harness for it: a thread whose turns are still format 1 is listed
    // from its record, but cannot be opened until `giskard-admin migrate-storage` has run.
    state
        .store
        .require_current_turns(project_id, thread_id)
        .await?;
    let catalog =
        project_model_catalog(&state, &project_config, &app_config, &persisted.harness).await;
    let thread_file =
        normalize_persisted_thread_model(&state, project_id, thread_id, &app_config, &catalog)
            .await?
            .ok_or(ApiError::NotFound)?;
    if thread_file.kind == ThreadKind::Orphan {
        return Err(ApiError::NotFound);
    }
    let current_model = thread_file.current_model.as_known().cloned();
    if thread_file.kind == ThreadKind::Primary && current_model.is_none() {
        return Err(ApiError::Internal(format!(
            "primary thread {thread_id} has no authoritative model"
        )));
    }
    if let Some(binding) = state.registry.loaded_thread_binding(thread_id).await {
        let handle = binding.handle();
        return Ok(Json(OpenThreadResponse {
            thread_id: handle.thread,
            harness_thread_id: handle.harness_thread_id.clone(),
            harness: thread_file.harness,
            turn_steering: binding.turn_steering(),
            warning: None,
        }));
    }

    // A thread with a worktree is opened against that worktree, not the project's checkout — and
    // a sub-agent against its parent's, which is where the harness ran it. Resolved after the
    // early return above: an already-attached thread is the common case for this endpoint, and
    // the lookup walks the ownership chain reading persisted parents to answer.
    let ws_root = effective_workspace_root(&state.store, &project_config, &thread_file).await?;

    // Opening an existing thread must not hard-fail when the harness can't attach — most
    // often because the thread's provider was removed from config. The browser opens a
    // thread through this endpoint *before* subscribing over the WebSocket, so a 500 here
    // would make the whole thread unviewable. Degrade to a read-only open instead: the
    // client proceeds to subscribe and the persisted history loads; only new turns fail.
    let open_result = if thread_file.kind == ThreadKind::Subagent {
        state
            .registry
            .attach_subagent_thread(&project_config, &thread_file)
            .await
    } else {
        let current_model = current_model.clone().ok_or_else(|| {
            ApiError::Internal(format!(
                "primary thread {thread_id} has no authoritative model"
            ))
        })?;
        state
            .registry
            .open_thread(
                &project_config,
                &thread_file.harness,
                &ws_root,
                thread_id,
                Some(thread_file.harness_thread_id.clone()),
                current_model,
            )
            .await
    };
    let binding = match open_result {
        Ok(binding) => binding,
        Err(error) => {
            warn!(
                %project_id,
                %thread_id,
                harness_thread_id = %thread_file.harness_thread_id,
                %error,
                action = "open_thread",
                "harness attach failed; opening thread read-only"
            );
            let context = if let Some(current_model) = current_model.as_ref() {
                Some(ReadOnlyProviderContext {
                    provider: current_model.provider.clone(),
                    configured: provider_is_known(
                        &state,
                        &project_config,
                        &thread_file.harness,
                        Some(&app_config),
                        &current_model.provider,
                    )
                    .await,
                })
            } else {
                None
            };
            return Ok(Json(OpenThreadResponse {
                thread_id,
                harness_thread_id: thread_file.harness_thread_id,
                harness: thread_file.harness,
                turn_steering: false,
                warning: Some(read_only_info(
                    context.as_ref(),
                    Some(error.to_string()),
                    thread_id,
                    "open_thread",
                )),
            }));
        }
    };
    let turn_steering = binding.turn_steering();
    let handle = binding.handle().clone();

    if handle.thread != thread_id {
        return Err(ApiError::Internal(format!(
            "harness resumed wrong thread: expected {thread_id}, got {}",
            handle.thread
        )));
    }

    if handle.harness_thread_id != thread_file.harness_thread_id {
        state
            .thread_metadata
            .mutate(project_id, thread_id, |tf| {
                tf.harness_thread_id = handle.harness_thread_id.clone();
            })
            .await?;
    }

    let warning = handle.warning.as_ref().map(|warning| {
        warning_info(
            warning.code.clone(),
            warning.message.clone(),
            warning.detail.clone(),
            thread_id,
            "open_thread",
        )
    });

    Ok(Json(OpenThreadResponse {
        thread_id,
        harness_thread_id: handle.harness_thread_id,
        harness: thread_file.harness,
        turn_steering,
        warning,
    }))
}

async fn open_subagent_link(
    State(state): State<AppState>,
    AxumPath((project_id, parent_thread_id, item_id)): AxumPath<(ProjectId, ThreadId, ItemId)>,
) -> Result<Json<OpenSubagentLinkResponse>, ApiError> {
    let thread_id = tokio::time::timeout(
        PROJECT_LIFECYCLE_LOCK_TIMEOUT,
        state
            .registry
            .open_subagent_link(project_id, parent_thread_id, item_id),
    )
    .await
    .map_err(|_| {
        ApiError::Unavailable(format!(
            "timed out opening sub-agent link from thread {parent_thread_id}"
        ))
    })?
    .map_err(harness_api_error)?
    .ok_or_else(|| {
        ApiError::Conflict(format!(
            "item {item_id} is not an openable sub-agent link from thread {parent_thread_id}"
        ))
    })?;
    let thread = state
        .store
        .load_thread(project_id, thread_id)
        .await?
        .ok_or(ApiError::NotFound)?;
    Ok(Json(OpenSubagentLinkResponse {
        thread_id,
        title: thread.title,
    }))
}

async fn start_thread_with_message(
    State(state): State<AppState>,
    AxumPath(project_id): AxumPath<ProjectId>,
    Json(req): Json<StartThreadRequest>,
) -> Result<Json<StartThreadResponse>, ApiError> {
    let text = req.text.trim().to_string();
    if text.is_empty() && req.attachments.is_empty() {
        return Err(ApiError::BadRequest(
            "creating a new thread requires a message or attachment".into(),
        ));
    }
    validate_user_attachments(&req.attachments)?;

    let app_config = state.store.load_config().await?;
    let project_config = state
        .store
        .load_project(project_id)
        .await?
        .ok_or(ApiError::NotFound)?;
    // A thread runs on the declaration the draft chose, else on the project's default. A named
    // declaration must exist; the project's own name is not checked here, so a project whose
    // declaration was removed keeps failing where it always has, naming the config key.
    let harness_name = match req.harness.as_deref() {
        Some(harness) => {
            let catalog = state.registry.harness_catalog();
            if catalog.get(harness).is_none() {
                let declared = catalog.names().collect::<Vec<_>>().join(", ");
                debug!(
                    %project_id,
                    harness,
                    declared = %declared,
                    action = "start_thread",
                    "rejecting thread creation on an undeclared harness"
                );
                return Err(ApiError::BadRequest(format!(
                    "unknown harness {harness:?}; declared: {declared}"
                )));
            }
            harness.to_string()
        }
        None => project_config.harness.clone(),
    };
    let catalog = project_model_catalog(&state, &project_config, &app_config, &harness_name).await;
    let (model_ref, model_descriptor) =
        resolve_initial_thread_model(&app_config, &catalog, req.model_ref);
    let project_ws_root = project_config
        .workspace_root
        .as_deref()
        .unwrap_or(&project_config.dir);
    let thread_id = ThreadId::new();
    info!(
        %project_id,
        %thread_id,
        harness = %harness_name,
        provider = %model_ref.provider,
        model = %model_ref.model,
        mode = ?req.mode,
        permission_preset = ?req.permission_preset,
        git_strategy = ?req.git_strategy,
        "starting new thread from initial user message"
    );

    // The worktree has to exist before the harness opens the thread, because it *is* the cwd the
    // harness is opened against. A failure here fails the whole request rather than falling back to
    // the project's checkout: a thread that silently runs unisolated still looks isolated in the UI,
    // which is the one outcome worse than an error the user can act on.
    let worktree = match req.git_strategy {
        GitStrategy::Shared => None,
        GitStrategy::Worktree => {
            let path = crate::worktree::worktree_path(
                state.store.data_dir(),
                &project_id.to_string(),
                thread_id,
            );
            let branch = crate::worktree::branch_name(thread_id);
            match crate::worktree::create(Path::new(project_ws_root), &path, &branch).await {
                Ok(worktree) => {
                    info!(%project_id, %thread_id, branch, path = %path.display(), "created thread worktree");
                    Some(worktree)
                }
                Err(error) => {
                    warn!(%project_id, %thread_id, branch, %error, "could not create thread worktree");
                    return Err(match error {
                        crate::worktree::WorktreeError::Unavailable(message) => {
                            ApiError::Unavailable(message)
                        }
                        other => ApiError::BadRequest(other.to_string()),
                    });
                }
            }
        }
    };
    let ws_root = worktree
        .as_ref()
        .map(|w| w.workspace_root())
        .unwrap_or(project_ws_root);

    let binding = match state
        .registry
        .open_thread(
            &project_config,
            &harness_name,
            ws_root,
            thread_id,
            None,
            model_ref.clone(),
        )
        .await
    {
        Ok(binding) => binding,
        Err(error) => {
            remove_worktree_after_start_failure(worktree.as_ref(), thread_id, "open_thread").await;
            return Err(harness_api_error(error));
        }
    };
    let turn_steering = binding.turn_steering();
    let handle = binding.handle().clone();
    if handle.thread != thread_id {
        cleanup_new_thread_after_start_failure(
            &state,
            &project_config,
            &harness_name,
            handle.thread,
            handle.harness_thread_id.clone(),
            false,
            "open_thread_mismatch",
        )
        .await;
        remove_worktree_after_start_failure(worktree.as_ref(), thread_id, "open_thread_mismatch")
            .await;
        let detail = format!(
            "harness opened wrong thread: expected {thread_id}, got {}",
            handle.thread
        );
        warn!(%project_id, %thread_id, detail, "new thread open returned mismatched thread id");
        return Err(ApiError::Internal(detail));
    }

    let now = Utc::now();
    let title = if text.is_empty() {
        thread_title_from_attachments(&req.attachments)
    } else {
        thread_title_from_first_prompt(&text)
    };
    let thread_file = ThreadFile {
        revision: 0,
        version: giskard_persist::store::THREAD_METADATA_VERSION,
        id: thread_id,
        project_id,
        title: title.clone(),
        harness_thread_id: handle.harness_thread_id.clone(),
        harness: harness_name.clone(),
        parent_thread_id: None,
        spawned_by_turn_id: None,
        kind: ThreadKind::Primary,
        mode: TurnMode::Known(req.mode),
        current_model: TurnModel::Known(model_ref.clone()),
        context_window: model_descriptor.context_window,
        model_context_windows: std::collections::HashMap::new(),
        permission_preset: req.permission_preset,
        model_efforts: std::collections::HashMap::new(),
        tokens: giskard_core::token::TokenLedger::default(),
        created_at: now,
        updated_at: now,
        archived: false,
        git_workspace: worktree.clone().map(ThreadGitWorkspace::Worktree),
    };

    let thread_file = match state.thread_metadata.create(project_id, thread_file).await {
        Ok(thread_file) => thread_file,
        Err(error) => {
            cleanup_new_thread_after_start_failure(
                &state,
                &project_config,
                &harness_name,
                thread_id,
                handle.harness_thread_id.clone(),
                false,
                "save_thread",
            )
            .await;
            remove_worktree_after_start_failure(worktree.as_ref(), thread_id, "save_thread").await;
            return Err(ApiError::Internal(error.to_string()));
        }
    };

    let overrides = TurnOverrides {
        model: Some(model_ref.clone()),
        mode: req.mode,
        permission_preset: req.permission_preset,
    };
    // The first prompt's id (spec IN2); the response below is its reply.
    let input_id = InputId::new();
    let turn_id = match state
        .registry
        .start_turn(
            thread_id,
            UserInput::text_with_attachments(text, req.attachments).with_input_id(input_id),
            overrides,
            model_ref.clone(),
        )
        .await
    {
        Ok(turn_id) => turn_id,
        Err(error) => {
            cleanup_new_thread_after_start_failure(
                &state,
                &project_config,
                &harness_name,
                thread_id,
                handle.harness_thread_id.clone(),
                true,
                "start_turn",
            )
            .await;
            remove_worktree_after_start_failure(worktree.as_ref(), thread_id, "start_turn").await;
            return Err(harness_api_error(error));
        }
    };

    let warning = handle.warning.as_ref().map(|warning| {
        warning_info(
            warning.code.clone(),
            warning.message.clone(),
            warning.detail.clone(),
            thread_id,
            "start_thread",
        )
    });

    state
        .thread_metadata
        .publish_created(project_id, &thread_file)
        .await;

    Ok(Json(StartThreadResponse {
        thread_id,
        title,
        harness_thread_id: handle.harness_thread_id,
        harness: harness_name,
        turn_id,
        input_id,
        turn_steering,
        warning,
    }))
}

fn resolve_initial_thread_model(
    config: &giskard_persist::Config,
    catalog: &[ModelDescriptor],
    model: ModelRef,
) -> (ModelRef, ModelDescriptor) {
    let mut model = crate::models::normalize_model_ref(config, catalog, &model);
    let descriptor = crate::models::resolve_catalog_descriptor(catalog, config, &model);
    if !descriptor.supports_reasoning_effort {
        model.reasoning_effort = None;
    }
    (model, descriptor)
}

fn thread_title_from_first_prompt(prompt: &str) -> String {
    let mut candidate = meaningful_prompt_lines(prompt)
        .into_iter()
        .next()
        .unwrap_or_else(|| collapse_whitespace(prompt));
    candidate = collapse_whitespace(&candidate);
    candidate = replace_ticket_urls(&candidate);
    candidate = strip_broad_prompt_boilerplate(&candidate).to_string();
    candidate = trim_at_title_boundary(&candidate);
    candidate = limit_title_words(&candidate, GENERATED_THREAD_TITLE_WORDS);
    candidate = candidate
        .trim_end_matches(|ch: char| ch.is_ascii_whitespace() || ".,;:!?-/".contains(ch))
        .to_string();
    candidate = truncate_title(&candidate, GENERATED_THREAD_TITLE_CHARS);
    if candidate.is_empty() {
        "New thread".into()
    } else {
        candidate
    }
}

fn thread_title_from_attachments(attachments: &[UserAttachment]) -> String {
    let Some(first) = attachments.first() else {
        return "New thread".into();
    };
    let name = collapse_whitespace(&first.name);
    let title = if attachments.len() == 1 {
        format!("Attached {name}")
    } else {
        format!("Attached {name} and {} more", attachments.len() - 1)
    };
    truncate_title(&title, GENERATED_THREAD_TITLE_CHARS)
}

pub(crate) fn validate_user_attachments(attachments: &[UserAttachment]) -> Result<(), ApiError> {
    if attachments.len() > MAX_ATTACHMENTS_PER_MESSAGE {
        return Err(ApiError::BadRequest(format!(
            "at most {MAX_ATTACHMENTS_PER_MESSAGE} attachments are allowed"
        )));
    }
    let mut total_bytes = 0_usize;
    for attachment in attachments {
        total_bytes = checked_attachment_total(total_bytes, validate_user_attachment(attachment)?)?;
    }
    Ok(())
}

fn checked_attachment_total(current: usize, added: usize) -> Result<usize, ApiError> {
    let total = current
        .checked_add(added)
        .ok_or_else(|| ApiError::BadRequest("attachment sizes overflowed".into()))?;
    if total > MAX_TOTAL_ATTACHMENT_BYTES {
        return Err(ApiError::BadRequest(format!(
            "attachments exceed the {MAX_TOTAL_ATTACHMENT_BYTES} byte total limit"
        )));
    }
    Ok(total)
}

fn validate_user_attachment(attachment: &UserAttachment) -> Result<usize, ApiError> {
    let name = attachment.name.trim();
    if name.is_empty() {
        return Err(ApiError::BadRequest("attachment name is required".into()));
    }
    if name.len() > MAX_ATTACHMENT_NAME_BYTES {
        return Err(ApiError::BadRequest(format!(
            "attachment name exceeds the {MAX_ATTACHMENT_NAME_BYTES} byte limit"
        )));
    }
    if name.chars().any(char::is_control) {
        return Err(ApiError::BadRequest(
            "attachment name contains control characters".into(),
        ));
    }
    let mime_type = attachment.mime_type.trim().to_ascii_lowercase();
    if mime_type.is_empty() {
        return Err(ApiError::BadRequest(
            "attachment MIME type is required".into(),
        ));
    }
    if mime_type.len() > MAX_ATTACHMENT_MIME_BYTES || !is_valid_mime_type(&mime_type) {
        return Err(ApiError::BadRequest(format!(
            "attachment {} has an invalid MIME type",
            attachment.name
        )));
    }
    if attachment.data_base64.is_empty() {
        return Err(ApiError::BadRequest("attachment data is required".into()));
    }
    let decoded = BASE64_STANDARD
        .decode(&attachment.data_base64)
        .map_err(|err| {
            ApiError::BadRequest(format!(
                "attachment {} is not valid base64: {err}",
                attachment.name
            ))
        })?;
    if decoded.is_empty() {
        return Err(ApiError::BadRequest(format!(
            "attachment {} is empty",
            attachment.name
        )));
    }
    if decoded.len() > MAX_ATTACHMENT_BYTES {
        return Err(ApiError::BadRequest(format!(
            "attachment {} exceeds the {} byte limit",
            attachment.name, MAX_ATTACHMENT_BYTES
        )));
    }
    if attachment.size != decoded.len() as u64 {
        return Err(ApiError::BadRequest(format!(
            "attachment {} size does not match its decoded data",
            attachment.name
        )));
    }
    if attachment.kind == AttachmentKind::Image {
        let detected_mime = detect_supported_image_mime(&decoded).ok_or_else(|| {
            ApiError::BadRequest(format!(
                "attachment {} does not contain a supported image",
                attachment.name
            ))
        })?;
        if mime_type != detected_mime {
            return Err(ApiError::BadRequest(format!(
                "attachment {} MIME type does not match its image data",
                attachment.name
            )));
        }
    }
    Ok(decoded.len())
}

fn is_valid_mime_type(mime_type: &str) -> bool {
    fn is_token(value: &str) -> bool {
        !value.is_empty()
            && value.bytes().all(|byte| {
                byte.is_ascii_alphanumeric()
                    || matches!(
                        byte,
                        b'!' | b'#' | b'$' | b'&' | b'^' | b'_' | b'.' | b'+' | b'-'
                    )
            })
    }

    let mut parts = mime_type.split('/');
    matches!(
        (parts.next(), parts.next(), parts.next()),
        (Some(type_name), Some(subtype), None) if is_token(type_name) && is_token(subtype)
    )
}

fn detect_supported_image_mime(bytes: &[u8]) -> Option<&'static str> {
    if bytes.starts_with(&[0x89, b'P', b'N', b'G', 0x0d, 0x0a, 0x1a, 0x0a]) {
        return Some("image/png");
    }
    if bytes.starts_with(&[0xff, 0xd8, 0xff]) {
        return Some("image/jpeg");
    }
    if bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a") {
        return Some("image/gif");
    }
    if bytes.len() >= 12 && bytes.starts_with(b"RIFF") && &bytes[8..12] == b"WEBP" {
        return Some("image/webp");
    }
    None
}

fn ticket_key(text: &str) -> Option<String> {
    text.split(|ch: char| ch.is_ascii_whitespace() || matches!(ch, '/' | '?' | '#' | '&'))
        .find(|part| {
            let Some((prefix, number)) = part.split_once('-') else {
                return false;
            };
            prefix.len() >= 2
                && prefix.chars().all(|ch| ch.is_ascii_uppercase())
                && number.chars().all(|ch| ch.is_ascii_digit())
        })
        .map(|ticket| ticket.trim_matches(|ch: char| !ch.is_ascii_alphanumeric() && ch != '-'))
        .filter(|ticket| !ticket.is_empty())
        .map(str::to_string)
}

fn replace_ticket_urls(text: &str) -> String {
    text.split_whitespace()
        .map(|word| {
            if word.starts_with("http://") || word.starts_with("https://") {
                ticket_key(word).unwrap_or_else(|| word.to_string())
            } else {
                word.to_string()
            }
        })
        .collect::<Vec<_>>()
        .join(" ")
}

fn strip_broad_prompt_boilerplate(text: &str) -> &str {
    let lower = text.to_ascii_lowercase();
    for prefix in [
        "i want to ",
        "i need to ",
        "we need to ",
        "can you ",
        "could you ",
        "please ",
    ] {
        if lower.starts_with(prefix) {
            return text[prefix.len()..].trim_start();
        }
    }
    text
}

fn trim_at_title_boundary(text: &str) -> String {
    let mut end = text.len();
    for delimiter in [": ", "; ", "? ", "! ", ", "] {
        if let Some(idx) = text.find(delimiter) {
            end = end.min(idx);
        }
    }
    if let Some(idx) = first_sentence_period_boundary(text) {
        end = end.min(idx);
    }
    text[..end].trim().to_string()
}

fn first_sentence_period_boundary(text: &str) -> Option<usize> {
    let mut previous = None;
    for (idx, ch) in text.char_indices() {
        if ch == '.' && !previous.is_some_and(|previous: char| previous.is_ascii_digit()) {
            let after_period = &text[idx + ch.len_utf8()..];
            if after_period.starts_with(char::is_whitespace) {
                return Some(idx);
            }
        }
        previous = Some(ch);
    }
    None
}

fn limit_title_words(text: &str, max_words: usize) -> String {
    let words = text.split_whitespace().take(max_words).collect::<Vec<_>>();
    let mut title = words.join(" ");
    while let Some(last) = title.split_whitespace().last() {
        let trimmed = last.trim_matches(|ch: char| !ch.is_ascii_alphanumeric());
        if !matches!(
            trimmed.to_ascii_lowercase().as_str(),
            "a" | "an" | "the" | "and" | "or" | "of" | "for" | "to" | "in" | "on" | "with"
        ) {
            break;
        }
        let new_len = title.len().saturating_sub(last.len());
        title.truncate(new_len);
        title = title.trim_end().to_string();
    }
    title
}

fn meaningful_prompt_lines(text: &str) -> Vec<String> {
    let mut lines = Vec::new();
    let mut in_fence = false;
    for raw in text.replace("\r\n", "\n").replace('\r', "\n").lines() {
        let stripped = raw.trim();
        if stripped.starts_with("```") || stripped.starts_with("~~~") {
            in_fence = !in_fence;
            continue;
        }
        if in_fence {
            continue;
        }

        let line = strip_markdown_prefix(stripped);
        if line.is_empty() || is_generic_heading(&line) {
            continue;
        }
        lines.push(line);
    }
    lines
}

fn strip_markdown_prefix(line: &str) -> String {
    let mut line = line.trim();

    let hashes = line.chars().take_while(|ch| *ch == '#').count();
    if (1..=6).contains(&hashes) {
        let rest = &line[hashes..];
        if rest.starts_with(char::is_whitespace) {
            line = rest.trim_start();
        }
    }

    if let Some(rest) = line.strip_prefix('>') {
        line = rest.trim_start();
    }

    if let Some(first) = line.chars().next()
        && matches!(first, '-' | '*' | '+')
    {
        let rest = &line[first.len_utf8()..];
        if rest.starts_with(char::is_whitespace) {
            line = rest.trim_start();
            if let Some(rest) = strip_checkbox_prefix(line) {
                line = rest;
            }
        }
    }

    line = strip_numbered_prefix(line).unwrap_or(line);
    line.trim().to_string()
}

fn strip_checkbox_prefix(line: &str) -> Option<&str> {
    let rest = line.strip_prefix('[')?;
    let mut chars = rest.chars();
    let mark = chars.next()?;
    if !matches!(mark, ' ' | 'x' | 'X') {
        return None;
    }
    let after_mark = chars.as_str();
    let after_bracket = after_mark.strip_prefix(']')?;
    if !after_bracket.starts_with(char::is_whitespace) {
        return None;
    }
    Some(after_bracket.trim_start())
}

fn strip_numbered_prefix(line: &str) -> Option<&str> {
    let mut digits_end = 0;
    for (idx, ch) in line.char_indices() {
        if ch.is_ascii_digit() {
            digits_end = idx + ch.len_utf8();
            continue;
        }
        break;
    }
    if digits_end == 0 {
        return None;
    }
    let rest = &line[digits_end..];
    let delimiter = rest.chars().next()?;
    if !matches!(delimiter, '.' | ')') {
        return None;
    }
    let after_delimiter = &rest[delimiter.len_utf8()..];
    if !after_delimiter.starts_with(char::is_whitespace) {
        return None;
    }
    Some(after_delimiter.trim_start())
}

fn is_generic_heading(line: &str) -> bool {
    matches!(
        line.trim_end_matches(':')
            .trim()
            .to_ascii_lowercase()
            .as_str(),
        "ask" | "prompt" | "question" | "request" | "task" | "todo"
    )
}

fn collapse_whitespace(value: &str) -> String {
    value.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn truncate_title(text: &str, max_chars: usize) -> String {
    if text.chars().count() <= max_chars {
        return text.to_string();
    }

    let mut end = text.len();
    for (count, (idx, _)) in text.char_indices().enumerate() {
        if count == max_chars {
            end = idx;
            break;
        }
    }

    let clipped = text[..end].trim_end();
    let mut boundary = None;
    let mut boundary_chars = 0;
    for (count, (idx, ch)) in clipped.char_indices().enumerate() {
        if matches!(ch, ' ' | '-' | '/') {
            boundary = Some(idx);
            boundary_chars = count;
        }
    }
    let clipped = if boundary_chars >= max_chars / 2 {
        boundary
            .map(|idx| clipped[..idx].trim_end())
            .unwrap_or(clipped)
    } else {
        clipped
    };
    clipped
        .trim_end_matches(|ch: char| ch.is_ascii_whitespace() || " ,;:-".contains(ch))
        .to_string()
}

/// What removing a thread's worktree would destroy, in the two ways it can.
///
/// Committed work and working-tree work are lost differently: the branch holds commits, so deleting
/// it is what loses those; the worktree holds edits, so removing it is what loses those. A thread
/// can be at risk from either, both, or neither.
struct WorktreeDeletionImpact {
    branch: String,
    uncommitted_changes: usize,
    /// Commits on the thread's branch reachable from no other ref — what deleting it destroys.
    unreachable_commits: usize,
}

impl WorktreeDeletionImpact {
    fn destroys_work(&self) -> bool {
        self.uncommitted_changes > 0 || self.unreachable_commits > 0
    }

    /// A sentence the user can decide from, naming both kinds of loss when both apply.
    fn describe(&self) -> String {
        let mut parts = Vec::new();
        if self.uncommitted_changes > 0 {
            parts.push(format!(
                "{} uncommitted change{}",
                self.uncommitted_changes,
                if self.uncommitted_changes == 1 {
                    ""
                } else {
                    "s"
                }
            ));
        }
        if self.unreachable_commits > 0 {
            parts.push(format!(
                "{} commit{} on no other ref",
                self.unreachable_commits,
                if self.unreachable_commits == 1 {
                    ""
                } else {
                    "s"
                }
            ));
        }
        format!("{} in worktree {}", parts.join(" and "), self.branch)
    }
}

/// Fails rather than reporting an empty impact when Git cannot answer. "Nothing would be lost" is
/// the verdict that lets a deletion run unconfirmed, so it must never be what an error looks like.
async fn worktree_deletion_impact(
    worktree: &ThreadWorktree,
) -> Result<WorktreeDeletionImpact, crate::worktree::WorktreeError> {
    Ok(WorktreeDeletionImpact {
        branch: worktree.branch.clone(),
        uncommitted_changes: crate::worktree::uncommitted_changes(worktree).await?,
        unreachable_commits: crate::worktree::commits_reachable_from_nowhere_else(worktree).await?,
    })
}

/// Remove a deleted thread's worktree and the branch it started on.
///
/// Ordering is forced: Git refuses to delete a branch that is checked out in a worktree. Branches
/// the agent created during the thread are deliberately untouched — they live in the shared
/// repository and are the user's now.
///
/// Returns the failure rather than only logging it. The thread file is the only record of where this
/// checkout and branch are, so a caller that deleted it first and then discovered the cleanup had
/// failed would have stranded both with nothing left to find them by.
pub(crate) async fn remove_worktree_for_deleted_thread(
    worktree: &ThreadWorktree,
    thread_id: ThreadId,
    action: &str,
    force: bool,
) -> Result<(), crate::worktree::WorktreeError> {
    // `force` is the user's answer, not a constant. The impact probe ran earlier in the request, so
    // anything written to the checkout since — by an editor, a hook, a shell the user still has open
    // — is invisible to it; Git looks again here, and on an unforced deletion its refusal is the
    // last chance to ask. Attempted even when the directory is already gone, forced or not: removal
    // de-registers a vanished checkout (measured: exit 0), and until it is de-registered Git refuses
    // to delete the branch it holds.
    if let Err(error) = crate::worktree::remove(worktree, force).await {
        warn!(
            %thread_id,
            branch = %worktree.branch,
            path = %worktree.path,
            %action,
            %error,
            "could not remove the thread's worktree"
        );
        return Err(error);
    }
    // A worktree whose directory is gone stays *registered* with Git, and a registered worktree
    // holds its branch: without pruning, a checkout removed outside Giskard would leave a branch
    // that can never be deleted.
    match crate::worktree::delete_branch(worktree).await {
        // Reported so the reflog window is usable: the commit is recoverable for as long as Git
        // keeps it, and nothing else records where the branch pointed.
        Ok(sha) => info!(
            %thread_id,
            branch = %worktree.branch,
            was = sha.as_deref().unwrap_or("(unknown)"),
            %action,
            "deleted the thread's worktree and branch"
        ),
        Err(error) => {
            warn!(
                %thread_id,
                branch = %worktree.branch,
                %action,
                %error,
                "could not delete the thread's branch"
            );
            return Err(error);
        }
    }
    Ok(())
}

/// A workspace query for an endpoint whose URL names a project but whose subject may be a thread.
#[derive(Deserialize)]
struct WorkspaceQuery {
    /// The thread whose workspace to read. Omitted for the project's own workspace, which is what a
    /// draft has before any thread exists.
    thread_id: Option<ThreadId>,
}

/// Resolve the workspace an endpoint should read, given an optional thread.
///
/// An unknown thread is an error rather than a fallback: answering from the project's workspace
/// would hand back a different tree under the name of the one that was asked for, which is exactly
/// the confusion isolation exists to prevent. `load_thread` is scoped to the project, so a thread id
/// belonging to another project is unknown here too — otherwise this project's endpoints would read
/// files out of that project's workspace.
async fn workspace_for_query(
    state: &AppState,
    project: &ProjectConfig,
    query: &WorkspaceQuery,
) -> Result<PathBuf, ApiError> {
    Ok(workspace_and_owner_for_query(state, project, query)
        .await?
        .0)
}

/// [`workspace_for_query`], also naming the thread whose worktree it is, or `None` for the
/// project's checkout.
async fn workspace_and_owner_for_query(
    state: &AppState,
    project: &ProjectConfig,
    query: &WorkspaceQuery,
) -> Result<(PathBuf, Option<ThreadId>), ApiError> {
    let checkout = || (PathBuf::from(project_workspace_root(project)), None);
    let Some(thread_id) = query.thread_id else {
        return Ok(checkout());
    };
    let thread = state
        .store
        .load_thread(project.id, thread_id)
        .await?
        .ok_or(ApiError::NotFound)?;
    Ok(
        inherited_git_workspace_owner(&state.store, project.id, &thread)
            .await?
            .map(|(owner, workspace)| (PathBuf::from(workspace.workspace_root()), Some(owner)))
            .unwrap_or_else(checkout),
    )
}

/// Unwind the worktree created for a thread whose startup then failed.
///
/// The worktree is created before the harness is opened, so every later failure in that handler
/// leaves one behind: an empty checkout and a branch belonging to a thread that does not exist.
/// Forced, because there is nothing in it worth confirming — no turn ever ran.
async fn remove_worktree_after_start_failure(
    worktree: Option<&ThreadWorktree>,
    thread_id: ThreadId,
    failed_action: &str,
) {
    let Some(worktree) = worktree else {
        return;
    };
    match crate::worktree::remove(worktree, /*force*/ true).await {
        Ok(()) => debug!(
            %thread_id,
            branch = %worktree.branch,
            %failed_action,
            "removed thread worktree after failed new-thread startup"
        ),
        Err(error) => warn!(
            %thread_id,
            branch = %worktree.branch,
            path = %worktree.path,
            %failed_action,
            %error,
            "could not remove thread worktree after failed new-thread startup"
        ),
    }
    // The branch outlives `worktree remove`, and a thread that never started has nothing on it.
    if let Err(error) = crate::worktree::delete_branch(worktree).await {
        warn!(
            %thread_id,
            branch = %worktree.branch,
            %failed_action,
            %error,
            "could not delete thread branch after failed new-thread startup"
        );
    }
}

async fn cleanup_new_thread_after_start_failure(
    state: &AppState,
    project_config: &ProjectConfig,
    harness: &str,
    thread_id: ThreadId,
    harness_thread_id: String,
    remove_local_thread: bool,
    failed_action: &str,
) {
    match state
        .registry
        .delete_thread(
            project_config,
            thread_id,
            harness,
            harness_thread_id.clone(),
        )
        .await
    {
        Ok(()) => {
            debug!(
                project_id = %project_config.id,
                %thread_id,
                %harness_thread_id,
                %failed_action,
                "cleaned up native thread after failed new-thread startup"
            );
        }
        Err(error) => {
            warn!(
                project_id = %project_config.id,
                %thread_id,
                %harness_thread_id,
                %failed_action,
                error = %error,
                "failed to delete native thread after failed new-thread startup"
            );
            state.registry.retire_thread(thread_id).await;
        }
    }

    if remove_local_thread
        && let Err(error) = state
            .store
            .delete_thread(project_config.id, thread_id)
            .await
    {
        warn!(
            project_id = %project_config.id,
            %thread_id,
            %failed_action,
            error = %error,
            "failed to delete local thread after failed new-thread startup"
        );
    }
}

fn thread_summary(tf: &ThreadFile, workspace_root: String) -> ThreadSummary {
    ThreadSummary {
        id: tf.id,
        revision: tf.revision,
        title: tf.title.clone(),
        harness: tf.harness.clone(),
        workspace_root,
        parent_thread_id: tf.parent_thread_id,
        spawned_by_turn_id: tf.spawned_by_turn_id,
        kind: tf.kind,
        mode: tf.mode,
        archived: tf.archived,
        created_at: tf.created_at,
        updated_at: tf.updated_at,
        deletion: None,
        worktree_size: None,
    }
}

fn normalize_thread_title(raw: &str) -> Result<String, ApiError> {
    let title = raw.split_whitespace().collect::<Vec<_>>().join(" ");
    if title.is_empty() {
        return Err(ApiError::BadRequest("thread title cannot be empty".into()));
    }
    if title.chars().count() > MAX_THREAD_TITLE_CHARS {
        return Err(ApiError::BadRequest(format!(
            "thread title must be {MAX_THREAD_TITLE_CHARS} characters or fewer"
        )));
    }
    Ok(title)
}

async fn archive_thread(
    State(state): State<AppState>,
    AxumPath((project_id, thread_id)): AxumPath<(ProjectId, ThreadId)>,
    Json(req): Json<ArchiveThreadRequest>,
) -> Result<Json<ThreadSummary>, ApiError> {
    let project_config = state
        .store
        .load_project(project_id)
        .await?
        .ok_or(ApiError::NotFound)?;
    let thread_file = state
        .store
        .load_thread(project_id, thread_id)
        .await?
        .ok_or(ApiError::NotFound)?;
    state
        .registry
        .ensure_thread_writable(project_id, thread_id)
        .await
        .map_err(harness_api_error)?;
    // Durable ownership decides whether archive is a supported operation at all. Only writable
    // primary threads proceed to transient active-turn/running-task validation.
    reject_thread_mutation_if_live(&state, thread_id).await?;
    state
        .registry
        .set_thread_archived(
            &project_config,
            thread_id,
            &thread_file.harness,
            thread_file.harness_thread_id,
            req.archived,
        )
        .await
        .map_err(harness_api_error)?;
    let tf = state
        .thread_metadata
        .mutate_with_recency(project_id, thread_id, ThreadRecency::TouchIfChanged, |tf| {
            tf.archived = req.archived
        })
        .await?
        .into_current()
        .ok_or(ApiError::NotFound)?;

    let workspace_root = effective_workspace_root(&state.store, &project_config, &tf).await?;
    Ok(Json(thread_summary(&tf, workspace_root)))
}

async fn rename_thread(
    State(state): State<AppState>,
    AxumPath((project_id, thread_id)): AxumPath<(ProjectId, ThreadId)>,
    Json(req): Json<RenameThreadRequest>,
) -> Result<Json<ThreadSummary>, ApiError> {
    let project_config = state
        .store
        .load_project(project_id)
        .await?
        .ok_or(ApiError::NotFound)?;
    let thread_file = state
        .store
        .load_thread(project_id, thread_id)
        .await?
        .ok_or(ApiError::NotFound)?;
    state
        .registry
        .ensure_thread_writable(project_id, thread_id)
        .await
        .map_err(harness_api_error)?;
    reject_thread_mutation_if_deleting(&state, thread_id).await?;
    let title = normalize_thread_title(&req.title)?;
    if thread_file.title == title {
        let workspace_root =
            effective_workspace_root(&state.store, &project_config, &thread_file).await?;
        return Ok(Json(thread_summary(&thread_file, workspace_root)));
    }

    state
        .registry
        .set_thread_name(
            &project_config,
            thread_id,
            &thread_file.harness,
            thread_file.harness_thread_id,
            title.clone(),
        )
        .await
        .map_err(harness_api_error)?;
    let tf = state
        .thread_metadata
        .mutate_with_recency(project_id, thread_id, ThreadRecency::TouchIfChanged, |tf| {
            tf.title = title
        })
        .await?
        .into_current()
        .ok_or(ApiError::NotFound)?;

    let workspace_root = effective_workspace_root(&state.store, &project_config, &tf).await?;
    Ok(Json(thread_summary(&tf, workspace_root)))
}

/// `POST /api/projects/{id}/threads/{thread_id}/workspace-size/refresh` — re-measure the workspace
/// the thread works in: its own worktree, its owner's for a sub-agent, otherwise the project's
/// checkout. Resolved from the store as the thread list resolves `workspace_root`, so no path a
/// client names is ever walked.
async fn refresh_thread_workspace_size(
    State(state): State<AppState>,
    AxumPath((project_id, thread_id)): AxumPath<(ProjectId, ThreadId)>,
) -> Result<axum::http::StatusCode, ApiError> {
    state
        .store
        .load_project(project_id)
        .await?
        .ok_or(ApiError::NotFound)?;
    let thread = state
        .store
        .load_thread(project_id, thread_id)
        .await?
        .filter(|thread| thread.kind != ThreadKind::Orphan)
        .ok_or(ApiError::NotFound)?;
    let root = match inherited_git_workspace_owner(&state.store, project_id, &thread).await? {
        Some((owner, _)) => RootRef::Worktree(owner),
        None => RootRef::Checkout,
    };
    request_workspace_size_refresh(&state, project_id, root)
}

/// `POST /api/projects/{id}/workspace-size/refresh` — re-measure the project's main checkout.
async fn refresh_checkout_size(
    State(state): State<AppState>,
    AxumPath(project_id): AxumPath<ProjectId>,
) -> Result<axum::http::StatusCode, ApiError> {
    state
        .store
        .load_project(project_id)
        .await?
        .ok_or(ApiError::NotFound)?;
    request_workspace_size_refresh(&state, project_id, RootRef::Checkout)
}

fn request_workspace_size_refresh(
    state: &AppState,
    project_id: ProjectId,
    root: RootRef,
) -> Result<axum::http::StatusCode, ApiError> {
    match state.workspace_sizes.request_refresh(project_id, root) {
        Ok(()) => Ok(axum::http::StatusCode::ACCEPTED),
        // Not catalogued yet, such as a worktree created since the monitor's last tick.
        Err(RefreshError::UnknownRoot) => Err(ApiError::NotFound),
        Err(RefreshError::Stopped) => Err(ApiError::Unavailable(
            "Workspace sizes are not being measured: the monitor is not running.".into(),
        )),
    }
}

/// `GET /api/projects/{id}/threads/{thread_id}/deletion-impact` — what deleting this thread would
/// destroy, for the confirmation card to say before the user decides rather than after they try.
///
/// Covers the whole subtree, because deleting a thread cascades to its linked children and each may
/// have a worktree of its own.
async fn thread_deletion_impact(
    State(state): State<AppState>,
    AxumPath((project_id, thread_id)): AxumPath<(ProjectId, ThreadId)>,
) -> Result<Json<ThreadDeletionImpactResponse>, ApiError> {
    let graph = load_thread_graph(&state.store, project_id).await?;
    let deletion_order = descendant_deletion_order(&graph, thread_id);
    if deletion_order.is_empty() {
        return Err(ApiError::NotFound);
    }
    state
        .registry
        .ensure_thread_writable(project_id, thread_id)
        .await
        .map_err(harness_api_error)?;
    let mut worktrees = Vec::new();
    for candidate in &deletion_order {
        let Some(worktree) = graph
            .get(candidate)
            .and_then(|tf| tf.git_workspace.as_ref())
            .and_then(ThreadGitWorkspace::as_worktree)
        else {
            continue;
        };
        let impact = worktree_deletion_impact(worktree).await.map_err(|error| {
            warn!(
                %project_id,
                thread_id = %candidate,
                branch = %worktree.branch,
                %error,
                action = "thread_deletion_impact",
                "could not determine what deleting this thread would destroy"
            );
            ApiError::Unavailable(format!(
                "could not check what deleting this thread would destroy: {error}"
            ))
        })?;
        worktrees.push(WorktreeImpactResponse {
            thread_id: *candidate,
            branch: impact.branch.clone(),
            uncommitted_changes: impact.uncommitted_changes,
            unreachable_commits: impact.unreachable_commits,
            summary: impact.destroys_work().then(|| impact.describe()),
        });
    }
    Ok(Json(ThreadDeletionImpactResponse { worktrees }))
}

#[derive(Deserialize)]
struct DeleteThreadQuery {
    /// Delete even when a worktree holds work that exists nowhere else. The browser sets this only
    /// after showing what would be destroyed (`GET .../deletion-impact`).
    #[serde(default)]
    force: bool,
}

async fn delete_thread(
    State(state): State<AppState>,
    AxumPath((project_id, thread_id)): AxumPath<(ProjectId, ThreadId)>,
    Query(q): Query<DeleteThreadQuery>,
) -> Result<(axum::http::StatusCode, Json<DeleteThreadResponse>), ApiError> {
    // Fast path for the common refusal; the authoritative check is the reservation below, taken
    // under the lifecycle lock the running cascade holds.
    if state.thread_deletions.project_has_running(project_id) {
        return Err(deletion_running_conflict());
    }
    let lifecycle_guard = state
        .registry
        .lock_project_lifecycle_with_timeout(project_id, PROJECT_LIFECYCLE_LOCK_TIMEOUT)
        .await
        .map_err(harness_api_error)?;
    state
        .registry
        .ensure_thread_writable(project_id, thread_id)
        .await
        .map_err(harness_api_error)?;
    let initial_graph = load_thread_graph(&state.store, project_id).await?;
    let initial_deletion_order = descendant_deletion_order(&initial_graph, thread_id);
    if initial_deletion_order.is_empty() {
        return Err(ApiError::NotFound);
    }
    for candidate in &initial_deletion_order {
        reject_thread_mutation_if_live(&state, *candidate).await?;
    }
    // Refusals must happen before retirement: a failed worktree preflight deletes nothing, so it
    // must not unload the event owners for the subtree either.
    if !q.force {
        for candidate in &initial_deletion_order {
            let Some(worktree) = initial_graph
                .get(candidate)
                .and_then(|tf| tf.git_workspace.as_ref())
                .and_then(ThreadGitWorkspace::as_worktree)
            else {
                continue;
            };
            let impact = worktree_deletion_impact(worktree).await.map_err(|error| {
                warn!(
                    %project_id,
                    thread_id = %candidate,
                    branch = %worktree.branch,
                    %error,
                    action = "delete_thread",
                    "refusing to delete a thread whose worktree Git cannot report on"
                );
                ApiError::Conflict(format!(
                    "could not check whether deleting worktree {} would destroy work: {error}",
                    worktree.branch
                ))
            })?;
            if impact.destroys_work() {
                return Err(ApiError::Conflict(format!(
                    "deleting this thread would destroy {}",
                    impact.describe()
                )));
            }
        }
    }
    // Fence the subtree before retiring it: from here until the cascade stops, nothing may open
    // or change a thread in it, or a retired thread could be re-opened under a new owner just
    // before its files go.
    // The reservation is a guard: every early return below, `?` included, releases the fence.
    let Ok(reservation) =
        state
            .thread_deletions
            .reserve(project_id, thread_id, &initial_deletion_order)
    else {
        return Err(deletion_running_conflict());
    };
    state.registry.retire_threads(&initial_deletion_order).await;
    let mut graph = load_thread_graph(&state.store, project_id).await?;
    let deletion_order = descendant_deletion_order(&graph, thread_id);
    if deletion_order.is_empty() {
        return Err(ApiError::NotFound);
    }
    // Preflight the complete subtree before deleting any native or local record. A busy descendant
    // must reject the entire request instead of leaving a partially deleted ownership tree. The
    // fence is ours, so only liveness can still refuse here.
    for candidate in &deletion_order {
        reject_thread_mutation_if_live_ignoring_fence(&state, *candidate).await?;
    }
    let project_config = state
        .store
        .load_project(project_id)
        .await?
        .ok_or(ApiError::NotFound)?;
    let files = deletion_order
        .iter()
        .filter_map(|id| graph.remove(id))
        .collect::<Vec<_>>();
    // From here the request cannot fail: the cascade runs in the background, holding the
    // lifecycle guard, and reports over the WebSocket. See `thread_deletion` for why.
    let progress = state
        .thread_deletions
        .start(
            reservation,
            crate::thread_deletion::DeletionPlan {
                project: project_config,
                root: thread_id,
                files,
                force: q.force,
                lifecycle_guard,
            },
            state.store.clone(),
            state.hub.clone(),
            state.registry.clone(),
        )
        .await;
    Ok((
        axum::http::StatusCode::ACCEPTED,
        Json(DeleteThreadResponse {
            thread_id,
            total: progress.total,
        }),
    ))
}

fn deletion_running_conflict() -> ApiError {
    ApiError::Conflict(
        "a thread deletion is still running in this project; wait for it or cancel it first".into(),
    )
}

/// Where a deletion rooted at this thread stands: running, or the last one that failed or was
/// cancelled. `404` once it finished (the thread is gone) or when none was ever started.
async fn thread_deletion_progress(
    State(state): State<AppState>,
    AxumPath((project_id, thread_id)): AxumPath<(ProjectId, ThreadId)>,
) -> Result<Json<ThreadDeletionProgress>, ApiError> {
    match state.thread_deletions.progress(thread_id) {
        Some(progress) if progress.project_id == project_id => Ok(Json(progress)),
        _ => Err(ApiError::NotFound),
    }
}

/// Stop a running deletion at its next safe point. A record that already stopped is left as it
/// is (`409`): cancelling it would only hide why it stopped, and dismissing is its own route.
async fn cancel_thread_deletion(
    State(state): State<AppState>,
    AxumPath((project_id, thread_id)): AxumPath<(ProjectId, ThreadId)>,
) -> Result<axum::http::StatusCode, ApiError> {
    match state.thread_deletions.progress(thread_id) {
        Some(progress) if progress.project_id == project_id => {}
        _ => return Err(ApiError::NotFound),
    }
    use crate::thread_deletion::CancelOutcome;
    match state.thread_deletions.cancel(thread_id) {
        CancelOutcome::Requested => Ok(axum::http::StatusCode::NO_CONTENT),
        CancelOutcome::NotRunning => Err(ApiError::Conflict(
            "this deletion has already stopped; dismiss its record instead".into(),
        )),
        CancelOutcome::NotFound => Err(ApiError::NotFound),
    }
}

/// Forget the record of a failed or cancelled deletion, so the thread reads as ordinary again.
async fn dismiss_thread_deletion(
    State(state): State<AppState>,
    AxumPath((project_id, thread_id)): AxumPath<(ProjectId, ThreadId)>,
) -> Result<axum::http::StatusCode, ApiError> {
    match state.thread_deletions.progress(thread_id) {
        Some(progress) if progress.project_id == project_id => {}
        _ => return Err(ApiError::NotFound),
    }
    use crate::thread_deletion::DismissOutcome;
    match state.thread_deletions.dismiss(thread_id) {
        DismissOutcome::Dismissed => Ok(axum::http::StatusCode::NO_CONTENT),
        DismissOutcome::StillRunning => Err(ApiError::Conflict(
            "this deletion is still running; cancel it first".into(),
        )),
        DismissOutcome::NotFound => Err(ApiError::NotFound),
    }
}

#[derive(Deserialize)]
struct BrowseQuery {
    path: String,
}

/// `GET /api/browse/roots` — the folders a client can browse, each once, in the order configured.
/// Where to start, and whether there is anywhere to go up to, is the client's to work out.
async fn browse_roots(
    State(state): State<AppState>,
) -> Result<Json<BrowseRootsResponse>, ApiError> {
    let mut roots = Vec::new();
    for root in state.store.load_config().await?.browse.roots {
        if let Ok(root) = Path::new(&root).canonicalize()
            && root.is_dir()
        {
            let root = root.to_string_lossy().into_owned();
            if !roots.contains(&root) {
                roots.push(root);
            }
        }
    }
    Ok(Json(BrowseRootsResponse { roots }))
}

async fn browse(
    State(state): State<AppState>,
    Query(q): Query<BrowseQuery>,
) -> Result<Json<BrowseResponse>, ApiError> {
    let config = state.store.load_config().await?;
    let canonical = PathBuf::from(&q.path)
        .canonicalize()
        .map_err(|e| ApiError::BadRequest(format!("cannot canonicalize path: {e}")))?;

    if !within_browse_roots(&canonical, &config.browse.roots) {
        return Err(ApiError::Forbidden("path outside allowed roots".into()));
    }

    let mut entries = Vec::new();
    let mut reader = match tokio::fs::read_dir(&canonical).await {
        Ok(r) => r,
        Err(e) => return Err(ApiError::BadRequest(format!("cannot read directory: {e}"))),
    };

    while let Ok(Some(entry)) = reader.next_entry().await {
        let name = entry.file_name().to_string_lossy().to_string();
        let metadata = match entry.metadata().await {
            Ok(m) => m,
            Err(_) => continue,
        };
        let mtime = metadata
            .modified()
            .ok()
            .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
            .map(|d| {
                chrono::DateTime::<Utc>::from_timestamp(d.as_secs() as i64, 0).unwrap_or_default()
            })
            .unwrap_or_default();
        entries.push(DirEntry {
            name,
            is_dir: metadata.is_dir(),
            size: metadata.len(),
            mtime,
        });
    }

    sort_browse_entries(&mut entries);

    Ok(Json(BrowseResponse {
        path: canonical.to_string_lossy().to_string(),
        entries,
    }))
}

fn sort_browse_entries(entries: &mut [DirEntry]) {
    entries.sort_by(|a, b| {
        b.is_dir
            .cmp(&a.is_dir)
            .then_with(|| a.name.to_lowercase().cmp(&b.name.to_lowercase()))
            .then_with(|| a.name.cmp(&b.name))
    });
}

/// Enforce `browse.roots` on a project directory supplied via the API: it must exist and
/// canonicalize (symlinks resolved) to a path inside one of them.
fn ensure_dir_within_browse_roots(dir: &str, roots: &[String]) -> Result<(), ApiError> {
    let canonical = PathBuf::from(dir)
        .canonicalize()
        .map_err(|e| ApiError::BadRequest(format!("cannot canonicalize project dir: {e}")))?;
    if !within_browse_roots(&canonical, roots) {
        return Err(ApiError::Forbidden(
            "project directory outside allowed roots".into(),
        ));
    }
    Ok(())
}

/// Create a single directory under `parent` for the filesystem picker's "New folder" action. The
/// name must be one path segment (no separators, not `.`/`..`), and `parent` must resolve inside
/// the configured browse roots — the same confinement the `browse` listing enforces.
async fn browse_mkdir(
    State(state): State<AppState>,
    Json(req): Json<MkdirRequest>,
) -> Result<Json<MkdirResponse>, ApiError> {
    let name = req.name.trim();
    if name.is_empty() || name == "." || name == ".." || name.contains('/') || name.contains('\\') {
        return Err(ApiError::BadRequest("invalid directory name".into()));
    }

    let config = state.store.load_config().await?;
    let parent = PathBuf::from(&req.parent)
        .canonicalize()
        .map_err(|e| ApiError::BadRequest(format!("cannot canonicalize parent: {e}")))?;
    if !within_browse_roots(&parent, &config.browse.roots) {
        return Err(ApiError::Forbidden("path outside allowed roots".into()));
    }

    let target = parent.join(name);
    tokio::fs::create_dir(&target)
        .await
        .map_err(|e| ApiError::BadRequest(format!("cannot create directory: {e}")))?;
    let canonical = target.canonicalize().unwrap_or(target);
    Ok(Json(MkdirResponse {
        path: canonical.to_string_lossy().to_string(),
    }))
}

/// Query parameters for the highlight endpoint.
#[derive(Deserialize)]
struct HighlightQuery {
    /// The file, absolute or relative to the thread's workspace (see [`FileScope`]).
    path: String,
    /// 1-based start line (inclusive) for pagination.
    start: Option<usize>,
    /// 1-based end line (inclusive) for pagination.
    end: Option<usize>,
}

/// The workspace a thread's relative paths resolve against — for the file endpoints, through
/// [`thread_file_scope`], and for where a plan is saved.
///
/// Resolved per thread rather than per project because that is what these endpoints promise: the
/// caller asks about a file *as this thread sees it*, and with isolation that is no longer the same
/// answer for every thread — a thread started in its own worktree holds a *different file under the
/// same path*. `load_thread` is scoped to the project, so an unknown thread, or one belonging to
/// another project, is a `404` rather than an answer from a workspace nobody asked about.
pub(crate) async fn thread_workspace(
    state: &AppState,
    project_id: ProjectId,
    thread_id: ThreadId,
) -> Result<PathBuf, ApiError> {
    let project = state
        .store
        .load_project(project_id)
        .await?
        .ok_or(ApiError::NotFound)?;
    let thread = state
        .store
        .load_thread(project_id, thread_id)
        .await?
        .ok_or(ApiError::NotFound)?;
    Ok(PathBuf::from(
        effective_workspace_root(&state.store, &project, &thread).await?,
    ))
}

/// What a thread's file requests may open: `highlight`, `raw` and `image` read it, and `linkify`,
/// `command-output-links` and `render` link only to it.
async fn thread_file_scope(
    state: &AppState,
    project_id: ProjectId,
    thread_id: ThreadId,
) -> Result<FileScope, ApiError> {
    let workspace = thread_workspace(state, project_id, thread_id).await?;
    let config = state.store.load_config().await?;
    Ok(FileScope::new(&workspace, config.browse.roots))
}

/// The file a thread's read request names. One refusal covers a missing file, one out of reach and
/// one that is not a regular file, so the answer does not tell what exists outside `browse.roots`.
async fn readable_file(
    state: &AppState,
    project_id: ProjectId,
    thread_id: ThreadId,
    requested: &str,
) -> Result<PathBuf, ApiError> {
    thread_file_scope(state, project_id, thread_id)
        .await?
        .resolve(requested)
        .ok_or_else(|| {
            ApiError::Forbidden("no such file, or not one this thread's views may open".into())
        })
}

/// `GET /api/projects/{id}/threads/{thread_id}/highlight` — syntax-highlighted file content (spec §11.2).
///
/// Returns highlighted HTML, detected language, binary flag, total line count,
/// and file size. The `start`/`end` query params enable line-range pagination
/// for large files. [`FileScope`] decides which files open.
async fn highlight_file(
    State(state): State<AppState>,
    AxumPath((project_id, thread_id)): AxumPath<(ProjectId, ThreadId)>,
    Query(q): Query<HighlightQuery>,
) -> Result<Json<HighlightResponse>, ApiError> {
    let resolved = readable_file(&state, project_id, thread_id, &q.path).await?;

    let result = state
        .highlighter
        .highlight_file(&resolved, q.start, q.end)
        .await
        .map_err(ApiError::BadRequest)?;

    Ok(Json(HighlightResponse {
        html: result.html,
        language: result.language,
        is_binary: result.is_binary,
        total_lines: result.total_lines,
        file_size: result.file_size,
    }))
}

/// Query parameters for the raw file download endpoint.
#[derive(Deserialize)]
struct RawQuery {
    /// The file, absolute or relative to the thread's workspace (see [`FileScope`]).
    path: String,
}

/// `GET /api/projects/{id}/threads/{thread_id}/raw` — download a raw file (spec §11.2).
///
/// Streams the file contents as `application/octet-stream` with a
/// `Content-Disposition: attachment` header. [`FileScope`] decides which files open.
async fn download_file(
    State(state): State<AppState>,
    AxumPath((project_id, thread_id)): AxumPath<(ProjectId, ThreadId)>,
    Query(q): Query<RawQuery>,
) -> Result<axum::response::Response, ApiError> {
    let resolved = readable_file(&state, project_id, thread_id, &q.path).await?;

    let (content_length, body) = stream_file(&resolved)
        .await
        .map_err(|e| ApiError::BadRequest(format!("cannot read file: {e}")))?;

    let filename = resolved
        .file_name()
        .map(|n| n.to_string_lossy().to_string())
        .unwrap_or_else(|| "file".into());

    Ok((
        [(axum::http::header::CONTENT_TYPE, "application/octet-stream")],
        [(
            axum::http::header::CONTENT_DISPOSITION,
            format!("attachment; filename=\"{filename}\""),
        )],
        content_length,
        body,
    )
        .into_response())
}

/// `GET /api/projects/{id}/threads/{thread_id}/image` — inline raster image preview.
///
/// This deliberately serves a narrower surface than `/raw`: only common raster formats are
/// returned with image MIME types for browser `<img>` rendering. SVG remains a normal file link.
async fn image_file(
    State(state): State<AppState>,
    AxumPath((project_id, thread_id)): AxumPath<(ProjectId, ThreadId)>,
    Query(q): Query<RawQuery>,
) -> Result<axum::response::Response, ApiError> {
    let resolved = readable_file(&state, project_id, thread_id, &q.path).await?;
    let content_type = raster_image_content_type(&resolved)
        .ok_or(ApiError::BadRequest("unsupported image type".into()))?;

    let (content_length, body) = stream_file(&resolved)
        .await
        .map_err(|e| ApiError::BadRequest(format!("cannot read image: {e}")))?;

    Ok((
        [(axum::http::header::CONTENT_TYPE, content_type)],
        content_length,
        body,
    )
        .into_response())
}

/// A file as a response body, with its `Content-Length` when that is not simply the body's.
///
/// A file of up to one chunk is read first and sent whole, so the length is what was read and not
/// what the file reports: `/sys` files report 4096 bytes and hold a few, `/proc` files report none.
/// A larger one is sent as it is read, never held in memory, up to the length it reported, as a log
/// may grow meanwhile; if it holds more than it reported already, it goes without a length.
async fn stream_file(
    path: &Path,
) -> std::io::Result<(
    Option<[(axum::http::HeaderName, axum::http::HeaderValue); 1]>,
    axum::body::Body,
)> {
    const CHUNK_BYTES: u64 = 64 * 1024;

    let mut file = tokio::fs::File::open(path).await?;
    let reported = file.metadata().await?.len();
    let mut head = Vec::new();
    let read = (&mut file).take(CHUNK_BYTES).read_to_end(&mut head).await? as u64;
    if read < CHUNK_BYTES {
        return Ok((None, head.into()));
    }

    let length = Some(reported).filter(|reported| *reported >= read);
    let rest = file.take(length.map_or(u64::MAX, |length| length - read));
    let rest = futures::stream::try_unfold(rest, |mut rest| async move {
        let mut chunk = Vec::with_capacity(CHUNK_BYTES as usize);
        let read = rest.read_buf(&mut chunk).await?;
        Ok::<_, std::io::Error>((read > 0).then_some((chunk, rest)))
    });
    let chunks = futures::stream::once(async { Ok(head) }).chain(rest);
    let content_length = length.map(|length| [(axum::http::header::CONTENT_LENGTH, length.into())]);
    Ok((content_length, axum::body::Body::from_stream(chunks)))
}

fn raster_image_content_type(path: &Path) -> Option<&'static str> {
    let ext = path.extension()?.to_string_lossy().to_ascii_lowercase();
    match ext.as_str() {
        "png" => Some("image/png"),
        "jpg" | "jpeg" => Some("image/jpeg"),
        "gif" => Some("image/gif"),
        "webp" => Some("image/webp"),
        "bmp" => Some("image/bmp"),
        "avif" => Some("image/avif"),
        _ => None,
    }
}

/// `POST /api/projects/{id}/threads/{thread_id}/linkify` — detect file paths in agent text (spec §11.2).
///
/// Scans the request body's `text` field for strings that look like file paths,
/// resolves them in the thread's [`FileScope`], and returns byte-offset spans for
/// each one it may open. The client uses these
/// spans to render clickable links in agent messages.
async fn linkify(
    State(state): State<AppState>,
    AxumPath((project_id, thread_id)): AxumPath<(ProjectId, ThreadId)>,
    Json(req): Json<LinkifyRequest>,
) -> Result<Json<LinkifyResponse>, ApiError> {
    let scope = thread_file_scope(&state, project_id, thread_id).await?;

    let spans = crate::linkify::linkify_text(&req.text, &scope);
    let links = spans
        .into_iter()
        .map(|s| LinkSpanResponse {
            start: s.start,
            end: s.end,
            path: s.path,
            line: s.line,
        })
        .collect();

    Ok(Json(LinkifyResponse { links }))
}

/// `POST /api/projects/{id}/threads/{thread_id}/render` — render agent Markdown to sanitized HTML (spec §11.2).
///
/// Agents emit GitHub-flavored Markdown; this returns safe HTML the client injects directly.
/// Detected file paths are wrapped in `.path-link` buttons (the same affordance `/linkify`
/// feeds), so rendering and linkification are a single pass. See [`crate::markdown`] for the
/// sanitization guarantees.
async fn render_markdown(
    State(state): State<AppState>,
    AxumPath((project_id, thread_id)): AxumPath<(ProjectId, ThreadId)>,
    Json(req): Json<RenderRequest>,
) -> Result<Json<RenderResponse>, ApiError> {
    let scope = thread_file_scope(&state, project_id, thread_id).await?;

    let html = crate::markdown::render_markdown(&req.text, &scope);
    Ok(Json(RenderResponse { html }))
}

async fn git_status(
    State(state): State<AppState>,
    AxumPath(project_id): AxumPath<ProjectId>,
    Query(q): Query<WorkspaceQuery>,
) -> Result<Json<GitStatusResponse>, ApiError> {
    let project = state
        .store
        .load_project(project_id)
        .await?
        .ok_or(ApiError::NotFound)?;
    let (workspace_root, worktree_thread_id) =
        workspace_and_owner_for_query(&state, &project, &q).await?;
    Ok(Json(GitStatusResponse {
        worktree_thread_id,
        ..git_status_for_workspace(&workspace_root).await
    }))
}

#[derive(Deserialize)]
struct GitDiffQuery {
    /// The thread whose workspace to diff, matching the status the row came from. A diff read from
    /// a different tree than the row that opened it would describe someone else's changes.
    thread_id: Option<ThreadId>,
    /// Omitted for the whole working tree; present to diff a single workspace-relative path.
    path: Option<String>,
    /// Which side to diff: `staged` (index against HEAD) or `unstaged` (worktree against index).
    /// Omitted for both concatenated, which is what the whole-working-tree review uses.
    ///
    /// A path staged and then modified again is genuinely two diffs, and the UI lists it once per
    /// side; without this the row would open a combined diff that does not match the row's own
    /// line counts.
    side: Option<String>,
    /// One commit's diff, rather than the working tree's. Combines with `path` to diff a single
    /// file inside that commit; `side` is meaningless here and is ignored.
    commit: Option<String>,
    /// `branch` for everything this branch added on top of its base — the whole `base...HEAD`
    /// range. The range is a keyword rather than a revision because the base is resolved on the
    /// server; accepting endpoints from the browser would hand git a string it did not choose.
    range: Option<String>,
}

/// Accept an abbreviated or full object name and nothing else.
///
/// Every other argument this module hands git is either a literal or a path through
/// `safe_git_relative_path`. A sha from the browser is the first that is neither, and git resolves
/// far more than object names in that position — `HEAD`, `@{-1}`, `main@{upstream}`, a path after
/// `--`. Hex, bounded, or rejected.
fn safe_git_sha(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    let long_enough = trimmed.len() >= 4;
    let short_enough = trimmed.len() <= 40;
    let hex = trimmed.chars().all(|c| c.is_ascii_hexdigit());
    (long_enough && short_enough && hex).then(|| trimmed.to_string())
}

#[derive(Clone, Copy, PartialEq)]
enum GitDiffSide {
    Staged,
    Unstaged,
    Both,
}

impl GitDiffSide {
    fn parse(raw: Option<&str>) -> Result<Self, ApiError> {
        match raw.map(str::trim).filter(|side| !side.is_empty()) {
            None => Ok(Self::Both),
            Some("staged") => Ok(Self::Staged),
            Some("unstaged") => Ok(Self::Unstaged),
            Some(other) => Err(ApiError::BadRequest(format!(
                "unknown diff side {other:?}; expected \"staged\" or \"unstaged\""
            ))),
        }
    }

    fn includes_staged(self) -> bool {
        matches!(self, Self::Staged | Self::Both)
    }

    fn includes_unstaged(self) -> bool {
        matches!(self, Self::Unstaged | Self::Both)
    }
}

#[derive(Deserialize)]
struct GitCommitQuery {
    /// The thread whose workspace to read, matching the row the commit was listed on.
    thread_id: Option<ThreadId>,
    /// The commit to list. Abbreviated as the status response abbreviated it.
    sha: String,
}

/// `GET /api/projects/{id}/git/commit` — the files one commit touched.
///
/// Read on demand rather than shipped with the status: a status response is polled, and 25 commits'
/// file lists would send far more than the collapsed row ever shows. Status letters and line counts
/// come from two different git invocations — `--name-status` and `--numstat` cannot be combined in
/// one call, the later option simply wins — so they run together and are merged by path, the same
/// pairing the working-tree list already uses.
async fn git_commit_files(
    State(state): State<AppState>,
    AxumPath(project_id): AxumPath<ProjectId>,
    Query(q): Query<GitCommitQuery>,
) -> Result<Json<GitCommitFilesResponse>, ApiError> {
    let project = state
        .store
        .load_project(project_id)
        .await?
        .ok_or(ApiError::NotFound)?;
    let workspace_root = workspace_for_query(
        &state,
        &project,
        &WorkspaceQuery {
            thread_id: q.thread_id,
        },
    )
    .await?;
    let sha = safe_git_sha(&q.sha)
        .ok_or_else(|| ApiError::BadRequest(format!("invalid commit {:?}", q.sha)))?;

    let name_status_args = ["show", "--name-status", "-z", "--format=", sha.as_str()];
    let numstat_args = ["show", "--numstat", "-z", "--format=", sha.as_str()];
    let (name_status, numstat) = tokio::join!(
        run_git(&workspace_root, &name_status_args, &[]),
        run_git(&workspace_root, &numstat_args, &[]),
    );
    let name_status = name_status?;
    if !name_status.status.success() {
        let stderr =
            first_non_empty_stderr(&[&name_status]).unwrap_or_else(|| "git show failed".into());
        warn!(
            %project_id,
            workspace = %workspace_root.display(),
            action = "git_commit_files",
            %sha,
            stderr = %stderr,
            "could not list a commit's files"
        );
        return Err(ApiError::BadRequest(stderr));
    }
    // Line counts are a nicety here, not the answer: a commit whose numstat read failed still lists
    // its files, with no figures beside them, exactly as a binary file does.
    let counts = match numstat {
        Ok(output) if output.status.success() => index_numstat(parse_git_numstat(&output.stdout)),
        _ => Default::default(),
    };

    let files = parse_git_name_status(&name_status.stdout)
        .into_iter()
        .map(|entry| {
            let counted = counts.get(&entry.path);
            GitCommitFile {
                status: entry.kind,
                old_path: entry.old_path,
                added: counted.and_then(|entry| entry.added),
                deleted: counted.and_then(|entry| entry.deleted),
                // Only a file numstat actually reported, with `-` for both counts, is binary. A
                // file missing from the map has counts nobody read — which is every file when the
                // numstat call above failed, and none of them are binary.
                binary: counted
                    .is_some_and(|entry| entry.added.is_none() && entry.deleted.is_none()),
                path: entry.path,
            }
        })
        .collect();
    Ok(Json(GitCommitFilesResponse { sha, files }))
}

/// Run one diff-producing git command and shape its output like every other diff response.
///
/// The working-tree read below concatenates two invocations; a commit or a range is a single one,
/// and this keeps the empty-diff and failure handling identical between them rather than letting
/// history reads grow their own.
async fn git_diff_response(
    project_id: ProjectId,
    workspace_root: &Path,
    args: &[&str],
    pathspec: &[&str],
    relative_path: Option<String>,
) -> Result<Json<GitDiffResponse>, ApiError> {
    let output = run_git(workspace_root, args, pathspec).await?;
    if !output.status.success() {
        let stderr = first_non_empty_stderr(&[&output]).unwrap_or_else(|| "git diff failed".into());
        warn!(
            %project_id,
            workspace = %workspace_root.display(),
            action = "git_diff",
            path = relative_path.as_deref().unwrap_or("<whole revision>"),
            stderr = %stderr,
            "git diff failed"
        );
        return Err(ApiError::BadRequest(stderr));
    }
    let diff = String::from_utf8_lossy(&output.stdout).to_string();
    let is_empty = diff.trim().is_empty();
    Ok(Json(GitDiffResponse {
        path: relative_path,
        diff,
        is_empty,
    }))
}

async fn git_diff(
    State(state): State<AppState>,
    AxumPath(project_id): AxumPath<ProjectId>,
    Query(q): Query<GitDiffQuery>,
) -> Result<Json<GitDiffResponse>, ApiError> {
    let project = state
        .store
        .load_project(project_id)
        .await?
        .ok_or(ApiError::NotFound)?;
    let workspace_root = workspace_for_query(
        &state,
        &project,
        &WorkspaceQuery {
            thread_id: q.thread_id,
        },
    )
    .await?;
    let relative_path = match q.path.as_deref().map(str::trim).filter(|p| !p.is_empty()) {
        Some(requested) => Some(
            safe_git_relative_path(requested)
                .ok_or_else(|| ApiError::Forbidden("path escapes workspace root".into()))?,
        ),
        None => None,
    };
    let side = GitDiffSide::parse(q.side.as_deref())?;
    // With a path we pass it as an explicit pathspec after `--`; without one we diff the whole
    // working tree, so there is no pathspec and no `--` separator to add.
    let pathspec: &[&str] = match relative_path.as_deref() {
        Some(path) => &[path],
        None => &[],
    };

    // A commit, or the whole branch, rather than the working tree. Both read history, so neither
    // touches the index and neither has a staged and an unstaged side to combine.
    if let Some(commit) = q.commit.as_deref().map(str::trim).filter(|c| !c.is_empty()) {
        let sha = safe_git_sha(commit)
            .ok_or_else(|| ApiError::BadRequest(format!("invalid commit {commit:?}")))?;
        // One file's diff is shaped like every other file diff in the app, so the commit header is
        // suppressed for it — the overlay's own title already names the commit. The whole-commit
        // read keeps the header, where the author and message are the context being reviewed.
        let args: &[&str] = match relative_path.is_some() {
            true => &["show", "--no-ext-diff", "--format=", &sha, "--"],
            false => &["show", "--no-ext-diff", &sha],
        };
        return git_diff_response(
            project_id,
            &workspace_root,
            args,
            pathspec,
            relative_path.clone(),
        )
        .await;
    }
    if let Some(range) = q.range.as_deref().map(str::trim).filter(|r| !r.is_empty()) {
        if range != "branch" {
            return Err(ApiError::BadRequest(format!(
                "unknown diff range {range:?}; expected \"branch\""
            )));
        }
        // Resolved here, not taken from the client: the base is the server's answer to "what was
        // this branch cut from", and a browser that could name one could name any revision.
        let branch = run_git(
            &workspace_root,
            &["symbolic-ref", "--quiet", "--short", "HEAD"],
            &[],
        )
        .await
        .ok()
        .filter(|output| output.status.success())
        .map(|output| String::from_utf8_lossy(&output.stdout).trim().to_string())
        .filter(|branch| !branch.is_empty());
        let base = git_base_ref(&workspace_root, branch.as_deref())
            .await
            .ok_or_else(|| ApiError::Unavailable("no base branch to compare against".into()))?;
        // Three dots, not two: `base...HEAD` is what the branch added, while `base..HEAD` would
        // fold in whatever the base has gained since the branch left it.
        let spec = format!("{base}...HEAD");
        let args: &[&str] = match relative_path.is_some() {
            true => &["diff", "--no-ext-diff", &spec, "--"],
            false => &["diff", "--no-ext-diff", &spec],
        };
        return git_diff_response(
            project_id,
            &workspace_root,
            args,
            pathspec,
            relative_path.clone(),
        )
        .await;
    }

    let staged_args: &[&str] = if relative_path.is_some() {
        &["diff", "--cached", "--no-ext-diff", "--"]
    } else {
        &["diff", "--cached", "--no-ext-diff"]
    };
    let unstaged_args: &[&str] = if relative_path.is_some() {
        &["diff", "--no-ext-diff", "--"]
    } else {
        &["diff", "--no-ext-diff"]
    };
    // The two sides are independent and each carries the full git timeout, so the combined diff
    // runs them together rather than paying both in series on a large repository.
    let (staged, unstaged) = tokio::join!(
        async {
            match side.includes_staged() {
                true => Some(run_git(&workspace_root, staged_args, pathspec).await),
                false => None,
            }
        },
        async {
            match side.includes_unstaged() {
                true => Some(run_git(&workspace_root, unstaged_args, pathspec).await),
                false => None,
            }
        },
    );

    // Staged first, so the combined diff reads index-then-worktree in the order git applies them.
    let mut outputs = Vec::new();
    for output in [staged, unstaged].into_iter().flatten() {
        outputs.push(output?);
    }

    if outputs.iter().any(|output| !output.status.success()) {
        let borrowed: Vec<&std::process::Output> = outputs.iter().collect();
        let stderr = first_non_empty_stderr(&borrowed).unwrap_or_else(|| "git diff failed".into());
        warn!(
            %project_id,
            workspace = %workspace_root.display(),
            action = "git_diff",
            path = relative_path.as_deref().unwrap_or("<working tree>"),
            stderr = %stderr,
            "git diff failed"
        );
        return Err(ApiError::BadRequest(stderr));
    }

    let mut diff = String::new();
    for output in &outputs {
        let text = String::from_utf8_lossy(&output.stdout);
        if text.trim().is_empty() {
            continue;
        }
        diff.push_str(&text);
        if !diff.ends_with('\n') {
            diff.push('\n');
        }
    }
    let is_empty = diff.trim().is_empty();
    Ok(Json(GitDiffResponse {
        path: relative_path,
        diff,
        is_empty,
    }))
}

/// Merge `git diff --numstat` line counts (index and worktree) into an already-parsed status.
///
/// Numstat failures are non-fatal: the status is still useful without line counts, so a failed or
/// timed-out call just leaves every `added`/`deleted` as `None` and the totals at zero.
async fn apply_git_numstat(workspace_root: &Path, status: &mut GitStatusResponse) {
    // The index and worktree numstats are independent, and each carries the full git timeout, so
    // they run concurrently rather than making a large repository pay both in series.
    let (staged, unstaged) = tokio::join!(
        run_git_numstat(
            workspace_root,
            &["diff", "--cached", "--numstat", "--no-ext-diff", "-z"]
        ),
        run_git_numstat(
            workspace_root,
            &["diff", "--numstat", "--no-ext-diff", "-z"]
        ),
    );
    apply_numstat_counts(status, &index_numstat(staged), &index_numstat(unstaged));
}

/// Run one `git diff --numstat` and parse it, treating any failure as "no counts available": the
/// status is still worth returning without line counts.
async fn run_git_numstat(workspace_root: &Path, args: &[&str]) -> Vec<GitNumstatEntry> {
    match run_git(workspace_root, args, &[]).await {
        Ok(output) if output.status.success() => parse_git_numstat(&output.stdout),
        Ok(output) => {
            warn!(
                workspace = %workspace_root.display(),
                stderr = %String::from_utf8_lossy(&output.stderr).trim(),
                "git numstat failed; line counts omitted"
            );
            Vec::new()
        }
        Err(error) => {
            warn!(
                workspace = %workspace_root.display(),
                %error,
                "could not run git numstat; line counts omitted"
            );
            Vec::new()
        }
    }
}

/// Branch names probed for a base, remote-tracking first. A remote-tracking ref is preferred over
/// the local branch of the same name because a branch is normally rebased onto what the remote has,
/// not onto a local copy that may be behind — but both are candidates, and the tiebreak below
/// decides between them on evidence rather than on this order.
const GIT_BASE_CANDIDATES: [&str; 4] = ["main", "master", "develop", "trunk"];
/// How many commits the Git line lists. The count beside it is the true total; this only bounds the
/// rows, the `git log` that builds them, and the JSON that carries them.
const GIT_COMMIT_LIST_LIMIT: usize = 25;

/// The ref this branch's commits are counted against, resolved fresh on every status read.
///
/// Resolved as a *ref*, never as a stored commit. The obvious alternative — the worktree record's
/// `base_commit`, written when the thread branched — breaks on the workflow it matters most for: a
/// rebase onto a newer `main` leaves that commit behind, and because it stays an ancestor of the
/// rewritten HEAD the range does not fail, it silently grows. Measured on a scratch repository, a
/// thread with two commits rebased onto a `main` that had gained three reported five, listing the
/// three it did not write. A ref re-read each time reports two.
///
/// Candidates are gathered in order, filtered to those that actually share history with `HEAD`, and
/// then ranked by how close they fork. The ranking is what settles the common case of this
/// workflow: rebasing onto `origin/main` while local `main` lags leaves both resolvable and
/// disagreeing, and the one that forks closest is the one the branch actually sits on.
async fn git_base_ref(workspace_root: &Path, branch: Option<&str>) -> Option<String> {
    // Which candidates exist, and what the remote calls its default, in one call. Probing them one
    // at a time cost a subprocess per candidate on an endpoint that is re-read whenever an
    // agent finishes a command or a file change, and every miss paid the full git timeout before the next probe started.
    let mut patterns: Vec<String> = Vec::with_capacity(GIT_BASE_CANDIDATES.len() * 2 + 1);
    for name in GIT_BASE_CANDIDATES {
        patterns.push(format!("refs/remotes/origin/{name}"));
        patterns.push(format!("refs/heads/{name}"));
    }
    // `git clone` writes this one and nothing else does, so it is absent more often than its status
    // suggests — but when it is there it is the remote's own answer, and it outranks the guesses.
    patterns.push("refs/remotes/origin/HEAD".to_string());
    // NUL between the fields, not a printable byte: git permits a pipe, a space and a quote inside
    // a ref name, so any of those would let a branch forge a field boundary.
    let mut args: Vec<&str> = vec![
        "for-each-ref",
        "--format=%(refname:short)%00%(symref:short)",
    ];
    args.extend(patterns.iter().map(String::as_str));
    let refs = run_git(workspace_root, &args, &[]).await.ok()?;
    if !refs.status.success() {
        return None;
    }
    let listing = parse_git_ref_listing(&refs.stdout);
    let mut present: Vec<String> = listing.names;

    // The remote's default may be a name the patterns above never asked about — `dev`, `release`,
    // `stable`. Its remote form exists by construction, because git resolved the symbolic ref to
    // it; only the local counterpart has to be looked up, and only in that case, so a repository
    // with a conventional default still costs the one call.
    let mut default_name: Option<String> = None;
    if let Some(target) = listing.symref_target {
        let name = target
            .strip_prefix("origin/")
            .unwrap_or(&target)
            .to_string();
        if !present.contains(&target) {
            present.push(target);
        }
        if !GIT_BASE_CANDIDATES.contains(&name.as_str()) {
            let local = format!("refs/heads/{name}");
            if let Ok(extra) = run_git(
                workspace_root,
                &[
                    "for-each-ref",
                    "--format=%(refname:short)%00%(symref:short)",
                    &local,
                ],
                &[],
            )
            .await
                && extra.status.success()
            {
                present.extend(parse_git_ref_listing(&extra.stdout).names);
            }
        }
        default_name = Some(name);
    }

    // Names are tried in order, and the fork-distance ranking below decides only *within* one name.
    // Ranking across names would let a long-diverged `develop` beat `main` on a repository that has
    // both, and report the branch as hundreds of commits deep on a base it never sat on.
    let mut names: Vec<&str> = Vec::new();
    if let Some(default) = default_name.as_deref() {
        names.push(default);
    }
    names.extend(GIT_BASE_CANDIDATES);

    let mut seen: Vec<&str> = Vec::new();
    for name in names {
        if seen.contains(&name) {
            continue;
        }
        seen.push(name);
        let remote = format!("origin/{name}");
        let mut best: Option<(usize, String)> = None;
        // The two forms of one name are independent questions, and so are the two commands each
        // needs, so all of it runs at once — the same shape the two sides of a combined diff use.
        // Sequentially this was four commands deep on a read the browser repeats whenever a turn
        // touches a file, each carrying the full git timeout.
        //
        // A branch is never its own base. Skipping it is also what lets a checkout sitting on
        // `main` report the commits the remote does not have, rather than resolving itself at zero
        // and reporting nothing.
        let remote_usable =
            present.iter().any(|known| known == &remote) && branch != Some(remote.as_str());
        let local_usable = present.iter().any(|known| known == name) && branch != Some(name);
        let (remote_distance, local_distance) = tokio::join!(
            git_base_distance(workspace_root, remote_usable.then_some(remote.as_str())),
            git_base_distance(workspace_root, local_usable.then_some(name)),
        );
        // Remote before local, so a tie goes to the ref the branch was most likely rebased onto.
        for (distance, candidate) in [(remote_distance, remote.as_str()), (local_distance, name)] {
            let Some(distance) = distance else { continue };
            if best.as_ref().is_none_or(|(best, _)| distance < *best) {
                best = Some((distance, candidate.to_string()));
            }
        }
        // Zero is an answer, and the closest one there is: the branch holds nothing this ref lacks.
        // The caller finds an empty range and omits the section, rather than falling through to a
        // more distant ref that would manufacture one.
        if let Some((_, candidate)) = best {
            return Some(candidate);
        }
    }
    None
}

/// How many commits `HEAD` holds that `candidate` does not, or `None` if it is not a usable base.
///
/// `None` in means the candidate was ruled out before asking git — absent, or the checked-out
/// branch itself — which keeps the decision at the call site and lets both forms of a name be
/// probed with one `join!` whether or not either exists.
///
/// The two commands are independent and each carries the full git timeout, so they run together.
/// That does mean the count is computed even for a ref that turns out to share no history: a wasted
/// walk in the rare case, paid to halve the latency of the common one.
async fn git_base_distance(workspace_root: &Path, candidate: Option<&str>) -> Option<usize> {
    let candidate = candidate?;
    let range = format!("{candidate}..HEAD");
    let merge_base_args = ["merge-base", candidate, "HEAD"];
    let count_args = ["rev-list", "--count", range.as_str()];
    let (merge_base, count) = tokio::join!(
        run_git(workspace_root, &merge_base_args, &[]),
        run_git(workspace_root, &count_args, &[]),
    );
    // An unrelated history — a shallow clone whose base is not in it, or a repository with two
    // roots — has no merge base, and without this it would win the ranking outright by "containing"
    // none of HEAD and so counting all of it. No common ancestor, no base.
    if !merge_base.ok()?.status.success() {
        return None;
    }
    let count = count.ok()?;
    if !count.status.success() {
        return None;
    }
    String::from_utf8_lossy(&count.stdout).trim().parse().ok()
}

/// Read the commits `base..HEAD` holds, newest first, and the true total behind them.
///
/// `base..HEAD` means "reachable from HEAD, not from base", which is what makes this survive a
/// rebase with no cache to invalidate: the rewritten commits are exactly what is left.
async fn git_commits_for_workspace(
    workspace_root: &Path,
    base: &str,
) -> (usize, Vec<GitCommitSummary>) {
    let range = format!("{base}..HEAD");
    let limit = GIT_COMMIT_LIST_LIMIT.to_string();
    // The count is the whole range and the log is the capped head of it, so they answer different
    // questions and are run together rather than one after the other — the same way the two sides
    // of a combined diff are.
    let count_args = ["rev-list", "--count", range.as_str()];
    let log_args = [
        "log",
        "-z",
        "--format=%x01%h%x1f%s%x1f%P",
        "--numstat",
        "--max-count",
        limit.as_str(),
        range.as_str(),
    ];
    let (count, log) = tokio::join!(
        run_git(workspace_root, &count_args, &[]),
        run_git(workspace_root, &log_args, &[]),
    );

    let total = match count {
        Ok(output) if output.status.success() => String::from_utf8_lossy(&output.stdout)
            .trim()
            .parse::<usize>()
            .unwrap_or(0),
        _ => 0,
    };
    if total == 0 {
        return (0, Vec::new());
    }
    let commits = match log {
        Ok(output) if output.status.success() => parse_git_log_numstat(&output.stdout)
            .into_iter()
            .map(|commit| GitCommitSummary {
                sha: commit.sha,
                title: commit.title,
                is_merge: commit.is_merge,
                files_changed: commit.files_changed,
                added: commit.added,
                deleted: commit.deleted,
            })
            .collect(),
        Ok(output) => {
            warn!(
                workspace = %workspace_root.display(),
                stderr = %String::from_utf8_lossy(&output.stderr).trim(),
                "git log failed; branch commits omitted"
            );
            Vec::new()
        }
        Err(error) => {
            warn!(
                workspace = %workspace_root.display(),
                %error,
                "could not run git log; branch commits omitted"
            );
            Vec::new()
        }
    };
    (total, commits)
}

async fn git_status_for_workspace(workspace_root: &Path) -> GitStatusResponse {
    let status = match run_git(
        workspace_root,
        &[
            "status",
            "--porcelain=v2",
            "-z",
            "-b",
            // `normal`, not `all`: an untracked directory collapses to one entry, the way git
            // reports it to a person. Expanding it means an unignored `node_modules` or `target`
            // returns thousands of rows nobody asked for and the line counts a number that says
            // nothing about the change.
            "--untracked-files=normal",
            "--",
        ],
        &["."],
    )
    .await
    {
        Ok(output) => output,
        Err(error) => {
            warn!(
                workspace = %workspace_root.display(),
                %error,
                "could not run git status for workspace"
            );
            return git_status_unavailable(Some(error.to_string()));
        }
    };

    if !status.status.success() {
        let message = String::from_utf8_lossy(&status.stderr).trim().to_string();
        return git_status_failure(workspace_root, &message);
    }

    let mut parsed = parse_git_status(&status.stdout);
    if parsed.dirty {
        apply_git_numstat(workspace_root, &mut parsed).await;
    }
    // Deliberately outside the `dirty` guard above: a branch whose work is committed has a clean
    // tree, and that is exactly the state this section exists to describe. Gating it on dirtiness
    // would hide the commits the moment the last edit was committed.
    if let Some(base) = git_base_ref(workspace_root, parsed.branch.as_deref()).await {
        let (count, commits) = git_commits_for_workspace(workspace_root, &base).await;
        if count > 0 {
            // Only a list that actually came back can be truncated. A failed or timed-out `git log`
            // returns nothing, and reporting that as "0 of 12 shown" would dress a read failure up
            // as a cap.
            parsed.commits_truncated = !commits.is_empty() && count > commits.len();
            parsed.commit_count = count;
            parsed.commits = commits;
            parsed.base = Some(base);
        }
    }
    parsed
}

/// Classify a non-zero `git status` exit.
///
/// A workspace that simply isn't a repository is the expected case and reports
/// `is_repository: false` with no `error` — git's own "not a git repository" would otherwise be
/// surfaced by clients as a failure for every non-Git project. Anything else means the workspace
/// may well be a repository that git refused to read (dubious ownership, a locked or corrupt index,
/// an unreadable `.git`), which is degraded rather than absent: it is logged at `warn` and the
/// reason is passed to the client so it can say so instead of silently showing nothing.
///
/// `run_git` pins `LC_ALL=C`, so the message being matched is not localized.
fn git_status_failure(workspace_root: &Path, stderr: &str) -> GitStatusResponse {
    if stderr.contains("not a git repository") {
        debug!(
            workspace = %workspace_root.display(),
            action = "git_status",
            stderr = %stderr,
            "workspace is not a git repository"
        );
        return git_status_unavailable(None);
    }
    warn!(
        workspace = %workspace_root.display(),
        action = "git_status",
        stderr = %stderr,
        "git status failed for workspace"
    );
    git_status_unavailable(Some(if stderr.is_empty() {
        "git status failed".into()
    } else {
        stderr.to_string()
    }))
}

fn git_status_unavailable(error: Option<String>) -> GitStatusResponse {
    GitStatusResponse {
        worktree_thread_id: None,
        is_repository: false,
        branch: None,
        head: None,
        detached: false,
        ahead: 0,
        behind: 0,
        dirty: false,
        staged_count: 0,
        unstaged_count: 0,
        untracked_count: 0,
        conflicted_count: 0,
        added_total: 0,
        deleted_total: 0,
        files: Vec::new(),
        base: None,
        commit_count: 0,
        commits: Vec::new(),
        commits_truncated: false,
        error,
    }
}

async fn run_git(
    workspace_root: &Path,
    args: &[&str],
    paths: &[&str],
) -> Result<std::process::Output, ApiError> {
    let mut cmd = TokioCommand::new("git");
    cmd.current_dir(workspace_root)
        .args(args)
        .args(paths)
        // Tokio leaves a child running when the future that owns it is dropped, so without this a
        // timed-out git would outlive its request and accumulate across polls.
        .kill_on_drop(true)
        // Porcelain output is locale-independent, but the `fatal:` messages are not, and
        // `git_status_failure` has to tell "not a repository" apart from a repository it could not
        // read.
        .env("LC_ALL", "C")
        // Status can refresh the on-disk index, which takes the index lock. These calls are polls
        // against a workspace an agent may be working in, so they stay strictly read-only.
        .env("GIT_OPTIONAL_LOCKS", "0");
    tokio::time::timeout(GIT_COMMAND_TIMEOUT, cmd.output())
        .await
        .map_err(|_| ApiError::Unavailable("git command timed out".into()))?
        .map_err(|e| ApiError::Unavailable(format!("failed to run git: {e}")))
}

fn first_non_empty_stderr(outputs: &[&std::process::Output]) -> Option<String> {
    outputs.iter().find_map(|output| {
        let text = String::from_utf8_lossy(&output.stderr).trim().to_string();
        if text.is_empty() { None } else { Some(text) }
    })
}

fn safe_git_relative_path(path: &str) -> Option<String> {
    let trimmed = path.trim();
    if trimmed.is_empty() || Path::new(trimmed).is_absolute() {
        return None;
    }
    let mut parts = Vec::new();
    for component in Path::new(trimmed).components() {
        match component {
            Component::Normal(part) => parts.push(part.to_string_lossy().to_string()),
            Component::CurDir => {}
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => return None,
        }
    }
    if parts.is_empty() {
        None
    } else {
        Some(parts.join("/"))
    }
}

/// Optional scope of a models request: one declaration's group instead of all of them.
#[derive(Debug, Deserialize)]
struct ListModelsQuery {
    harness: Option<String>,
}

/// `GET /api/projects/{id}/models` — the model picker list for a project, and the only model
/// listing there is: every configured model merged with each `model_listing` provider's
/// `/v1/models` discovery, and each harness instance's friendly `display_name` overlaid by model
/// id where the config left one unset (spec §8.3). For a Codex instance this surfaces Codex's
/// `model/list` names instead of raw ids.
///
/// Without a query every declared harness is composed, in declaration order, and each instance is
/// created if needed: that is what a draft offers. `?harness=<name>` composes that declaration
/// alone, which is what an existing thread's picker asks for, so opening a thread on one
/// declaration never spawns the others. An undeclared scope is `404`.
///
/// `warnings` carries everything that degraded the list rather than failing it: a configured
/// provider id a harness does not know (§8.2), per-provider discovery failures, and an instance
/// that could not answer at all. Each is best-effort — the usable part of the list is always
/// returned, and an instance that cannot start contributes a warning and a group without
/// capabilities rather than failing the response.
async fn project_list_models(
    State(state): State<AppState>,
    AxumPath(project_id): AxumPath<ProjectId>,
    Query(query): Query<ListModelsQuery>,
) -> Result<Json<ListModelsResponse>, ApiError> {
    let project_config = state
        .store
        .load_project(project_id)
        .await?
        .ok_or(ApiError::NotFound)?;
    let config = state.store.load_config().await?;
    let catalog = state.registry.harness_catalog();
    let names: Vec<String> = match query.harness {
        Some(name) => {
            if catalog.get(&name).is_none() {
                debug!(%project_id, harness = %name, action = "list_models",
                    "models requested for an undeclared harness");
                return Err(ApiError::NotFound);
            }
            vec![name]
        }
        None => catalog.names().map(str::to_string).collect(),
    };
    let refreshed = join_all(
        names
            .iter()
            .map(|name| refresh_project_model_catalog(&state, &project_config, &config, name)),
    )
    .await;
    let mut models = Vec::new();
    let mut warnings = Vec::new();
    let mut harnesses = Vec::with_capacity(names.len());
    for (name, refreshed) in names.into_iter().zip(refreshed) {
        let RefreshedCatalog {
            models: group_models,
            warnings: group_warnings,
            capabilities,
        } = refreshed;
        models.extend(group_models.into_iter().map(|model| HarnessModelEntry {
            harness: name.clone(),
            model,
        }));
        warnings.extend(group_warnings);
        // Capabilities come from the instance the refresh already resolved rather than a second
        // get-or-create: when it cannot start, that would be one more spawn attempt per picker
        // load. `None` here means the refresh reported the instance in `warnings`.
        harnesses.push(HarnessModelGroup {
            kind: catalog
                .get(&name)
                .map(|declaration| declaration.kind().to_string())
                .unwrap_or_default(),
            default: name == catalog.default_name(),
            capabilities: capabilities.map(capabilities_info),
            name,
        });
    }
    Ok(Json(ListModelsResponse {
        models,
        warnings,
        harnesses,
        project_harness: project_config.harness,
    }))
}

fn capabilities_info(caps: HarnessCapabilities) -> HarnessCapabilitiesInfo {
    // Destructured exhaustively so a flag added to the harness type cannot be forgotten here.
    let HarnessCapabilities {
        live_approvals,
        plan_build_modes,
        per_turn_model,
        reasoning_effort,
        structured_diffs,
        resumable_threads,
        model_listing,
        provider_listing,
        token_usage,
        mcp_status,
        mcp_reload,
        mcp_oauth_login,
        context_compaction,
        turn_steering,
    } = caps;
    HarnessCapabilitiesInfo {
        live_approvals,
        plan_build_modes,
        per_turn_model,
        reasoning_effort,
        structured_diffs,
        resumable_threads,
        model_listing,
        provider_listing,
        token_usage,
        mcp_status,
        mcp_reload,
        mcp_oauth_login,
        context_compaction,
        turn_steering,
    }
}

/// Return the last catalog fetched for one of this project's harness instances, refreshing it on
/// demand when a client starts or mutates a thread before the browser has loaded the picker. This
/// keeps model mutation aligned with the descriptors that drive the UI without repeating provider
/// and harness discovery for every turn. `harness` is the thread's declaration, or the draft's
/// choice for a thread being created.
pub(crate) async fn project_model_catalog(
    state: &AppState,
    project_config: &ProjectConfig,
    config: &Config,
    harness: &str,
) -> Vec<ModelDescriptor> {
    if let Some(models) = state
        .registry
        .project_model_catalog(project_config, harness)
        .await
    {
        return models;
    }
    refresh_project_model_catalog(state, project_config, config, harness)
        .await
        .models
}

/// Normalize a persisted thread's selected model and repair its context-window cache while holding
/// the store's per-thread lock. The returned snapshot is the only model state callers should pass
/// to a harness; deriving it before `update_thread` could overwrite a concurrent model selection.
pub(crate) async fn normalize_persisted_thread_model(
    state: &AppState,
    project_id: ProjectId,
    thread_id: ThreadId,
    config: &Config,
    catalog: &[ModelDescriptor],
) -> Result<Option<ThreadFile>, PersistError> {
    state
        .thread_metadata
        .mutate(project_id, thread_id, |thread| {
            let Some(stored_model) = thread.current_model.as_known() else {
                return;
            };
            let current_model = crate::models::normalize_model_ref(config, catalog, stored_model);
            let descriptor =
                crate::models::resolve_catalog_descriptor(catalog, config, &current_model);
            let context_window = crate::models::context_window_with_runtime(
                &current_model,
                &descriptor,
                &thread.model_context_windows,
            );
            if Some(&current_model) != thread.current_model.as_known()
                || context_window != thread.context_window
            {
                thread.current_model = TurnModel::Known(current_model);
                thread.context_window = context_window;
            }
        })
        .await
        .map(|mutation| mutation.into_current())
}

/// A freshly composed catalog of one harness instance, with what the refresh learned about the
/// instance on the way.
struct RefreshedCatalog {
    models: Vec<ModelDescriptor>,
    /// Every warning, stamped with the declaration whose composition raised it.
    warnings: Vec<ModelListingWarning>,
    /// The capabilities of the harness the refresh reached; `None` when it could not be created,
    /// in which case `warnings` carries a `harness:<name>` entry saying why.
    capabilities: Option<HarnessCapabilities>,
}

async fn refresh_project_model_catalog(
    state: &AppState,
    project_config: &ProjectConfig,
    config: &Config,
    harness: &str,
) -> RefreshedCatalog {
    let (harness_providers, mut warnings) =
        harness_provider_table(state, project_config, harness).await;
    // Only an answered table can convict a configured id of being unknown. When the harness cannot
    // say, every id is unverified rather than wrong, and discovery simply does not run.
    if let Some(table) = &harness_providers {
        warnings.extend(crate::models::validate_provider_ids(config, table, harness));
    }
    // Discovery needs endpoints only the harness can name. Without a table it cannot run at all,
    // and a provider configured for listing would otherwise come back short with no explanation.
    // Only an explicit `model_listing = true` earns this. Listing is on by default now, and a
    // harness that cannot introspect its providers is a capability gap rather than a failure —
    // announcing it on every refresh would be noise for everyone who never asked.
    if harness_providers.is_none()
        && config
            .providers
            .values()
            .any(|p| p.model_listing == Some(true))
    {
        warn!(
            project_id = %project_config.id,
            harness = %harness,
            action = "refresh_project_model_catalog",
            "no harness provider table; /v1/models discovery cannot run"
        );
        warnings.push(ModelListingWarning {
            source: format!("harness:{harness}"),
            harness: harness.to_string(),
            message: "model discovery needs the provider endpoints this harness cannot report; \
                      only declared models are offered"
                .into(),
        });
    }
    // Only worth asking when something will actually be fetched. Keyed off the providers the
    // harness reports rather than off config: with listing on by default, config is usually empty,
    // and testing it would have quietly stopped sending `client_version` — costing the richer
    // catalog on exactly the setups it was built for.
    let client_version = if crate::models::will_query_any_provider(
        config,
        harness_providers.as_deref().unwrap_or(&[]),
    ) {
        state
            .registry
            .harness(project_config, harness)
            .await
            .ok()
            .and_then(|harness| harness.client_version())
    } else {
        None
    };
    // A configured provider the harness does not report is left out of this harness's group: the
    // `validate_provider_ids` warning above already says its models cannot be routed.
    let discovery = crate::models::discover_models(
        config,
        harness_providers.as_deref().unwrap_or(&[]),
        harness_providers.is_some(),
        client_version.as_deref(),
    )
    .await;
    warnings.extend(discovery.warnings);
    let (composed, harness_warning, capabilities) = overlay_harness_metadata(
        state,
        project_config,
        harness,
        config,
        discovery.models,
        &discovery.efforts_from_discovery,
    )
    .await;
    // Ordered once, after every source has contributed: config's declared models, discovery, and
    // the harness catalog each land at a different point (§8.3).
    let models = crate::models::order_for_picker(composed, config);
    if let Some(warning) = harness_warning {
        warnings.push(warning);
    }
    // An empty picker is never a normal outcome, and it used to arrive in silence — no models, no
    // explanation, nothing to act on. Only when nothing else spoke up, though: a provider that
    // already reported its own 401 has named the cause, and following it with a vaguer message
    // about the harness would point away from the answer the user already has.
    if models.is_empty() && warnings.is_empty() {
        warn!(
            project_id = %project_config.id,
            harness = %harness,
            action = "refresh_project_model_catalog",
            "composed model catalog is empty"
        );
        warnings.push(ModelListingWarning {
            source: format!("harness:{harness}"),
            harness: harness.to_string(),
            message: "no models are available for this project: the harness reported no catalog \
                      and no provider offered one. Check that the harness starts, and that its \
                      providers are reachable."
                .into(),
        });
    }
    state
        .registry
        .replace_project_model_catalog(project_config, harness, models.clone())
        .await;
    // Discovery warnings do not know which instance asked for them; every warning of this
    // composition belongs to this declaration.
    for warning in &mut warnings {
        warning.harness = harness.to_string();
    }
    RefreshedCatalog {
        models,
        warnings,
        capabilities,
    }
}

/// Read the providers the project's harness is configured to route to (§8.2).
///
/// Best-effort in the same way as the metadata overlay: a harness that cannot introspect its own
/// configuration, or fails to answer, yields an empty table. An empty table disables both discovery
/// and id validation rather than reporting every configured provider as unknown — absence of
/// evidence is not evidence that the ids are wrong.
async fn harness_provider_table(
    state: &AppState,
    project_config: &ProjectConfig,
    harness_name: &str,
) -> (Option<Vec<HarnessProvider>>, Vec<ModelListingWarning>) {
    let harness = match state.registry.harness(project_config, harness_name).await {
        Ok(harness) => harness,
        Err(e) => {
            warn!(
                project_id = %project_config.id,
                harness = %harness_name,
                error = %e,
                "cannot read harness capabilities; serving models without provider resolution"
            );
            return (
                None,
                vec![ModelListingWarning {
                    harness: harness_name.to_string(),
                    source: format!("harness:{harness_name}"),
                    message: format!("could not read provider-listing capabilities: {e}"),
                }],
            );
        }
    };
    if !harness.capabilities().provider_listing {
        return (None, Vec::new());
    }
    match harness.list_providers().await {
        Ok(providers) => (Some(providers), Vec::new()),
        Err(e) => {
            warn!(
                project_id = %project_config.id,
                harness = %harness_name,
                error = %e,
                "harness provider listing failed; serving models without provider resolution"
            );
            (
                None,
                vec![ModelListingWarning {
                    harness: harness_name.to_string(),
                    source: format!("harness:{harness_name}"),
                    message: format!("provider listing failed: {e}"),
                }],
            )
        }
    }
}

/// Overlay the project harness's model metadata (friendly names + advertised reasoning efforts) onto
/// `base` when the harness supports model listing. Best-effort: capability or listing failures are
/// logged and leave `base` unchanged, so a non-Codex harness (or a Codex process that can't answer)
/// just yields config/discovered metadata. Also returns the capabilities of the harness it reached,
/// or `None` when the harness could not be created.
async fn overlay_harness_metadata(
    state: &AppState,
    project_config: &ProjectConfig,
    harness_name: &str,
    config: &Config,
    base: Vec<ModelDescriptor>,
    efforts_from_discovery: &std::collections::HashSet<(String, String)>,
) -> (
    Vec<ModelDescriptor>,
    Option<ModelListingWarning>,
    Option<HarnessCapabilities>,
) {
    let harness = match state.registry.harness(project_config, harness_name).await {
        Ok(harness) => harness,
        Err(e) => {
            warn!(
                project_id = %project_config.id,
                harness = %harness_name,
                error = %e,
                "cannot read harness capabilities; serving models without harness metadata"
            );
            return (
                base,
                Some(ModelListingWarning {
                    harness: harness_name.to_string(),
                    source: format!("harness:{harness_name}"),
                    message: format!("could not read model-listing capabilities: {e}"),
                }),
                None,
            );
        }
    };
    let capabilities = harness.capabilities();
    if !capabilities.model_listing {
        return (base, None, Some(capabilities));
    }
    match harness.list_models().await {
        Ok(harness_models) => (
            crate::models::apply_harness_metadata(
                base,
                &harness_models,
                config,
                efforts_from_discovery,
            ),
            None,
            Some(capabilities),
        ),
        Err(e) => {
            warn!(
                project_id = %project_config.id,
                harness = %harness_name,
                error = %e,
                "harness model listing failed; serving models without harness metadata"
            );
            (
                base,
                Some(ModelListingWarning {
                    harness: harness_name.to_string(),
                    source: format!("harness:{harness_name}"),
                    message: format!("model listing failed: {e}"),
                }),
                Some(capabilities),
            )
        }
    }
}

/// One declaration's instance for a project, for the harness-scoped routes. An unknown project or
/// an undeclared name is `404`; an instance that cannot start is the harness's own error.
async fn declared_project_harness(
    state: &AppState,
    project_id: ProjectId,
    harness_name: &str,
) -> Result<std::sync::Arc<dyn giskard_harness::AgentHarness>, ApiError> {
    let project_config = state
        .store
        .load_project(project_id)
        .await?
        .ok_or(ApiError::NotFound)?;
    if state.registry.harness_catalog().get(harness_name).is_none() {
        debug!(%project_id, harness = %harness_name, action = "harness_route",
            "request names an undeclared harness");
        return Err(ApiError::NotFound);
    }
    state
        .registry
        .harness(&project_config, harness_name)
        .await
        .map_err(harness_api_error)
}

#[derive(Deserialize)]
struct McpStatusQuery {
    /// The open thread whose process the status should describe, when the harness runs one
    /// process per thread. Optional: the instance's own view otherwise.
    thread: Option<ThreadId>,
}

async fn list_mcp_servers(
    State(state): State<AppState>,
    AxumPath((project_id, harness_name)): AxumPath<(ProjectId, String)>,
    Query(q): Query<McpStatusQuery>,
) -> Result<Json<ListMcpServersResponse>, ApiError> {
    let harness = declared_project_harness(&state, project_id, &harness_name).await?;
    let binding = match q.thread {
        None => None,
        Some(thread_id) => match state.registry.loaded_thread_binding(thread_id).await {
            None => {
                // Closed between the browser's render and this request, or never opened: the
                // menu must still open, so the instance answers.
                debug!(
                    %project_id,
                    %thread_id,
                    harness = %harness_name,
                    action = "mcp_status",
                    "hinted thread is not open; answering for the instance"
                );
                None
            }
            // A thread of another project is not addressable through this project's path.
            Some(binding) if binding.project_id() != project_id => return Err(ApiError::NotFound),
            Some(binding) if binding.harness() != harness_name => {
                return Err(ApiError::BadRequest(format!(
                    "thread {thread_id} runs on harness {}, not {harness_name}",
                    binding.harness()
                )));
            }
            Some(binding) => Some(binding),
        },
    };
    let hint = binding.as_ref().map(|binding| binding.handle());
    let capabilities = harness.capabilities();
    if !capabilities.mcp_status {
        warn!(
            %project_id,
            harness = %harness_name,
            "MCP status requested but harness reports it unsupported"
        );
    }
    let servers = if capabilities.mcp_status {
        harness
            .list_mcp_servers(hint)
            .await
            .map_err(harness_api_error)?
    } else {
        Vec::new()
    };
    info!(
        %project_id,
        harness = %harness_name,
        mcp_status_supported = capabilities.mcp_status,
        mcp_reload_supported = capabilities.mcp_reload,
        mcp_oauth_login_supported = capabilities.mcp_oauth_login,
        server_count = servers.len(),
        thread_id = display_opt(hint.map(|handle| handle.thread)),
        hinted = hint.is_some(),
        "MCP server status loaded"
    );
    Ok(Json(ListMcpServersResponse {
        servers,
        capabilities: McpCapabilitiesResponse {
            status: capabilities.mcp_status,
            reload: capabilities.mcp_reload,
            oauth_login: capabilities.mcp_oauth_login,
        },
    }))
}

async fn reload_mcp_servers(
    State(state): State<AppState>,
    AxumPath((project_id, harness_name)): AxumPath<(ProjectId, String)>,
) -> Result<Json<ReloadMcpServersResponse>, ApiError> {
    let harness = declared_project_harness(&state, project_id, &harness_name).await?;
    let capabilities = harness.capabilities();
    if !capabilities.mcp_reload {
        warn!(
            %project_id,
            harness = %harness_name,
            "MCP reload requested but harness reports it unsupported"
        );
        return Err(ApiError::BadRequest(
            "MCP server reload is not supported by this harness".into(),
        ));
    }
    harness
        .reload_mcp_servers()
        .await
        .map_err(harness_api_error)?;
    info!(
        %project_id,
        harness = %harness_name,
        "MCP server reload completed"
    );
    Ok(Json(ReloadMcpServersResponse { ok: true }))
}

async fn start_mcp_oauth_login(
    State(state): State<AppState>,
    AxumPath((project_id, harness_name)): AxumPath<(ProjectId, String)>,
    Json(req): Json<StartMcpOauthLoginRequest>,
) -> Result<Json<McpOauthStart>, ApiError> {
    let name = req.name.trim();
    if name.is_empty() {
        return Err(ApiError::BadRequest(
            "MCP server name cannot be empty".into(),
        ));
    }
    let harness = declared_project_harness(&state, project_id, &harness_name).await?;
    let capabilities = harness.capabilities();
    if !capabilities.mcp_oauth_login {
        warn!(
            %project_id,
            harness = %harness_name,
            server = name,
            "MCP OAuth login requested but harness reports it unsupported"
        );
        return Err(ApiError::BadRequest(
            "MCP OAuth login is not supported by this harness".into(),
        ));
    }
    let login = harness
        .start_mcp_oauth_login(name)
        .await
        .map_err(harness_api_error)?;
    info!(
        %project_id,
        harness = %harness_name,
        server = name,
        authorization_url_returned = !login.authorization_url.is_empty(),
        "MCP OAuth login started"
    );
    Ok(Json(login))
}

fn harness_api_error(error: HarnessError) -> ApiError {
    match error {
        HarnessError::Unsupported(message) => ApiError::BadRequest(message),
        HarnessError::ThreadBusy { .. } => {
            ApiError::Conflict("Thread already has an active turn.".into())
        }
        HarnessError::ThreadReadOnly { .. } => {
            ApiError::Conflict("Agent-owned threads are read-only.".into())
        }
        HarnessError::Timeout(message) => ApiError::Unavailable(message),
        error @ HarnessError::TurnRecoveryBlocked { .. } => ApiError::Conflict(error.to_string()),
        other => ApiError::Internal(other.to_string()),
    }
}

/// `GET /api/status` — process-wide health for the browser's status poll and its pre-connect
/// version check. Reads the disk usage monitor's current projection; it never samples the filesystem
/// itself.
async fn app_status(State(state): State<AppState>) -> Json<AppStatus> {
    Json(AppStatus {
        ui_version: UI_VERSION.to_owned(),
        disk_usage: state.disk_usage.current(),
    })
}

/// `GET /api/tokens` — the global token dashboard (day/week/month/total, §10.2).
async fn global_tokens(State(state): State<AppState>) -> Result<Json<TokenReport>, ApiError> {
    let config = state.store.load_config().await?;
    let ledger = state.store.load_global_tokens().await?.unwrap_or_default();
    Ok(Json(crate::tokens::build_report(&ledger, &config.tokens)))
}

/// `GET /api/projects/{id}/tokens` — a project's token dashboard (§10.2).
async fn project_tokens(
    State(state): State<AppState>,
    AxumPath(project_id): AxumPath<ProjectId>,
) -> Result<Json<TokenReport>, ApiError> {
    let config = state.store.load_config().await?;
    let ledger = state
        .store
        .load_project_tokens(project_id)
        .await?
        .unwrap_or_default();
    Ok(Json(crate::tokens::build_report(&ledger, &config.tokens)))
}
pub(crate) fn warning_info(
    code: impl Into<String>,
    message: impl Into<String>,
    detail: Option<String>,
    thread_id: ThreadId,
    action: &str,
) -> ErrorInfo {
    ErrorInfo {
        code: code.into(),
        severity: ErrorSeverity::Warning,
        message: message.into(),
        detail,
        thread_id: Some(thread_id),
        action: Some(action.to_string()),
        request_id: None,
        process_id: None,
    }
}

pub(crate) async fn history_limit_or_default<T: fmt::Debug>(
    state: &AppState,
    thread_id: ThreadId,
    action: &'static str,
    select: impl FnOnce(&giskard_persist::Config) -> T,
    fallback: T,
) -> T {
    match state.store.load_config().await {
        Ok(config) => select(&config),
        Err(error) => {
            warn!(
                %thread_id,
                action = %action,
                %error,
                ?fallback,
                "failed to load history config; using fallback page size"
            );
            fallback
        }
    }
}

#[derive(Debug, Deserialize)]
struct HistoryQuery {
    before: Option<giskard_core::ids::TurnId>,
    limit: Option<usize>,
}

#[derive(serde::Serialize)]
struct HistoryResponse {
    thread_id: ThreadId,
    turns: Vec<WireTurn>,
    has_more: bool,
}

#[derive(Debug, Deserialize)]
struct TurnItemsQuery {
    before: Option<giskard_core::ItemId>,
    limit: Option<usize>,
}

#[derive(serde::Serialize)]
struct TurnItemsResponse {
    turn_id: giskard_core::TurnId,
    /// Oldest first.
    items: Vec<WireItem>,
    has_more: bool,
}

#[derive(serde::Serialize)]
struct CapturedDiffResponse {
    diff_id: giskard_core::DiffId,
    content: giskard_core::CapturedDiffContent,
}

#[derive(serde::Serialize)]
struct CapturedDiffConflict {
    code: &'static str,
    current: WireCapturedDiffDescriptor,
}

async fn captured_diff(
    State(state): State<AppState>,
    AxumPath((project_id, thread_id, turn_id, diff_id)): AxumPath<(
        ProjectId,
        ThreadId,
        giskard_core::TurnId,
        String,
    )>,
) -> Result<axum::response::Response, ApiError> {
    if state
        .store
        .load_thread(project_id, thread_id)
        .await
        .map_err(|error| ApiError::Internal(error.to_string()))?
        .is_none()
    {
        return Err(ApiError::NotFound);
    }
    let diff_id = giskard_core::DiffId(diff_id);
    let runtime_diff = match state.registry.thread_runtime(thread_id).await {
        Some(runtime) => runtime.captured_diff(turn_id, &diff_id),
        None => crate::thread_runtime::RuntimeDiffLookup::Missing,
    };
    match runtime_diff {
        crate::thread_runtime::RuntimeDiffLookup::Found(record) => {
            return Ok(Json(CapturedDiffResponse {
                diff_id: record.id,
                content: record.content,
            })
            .into_response());
        }
        crate::thread_runtime::RuntimeDiffLookup::Superseded(current) => {
            return Ok((
                axum::http::StatusCode::CONFLICT,
                Json(CapturedDiffConflict {
                    code: "diff_superseded",
                    current: current.into(),
                }),
            )
                .into_response());
        }
        crate::thread_runtime::RuntimeDiffLookup::Missing => {}
    }
    let content = state
        .store
        .load_captured_diff(project_id, thread_id, turn_id, &diff_id)
        .await?
        .ok_or(ApiError::NotFound)?;
    Ok(Json(CapturedDiffResponse { diff_id, content }).into_response())
}

async fn command_output(
    State(state): State<AppState>,
    AxumPath((project_id, thread_id, turn_id, item_id)): AxumPath<(
        ProjectId,
        ThreadId,
        giskard_core::TurnId,
        giskard_core::ItemId,
    )>,
) -> Result<axum::response::Response, ApiError> {
    let output = load_command_output(&state, project_id, thread_id, turn_id, item_id).await?;
    command_output_response(
        output.output,
        output.output_truncated,
        output.original_bytes,
        output.original_lines,
        output.version,
    )
}

struct LoadedCommandOutput {
    output: String,
    output_truncated: bool,
    original_bytes: u64,
    original_lines: u64,
    version: String,
}

async fn load_command_output(
    state: &AppState,
    project_id: ProjectId,
    thread_id: ThreadId,
    turn_id: giskard_core::TurnId,
    item_id: giskard_core::ItemId,
) -> Result<LoadedCommandOutput, ApiError> {
    if state
        .store
        .load_thread(project_id, thread_id)
        .await
        .map_err(|error| ApiError::Internal(error.to_string()))?
        .is_none()
    {
        return Err(ApiError::NotFound);
    }
    let runtime = state
        .registry
        .verified_thread_runtime(project_id, thread_id)
        .await
        .map_err(harness_api_error)?;
    if let crate::thread_runtime::RuntimeCommandOutputLookup::Found(output) =
        runtime.command_output(turn_id, item_id)
    {
        return Ok(LoadedCommandOutput {
            output: output.output,
            output_truncated: output.output_truncated,
            original_bytes: output.original_bytes,
            original_lines: output.original_lines,
            version: output.version,
        });
    }
    let version_permit = runtime.persisted_command_output_version_permit();
    let output = state
        .store
        .load_command_output(project_id, thread_id, turn_id, item_id)
        .await?
        .ok_or(ApiError::NotFound)?;
    if let crate::thread_runtime::RuntimeCommandOutputLookup::Found(output) =
        runtime.command_output(turn_id, item_id)
    {
        return Ok(LoadedCommandOutput {
            output: output.output,
            output_truncated: output.output_truncated,
            original_bytes: output.original_bytes,
            original_lines: output.original_lines,
            version: output.version,
        });
    }
    let version = if let Some(version) = version_permit.version(turn_id, item_id) {
        version
    } else {
        let output = tokio::task::spawn_blocking(move || {
            let version = crate::thread_runtime::command_output_version(&output.output);
            (output, version)
        })
        .await
        .map_err(|error| {
            error!(
                %project_id,
                %thread_id,
                %turn_id,
                %item_id,
                action = "hash_command_output",
                error = %error,
                "command output hashing task failed"
            );
            ApiError::Internal("command output hashing failed".into())
        })?;
        let (loaded, computed) = output;
        if let crate::thread_runtime::RuntimeCommandOutputLookup::Found(output) =
            runtime.command_output(turn_id, item_id)
        {
            return Ok(LoadedCommandOutput {
                output: output.output,
                output_truncated: output.output_truncated,
                original_bytes: output.original_bytes,
                original_lines: output.original_lines,
                version: output.version,
            });
        }
        let version = version_permit
            .cache(turn_id, item_id, computed.clone())
            .unwrap_or(computed);
        return Ok(LoadedCommandOutput {
            output: loaded.output,
            output_truncated: loaded.output_truncated,
            original_bytes: loaded.original_bytes,
            original_lines: loaded.original_lines,
            version,
        });
    };
    Ok(LoadedCommandOutput {
        output: output.output,
        output_truncated: output.output_truncated,
        original_bytes: output.original_bytes,
        original_lines: output.original_lines,
        version,
    })
}

async fn command_output_links(
    State(state): State<AppState>,
    AxumPath((project_id, thread_id, turn_id, item_id)): AxumPath<(
        ProjectId,
        ThreadId,
        giskard_core::TurnId,
        giskard_core::ItemId,
    )>,
    headers: axum::http::HeaderMap,
) -> Result<axum::response::Response, ApiError> {
    // Resolve the entity before its precondition so a caller cannot use status differences to
    // probe command identities it cannot otherwise read.
    let output = load_command_output(&state, project_id, thread_id, turn_id, item_id).await?;
    let version = &output.version;
    let supplied: Vec<_> = headers.get_all("if-output-match").iter().collect();
    if supplied.is_empty() {
        return Ok((
            axum::http::StatusCode::PRECONDITION_REQUIRED,
            "If-Output-Match is required",
        )
            .into_response());
    }
    if supplied.len() != 1 {
        return Err(ApiError::BadRequest(
            "If-Output-Match must have exactly one value".into(),
        ));
    }
    let supplied = supplied[0]
        .to_str()
        .map_err(|_| ApiError::BadRequest("If-Output-Match is not valid ASCII".into()))?;
    if !is_command_output_version(supplied) {
        return Err(ApiError::BadRequest(
            "If-Output-Match must be a quoted sha256_ digest with 64 lowercase hexadecimal characters"
                .into(),
        ));
    }
    if supplied != version {
        return Ok((
            axum::http::StatusCode::PRECONDITION_FAILED,
            "command output changed",
        )
            .into_response());
    }

    let scope = thread_file_scope(&state, project_id, thread_id).await?;
    let output_text = output.output;
    let linkification =
        tokio::task::spawn_blocking(move || crate::linkify::linkify_text(&output_text, &scope))
            .await;
    let links = linkification
        .map_err(|error| {
            error!(
                %project_id,
                %thread_id,
                %turn_id,
                %item_id,
                action = "linkify_command_output",
                error = %error,
                "command output linkification task failed"
            );
            ApiError::Internal("command output linkification failed".into())
        })?
        .into_iter()
        .map(|span| LinkSpanResponse {
            start: span.start,
            end: span.end,
            path: span.path,
            line: span.line,
        })
        .collect();
    Ok(Json(LinkifyResponse { links }).into_response())
}

fn is_command_output_version(value: &str) -> bool {
    let Some(digest) = value
        .strip_prefix("\"sha256_")
        .and_then(|value| value.strip_suffix('"'))
    else {
        return false;
    };
    digest.len() == 64
        && digest
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn command_output_response(
    output: String,
    truncated: bool,
    original_bytes: u64,
    original_lines: u64,
    version: String,
) -> Result<axum::response::Response, ApiError> {
    axum::http::Response::builder()
        .header(
            axum::http::header::CONTENT_TYPE,
            "text/plain; charset=utf-8",
        )
        .header("x-giskard-output-truncated", truncated.to_string())
        .header(
            "x-giskard-output-original-bytes",
            original_bytes.to_string(),
        )
        .header(
            "x-giskard-output-original-lines",
            original_lines.to_string(),
        )
        .header(axum::http::header::ETAG, version)
        .body(axum::body::Body::from(output))
        .map_err(|error| ApiError::Internal(error.to_string()))
}

async fn tool_output(
    State(state): State<AppState>,
    AxumPath((project_id, thread_id, turn_id, item_id)): AxumPath<(
        ProjectId,
        ThreadId,
        giskard_core::TurnId,
        giskard_core::ItemId,
    )>,
) -> Result<axum::response::Response, ApiError> {
    if state
        .store
        .load_thread(project_id, thread_id)
        .await
        .map_err(|error| ApiError::Internal(error.to_string()))?
        .is_none()
    {
        return Err(ApiError::NotFound);
    }
    let runtime = state.registry.thread_runtime(thread_id).await;
    let runtime_output = || match runtime
        .as_ref()
        .map(|runtime| runtime.tool_output(turn_id, item_id))
        .unwrap_or(crate::thread_runtime::RuntimeToolOutputLookup::Missing)
    {
        crate::thread_runtime::RuntimeToolOutputLookup::Found(output) => Some(output),
        crate::thread_runtime::RuntimeToolOutputLookup::Missing => None,
    };
    if let Some(output) = runtime_output() {
        return tool_output_response(output.bytes, output.descriptor.version);
    }
    let persisted = state
        .store
        .load_tool_output(project_id, thread_id, turn_id, item_id)
        .await?;
    if let Some(output) = runtime_output() {
        return tool_output_response(output.bytes, output.descriptor.version);
    }
    let persisted = persisted.ok_or(ApiError::NotFound)?;
    tool_output_response(persisted.bytes, persisted.descriptor.version)
}

fn tool_output_response(
    bytes: Vec<u8>,
    version: String,
) -> Result<axum::response::Response, ApiError> {
    axum::http::Response::builder()
        .header(axum::http::header::CONTENT_TYPE, "application/json")
        .header(axum::http::header::ETAG, version)
        .body(axum::body::Body::from(bytes))
        .map_err(|error| ApiError::Internal(error.to_string()))
}

async fn turn_item(
    State(state): State<AppState>,
    AxumPath((project_id, thread_id, turn_id, item_id)): AxumPath<(
        ProjectId,
        ThreadId,
        giskard_core::TurnId,
        giskard_core::ItemId,
    )>,
) -> Result<Json<WireTurnItem>, ApiError> {
    if state
        .store
        .load_thread(project_id, thread_id)
        .await
        .map_err(|error| ApiError::Internal(error.to_string()))?
        .is_none()
    {
        return Err(ApiError::NotFound);
    }
    let runtime = state.registry.thread_runtime(thread_id).await;
    let live = || {
        runtime
            .as_ref()
            .and_then(|runtime| runtime.live_item(turn_id, item_id))
    };
    if let Some(item) = live() {
        return Ok(Json(wire_turn_item(item)));
    }
    let persisted = state
        .store
        .load_turn_item(project_id, thread_id, turn_id, item_id)
        .await?;
    if let Some(item) = live() {
        return Ok(Json(wire_turn_item(item)));
    }
    let item = persisted.ok_or(ApiError::NotFound)?;
    Ok(Json(WireTurnItem::Completed {
        item: WireItem::from(item),
    }))
}

fn wire_turn_item(item: crate::thread_runtime::LiveItem) -> WireTurnItem {
    match item {
        crate::thread_runtime::LiveItem::Started(item) => {
            WireTurnItem::Started { item: item.into() }
        }
        crate::thread_runtime::LiveItem::Completed {
            item,
            command_output,
            tool_output,
        } => WireTurnItem::Completed {
            item: WireItem::from_item_with_outputs(item, command_output, tool_output),
        },
    }
}

/// One page of a turn's items, oldest first (spec §13.6, LP3): the items a bounded live snapshot
/// left out, served from the runtime while the turn is live and from its payload once persisted.
/// Resolution mirrors [`turn_item`], so a turn committing between the two reads is still found.
async fn turn_items(
    State(state): State<AppState>,
    AxumPath((project_id, thread_id, turn_id)): AxumPath<(
        ProjectId,
        ThreadId,
        giskard_core::TurnId,
    )>,
    Query(query): Query<TurnItemsQuery>,
) -> Result<Json<TurnItemsResponse>, ApiError> {
    use crate::thread_runtime::LiveItemsLookup;

    if state
        .store
        .load_thread(project_id, thread_id)
        .await?
        .is_none()
    {
        return Err(ApiError::NotFound);
    }
    let default_limit = history_limit_or_default(
        &state,
        thread_id,
        "http_turn_items",
        |config| config.history.turn_items,
        100,
    )
    .await;
    let limit = query
        .limit
        .unwrap_or(default_limit)
        .clamp(1, MAX_ITEM_PAGE_ITEMS);
    let before = query.before;
    let not_found = |reason: &'static str| {
        debug!(
            %project_id,
            %thread_id,
            %turn_id,
            before = display_opt(before),
            reason,
            "turn items page not found"
        );
        ApiError::NotFound
    };
    let page = |source: &'static str, items: Vec<WireItem>, has_more: bool| {
        debug!(
            %project_id,
            %thread_id,
            %turn_id,
            source,
            before = display_opt(before),
            returned = items.len(),
            has_more,
            "served turn items page"
        );
        Ok(Json(TurnItemsResponse {
            turn_id,
            items,
            has_more,
        }))
    };

    let runtime = state.registry.thread_runtime(thread_id).await;
    let live = || {
        runtime
            .as_ref()
            .map_or(LiveItemsLookup::NotLive, |runtime| {
                runtime.live_items_page(turn_id, before, limit)
            })
    };
    match live() {
        LiveItemsLookup::Page(live) => return page("live", live.items, live.has_more),
        LiveItemsLookup::UnknownCursor => return Err(not_found("unknown_cursor")),
        LiveItemsLookup::NotLive => {}
    }
    let persisted = state
        .store
        .load_turn_items(project_id, thread_id, turn_id)
        .await?;
    let Some(items) = persisted else {
        // The turn may have gone live after the first look; ask the runtime once more.
        return match live() {
            LiveItemsLookup::Page(live) => page("live", live.items, live.has_more),
            LiveItemsLookup::UnknownCursor => Err(not_found("unknown_cursor")),
            LiveItemsLookup::NotLive => Err(not_found("unknown_turn")),
        };
    };
    let end = match before {
        None => items.len(),
        Some(before) => items
            .iter()
            .position(|item| item.id == before)
            .ok_or_else(|| not_found("unknown_cursor"))?,
    };
    let start = end.saturating_sub(limit);
    let wire = items
        .into_iter()
        .skip(start)
        .take(end - start)
        .map(WireItem::from_persisted_item)
        .collect();
    page("persisted", wire, start > 0)
}

/// Completed transcript pagination is an ordinary authenticated request/response. It deliberately
/// stays outside the ordered WebSocket lane: pages have no ordering relationship with live events.
async fn thread_history(
    State(state): State<AppState>,
    AxumPath((project_id, thread_id)): AxumPath<(ProjectId, ThreadId)>,
    Query(query): Query<HistoryQuery>,
) -> Result<Json<HistoryResponse>, ApiError> {
    if state
        .store
        .load_thread(project_id, thread_id)
        .await?
        .is_none()
    {
        return Err(ApiError::NotFound);
    }
    let default_limit = history_limit_or_default(
        &state,
        thread_id,
        "http_history",
        |config| {
            if query.before.is_some() {
                config.history.page
            } else {
                config.history.initial
            }
        },
        if query.before.is_some() { 50 } else { 5 },
    )
    .await;
    let limit = query
        .limit
        .unwrap_or(default_limit)
        .clamp(1, MAX_HISTORY_PAGE_TURNS);
    let (turns, has_more) = state
        .store
        .load_history(project_id, thread_id, query.before, limit)
        .await?;
    Ok(Json(HistoryResponse {
        thread_id,
        turns: turns.into_iter().map(Into::into).collect(),
        has_more,
    }))
}

pub(crate) struct ReadOnlyProviderContext {
    pub(crate) provider: String,
    pub(crate) configured: bool,
}

/// Best-effort provider context for a read-only warning; `None` when persistence can't be read
/// (the warning then falls back to generic wording rather than failing the whole degrade path).
pub(crate) async fn provider_is_known(
    state: &AppState,
    project_config: &ProjectConfig,
    harness_name: &str,
    config: Option<&Config>,
    provider: &str,
) -> bool {
    if config.is_some_and(|config| config.providers.contains_key(provider)) {
        return true;
    }
    // Bounded, because asking the harness costs more than the answer is worth here. Both registry
    // calls go through `get_or_create_harness`, which will *spawn* one — on a path that exists
    // precisely because a harness just failed, where a spawn that hangs would hold up opening the
    // thread. All this buys is a more precise warning, so it gets a short deadline and gives up.
    const PROBE_TIMEOUT: Duration = Duration::from_secs(2);
    match tokio::time::timeout(
        PROBE_TIMEOUT,
        harness_knows_provider(state, project_config, harness_name, provider),
    )
    .await
    {
        Ok(known) => known,
        Err(_) => {
            warn!(
                project_id = %project_config.id,
                harness = %harness_name,
                %provider,
                action = "provider_is_known",
                timeout_ms = PROBE_TIMEOUT.as_millis() as u64,
                "harness did not answer in time; treating the provider as known"
            );
            true
        }
    }
}

/// The harness half of [`provider_is_known`]: does its provider table list this id?
///
/// Every failure answers "known". This runs to decide whether a warning may accuse the provider,
/// and an accusation made on a failed lookup is worse than a vague message — but the failure is
/// logged, because this is exactly when an operator needs to tell a capabilities failure from a
/// listing failure from a table that answered and omitted the provider.
async fn harness_knows_provider(
    state: &AppState,
    project_config: &ProjectConfig,
    harness_name: &str,
    provider: &str,
) -> bool {
    // The capability gate matters as much as the call: a harness that does not support provider
    // listing may still answer with an empty table, and taking that as gospel would convict every
    // provider — the very accusation this function exists to stop making.
    let harness = match state.registry.harness(project_config, harness_name).await {
        Ok(harness) => harness,
        Err(error) => {
            warn!(
                project_id = %project_config.id,
                harness = %harness_name,
                %provider,
                %error,
                action = "provider_is_known",
                "cannot read harness capabilities; treating the provider as known"
            );
            return true;
        }
    };
    if !harness.capabilities().provider_listing {
        return true;
    }
    match harness.list_providers().await {
        Ok(table) => table.iter().any(|known| known.id == provider),
        Err(error) => {
            warn!(
                project_id = %project_config.id,
                harness = %harness_name,
                %provider,
                %error,
                action = "provider_is_known",
                "harness provider listing failed; treating the provider as known"
            );
            true
        }
    }
}

/// Build the non-fatal warning shown when a thread loads read-only because its harness could not
/// attach: history stays viewable and the model picker is unlocked so the user can reactivate the
/// thread under a configured provider (PS1). Shared by the HTTP `open_thread` handler and the
/// WebSocket subscribe path so both surface the same `thread_read_only` code. The wording is
/// action-first and only claims the provider is missing when config verifiably lacks it — attach
/// failures can also be auth or spawn problems.
pub(crate) fn read_only_info(
    context: Option<&ReadOnlyProviderContext>,
    detail: Option<String>,
    thread_id: ThreadId,
    action: &str,
) -> ErrorInfo {
    let message = match context {
        Some(ctx) if !ctx.configured => format!(
            "Read-only: provider \"{}\" is no longer configured, so this thread's agent could \
             not be started. Pick a model from a configured provider to reactivate the thread.",
            ctx.provider
        ),
        Some(ctx) => format!(
            "Read-only: this thread's agent (provider \"{}\") could not be started. Pick a model \
             from a configured provider to reactivate the thread.",
            ctx.provider
        ),
        None => "Read-only: this thread's agent could not be started. Pick a model from a \
                 configured provider to reactivate the thread."
            .into(),
    };
    ErrorInfo {
        code: "thread_read_only".into(),
        severity: ErrorSeverity::Warning,
        message,
        detail,
        thread_id: Some(thread_id),
        action: Some(action.to_string()),
        request_id: None,
        process_id: None,
    }
}

pub(crate) async fn load_thread(
    state: &AppState,
    thread_id: giskard_core::ids::ThreadId,
) -> Result<(ProjectId, ThreadFile), String> {
    let binding = state
        .registry
        .loaded_thread_binding(thread_id)
        .await
        .ok_or("thread not open")?;
    let project_id = binding.project_id();
    let tf = state
        .store
        .load_thread(project_id, thread_id)
        .await
        .map_err(|e| e.to_string())?
        .ok_or("thread not found")?;
    Ok((project_id, tf))
}

#[derive(Debug)]
pub enum ApiError {
    NotFound,
    BadRequest(String),
    Forbidden(String),
    Conflict(String),
    Unavailable(String),
    Internal(String),
}

impl fmt::Display for ApiError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ApiError::NotFound => write!(f, "not found"),
            ApiError::BadRequest(msg)
            | ApiError::Forbidden(msg)
            | ApiError::Conflict(msg)
            | ApiError::Unavailable(msg)
            | ApiError::Internal(msg) => f.write_str(msg),
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> axum::response::Response {
        let (status, msg, level) = match self {
            ApiError::NotFound => (
                axum::http::StatusCode::NOT_FOUND,
                "not found".into(),
                ApiErrorLogLevel::Debug,
            ),
            ApiError::BadRequest(msg) => (
                axum::http::StatusCode::BAD_REQUEST,
                msg,
                ApiErrorLogLevel::Debug,
            ),
            ApiError::Forbidden(msg) => (
                axum::http::StatusCode::FORBIDDEN,
                msg,
                ApiErrorLogLevel::Debug,
            ),
            ApiError::Conflict(msg) => (
                axum::http::StatusCode::CONFLICT,
                msg,
                ApiErrorLogLevel::Warn,
            ),
            ApiError::Unavailable(msg) => (
                axum::http::StatusCode::SERVICE_UNAVAILABLE,
                msg,
                ApiErrorLogLevel::Warn,
            ),
            ApiError::Internal(msg) => (
                axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                msg,
                ApiErrorLogLevel::Error,
            ),
        };
        log_api_error(status, &msg, level);
        (status, msg).into_response()
    }
}

#[derive(Clone, Copy)]
enum ApiErrorLogLevel {
    Debug,
    Warn,
    Error,
}

fn log_api_error(status: axum::http::StatusCode, message: &str, level: ApiErrorLogLevel) {
    let context = HTTP_REQUEST_CONTEXT.try_with(Clone::clone).ok();
    let method = context.as_ref().map(|context| context.method.as_str());
    let path = context.as_ref().map(|context| context.path.as_str());
    match level {
        ApiErrorLogLevel::Debug => {
            debug!(status = %status.as_u16(), method, path, action = "http_request", message, "HTTP handler returned client error");
        }
        ApiErrorLogLevel::Warn => {
            warn!(status = %status.as_u16(), method, path, action = "http_request", message, "HTTP handler returned conflict");
        }
        ApiErrorLogLevel::Error => {
            error!(status = %status.as_u16(), method, path, action = "http_request", message, "HTTP handler returned internal error");
        }
    }
}

impl From<giskard_core::PersistError> for ApiError {
    fn from(e: giskard_core::PersistError) -> Self {
        match e {
            // Not a server fault: the thread's turns wait for `giskard-admin migrate-storage`, and
            // the message says so.
            giskard_core::PersistError::NeedsMigration { .. } => ApiError::Conflict(e.to_string()),
            e => ApiError::Internal(e.to_string()),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use giskard_core::event::AgentEvent;
    use giskard_core::item::{Item, ItemPayload};
    use giskard_persist::store::ProjectConfig;

    use super::*;
    use crate::HarnessFactory;

    struct FailingFactory;

    #[async_trait::async_trait]
    impl HarnessFactory for FailingFactory {
        async fn create(
            &self,
            _config: &ProjectConfig,
            _harness: &str,
            _bootstrap: giskard_harness::HarnessBootstrap,
        ) -> Result<crate::CreatedHarness, giskard_core::HarnessError> {
            Err(giskard_core::HarnessError::Spawn("unused in test".into()))
        }
    }

    #[tokio::test]
    async fn command_output_response_has_exact_body_and_retention_headers() {
        let response = command_output_response(
            "kept 🙂 output".into(),
            true,
            99_999,
            42,
            crate::thread_runtime::command_output_version("kept 🙂 output"),
        )
        .expect("response");
        assert_eq!(
            response.headers()[axum::http::header::CONTENT_TYPE],
            "text/plain; charset=utf-8"
        );
        assert_eq!(response.headers()["x-giskard-output-truncated"], "true");
        assert_eq!(
            response.headers()["x-giskard-output-original-bytes"],
            "99999"
        );
        assert_eq!(response.headers()["x-giskard-output-original-lines"], "42");
        assert_eq!(
            response.headers()[axum::http::header::ETAG],
            crate::thread_runtime::command_output_version("kept 🙂 output")
        );
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        assert_eq!(body, "kept 🙂 output");
    }

    #[tokio::test]
    async fn tool_output_response_has_exact_json_body_and_etag() {
        let body = br#"{"value":null}"#.to_vec();
        let version = "\"sha256_deadbeef\"".to_string();
        let response = tool_output_response(body.clone(), version.clone()).unwrap();
        assert_eq!(
            response
                .headers()
                .get(axum::http::header::CONTENT_TYPE)
                .unwrap(),
            "application/json"
        );
        assert_eq!(
            response.headers().get(axum::http::header::ETAG).unwrap(),
            version.as_str()
        );
        assert_eq!(
            axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap(),
            body
        );
    }

    #[test]
    fn command_output_version_is_strong_and_content_sensitive() {
        let version = crate::thread_runtime::command_output_version("kept 🙂 output");
        assert!(version.starts_with('"') && version.ends_with('"'));
        assert!(!version.starts_with("W/"));
        assert_ne!(
            version,
            crate::thread_runtime::command_output_version("kept 🙂 output!")
        );
    }

    #[tokio::test]
    async fn command_output_loader_prefers_runtime_output_over_persisted_output() {
        let data_dir = tempfile::TempDir::new().unwrap();
        let workspace = tempfile::TempDir::new().unwrap();
        let store = Arc::new(giskard_persist::PersistStore::new(
            data_dir.path().to_path_buf(),
        ));
        let state = AppState::new(store, Arc::new(FailingFactory), vec![0; 32]);
        let project_id = ProjectId::new();
        let thread_id = ThreadId::new();
        let turn_id = giskard_core::TurnId::new();
        let item_id = giskard_core::ItemId::new();
        state
            .store
            .create_project(
                project_id,
                "runtime precedence",
                &workspace.path().to_string_lossy(),
                "codex",
            )
            .await
            .unwrap();
        let now = chrono::Utc::now();
        let thread = giskard_persist::store::ThreadFile {
            revision: 0,
            version: 1,
            id: thread_id,
            project_id,
            title: "runtime precedence".into(),
            harness_thread_id: format!("native-{thread_id}"),
            harness: "codex".into(),
            parent_thread_id: None,
            spawned_by_turn_id: None,
            kind: giskard_core::ThreadKind::Primary,
            mode: giskard_core::turn::TurnMode::Known(giskard_core::turn::Mode::Build),
            current_model: giskard_core::turn::TurnModel::Known(giskard_core::model::ModelRef {
                provider: "openai".into(),
                model: "gpt-5.5".into(),
                reasoning_effort: None,
            }),
            context_window: 128_000,
            model_context_windows: Default::default(),
            permission_preset: giskard_core::turn::PermissionPreset::AskFirst,
            model_efforts: Default::default(),
            tokens: Default::default(),
            created_at: now,
            updated_at: now,
            archived: false,
            git_workspace: None,
        };
        state.store.save_thread(project_id, &thread).await.unwrap();
        let runtime = state
            .registry
            .verified_thread_runtime(project_id, thread_id)
            .await
            .unwrap();

        let _lease = runtime.reserve_turn_for_test(crate::thread_runtime::TurnReservation {
            project_id,
            harness_thread_id: thread.harness_thread_id.clone(),
            mode: thread.mode,
            model: thread.current_model.clone(),
            context_kind: "test",
        });

        let persisted_item = Item {
            id: item_id,
            harness_item_id: "persisted-command".into(),
            payload: ItemPayload::CommandExecution {
                description: None,
                command: "printf persisted".into(),
                cwd: workspace.path().to_path_buf(),
                output: "persisted output".into(),
                output_truncated: false,
                output_original_bytes: None,
                output_original_lines: None,
                exit_code: Some(0),
                status: Some("completed".into()),
                process_id: None,
                duration_ms: Some(1),
            },
            created_at: now,
        };
        state
            .store
            .append_turn(
                project_id,
                thread_id,
                &giskard_core::turn::Turn {
                    id: turn_id,
                    user_input: giskard_core::user_input::UserInput::text("run"),
                    items: vec![persisted_item],
                    model: thread.current_model.clone(),
                    mode: thread.mode,
                    status: giskard_core::turn::TurnStatus {
                        kind: giskard_core::turn::TurnStatusKind::Completed,
                        message: None,
                    },
                    usage: Default::default(),
                    diffs: vec![],
                    started_at: now,
                    completed_at: Some(now),
                    skipped_records: 0,
                },
            )
            .await
            .unwrap();

        let runtime_event = runtime.normalize_command_output_for_test(AgentEvent::ItemCompleted {
            thread: thread_id,
            turn: turn_id,
            item: Item {
                id: item_id,
                harness_item_id: "runtime-command".into(),
                payload: ItemPayload::CommandExecution {
                    description: None,
                    command: "printf runtime".into(),
                    cwd: workspace.path().to_path_buf(),
                    output: "runtime output".into(),
                    output_truncated: false,
                    output_original_bytes: None,
                    output_original_lines: None,
                    exit_code: Some(0),
                    status: Some("completed".into()),
                    process_id: None,
                    duration_ms: Some(2),
                },
                created_at: now,
            },
        });
        runtime.apply_event_for_test(&runtime_event, true);

        let loaded = load_command_output(&state, project_id, thread_id, turn_id, item_id)
            .await
            .unwrap();
        assert_eq!(loaded.output, "runtime output");
        assert_eq!(
            loaded.version,
            crate::thread_runtime::command_output_version("runtime output")
        );
    }

    /// Builds a real repository with one linked worktree, and hands back the record the deletion
    /// path works from.
    async fn repo_with_worktree(tmp: &std::path::Path) -> ThreadWorktree {
        let repo = tmp.join("repo");
        std::fs::create_dir_all(&repo).unwrap();
        for args in [
            vec!["init", "-q", "-b", "main"],
            vec!["config", "user.email", "t@example.invalid"],
            vec!["config", "user.name", "T"],
            vec!["commit", "-q", "--allow-empty", "-m", "initial"],
        ] {
            let out = std::process::Command::new("git")
                .current_dir(&repo)
                .args(&args)
                .output()
                .expect("run git");
            assert!(out.status.success(), "git {args:?} failed");
        }
        crate::worktree::create(&repo, &tmp.join("wt"), "giskard/worktree-01race")
            .await
            .expect("create worktree")
    }

    /// The impact probe runs earlier in the request than the removal does, so anything written to
    /// the checkout in between is invisible to it — an editor saving, a hook, a shell the user left
    /// open. Passing the user's answer through to `git worktree remove` closes that window: Git
    /// looks again, and on an unforced deletion its refusal is what turns the race into a second
    /// confirmation instead of lost work.
    #[tokio::test]
    async fn an_unforced_removal_refuses_a_checkout_that_went_dirty_after_the_probe() {
        let tmp = tempfile::TempDir::new().unwrap();
        let worktree = repo_with_worktree(tmp.path()).await;
        let thread_id = ThreadId::new();

        // Exactly the race: clean when the impact was measured, dirty by the time removal runs.
        assert_eq!(
            crate::worktree::uncommitted_changes(&worktree)
                .await
                .unwrap(),
            0
        );
        std::fs::write(
            std::path::Path::new(&worktree.path).join("late.txt"),
            "written after the probe\n",
        )
        .unwrap();

        let refused =
            remove_worktree_for_deleted_thread(&worktree, thread_id, "test", /*force*/ false).await;
        assert!(
            refused.is_err(),
            "an unforced removal must not discard work that appeared after the probe"
        );
        assert!(
            std::path::Path::new(&worktree.path)
                .join("late.txt")
                .exists(),
            "the refusal must leave the work where it is"
        );

        // The second confirmation is what actually destroys it, which is the contract the card
        // describes.
        remove_worktree_for_deleted_thread(&worktree, thread_id, "test", /*force*/ true)
            .await
            .expect("a forced removal takes the checkout down");
        assert!(!std::path::Path::new(&worktree.path).exists());
    }

    /// Cleanup is two Git commands and the second can fail after the first has run, leaving the
    /// checkout gone and the branch behind. Nothing persists that half-state, so the retry has to
    /// converge on its own: removal de-registers a vanished checkout, and the branch deletion runs
    /// against the repository, which is still there.
    #[tokio::test]
    async fn cleanup_converges_when_retried_after_a_partial_failure() {
        let tmp = tempfile::TempDir::new().unwrap();
        let worktree = repo_with_worktree(tmp.path()).await;
        let thread_id = ThreadId::new();

        // The state a failed second command leaves: checkout gone, branch still there.
        crate::worktree::remove(&worktree, /*force*/ true)
            .await
            .expect("remove the checkout");
        assert!(!std::path::Path::new(&worktree.path).exists());
        let listed = std::process::Command::new("git")
            .current_dir(&worktree.repo_root)
            .args(["branch", "--list", &worktree.branch])
            .output()
            .expect("run git");
        assert!(
            !String::from_utf8_lossy(&listed.stdout).trim().is_empty(),
            "the fixture must leave the branch behind, or it tests nothing"
        );

        remove_worktree_for_deleted_thread(&worktree, thread_id, "test", /*force*/ false)
            .await
            .expect("a retry must finish the cleanup rather than fail on what is already done");

        let listed = std::process::Command::new("git")
            .current_dir(&worktree.repo_root)
            .args(["branch", "--list", &worktree.branch])
            .output()
            .expect("run git");
        assert!(
            String::from_utf8_lossy(&listed.stdout).trim().is_empty(),
            "the retry left the branch behind"
        );
    }

    fn dir_entry(name: &str, is_dir: bool) -> DirEntry {
        DirEntry {
            name: name.to_string(),
            is_dir,
            size: 0,
            mtime: Utc::now(),
        }
    }

    #[test]
    fn browse_entries_sort_directories_first_then_names() {
        let mut entries = vec![
            dir_entry("zeta.txt", false),
            dir_entry("beta", true),
            dir_entry("Alpha.txt", false),
            dir_entry("Alpha", true),
            dir_entry("alpha", true),
            dir_entry("beta.txt", false),
        ];

        sort_browse_entries(&mut entries);

        let sorted: Vec<_> = entries
            .iter()
            .map(|entry| (entry.name.as_str(), entry.is_dir))
            .collect();
        assert_eq!(
            sorted,
            vec![
                ("Alpha", true),
                ("alpha", true),
                ("beta", true),
                ("Alpha.txt", false),
                ("beta.txt", false),
                ("zeta.txt", false),
            ]
        );
    }

    /// A workspace that isn't a repository is an expected answer, not a failure: `error` stays
    /// empty so clients don't report git's "fatal: not a git repository" as a broken status.
    #[tokio::test]
    async fn non_repository_workspace_reports_no_error() {
        let workspace = tempfile::tempdir().expect("temp workspace");

        let status = git_status_for_workspace(workspace.path()).await;

        assert!(!status.is_repository);
        assert_eq!(status.error, None);
        assert!(!status.dirty);
        assert!(status.files.is_empty());
    }

    /// A repository git refuses to read is degraded, not absent: the reason has to reach the client
    /// so it can say something rather than silently showing nothing.
    #[test]
    fn unreadable_repository_is_reported_as_an_error() {
        let workspace = Path::new("/tmp/example");

        let absent = git_status_failure(
            workspace,
            "fatal: not a git repository (or any of the parent directories): .git",
        );
        let unreadable = git_status_failure(
            workspace,
            "fatal: detected dubious ownership in repository at '/tmp/example'",
        );

        assert_eq!(absent.error, None);
        assert_eq!(
            unreadable.error.as_deref(),
            Some("fatal: detected dubious ownership in repository at '/tmp/example'")
        );
        assert!(!absent.is_repository && !unreadable.is_repository);
    }

    #[test]
    fn parses_the_diff_side_selector() {
        assert!(matches!(GitDiffSide::parse(None), Ok(GitDiffSide::Both)));
        assert!(matches!(
            GitDiffSide::parse(Some("")),
            Ok(GitDiffSide::Both)
        ));
        assert!(matches!(
            GitDiffSide::parse(Some("staged")),
            Ok(GitDiffSide::Staged)
        ));
        assert!(matches!(
            GitDiffSide::parse(Some("unstaged")),
            Ok(GitDiffSide::Unstaged)
        ));
        // An unrecognized side is a client bug, not a silent fallback to the combined diff.
        assert!(GitDiffSide::parse(Some("cached")).is_err());

        assert!(GitDiffSide::Staged.includes_staged() && !GitDiffSide::Staged.includes_unstaged());
        assert!(
            GitDiffSide::Unstaged.includes_unstaged() && !GitDiffSide::Unstaged.includes_staged()
        );
        assert!(GitDiffSide::Both.includes_staged() && GitDiffSide::Both.includes_unstaged());
    }

    #[test]
    fn git_diff_path_rejects_workspace_escape() {
        assert_eq!(
            safe_git_relative_path("src/lib.rs").as_deref(),
            Some("src/lib.rs")
        );
        assert_eq!(
            safe_git_relative_path("./src/lib.rs").as_deref(),
            Some("src/lib.rs")
        );
        assert!(safe_git_relative_path("../secrets").is_none());
        assert!(safe_git_relative_path("/tmp/file").is_none());
        assert!(safe_git_relative_path("").is_none());
    }

    /// The commit a diff is read from is the first argument this module hands git that is neither a
    /// literal nor a path through `safe_git_relative_path`, and git resolves far more than object
    /// names in that position. Anything that is not hex is refused rather than passed through.
    #[test]
    fn git_diff_commit_accepts_only_object_names() {
        assert_eq!(safe_git_sha("dbd4834").as_deref(), Some("dbd4834"));
        assert_eq!(safe_git_sha("  dbd4834  ").as_deref(), Some("dbd4834"));
        assert_eq!(
            safe_git_sha("dbd4834c193c58f2ca8d6a15f24ec57dd0a878a9").as_deref(),
            Some("dbd4834c193c58f2ca8d6a15f24ec57dd0a878a9")
        );
        // Revisions git would happily resolve, and which the UI never produces.
        assert!(safe_git_sha("HEAD").is_none());
        assert!(safe_git_sha("HEAD~3").is_none());
        assert!(safe_git_sha("@{-1}").is_none());
        assert!(safe_git_sha("main@{upstream}").is_none());
        assert!(safe_git_sha("main").is_none());
        // Anything that could reach past the revision into git's own argument list.
        assert!(safe_git_sha("--output=/tmp/x").is_none());
        assert!(safe_git_sha("dbd4834 --").is_none());
        assert!(safe_git_sha("dbd4834;rm -rf /").is_none());
        // Too short to be unambiguous, too long to be an object name, or absent.
        assert!(safe_git_sha("abc").is_none());
        assert!(safe_git_sha(&"a".repeat(41)).is_none());
        assert!(safe_git_sha("").is_none());
    }

    #[test]
    fn thread_title_uses_first_meaningful_prompt_line() {
        let title = thread_title_from_first_prompt(
            r#"
Task:

```rust
fn main() {}
```

- [ ] Fix the OAuth callback regression. Then add tests.
"#,
        );

        assert_eq!(title, "Fix the OAuth callback regression");
    }

    #[test]
    fn thread_title_strips_markdown_prefixes_and_sentence_punctuation() {
        assert_eq!(
            thread_title_from_first_prompt("### Investigate thread title generation! More detail."),
            "Investigate thread title generation"
        );
        assert_eq!(
            thread_title_from_first_prompt("> 1. Revisit creation flow?"),
            "Revisit creation flow"
        );
    }

    #[test]
    fn attachment_title_uses_uploaded_file_name() {
        let title = thread_title_from_attachments(&[
            UserAttachment {
                name: "design.pdf".into(),
                mime_type: "application/pdf".into(),
                size: 4,
                kind: AttachmentKind::File,
                data_base64: "ZmlsZQ==".into(),
            },
            UserAttachment {
                name: "diagram.png".into(),
                mime_type: "image/png".into(),
                size: 5,
                kind: AttachmentKind::Image,
                data_base64: "aW1hZ2U=".into(),
            },
        ]);

        assert_eq!(title, "Attached design.pdf and 1 more");
    }

    #[test]
    fn validates_supported_image_attachment() {
        validate_user_attachments(&[UserAttachment {
            name: "diagram.png".into(),
            mime_type: "image/png".into(),
            size: 68,
            kind: AttachmentKind::Image,
            data_base64: "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=".into(),
        }])
        .unwrap();
    }

    #[test]
    fn rejects_attachment_with_mismatched_size() {
        let err = validate_user_attachments(&[UserAttachment {
            name: "notes.pdf".into(),
            mime_type: "application/pdf".into(),
            size: 999,
            kind: AttachmentKind::File,
            data_base64: "ZmlsZQ==".into(),
        }])
        .unwrap_err();

        assert!(err.to_string().contains("size does not match"));
    }

    #[test]
    fn rejects_image_mime_that_does_not_match_the_bytes() {
        let err = validate_user_attachments(&[UserAttachment {
            name: "diagram.bmp".into(),
            mime_type: "image/bmp".into(),
            size: 68,
            kind: AttachmentKind::Image,
            data_base64: "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=".into(),
        }])
        .unwrap_err();

        assert!(err.to_string().contains("MIME type does not match"));
    }

    #[test]
    fn rejects_malformed_image_bytes() {
        let err = validate_user_attachments(&[UserAttachment {
            name: "diagram.png".into(),
            mime_type: "image/png".into(),
            size: 5,
            kind: AttachmentKind::Image,
            data_base64: "aW1hZ2U=".into(),
        }])
        .unwrap_err();

        assert!(
            err.to_string()
                .contains("does not contain a supported image")
        );
    }

    #[test]
    fn rejects_unbounded_or_control_character_metadata() {
        let long_name = "x".repeat(MAX_ATTACHMENT_NAME_BYTES + 1);
        let err = validate_user_attachments(&[UserAttachment {
            name: long_name,
            mime_type: "application/pdf".into(),
            size: 4,
            kind: AttachmentKind::File,
            data_base64: "ZmlsZQ==".into(),
        }])
        .unwrap_err();
        assert!(err.to_string().contains("name exceeds"));

        let err = validate_user_attachments(&[UserAttachment {
            name: "notes\ninstructions.pdf".into(),
            mime_type: "application/pdf".into(),
            size: 4,
            kind: AttachmentKind::File,
            data_base64: "ZmlsZQ==".into(),
        }])
        .unwrap_err();
        assert!(err.to_string().contains("control characters"));
    }

    #[test]
    fn rejects_attachments_over_total_size_limit() {
        let err = checked_attachment_total(MAX_TOTAL_ATTACHMENT_BYTES - 1, 2).unwrap_err();
        assert!(err.to_string().contains("total limit"));
    }

    #[test]
    fn thread_title_handles_anonymized_real_prompt_shapes() {
        let cases = [
            (
                "Do we have a policy-engine integration test for IP sets and compliance mode?",
                "Do we have a policy-engine integration test",
            ),
            (
                "Let's fix https://tracker.example/browse/BUG-12345",
                "Let's fix BUG-12345",
            ),
            (
                "Let's look at changes between 2026.7.16 and 2026.7.17 for anything which could lead to request bodies not being received by origin under some circumstances",
                "Let's look at changes between 2026.7.16 and 2026.7.17",
            ),
            (
                "In a new branch called user/policy-engine-0.357.0, we need to update policy-engine to that version. But in order to ease future updates, it would be great to produce a skill file in the new .skills directory",
                "In a new branch called user/policy-engine-0.357.0",
            ),
            (
                "I want to investigate a different approach to the FromCatalog / from_catalogs action variant. Right now we need to add a FromCatalog variant when we want a dynamic value based on a catalog item.",
                "investigate a different approach to the FromCatalog",
            ),
            (
                "I want to rework a little bit a few UI things:\n1. on the files changed activity, for files within the project, we should show relative path\n2. we don't seem to have TOML syntax highlighting",
                "rework a little bit a few UI things",
            ),
            (
                "On another Acme IDE instance, I have a case of a broken thread: on load the thread seems to not have an active turn, however sending a message is returning an error saying a turn is already active.",
                "On another Acme IDE instance",
            ),
            (
                "Can you review the last 2 commits of this branch. First one is already on main, its expected",
                "review the last 2 commits of this branch",
            ),
            ("Hello", "Hello"),
        ];

        for (prompt, expected) in cases {
            assert_eq!(
                thread_title_from_first_prompt(prompt),
                expected,
                "prompt: {prompt}"
            );
        }
    }

    #[test]
    fn thread_title_falls_back_for_empty_prompt() {
        assert_eq!(thread_title_from_first_prompt(" \n\t "), "New thread");
    }

    #[test]
    fn thread_title_truncates_at_readable_boundary() {
        let prompt = format!("{} final words", "a".repeat(MAX_THREAD_TITLE_CHARS - 10));
        let title = thread_title_from_first_prompt(&prompt);

        assert!(title.len() <= MAX_THREAD_TITLE_CHARS);
        assert!(!title.ends_with(' '));
        assert!(!title.ends_with('-'));
    }
}
