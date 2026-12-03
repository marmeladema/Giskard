//! Codex CLI harness adapter (spec §4.6).
//!
//! Uses `codex-codes` protocol types and implements the `AgentHarness` trait.
//! All Codex-specific types are confined to this crate and mapped to
//! `giskard-core` types at the boundary.
//!
//! See the crate README for Codex-native identifier scopes, item and process
//! lifecycles, background-command ownership, and termination routing.

mod instance;
#[cfg(test)]
mod log_checks;
mod log_fields;
mod mapping;
mod native_ids;
mod native_routes;
mod queue;
mod rpc;
mod transport;
mod uploads;

use crate::log_fields::display_opt;
use crate::native_ids::NativeThreadId;
use instance::CodexInstance;
use queue::{WorkerQueueKind, WorkerQueueToken, WorkerQueueWatchdog, run_worker_queue_watchdog};
use rpc::{CodexStreamError, codex_request, codex_respond_error_json, codex_respond_json};
use transport::StdioTransport;
use uploads::{cleanup_codex_upload_dir, prepare_user_input_for_codex_uploads};

use std::collections::HashMap;
use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::{Arc, Mutex as StdMutex, MutexGuard as StdMutexGuard, Weak};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::{mpsc, oneshot, watch};
use tracing::{Instrument, debug, error, info, warn};

use giskard_core::approval::ApprovalDecision;
use giskard_core::error::HarnessError;
use giskard_core::event::AgentEvent;
use giskard_core::ids::{
    ApprovalId, InputId, ItemId, ProjectId, ServerRequestId, ThreadId, TurnId,
};
use giskard_core::item::{Item, ItemPayload, SteerFailure, SteerFailureReason};
use giskard_core::mcp::{
    McpAuthStatus, McpConnection, McpConnectionState, McpOauthStart, McpResource,
    McpResourceTemplate, McpServerInfo, McpServerStatus, McpTool,
};
use giskard_core::model::{ModelDescriptor, ModelRef};
use giskard_core::server_request::ServerRequestResponse;
use giskard_core::text::trimmed_non_empty;
use giskard_core::token::TokenUsage;
use giskard_core::turn::{PermissionPreset, TurnOverrides, TurnStatus, TurnStatusKind};
use giskard_core::{AttachmentKind, UserAttachment, UserInput};
use giskard_harness::{
    AgentEventStream, AgentHarness, DiscoveryStream, EnvOverlay, EventLog, HarnessBootstrap,
    HarnessCapabilities, HarnessNotice, HarnessProvider, OpenThreadOptions, ProviderAuth,
    ProviderAuthCommand, ProviderHttpHeaders, ThreadDiscovered, ThreadHandle, ThreadUpdate,
};

use mapping::CodexMapper;

const TURN_FIRST_EVENT_WARN_AFTER: Duration = Duration::from_secs(15);
#[cfg(not(test))]
const CODEX_JSON_RPC_TIMEOUT: Duration = Duration::from_secs(10);
#[cfg(test)]
const CODEX_JSON_RPC_TIMEOUT: Duration = Duration::from_millis(50);
#[cfg(not(test))]
const CODEX_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(10);
#[cfg(test)]
const CODEX_SHUTDOWN_TIMEOUT: Duration = Duration::from_millis(50);
const THREAD_BACKGROUND_TERMINALS_TERMINATE: &str = "thread/backgroundTerminals/terminate";

struct PendingContextRestore {
    thread: ThreadId,
    model: ModelRef,
    sink: giskard_harness::ThreadUpdateSink,
}

struct OpenThreadOutcome {
    handle: ThreadHandle,
    resume_replay_model: Option<ModelRef>,
}

/// Deserialize an optional config value into its concrete default.
///
/// Codex's `config/read` serializes absent optional maps as JSON `null`, while older versions may
/// omit them. Both forms mean the same thing to this normalized compatibility projection.
fn deserialize_null_default<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de> + Default,
{
    Option::<T>::deserialize(deserializer).map(Option::unwrap_or_default)
}

/// The subset of Codex's `ModelProviderInfo` Giskard needs: a name for the picker and the endpoint
/// plus key location for `/v1/models` discovery.
///
/// `experimental_bearer_token` is deliberately not read. Codex discourages it; provider headers
/// must cross this boundary because they affect the request Giskard makes itself, while that
/// bearer token duplicates the existing auth mechanisms.
#[derive(Deserialize)]
struct CodexModelProvider {
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    base_url: Option<String>,
    #[serde(default)]
    env_key: Option<String>,
    /// `[model_providers.<id>.auth]` — a command whose stdout is the provider's bearer token.
    #[serde(default)]
    auth: Option<CodexProviderAuth>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    http_headers: HashMap<String, String>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    env_http_headers: HashMap<String, String>,
}

/// Codex's `ModelProviderAuthInfo`. `refresh_interval_ms` is not read: Giskard reruns the command
/// each time it needs a token rather than caching one (see [`HarnessProvider::resolve_api_key`]),
/// so there is no cached token for an interval to age out.
///
/// Every field is optional even though Codex requires `command`, because this type is only ever
/// deserialized from *Codex's* output and a required field here would make one unfamiliar provider
/// entry fail the whole provider listing. An `auth` table Giskard cannot make sense of is treated
/// as no command auth instead.
#[derive(Debug, Deserialize)]
struct CodexProviderAuth {
    #[serde(default)]
    command: Option<String>,
    #[serde(default)]
    args: Vec<String>,
    #[serde(default)]
    cwd: Option<PathBuf>,
    #[serde(default)]
    timeout_ms: Option<u64>,
}

/// Codex's own default when `[model_providers.<id>.auth] timeout_ms` is unset
/// (`DEFAULT_PROVIDER_AUTH_TIMEOUT_MS`). `config/read` reports the effective config, so the field
/// should always arrive; this covers a Codex that stops serializing its defaults.
const DEFAULT_PROVIDER_AUTH_TIMEOUT_MS: u64 = 5_000;

impl CodexModelProvider {
    /// Codex rejects a provider declaring both `auth` and `env_key`, so at most one arm applies;
    /// preferring `auth` keeps a config Codex would refuse to load from silently authenticating
    /// discovery a different way than turns.
    fn auth(self) -> Option<ProviderAuth> {
        // Codex rejects an empty `auth.command`, so an absent or blank one is not a provider to
        // authenticate by command — fall through rather than queue up a command that cannot run.
        if let Some(auth) = self.auth
            && let Some(command) = non_empty(auth.command)
        {
            return Some(ProviderAuth::Command(ProviderAuthCommand {
                command,
                args: auth.args,
                cwd: auth.cwd,
                timeout: Duration::from_millis(
                    auth.timeout_ms
                        .filter(|ms| *ms > 0)
                        .unwrap_or(DEFAULT_PROVIDER_AUTH_TIMEOUT_MS),
                ),
            }));
        }
        non_empty(self.env_key).map(ProviderAuth::Env)
    }
}

/// Provider ids Codex ships built in. They never appear in the `[model_providers]` table (which
/// only carries user-declared entries), so Giskard would otherwise report a project pinned to
/// `openai` as pointing at an unknown provider. Mirrors `built_in_model_providers` in Codex's
/// `model-provider-info` crate.
const CODEX_BUILT_IN_PROVIDER_IDS: [&str; 5] = [
    "openai",
    "amazon-bedrock",
    "amazon-bedrock-runtime",
    "ollama",
    "lmstudio",
];

struct QueuedHarnessCommand {
    token: WorkerQueueToken,
    command: HarnessCommand,
}

struct QueuedControlCommand {
    token: WorkerQueueToken,
    command: ControlCommand,
}

type CodexRequestFuture =
    Pin<Box<dyn Future<Output = Result<Value, HarnessError>> + Send + 'static>>;

type PendingSteerFuture = Pin<Box<dyn Future<Output = SteerAnswer> + Send + 'static>>;

/// What Codex's answer to `turn/steer` says about a steer (spec SO2). Only a refusal settles it:
/// a queued steer waits for its echo or its turn's end, and so does one whose answer is unclear
/// (the connection failed, or the answer named another turn or did not decode), since Codex may
/// have queued it all the same.
enum SteerAnswer {
    Queued,
    Refused(HarnessError),
    Unclear(HarnessError),
}

/// A steer sent with `turn/steer`, held until its outcome is known (spec SO1–SO2): its echo, its
/// turn's end without one, or a refusal. The `turn/steer` answer only says Codex queued it.
struct PendingSteer {
    token: WorkerQueueToken,
    /// Marked finished when the `turn/steer` answer arrives or the steer settles, whichever is
    /// first, so the queue watchdog never waits on a whole turn.
    token_finished: bool,
    response: oneshot::Sender<Result<(), HarnessError>>,
    thread: ThreadHandle,
    expected_turn: TurnId,
    /// The steer's id, sent as `clientUserMessageId` and echoed as the item's `clientId`.
    input_id: InputId,
    /// What a failed row says.
    text: String,
    native_turn_id: String,
    started_at: Instant,
    /// The `turn/steer` request, until it answers. Not bounded by a timeout: the steer settles by
    /// its echo or its turn's end whether the answer ever comes or not.
    request: Option<PendingSteerFuture>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct ThreadBackgroundTerminalsTerminateParams {
    thread_id: String,
    process_id: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ThreadBackgroundTerminalsTerminateResponse {
    terminated: bool,
}

enum HarnessCommand {
    OpenThread {
        opts: OpenThreadOptions,
        response: oneshot::Sender<Result<ThreadHandle, HarnessError>>,
    },
    StartTurn {
        thread: Box<ThreadHandle>,
        input: UserInput,
        overrides: TurnOverrides,
        response: oneshot::Sender<Result<TurnId, HarnessError>>,
    },
}

enum ControlCommand {
    ClaimNativeThread {
        thread: ThreadId,
        harness_thread_id: String,
        workspace_root: PathBuf,
        response: oneshot::Sender<Result<ThreadHandle, HarnessError>>,
    },
    RespondApproval {
        id: ApprovalId,
        decision: ApprovalDecision,
        response: oneshot::Sender<Result<(), HarnessError>>,
    },
    RespondServerRequest {
        id: ServerRequestId,
        response_payload: ServerRequestResponse,
        response: oneshot::Sender<Result<(), HarnessError>>,
    },
    Interrupt {
        thread: ThreadHandle,
        response: oneshot::Sender<Result<(), HarnessError>>,
    },
    SteerTurn {
        thread: ThreadHandle,
        expected_turn: TurnId,
        input_id: InputId,
        text: String,
        response: oneshot::Sender<Result<(), HarnessError>>,
    },
    TerminateCommand {
        thread: ThreadHandle,
        process_id: String,
        response: oneshot::Sender<Result<(), HarnessError>>,
    },
    CompactThread {
        thread: ThreadHandle,
        response: oneshot::Sender<Result<(), HarnessError>>,
    },
    SetThreadName {
        thread: ThreadHandle,
        name: String,
        response: oneshot::Sender<Result<(), HarnessError>>,
    },
    SetThreadArchived {
        thread: ThreadHandle,
        archived: bool,
        response: oneshot::Sender<Result<(), HarnessError>>,
    },
    DeleteThread {
        thread: ThreadHandle,
        response: oneshot::Sender<Result<(), HarnessError>>,
    },
    ListMcpServers {
        response: oneshot::Sender<Result<Vec<McpServerStatus>, HarnessError>>,
    },
    ReloadMcpServers {
        response: oneshot::Sender<Result<(), HarnessError>>,
    },
    StartMcpOauthLogin {
        name: String,
        response: oneshot::Sender<Result<McpOauthStart, HarnessError>>,
    },
    ListProviders {
        cwd: String,
        response: oneshot::Sender<Result<Vec<HarnessProvider>, HarnessError>>,
    },
    ListModels {
        /// Codex layers config per directory, so the routing provider its catalog belongs to is
        /// only correct when asked for this project's root.
        cwd: String,
        response: oneshot::Sender<Result<Vec<ModelDescriptor>, HarnessError>>,
    },
}

struct WorkerReceivers {
    commands: mpsc::Receiver<QueuedHarnessCommand>,
    controls: mpsc::Receiver<QueuedControlCommand>,
    shutdown: watch::Receiver<bool>,
    done: watch::Sender<bool>,
}

#[derive(Default)]
struct EventLogs(StdMutex<HashMap<ThreadId, Arc<EventLog>>>);

impl Drop for EventLogs {
    fn drop(&mut self) {
        let logs = match self.0.get_mut() {
            Ok(logs) => logs,
            Err(poisoned) => poisoned.into_inner(),
        };
        for log in logs.values() {
            log.close();
        }
    }
}

type SenderMap = Arc<EventLogs>;

#[derive(Debug, Clone, Copy)]
struct CodexOperationContext<'a> {
    action: &'static str,
    project_id: Option<ProjectId>,
    thread_id: Option<ThreadId>,
    turn_id: Option<TurnId>,
    harness_thread_id: Option<&'a str>,
    native_turn_id: Option<&'a str>,
    process_id: Option<&'a str>,
    server: Option<&'a str>,
    request_id: Option<&'a codex_codes::jsonrpc::RequestId>,
}

impl<'a> CodexOperationContext<'a> {
    fn new(action: &'static str) -> Self {
        Self {
            action,
            project_id: None,
            thread_id: None,
            turn_id: None,
            harness_thread_id: None,
            native_turn_id: None,
            process_id: None,
            server: None,
            request_id: None,
        }
    }

    fn for_project(action: &'static str, project_id: ProjectId) -> Self {
        Self::new(action).with_project_id(project_id)
    }

    fn for_thread(action: &'static str, thread: &'a ThreadHandle) -> Self {
        Self::new(action)
            .with_thread_id(thread.thread)
            .with_harness_thread_id(&thread.harness_thread_id)
    }

    fn with_project_id(mut self, project_id: ProjectId) -> Self {
        self.project_id = Some(project_id);
        self
    }

    fn with_thread_id(mut self, thread_id: ThreadId) -> Self {
        self.thread_id = Some(thread_id);
        self
    }

    fn with_giskard_turn_id(mut self, turn_id: TurnId) -> Self {
        self.turn_id = Some(turn_id);
        self
    }

    fn with_harness_thread_id(mut self, harness_thread_id: &'a str) -> Self {
        self.harness_thread_id = Some(harness_thread_id);
        self
    }

    fn with_native_turn_id(mut self, native_turn_id: &'a str) -> Self {
        self.native_turn_id = Some(native_turn_id);
        self
    }

    fn with_process_id(mut self, process_id: &'a str) -> Self {
        self.process_id = Some(process_id);
        self
    }

    fn with_server(mut self, server: &'a str) -> Self {
        self.server = Some(server);
        self
    }

    fn with_request_id(mut self, request_id: &'a codex_codes::jsonrpc::RequestId) -> Self {
        self.request_id = Some(request_id);
        self
    }

    fn log_timeout(self, method: Option<&str>, elapsed: Duration, message: &'static str) {
        warn!(
            action = self.action,
            method = display_opt(method),
            project_id = display_opt(self.project_id),
            thread_id = display_opt(self.thread_id),
            turn_id = display_opt(self.turn_id),
            harness_thread_id = display_opt(self.harness_thread_id),
            native_turn_id = display_opt(self.native_turn_id),
            process_id = display_opt(self.process_id),
            server = display_opt(self.server),
            request_id = display_opt(self.request_id),
            elapsed_ms = elapsed.as_millis(),
            timeout_ms = CODEX_JSON_RPC_TIMEOUT.as_millis(),
            "{message}"
        );
    }
}

#[async_trait]
trait CodexTransport: Send {
    fn start_request_json(&mut self, method: &str, params: serde_json::Value)
    -> CodexRequestFuture;

    async fn request_json(
        &mut self,
        method: &str,
        params: serde_json::Value,
    ) -> Result<serde_json::Value, HarnessError> {
        self.start_request_json(method, params).await
    }

    async fn next_message(
        &mut self,
    ) -> Result<Option<codex_codes::ServerMessage>, CodexStreamError>;

    async fn respond_json(
        &mut self,
        id: codex_codes::jsonrpc::RequestId,
        value: serde_json::Value,
    ) -> Result<(), HarnessError>;

    async fn respond_error_json(
        &mut self,
        id: codex_codes::jsonrpc::RequestId,
        code: i64,
        message: &str,
    ) -> Result<(), HarnessError>;

    async fn shutdown_transport(self) -> Result<(), HarnessError>
    where
        Self: Sized;
}

/// How to launch this instance's app-server (design: *Configuration*).
#[derive(Debug, Clone, Default)]
pub struct CodexLaunchOptions {
    /// Binary path or name. `None` is `codex` on `PATH`, the SDK's default.
    pub command: Option<PathBuf>,
    /// Appended after `app-server --listen stdio://` (`AppServerBuilder::extra_args`).
    pub args: Vec<String>,
    /// Applied on the child over the inherited environment (`AppServerBuilder::envs`).
    pub env: EnvOverlay,
    /// `-c profile=<name>` (`AppServerBuilder::config_override`).
    pub profile: Option<String>,
    /// The project this instance serves. Only reported on the spawn log line.
    pub project_id: Option<ProjectId>,
    /// The `[harnesses.<name>]` declaration this instance comes from. Only reported on the spawn
    /// log line.
    pub declaration: Option<String>,
}

/// The kind-specific keys of a `[harnesses.<name>]` declaration of kind `codex`.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CodexDeclarationOptions {
    #[serde(default)]
    pub profile: Option<String>,
}

impl CodexDeclarationOptions {
    /// Reject values that parse but cannot work. The caller prefixes the declaration's key.
    pub fn validate(&self) -> Result<(), String> {
        if self
            .profile
            .as_deref()
            .is_some_and(|profile| profile.trim().is_empty())
        {
            return Err("`profile` must not be blank; omit the key to use Codex's default".into());
        }
        Ok(())
    }
}

/// Assemble the app-server builder for one instance.
///
/// Order matters only for readability; the SDK places `-c` overrides before the `app-server`
/// subcommand and extra args after `--listen stdio://`, and applies `envs` over the inherited
/// environment, so the precedence is: command, then environment, then the profile override and
/// args.
fn app_server_builder(options: &CodexLaunchOptions) -> codex_codes::AppServerBuilder {
    let mut builder = codex_codes::AppServerBuilder::new();
    if let Some(command) = &options.command {
        builder = builder.command(command);
    }
    builder = builder.envs(
        options
            .env
            .entries()
            .iter()
            .map(|(name, value)| (name, value)),
    );
    if let Some(profile) = &options.profile {
        builder = builder.config_override("profile", profile);
    }
    builder.extra_args(options.args.iter().cloned())
}

/// Codex CLI harness adapter (one app-server process per project).
pub struct CodexHarness {
    /// Kept so `list_providers` can resolve Codex's config for this project's directory: config is
    /// layered per-cwd, so the provider table is only correct when asked for the right root.
    workspace_root: PathBuf,
    /// The running Codex's version, read from the initialize handshake's user agent. Sent as
    /// `client_version` on `/models` discovery so a provider serving Codex's catalog answers
    /// Giskard the way it would answer Codex (§8.3). `None` when the user agent did not parse.
    client_version: Option<String>,
    /// The declaration's environment overlay, set on every provider `list_providers` reports so
    /// discovery resolves keys the way this instance's app-server does.
    env: EnvOverlay,
    cmd_tx: mpsc::Sender<QueuedHarnessCommand>,
    control_tx: mpsc::Sender<QueuedControlCommand>,
    // ENTITY-AUTHORITY-EXCEPTION:
    // Role: Route mapped Codex events to each Giskard thread's harness subscriber.
    // Source of truth: Harness open/resume establishes the retained log used by the adapter.
    // Structural reason: Provider delivery routing belongs in the lower harness crate.
    // Synchronization: The standard mutex protects log lookup, insertion, and removal.
    // Invalidation/removal: Thread close removes and closes a log; harness drop closes the map.
    senders: SenderMap,
    discoveries: Arc<EventLog<ThreadDiscovered>>,
    worker_queue: Arc<WorkerQueueWatchdog>,
    shutdown_tx: watch::Sender<bool>,
    worker_done: watch::Receiver<bool>,
    capabilities: HarnessCapabilities,
}

impl CodexHarness {
    pub async fn start(workspace_root: PathBuf) -> Result<Arc<Self>, HarnessError> {
        Self::start_with_bootstrap(workspace_root, HarnessBootstrap::default()).await
    }

    pub async fn start_with_bootstrap(
        workspace_root: PathBuf,
        bootstrap: HarnessBootstrap,
    ) -> Result<Arc<Self>, HarnessError> {
        Self::launch(workspace_root, CodexLaunchOptions::default(), bootstrap).await
    }

    /// Spawn this instance's app-server with the declaration's launch options.
    pub async fn launch(
        workspace_root: PathBuf,
        options: CodexLaunchOptions,
        bootstrap: HarnessBootstrap,
    ) -> Result<Arc<Self>, HarnessError> {
        let workspace_root = normalize_workspace_root(workspace_root)?;
        // Names only: the overlay's values and the extra args may carry credentials.
        info!(
            action = "start_codex_client",
            project_id = display_opt(options.project_id),
            harness = display_opt(options.declaration.as_deref()),
            workspace_root = %workspace_root.display(),
            command = %options
                .command
                .as_deref()
                .map(|command| command.display().to_string())
                .unwrap_or_else(|| "codex".to_string()),
            profile = display_opt(options.profile.as_deref()),
            extra_args = options.args.len(),
            env_names = ?options.env.names(),
            "spawning Codex app-server"
        );
        let (mut client, client_version) = start_codex_client(app_server_builder(&options)).await?;
        let writable_roots = configured_workspace_write_roots(&mut client, &workspace_root).await;
        Self::spawn_harness(
            client,
            workspace_root,
            writable_roots,
            client_version,
            options.env,
            bootstrap,
        )
    }

    fn spawn_harness<C>(
        client: C,
        workspace_root: PathBuf,
        writable_roots: Vec<PathBuf>,
        client_version: Option<String>,
        env: EnvOverlay,
        bootstrap: HarnessBootstrap,
    ) -> Result<Arc<Self>, HarnessError>
    where
        C: CodexTransport + 'static,
    {
        let (cmd_tx, cmd_rx) = mpsc::channel(64);
        let (control_tx, control_rx) = mpsc::channel(64);
        let senders: SenderMap = Arc::new(EventLogs::default());
        let discoveries = Arc::new(EventLog::new());
        let worker_queue = Arc::new(WorkerQueueWatchdog::new());
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let (worker_done_tx, worker_done) = watch::channel(false);

        let instance = CodexInstance::new(
            client,
            WorkerReceivers {
                commands: cmd_rx,
                controls: control_rx,
                shutdown: shutdown_rx,
                done: worker_done_tx,
            },
            senders.clone(),
            discoveries.clone(),
            worker_queue.clone(),
            workspace_root.clone(),
            writable_roots,
            bootstrap,
        )?;
        let harness = Arc::new(Self {
            workspace_root,
            client_version,
            env,
            cmd_tx,
            control_tx,
            senders,
            discoveries,
            worker_queue: worker_queue.clone(),
            shutdown_tx,
            worker_done,
            capabilities: HarnessCapabilities {
                live_approvals: true,
                plan_build_modes: true,
                per_turn_model: true,
                reasoning_effort: true,
                structured_diffs: true,
                resumable_threads: true,
                model_listing: true,
                provider_listing: true,
                token_usage: true,
                mcp_status: true,
                mcp_reload: true,
                mcp_oauth_login: true,
                context_compaction: true,
                turn_steering: true,
            },
        });

        // Both tasks log for the instance's whole life: they run in the span it was started in.
        tokio::spawn(run_worker_queue_watchdog(Arc::downgrade(&worker_queue)).in_current_span());
        tokio::spawn(instance.run().in_current_span());
        Ok(harness)
    }

    async fn enqueue_command(
        &self,
        action: &'static str,
        command: HarnessCommand,
    ) -> Result<(), HarnessError> {
        let (project_id, thread_id) = match &command {
            HarnessCommand::OpenThread { opts, .. } => (Some(opts.project), Some(opts.thread)),
            HarnessCommand::StartTurn { thread, .. } => (None, Some(thread.thread)),
        };
        let token =
            self.worker_queue
                .enqueue(WorkerQueueKind::Command, action, project_id, thread_id);
        self.cmd_tx
            .send(QueuedHarnessCommand { token, command })
            .await
            .map_err(|_| {
                self.worker_queue.cancel(token);
                HarnessError::Transport("background task closed".into())
            })
    }

    async fn enqueue_control(
        &self,
        action: &'static str,
        command: ControlCommand,
    ) -> Result<(), HarnessError> {
        let thread_id = match &command {
            ControlCommand::ClaimNativeThread { thread, .. } => Some(*thread),
            ControlCommand::Interrupt { thread, .. }
            | ControlCommand::SteerTurn { thread, .. }
            | ControlCommand::TerminateCommand { thread, .. }
            | ControlCommand::CompactThread { thread, .. }
            | ControlCommand::SetThreadName { thread, .. }
            | ControlCommand::SetThreadArchived { thread, .. }
            | ControlCommand::DeleteThread { thread, .. } => Some(thread.thread),
            _ => None,
        };
        let token = self
            .worker_queue
            .enqueue(WorkerQueueKind::Control, action, None, thread_id);
        self.control_tx
            .send(QueuedControlCommand { token, command })
            .await
            .map_err(|_| {
                self.worker_queue.cancel(token);
                HarnessError::Transport("background task closed".into())
            })
    }
}

fn normalize_workspace_root(workspace_root: PathBuf) -> Result<PathBuf, HarnessError> {
    std::path::absolute(&workspace_root).map_err(|error| {
        warn!(
            workspace_root = %workspace_root.display(),
            error = %error,
            "Rejecting Codex project workspace root that could not be made absolute"
        );
        HarnessError::Protocol(format!(
            "could not make Codex project workspace root {} absolute: {error}",
            workspace_root.display()
        ))
    })
}

async fn start_codex_client(
    builder: codex_codes::AppServerBuilder,
) -> Result<(StdioTransport, Option<String>), HarnessError> {
    let mut client = StdioTransport::spawn(builder).await?;
    let response: codex_codes::InitializeResponse = codex_request(
        &mut client,
        CodexOperationContext::new("initialize"),
        codex_codes::protocol::methods::INITIALIZE,
        &build_initialize_params(),
    )
    .await
    .map_err(|e| HarnessError::Spawn(e.to_string()))?;
    client
        .send_notification(codex_codes::protocol::methods::INITIALIZED)
        .await
        .map_err(|e| HarnessError::Spawn(e.to_string()))?;
    let version = check_codex_version(&response.user_agent)?;
    warn_if_codex_is_newer_than_tested(&version);
    Ok((client, Some(version)))
}

/// The oldest Codex release the adapter runs: the first that echoes `clientUserMessageId` back as
/// the `UserMessage` item's `clientId` (codex #24653). Without that echo the browser cannot
/// confirm which of its sends an item answers (spec IN4), so an older Codex is refused at the
/// handshake rather than half-supported.
const MIN_CODEX_VERSION: &str = "0.136.0";

/// Read the running Codex's version out of its `initialize` user agent and refuse one older than
/// [`MIN_CODEX_VERSION`], or one whose version cannot be read.
///
/// The comparison uses the version with any pre-release suffix dropped (see
/// [`codex_version_from_user_agent`]), so `0.136.0-alpha.1` passes. That is accepted: a
/// pre-release that old is not a supported install, and the cost would be pending rows in the
/// browser, never a wrong match.
fn check_codex_version(user_agent: &str) -> Result<String, HarnessError> {
    let version = codex_version_from_user_agent(user_agent);
    let supported = version
        .as_deref()
        .is_some_and(|version| !version_is_newer(MIN_CODEX_VERSION, version));
    match version {
        Some(version) if supported => Ok(version),
        version => {
            warn!(
                action = "start_codex_client",
                user_agent,
                codex_version = display_opt(version.as_deref()),
                minimum = MIN_CODEX_VERSION,
                "refusing a Codex release older than the supported minimum"
            );
            Err(HarnessError::Spawn(match version {
                Some(version) => format!(
                    "Codex {version} is not supported; Giskard needs Codex \
                     {MIN_CODEX_VERSION} or later"
                ),
                None => format!(
                    "could not read a Codex version out of the app-server user agent \
                     {user_agent:?}; Giskard needs Codex {MIN_CODEX_VERSION} or later"
                ),
            }))
        }
    }
}

/// Warn when the running Codex CLI is newer than the release the `codex-codes` bindings were last
/// tested against, which the crate exposes as `version::tested_cli_version()`.
///
/// The bindings' own `check_codex_version` is deliberately not used: it shells out to `codex
/// --version` on `PATH`, ignoring the configured `codex_path`, and reports through the `log` crate,
/// which Giskard does not bridge into `tracing`. Giskard already read the running version out of
/// the initialize user agent, so the comparison costs nothing extra and the warning lands in
/// Giskard's own structured log.
///
/// Drift past the tested release is not fatal — unmapped protocol additions arrive as unknown
/// notifications and requests — but it is the first thing to check when Codex behavior looks
/// truncated, so it is stated once per spawned app-server.
fn warn_if_codex_is_newer_than_tested(version: &str) {
    let tested = codex_codes::version::tested_cli_version();
    if version_is_newer(version, tested) {
        warn!(
            action = "start_codex_client",
            codex_version = version,
            tested_codex_version = tested,
            "running Codex CLI is newer than the release the codex-codes bindings were tested \
             against; protocol additions it makes are not mapped and are reported as unknown \
             notifications and requests"
        );
    }
}

/// Order two `MAJOR.MINOR.PATCH` versions numerically. Anything that does not parse as three
/// numeric components compares as "not newer" so an unreadable version never raises a false alarm.
fn version_is_newer(version: &str, baseline: &str) -> bool {
    fn triple(value: &str) -> Option<(u64, u64, u64)> {
        let mut parts = value.split('.');
        let mut next = || parts.next()?.parse::<u64>().ok();
        let (major, minor, patch) = (next()?, next()?, next()?);
        parts.next().is_none().then_some((major, minor, patch))
    }
    match (triple(version), triple(baseline)) {
        (Some(version), Some(baseline)) => version > baseline,
        _ => false,
    }
}

/// Pull the Codex version out of the user agent the app-server reports at initialize, in the form
/// Codex would send it as `client_version`.
///
/// Codex builds the user agent as `{originator}/{version} ({os}…) …`, so the version is the tail of
/// the first token. This is the only place the running Codex states its own version over the
/// protocol.
///
/// It is **not** used verbatim. The user agent carries the full `CARGO_PKG_VERSION`, while Codex's
/// own `client_version_to_whole` reduces the same version to `MAJOR.MINOR.PATCH` — its doc gives
/// `"1.2.3-alpha.4" -> "1.2.3"`. Forwarding the pre-release suffix would make Giskard ask a
/// provider a question Codex never asks, so the suffix is dropped here to send exactly what Codex
/// sends. Anything that does not reduce to three numeric components yields `None`, and discovery
/// omits the parameter rather than guessing.
fn codex_version_from_user_agent(user_agent: &str) -> Option<String> {
    let (_originator, version) = user_agent.split_whitespace().next()?.rsplit_once('/')?;
    // Pre-release (`-alpha.4`) and build metadata (`+abc`) are both suffixes on the whole version.
    let whole = version
        .split_once(['-', '+'])
        .map_or(version, |(whole, _suffix)| whole);
    let mut parts = whole.split('.');
    let (major, minor, patch) = (parts.next()?, parts.next()?, parts.next()?);
    if parts.next().is_some() {
        return None;
    }
    let numeric = |part: &str| !part.is_empty() && part.bytes().all(|b| b.is_ascii_digit());
    if !numeric(major) || !numeric(minor) || !numeric(patch) {
        return None;
    }
    Some(format!("{major}.{minor}.{patch}"))
}

/// `clientInfo.name` Giskard identifies itself with. Codex makes it the process-wide originator: the
/// `originator` header and first user-agent token on every request it sends upstream, and the
/// `({name}; {version})` user-agent suffix. Naming Codex in it keeps the traffic identifiable as the
/// Codex harness at the network level. It is deliberately not one of the names Codex treats as its
/// own first-party clients (`codex_cli_rs`, `codex-tui`, `codex_vscode`, or a `"Codex "` prefix).
const CODEX_CLIENT_NAME: &str = "codex_giskard_rs";

fn build_initialize_params() -> codex_codes::InitializeParams {
    codex_codes::InitializeParams {
        client_info: codex_codes::ClientInfo {
            name: CODEX_CLIENT_NAME.into(),
            version: env!("CARGO_PKG_VERSION").into(),
            title: Some("Giskard".into()),
        },
        capabilities: Some(codex_codes::InitializeCapabilities {
            experimental_api: Some(true),
            explicit_gateway_oauth: None,
            extensions: None,
            mcp_server_openai_form_elicitation: None,
            opt_out_notification_methods: None,
            request_attestation: None,
            required_human_approval: None,
        }),
    }
}

/// Read Codex's effective config for `cwd`.
///
/// Three callers need it — writable roots, the provider table, and the routing provider — and each
/// was building the same params and naming the same method. `action` distinguishes them in the
/// request log, since a failure means different things to each.
async fn read_codex_config(
    client: &mut dyn CodexTransport,
    cwd: String,
    action: &'static str,
) -> Result<codex_codes::Config, HarnessError> {
    let params = codex_codes::ConfigReadParams {
        include_layers: Some(false),
        cwd: Some(cwd),
    };
    let response: Value = codex_request(
        client,
        CodexOperationContext::new(action),
        "config/read",
        &params,
    )
    .await?;
    decode_codex_config(response, action)
}

fn decode_codex_config(
    response: Value,
    action: &'static str,
) -> Result<codex_codes::Config, HarnessError> {
    match serde_json::from_value::<codex_codes::ConfigReadResponse>(response.clone()) {
        Ok(response) => Ok(response.config),
        Err(typed_error) => {
            #[derive(Deserialize)]
            struct NarrowResponse {
                config: NarrowConfig,
            }

            #[derive(Deserialize)]
            struct NarrowConfig {
                #[serde(default)]
                model_provider: Option<String>,
                #[serde(default)]
                model_providers: Option<Value>,
                #[serde(default)]
                sandbox_workspace_write: Option<codex_codes::SandboxWorkspaceWrite>,
            }

            let narrow: NarrowResponse =
                serde_json::from_value(response).map_err(|narrow_error| {
                    HarnessError::Protocol(format!(
                        "invalid Codex config/read response: typed decode failed: {typed_error}; \
                     compatibility decode failed: {narrow_error}"
                    ))
                })?;
            warn!(
                action,
                error = %typed_error,
                "Codex config/read contained an unsupported modeled field; using the narrow compatibility projection"
            );
            let mut config = codex_codes::Config {
                model_provider: narrow.config.model_provider,
                sandbox_workspace_write: narrow.config.sandbox_workspace_write,
                ..Default::default()
            };
            if let Some(model_providers) = narrow.config.model_providers {
                config
                    .additional
                    .insert("model_providers".into(), model_providers);
            }
            Ok(config)
        }
    }
}

/// Decode the one effective-config table that the generated protocol `Config` deliberately leaves
/// in its flattened `additional` map. Built-in providers are not included in this user table.
fn configured_model_providers(
    config: &codex_codes::Config,
) -> Result<HashMap<String, CodexModelProvider>, HarnessError> {
    let Some(value) = config.additional.get("model_providers") else {
        return Ok(HashMap::new());
    };
    let Value::Object(entries) = value else {
        return Err(HarnessError::Protocol(
            "invalid model_providers table in Codex config/read response: expected an object"
                .into(),
        ));
    };
    let mut providers = HashMap::with_capacity(entries.len());
    for (id, value) in entries {
        match serde_json::from_value(value.clone()) {
            Ok(provider) => {
                providers.insert(id.clone(), provider);
            }
            Err(error) => warn!(
                provider_id = %id,
                error = %error,
                "Skipping malformed provider from Codex config/read response"
            ),
        }
    }
    Ok(providers)
}

async fn configured_workspace_write_roots(
    client: &mut dyn CodexTransport,
    workspace_root: &std::path::Path,
) -> Vec<PathBuf> {
    let response = read_codex_config(
        client,
        workspace_root.to_string_lossy().into_owned(),
        "config_read_workspace_roots",
    )
    .await;

    match response {
        Ok(config) => {
            let mut roots = Vec::new();
            if let Some(sandbox) = config.sandbox_workspace_write {
                for root in sandbox.writable_roots.unwrap_or_default() {
                    let root = PathBuf::from(root);
                    if root.is_absolute() {
                        roots.push(root);
                    } else {
                        warn!(
                            workspace_root = %workspace_root.display(),
                            configured_root = %root.display(),
                            "Ignoring relative Codex configured workspace-write root"
                        );
                    }
                }
            }
            roots.sort();
            roots.dedup();
            roots
        }
        Err(error) => {
            warn!(
                workspace_root = %workspace_root.display(),
                error = %error,
                "Could not read Codex workspace-write roots; omitting configured extra runtime workspace roots"
            );
            Vec::new()
        }
    }
}

#[async_trait]
impl AgentHarness for CodexHarness {
    fn capabilities(&self) -> HarnessCapabilities {
        self.capabilities
    }

    fn client_version(&self) -> Option<String> {
        self.client_version.clone()
    }

    async fn list_models(&self) -> Result<Vec<ModelDescriptor>, HarnessError> {
        let (tx, rx) = oneshot::channel();
        self.enqueue_control(
            "list_models",
            ControlCommand::ListModels {
                cwd: self.workspace_root.to_string_lossy().into_owned(),
                response: tx,
            },
        )
        .await?;
        rx.await
            .map_err(|_| HarnessError::Transport("background task dropped response".into()))?
    }

    async fn list_providers(&self) -> Result<Vec<HarnessProvider>, HarnessError> {
        let (tx, rx) = oneshot::channel();
        self.enqueue_control(
            "list_providers",
            ControlCommand::ListProviders {
                cwd: self.workspace_root.to_string_lossy().into_owned(),
                response: tx,
            },
        )
        .await?;
        let mut providers = rx
            .await
            .map_err(|_| HarnessError::Transport("background task dropped response".into()))??;
        for provider in &mut providers {
            provider.env = self.env.clone();
        }
        Ok(providers)
    }

    async fn list_mcp_servers(
        &self,
        _thread: Option<&ThreadHandle>,
    ) -> Result<Vec<McpServerStatus>, HarnessError> {
        let (tx, rx) = oneshot::channel();
        self.enqueue_control(
            "list_mcp_servers",
            ControlCommand::ListMcpServers { response: tx },
        )
        .await?;
        rx.await
            .map_err(|_| HarnessError::Transport("background task dropped response".into()))?
    }

    async fn reload_mcp_servers(&self) -> Result<(), HarnessError> {
        let (tx, rx) = oneshot::channel();
        self.enqueue_control(
            "reload_mcp_servers",
            ControlCommand::ReloadMcpServers { response: tx },
        )
        .await?;
        rx.await
            .map_err(|_| HarnessError::Transport("background task dropped response".into()))?
    }

    async fn start_mcp_oauth_login(&self, name: &str) -> Result<McpOauthStart, HarnessError> {
        let (tx, rx) = oneshot::channel();
        self.enqueue_control(
            "start_mcp_oauth_login",
            ControlCommand::StartMcpOauthLogin {
                name: name.to_owned(),
                response: tx,
            },
        )
        .await?;
        rx.await
            .map_err(|_| HarnessError::Transport("background task dropped response".into()))?
    }

    async fn open_thread(&self, opts: OpenThreadOptions) -> Result<ThreadHandle, HarnessError> {
        let (tx, rx) = oneshot::channel();
        self.enqueue_command(
            "open_thread",
            HarnessCommand::OpenThread { opts, response: tx },
        )
        .await?;
        rx.await
            .map_err(|_| HarnessError::Transport("background task dropped response".into()))?
    }

    async fn claim_native_thread(
        &self,
        thread: ThreadId,
        harness_thread_id: String,
        workspace_root: PathBuf,
    ) -> Result<ThreadHandle, HarnessError> {
        let (tx, rx) = oneshot::channel();
        self.enqueue_control(
            "claim_native_thread",
            ControlCommand::ClaimNativeThread {
                thread,
                harness_thread_id,
                workspace_root,
                response: tx,
            },
        )
        .await?;
        rx.await
            .map_err(|_| HarnessError::Transport("background task dropped response".into()))?
    }

    async fn start_turn(
        &self,
        thread: &ThreadHandle,
        input: UserInput,
        overrides: TurnOverrides,
    ) -> Result<TurnId, HarnessError> {
        let (tx, rx) = oneshot::channel();
        self.enqueue_command(
            "start_turn",
            HarnessCommand::StartTurn {
                thread: Box::new(thread.clone()),
                input,
                overrides,
                response: tx,
            },
        )
        .await?;
        rx.await
            .map_err(|_| HarnessError::Transport("background task dropped response".into()))?
    }

    fn subscribe(&self, thread: &ThreadHandle) -> AgentEventStream {
        if let Some(log) = sender_for_thread(&self.senders, thread.thread) {
            return AgentEventStream::new(log.reader());
        }
        AgentEventStream::closed()
    }

    fn discoveries(&self) -> DiscoveryStream {
        DiscoveryStream::new(self.discoveries.reader())
    }

    async fn respond_approval(
        &self,
        id: ApprovalId,
        decision: ApprovalDecision,
    ) -> Result<(), HarnessError> {
        let (tx, rx) = oneshot::channel();
        self.enqueue_control(
            "respond_approval",
            ControlCommand::RespondApproval {
                id,
                decision,
                response: tx,
            },
        )
        .await?;
        rx.await
            .map_err(|_| HarnessError::Transport("background task dropped response".into()))?
    }

    async fn respond_server_request(
        &self,
        id: ServerRequestId,
        response_payload: ServerRequestResponse,
    ) -> Result<(), HarnessError> {
        let (tx, rx) = oneshot::channel();
        self.enqueue_control(
            "respond_server_request",
            ControlCommand::RespondServerRequest {
                id,
                response_payload,
                response: tx,
            },
        )
        .await?;
        rx.await
            .map_err(|_| HarnessError::Transport("background task dropped response".into()))?
    }

    async fn interrupt(&self, thread: &ThreadHandle) -> Result<(), HarnessError> {
        let (tx, rx) = oneshot::channel();
        self.enqueue_control(
            "interrupt",
            ControlCommand::Interrupt {
                thread: thread.clone(),
                response: tx,
            },
        )
        .await?;
        rx.await
            .map_err(|_| HarnessError::Transport("background task dropped response".into()))?
    }

    async fn steer_turn(
        &self,
        thread: &ThreadHandle,
        expected_turn: TurnId,
        input_id: InputId,
        text: String,
    ) -> Result<(), HarnessError> {
        let (tx, rx) = oneshot::channel();
        let queued = self
            .enqueue_control(
                "steer_turn",
                ControlCommand::SteerTurn {
                    thread: thread.clone(),
                    expected_turn,
                    input_id,
                    text: text.clone(),
                    response: tx,
                },
            )
            .await;
        let answer = match queued {
            Ok(()) => rx
                .await
                .map_err(|_| HarnessError::Transport("background task dropped response".into())),
            Err(error) => Err(error),
        };
        match answer {
            Ok(result) => result,
            // The worker is gone before it answered, so it wrote no row: the steer still ends
            // with one (spec SO2), `lost`, since it may have reached Codex.
            Err(error) => {
                warn!(
                    action = "steer_turn",
                    thread_id = %thread.thread,
                    harness_thread_id = %thread.harness_thread_id,
                    turn_id = %expected_turn,
                    %input_id,
                    %error,
                    "the Codex worker is gone before it answered the steering input"
                );
                let failure = SteerFailure::new(SteerFailureReason::Lost, Some(error.to_string()));
                emit_failed_steer_row(
                    &self.senders,
                    thread.thread,
                    expected_turn,
                    input_id,
                    &text,
                    failure,
                )
                .await;
                Err(error)
            }
        }
    }

    async fn compact_thread(&self, thread: &ThreadHandle) -> Result<(), HarnessError> {
        let (tx, rx) = oneshot::channel();
        self.enqueue_control(
            "compact_thread",
            ControlCommand::CompactThread {
                thread: thread.clone(),
                response: tx,
            },
        )
        .await?;
        rx.await
            .map_err(|_| HarnessError::Transport("background task dropped response".into()))?
    }

    async fn terminate_command(
        &self,
        thread: &ThreadHandle,
        process_id: &str,
    ) -> Result<(), HarnessError> {
        let (tx, rx) = oneshot::channel();
        self.enqueue_control(
            "terminate_command",
            ControlCommand::TerminateCommand {
                thread: thread.clone(),
                process_id: process_id.to_owned(),
                response: tx,
            },
        )
        .await?;
        rx.await
            .map_err(|_| HarnessError::Transport("background task dropped response".into()))?
    }

    async fn set_thread_name(&self, thread: &ThreadHandle, name: &str) -> Result<(), HarnessError> {
        let (tx, rx) = oneshot::channel();
        self.enqueue_control(
            "set_thread_name",
            ControlCommand::SetThreadName {
                thread: thread.clone(),
                name: name.to_owned(),
                response: tx,
            },
        )
        .await?;
        rx.await
            .map_err(|_| HarnessError::Transport("background task dropped response".into()))?
    }

    async fn set_thread_archived(
        &self,
        thread: &ThreadHandle,
        archived: bool,
    ) -> Result<(), HarnessError> {
        let (tx, rx) = oneshot::channel();
        self.enqueue_control(
            "set_thread_archived",
            ControlCommand::SetThreadArchived {
                thread: thread.clone(),
                archived,
                response: tx,
            },
        )
        .await?;
        rx.await
            .map_err(|_| HarnessError::Transport("background task dropped response".into()))?
    }

    async fn delete_thread(&self, thread: &ThreadHandle) -> Result<(), HarnessError> {
        let (tx, rx) = oneshot::channel();
        self.enqueue_control(
            "delete_thread",
            ControlCommand::DeleteThread {
                thread: thread.clone(),
                response: tx,
            },
        )
        .await?;
        rx.await
            .map_err(|_| HarnessError::Transport("background task dropped response".into()))?
    }

    async fn shutdown(&self) -> Result<(), HarnessError> {
        // This update is synchronous and idempotent. Unlike enqueueing on the bounded control
        // queue, shutdown initiation therefore survives cancellation of this caller.
        self.shutdown_tx.send_replace(true);
        let mut worker_done = self.worker_done.clone();
        while !*worker_done.borrow_and_update() {
            if worker_done.changed().await.is_err() {
                break;
            }
        }
        Ok(())
    }
}

async fn wait_for_shutdown_request(shutdown: &mut watch::Receiver<bool>) {
    if *shutdown.borrow_and_update() {
        return;
    }
    // A closed sender also means the harness owner disappeared, so the worker should tear down.
    let _ = shutdown.changed().await;
}

async fn shutdown_codex_transport<C>(client: C, workspace_root: &std::path::Path)
where
    C: CodexTransport,
{
    let started = Instant::now();
    match tokio::time::timeout(CODEX_SHUTDOWN_TIMEOUT, client.shutdown_transport()).await {
        Ok(Ok(())) => {
            info!(
                action = "shutdown_codex_transport",
                workspace_root = %workspace_root.display(),
                elapsed_ms = started.elapsed().as_millis(),
                "Codex transport shutdown completed"
            );
        }
        Ok(Err(error)) => {
            warn!(
                action = "shutdown_codex_transport",
                workspace_root = %workspace_root.display(),
                error = %error,
                elapsed_ms = started.elapsed().as_millis(),
                "Codex transport shutdown failed"
            );
        }
        Err(_) => {
            warn!(
                action = "shutdown_codex_transport",
                workspace_root = %workspace_root.display(),
                elapsed_ms = started.elapsed().as_millis(),
                timeout_ms = CODEX_SHUTDOWN_TIMEOUT.as_millis(),
                "Codex transport shutdown timed out; dropping transport"
            );
        }
    }
}

#[derive(Debug)]
struct ActiveTurn {
    thread: ThreadHandle,
    acknowledged_turn: TurnId,
    active_turn: Option<TurnId>,
    started_at: Instant,
    saw_server_message: bool,
    warned_no_server_message: bool,
    upload_dir: Option<PathBuf>,
}

impl ActiveTurn {
    fn new(thread: ThreadHandle, acknowledged_turn: TurnId) -> Self {
        Self {
            thread,
            acknowledged_turn,
            active_turn: Some(acknowledged_turn),
            started_at: Instant::now(),
            saw_server_message: false,
            warned_no_server_message: false,
            upload_dir: None,
        }
    }

    fn with_upload_dir(mut self, upload_dir: Option<PathBuf>) -> Self {
        self.upload_dir = upload_dir;
        self
    }

    fn mark_server_message(&mut self) {
        self.saw_server_message = true;
    }

    fn event_is_current_turn(&self, event: &AgentEvent) -> bool {
        event
            .turn()
            .is_none_or(|turn| turn == self.acknowledged_turn)
    }
}

type ActiveTurns = HashMap<ThreadId, ActiveTurn>;

fn active_turn_states(active_turns: &ActiveTurns) -> Vec<String> {
    active_turns
        .values()
        .map(|active| {
            format!(
                "thread_id={},harness_thread_id={},acknowledged_turn={},active_turn={}",
                active.thread.thread,
                active.thread.harness_thread_id,
                active.acknowledged_turn,
                active
                    .active_turn
                    .map_or_else(|| "none".into(), |turn| turn.to_string())
            )
        })
        .collect()
}

struct StartedTurn {
    turn: TurnId,
    upload_dir: Option<PathBuf>,
}

fn fallback_thread(mapper: &CodexMapper, active_turns: &ActiveTurns) -> ThreadId {
    mapper
        .running_command_fallback_thread()
        .or_else(|| {
            (active_turns.len() == 1)
                .then(|| active_turns.keys().next().copied())
                .flatten()
        })
        .unwrap_or_default()
}

fn warn_slow_first_events(active_turns: &mut ActiveTurns) {
    for active in active_turns.values_mut() {
        if !active.saw_server_message
            && !active.warned_no_server_message
            && active.started_at.elapsed() >= TURN_FIRST_EVENT_WARN_AFTER
        {
            active.warned_no_server_message = true;
            warn!(
                thread_id = %active.thread.thread,
                harness_thread_id = %active.thread.harness_thread_id,
                acknowledged_turn = %active.acknowledged_turn,
                active_turn = display_opt(active.active_turn),
                elapsed_ms = active.started_at.elapsed().as_millis(),
                "Codex accepted turn/start but has not emitted a server message yet"
            );
        }
    }
}

fn completed_current_active_turn(
    active_turns: &ActiveTurns,
    event: &AgentEvent,
) -> Option<(ThreadId, TurnId)> {
    let AgentEvent::TurnCompleted { thread, turn, .. } = event else {
        return None;
    };
    let active = active_turns.get(thread)?;
    (*turn == active.acknowledged_turn).then_some((*thread, *turn))
}

async fn timeout_codex_control<T>(
    action: &'static str,
    thread: Option<&ThreadHandle>,
    process_id: Option<&str>,
    native_turn_id: Option<&str>,
    future: impl std::future::Future<Output = Result<T, HarnessError>>,
) -> Result<T, HarnessError> {
    let started = Instant::now();
    let result = future.await;
    if matches!(result, Err(HarnessError::Timeout(_))) {
        warn!(
            thread_id = display_opt(thread.map(|thread| thread.thread)),
            harness_thread_id = display_opt(thread.map(|thread| thread.harness_thread_id.as_str())),
            action,
            process_id = display_opt(process_id),
            native_turn_id = display_opt(native_turn_id),
            elapsed_ms = started.elapsed().as_millis(),
            timeout_ms = CODEX_JSON_RPC_TIMEOUT.as_millis(),
            "Codex control request timed out; worker will resume processing commands"
        );
    }
    result
}

fn observe_pending_context_restore(
    pending: &mut HashMap<NativeThreadId, PendingContextRestore>,
    message: &codex_codes::ServerMessage,
) {
    let codex_codes::ServerMessage::Notification(
        codex_codes::messages::Notification::ThreadTokenUsageUpdated(notification),
    ) = message
    else {
        return;
    };
    if !pending.contains_key(notification.thread_id.as_str()) {
        return;
    }
    if notification.turn_id.is_empty() {
        debug!(harness_thread_id = %notification.thread_id,
            "pending context-window restore ignored usage without a turn id");
        return;
    }
    let Some(reported) = notification.token_usage.model_context_window else {
        debug!(harness_thread_id = %notification.thread_id,
            native_turn_id = %notification.turn_id,
            "pending context-window restore observed usage without a context window");
        return;
    };
    let Ok(context_window) = u32::try_from(reported) else {
        debug!(harness_thread_id = %notification.thread_id,
            native_turn_id = %notification.turn_id, reported,
            "pending context-window restore rejected an out-of-range context window");
        return;
    };
    if context_window == 0 {
        debug!(harness_thread_id = %notification.thread_id,
            native_turn_id = %notification.turn_id,
            "pending context-window restore rejected a zero context window");
        return;
    }
    let Some(restore) = pending.remove(notification.thread_id.as_str()) else {
        return;
    };
    let update = ThreadUpdate::ContextWindowRestored {
        model: restore.model,
        context_window,
    };
    if restore.sink.send(update).is_err() {
        warn!(
            action = "forward_resumed_context_window",
            thread_id = %restore.thread,
            harness_thread_id = %notification.thread_id,
            native_turn_id = %notification.turn_id,
            cause = "thread update receiver closed",
            "failed to forward resumed context window"
        );
    }
}

struct OpenedNativeThread {
    harness_thread_id: String,
    model: Option<giskard_core::model::ModelRef>,
    agent_name: Option<String>,
    parent_harness_thread_id: Option<String>,
}

/// The model/provider a `thread/start` / `thread/resume` response reports as effective. Codex can
/// intentionally ignore resume overrides for an already-loaded thread while still answering
/// success, so callers switching providers must compare this against what they requested (see
/// `specs/model-provider-switching-analysis.md`). Empty response fields (older servers) yield
/// `None`.
///
/// `reasoning_effort` is the thread's, so a reported one wins over the request: `thread/resume`
/// answers with the effort the thread is actually on, and an import names no effort at all.
/// `thread/start` does not report one, and there the request is the only source.
fn effective_model(
    model: &str,
    model_provider: &str,
    reported_effort: Option<giskard_core::model::Effort>,
    requested: Option<&giskard_core::model::ModelRef>,
    context: CodexOperationContext<'_>,
    reported_harness_thread_id: &str,
) -> Option<giskard_core::model::ModelRef> {
    if model.is_empty() || model_provider.is_empty() {
        // An import has no requested model to fall back on, so this is the difference between a
        // thread whose model Codex declined to report and one Giskard dropped on the floor. The
        // caller turns it into a refusal; without this the refusal has no cause attached.
        warn!(
            model_empty = model.is_empty(),
            model_provider_empty = model_provider.is_empty(),
            requested = display_opt(requested.map(giskard_core::model::ModelRef::key)),
            action = context.action,
            project_id = display_opt(context.project_id),
            thread_id = display_opt(context.thread_id),
            harness_thread_id = reported_harness_thread_id,
            "Codex reported no effective model for the opened thread"
        );
        return None;
    }
    Some(giskard_core::model::ModelRef {
        provider: model_provider.to_string(),
        model: model.to_string(),
        reasoning_effort: reported_effort
            .or_else(|| requested.and_then(|r| r.reasoning_effort.clone())),
    })
}

async fn resume_thread(
    client: &mut dyn CodexTransport,
    context: CodexOperationContext<'_>,
    resume_id: &str,
    cwd: &str,
    model: &giskard_core::model::ModelRef,
) -> Result<OpenedNativeThread, HarnessError> {
    let params = codex_codes::ThreadResumeParams {
        thread_id: resume_id.to_owned(),
        cwd: Some(cwd.to_owned()),
        model: Some(model.model.clone()),
        model_provider: Some(model.provider.clone()),
        exclude_turns: Some(true),
        // A resumed session's config comes from these params, so the instructions are sent again
        // here or a thread reopened after a restart would run without them.
        developer_instructions: Some(giskard_harness::GISKARD_FRONTEND_INSTRUCTIONS.to_owned()),
        ..Default::default()
    };
    let resp: codex_codes::ThreadResumeResponse = codex_request(
        client,
        context,
        codex_codes::protocol::methods::THREAD_RESUME,
        &params,
    )
    .await?;
    let resumed = effective_model(
        &resp.model,
        &resp.model_provider,
        resp.reasoning_effort
            .as_ref()
            .map(|effort| giskard_core::model::Effort::new(effort.0.clone())),
        Some(model),
        context,
        &resp.thread.id,
    );
    Ok(OpenedNativeThread {
        harness_thread_id: resp.thread.id,
        model: resumed,
        agent_name: resp
            .thread
            .agent_nickname
            .as_deref()
            .and_then(trimmed_non_empty)
            .map(ToOwned::to_owned),
        parent_harness_thread_id: resp
            .thread
            .parent_thread_id
            .as_deref()
            .and_then(trimmed_non_empty)
            .map(ToOwned::to_owned),
    })
}

async fn start_thread(
    client: &mut dyn CodexTransport,
    context: CodexOperationContext<'_>,
    cwd: &str,
    initial_model: &giskard_core::model::ModelRef,
) -> Result<OpenedNativeThread, HarnessError> {
    let params = codex_codes::ThreadStartParams {
        cwd: Some(cwd.to_owned()),
        model: Some(initial_model.model.clone()),
        model_provider: Some(initial_model.provider.clone()),
        // `developerInstructions` adds to Codex's base prompt; `baseInstructions` would replace it.
        developer_instructions: Some(giskard_harness::GISKARD_FRONTEND_INSTRUCTIONS.to_owned()),
        ..Default::default()
    };
    let resp: codex_codes::ThreadStartResponse = codex_request(
        client,
        context,
        codex_codes::protocol::methods::THREAD_START,
        &params,
    )
    .await?;
    let started = effective_model(
        &resp.model,
        &resp.model_provider,
        None,
        Some(initial_model),
        context,
        &resp.thread.id,
    );
    Ok(OpenedNativeThread {
        harness_thread_id: resp.thread.id,
        model: started,
        agent_name: resp
            .thread
            .agent_nickname
            .as_deref()
            .and_then(trimmed_non_empty)
            .map(ToOwned::to_owned),
        parent_harness_thread_id: resp
            .thread
            .parent_thread_id
            .as_deref()
            .and_then(trimmed_non_empty)
            .map(ToOwned::to_owned),
    })
}

async fn handle_start_turn(
    client: &mut dyn CodexTransport,
    mapper: &mut CodexMapper,
    thread: &ThreadHandle,
    input: &UserInput,
    overrides: &TurnOverrides,
    writable_roots: &[PathBuf],
) -> Result<StartedTurn, HarnessError> {
    let prepared = prepare_user_input_for_codex_uploads(client, thread, input).await?;
    // The upload rewrite builds a new input, so the id is read from the one Giskard submitted.
    let params = match build_turn_start_params(
        thread,
        &prepared.input,
        input.input_id(),
        overrides,
        writable_roots,
    ) {
        Ok(params) => params,
        Err(error) => {
            cleanup_codex_upload_dir(client, thread, prepared.upload_dir.as_ref()).await;
            return Err(error);
        }
    };
    let resp: codex_codes::TurnStartResponse = match codex_request(
        client,
        CodexOperationContext::for_thread("turn_start", thread),
        codex_codes::protocol::methods::TURN_START,
        &params,
    )
    .await
    {
        Ok(response) => response,
        Err(error) => {
            cleanup_codex_upload_dir(client, thread, prepared.upload_dir.as_ref()).await;
            return Err(error);
        }
    };

    let turn = if let Some(model) = overrides.model.clone() {
        mapper.register_active_turn_with_model(thread.thread, &resp.turn.id, model)
    } else {
        mapper.register_active_turn(thread.thread, &resp.turn.id)
    };
    match turn {
        Some(turn) => Ok(StartedTurn {
            turn,
            upload_dir: prepared.upload_dir,
        }),
        None => {
            cleanup_codex_upload_dir(client, thread, prepared.upload_dir.as_ref()).await;
            Err(HarnessError::Protocol(
                "turn/start response did not include a turn id".into(),
            ))
        }
    }
}
/// `input_id` is the id of the input Giskard submitted, sent as `clientUserMessageId` so Codex
/// echoes it as the `UserMessage` item's `clientId` (spec IN4). It is passed apart from `input`
/// because `input` may be the upload-rewritten copy.
fn build_turn_start_params(
    thread: &ThreadHandle,
    input: &UserInput,
    input_id: Option<InputId>,
    overrides: &TurnOverrides,
    configured_writable_roots: &[PathBuf],
) -> Result<serde_json::Value, HarnessError> {
    let codex_input = mapping::map_user_input(input);
    let codex_approval_policy =
        mapping::map_permission_preset_to_codex_approval(overrides.permission_preset);
    let permissions =
        mapping::map_permission_preset_to_codex_permissions(overrides.permission_preset);
    let effort = overrides
        .model
        .as_ref()
        .and_then(|m| m.reasoning_effort.clone())
        .map(mapping::map_effort);

    let mut params = serde_json::json!({
        "threadId": thread.harness_thread_id,
        "input": codex_input,
        "approvalPolicy": codex_approval_policy,
        "permissions": permissions,
    });
    let Some(map) = params.as_object_mut() else {
        return Err(HarnessError::Protocol(
            "turn/start params must serialize as an object".into(),
        ));
    };

    if let Some(input_id) = input_id {
        map.insert(
            "clientUserMessageId".into(),
            serde_json::json!(input_id.to_string()),
        );
    }

    if overrides.permission_preset == PermissionPreset::AutoApprove {
        map.insert(
            "runtimeWorkspaceRoots".into(),
            serde_json::to_value(runtime_workspace_roots(thread, configured_writable_roots))
                .map_err(|error| HarnessError::Protocol(error.to_string()))?,
        );
    }

    if let Some(model) = overrides.model.as_ref() {
        map.insert("model".into(), serde_json::json!(model.model));
        if let Some(effort) = effort.as_ref() {
            map.insert("effort".into(), serde_json::json!(effort));
        }
        map.insert(
            "collaborationMode".into(),
            serde_json::json!({
                "mode": mapping::map_mode_to_collaboration_mode(overrides.mode),
                "settings": {
                    "model": model.model,
                    "reasoning_effort": effort,
                    "developer_instructions": null,
                }
            }),
        );
    }

    Ok(params)
}

fn runtime_workspace_roots(
    thread: &ThreadHandle,
    configured_writable_roots: &[PathBuf],
) -> Vec<PathBuf> {
    let mut roots = Vec::with_capacity(configured_writable_roots.len() + 1);
    roots.push(thread.workspace_root.clone());
    roots.extend(configured_writable_roots.iter().cloned());
    roots.sort();
    roots.dedup();
    roots
}

async fn broadcast_event<F: FnOnce() -> AgentEvent>(senders: &SenderMap, thread: ThreadId, f: F) {
    let log = sender_for_thread(senders, thread);
    if let Some(log) = log {
        let event = f();
        let event_kind = event.kind();
        if !log.append(event) {
            debug!(%thread, event_kind, "Codex event log was closed; dropping event");
        }
    }
}

fn lock_senders(senders: &SenderMap) -> StdMutexGuard<'_, HashMap<ThreadId, Arc<EventLog>>> {
    match senders.0.lock() {
        Ok(guard) => guard,
        Err(poisoned) => {
            warn!("Codex sender map lock was poisoned; recovering sender state");
            poisoned.into_inner()
        }
    }
}

fn sender_for_thread(senders: &SenderMap, thread: ThreadId) -> Option<Arc<EventLog>> {
    lock_senders(senders).get(&thread).cloned()
}

async fn respond_unroutable_server_request(
    client: &mut dyn CodexTransport,
    id: &codex_codes::jsonrpc::RequestId,
    request: &codex_codes::messages::ServerRequest,
) {
    let message = "Giskard cannot route this Codex server request to a known thread.";
    let context =
        CodexOperationContext::new("reject_unroutable_server_request").with_request_id(id);
    if let Err(error) = codex_respond_error_json(client, context, id.clone(), -32000, message).await
    {
        let (harness_thread_id, native_turn_id) = server_request_native_scope(request);
        warn!(
            action = "reject_unroutable_server_request",
            method = request.method(),
            request_id = %id,
            harness_thread_id = display_opt(harness_thread_id.as_deref()),
            native_turn_id = display_opt(native_turn_id.as_deref()),
            error = %error,
            "failed to reject unroutable Codex server request"
        );
    } else {
        let (harness_thread_id, native_turn_id) = server_request_native_scope(request);
        warn!(
            action = "reject_unroutable_server_request",
            method = request.method(),
            request_id = %id,
            harness_thread_id = display_opt(harness_thread_id.as_deref()),
            native_turn_id = display_opt(native_turn_id.as_deref()),
            "rejected unroutable Codex server request"
        );
    }
}

fn server_request_native_scope(
    request: &codex_codes::messages::ServerRequest,
) -> (Option<String>, Option<String>) {
    use codex_codes::messages::ServerRequest;
    match request {
        ServerRequest::CmdExecApproval(params) => {
            (Some(params.thread_id.clone()), Some(params.turn_id.clone()))
        }
        ServerRequest::FileChangeApproval(params) => {
            (Some(params.thread_id.clone()), Some(params.turn_id.clone()))
        }
        ServerRequest::ToolRequestUserInput(params) => {
            (Some(params.thread_id.clone()), Some(params.turn_id.clone()))
        }
        ServerRequest::PermissionsRequestApproval(params) => {
            (Some(params.thread_id.clone()), Some(params.turn_id.clone()))
        }
        ServerRequest::ItemToolCall(params) => {
            (Some(params.thread_id.clone()), Some(params.turn_id.clone()))
        }
        ServerRequest::ApplyPatchApproval(params) => (Some(params.conversation_id.0.clone()), None),
        ServerRequest::ExecCommandApproval(params) => {
            (Some(params.conversation_id.0.clone()), None)
        }
        ServerRequest::Unknown { params, .. } => {
            let string_at = |key: &str| {
                params
                    .as_ref()
                    .and_then(|value| value.get(key))
                    .and_then(serde_json::Value::as_str)
                    .map(ToOwned::to_owned)
            };
            (string_at("threadId"), string_at("turnId"))
        }
        ServerRequest::McpServerElicitationRequest(_)
        | ServerRequest::ChatgptAuthTokensRefresh(_)
        | ServerRequest::AttestationGenerate(_) => (None, None),
    }
}

#[cfg(test)]
fn event_belongs_to_stream(stream_thread: ThreadId, event: &AgentEvent) -> bool {
    event.thread_id() == stream_thread
}

#[cfg(test)]
fn event_belongs_to_current_turn(
    stream_thread: ThreadId,
    current_turn: TurnId,
    event: &AgentEvent,
) -> bool {
    event_belongs_to_stream(stream_thread, event)
        && event.turn().is_none_or(|turn| turn == current_turn)
}

#[cfg(test)]
fn event_completes_stream(
    stream_thread: ThreadId,
    current_turn: TurnId,
    event: &AgentEvent,
) -> bool {
    event_belongs_to_stream(stream_thread, event)
        && matches!(event, AgentEvent::TurnCompleted { turn, .. } if *turn == current_turn)
}

async fn emit_incomplete_turn(
    senders: &SenderMap,
    thread: ThreadId,
    turn: Option<TurnId>,
    message: impl Into<String>,
) {
    let message = message.into();
    if let Some(turn) = turn {
        let _ = broadcast_event(senders, thread, || AgentEvent::TurnCompleted {
            thread,
            turn,
            usage: TokenUsage::default(),
            status: TurnStatus {
                kind: TurnStatusKind::Failed,
                message: Some(message),
            },
        })
        .await;
    } else {
        let _ = broadcast_event(senders, thread, || AgentEvent::Error {
            thread,
            turn: None,
            error: HarnessError::Transport(message),
        })
        .await;
    }
}

async fn emit_incomplete_active_turns(
    senders: &SenderMap,
    mapper: &mut CodexMapper,
    active_turns: &mut ActiveTurns,
    message: impl Into<String>,
) {
    let message = message.into();
    let turns: Vec<(ThreadId, Option<TurnId>)> = active_turns
        .iter()
        .map(|(thread, active)| (*thread, active.active_turn))
        .collect();
    for (thread, turn) in turns {
        emit_incomplete_turn(senders, thread, turn, message.clone()).await;
        mapper.clear_active_turn(thread);
    }
    active_turns.clear();
}

async fn emit_fatal_turn_completion(
    senders: &SenderMap,
    thread: ThreadId,
    turn: Option<TurnId>,
    message: impl Into<String>,
) -> bool {
    let message = message.into();
    let Some(turn) = turn else {
        warn!(
            %thread,
            error = %message,
            "fatal Codex error notification arrived without an active turn; not synthesizing turn completion"
        );
        return false;
    };

    warn!(
        %thread,
        %turn,
        error = %message,
        "synthesizing failed turn completion from fatal Codex error notification"
    );
    let _ = broadcast_event(senders, thread, || AgentEvent::TurnCompleted {
        thread,
        turn,
        usage: TokenUsage::default(),
        status: TurnStatus {
            kind: TurnStatusKind::Failed,
            message: Some(message),
        },
    })
    .await;
    true
}

async fn handle_respond_approval(
    client: &mut dyn CodexTransport,
    mapper: &mut CodexMapper,
    id: &ApprovalId,
    decision: &ApprovalDecision,
) -> Result<(), HarnessError> {
    let prepared = mapper
        .prepare_approval_response(id, decision)
        .map_err(HarnessError::Protocol)?;
    write_prepared_approval(client, &prepared).await?;
    if !mapper.commit_approval_response(&prepared) {
        let (owner, request_id) = match &prepared.response {
            mapping::ApprovalResponse::Result {
                request_id, owner, ..
            }
            | mapping::ApprovalResponse::Error {
                request_id, owner, ..
            } => (*owner, request_id),
        };
        error!(
            approval_id = %prepared.approval_id,
            native_request_id = %request_id,
            thread_id = %owner.thread,
            turn_id = %owner.turn,
            "approval response was written but its exact pending correlation was missing"
        );
    }
    Ok(())
}

async fn write_prepared_approval(
    client: &mut dyn CodexTransport,
    prepared: &mapping::PreparedApprovalResponse,
) -> Result<(), HarnessError> {
    match &prepared.response {
        mapping::ApprovalResponse::Result {
            request_id,
            owner,
            value,
        } => {
            codex_respond_json(
                client,
                CodexOperationContext::new("respond_approval")
                    .with_thread_id(owner.thread)
                    .with_giskard_turn_id(owner.turn)
                    .with_request_id(request_id),
                request_id.clone(),
                value.clone(),
            )
            .await
        }
        mapping::ApprovalResponse::Error {
            request_id,
            owner,
            code,
            message,
        } => {
            codex_respond_error_json(
                client,
                CodexOperationContext::new("respond_approval")
                    .with_thread_id(owner.thread)
                    .with_giskard_turn_id(owner.turn)
                    .with_request_id(request_id),
                request_id.clone(),
                *code,
                message,
            )
            .await
        }
    }
}

async fn handle_respond_server_request(
    client: &mut dyn CodexTransport,
    mapper: &mut CodexMapper,
    senders: &SenderMap,
    id: &ServerRequestId,
    response: ServerRequestResponse,
) -> Result<(), HarnessError> {
    let pending = mapper
        .pending_server_request(id)
        .map_err(HarnessError::Protocol)?;
    let request_id = pending.request_id.clone();
    let context = CodexOperationContext::new("respond_server_request")
        .with_thread_id(pending.thread)
        .with_request_id(&request_id);
    match response {
        ServerRequestResponse::Result { value } => {
            codex_respond_json(client, context, request_id.clone(), value).await?
        }
        ServerRequestResponse::Error { code, message } => {
            codex_respond_error_json(client, context, request_id.clone(), code, &message).await?
        }
    }
    if !mapper.resolve_server_request(id, &request_id) {
        error!(
            request_id = %id,
            native_request_id = %request_id,
            thread_id = %pending.thread,
            "server response was written but its exact pending correlation was missing"
        );
    }
    let thread = pending.thread;
    let turn = pending.turn;
    let request_id = id.clone();
    let _ = broadcast_event(senders, thread, || AgentEvent::ServerRequestResolved {
        thread,
        turn,
        request_id,
    })
    .await;
    Ok(())
}

async fn reject_pending_requests_for_interrupted_thread(
    client: &mut dyn CodexTransport,
    mapper: &mut CodexMapper,
    senders: &SenderMap,
    thread: ThreadId,
) {
    let approval_ids = mapper.pending_approval_ids_for_thread(thread);
    let server_request_ids = mapper.pending_server_request_ids_for_thread(thread);

    if approval_ids.is_empty() && server_request_ids.is_empty() {
        debug!(
            %thread,
            "interrupt accepted with no pending Codex approval/server request to reject"
        );
        return;
    }

    for approval_id in approval_ids {
        let prepared = match mapper
            .prepare_approval_response(&approval_id, &ApprovalDecision::Cancel)
        {
            Ok(prepared) => prepared,
            Err(error) => {
                warn!(%thread, request_id = %approval_id, %error, "failed to prepare pending approval cancellation after interrupt");
                continue;
            }
        };
        if let Err(error) = write_prepared_approval(client, &prepared).await {
            let discarded = mapper.discard_approval_response(&prepared);
            warn!(
                %thread,
                request_id = %approval_id,
                native_request_id = %prepared.request_id(),
                discarded,
                %error,
                "failed to cancel pending approval after interrupt"
            );
        } else if !mapper.commit_approval_response(&prepared) {
            error!(
                %thread,
                request_id = %approval_id,
                native_request_id = %prepared.request_id(),
                "approval cancellation was written but its exact pending correlation was missing"
            );
        }
    }

    for server_request_id in server_request_ids {
        let response = ServerRequestResponse::Error {
            code: -32000,
            message: "Turn interrupted before this server request was answered.".into(),
        };
        if let Err(error) =
            handle_respond_server_request(client, mapper, senders, &server_request_id, response)
                .await
        {
            warn!(
                %thread,
                request_id = %server_request_id,
                %error,
                "failed to reject pending server request after interrupt"
            );
        }
    }
}

async fn handle_interrupt(
    client: &mut dyn CodexTransport,
    mapper: &CodexMapper,
    thread: &ThreadHandle,
) -> Result<(), HarnessError> {
    let native_turn_id = mapper
        .active_native_turn_for_thread(thread.thread)
        .ok_or_else(|| HarnessError::Unsupported("no active Codex turn to interrupt".into()))?;
    handle_interrupt_turn(
        client,
        CodexOperationContext::for_thread("interrupt", thread).with_native_turn_id(native_turn_id),
        &thread.harness_thread_id,
        native_turn_id,
    )
    .await
}

fn start_steer_request(
    client: &mut dyn CodexTransport,
    thread: &ThreadHandle,
    native_turn_id: &str,
    input_id: InputId,
    text: &str,
) -> Result<PendingSteerFuture, HarnessError> {
    let params = codex_codes::TurnSteerParams {
        thread_id: thread.harness_thread_id.clone(),
        expected_turn_id: native_turn_id.to_owned(),
        client_user_message_id: Some(input_id.to_string()),
        input: vec![codex_codes::UserInput::Text {
            text: text.to_owned(),
            text_elements: None,
        }],
    };
    let params =
        serde_json::to_value(params).map_err(|error| HarnessError::Protocol(error.to_string()))?;
    let request = client.start_request_json(codex_codes::protocol::methods::TURN_STEER, params);
    let expected_native_turn_id = native_turn_id.to_owned();
    Ok(Box::pin(async move {
        let response = match request.await {
            Ok(response) => response,
            Err(error) if transport::is_json_rpc_error_response(&error) => {
                return SteerAnswer::Refused(error);
            }
            Err(error) => return SteerAnswer::Unclear(error),
        };
        let response: codex_codes::TurnSteerResponse = match serde_json::from_value(response) {
            Ok(response) => response,
            Err(error) => return SteerAnswer::Unclear(HarnessError::Protocol(error.to_string())),
        };
        if response.turn_id != expected_native_turn_id {
            return SteerAnswer::Unclear(HarnessError::Protocol(format!(
                "turn/steer response named native turn {:?}, expected {:?}",
                response.turn_id, expected_native_turn_id
            )));
        }
        SteerAnswer::Queued
    }))
}

/// The first `turn/steer` answer to arrive among the steers still waiting for one.
async fn poll_pending_steer(pending: &mut [PendingSteer]) -> (usize, SteerAnswer) {
    std::future::poll_fn(|context| {
        for (index, pending) in pending.iter_mut().enumerate() {
            let Some(request) = pending.request.as_mut() else {
                continue;
            };
            if let std::task::Poll::Ready(result) = request.as_mut().poll(context) {
                pending.request = None;
                return std::task::Poll::Ready((index, result));
            }
        }
        std::task::Poll::Pending
    })
    .await
}

/// The input id a delivered `UserMessage` echoes: a steer's (or a prompt's) proof it reached the
/// agent.
fn delivered_input_id(event: &AgentEvent) -> Option<InputId> {
    match event {
        AgentEvent::ItemCompleted { item, .. } => match &item.payload {
            ItemPayload::UserMessage {
                input_id: Some(input_id),
                failure: None,
                ..
            } => Some(*input_id),
            _ => None,
        },
        _ => None,
    }
}

/// Broadcast a failed steer's row into its turn (spec SO1).
async fn emit_failed_steer_row(
    senders: &SenderMap,
    thread: ThreadId,
    turn: TurnId,
    input_id: InputId,
    text: &str,
    failure: SteerFailure,
) {
    let row = failed_steer_row(thread, turn, input_id, text, failure);
    let _ = broadcast_event(senders, thread, || row).await;
}

/// The outcome row of a steer that never reached the agent (spec SO1).
fn failed_steer_row(
    thread: ThreadId,
    turn: TurnId,
    input_id: InputId,
    text: &str,
    failure: SteerFailure,
) -> AgentEvent {
    AgentEvent::ItemCompleted {
        thread,
        turn,
        item: Item {
            id: ItemId::new(),
            harness_item_id: format!("giskard:steer:{input_id}:failed"),
            payload: ItemPayload::UserMessage {
                text: text.to_owned(),
                input_id: Some(input_id),
                failure: Some(failure),
            },
            created_at: chrono::Utc::now(),
        },
    }
}

async fn handle_terminate_command(
    client: &mut dyn CodexTransport,
    thread: &ThreadHandle,
    process_id: &str,
) -> Result<(), HarnessError> {
    if process_id.parse::<i32>().is_ok() {
        match handle_terminate_background_terminal(client, thread, process_id).await {
            Ok(true) => return Ok(()),
            Ok(false) => {
                debug!(
                    thread_id = %thread.thread,
                    harness_thread_id = %thread.harness_thread_id,
                    process_id,
                    "Codex did not find a background terminal for command process"
                );
            }
            Err(error) => {
                debug!(
                    thread_id = %thread.thread,
                    harness_thread_id = %thread.harness_thread_id,
                    process_id,
                    error = %error,
                    "Codex background-terminal termination failed; trying command/exec"
                );
            }
        }
    }

    handle_terminate_command_exec(client, thread, process_id).await
}

async fn handle_terminate_background_terminal(
    client: &mut dyn CodexTransport,
    thread: &ThreadHandle,
    process_id: &str,
) -> Result<bool, HarnessError> {
    let params = ThreadBackgroundTerminalsTerminateParams {
        thread_id: thread.harness_thread_id.clone(),
        process_id: process_id.to_owned(),
    };
    let response: ThreadBackgroundTerminalsTerminateResponse = codex_request(
        client,
        CodexOperationContext::for_thread("terminate_background_terminal", thread)
            .with_process_id(process_id),
        THREAD_BACKGROUND_TERMINALS_TERMINATE,
        &params,
    )
    .await?;
    Ok(response.terminated)
}

async fn handle_terminate_command_exec(
    client: &mut dyn CodexTransport,
    thread: &ThreadHandle,
    process_id: &str,
) -> Result<(), HarnessError> {
    let params = codex_codes::CommandExecTerminateParams {
        process_id: process_id.to_owned(),
    };
    let _: codex_codes::CommandExecTerminateResponse = codex_request(
        client,
        CodexOperationContext::for_thread("terminate_command_exec", thread)
            .with_process_id(process_id),
        codex_codes::protocol::methods::COMMAND_EXEC_TERMINATE,
        &params,
    )
    .await?;
    Ok(())
}

async fn handle_compact_thread(
    client: &mut dyn CodexTransport,
    thread: &ThreadHandle,
) -> Result<(), HarnessError> {
    let params = codex_codes::ThreadCompactStartParams {
        thread_id: thread.harness_thread_id.clone(),
    };
    let _: codex_codes::ThreadCompactStartResponse = codex_request(
        client,
        CodexOperationContext::for_thread("compact_thread", thread),
        codex_codes::protocol::methods::THREAD_COMPACT_START,
        &params,
    )
    .await?;
    Ok(())
}

async fn handle_set_thread_archived(
    client: &mut dyn CodexTransport,
    thread: &ThreadHandle,
    archived: bool,
) -> Result<(), HarnessError> {
    if archived {
        let params = codex_codes::ThreadArchiveParams {
            thread_id: thread.harness_thread_id.clone(),
        };
        let _: codex_codes::ThreadArchiveResponse = codex_request(
            client,
            CodexOperationContext::for_thread("archive_thread", thread),
            codex_codes::protocol::methods::THREAD_ARCHIVE,
            &params,
        )
        .await?;
    } else {
        let params = codex_codes::ThreadUnarchiveParams {
            thread_id: thread.harness_thread_id.clone(),
        };
        let _: codex_codes::ThreadUnarchiveResponse = codex_request(
            client,
            CodexOperationContext::for_thread("unarchive_thread", thread),
            codex_codes::protocol::methods::THREAD_UNARCHIVE,
            &params,
        )
        .await?;
    }
    Ok(())
}

async fn handle_set_thread_name(
    client: &mut dyn CodexTransport,
    thread: &ThreadHandle,
    name: &str,
) -> Result<(), HarnessError> {
    let params = codex_codes::ThreadSetNameParams {
        thread_id: thread.harness_thread_id.clone(),
        name: name.to_owned(),
    };
    let _: codex_codes::ThreadSetNameResponse = codex_request(
        client,
        CodexOperationContext::for_thread("set_thread_name", thread),
        codex_codes::protocol::methods::THREAD_NAME_SET,
        &params,
    )
    .await?;
    Ok(())
}

async fn handle_list_mcp_servers(
    client: &mut dyn CodexTransport,
) -> Result<Vec<McpServerStatus>, HarnessError> {
    let mut out = Vec::new();
    let mut cursor = None;

    loop {
        let params = codex_codes::ListMcpServerStatusParams {
            connector_id: None,
            cursor: cursor.clone(),
            detail: Some(codex_codes::McpServerStatusDetail::Full),
            environment_id: None,
            limit: None,
            server_name: None,
            thread_id: None,
        };
        let page: codex_codes::ListMcpServerStatusResponse = codex_request(
            client,
            CodexOperationContext::new("list_mcp_servers"),
            codex_codes::protocol::methods::MCPSERVERSTATUS_LIST,
            &params,
        )
        .await?;

        out.extend(page.data.into_iter().map(map_mcp_server_status));
        cursor = page.next_cursor;
        if cursor.is_none() {
            break;
        }
    }

    Ok(out)
}

/// Read the providers Codex is configured to route to (§8.2), from the `config/read` RPC.
///
/// Codex owns provider configuration: `~/.codex/config.toml` holds each provider's display name,
/// `base_url`, and `env_key`, and Giskard reads them back here instead of asking the user to
/// restate them. `config/read` returns the whole effective config, so the `[model_providers]`
/// table arrives in the generated [`codex_codes::Config::additional`] map and only that table is
/// decoded into Giskard's provider subset.
///
/// The result is the built-in ids Codex always accepts plus every user-declared entry. Built-ins
/// come first so a user entry that somehow shadows one wins on `id` collision; Codex itself
/// rejects that at load time for all but the Bedrock ids.
///
/// Config is resolved per directory, so `cwd` must be the project's workspace root: a project
/// layer can add providers the home config does not have.
async fn handle_list_providers(
    client: &mut dyn CodexTransport,
    cwd: String,
) -> Result<Vec<HarnessProvider>, HarnessError> {
    let config = read_codex_config(client, cwd, "list_providers").await?;
    let configured_providers = configured_model_providers(&config)?;

    let mut providers: Vec<HarnessProvider> = CODEX_BUILT_IN_PROVIDER_IDS
        .iter()
        .map(|id| HarnessProvider {
            id: (*id).to_string(),
            name: None,
            base_url: None,
            auth: None,
            http_headers: ProviderHttpHeaders::default(),
            env: EnvOverlay::default(),
        })
        .collect();

    for (id, provider) in configured_providers {
        let http_headers = ProviderHttpHeaders::new(
            provider.http_headers.clone(),
            provider.env_http_headers.clone(),
        );
        let entry = HarnessProvider {
            id: id.clone(),
            name: non_empty(provider.name.clone()),
            base_url: non_empty(provider.base_url.clone()),
            auth: provider.auth(),
            http_headers,
            env: EnvOverlay::default(),
        };
        match providers.iter_mut().find(|existing| existing.id == id) {
            Some(existing) => *existing = entry,
            None => providers.push(entry),
        }
    }

    Ok(providers)
}

/// Treat an absent and an empty string alike: Codex defaults `name` to `""` rather than omitting
/// it, and an empty `base_url`/`env_key` is a misconfiguration, not a value.
fn non_empty(value: Option<String>) -> Option<String> {
    value.filter(|value| !value.trim().is_empty())
}

/// The provider id Codex routes to when nothing overrides it, for attributing its own catalog.
///
/// An **absent** `model_provider` key is the common case and not a problem: Codex then routes to
/// its `openai` built-in, the same id `CODEX_BUILT_IN_PROVIDER_IDS` leads with, so that is the
/// answer.
///
/// A **failed** `config/read` is different and fails the listing. Guessing the default would
/// attribute every model to `openai` for a user whose effective provider is something else,
/// putting routes in the picker that do not exist — and doing it silently, since nothing
/// downstream can tell an invented attribution from a real one. The caller already reports a
/// failed catalog as a warning, which is the honest outcome: no models rather than wrong ones.
async fn default_model_provider(
    client: &mut dyn CodexTransport,
    cwd: String,
) -> Result<String, HarnessError> {
    const CODEX_DEFAULT_PROVIDER: &str = "openai";
    let config = read_codex_config(client, cwd, "list_models").await?;
    Ok(non_empty(config.model_provider).unwrap_or_else(|| CODEX_DEFAULT_PROVIDER.to_string()))
}

/// List the models Codex advertises over the app-server `model/list` RPC, mapped to Giskard
/// [`ModelDescriptor`]s so the picker can show Codex's friendly `display_name` instead of raw
/// model ids.
///
/// The `model/list` catalog is provider-agnostic — each entry carries only a model slug, no
/// provider — but Giskard routes by `(provider, model)`, so an unattributed descriptor can only
/// ever enrich an entry some other source already produced. That leaves a stock Codex, whose
/// built-in providers carry no `base_url` to discover against, with nothing in the picker at all.
///
/// So the catalog is attributed to the provider Codex itself routes to, read from the same
/// `config/read` that supplies the provider table. Codex omits the context window from this RPC,
/// so descriptors still use the conservative default; these entries size no gauge until the
/// harness reports a real window at turn time.
async fn handle_list_models(
    client: &mut dyn CodexTransport,
    cwd: String,
) -> Result<Vec<ModelDescriptor>, HarnessError> {
    let provider = default_model_provider(client, cwd).await?;
    let mut out = Vec::new();
    let mut cursor = None;

    loop {
        let params = codex_codes::ModelListParams {
            cursor: cursor.clone(),
            // Default (false): only models Codex shows in its own picker.
            include_hidden: None,
            limit: None,
            model_provider: None,
        };
        let page: codex_codes::ModelListResponse = codex_request(
            client,
            CodexOperationContext::new("list_models"),
            codex_codes::protocol::methods::MODEL_LIST,
            &params,
        )
        .await?;

        out.extend(
            page.data
                .into_iter()
                .filter(|m| !m.hidden)
                .map(|m| map_model(m, &provider)),
        );
        cursor = page.next_cursor;
        if cursor.is_none() {
            break;
        }
    }

    Ok(out)
}

/// Map a Codex `model/list` entry to a Giskard [`ModelDescriptor`] under `provider`. See
/// [`handle_list_models`] for where that provider comes from — the entry itself names none — and
/// why the context window is conservative.
fn map_model(model: codex_codes::Model, provider: &str) -> ModelDescriptor {
    // `model` is the wire slug used in a ModelRef; `id` is the preset id. Prefer the slug, but fall
    // back to the id if an older/edge payload leaves it empty.
    let id = if model.model.is_empty() {
        model.id
    } else {
        model.model
    };
    let display_name = if model.display_name.is_empty() {
        None
    } else {
        Some(model.display_name)
    };
    // Codex separates the default effort from selectable alternatives. Its TUI treats a non-`none`
    // default as the sole valid choice when the alternatives list is empty, so normalize that case
    // here instead of incorrectly classifying a default-only reasoning model as non-reasoning.
    let default_reasoning_effort = model.default_reasoning_effort.0;
    let mut reasoning_efforts: Vec<String> = model
        .supported_reasoning_efforts
        .into_iter()
        .map(|option| option.reasoning_effort.0)
        .collect();
    if reasoning_efforts.is_empty() && default_reasoning_effort != "none" {
        reasoning_efforts.push(default_reasoning_effort);
    }
    ModelDescriptor {
        provider: provider.to_string(),
        model: id,
        context_window: ModelDescriptor::CONSERVATIVE_CONTEXT_WINDOW,
        supports_reasoning_effort: !reasoning_efforts.is_empty(),
        reasoning_efforts,
        display_name,
        is_default: model.is_default,
    }
}

async fn handle_reload_mcp_servers(client: &mut dyn CodexTransport) -> Result<(), HarnessError> {
    let _: codex_codes::McpServerRefreshResponse = codex_request(
        client,
        CodexOperationContext::new("reload_mcp_servers"),
        codex_codes::protocol::methods::CONFIG_MCPSERVER_RELOAD,
        &serde_json::json!({}),
    )
    .await?;
    Ok(())
}

async fn handle_start_mcp_oauth_login(
    client: &mut dyn CodexTransport,
    name: &str,
) -> Result<McpOauthStart, HarnessError> {
    let params = codex_codes::McpServerOauthLoginParams {
        // Dynamic client registration details are supplied by Codex's own config; Giskard does not
        // register an OAuth client on the server's behalf.
        client_registration: None,
        environment_id: None,
        name: name.to_owned(),
        scopes: None,
        thread_id: None,
        timeout_secs: None,
    };
    let response: codex_codes::McpServerOauthLoginResponse = codex_request(
        client,
        CodexOperationContext::new("start_mcp_oauth_login").with_server(name),
        codex_codes::protocol::methods::MCPSERVER_OAUTH_LOGIN,
        &params,
    )
    .await?;
    Ok(McpOauthStart {
        authorization_url: response.authorization_url,
    })
}

fn map_mcp_server_status(status: codex_codes::McpServerStatus) -> McpServerStatus {
    McpServerStatus {
        name: status.name,
        auth_status: map_mcp_auth_status(status.auth_status),
        connection: status.runtime_status.map(|state| McpConnection {
            state: map_mcp_connection_state(state),
            error: None,
        }),
        server_info: status.server_info.map(map_mcp_server_info),
        tools: status.tools.into_values().map(map_mcp_tool).collect(),
        resources: Some(status.resources.into_iter().map(map_mcp_resource).collect()),
        resource_templates: Some(
            status
                .resource_templates
                .into_iter()
                .map(map_mcp_resource_template)
                .collect(),
        ),
    }
}

fn map_mcp_connection_state(state: codex_codes::McpServerConnectionStatus) -> McpConnectionState {
    match state {
        codex_codes::McpServerConnectionStatus::NotStarted => McpConnectionState::NotStarted,
        codex_codes::McpServerConnectionStatus::Starting => McpConnectionState::Starting,
        codex_codes::McpServerConnectionStatus::Connected => McpConnectionState::Connected,
        codex_codes::McpServerConnectionStatus::AuthenticationRequired => {
            McpConnectionState::AuthenticationRequired
        }
        codex_codes::McpServerConnectionStatus::Failed => McpConnectionState::Failed,
        codex_codes::McpServerConnectionStatus::Cancelled => McpConnectionState::Cancelled,
        codex_codes::McpServerConnectionStatus::Disabled => McpConnectionState::Disabled,
    }
}

fn map_mcp_auth_status(status: codex_codes::McpAuthStatus) -> McpAuthStatus {
    match status {
        codex_codes::McpAuthStatus::Unknown => McpAuthStatus::Unknown,
        codex_codes::McpAuthStatus::Unsupported => McpAuthStatus::Unsupported,
        codex_codes::McpAuthStatus::NotLoggedIn => McpAuthStatus::NotLoggedIn,
        codex_codes::McpAuthStatus::BearerToken => McpAuthStatus::BearerToken,
        codex_codes::McpAuthStatus::OAuth => McpAuthStatus::OAuth,
    }
}

fn map_mcp_server_info(info: codex_codes::McpServerInfo) -> McpServerInfo {
    McpServerInfo {
        name: info.name,
        title: info.title,
        description: info.description,
        version: (!info.version.is_empty()).then_some(info.version),
        website_url: info.website_url,
    }
}

fn map_mcp_tool(tool: codex_codes::Tool) -> McpTool {
    McpTool {
        name: tool.name,
        title: tool.title,
        description: tool.description,
        input_schema: tool.input_schema,
        output_schema: tool.output_schema,
    }
}

fn map_mcp_resource(resource: codex_codes::Resource) -> McpResource {
    McpResource {
        name: resource.name,
        uri: resource.uri,
        title: resource.title,
        description: resource.description,
        mime_type: resource.mime_type,
        size: resource.size,
    }
}

fn map_mcp_resource_template(template: codex_codes::ResourceTemplate) -> McpResourceTemplate {
    McpResourceTemplate {
        name: template.name,
        uri_template: template.uri_template,
        title: template.title,
        description: template.description,
        mime_type: template.mime_type,
    }
}

async fn handle_delete_thread(
    client: &mut dyn CodexTransport,
    thread: &ThreadHandle,
) -> Result<(), HarnessError> {
    let params = codex_codes::ThreadDeleteParams {
        thread_id: thread.harness_thread_id.clone(),
    };
    let result: Result<codex_codes::ThreadDeleteResponse, HarnessError> = codex_request(
        client,
        CodexOperationContext::for_thread("delete_thread", thread),
        codex_codes::protocol::methods::THREAD_DELETE,
        &params,
    )
    .await;
    match result {
        Ok(_) => Ok(()),
        Err(error) if codex_reports_missing_rollout(&error, &thread.harness_thread_id) => {
            warn!(
                thread_id = %thread.thread,
                harness_thread_id = %thread.harness_thread_id,
                action = "delete_thread",
                "native Codex rollout is already absent; completing thread deletion idempotently"
            );
            Ok(())
        }
        Err(error) => Err(error),
    }
}

fn codex_reports_missing_rollout(error: &HarnessError, harness_thread_id: &str) -> bool {
    // This is intentionally coupled to the pinned Codex/codex-codes protocol chain: Codex emits
    // `InvalidRequest("no rollout found for thread id …")`, app-server preserves it as JSON-RPC
    // -32600, and codex-codes formats that response with this prefix. Keep the match fail-closed if
    // any layer changes; a different "thread not found" error must remain visible to the caller.
    const PREFIX: &str = "JSON-RPC error (-32600): no rollout found for thread id ";
    let HarnessError::Transport(message) = error else {
        return false;
    };
    message
        .strip_prefix(PREFIX)
        .is_some_and(|missing_id| missing_id == harness_thread_id)
}

async fn handle_interrupt_turn(
    client: &mut dyn CodexTransport,
    context: CodexOperationContext<'_>,
    native_thread_id: &str,
    native_turn_id: &str,
) -> Result<(), HarnessError> {
    let params = codex_codes::TurnInterruptParams {
        thread_id: native_thread_id.to_owned(),
        turn_id: native_turn_id.to_owned(),
    };
    let _: codex_codes::TurnInterruptResponse = codex_request(
        client,
        context,
        codex_codes::protocol::methods::TURN_INTERRUPT,
        &params,
    )
    .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::uploads::{cleanup_active_turn_upload, cleanup_all_active_turn_uploads};
    use giskard_core::item::ItemPayload;
    use giskard_core::model::{Effort, ModelRef};
    use giskard_core::turn::{Mode, PermissionPreset};
    use serde_json::{Value, json};
    use std::collections::HashSet;
    use tokio::sync::Mutex;
    use tokio::time::timeout;
    use tracing_test::traced_test;

    fn test_thread() -> ThreadHandle {
        ThreadHandle::opened(
            ThreadId::new(),
            "native-thread".into(),
            PathBuf::from("/tmp/test-workspace"),
        )
    }

    fn test_model(effort: Option<Effort>) -> ModelRef {
        ModelRef {
            provider: "openai".into(),
            model: "gpt-5.5".into(),
            reasoning_effort: effort,
        }
    }

    fn turn_overrides(mode: Mode, effort: Option<Effort>) -> TurnOverrides {
        TurnOverrides {
            model: Some(test_model(effort)),
            mode,
            permission_preset: PermissionPreset::AskFirst,
        }
    }

    #[test]
    fn active_turn_diagnostics_preserve_thread_identities() {
        let thread = test_thread();
        let thread_id = thread.thread;
        let harness_thread_id = thread.harness_thread_id.clone();
        let turn = TurnId::new();
        let active_turns = HashMap::from([(thread_id, ActiveTurn::new(thread, turn))]);

        let states = active_turn_states(&active_turns);
        assert_eq!(states.len(), 1);
        assert!(states[0].contains(&format!("thread_id={thread_id}")));
        assert!(states[0].contains(&format!("harness_thread_id={harness_thread_id}")));
        assert!(states[0].contains(&format!("acknowledged_turn={turn}")));
    }

    #[test]
    fn unknown_server_request_diagnostics_extract_only_native_scope() {
        let request = codex_codes::messages::ServerRequest::Unknown {
            method: "future/request".into(),
            params: Some(json!({
                "threadId": "native-thread-7",
                "turnId": "native-turn-9",
                "prompt": "sensitive and intentionally ignored"
            })),
        };

        assert_eq!(
            server_request_native_scope(&request),
            (Some("native-thread-7".into()), Some("native-turn-9".into()))
        );
    }

    #[derive(Debug, Clone, PartialEq)]
    struct FakeRequest {
        method: String,
        params: Value,
    }

    #[derive(Debug, Clone, PartialEq)]
    struct FakeResponse {
        id: codex_codes::jsonrpc::RequestId,
        value: Value,
    }

    #[derive(Debug, Clone, PartialEq)]
    struct FakeResponseError {
        id: codex_codes::jsonrpc::RequestId,
        code: i64,
        message: String,
    }

    #[derive(Debug, Clone, PartialEq, Eq)]
    struct FakeStartedTurn {
        native_thread_id: String,
        native_turn_id: String,
    }

    #[derive(Debug, Default)]
    struct FakeCodexState {
        thread_counter: usize,
        turn_counter: usize,
        hang_methods: HashSet<String>,
        background_terminal_terminate_result: Option<bool>,
        command_exec_terminate_error: Option<String>,
        thread_delete_error: Option<String>,
        thread_resume_missing_rollout_failures: usize,
        steer_response_turn_id: Option<String>,
        steer_refusal: Option<String>,
        model_list_error: Option<String>,
        config_read_error: Option<String>,
        /// `model_provider` in the `config/read` payload; `None` omits the key, as a config that
        /// never set it does.
        config_model_provider: Option<String>,
        hang_response_json: bool,
        block_next_respond_json: bool,
        respond_json_started: Arc<tokio::sync::Notify>,
        respond_json_release: Arc<tokio::sync::Notify>,
        respond_json_error: Option<String>,
        respond_error_json_error: Option<String>,
        hang_shutdown: bool,
        block_shutdown: bool,
        shutdown_release: Arc<tokio::sync::Notify>,
        requests: Vec<FakeRequest>,
        responses: Vec<FakeResponse>,
        response_errors: Vec<FakeResponseError>,
        started_turns: Vec<FakeStartedTurn>,
        shutdowns: usize,
    }

    struct FakeCodexTransport {
        state: Arc<Mutex<FakeCodexState>>,
        events_rx: mpsc::Receiver<Result<codex_codes::ServerMessage, CodexStreamError>>,
    }

    #[derive(Clone)]
    struct FakeCodexController {
        state: Arc<Mutex<FakeCodexState>>,
        events_tx: mpsc::Sender<Result<codex_codes::ServerMessage, CodexStreamError>>,
    }

    impl FakeCodexController {
        async fn send_server_message(&self, msg: codex_codes::ServerMessage) {
            self.events_tx
                .send(Ok(msg))
                .await
                .expect("fake Codex event receiver should be open");
        }

        async fn send_stream_error(&self, error: CodexStreamError) {
            self.events_tx
                .send(Err(error))
                .await
                .expect("fake Codex event receiver should be open");
        }

        async fn requests(&self) -> Vec<FakeRequest> {
            self.state.lock().await.requests.clone()
        }

        async fn responses(&self) -> Vec<FakeResponse> {
            self.state.lock().await.responses.clone()
        }

        async fn response_errors(&self) -> Vec<FakeResponseError> {
            self.state.lock().await.response_errors.clone()
        }

        async fn started_turns(&self) -> Vec<FakeStartedTurn> {
            self.state.lock().await.started_turns.clone()
        }

        async fn shutdowns(&self) -> usize {
            self.state.lock().await.shutdowns
        }

        async fn hang_method(&self, method: &'static str) {
            self.state.lock().await.hang_methods.insert(method.into());
        }

        async fn resume_method(&self, method: &'static str) {
            self.state.lock().await.hang_methods.remove(method);
        }

        async fn steer_response_turn_id(&self, turn_id: Option<&str>) {
            self.state.lock().await.steer_response_turn_id = turn_id.map(str::to_owned);
        }

        async fn refuse_steers(&self, message: Option<&str>) {
            self.state.lock().await.steer_refusal = message.map(str::to_owned);
        }

        async fn background_terminal_terminate_result(&self, result: bool) {
            self.state.lock().await.background_terminal_terminate_result = Some(result);
        }

        async fn fail_command_exec_terminate(&self, message: &str) {
            self.state.lock().await.command_exec_terminate_error = Some(message.into());
        }

        async fn fail_thread_delete(&self, message: &str) {
            self.state.lock().await.thread_delete_error = Some(message.into());
        }

        async fn fail_thread_resume_missing_rollout(&self, failures: usize) {
            self.state
                .lock()
                .await
                .thread_resume_missing_rollout_failures = failures;
        }

        async fn fail_model_list(&self, message: &str) {
            self.state.lock().await.model_list_error = Some(message.into());
        }

        async fn fail_config_read(&self, message: &str) {
            self.state.lock().await.config_read_error = Some(message.into());
        }

        async fn set_config_model_provider(&self, provider: impl Into<String>) {
            self.state.lock().await.config_model_provider = Some(provider.into());
        }

        async fn hang_json_responses(&self) {
            self.state.lock().await.hang_response_json = true;
        }

        async fn block_next_respond_json(&self) {
            self.state.lock().await.block_next_respond_json = true;
        }

        async fn wait_for_respond_json(&self) {
            let started = self.state.lock().await.respond_json_started.clone();
            started.notified().await;
        }

        async fn release_respond_json(&self) {
            self.state.lock().await.respond_json_release.notify_one();
        }

        async fn fail_next_respond_json(&self, message: &str) {
            self.state.lock().await.respond_json_error = Some(message.into());
        }

        async fn fail_next_respond_error_json(&self, message: &str) {
            self.state.lock().await.respond_error_json_error = Some(message.into());
        }

        async fn hang_shutdown(&self) {
            self.state.lock().await.hang_shutdown = true;
        }

        async fn block_shutdown(&self) {
            self.state.lock().await.block_shutdown = true;
        }

        async fn release_shutdown(&self) {
            self.state.lock().await.shutdown_release.notify_one();
        }
    }

    fn fake_codex() -> (FakeCodexTransport, FakeCodexController) {
        let (events_tx, events_rx) = mpsc::channel(32);
        let state = Arc::new(Mutex::new(FakeCodexState::default()));
        (
            FakeCodexTransport {
                state: state.clone(),
                events_rx,
            },
            FakeCodexController { state, events_tx },
        )
    }

    #[async_trait]
    impl CodexTransport for FakeCodexTransport {
        fn start_request_json(&mut self, method: &str, params: Value) -> CodexRequestFuture {
            let (_events_tx, events_rx) = mpsc::channel(1);
            let mut transport = FakeCodexTransport {
                state: self.state.clone(),
                events_rx,
            };
            let method = method.to_owned();
            Box::pin(async move { transport.request_json(&method, params).await })
        }

        async fn request_json(
            &mut self,
            method: &str,
            params: Value,
        ) -> Result<Value, HarnessError> {
            let mut state = self.state.lock().await;
            state.requests.push(FakeRequest {
                method: method.to_owned(),
                params: params.clone(),
            });

            if state.hang_methods.contains(method) {
                drop(state);
                std::future::pending().await
            } else {
                match method {
                    codex_codes::protocol::methods::THREAD_START => {
                        state.thread_counter += 1;
                        let native_thread_id = format!("native-thread-{}", state.thread_counter);
                        Ok(thread_open_response(
                            &native_thread_id,
                            params["model"].as_str().unwrap_or("gpt-5.5"),
                            params["modelProvider"].as_str().unwrap_or("openai"),
                        ))
                    }
                    codex_codes::protocol::methods::THREAD_RESUME => {
                        let native_thread_id = params["threadId"]
                            .as_str()
                            .filter(|id| !id.is_empty())
                            .unwrap_or("native-resumed");
                        if state.thread_resume_missing_rollout_failures > 0 {
                            state.thread_resume_missing_rollout_failures -= 1;
                            Err(HarnessError::Transport(format!(
                                "JSON-RPC error (-32600): no rollout found for thread id \
                                 {native_thread_id}"
                            )))
                        } else {
                            let mut response = thread_open_response(
                                // An import sends no override, and Codex then answers with the
                                // thread's own persisted model rather than anything requested.
                                native_thread_id,
                                params["model"].as_str().unwrap_or("resumed-model"),
                                params["modelProvider"]
                                    .as_str()
                                    .unwrap_or("resumed-provider"),
                            );
                            response["reasoningEffort"] = json!("high");
                            Ok(response)
                        }
                    }
                    codex_codes::protocol::methods::TURN_START => {
                        state.turn_counter += 1;
                        let native_thread_id =
                            params["threadId"].as_str().unwrap_or_default().to_owned();
                        let native_turn_id = format!("native-turn-{}", state.turn_counter);
                        state.started_turns.push(FakeStartedTurn {
                            native_thread_id,
                            native_turn_id: native_turn_id.clone(),
                        });
                        Ok(json!({
                            "turn": {
                                "id": native_turn_id,
                                "status": "inProgress"
                            }
                        }))
                    }
                    codex_codes::protocol::methods::TURN_STEER if state.steer_refusal.is_some() => {
                        Err(HarnessError::Transport(format!(
                            "JSON-RPC error (-32600): {}",
                            state.steer_refusal.clone().unwrap_or_default()
                        )))
                    }
                    codex_codes::protocol::methods::TURN_STEER => Ok(json!({
                        "turnId": state
                            .steer_response_turn_id
                            .clone()
                            .unwrap_or_else(|| params["expectedTurnId"].as_str().unwrap_or_default().to_owned())
                    })),
                    codex_codes::protocol::methods::THREAD_COMPACT_START
                    | codex_codes::protocol::methods::THREAD_ARCHIVE
                    | codex_codes::protocol::methods::THREAD_UNARCHIVE
                    | codex_codes::protocol::methods::THREAD_NAME_SET
                    | codex_codes::protocol::methods::CONFIG_MCPSERVER_RELOAD
                    | codex_codes::protocol::methods::FS_CREATEDIRECTORY
                    | codex_codes::protocol::methods::FS_WRITEFILE
                    | codex_codes::protocol::methods::FS_REMOVE
                    | codex_codes::protocol::methods::TURN_INTERRUPT => Ok(json!({})),
                    codex_codes::protocol::methods::THREAD_DELETE => {
                        if let Some(message) = state.thread_delete_error.clone() {
                            Err(HarnessError::Transport(message))
                        } else {
                            Ok(json!({}))
                        }
                    }
                    THREAD_BACKGROUND_TERMINALS_TERMINATE => {
                        let terminated = state.background_terminal_terminate_result.unwrap_or(true);
                        Ok(json!({ "terminated": terminated }))
                    }
                    codex_codes::protocol::methods::COMMAND_EXEC_TERMINATE => {
                        if let Some(message) = state.command_exec_terminate_error.clone() {
                            Err(HarnessError::Transport(message))
                        } else {
                            Ok(json!({}))
                        }
                    }
                    codex_codes::protocol::methods::MCPSERVERSTATUS_LIST => Ok(json!({
                        "data": [],
                        "nextCursor": null
                    })),
                    "config/read" => {
                        if let Some(message) = state.config_read_error.clone() {
                            Err(HarnessError::Transport(message))
                        } else {
                            let mut config = json!({
                                    "sandbox_workspace_write": {
                                        "writable_roots": [
                                            "/home/test/.cache/sccache",
                                            "relative/cache"
                                        ]
                                    },
                                    // Codex forwards every config key it does not model itself,
                                    // so the provider table arrives alongside the modeled ones.
                                    "model_providers": {
                                        "litellm": {
                                            "name": "LiteLLM",
                                            "base_url": "http://127.0.0.1:4000/v1",
                                            "env_key": "LITELLM_KEY",
                                            "http_headers": {
                                                "X-Literal": "literal-secret-never-log"
                                            },
                                            "env_http_headers": {
                                                "X-Tenant": "LITELLM_TENANT"
                                            },
                                            "wire_api": "responses"
                                        },
                                        "unnamed": {
                                            "name": "",
                                            "base_url": "http://127.0.0.1:9000/v1"
                                        },
                                        "unfamiliar-auth": {
                                            "base_url": "http://127.0.0.1:7000/v1",
                                            "env_key": "FALLBACK_KEY",
                                            "auth": {
                                                "args": ["--whatever"],
                                                "some_future_key": true
                                            }
                                        },
                                        "opencodex": {
                                            "name": "OpenCodex",
                                            "base_url": "http://127.0.0.1:5000/v1",
                                            "auth": {
                                                "command": "sh",
                                                "args": ["-c", "printf %s \"$OPENCODEX_KEY\""],
                                                "timeout_ms": 2500,
                                                "refresh_interval_ms": 300000,
                                                "cwd": "/tmp"
                                            }
                                        }
                                    }
                            });
                            if let Some(provider) = state.config_model_provider.clone() {
                                config["model_provider"] = json!(provider);
                            }
                            Ok(json!({ "config": config, "origins": {} }))
                        }
                    }
                    codex_codes::protocol::methods::MODEL_LIST
                        if state.model_list_error.is_some() =>
                    {
                        Err(HarnessError::Transport(
                            state.model_list_error.clone().unwrap(),
                        ))
                    }
                    codex_codes::protocol::methods::MODEL_LIST => Ok(json!({
                        "data": [
                            {
                                "id": "gpt-5.5",
                                "model": "gpt-5.5",
                                "displayName": "GPT-5.5",
                                "description": "Flagship model",
                                "hidden": false,
                                "supportedReasoningEfforts": [
                                    { "reasoningEffort": "medium", "description": "" },
                                    { "reasoningEffort": "high", "description": "" }
                                ],
                                "defaultReasoningEffort": "medium",
                                "isDefault": true
                            },
                            {
                                "id": "gpt-5.5-mini",
                                "model": "gpt-5.5-mini",
                                "displayName": "GPT-5.5 mini",
                                "description": "",
                                "hidden": false,
                                "supportedReasoningEfforts": [],
                                "defaultReasoningEffort": "medium",
                                "isDefault": false
                            },
                            {
                                "id": "internal-secret",
                                "model": "internal-secret",
                                "displayName": "Internal",
                                "description": "",
                                "hidden": true,
                                "supportedReasoningEfforts": [],
                                "defaultReasoningEffort": "medium",
                                "isDefault": false
                            }
                        ],
                        "nextCursor": null
                    })),
                    codex_codes::protocol::methods::MCPSERVER_OAUTH_LOGIN => Ok(json!({
                        "authorizationUrl": "https://example.invalid/oauth"
                    })),
                    other => Err(HarnessError::Unsupported(format!(
                        "fake Codex transport has no response for {other}"
                    ))),
                }
            }
        }

        async fn next_message(
            &mut self,
        ) -> Result<Option<codex_codes::ServerMessage>, CodexStreamError> {
            self.events_rx.recv().await.transpose()
        }

        async fn respond_json(
            &mut self,
            id: codex_codes::jsonrpc::RequestId,
            value: Value,
        ) -> Result<(), HarnessError> {
            let mut state = self.state.lock().await;
            if let Some(error) = state.respond_json_error.take() {
                return Err(HarnessError::Transport(error));
            }
            if state.block_next_respond_json {
                state.block_next_respond_json = false;
                let started = state.respond_json_started.clone();
                let release = state.respond_json_release.clone();
                drop(state);
                started.notify_one();
                release.notified().await;
                state = self.state.lock().await;
            }
            if state.hang_response_json {
                drop(state);
                std::future::pending().await
            } else {
                state.responses.push(FakeResponse { id, value });
                Ok(())
            }
        }

        async fn respond_error_json(
            &mut self,
            id: codex_codes::jsonrpc::RequestId,
            code: i64,
            message: &str,
        ) -> Result<(), HarnessError> {
            let mut state = self.state.lock().await;
            if let Some(error) = state.respond_error_json_error.take() {
                return Err(HarnessError::Transport(error));
            }
            state.response_errors.push(FakeResponseError {
                id,
                code,
                message: message.to_owned(),
            });
            Ok(())
        }

        async fn shutdown_transport(self) -> Result<(), HarnessError> {
            let mut state = self.state.lock().await;
            state.shutdowns += 1;
            if state.hang_shutdown {
                drop(state);
                std::future::pending().await
            } else if state.block_shutdown {
                let release = state.shutdown_release.clone();
                drop(state);
                release.notified().await;
            }
            Ok(())
        }
    }

    fn thread_open_response(native_thread_id: &str, model: &str, provider: &str) -> Value {
        let parent_thread_id = (native_thread_id == "native-existing").then_some("native-parent");
        json!({
            "approvalPolicy": "never",
            "approvalsReviewer": null,
            "cwd": "/tmp",
            "model": model,
            "modelProvider": provider,
            "sandbox": {},
            "thread": {
                "id": native_thread_id,
                "parentThreadId": parent_thread_id
            }
        })
    }

    fn open_opts(thread: ThreadId, resume: Option<&str>) -> OpenThreadOptions {
        let (updates, _) = giskard_harness::thread_update_channel();
        OpenThreadOptions {
            project: ProjectId::new(),
            thread,
            workspace_root: PathBuf::from("/tmp"),
            resume: resume.map(str::to_owned),
            initial_model: test_model(None),
            updates,
        }
    }

    fn build_turn_overrides() -> TurnOverrides {
        turn_overrides(Mode::Build, None)
    }

    fn spawn_fake_harness() -> (Arc<CodexHarness>, FakeCodexController) {
        spawn_fake_harness_with_bootstrap(HarnessBootstrap::default())
    }

    fn spawn_fake_harness_with_bootstrap(
        bootstrap: HarnessBootstrap,
    ) -> (Arc<CodexHarness>, FakeCodexController) {
        spawn_fake_harness_with(EnvOverlay::default(), bootstrap)
    }

    fn spawn_fake_harness_with(
        env: EnvOverlay,
        bootstrap: HarnessBootstrap,
    ) -> (Arc<CodexHarness>, FakeCodexController) {
        let (transport, controller) = fake_codex();
        let harness = CodexHarness::spawn_harness(
            transport,
            PathBuf::from("/tmp"),
            Vec::new(),
            Some("1.2.3".into()),
            env,
            bootstrap,
        )
        .expect("fake harness should spawn");
        (harness, controller)
    }

    #[tokio::test]
    async fn start_turn_maps_image_attachment_to_codex_data_url() {
        let (mut transport, controller) = fake_codex();
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let thread = test_thread();
        let input = UserInput::text_with_attachments(
            "Inspect this",
            vec![UserAttachment {
                name: "diagram.png".into(),
                mime_type: "image/png".into(),
                size: 5,
                kind: AttachmentKind::Image,
                data_base64: "aW1hZ2U=".into(),
            }],
        );
        let input_id = InputId::new();
        let input = input.with_input_id(input_id);

        handle_start_turn(
            &mut transport,
            &mut mapper,
            &thread,
            &input,
            &build_turn_overrides(),
            &[],
        )
        .await
        .unwrap();

        let requests = controller.requests().await;
        assert_eq!(requests.len(), 1);
        assert_eq!(
            requests[0].method,
            codex_codes::protocol::methods::TURN_START
        );
        assert_eq!(requests[0].params["input"][0]["type"], "text");
        assert_eq!(requests[0].params["input"][0]["text"], "Inspect this");
        assert_eq!(requests[0].params["input"][1]["type"], "image");
        assert_eq!(
            requests[0].params["input"][1]["url"],
            "data:image/png;base64,aW1hZ2U="
        );
        assert_eq!(
            requests[0].params["clientUserMessageId"],
            input_id.to_string()
        );
    }

    #[tokio::test]
    async fn start_turn_uploads_and_removes_file_attachment() {
        let (mut transport, controller) = fake_codex();
        let mut mapper = CodexMapper::new(PathBuf::from("/tmp"));
        let thread = test_thread();
        let input = UserInput::text_with_attachments(
            "Read this",
            vec![UserAttachment {
                name: "notes.pdf".into(),
                mime_type: "application/pdf".into(),
                size: 5,
                kind: AttachmentKind::File,
                data_base64: "ZmlsZQ==".into(),
            }],
        );
        // The upload rewrite builds a new input; the id must come from the one submitted.
        let input_id = InputId::new();
        let input = input.with_input_id(input_id);

        let started = handle_start_turn(
            &mut transport,
            &mut mapper,
            &thread,
            &input,
            &build_turn_overrides(),
            &[],
        )
        .await
        .unwrap();

        let mut active_turns = ActiveTurns::new();
        active_turns.insert(
            thread.thread,
            ActiveTurn::new(thread.clone(), started.turn).with_upload_dir(started.upload_dir),
        );
        cleanup_active_turn_upload(&mut transport, &mut active_turns, thread.thread).await;

        let requests = controller.requests().await;
        assert_eq!(
            requests
                .iter()
                .map(|r| r.method.as_str())
                .collect::<Vec<_>>(),
            vec![
                codex_codes::protocol::methods::FS_CREATEDIRECTORY,
                codex_codes::protocol::methods::FS_WRITEFILE,
                codex_codes::protocol::methods::TURN_START,
                codex_codes::protocol::methods::FS_REMOVE,
            ]
        );
        assert_eq!(requests[1].params["dataBase64"], "ZmlsZQ==");
        let upload_path = requests[1].params["path"].as_str().unwrap();
        assert!(upload_path.contains("giskard-codex-uploads"));
        assert!(upload_path.ends_with("notes.pdf"));
        let turn_text = requests[2].params["input"][0]["text"].as_str().unwrap();
        assert!(
            turn_text.starts_with("Read this\n\nAttached files available on the harness host:")
        );
        assert!(turn_text.contains("notes.pdf: "));
        assert!(turn_text.contains(upload_path));
        assert_eq!(
            requests[2].params["clientUserMessageId"],
            input_id.to_string()
        );
        assert_eq!(requests[3].params["path"], requests[0].params["path"]);
        assert_eq!(requests[3].params["recursive"], true);
        assert_eq!(requests[3].params["force"], true);
    }

    #[tokio::test]
    async fn cleanup_all_active_turn_uploads_removes_every_directory() {
        let (mut transport, controller) = fake_codex();
        let first = test_thread();
        let second = test_thread();
        let mut active_turns = ActiveTurns::new();
        active_turns.insert(
            first.thread,
            ActiveTurn::new(first, TurnId::new()).with_upload_dir(Some(PathBuf::from("/tmp/a"))),
        );
        active_turns.insert(
            second.thread,
            ActiveTurn::new(second, TurnId::new()).with_upload_dir(Some(PathBuf::from("/tmp/b"))),
        );

        cleanup_all_active_turn_uploads(&mut transport, &mut active_turns).await;

        let requests = controller.requests().await;
        assert_eq!(
            requests
                .iter()
                .filter(|request| request.method == codex_codes::protocol::methods::FS_REMOVE)
                .count(),
            2
        );
        assert!(
            active_turns
                .values()
                .all(|active| active.upload_dir.is_none())
        );
    }

    fn generic_user_input_request(
        id: &str,
        native_thread_id: &str,
        native_turn_id: &str,
    ) -> codex_codes::ServerMessage {
        codex_codes::ServerMessage::Request {
            id: codex_codes::jsonrpc::RequestId::String(id.to_owned()),
            request: codex_codes::messages::ServerRequest::ToolRequestUserInput(
                serde_json::from_value(json!({
                    "itemId": format!("input-{id}"),
                    "threadId": native_thread_id,
                    "turnId": native_turn_id,
                    "questions": [{
                        "id": "confirm",
                        "header": "Confirm",
                        "question": "Continue?"
                    }]
                }))
                .expect("test user input request should deserialize"),
            ),
        }
    }

    fn command_approval_request(
        id: &str,
        native_thread_id: &str,
        native_turn_id: &str,
    ) -> codex_codes::ServerMessage {
        codex_codes::ServerMessage::Request {
            id: codex_codes::jsonrpc::RequestId::String(id.to_owned()),
            request: codex_codes::messages::ServerRequest::CmdExecApproval(
                serde_json::from_value(json!({
                    "approvalId": id,
                    "commandActions": [],
                    "cwd": "/tmp",
                    "environmentId": "env_1",
                    "itemId": format!("cmd-{id}"),
                    "threadId": native_thread_id,
                    "turnId": native_turn_id,
                    "startedAtMs": 123
                }))
                .expect("test approval request should deserialize"),
            ),
        }
    }

    fn permissions_approval_request(
        id: &str,
        native_thread_id: &str,
        native_turn_id: &str,
    ) -> codex_codes::ServerMessage {
        codex_codes::ServerMessage::Request {
            id: codex_codes::jsonrpc::RequestId::String(id.to_owned()),
            request: codex_codes::messages::ServerRequest::PermissionsRequestApproval(
                serde_json::from_value(json!({
                    "cwd": "/tmp",
                    "itemId": format!("permissions-{id}"),
                    "permissions": { "network": { "enabled": true } },
                    "threadId": native_thread_id,
                    "turnId": native_turn_id,
                    "startedAtMs": 123
                }))
                .expect("test permissions approval request should deserialize"),
            ),
        }
    }

    async fn recv_matching_event(
        stream: &mut AgentEventStream,
        label: &str,
        matches: impl Fn(&AgentEvent) -> bool,
    ) -> AgentEvent {
        timeout(Duration::from_secs(1), async {
            loop {
                let event = stream.recv().await.expect("event stream should stay open");
                if matches(&event) {
                    break event;
                }
            }
        })
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for {label}"))
    }

    fn completed_event(thread: ThreadId, turn: TurnId) -> AgentEvent {
        AgentEvent::TurnCompleted {
            thread,
            turn,
            usage: TokenUsage::default(),
            status: TurnStatus {
                kind: TurnStatusKind::Completed,
                message: None,
            },
        }
    }

    #[test]
    fn foreign_turn_completion_does_not_end_live_stream() {
        let stream_thread = ThreadId::new();
        let foreign_thread = ThreadId::new();
        let turn = TurnId::new();
        let current_turn = TurnId::new();
        let event = completed_event(foreign_thread, turn);

        assert!(!event_belongs_to_stream(stream_thread, &event));
        assert!(!event_belongs_to_current_turn(
            stream_thread,
            current_turn,
            &event
        ));
        assert!(!event_completes_stream(stream_thread, current_turn, &event));
        assert!(event_completes_stream(foreign_thread, turn, &event));
    }

    #[test]
    fn same_thread_stale_turn_completion_does_not_end_live_stream() {
        let thread = ThreadId::new();
        let current_turn = TurnId::new();
        let previous_turn = TurnId::new();
        let event = completed_event(thread, previous_turn);

        assert!(event_belongs_to_stream(thread, &event));
        assert!(!event_belongs_to_current_turn(thread, current_turn, &event));
        assert!(!event_completes_stream(thread, current_turn, &event));
        assert!(event_completes_stream(thread, previous_turn, &event));
    }

    #[test]
    fn same_thread_stale_turn_error_is_not_current_turn() {
        let thread = ThreadId::new();
        let current_turn = TurnId::new();
        let previous_turn = TurnId::new();
        let stale_error = AgentEvent::Error {
            thread,
            turn: Some(previous_turn),
            error: HarnessError::Protocol("previous failure".into()),
        };

        assert!(!event_belongs_to_current_turn(
            thread,
            current_turn,
            &stale_error
        ));

        let turnless_error = AgentEvent::Error {
            thread,
            turn: None,
            error: HarnessError::Protocol("unscoped failure".into()),
        };
        assert!(event_belongs_to_current_turn(
            thread,
            current_turn,
            &turnless_error
        ));
    }

    #[test]
    fn active_turn_table_completes_only_matching_thread_and_turn() {
        let first_thread = test_thread();
        let second_thread = ThreadHandle::opened(
            ThreadId::new(),
            "native-thread-2".into(),
            PathBuf::from("/tmp/test-workspace-2"),
        );
        let first_turn = TurnId::new();
        let second_turn = TurnId::new();
        let stale_turn = TurnId::new();
        let mut active_turns = ActiveTurns::new();
        active_turns.insert(
            first_thread.thread,
            ActiveTurn::new(first_thread.clone(), first_turn),
        );
        active_turns.insert(
            second_thread.thread,
            ActiveTurn::new(second_thread.clone(), second_turn),
        );

        assert_eq!(
            completed_current_active_turn(
                &active_turns,
                &completed_event(second_thread.thread, second_turn)
            ),
            Some((second_thread.thread, second_turn))
        );
        assert_eq!(
            completed_current_active_turn(
                &active_turns,
                &completed_event(first_thread.thread, stale_turn)
            ),
            None
        );
        assert_eq!(
            completed_current_active_turn(
                &active_turns,
                &completed_event(ThreadId::new(), first_turn)
            ),
            None
        );
    }

    /// A userMessage completion echoing `input_id` as its `clientId`, as Codex sends a steer's.
    fn steer_echo(
        native_thread_id: &str,
        native_turn_id: &str,
        input_id: InputId,
        text: &str,
    ) -> codex_codes::ServerMessage {
        codex_codes::ServerMessage::Notification(
            codex_codes::messages::Notification::ItemCompleted(
                serde_json::from_value(json!({
                    "threadId": native_thread_id,
                    "turnId": native_turn_id,
                    "completedAtMs": 1000,
                    "item": {
                        "type": "userMessage",
                        "id": format!("um-{input_id}"),
                        "content": [{ "type": "text", "text": text }],
                        "clientId": input_id.to_string(),
                    }
                }))
                .expect("test echo should deserialize"),
            ),
        )
    }

    fn native_turn_end(
        native_thread_id: &str,
        native_turn_id: &str,
        status: &str,
    ) -> codex_codes::ServerMessage {
        codex_codes::ServerMessage::Notification(
            codex_codes::messages::Notification::TurnCompleted(
                serde_json::from_value(json!({
                    "threadId": native_thread_id,
                    "turn": { "id": native_turn_id, "status": status }
                }))
                .expect("test completion should deserialize"),
            ),
        )
    }

    async fn wait_for_steer_requests(controller: &FakeCodexController, count: usize) {
        timeout(Duration::from_secs(1), async {
            loop {
                let sent = controller
                    .requests()
                    .await
                    .iter()
                    .filter(|request| request.method == codex_codes::protocol::methods::TURN_STEER)
                    .count();
                if sent >= count {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the turn/steer request must be issued");
    }

    fn steer_in_background(
        harness: &Arc<CodexHarness>,
        thread: &ThreadHandle,
        turn: TurnId,
        input_id: InputId,
        text: &str,
    ) -> tokio::task::JoinHandle<Result<(), HarnessError>> {
        let harness = harness.clone();
        let thread = thread.clone();
        let text = text.to_owned();
        tokio::spawn(async move { harness.steer_turn(&thread, turn, input_id, text).await })
    }

    /// The failed row a steer settled with, from the thread's stream.
    async fn failed_steer_row_on(stream: &mut AgentEventStream, input_id: InputId) -> SteerFailure {
        let row = recv_matching_event(stream, "the steer's failed row", |event| {
            matches!(event, AgentEvent::ItemCompleted { item, .. }
                if matches!(&item.payload, ItemPayload::UserMessage { input_id: Some(id), failure: Some(_), .. } if *id == input_id))
        })
        .await;
        match row {
            AgentEvent::ItemCompleted { item, .. } => match item.payload {
                ItemPayload::UserMessage {
                    failure: Some(failure),
                    ..
                } => failure,
                other => panic!("expected a failed user message, got {other:?}"),
            },
            other => panic!("expected an item completion, got {other:?}"),
        }
    }

    /// `turn/steer` only queues a steer; the adapter answers once its echo arrives (spec SO2).
    #[tokio::test]
    async fn codex_worker_steers_the_exact_active_turn_and_answers_at_its_echo() {
        let (harness, controller) = spawn_fake_harness();
        assert!(harness.capabilities().turn_steering);
        let thread = harness
            .open_thread(open_opts(ThreadId::new(), None))
            .await
            .unwrap();
        let turn = harness
            .start_turn(
                &thread,
                UserInput::text("initial input"),
                build_turn_overrides(),
            )
            .await
            .unwrap();
        let native_turn = controller.started_turns().await[0].native_turn_id.clone();
        let mut stream = harness.subscribe(&thread);
        let input_id = InputId::new();
        let steer = steer_in_background(&harness, &thread, turn, input_id, "additional direction");
        wait_for_steer_requests(&controller, 1).await;

        let requests = controller.requests().await;
        let request = requests
            .iter()
            .find(|request| request.method == codex_codes::protocol::methods::TURN_STEER)
            .expect("turn/steer request should be recorded");
        assert_eq!(request.params["threadId"], thread.harness_thread_id);
        assert_eq!(request.params["expectedTurnId"], native_turn);
        assert_eq!(
            request.params["input"],
            json!([{ "type": "text", "text": "additional direction" }])
        );
        assert_eq!(request.params["clientUserMessageId"], input_id.to_string());
        tokio::task::yield_now().await;
        assert!(!steer.is_finished(), "queued is not delivered: the echo is");

        controller
            .send_server_message(steer_echo(
                &thread.harness_thread_id,
                &native_turn,
                input_id,
                "additional direction",
            ))
            .await;
        timeout(Duration::from_secs(1), steer)
            .await
            .expect("the echo settles the steer")
            .unwrap()
            .expect("an echoed steer reached the agent");
        recv_matching_event(&mut stream, "the steer's echo", |event| {
            matches!(event, AgentEvent::ItemCompleted { item, .. }
                if matches!(&item.payload, ItemPayload::UserMessage { input_id: Some(id), failure: None, .. } if *id == input_id))
        })
        .await;
    }

    #[tokio::test]
    async fn codex_worker_rejects_missing_and_stale_local_turns_without_an_rpc() {
        let (harness, controller) = spawn_fake_harness();
        let thread = harness
            .open_thread(open_opts(ThreadId::new(), None))
            .await
            .unwrap();
        let mut stream = harness.subscribe(&thread);
        let too_soon = InputId::new();
        let no_active = harness
            .steer_turn(&thread, TurnId::new(), too_soon, "too soon".into())
            .await
            .expect_err("a thread without an active turn cannot be steered");
        // Refused before any request, it still ends with its row (spec SO2).
        assert_eq!(
            failed_steer_row_on(&mut stream, too_soon).await.reason,
            SteerFailureReason::Refused
        );
        assert!(
            matches!(no_active, HarnessError::Protocol(message) if message.contains("no active turn"))
        );

        let turn = harness
            .start_turn(&thread, UserInput::text("initial"), build_turn_overrides())
            .await
            .unwrap();
        let stale = TurnId::new();
        assert_ne!(turn, stale);
        let wrong_turn = InputId::new();
        let stale_error = harness
            .steer_turn(&thread, stale, wrong_turn, "wrong turn".into())
            .await
            .expect_err("a stale local turn id must be rejected");
        assert_eq!(
            failed_steer_row_on(&mut stream, wrong_turn).await.reason,
            SteerFailureReason::Refused
        );
        assert!(
            matches!(stale_error, HarnessError::Protocol(message) if message.contains("stale turn"))
        );
        assert_eq!(
            controller
                .requests()
                .await
                .iter()
                .filter(|request| request.method == codex_codes::protocol::methods::TURN_STEER)
                .count(),
            0
        );
    }

    /// Codex's error answer to `turn/steer` is a refusal: a refused row, then the error; the turn
    /// stays steerable.
    #[tokio::test]
    async fn codex_worker_reports_a_refused_steer_with_its_row() {
        let (harness, controller) = spawn_fake_harness();
        let thread = harness
            .open_thread(open_opts(ThreadId::new(), None))
            .await
            .unwrap();
        let turn = harness
            .start_turn(&thread, UserInput::text("initial"), build_turn_overrides())
            .await
            .unwrap();
        let native_turn = controller.started_turns().await[0].native_turn_id.clone();
        let mut stream = harness.subscribe(&thread);
        controller
            .refuse_steers(Some("cannot steer a review turn"))
            .await;

        let refused = InputId::new();
        let error = harness
            .steer_turn(&thread, turn, refused, "direction".into())
            .await
            .expect_err("Codex refused the steer");
        assert!(
            matches!(&error, HarnessError::Transport(message) if message.contains("review turn"))
        );
        let failure = failed_steer_row_on(&mut stream, refused).await;
        assert_eq!(failure.reason, SteerFailureReason::Refused);
        assert!(
            failure
                .detail
                .is_some_and(|detail| detail.contains("review turn"))
        );

        controller.refuse_steers(None).await;
        let retried = InputId::new();
        let steer = steer_in_background(&harness, &thread, turn, retried, "retry");
        wait_for_steer_requests(&controller, 2).await;
        controller
            .send_server_message(steer_echo(
                &thread.harness_thread_id,
                &native_turn,
                retried,
                "retry",
            ))
            .await;
        steer
            .await
            .unwrap()
            .expect("a refusal must not clear active turn state");
    }

    /// An answer naming another turn is unclear, not a refusal: Codex may have queued the steer, so
    /// it waits for its echo, which settles it (spec SO2).
    #[tokio::test]
    async fn codex_worker_waits_out_an_unclear_steer_answer() {
        let (harness, controller) = spawn_fake_harness();
        let thread = harness
            .open_thread(open_opts(ThreadId::new(), None))
            .await
            .unwrap();
        let turn = harness
            .start_turn(&thread, UserInput::text("initial"), build_turn_overrides())
            .await
            .unwrap();
        let native_turn = controller.started_turns().await[0].native_turn_id.clone();
        controller
            .steer_response_turn_id(Some("foreign-native-turn"))
            .await;
        let input_id = InputId::new();
        let steer = steer_in_background(&harness, &thread, turn, input_id, "direction");
        wait_for_steer_requests(&controller, 1).await;
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!steer.is_finished(), "an unclear answer settles nothing");
        controller
            .send_server_message(steer_echo(
                &thread.harness_thread_id,
                &native_turn,
                input_id,
                "direction",
            ))
            .await;
        steer
            .await
            .unwrap()
            .expect("the echo says the steer reached the agent");
    }

    /// The echo settles a steer whatever its answer says when it comes: no second row follows.
    #[tokio::test]
    async fn codex_worker_settles_a_steer_once_by_its_echo() {
        let (harness, controller) = spawn_fake_harness();
        let thread = harness
            .open_thread(open_opts(ThreadId::new(), None))
            .await
            .unwrap();
        let turn = harness
            .start_turn(&thread, UserInput::text("initial"), build_turn_overrides())
            .await
            .unwrap();
        let native_turn = controller.started_turns().await[0].native_turn_id.clone();
        let mut stream = harness.subscribe(&thread);
        controller
            .hang_method(codex_codes::protocol::methods::TURN_STEER)
            .await;
        let input_id = InputId::new();
        let steer = steer_in_background(&harness, &thread, turn, input_id, "echoed first");
        wait_for_steer_requests(&controller, 1).await;
        controller
            .send_server_message(steer_echo(
                &thread.harness_thread_id,
                &native_turn,
                input_id,
                "echoed first",
            ))
            .await;
        steer.await.unwrap().expect("the echo settles it");
        controller.refuse_steers(Some("late refusal")).await;
        controller
            .resume_method(codex_codes::protocol::methods::TURN_STEER)
            .await;
        controller
            .send_server_message(native_turn_end(
                &thread.harness_thread_id,
                &native_turn,
                "completed",
            ))
            .await;
        recv_matching_event(&mut stream, "the turn's completion", |event| {
            matches!(event, AgentEvent::TurnCompleted { .. })
        })
        .await;
        let mut rows = 0;
        while let Some(Ok(event)) = stream.try_recv() {
            if matches!(&event, AgentEvent::ItemCompleted { item, .. }
                if matches!(&item.payload, ItemPayload::UserMessage { failure: Some(_), .. }))
            {
                rows += 1;
            }
        }
        assert_eq!(rows, 0, "a settled steer gets no failed row");
    }

    /// Codex's stream ending mid-turn still settles every waiting steer: a `lost` row before the
    /// turn's synthesized completion, so it is an item of the turn.
    #[tokio::test]
    async fn codex_worker_reports_waiting_steers_lost_when_its_stream_fails() {
        let (harness, controller) = spawn_fake_harness();
        let thread = harness
            .open_thread(open_opts(ThreadId::new(), None))
            .await
            .unwrap();
        let turn = harness
            .start_turn(&thread, UserInput::text("initial"), build_turn_overrides())
            .await
            .unwrap();
        let mut stream = harness.subscribe(&thread);
        controller
            .hang_method(codex_codes::protocol::methods::TURN_STEER)
            .await;
        let input_id = InputId::new();
        let steer = steer_in_background(&harness, &thread, turn, input_id, "in flight");
        wait_for_steer_requests(&controller, 1).await;
        controller
            .send_stream_error(CodexStreamError::Fatal(HarnessError::Transport(
                "codex crashed".into(),
            )))
            .await;
        let failure = failed_steer_row_on(&mut stream, input_id).await;
        assert_eq!(failure.reason, SteerFailureReason::Lost);
        recv_matching_event(
            &mut stream,
            "the synthesized completion after the row",
            |event| matches!(event, AgentEvent::TurnCompleted { turn: done, .. } if *done == turn),
        )
        .await;
        let error = steer.await.unwrap().expect_err("its fate is unknown");
        assert!(matches!(error, HarnessError::Transport(_)));
    }

    /// The `turn/steer` answer is not waited for: the echo settles the steer without it.
    #[tokio::test]
    async fn codex_worker_settles_a_steer_by_its_echo_when_the_answer_never_comes() {
        let (harness, controller) = spawn_fake_harness();
        let thread = harness
            .open_thread(open_opts(ThreadId::new(), None))
            .await
            .unwrap();
        let turn = harness
            .start_turn(&thread, UserInput::text("initial"), build_turn_overrides())
            .await
            .unwrap();
        let native_turn = controller.started_turns().await[0].native_turn_id.clone();
        controller
            .hang_method(codex_codes::protocol::methods::TURN_STEER)
            .await;
        let input_id = InputId::new();
        let steer = steer_in_background(&harness, &thread, turn, input_id, "unanswered");
        wait_for_steer_requests(&controller, 1).await;
        controller
            .send_server_message(steer_echo(
                &thread.harness_thread_id,
                &native_turn,
                input_id,
                "unanswered",
            ))
            .await;
        timeout(Duration::from_secs(1), steer)
            .await
            .expect("the echo settles the steer without the answer")
            .unwrap()
            .expect("an echoed steer reached the agent");
    }

    /// A turn that ends without the steer's echo did not take it in: its failed row comes before the
    /// turn's completion, so it is an item of the turn (spec SO2).
    #[tokio::test]
    async fn codex_worker_fails_a_steer_its_turn_ends_without() {
        let (harness, controller) = spawn_fake_harness();
        let thread = harness
            .open_thread(open_opts(ThreadId::new(), None))
            .await
            .unwrap();
        let turn = harness
            .start_turn(&thread, UserInput::text("initial"), build_turn_overrides())
            .await
            .unwrap();
        let native_turn = controller.started_turns().await[0].native_turn_id.clone();
        let mut stream = harness.subscribe(&thread);
        let input_id = InputId::new();
        let steer = steer_in_background(&harness, &thread, turn, input_id, "blocked by a hook");
        wait_for_steer_requests(&controller, 1).await;
        controller
            .send_server_message(native_turn_end(
                &thread.harness_thread_id,
                &native_turn,
                "completed",
            ))
            .await;

        let failure = failed_steer_row_on(&mut stream, input_id).await;
        assert_eq!(failure.reason, SteerFailureReason::NotTakenIn);
        recv_matching_event(
            &mut stream,
            "the turn's completion after the row",
            |event| matches!(event, AgentEvent::TurnCompleted { turn: done, .. } if *done == turn),
        )
        .await;
        let error = steer
            .await
            .unwrap()
            .expect_err("the steer never reached the agent");
        assert!(matches!(error, HarnessError::Protocol(_)));
    }

    /// Stop is never blocked by a waiting steer; the interrupted turn then fails it as interrupted.
    #[tokio::test]
    async fn codex_worker_interrupts_while_a_steer_waits() {
        let (harness, controller) = spawn_fake_harness();
        let thread = harness
            .open_thread(open_opts(ThreadId::new(), None))
            .await
            .unwrap();
        let turn = harness
            .start_turn(&thread, UserInput::text("initial"), build_turn_overrides())
            .await
            .unwrap();
        let native_turn = controller.started_turns().await[0].native_turn_id.clone();
        let mut stream = harness.subscribe(&thread);
        controller
            .hang_method(codex_codes::protocol::methods::TURN_STEER)
            .await;
        let input_id = InputId::new();
        let steer = steer_in_background(&harness, &thread, turn, input_id, "pending direction");
        wait_for_steer_requests(&controller, 1).await;

        timeout(Duration::from_secs(1), harness.interrupt(&thread))
            .await
            .expect("interrupt must not wait for a steer")
            .expect("interrupt must bypass a pending steering response");
        assert!(!steer.is_finished(), "the steer waits for its turn's end");
        let methods: Vec<String> = controller
            .requests()
            .await
            .iter()
            .map(|request| request.method.clone())
            .collect();
        let steer_position = methods
            .iter()
            .position(|method| method == codex_codes::protocol::methods::TURN_STEER)
            .expect("turn/steer request position");
        let interrupt_position = methods
            .iter()
            .position(|method| method == codex_codes::protocol::methods::TURN_INTERRUPT)
            .expect("turn/interrupt request position");
        assert!(steer_position < interrupt_position);

        controller
            .send_server_message(native_turn_end(
                &thread.harness_thread_id,
                &native_turn,
                "interrupted",
            ))
            .await;
        let failure = failed_steer_row_on(&mut stream, input_id).await;
        assert_eq!(failure.reason, SteerFailureReason::Interrupted);
        steer
            .await
            .unwrap()
            .expect_err("Codex drops a queued steer when its turn is interrupted");
    }

    /// Codex going away still settles every waiting steer, with a `lost` row: it may have reached
    /// the agent.
    #[tokio::test]
    async fn codex_worker_reports_waiting_steers_lost_at_shutdown() {
        let (harness, controller) = spawn_fake_harness();
        let thread = harness
            .open_thread(open_opts(ThreadId::new(), None))
            .await
            .unwrap();
        let turn = harness
            .start_turn(&thread, UserInput::text("initial"), build_turn_overrides())
            .await
            .unwrap();
        let mut stream = harness.subscribe(&thread);
        controller
            .hang_method(codex_codes::protocol::methods::TURN_STEER)
            .await;
        let input_id = InputId::new();
        let steer = steer_in_background(&harness, &thread, turn, input_id, "in flight");
        wait_for_steer_requests(&controller, 1).await;

        harness.shutdown().await.expect("shutdown completes");
        let failure = failed_steer_row_on(&mut stream, input_id).await;
        assert_eq!(failure.reason, SteerFailureReason::Lost);
        let error = steer.await.unwrap().expect_err("its fate is unknown");
        assert!(matches!(error, HarnessError::Transport(_)));
    }

    #[tokio::test]
    async fn codex_worker_shutdown_fails_pending_steering_without_waiting_for_an_answer() {
        let (harness, controller) = spawn_fake_harness();
        let thread = harness
            .open_thread(open_opts(ThreadId::new(), None))
            .await
            .unwrap();
        let turn = harness
            .start_turn(&thread, UserInput::text("initial"), build_turn_overrides())
            .await
            .unwrap();
        controller
            .hang_method(codex_codes::protocol::methods::TURN_STEER)
            .await;

        let steer_harness = harness.clone();
        let steer_thread = thread.clone();
        let steer = tokio::spawn(async move {
            steer_harness
                .steer_turn(
                    &steer_thread,
                    turn,
                    InputId::new(),
                    "pending direction".into(),
                )
                .await
        });
        timeout(Duration::from_secs(1), async {
            loop {
                if controller
                    .requests()
                    .await
                    .iter()
                    .any(|request| request.method == codex_codes::protocol::methods::TURN_STEER)
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the pending turn/steer request must be issued");

        harness.shutdown().await.expect("shutdown should complete");
        let steering_error = steer
            .await
            .expect("steering task should join")
            .expect_err("shutdown must fail pending steering");
        assert!(
            matches!(steering_error, HarnessError::Transport(message) if message.contains("shut down"))
        );
    }

    #[tokio::test]
    async fn codex_worker_opens_new_thread_while_turn_is_active() {
        let (harness, controller) = spawn_fake_harness();
        let first = harness
            .open_thread(open_opts(ThreadId::new(), None))
            .await
            .unwrap();
        harness
            .start_turn(
                &first,
                UserInput::text("keep running"),
                build_turn_overrides(),
            )
            .await
            .unwrap();

        let second = timeout(
            Duration::from_secs(1),
            harness.open_thread(open_opts(ThreadId::new(), None)),
        )
        .await
        .expect("opening another thread must not wait for the active turn")
        .unwrap();

        assert_eq!(second.harness_thread_id, "native-thread-2");
        assert_eq!(
            controller
                .requests()
                .await
                .iter()
                .filter(|req| req.method == codex_codes::protocol::methods::THREAD_START)
                .count(),
            2
        );
    }

    #[tokio::test]
    async fn thread_start_adds_giskard_frontend_developer_instructions() {
        let (harness, controller) = spawn_fake_harness();
        harness
            .open_thread(open_opts(ThreadId::new(), None))
            .await
            .unwrap();

        let requests = controller.requests().await;
        let start = requests
            .iter()
            .find(|req| req.method == codex_codes::protocol::methods::THREAD_START)
            .expect("thread/start was sent");
        assert_eq!(
            start.params["developerInstructions"],
            giskard_harness::GISKARD_FRONTEND_INSTRUCTIONS
        );
        assert!(
            start
                .params
                .get("baseInstructions")
                .is_none_or(Value::is_null),
            "Codex's base prompt must be kept, not replaced"
        );
    }

    #[tokio::test]
    async fn codex_worker_ignores_non_json_stdout_during_an_active_turn() {
        let (harness, controller) = spawn_fake_harness();
        let thread = harness
            .open_thread(open_opts(ThreadId::new(), None))
            .await
            .unwrap();
        harness
            .start_turn(
                &thread,
                UserInput::text("keep running"),
                build_turn_overrides(),
            )
            .await
            .unwrap();
        let native_turn = controller.started_turns().await[0].native_turn_id.clone();
        let mut stream = harness.subscribe(&thread);

        controller
            .send_stream_error(CodexStreamError::NonJsonStdout {
                parse_error: "expected value at line 1 column 1".into(),
                raw_preview: "leaked command output".into(),
                raw_bytes: 21,
            })
            .await;
        controller
            .send_server_message(codex_codes::ServerMessage::Notification(
                codex_codes::messages::Notification::TurnCompleted(
                    serde_json::from_value(json!({
                        "threadId": thread.harness_thread_id,
                        "turn": { "id": native_turn, "status": "completed" }
                    }))
                    .expect("test completion should deserialize"),
                ),
            ))
            .await;
        recv_matching_event(
            &mut stream,
            "turn completion after non-JSON stdout",
            |event| {
                matches!(event, AgentEvent::TurnCompleted { status, .. }
                if status.kind == TurnStatusKind::Completed)
            },
        )
        .await;

        let models = timeout(Duration::from_secs(1), harness.list_models())
            .await
            .expect("a consumed non-JSON line must not close the worker")
            .unwrap();
        assert_eq!(models.len(), 2);

        let second = timeout(
            Duration::from_secs(1),
            harness.open_thread(open_opts(ThreadId::new(), None)),
        )
        .await
        .expect("the worker must continue accepting thread operations")
        .unwrap();
        assert_eq!(second.harness_thread_id, "native-thread-2");
    }

    #[tokio::test]
    async fn fatal_stream_error_closes_worker_during_compaction() {
        let (harness, controller) = spawn_fake_harness();
        let thread = harness
            .open_thread(open_opts(ThreadId::new(), None))
            .await
            .unwrap();
        let compact_harness = harness.clone();
        let compact_thread = thread.clone();
        let compact =
            tokio::spawn(async move { compact_harness.compact_thread(&compact_thread).await });
        tokio::task::yield_now().await;
        controller
            .send_stream_error(CodexStreamError::Fatal(HarnessError::Transport(
                "connection lost".into(),
            )))
            .await;
        compact.await.unwrap().unwrap();
        timeout(Duration::from_secs(1), async {
            while !harness.worker_queue.is_closed() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("fatal stream error must close the worker");

        assert!(matches!(
            harness.list_models().await,
            Err(HarnessError::Transport(message)) if message == "background task closed"
        ));
    }

    #[tokio::test]
    async fn codex_worker_resumes_thread_while_turn_is_active() {
        let (harness, controller) = spawn_fake_harness();
        let first = harness
            .open_thread(open_opts(ThreadId::new(), None))
            .await
            .unwrap();
        harness
            .start_turn(
                &first,
                UserInput::text("keep running"),
                build_turn_overrides(),
            )
            .await
            .unwrap();
        let resumed_thread = ThreadId::new();

        let resumed = timeout(
            Duration::from_secs(1),
            harness.open_thread(open_opts(resumed_thread, Some("native-existing"))),
        )
        .await
        .expect("resuming another thread must not wait for the active turn")
        .unwrap();

        assert_eq!(resumed.thread, resumed_thread);
        assert_eq!(resumed.harness_thread_id, "native-existing");
        assert_eq!(
            resumed.parent_harness_thread_id.as_deref(),
            Some("native-parent")
        );
        assert!(controller.requests().await.iter().any(|req| {
            req.method == codex_codes::protocol::methods::THREAD_RESUME
                && req.params["threadId"] == "native-existing"
                && req.params["model"] == "gpt-5.5"
                && req.params["modelProvider"] == "openai"
                && req.params["excludeTurns"] == true
                && req.params["developerInstructions"]
                    == giskard_harness::GISKARD_FRONTEND_INSTRUCTIONS
        }));
        assert_eq!(
            resumed.resumed_model,
            Some(ModelRef {
                provider: "openai".into(),
                model: "gpt-5.5".into(),
                reasoning_effort: Some(Effort::new("high")),
            })
        );
    }

    #[tokio::test]
    async fn normal_resume_keeps_fresh_thread_recovery_after_missing_rollout() {
        let thread = ThreadId::new();
        let bootstrap = HarnessBootstrap {
            known_threads: vec![giskard_harness::KnownThreadBinding {
                harness_thread_id: "native-missing".into(),
                thread_id: thread,
            }],
        };
        let (harness, controller) = spawn_fake_harness_with_bootstrap(bootstrap);
        let original_sender =
            sender_for_thread(&harness.senders, thread).expect("bootstrap sender exists");
        controller.fail_thread_resume_missing_rollout(1).await;

        let opened = harness
            .open_thread(open_opts(thread, Some("native-missing")))
            .await
            .unwrap();

        assert_eq!(opened.thread, thread);
        assert_eq!(opened.harness_thread_id, "native-thread-1");
        assert!(Arc::ptr_eq(
            &original_sender,
            &sender_for_thread(&harness.senders, thread).expect("replacement sender exists")
        ));
        assert_eq!(
            opened.warning.as_ref().map(|warning| warning.code.as_str()),
            Some("codex_resume_failed")
        );
        let requests = controller.requests().await;
        assert_eq!(
            requests
                .iter()
                .filter(|request| request.method == codex_codes::protocol::methods::THREAD_RESUME)
                .count(),
            1
        );
        assert_eq!(
            requests
                .iter()
                .filter(|request| request.method == codex_codes::protocol::methods::THREAD_START)
                .count(),
            1
        );
    }

    #[tokio::test]
    async fn codex_worker_starts_other_thread_turn_while_first_turn_is_active() {
        let (harness, controller) = spawn_fake_harness();
        let first = harness
            .open_thread(open_opts(ThreadId::new(), None))
            .await
            .unwrap();
        let second = harness
            .open_thread(open_opts(ThreadId::new(), None))
            .await
            .unwrap();
        harness
            .start_turn(
                &first,
                UserInput::text("keep running"),
                build_turn_overrides(),
            )
            .await
            .unwrap();

        let second_turn = timeout(
            Duration::from_secs(1),
            harness.start_turn(
                &second,
                UserInput::text("run concurrently"),
                build_turn_overrides(),
            ),
        )
        .await
        .expect("starting another thread turn must not wait for the first turn")
        .unwrap();

        let started = controller.started_turns().await;
        assert_eq!(started.len(), 2);
        assert_eq!(started[0].native_thread_id, first.harness_thread_id);
        assert_eq!(started[1].native_thread_id, second.harness_thread_id);
        assert_ne!(started[0].native_turn_id, started[1].native_turn_id);
        assert!(second_turn != TurnId::default());
    }

    #[tokio::test]
    async fn codex_worker_pending_server_request_does_not_block_other_thread_start() {
        let (harness, controller) = spawn_fake_harness();
        let first = harness
            .open_thread(open_opts(ThreadId::new(), None))
            .await
            .unwrap();
        let first_turn = harness
            .start_turn(&first, UserInput::text("ask later"), build_turn_overrides())
            .await
            .unwrap();
        let first_native_turn = controller.started_turns().await[0].native_turn_id.clone();
        let mut first_stream = harness.subscribe(&first);

        controller
            .send_server_message(generic_user_input_request(
                "server_req",
                &first.harness_thread_id,
                &first_native_turn,
            ))
            .await;
        let event = recv_matching_event(&mut first_stream, "server request", |event| {
            matches!(
                event,
                AgentEvent::ServerRequestReceived {
                    thread,
                    turn,
                    request,
                } if *thread == first.thread
                    && *turn == Some(first_turn)
                    && request.id == ServerRequestId("server_req".into())
            )
        })
        .await;
        assert!(matches!(event, AgentEvent::ServerRequestReceived { .. }));

        let second = harness
            .open_thread(open_opts(ThreadId::new(), None))
            .await
            .unwrap();
        timeout(
            Duration::from_secs(1),
            harness.start_turn(
                &second,
                UserInput::text("not blocked"),
                build_turn_overrides(),
            ),
        )
        .await
        .expect("pending server request in one thread must not block another thread")
        .unwrap();
    }

    #[tokio::test]
    async fn codex_worker_routes_server_request_response_while_other_thread_is_active() {
        let (harness, controller) = spawn_fake_harness();
        let first = harness
            .open_thread(open_opts(ThreadId::new(), None))
            .await
            .unwrap();
        let second = harness
            .open_thread(open_opts(ThreadId::new(), None))
            .await
            .unwrap();
        harness
            .start_turn(
                &first,
                UserInput::text("ask a question"),
                build_turn_overrides(),
            )
            .await
            .unwrap();
        harness
            .start_turn(
                &second,
                UserInput::text("also running"),
                build_turn_overrides(),
            )
            .await
            .unwrap();
        let first_native_turn = controller.started_turns().await[0].native_turn_id.clone();
        let mut first_stream = harness.subscribe(&first);
        controller
            .send_server_message(generic_user_input_request(
                "server_req",
                &first.harness_thread_id,
                &first_native_turn,
            ))
            .await;
        recv_matching_event(&mut first_stream, "server request", |event| {
            matches!(
                event,
                AgentEvent::ServerRequestReceived { request, .. }
                    if request.id == ServerRequestId("server_req".into())
            )
        })
        .await;

        timeout(
            Duration::from_secs(1),
            harness.respond_server_request(
                ServerRequestId("server_req".into()),
                ServerRequestResponse::result(json!({"answer": true})),
            ),
        )
        .await
        .expect("server request response must be routed while another thread is active")
        .unwrap();

        let responses = controller.responses().await;
        assert_eq!(responses.len(), 1);
        assert_eq!(
            responses[0].id,
            codex_codes::jsonrpc::RequestId::String("server_req".into())
        );
        assert_eq!(responses[0].value, json!({"answer": true}));
        recv_matching_event(&mut first_stream, "server request resolution", |event| {
            matches!(
                event,
                AgentEvent::ServerRequestResolved { request_id, .. }
                    if *request_id == ServerRequestId("server_req".into())
            )
        })
        .await;
    }

    #[tokio::test]
    async fn server_request_response_is_written_before_the_resolved_event_is_appended() {
        let (harness, controller) = spawn_fake_harness();
        let thread = harness
            .open_thread(open_opts(ThreadId::new(), None))
            .await
            .unwrap();
        harness
            .start_turn(
                &thread,
                UserInput::text("ask a question"),
                build_turn_overrides(),
            )
            .await
            .unwrap();
        let native_turn = controller.started_turns().await[0].native_turn_id.clone();
        let mut stream = harness.subscribe(&thread);
        controller
            .send_server_message(generic_user_input_request(
                "ordered_server_req",
                &thread.harness_thread_id,
                &native_turn,
            ))
            .await;
        recv_matching_event(&mut stream, "server request", |event| {
            matches!(
                event,
                AgentEvent::ServerRequestReceived { request, .. }
                    if request.id == ServerRequestId("ordered_server_req".into())
            )
        })
        .await;

        controller.block_next_respond_json().await;
        let response_task = tokio::spawn({
            let harness = harness.clone();
            async move {
                harness
                    .respond_server_request(
                        ServerRequestId("ordered_server_req".into()),
                        ServerRequestResponse::result(json!({"answer": true})),
                    )
                    .await
            }
        });
        controller.wait_for_respond_json().await;
        assert!(
            stream.try_recv().is_none(),
            "resolved event must not be appended before the response write returns"
        );
        controller.release_respond_json().await;
        recv_matching_event(&mut stream, "server request resolution", |event| {
            matches!(
                event,
                AgentEvent::ServerRequestResolved { request_id, .. }
                    if *request_id == ServerRequestId("ordered_server_req".into())
            )
        })
        .await;

        let responses = controller.responses().await;
        assert_eq!(responses.len(), 1);
        assert_eq!(
            responses[0].id,
            codex_codes::jsonrpc::RequestId::String("ordered_server_req".into())
        );
        assert_eq!(responses[0].value, json!({"answer": true}));
        response_task.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn codex_worker_terminates_numeric_process_with_background_terminal_api() {
        let (harness, controller) = spawn_fake_harness();
        let thread = harness
            .open_thread(open_opts(ThreadId::new(), None))
            .await
            .unwrap();

        timeout(
            Duration::from_secs(1),
            harness.terminate_command(&thread, "123"),
        )
        .await
        .expect("terminate command should complete")
        .unwrap();

        let requests = controller.requests().await;
        assert!(requests.iter().any(|req| {
            req.method == THREAD_BACKGROUND_TERMINALS_TERMINATE
                && req.params["threadId"] == thread.harness_thread_id
                && req.params["processId"] == "123"
        }));
        assert!(!requests.iter().any(|req| {
            req.method == codex_codes::protocol::methods::TURN_INTERRUPT
                || req.method == codex_codes::protocol::methods::COMMAND_EXEC_TERMINATE
        }));
    }

    #[tokio::test]
    async fn codex_worker_terminates_non_numeric_process_with_command_exec_api() {
        let (harness, controller) = spawn_fake_harness();
        let thread = harness
            .open_thread(open_opts(ThreadId::new(), None))
            .await
            .unwrap();

        timeout(
            Duration::from_secs(1),
            harness.terminate_command(&thread, "session-a"),
        )
        .await
        .expect("terminate command should complete")
        .unwrap();

        let requests = controller.requests().await;
        assert!(requests.iter().any(|req| {
            req.method == codex_codes::protocol::methods::COMMAND_EXEC_TERMINATE
                && req.params["processId"] == "session-a"
        }));
        assert!(!requests.iter().any(|req| {
            req.method == THREAD_BACKGROUND_TERMINALS_TERMINATE
                || req.method == codex_codes::protocol::methods::TURN_INTERRUPT
        }));
    }

    #[tokio::test]
    async fn resumed_usage_is_forwarded_as_a_turnless_thread_update() {
        let (harness, controller) = spawn_fake_harness();
        let (updates, mut update_stream) = giskard_harness::thread_update_channel();
        let thread = ThreadId::new();
        harness
            .open_thread(OpenThreadOptions {
                project: ProjectId::new(),
                thread,
                workspace_root: PathBuf::from("/tmp"),
                resume: Some("native-existing".into()),
                initial_model: test_model(None),
                updates,
            })
            .await
            .unwrap();
        controller
            .send_server_message(codex_codes::ServerMessage::Notification(
                codex_codes::messages::Notification::ThreadTokenUsageUpdated(
                    serde_json::from_value(json!({
                        "threadId": "native-existing", "turnId": "historical-turn",
                        "tokenUsage": { "last": { "cachedInputTokens": 0, "inputTokens": 1,
                            "outputTokens": 1, "reasoningOutputTokens": 0, "totalTokens": 2 },
                            "total": { "cachedInputTokens": 0, "inputTokens": 1,
                            "outputTokens": 1, "reasoningOutputTokens": 0, "totalTokens": 2 },
                            "modelContextWindow": 258400 }
                    }))
                    .unwrap(),
                ),
            ))
            .await;
        let update = timeout(Duration::from_secs(1), update_stream.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            update,
            ThreadUpdate::ContextWindowRestored {
                model: test_model(Some(giskard_core::model::Effort("high".into()))),
                context_window: 258_400,
            }
        );
    }

    #[tokio::test]
    async fn codex_list_providers_reads_the_config_model_providers_table() {
        let (harness, controller) = spawn_fake_harness();

        assert!(
            harness.capabilities().provider_listing,
            "Codex harness should advertise provider listing"
        );

        let providers = timeout(Duration::from_secs(1), harness.list_providers())
            .await
            .expect("list_providers should complete")
            .expect("list_providers should succeed");

        let by_id = |id: &str| {
            providers
                .iter()
                .find(|p| p.id == id)
                .unwrap_or_else(|| panic!("provider {id} missing from {providers:?}"))
                .clone()
        };

        // Built-ins are always routable even though Codex never lists them in `model_providers`.
        for built_in in CODEX_BUILT_IN_PROVIDER_IDS {
            assert!(
                providers.iter().any(|p| p.id == built_in),
                "built-in {built_in} should be routable: {providers:?}"
            );
        }

        let litellm = by_id("litellm");
        assert_eq!(litellm.name.as_deref(), Some("LiteLLM"));
        assert_eq!(
            litellm.base_url.as_deref(),
            Some("http://127.0.0.1:4000/v1")
        );
        assert_eq!(
            litellm.auth,
            Some(ProviderAuth::Env("LITELLM_KEY".into())),
            "env_key should map to the env arm"
        );
        assert_eq!(
            litellm
                .http_headers
                .literal()
                .get("X-Literal")
                .map(String::as_str),
            Some("literal-secret-never-log")
        );
        assert_eq!(
            litellm
                .http_headers
                .from_env()
                .get("X-Tenant")
                .map(String::as_str),
            Some("LITELLM_TENANT")
        );
        assert!(
            !format!("{litellm:?}").contains("literal-secret-never-log"),
            "provider diagnostics must redact literal header values"
        );

        // Codex defaults an omitted `name` to "", which is absence, not a display name.
        let unnamed = by_id("unnamed");
        assert_eq!(unnamed.name, None);
        assert_eq!(unnamed.auth, None);

        // `[model_providers.opencodex.auth]` — a command whose stdout is the bearer token.
        let opencodex = by_id("opencodex");
        assert_eq!(
            opencodex.auth,
            Some(ProviderAuth::Command(ProviderAuthCommand {
                command: "sh".into(),
                args: vec!["-c".into(), "printf %s \"$OPENCODEX_KEY\"".into()],
                cwd: Some(PathBuf::from("/tmp")),
                timeout: Duration::from_millis(2500),
            })),
            "the auth table should map to the command arm, timeout included"
        );

        // An `auth` table Giskard cannot make sense of must not fail the whole provider listing.
        // The provider still resolves by its `env_key`.
        let unfamiliar = by_id("unfamiliar-auth");
        assert_eq!(
            unfamiliar.auth,
            Some(ProviderAuth::Env("FALLBACK_KEY".into())),
            "an auth table with no usable command falls back rather than failing the read"
        );
        assert_eq!(
            unfamiliar.base_url.as_deref(),
            Some("http://127.0.0.1:7000/v1"),
            "the rest of the entry survives"
        );

        let requests = controller.requests().await;
        assert!(
            requests.iter().any(|req| req.method == "config/read"),
            "list_providers should issue a config/read request"
        );
    }

    #[tokio::test]
    async fn listed_providers_carry_the_instance_overlay() {
        let overlay = EnvOverlay::new([(
            "CODEX_HOME".to_string(),
            "/home/you/.codex-nightly".to_string(),
        )]);
        let (harness, _controller) =
            spawn_fake_harness_with(overlay.clone(), HarnessBootstrap::default());
        let providers = timeout(Duration::from_secs(1), harness.list_providers())
            .await
            .expect("list_providers should complete")
            .expect("list_providers should succeed");
        assert!(!providers.is_empty());
        for provider in &providers {
            assert_eq!(provider.env, overlay, "{} lacks the overlay", provider.id);
        }
    }

    #[test]
    fn app_server_builder_maps_every_option() {
        let options = CodexLaunchOptions {
            command: Some(PathBuf::from("/bin/true")),
            args: vec!["--foo".into()],
            env: EnvOverlay::new([("CODEX_HOME".to_string(), "/tmp/x".to_string())]),
            profile: Some("nightly".into()),
            project_id: Some(ProjectId::new()),
            declaration: Some("codex-nightly".into()),
        };
        let command = app_server_builder(&options)
            .build_command_sync()
            .expect("an absolute command needs no PATH lookup");
        assert_eq!(command.get_program(), "/bin/true");
        let args: Vec<_> = command.get_args().collect();
        assert_eq!(
            args,
            [
                "-c",
                "profile=nightly",
                "app-server",
                "--listen",
                "stdio://",
                "--foo"
            ]
        );
        let envs: Vec<_> = command.get_envs().collect();
        assert!(
            envs.contains(&(
                std::ffi::OsStr::new("CODEX_HOME"),
                Some(std::ffi::OsStr::new("/tmp/x"))
            )),
            "{envs:?}"
        );
    }

    #[test]
    fn default_launch_options_leave_the_sdk_defaults() {
        let command = app_server_builder(&CodexLaunchOptions {
            command: Some(PathBuf::from("/bin/true")),
            ..CodexLaunchOptions::default()
        })
        .build_command_sync()
        .expect("an absolute command needs no PATH lookup");
        let args: Vec<_> = command.get_args().collect();
        assert_eq!(args, ["app-server", "--listen", "stdio://"]);
        assert_eq!(command.get_envs().count(), 0);
    }

    #[test]
    fn blank_profile_is_rejected() {
        let options: CodexDeclarationOptions =
            toml_like_options(serde_json::json!({ "profile": "  " }));
        let err = options.validate().expect_err("a blank profile cannot work");
        assert!(err.contains("profile"), "{err}");
        let options: CodexDeclarationOptions =
            toml_like_options(serde_json::json!({ "profile": "nightly" }));
        assert!(options.validate().is_ok());
    }

    #[test]
    fn unknown_codex_option_is_rejected() {
        let err = serde_json::from_value::<CodexDeclarationOptions>(
            serde_json::json!({ "profiel": "nightly" }),
        )
        .expect_err("a typo must not be ignored");
        assert!(err.to_string().contains("unknown field `profiel`"), "{err}");
    }

    fn toml_like_options(value: serde_json::Value) -> CodexDeclarationOptions {
        serde_json::from_value(value).expect("options parse")
    }

    #[tokio::test]
    async fn codex_list_providers_surfaces_config_read_failure() {
        let (harness, controller) = spawn_fake_harness();
        controller.fail_config_read("config/read exploded").await;

        let result = timeout(Duration::from_secs(1), harness.list_providers())
            .await
            .expect("list_providers should complete");

        match result {
            Err(HarnessError::Transport(message)) => assert!(
                message.contains("config/read exploded"),
                "transport failure should carry the cause: {message}"
            ),
            other => panic!("expected a transport failure, got {other:?}"),
        }
    }

    #[test]
    fn malformed_untyped_provider_table_is_a_protocol_error() {
        let mut config = codex_codes::Config::default();
        config.additional.insert(
            "model_providers".into(),
            serde_json::json!(["not", "a", "provider", "table"]),
        );

        match configured_model_providers(&config) {
            Err(HarnessError::Protocol(message)) => {
                assert!(message.contains("invalid model_providers table"));
            }
            Ok(_) => panic!("expected protocol error, got providers"),
            Err(other) => panic!("expected protocol error, got {other}"),
        }
    }

    #[test]
    fn malformed_provider_entry_does_not_hide_valid_providers() {
        let mut config = codex_codes::Config::default();
        config.additional.insert(
            "model_providers".into(),
            serde_json::json!({
                "valid": {
                    "name": "Valid",
                    "env_key": "VALID_KEY",
                    "http_headers": null,
                    "env_http_headers": null
                },
                "malformed": { "name": ["not", "a", "string"] }
            }),
        );

        let providers = configured_model_providers(&config).unwrap();
        assert_eq!(providers.len(), 1);
        assert_eq!(
            providers
                .get("valid")
                .and_then(|provider| provider.name.as_deref()),
            Some("Valid")
        );
        let valid = providers.get("valid").unwrap();
        assert!(valid.http_headers.is_empty());
        assert!(valid.env_http_headers.is_empty());
    }

    #[test]
    fn provider_header_maps_normalize_missing_and_null_to_empty() {
        for value in [
            serde_json::json!({}),
            serde_json::json!({ "http_headers": null, "env_http_headers": null }),
        ] {
            let provider: CodexModelProvider = serde_json::from_value(value)
                .unwrap_or_else(|error| panic!("empty header maps should decode: {error}"));
            assert!(provider.http_headers.is_empty());
            assert!(provider.env_http_headers.is_empty());
        }

        let provider: CodexModelProvider = serde_json::from_value(serde_json::json!({
            "http_headers": { "X-Literal": "value" },
            "env_http_headers": { "X-Environment": "HEADER_ENV" }
        }))
        .unwrap_or_else(|error| panic!("populated header maps should decode: {error}"));
        assert_eq!(
            provider.http_headers.get("X-Literal").map(String::as_str),
            Some("value")
        );
        assert_eq!(
            provider
                .env_http_headers
                .get("X-Environment")
                .map(String::as_str),
            Some("HEADER_ENV")
        );
    }

    #[test]
    fn unsupported_unrelated_config_field_uses_narrow_projection() {
        let config = decode_codex_config(
            serde_json::json!({
                "config": {
                    "approval_policy": "futurePolicy",
                    "model_provider": "opencodex",
                    "model_providers": { "opencodex": { "name": "OpenCodex" } },
                    "sandbox_workspace_write": { "writable_roots": ["/tmp/cache"] }
                },
                "origins": {}
            }),
            "test_config_decode",
        )
        .unwrap();

        assert_eq!(config.model_provider.as_deref(), Some("opencodex"));
        assert!(config.additional.contains_key("model_providers"));
        assert_eq!(
            config
                .sandbox_workspace_write
                .and_then(|sandbox| sandbox.writable_roots),
            Some(vec!["/tmp/cache".into()])
        );
    }

    /// Without the routing provider there is no correct attribution, and guessing the default
    /// would put routes in the picker that do not exist for anyone whose effective provider is
    /// something else. The listing fails instead, which the caller already surfaces as a warning.
    #[tokio::test]
    async fn codex_list_models_fails_rather_than_guess_the_provider() {
        let (harness, controller) = spawn_fake_harness();
        controller.fail_config_read("config/read exploded").await;

        let result = timeout(Duration::from_secs(1), harness.list_models())
            .await
            .expect("list_models should complete");

        let err = result.expect_err("an unattributable catalog is not served");
        assert!(
            err.to_string().contains("config/read exploded"),
            "the real cause is reported: {err}"
        );
    }

    /// Codex's `model/list` names no provider, so the adapter attributes the catalog to the one
    /// Codex routes to. A config that sets `model_provider` is followed rather than defaulted.
    #[tokio::test]
    async fn codex_list_models_attributes_the_catalog_to_the_configured_provider() {
        let (harness, controller) = spawn_fake_harness();
        controller.set_config_model_provider("opencodex").await;

        let models = timeout(Duration::from_secs(1), harness.list_models())
            .await
            .expect("list_models should complete")
            .unwrap();

        assert!(!models.is_empty());
        assert!(
            models.iter().all(|m| m.provider == "opencodex"),
            "every entry follows Codex's routing provider: {:?}",
            models
                .iter()
                .map(|m| m.provider.as_str())
                .collect::<Vec<_>>()
        );
    }

    #[tokio::test]
    async fn codex_list_models_maps_model_list_rpc_to_descriptors() {
        let (harness, controller) = spawn_fake_harness();

        assert!(
            harness.capabilities().model_listing,
            "Codex harness should advertise model listing"
        );

        let models = timeout(Duration::from_secs(1), harness.list_models())
            .await
            .expect("list_models should complete")
            .unwrap();

        // The hidden Codex model is filtered out; only picker-visible models remain.
        assert_eq!(models.len(), 2);

        let flagship = &models[0];
        assert_eq!(flagship.model, "gpt-5.5");
        assert_eq!(flagship.display_name.as_deref(), Some("GPT-5.5"));
        assert!(
            flagship.supports_reasoning_effort,
            "gpt-5.5 advertises reasoning efforts"
        );
        // The exact effort levels from the catalog are preserved for the picker.
        assert_eq!(flagship.reasoning_efforts, vec!["medium", "high"]);
        // model/list carries no provider of its own, so entries are attributed to the provider
        // Codex routes to — `openai` here, the built-in default, since this config sets no
        // `model_provider`. Without that a stock setup has nothing to put in the picker.
        assert_eq!(flagship.provider, "openai");
        // The context window is still absent from this RPC.
        assert_eq!(
            flagship.context_window,
            ModelDescriptor::CONSERVATIVE_CONTEXT_WINDOW
        );

        let mini = &models[1];
        assert_eq!(mini.model, "gpt-5.5-mini");
        assert_eq!(mini.display_name.as_deref(), Some("GPT-5.5 mini"));
        assert!(
            mini.supports_reasoning_effort,
            "a non-none default is the sole effort when alternatives are empty"
        );
        assert_eq!(mini.reasoning_efforts, vec!["medium"]);

        assert!(
            controller
                .requests()
                .await
                .iter()
                .any(|req| req.method == codex_codes::protocol::methods::MODEL_LIST),
            "list_models should issue a model/list request"
        );
    }

    #[tokio::test]
    async fn codex_list_models_surfaces_transport_failure() {
        let (harness, controller) = spawn_fake_harness();
        controller.fail_model_list("model/list exploded").await;

        let result = timeout(Duration::from_secs(1), harness.list_models())
            .await
            .expect("list_models should complete");

        match result {
            Err(HarnessError::Transport(message)) => {
                assert!(
                    message.contains("model/list exploded"),
                    "unexpected error message: {message}"
                );
            }
            other => panic!("expected a transport error, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn codex_delete_is_idempotent_when_matching_rollout_is_missing() {
        let (harness, controller) = spawn_fake_harness();
        let thread = harness
            .open_thread(open_opts(ThreadId::new(), None))
            .await
            .unwrap();
        controller
            .fail_thread_delete(&format!(
                "JSON-RPC error (-32600): no rollout found for thread id {}",
                thread.harness_thread_id
            ))
            .await;

        timeout(Duration::from_secs(1), harness.delete_thread(&thread))
            .await
            .expect("delete_thread should complete")
            .expect("an already-absent matching rollout should be idempotent success");

        assert!(controller.requests().await.iter().any(|request| {
            request.method == codex_codes::protocol::methods::THREAD_DELETE
                && request.params["threadId"] == thread.harness_thread_id
        }));
    }

    #[tokio::test]
    async fn codex_delete_preserves_nonmatching_transport_failure() {
        let (harness, controller) = spawn_fake_harness();
        let thread = harness
            .open_thread(open_opts(ThreadId::new(), None))
            .await
            .unwrap();
        controller
            .fail_thread_delete(
                "JSON-RPC error (-32600): no rollout found for thread id different-thread",
            )
            .await;

        let error = timeout(Duration::from_secs(1), harness.delete_thread(&thread))
            .await
            .expect("delete_thread should complete")
            .expect_err("a nonmatching missing-rollout error must remain fatal");
        assert!(matches!(
            error,
            HarnessError::Transport(message) if message.ends_with("different-thread")
        ));
    }

    #[tokio::test]
    async fn codex_worker_surfaces_process_terminate_failure_without_interrupting_turn() {
        let (harness, controller) = spawn_fake_harness();
        controller.background_terminal_terminate_result(false).await;
        controller
            .fail_command_exec_terminate("no active command/exec for process id 123")
            .await;
        let thread = harness
            .open_thread(open_opts(ThreadId::new(), None))
            .await
            .unwrap();
        harness
            .start_turn(
                &thread,
                UserInput::text("run command"),
                build_turn_overrides(),
            )
            .await
            .unwrap();

        let err = timeout(
            Duration::from_secs(1),
            harness.terminate_command(&thread, "123"),
        )
        .await
        .expect("terminate command should complete")
        .expect_err("failed process termination should surface to the caller");
        assert!(
            matches!(err, HarnessError::Transport(message) if message.contains("no active command/exec"))
        );

        let requests = controller.requests().await;
        assert!(requests.iter().any(|req| {
            req.method == THREAD_BACKGROUND_TERMINALS_TERMINATE
                && req.params["threadId"] == thread.harness_thread_id
                && req.params["processId"] == "123"
        }));
        assert!(requests.iter().any(|req| {
            req.method == codex_codes::protocol::methods::COMMAND_EXEC_TERMINATE
                && req.params["processId"] == "123"
        }));
        assert!(
            !requests
                .iter()
                .any(|req| req.method == codex_codes::protocol::methods::TURN_INTERRUPT)
        );
    }

    #[tokio::test]
    async fn codex_worker_routes_approval_response_while_other_thread_is_active() {
        let (harness, controller) = spawn_fake_harness();
        let first = harness
            .open_thread(open_opts(ThreadId::new(), None))
            .await
            .unwrap();
        let second = harness
            .open_thread(open_opts(ThreadId::new(), None))
            .await
            .unwrap();
        harness
            .start_turn(
                &first,
                UserInput::text("needs approval"),
                build_turn_overrides(),
            )
            .await
            .unwrap();
        harness
            .start_turn(
                &second,
                UserInput::text("also running"),
                build_turn_overrides(),
            )
            .await
            .unwrap();
        let first_native_turn = controller.started_turns().await[0].native_turn_id.clone();
        let mut first_stream = harness.subscribe(&first);
        controller
            .send_server_message(command_approval_request(
                "approval_req",
                &first.harness_thread_id,
                &first_native_turn,
            ))
            .await;
        recv_matching_event(&mut first_stream, "approval request", |event| {
            matches!(
                event,
                AgentEvent::ApprovalRequested { request, .. }
                    if request.id == ApprovalId("approval_req".into())
            )
        })
        .await;

        timeout(
            Duration::from_secs(1),
            harness.respond_approval(ApprovalId("approval_req".into()), ApprovalDecision::Accept),
        )
        .await
        .expect("approval response must be routed while another thread is active")
        .unwrap();

        let responses = controller.responses().await;
        assert_eq!(responses.len(), 1);
        assert_eq!(
            responses[0].id,
            codex_codes::jsonrpc::RequestId::String("approval_req".into())
        );
        assert_eq!(responses[0].value, json!({"decision": "accept"}));
    }

    #[tokio::test]
    async fn approval_result_response_can_retry_after_write_failure() {
        let (harness, controller) = spawn_fake_harness();
        let thread = harness
            .open_thread(open_opts(ThreadId::new(), None))
            .await
            .unwrap();
        harness
            .start_turn(&thread, UserInput::text("approve"), build_turn_overrides())
            .await
            .unwrap();
        let native_turn = controller.started_turns().await[0].native_turn_id.clone();
        let mut stream = harness.subscribe(&thread);
        controller
            .send_server_message(command_approval_request(
                "retry_approval",
                &thread.harness_thread_id,
                &native_turn,
            ))
            .await;
        recv_matching_event(&mut stream, "approval request", |event| {
            matches!(event, AgentEvent::ApprovalRequested { request, .. }
                if request.id == ApprovalId("retry_approval".into()))
        })
        .await;

        controller.fail_next_respond_json("injected failure").await;
        let first = harness
            .respond_approval(
                ApprovalId("retry_approval".into()),
                ApprovalDecision::Accept,
            )
            .await;
        assert!(
            matches!(first, Err(HarnessError::Transport(message)) if message == "injected failure")
        );
        assert!(controller.responses().await.is_empty());

        harness
            .respond_approval(
                ApprovalId("retry_approval".into()),
                ApprovalDecision::Accept,
            )
            .await
            .unwrap();
        let responses = controller.responses().await;
        assert_eq!(responses.len(), 1);
        assert_eq!(
            responses[0].id,
            codex_codes::jsonrpc::RequestId::String("retry_approval".into())
        );
        assert_eq!(responses[0].value, json!({"decision": "accept"}));
        assert!(
            harness
                .respond_approval(
                    ApprovalId("retry_approval".into()),
                    ApprovalDecision::Accept,
                )
                .await
                .is_err()
        );
        assert_eq!(controller.responses().await.len(), 1);
    }

    #[tokio::test]
    async fn approval_error_response_can_retry_after_write_failure() {
        let (harness, controller) = spawn_fake_harness();
        let thread = harness
            .open_thread(open_opts(ThreadId::new(), None))
            .await
            .unwrap();
        harness
            .start_turn(&thread, UserInput::text("approve"), build_turn_overrides())
            .await
            .unwrap();
        let native_turn = controller.started_turns().await[0].native_turn_id.clone();
        let mut stream = harness.subscribe(&thread);
        controller
            .send_server_message(permissions_approval_request(
                "retry_permissions",
                &thread.harness_thread_id,
                &native_turn,
            ))
            .await;
        recv_matching_event(&mut stream, "permissions approval", |event| {
            matches!(event, AgentEvent::ApprovalRequested { request, .. }
                if request.id == ApprovalId("retry_permissions".into()))
        })
        .await;

        controller
            .fail_next_respond_error_json("injected failure")
            .await;
        let first = harness
            .respond_approval(
                ApprovalId("retry_permissions".into()),
                ApprovalDecision::Decline,
            )
            .await;
        assert!(
            matches!(first, Err(HarnessError::Transport(message)) if message == "injected failure")
        );
        assert!(controller.response_errors().await.is_empty());

        harness
            .respond_approval(
                ApprovalId("retry_permissions".into()),
                ApprovalDecision::Decline,
            )
            .await
            .unwrap();
        let errors = controller.response_errors().await;
        assert_eq!(errors.len(), 1);
        assert_eq!(
            errors[0].id,
            codex_codes::jsonrpc::RequestId::String("retry_permissions".into())
        );
        assert_eq!(errors[0].code, -32000);
        assert!(errors[0].message.contains("declined"));
        assert!(
            harness
                .respond_approval(
                    ApprovalId("retry_permissions".into()),
                    ApprovalDecision::Decline,
                )
                .await
                .is_err()
        );
        assert_eq!(controller.response_errors().await.len(), 1);
    }

    #[tokio::test]
    async fn generic_server_response_remains_retryable_after_write_failure() {
        let (harness, controller) = spawn_fake_harness();
        let thread = harness
            .open_thread(open_opts(ThreadId::new(), None))
            .await
            .unwrap();
        harness
            .start_turn(&thread, UserInput::text("answer"), build_turn_overrides())
            .await
            .unwrap();
        let native_turn = controller.started_turns().await[0].native_turn_id.clone();
        let mut stream = harness.subscribe(&thread);
        controller
            .send_server_message(generic_user_input_request(
                "retry_server",
                &thread.harness_thread_id,
                &native_turn,
            ))
            .await;
        recv_matching_event(&mut stream, "server request", |event| {
            matches!(event, AgentEvent::ServerRequestReceived { request, .. }
                if request.id == ServerRequestId("retry_server".into()))
        })
        .await;

        controller.fail_next_respond_json("injected failure").await;
        let response = ServerRequestResponse::result(json!({"answer": true}));
        let first = harness
            .respond_server_request(ServerRequestId("retry_server".into()), response.clone())
            .await;
        assert!(
            matches!(first, Err(HarnessError::Transport(message)) if message == "injected failure")
        );
        assert!(controller.responses().await.is_empty());

        harness
            .respond_server_request(ServerRequestId("retry_server".into()), response)
            .await
            .unwrap();
        assert_eq!(controller.responses().await.len(), 1);
        recv_matching_event(&mut stream, "server request resolution", |event| {
            matches!(event, AgentEvent::ServerRequestResolved { request_id, .. }
                if *request_id == ServerRequestId("retry_server".into()))
        })
        .await;
        assert!(
            harness
                .respond_server_request(
                    ServerRequestId("retry_server".into()),
                    ServerRequestResponse::result(json!({"answer": false})),
                )
                .await
                .is_err()
        );
        assert_eq!(controller.responses().await.len(), 1);
    }

    #[tokio::test]
    async fn failed_interrupt_approval_cancellation_is_abandoned() {
        let (harness, controller) = spawn_fake_harness();
        let thread = harness
            .open_thread(open_opts(ThreadId::new(), None))
            .await
            .unwrap();
        harness
            .start_turn(&thread, UserInput::text("approve"), build_turn_overrides())
            .await
            .unwrap();
        let native_turn = controller.started_turns().await[0].native_turn_id.clone();
        let mut stream = harness.subscribe(&thread);
        controller
            .send_server_message(command_approval_request(
                "interrupted_approval",
                &thread.harness_thread_id,
                &native_turn,
            ))
            .await;
        recv_matching_event(&mut stream, "approval request", |event| {
            matches!(event, AgentEvent::ApprovalRequested { request, .. }
                if request.id == ApprovalId("interrupted_approval".into()))
        })
        .await;
        controller.fail_next_respond_json("injected failure").await;

        harness.interrupt(&thread).await.unwrap();
        assert!(controller.responses().await.is_empty());
        assert!(
            harness
                .respond_approval(
                    ApprovalId("interrupted_approval".into()),
                    ApprovalDecision::Accept,
                )
                .await
                .is_err()
        );
        assert!(controller.responses().await.is_empty());
    }

    #[tokio::test]
    async fn codex_worker_interrupt_rejects_only_interrupted_thread_requests() {
        let (harness, controller) = spawn_fake_harness();
        let first = harness
            .open_thread(open_opts(ThreadId::new(), None))
            .await
            .unwrap();
        let second = harness
            .open_thread(open_opts(ThreadId::new(), None))
            .await
            .unwrap();
        harness
            .start_turn(
                &first,
                UserInput::text("waits on input"),
                build_turn_overrides(),
            )
            .await
            .unwrap();
        harness
            .start_turn(
                &second,
                UserInput::text("also waits"),
                build_turn_overrides(),
            )
            .await
            .unwrap();
        let started = controller.started_turns().await;
        let first_native_turn = started[0].native_turn_id.clone();
        let second_native_turn = started[1].native_turn_id.clone();
        let mut first_stream = harness.subscribe(&first);
        let mut second_stream = harness.subscribe(&second);

        controller
            .send_server_message(generic_user_input_request(
                "first_server_req",
                &first.harness_thread_id,
                &first_native_turn,
            ))
            .await;
        recv_matching_event(&mut first_stream, "first server request", |event| {
            matches!(
                event,
                AgentEvent::ServerRequestReceived { request, .. }
                    if request.id == ServerRequestId("first_server_req".into())
            )
        })
        .await;
        controller
            .send_server_message(command_approval_request(
                "first_approval_req",
                &first.harness_thread_id,
                &first_native_turn,
            ))
            .await;
        recv_matching_event(&mut first_stream, "first approval request", |event| {
            matches!(
                event,
                AgentEvent::ApprovalRequested { request, .. }
                    if request.id == ApprovalId("first_approval_req".into())
            )
        })
        .await;
        controller
            .send_server_message(generic_user_input_request(
                "second_server_req",
                &second.harness_thread_id,
                &second_native_turn,
            ))
            .await;
        recv_matching_event(&mut second_stream, "second server request", |event| {
            matches!(
                event,
                AgentEvent::ServerRequestReceived { request, .. }
                    if request.id == ServerRequestId("second_server_req".into())
            )
        })
        .await;

        timeout(Duration::from_secs(1), harness.interrupt(&first))
            .await
            .expect("interrupt must be processed while another thread is active")
            .unwrap();

        let requests = controller.requests().await;
        assert!(requests.iter().any(|req| {
            req.method == codex_codes::protocol::methods::TURN_INTERRUPT
                && req.params["threadId"] == first.harness_thread_id
                && req.params["turnId"] == first_native_turn
        }));
        let responses = controller.responses().await;
        assert!(responses.iter().any(|response| {
            response.id == codex_codes::jsonrpc::RequestId::String("first_approval_req".into())
                && response.value == json!({"decision": "cancel"})
        }));
        let response_errors = controller.response_errors().await;
        assert!(response_errors.iter().any(|error| {
            error.id == codex_codes::jsonrpc::RequestId::String("first_server_req".into())
        }));
        assert!(!response_errors.iter().any(|error| {
            error.id == codex_codes::jsonrpc::RequestId::String("second_server_req".into())
        }));

        timeout(
            Duration::from_secs(1),
            harness.respond_server_request(
                ServerRequestId("second_server_req".into()),
                ServerRequestResponse::result(json!({"still": "routable"})),
            ),
        )
        .await
        .expect("interrupting one thread must not discard another thread request")
        .unwrap();
        let responses = controller.responses().await;
        assert!(responses.iter().any(|response| {
            response.id == codex_codes::jsonrpc::RequestId::String("second_server_req".into())
                && response.value == json!({"still": "routable"})
        }));
    }

    #[tokio::test]
    async fn codex_worker_recovers_after_hung_interrupt_request() {
        let (harness, controller) = spawn_fake_harness();
        controller
            .hang_method(codex_codes::protocol::methods::TURN_INTERRUPT)
            .await;
        let thread = harness
            .open_thread(open_opts(ThreadId::new(), None))
            .await
            .unwrap();
        harness
            .start_turn(&thread, UserInput::text("first"), build_turn_overrides())
            .await
            .unwrap();

        let err = timeout(Duration::from_secs(1), harness.interrupt(&thread))
            .await
            .expect("worker-side timeout should answer the harness caller")
            .expect_err("hung interrupt should return a timeout");
        assert!(matches!(err, HarnessError::Timeout(_)));

        timeout(
            Duration::from_secs(1),
            harness.start_turn(&thread, UserInput::text("second"), build_turn_overrides()),
        )
        .await
        .expect("worker must keep processing commands after a hung interrupt")
        .unwrap();

        assert_eq!(controller.started_turns().await.len(), 2);
    }

    #[tokio::test]
    async fn codex_worker_recovers_after_hung_turn_start_request() {
        let (harness, controller) = spawn_fake_harness();
        let thread = harness
            .open_thread(open_opts(ThreadId::new(), None))
            .await
            .unwrap();
        controller
            .hang_method(codex_codes::protocol::methods::TURN_START)
            .await;

        let err = timeout(
            Duration::from_secs(1),
            harness.start_turn(&thread, UserInput::text("first"), build_turn_overrides()),
        )
        .await
        .expect("worker-side timeout should answer the start-turn caller")
        .expect_err("hung turn/start should return a timeout");
        assert!(matches!(err, HarnessError::Timeout(_)));

        controller
            .resume_method(codex_codes::protocol::methods::TURN_START)
            .await;
        timeout(
            Duration::from_secs(1),
            harness.start_turn(&thread, UserInput::text("second"), build_turn_overrides()),
        )
        .await
        .expect("worker must keep processing commands after a hung turn/start")
        .unwrap();

        assert_eq!(controller.started_turns().await.len(), 1);
    }

    #[tokio::test]
    async fn codex_worker_recovers_after_hung_approval_response() {
        let (harness, controller) = spawn_fake_harness();
        let thread = harness
            .open_thread(open_opts(ThreadId::new(), None))
            .await
            .unwrap();
        harness
            .start_turn(
                &thread,
                UserInput::text("needs approval"),
                build_turn_overrides(),
            )
            .await
            .unwrap();
        let native_turn = controller.started_turns().await[0].native_turn_id.clone();
        let mut stream = harness.subscribe(&thread);

        controller
            .send_server_message(command_approval_request(
                "approval_req",
                &thread.harness_thread_id,
                &native_turn,
            ))
            .await;
        recv_matching_event(&mut stream, "approval request", |event| {
            matches!(
                event,
                AgentEvent::ApprovalRequested { request, .. }
                    if request.id == ApprovalId("approval_req".into())
            )
        })
        .await;

        controller.hang_json_responses().await;
        let err = timeout(
            Duration::from_secs(1),
            harness.respond_approval(ApprovalId("approval_req".into()), ApprovalDecision::Accept),
        )
        .await
        .expect("worker-side timeout should answer the approval caller")
        .expect_err("hung approval response should return a timeout");
        assert!(matches!(err, HarnessError::Timeout(_)));

        timeout(
            Duration::from_secs(1),
            harness.open_thread(open_opts(ThreadId::new(), None)),
        )
        .await
        .expect("worker must keep processing commands after a hung approval response")
        .unwrap();
    }

    #[tokio::test]
    async fn codex_worker_drops_transport_after_hung_shutdown() {
        let (harness, controller) = spawn_fake_harness();
        controller.hang_shutdown().await;

        timeout(Duration::from_secs(1), harness.shutdown())
            .await
            .expect("bounded transport shutdown should complete")
            .unwrap();
        assert_eq!(controller.shutdowns().await, 1);

        let err = timeout(
            Duration::from_secs(1),
            harness.open_thread(open_opts(ThreadId::new(), None)),
        )
        .await
        .expect("bounded shutdown should eventually drop the worker receiver")
        .expect_err("worker should be closed after shutdown");
        assert!(matches!(err, HarnessError::Transport(_)));
    }

    #[tokio::test]
    async fn discoveries_close_with_the_worker() {
        let (harness, _controller) = spawn_fake_harness();
        let mut discoveries = harness.discoveries();

        harness.shutdown().await.unwrap();

        assert_eq!(
            discoveries.recv().await,
            Err(giskard_harness::EventStreamError::Closed)
        );
    }

    #[tokio::test]
    async fn cancelled_shutdown_caller_does_not_cancel_worker_teardown() {
        let (harness, controller) = spawn_fake_harness();
        controller.block_shutdown().await;

        let first_harness = harness.clone();
        let first = tokio::spawn(async move { first_harness.shutdown().await });
        timeout(Duration::from_secs(1), async {
            while controller.shutdowns().await == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("transport shutdown should start");
        assert!(!first.is_finished());
        first.abort();

        let second_harness = harness.clone();
        let second = tokio::spawn(async move { second_harness.shutdown().await });
        tokio::task::yield_now().await;
        assert!(
            !second.is_finished(),
            "later callers must await transport completion"
        );
        controller.release_shutdown().await;
        second.await.unwrap().unwrap();
        assert_eq!(controller.shutdowns().await, 1);
    }

    #[tokio::test]
    async fn concurrent_shutdown_callers_wait_for_one_worker_teardown() {
        let (harness, controller) = spawn_fake_harness();
        controller.block_shutdown().await;

        let first_harness = harness.clone();
        let first = tokio::spawn(async move { first_harness.shutdown().await });
        let second_harness = harness.clone();
        let second = tokio::spawn(async move { second_harness.shutdown().await });
        timeout(Duration::from_secs(1), async {
            while controller.shutdowns().await == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("transport shutdown should start");
        assert!(!first.is_finished());
        assert!(!second.is_finished());

        controller.release_shutdown().await;
        first.await.unwrap().unwrap();
        second.await.unwrap().unwrap();
        assert_eq!(controller.shutdowns().await, 1);
    }

    #[tokio::test]
    async fn opening_thread_preserves_existing_sender() {
        let thread = ThreadId::new();
        let (harness, _controller) = spawn_fake_harness();
        let opened = harness
            .open_thread(open_opts(thread, Some("native-existing")))
            .await
            .unwrap();
        let mut first_rx = harness.subscribe(&opened);
        assert!(matches!(
            first_rx.recv().await,
            Ok(AgentEvent::ThreadOpened {
                thread: got_thread,
                ..
            }) if got_thread == thread
        ));

        harness
            .claim_native_thread(thread, "native-existing".into(), PathBuf::from("/tmp"))
            .await
            .unwrap();

        let turn = TurnId::new();
        sender_for_thread(&harness.senders, thread)
            .expect("sender exists")
            .append(AgentEvent::TurnStarted { thread, turn });
        assert!(matches!(
            first_rx.recv().await,
            Ok(AgentEvent::TurnStarted { thread: got_thread, turn: got_turn })
                if got_thread == thread && got_turn == turn
        ));
    }

    #[tokio::test]
    async fn bootstrap_installs_identity_and_sender_before_returning() {
        let thread = ThreadId::new();
        let bootstrap = HarnessBootstrap {
            known_threads: vec![giskard_harness::KnownThreadBinding {
                harness_thread_id: "native-bootstrap".into(),
                thread_id: thread,
            }],
        };
        let (harness, _controller) = spawn_fake_harness_with_bootstrap(bootstrap);

        assert!(sender_for_thread(&harness.senders, thread).is_some());
        let claimed = harness
            .claim_native_thread(
                ThreadId::new(),
                "native-bootstrap".into(),
                PathBuf::from("/tmp"),
            )
            .await
            .unwrap();
        assert_eq!(claimed.thread, thread);
    }

    #[tokio::test]
    async fn native_claim_installs_route_and_preserves_sender() {
        let thread = ThreadId::new();
        let (harness, _controller) = spawn_fake_harness();

        harness
            .claim_native_thread(thread, "native-child".into(), PathBuf::from("/tmp"))
            .await
            .unwrap();
        let first = sender_for_thread(&harness.senders, thread).expect("sender exists after claim");

        harness
            .claim_native_thread(thread, "native-child".into(), PathBuf::from("/tmp"))
            .await
            .unwrap();
        let repeated =
            sender_for_thread(&harness.senders, thread).expect("sender survives repeated claim");
        assert!(Arc::ptr_eq(&first, &repeated));
    }

    #[tokio::test]
    async fn conflicting_route_claim_does_not_publish_sender() {
        let accepted_thread = ThreadId::new();
        let rejected_thread = ThreadId::new();
        let (harness, _controller) = spawn_fake_harness();
        harness
            .claim_native_thread(
                accepted_thread,
                "native-child".into(),
                PathBuf::from("/tmp"),
            )
            .await
            .unwrap();

        let adopted = harness
            .claim_native_thread(
                rejected_thread,
                "native-child".into(),
                PathBuf::from("/tmp"),
            )
            .await
            .unwrap();
        assert_eq!(adopted.thread, accepted_thread);
        assert!(sender_for_thread(&harness.senders, rejected_thread).is_none());
    }

    #[tokio::test]
    async fn incomplete_stream_without_turn_emits_error_event() {
        let thread = ThreadId::new();
        let senders: SenderMap = Arc::new(EventLogs::default());
        let log = Arc::new(EventLog::new());
        let mut rx = log.reader();
        lock_senders(&senders).insert(thread, log);

        emit_incomplete_turn(&senders, thread, None, "stream ended").await;

        let event = rx.recv().await.unwrap();
        match event {
            AgentEvent::Error {
                thread: got_thread,
                turn: None,
                error: HarnessError::Transport(message),
            } => {
                assert_eq!(got_thread, thread);
                assert_eq!(message, "stream ended");
            }
            other => panic!("expected error event, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn incomplete_stream_with_turn_emits_failed_completion() {
        let thread = ThreadId::new();
        let turn = TurnId::new();
        let senders: SenderMap = Arc::new(EventLogs::default());
        let log = Arc::new(EventLog::new());
        let mut rx = log.reader();
        lock_senders(&senders).insert(thread, log);

        emit_incomplete_turn(&senders, thread, Some(turn), "stream failed").await;

        let event = rx.recv().await.unwrap();
        match event {
            AgentEvent::TurnCompleted {
                thread: got_thread,
                turn: got_turn,
                status,
                ..
            } => {
                assert_eq!(got_thread, thread);
                assert_eq!(got_turn, turn);
                assert_eq!(status.kind, TurnStatusKind::Failed);
                assert_eq!(status.message.as_deref(), Some("stream failed"));
            }
            other => panic!("expected failed turn completion, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn fatal_error_with_turn_emits_failed_completion() {
        let thread = ThreadId::new();
        let turn = TurnId::new();
        let senders: SenderMap = Arc::new(EventLogs::default());
        let log = Arc::new(EventLog::new());
        let mut rx = log.reader();
        lock_senders(&senders).insert(thread, log);

        assert!(emit_fatal_turn_completion(&senders, thread, Some(turn), "quota exceeded").await);

        let event = rx.recv().await.unwrap();
        match event {
            AgentEvent::TurnCompleted {
                thread: got_thread,
                turn: got_turn,
                status,
                ..
            } => {
                assert_eq!(got_thread, thread);
                assert_eq!(got_turn, turn);
                assert_eq!(status.kind, TurnStatusKind::Failed);
                assert_eq!(status.message.as_deref(), Some("quota exceeded"));
            }
            other => panic!("expected failed turn completion, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn fatal_error_without_turn_does_not_synthesize_completion() {
        let thread = ThreadId::new();
        let senders: SenderMap = Arc::new(EventLogs::default());
        let log = Arc::new(EventLog::new());
        let mut rx = log.reader();
        lock_senders(&senders).insert(thread, log);

        assert!(!emit_fatal_turn_completion(&senders, thread, None, "quota exceeded").await);

        assert!(timeout(Duration::from_millis(10), rx.recv()).await.is_err());
    }

    #[test]
    fn mcp_server_status_maps_codex_metadata() {
        let mut tools = std::collections::BTreeMap::new();
        tools.insert(
            "jira_search".into(),
            codex_codes::Tool {
                _meta: None,
                annotations: None,
                description: Some("Search Jira".into()),
                icons: None,
                input_schema: serde_json::json!({"type": "object"}),
                name: "jira_search".into(),
                output_schema: Some(serde_json::json!({"type": "object"})),
                title: Some("Jira Search".into()),
            },
        );

        let mapped = map_mcp_server_status(codex_codes::McpServerStatus {
            auth_status: codex_codes::McpAuthStatus::NotLoggedIn,
            environment_id: None,
            http_origin: None,
            runtime_status: None,
            server_capabilities: None,
            tools_error: None,
            name: "cf-mcp".into(),
            plugin_id: None,
            tool_list_meta: None,
            resource_templates: vec![codex_codes::ResourceTemplate {
                annotations: None,
                description: Some("Issue by key".into()),
                mime_type: Some("application/json".into()),
                name: "jira issue".into(),
                title: Some("Jira Issue".into()),
                uri_template: "jira://issue/{key}".into(),
            }],
            resources: vec![codex_codes::Resource {
                _meta: None,
                annotations: None,
                description: Some("Project metadata".into()),
                icons: None,
                mime_type: Some("application/json".into()),
                name: "project".into(),
                size: Some(42),
                title: Some("Project".into()),
                uri: "gitlab://project/group/name".into(),
            }],
            server_info: Some(codex_codes::McpServerInfo {
                description: Some("Cloudflare tools".into()),
                icons: None,
                name: "cf-mcp".into(),
                title: Some("Cloudflare MCP".into()),
                version: "1.2.3".into(),
                website_url: Some("https://example.invalid".into()),
            }),
            tools,
        });

        assert_eq!(mapped.name, "cf-mcp");
        assert_eq!(mapped.auth_status, McpAuthStatus::NotLoggedIn);
        assert_eq!(mapped.server_info.unwrap().title.unwrap(), "Cloudflare MCP");
        assert_eq!(mapped.tools[0].name, "jira_search");
        assert_eq!(mapped.tools[0].description.as_deref(), Some("Search Jira"));
        assert_eq!(
            mapped
                .resources
                .as_ref()
                .map(|resources| resources[0].uri.as_str()),
            Some("gitlab://project/group/name")
        );
        assert_eq!(
            mapped
                .resource_templates
                .as_ref()
                .map(|templates| templates[0].uri_template.as_str()),
            Some("jira://issue/{key}")
        );
        assert_eq!(mapped.connection, None, "no runtimeStatus, no connection");
    }

    #[test]
    fn mcp_server_status_maps_the_runtime_status_onto_the_connection() {
        for (wire, expected) in [
            ("notStarted", McpConnectionState::NotStarted),
            ("starting", McpConnectionState::Starting),
            ("connected", McpConnectionState::Connected),
            (
                "authenticationRequired",
                McpConnectionState::AuthenticationRequired,
            ),
            ("failed", McpConnectionState::Failed),
            ("cancelled", McpConnectionState::Cancelled),
            ("disabled", McpConnectionState::Disabled),
        ] {
            let status: codex_codes::McpServerStatus = serde_json::from_value(serde_json::json!({
                "authStatus": "unsupported",
                "runtimeStatus": wire,
                "name": "local",
                "tools": {},
                "resources": [],
                "resourceTemplates": []
            }))
            .unwrap();
            let mapped = map_mcp_server_status(status);
            assert_eq!(
                mapped.connection,
                Some(McpConnection {
                    state: expected,
                    error: None,
                }),
                "{wire}"
            );
            assert_eq!(mapped.resources, Some(Vec::new()), "reported as none");
            assert_eq!(mapped.resource_templates, Some(Vec::new()));
        }
    }

    #[test]
    fn maps_unknown_mcp_auth_status() {
        assert_eq!(
            map_mcp_auth_status(codex_codes::McpAuthStatus::Unknown),
            McpAuthStatus::Unknown
        );
    }

    /// Codex's app-server states its version exactly once over the protocol, in the initialize
    /// handshake's user agent, and that is the value it would send as `client_version` — both come
    /// from the same workspace version.
    #[test]
    fn codex_version_is_read_out_of_the_user_agent() {
        assert_eq!(
            codex_version_from_user_agent(
                "codex_cli_rs/0.58.0 (Linux 6.1.0; x86_64) codex_vscode/1.2.3"
            )
            .as_deref(),
            Some("0.58.0")
        );
        // A pre-release reduces to the whole version, because that is what Codex sends: its
        // `client_version_to_whole` documents `"1.2.3-alpha.4" -> "1.2.3"`, while the user agent
        // carries the full `CARGO_PKG_VERSION`. Forwarding the suffix would ask a question Codex
        // never asks.
        assert_eq!(
            codex_version_from_user_agent("codex_cli_rs/0.59.0-alpha.1 (Mac)").as_deref(),
            Some("0.59.0")
        );
        // Build metadata is a suffix on the whole version too.
        assert_eq!(
            codex_version_from_user_agent("codex_cli_rs/1.2.3+build.7 (Mac)").as_deref(),
            Some("1.2.3")
        );
        // An originator containing a slash: the version is the tail, not the head.
        assert_eq!(
            codex_version_from_user_agent("vendor/codex_cli_rs/1.0.0 (Linux)").as_deref(),
            Some("1.0.0")
        );

        // Anything that is not shaped like `{originator}/{version}` yields nothing, and discovery
        // then omits the parameter rather than forwarding a stray token.
        for unparseable in [
            "",
            "codex_cli_rs",
            "   ",
            "codex_cli_rs/ (Linux)",
            "codex_cli_rs/1.2 (Linux)",     // not three components
            "codex_cli_rs/1.2.3.4 (Linux)", // four
            "codex_cli_rs/1.2.x (Linux)",   // not numeric
        ] {
            assert_eq!(
                codex_version_from_user_agent(unparseable),
                None,
                "{unparseable:?} should not yield a version"
            );
        }
    }

    /// A Codex older than the first release that echoes `clientUserMessageId`, or one whose version
    /// cannot be read, is refused at the handshake, naming both versions (spec IN4).
    #[test]
    #[traced_test]
    fn a_codex_older_than_the_minimum_or_unversioned_is_refused() {
        assert_eq!(
            check_codex_version("codex_cli_rs/0.136.0 (Linux)").unwrap(),
            "0.136.0"
        );
        assert_eq!(
            check_codex_version("codex_cli_rs/0.172.0 (Linux)").unwrap(),
            "0.172.0"
        );
        // A pre-release reads as its whole version; accepted (see `check_codex_version`).
        assert!(check_codex_version("codex_cli_rs/0.136.0-alpha.2 (Linux)").is_ok());
        assert!(!logs_contain("refusing a Codex release"));

        let HarnessError::Spawn(old) = check_codex_version("codex_cli_rs/0.135.9 (Linux)")
            .expect_err("an older Codex is refused")
        else {
            panic!("expected a spawn error");
        };
        assert!(
            old.contains("0.135.9") && old.contains(MIN_CODEX_VERSION),
            "{old}"
        );
        let HarnessError::Spawn(unread) = check_codex_version("codex_cli_rs (Linux)")
            .expect_err("an unversioned Codex is refused")
        else {
            panic!("expected a spawn error");
        };
        assert!(unread.contains(MIN_CODEX_VERSION), "{unread}");
        assert!(logs_contain(
            "refusing a Codex release older than the supported minimum"
        ));
    }

    /// The drift warning fires only for a Codex that is strictly newer than the tested release, so
    /// an exact match and every older release stay quiet.
    #[test]
    fn codex_newer_than_the_tested_release_is_ordered_ahead_of_it() {
        assert!(version_is_newer("0.151.0", "0.150.1"));
        assert!(version_is_newer("0.150.2", "0.150.1"));
        assert!(version_is_newer("1.0.0", "0.150.1"));
        assert!(!version_is_newer("0.150.1", "0.150.1"));
        assert!(!version_is_newer("0.150.0", "0.150.1"));
        assert!(!version_is_newer("0.9.9", "0.150.1"));
        // Components are compared numerically, not lexically.
        assert!(version_is_newer("0.150.10", "0.150.9"));

        // A version that is not three numeric components never raises the alarm.
        assert!(!version_is_newer("0.150", "0.150.1"));
        assert!(!version_is_newer("0.150.1.2", "0.150.1"));
        assert!(!version_is_newer("0.150.x", "0.150.1"));
        assert!(!version_is_newer("", "0.150.1"));
    }

    /// The pin the warning compares against comes from the bindings, so it must stay readable as
    /// the same `MAJOR.MINOR.PATCH` shape Giskard parses out of the user agent.
    #[test]
    fn tested_codex_release_is_comparable_to_a_reported_version() {
        let tested = codex_codes::version::tested_cli_version();

        assert!(!version_is_newer(tested, tested), "{tested} vs itself");
        assert!(
            version_is_newer("999.0.0", tested),
            "{tested} should order below a clearly newer release"
        );
    }

    #[test]
    fn initialize_params_enable_experimental_app_server_api() {
        let params = serde_json::to_value(build_initialize_params()).unwrap();

        assert_eq!(params["clientInfo"]["name"], "codex_giskard_rs");
        // Codex rejects a name that is not a valid HTTP header value at initialize.
        assert!(CODEX_CLIENT_NAME.bytes().all(|b| b.is_ascii_graphic()));
        assert_eq!(params["capabilities"]["experimentalApi"], true);
        assert!(params["capabilities"].get("extensions").is_none());
    }

    #[test]
    fn relative_project_workspace_root_is_normalized() {
        let relative = PathBuf::from("relative/project");
        let expected = std::path::absolute(&relative).unwrap();

        assert_eq!(normalize_workspace_root(relative).unwrap(), expected);
    }

    #[tokio::test]
    async fn config_read_resolves_extra_workspace_write_roots_for_project_cwd() {
        let (mut transport, controller) = fake_codex();
        let workspace = PathBuf::from("/tmp/project");

        let roots = configured_workspace_write_roots(&mut transport, &workspace).await;

        assert_eq!(roots, vec![PathBuf::from("/home/test/.cache/sccache")]);
        let requests = controller.requests().await;
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].method, "config/read");
        assert_eq!(requests[0].params["cwd"], "/tmp/project");
        assert_eq!(requests[0].params["includeLayers"], false);
    }

    #[tokio::test]
    async fn config_read_failure_omits_configured_extra_workspace_roots() {
        let (mut transport, controller) = fake_codex();
        controller.fail_config_read("unsupported method").await;

        let roots =
            configured_workspace_write_roots(&mut transport, std::path::Path::new("/tmp/project"))
                .await;

        assert!(roots.is_empty());
    }

    #[test]
    fn auto_approve_turn_includes_thread_workspace_root_and_configured_roots() {
        let roots = [
            PathBuf::from("/home/test/.cache/cargo"),
            PathBuf::from("/home/test/.cache/sccache"),
        ];
        let mut overrides = turn_overrides(Mode::Build, None);
        overrides.permission_preset = PermissionPreset::AutoApprove;

        let params = build_turn_start_params(
            &test_thread(),
            &UserInput::text("implement it"),
            None,
            &overrides,
            &roots,
        )
        .unwrap();

        assert_eq!(params["permissions"], ":workspace");
        assert_eq!(
            params["runtimeWorkspaceRoots"],
            json!([
                "/home/test/.cache/cargo",
                "/home/test/.cache/sccache",
                "/tmp/test-workspace"
            ])
        );

        overrides.permission_preset = PermissionPreset::AskFirst;
        let params = build_turn_start_params(
            &test_thread(),
            &UserInput::text("inspect it"),
            None,
            &overrides,
            &roots,
        )
        .unwrap();
        assert!(params.get("runtimeWorkspaceRoots").is_none());

        overrides.permission_preset = PermissionPreset::FullAccess;
        let params = build_turn_start_params(
            &test_thread(),
            &UserInput::text("run it"),
            None,
            &overrides,
            &roots,
        )
        .unwrap();
        assert!(params.get("runtimeWorkspaceRoots").is_none());

        overrides.permission_preset = PermissionPreset::AutoApprove;
        let params = build_turn_start_params(
            &test_thread(),
            &UserInput::text("continue"),
            None,
            &overrides,
            &roots,
        )
        .unwrap();
        assert_eq!(
            params["runtimeWorkspaceRoots"],
            json!([
                "/home/test/.cache/cargo",
                "/home/test/.cache/sccache",
                "/tmp/test-workspace"
            ])
        );
    }

    #[test]
    fn auto_approve_turn_includes_thread_workspace_root_without_configured_roots() {
        let mut overrides = turn_overrides(Mode::Build, None);
        overrides.permission_preset = PermissionPreset::AutoApprove;

        let params = build_turn_start_params(
            &test_thread(),
            &UserInput::text("implement it"),
            None,
            &overrides,
            &[],
        )
        .unwrap();

        assert_eq!(params["permissions"], ":workspace");
        assert_eq!(
            params["runtimeWorkspaceRoots"],
            json!(["/tmp/test-workspace"])
        );
    }

    #[test]
    fn plan_turn_start_params_include_plan_collaboration_mode() {
        let params = build_turn_start_params(
            &test_thread(),
            &UserInput::text("make a plan"),
            None,
            &turn_overrides(Mode::Plan, Some(Effort::new("medium"))),
            &[],
        )
        .unwrap();

        assert_eq!(params["threadId"], "native-thread");
        assert!(params.get("sandboxPolicy").is_none());
        assert_eq!(params["approvalPolicy"], "on-request");
        assert_eq!(params["permissions"], ":read-only");
        assert_eq!(params["model"], "gpt-5.5");
        assert_eq!(params["effort"], "medium");
        assert_eq!(params["collaborationMode"]["mode"], "plan");
        assert_eq!(params["collaborationMode"]["settings"]["model"], "gpt-5.5");
        assert_eq!(
            params["collaborationMode"]["settings"]["reasoning_effort"],
            "medium"
        );
        assert!(params["collaborationMode"]["settings"]["developer_instructions"].is_null());
    }

    #[test]
    fn build_turn_start_params_sends_the_input_id_only_when_there_is_one() {
        let input_id = InputId::new();
        let params = build_turn_start_params(
            &test_thread(),
            &UserInput::text("implement it"),
            Some(input_id),
            &turn_overrides(Mode::Build, None),
            &[],
        )
        .unwrap();
        assert_eq!(params["clientUserMessageId"], input_id.to_string());

        let params = build_turn_start_params(
            &test_thread(),
            &UserInput::text("implement it"),
            None,
            &turn_overrides(Mode::Build, None),
            &[],
        )
        .unwrap();
        assert!(params.get("clientUserMessageId").is_none());
    }

    #[test]
    fn build_turn_start_params_reset_collaboration_mode_to_default() {
        let params = build_turn_start_params(
            &test_thread(),
            &UserInput::text("implement it"),
            None,
            &turn_overrides(Mode::Build, None),
            &[],
        )
        .unwrap();

        assert_eq!(params["collaborationMode"]["mode"], "default");
        assert!(params.get("sandboxPolicy").is_none());
        assert_eq!(params["approvalPolicy"], "on-request");
        assert_eq!(params["permissions"], ":read-only");
        assert_eq!(params["collaborationMode"]["settings"]["model"], "gpt-5.5");
        assert!(params.get("effort").is_none());
        assert!(params["collaborationMode"]["settings"]["reasoning_effort"].is_null());
    }

    #[test]
    fn full_access_turn_start_params_disable_codex_approval_and_sandbox() {
        let mut overrides = turn_overrides(Mode::Build, None);
        overrides.permission_preset = PermissionPreset::FullAccess;

        let params = build_turn_start_params(
            &test_thread(),
            &UserInput::text("implement it"),
            None,
            &overrides,
            &[],
        )
        .unwrap();

        assert!(params.get("sandboxPolicy").is_none());
        assert_eq!(params["approvalPolicy"], "never");
        assert_eq!(params["permissions"], ":danger-full-access");
    }
    mod loss_scenarios {
        use super::*;

        fn notification(n: codex_codes::messages::Notification) -> codex_codes::ServerMessage {
            codex_codes::ServerMessage::Notification(n)
        }

        fn thread_started(native_thread_id: &str, parent: &str) -> codex_codes::ServerMessage {
            notification(codex_codes::messages::Notification::ThreadStarted(
                serde_json::from_value(json!({
                    "thread": { "id": native_thread_id, "parentThreadId": parent }
                }))
                .unwrap(),
            ))
        }

        fn turn_started(
            native_thread_id: &str,
            native_turn_id: &str,
        ) -> codex_codes::ServerMessage {
            notification(codex_codes::messages::Notification::TurnStarted(
                serde_json::from_value(json!({
                    "threadId": native_thread_id,
                    "turn": { "id": native_turn_id, "status": "inProgress" }
                }))
                .unwrap(),
            ))
        }

        fn turn_completed(
            native_thread_id: &str,
            native_turn_id: &str,
        ) -> codex_codes::ServerMessage {
            notification(codex_codes::messages::Notification::TurnCompleted(
                serde_json::from_value(json!({
                    "threadId": native_thread_id,
                    "turn": { "id": native_turn_id, "status": "completed" }
                }))
                .unwrap(),
            ))
        }

        fn agent_message_completed(
            native_thread_id: &str,
            native_turn_id: &str,
            item_id: &str,
            text: &str,
        ) -> codex_codes::ServerMessage {
            notification(codex_codes::messages::Notification::ItemCompleted(
                serde_json::from_value(json!({
                    "threadId": native_thread_id,
                    "turnId": native_turn_id,
                    "completedAtMs": 1000,
                    "item": { "type": "agentMessage", "id": item_id, "text": text }
                }))
                .unwrap(),
            ))
        }

        fn subagent_started(
            parent_native_thread_id: &str,
            parent_native_turn_id: &str,
            child_native_thread_id: &str,
        ) -> codex_codes::ServerMessage {
            notification(codex_codes::messages::Notification::ItemCompleted(
                serde_json::from_value(json!({
                    "threadId": parent_native_thread_id,
                    "turnId": parent_native_turn_id,
                    "completedAtMs": 1000,
                    "item": {
                        "type": "subAgentActivity",
                        "id": "spawn-1",
                        "kind": "started",
                        "agentThreadId": child_native_thread_id,
                        "agentPath": "/root/explorer"
                    }
                }))
                .unwrap(),
            ))
        }

        async fn parent_with_active_turn(
            harness: &Arc<CodexHarness>,
            controller: &FakeCodexController,
        ) -> (ThreadHandle, String, AgentEventStream) {
            let parent = harness
                .open_thread(open_opts(ThreadId::new(), None))
                .await
                .unwrap();
            let parent_stream = harness.subscribe(&parent);
            harness
                .start_turn(
                    &parent,
                    UserInput::text("spawn a child"),
                    build_turn_overrides(),
                )
                .await
                .unwrap();
            let native_turn = controller.started_turns().await[0].native_turn_id.clone();
            (parent, native_turn, parent_stream)
        }

        async fn barrier(
            controller: &FakeCodexController,
            parent: &ThreadHandle,
            native_turn: &str,
            parent_stream: &mut AgentEventStream,
            label: &str,
        ) {
            let marker = format!("barrier-{label}");
            controller
                .send_server_message(agent_message_completed(
                    &parent.harness_thread_id,
                    native_turn,
                    &marker,
                    &marker,
                ))
                .await;
            recv_matching_event(parent_stream, label, |event| {
                matches!(event, AgentEvent::ItemCompleted { item, .. } if item.harness_item_id == marker)
            })
            .await;
        }

        async fn expect_event(stream: &mut AgentEventStream, label: &str) -> AgentEvent {
            timeout(Duration::from_secs(1), stream.recv())
                .await
                .unwrap_or_else(|_| panic!("timed out waiting for {label}"))
                .unwrap_or_else(|error| panic!("stream closed while waiting for {label}: {error}"))
        }

        fn item_id_of(event: &AgentEvent) -> Option<&str> {
            match event {
                AgentEvent::ItemCompleted { item, .. } => Some(item.harness_item_id.as_str()),
                _ => None,
            }
        }

        #[tokio::test]
        async fn child_frames_before_claim_reach_the_child_subscriber() {
            let (harness, controller) = spawn_fake_harness();
            let mut discoveries = harness.discoveries();
            let (parent, parent_turn, mut parent_stream) =
                parent_with_active_turn(&harness, &controller).await;

            controller
                .send_server_message(subagent_started(
                    &parent.harness_thread_id,
                    &parent_turn,
                    "native-child",
                ))
                .await;
            controller
                .send_server_message(thread_started("native-child", &parent.harness_thread_id))
                .await;
            controller
                .send_server_message(turn_started("native-child", "child-turn-1"))
                .await;
            controller
                .send_server_message(agent_message_completed(
                    "native-child",
                    "child-turn-1",
                    "child-msg-1",
                    "hello",
                ))
                .await;
            controller
                .send_server_message(turn_completed("native-child", "child-turn-1"))
                .await;

            let link = recv_matching_event(&mut parent_stream, "sub-agent link", |event| {
                matches!(event, AgentEvent::ItemCompleted { item, .. }
                    if matches!(&item.payload, ItemPayload::Activity { subagent: Some(_), .. }))
            })
            .await;
            match link {
                AgentEvent::ItemCompleted { item, .. } => match item.payload {
                    ItemPayload::Activity { subagent, .. } => {
                        assert_eq!(subagent.unwrap().harness_thread_id, "native-child");
                    }
                    other => panic!("expected activity, got {other:?}"),
                },
                other => panic!("expected item completion, got {other:?}"),
            }
            barrier(
                &controller,
                &parent,
                &parent_turn,
                &mut parent_stream,
                "child frames processed",
            )
            .await;

            let discovery = timeout(Duration::from_secs(1), discoveries.recv())
                .await
                .expect("timed out waiting for child discovery")
                .expect("discovery stream closed");
            assert_eq!(discovery.harness_thread_id, "native-child");
            assert_eq!(
                discovery.parent_harness_thread_id.as_deref(),
                Some(parent.harness_thread_id.as_str())
            );

            let child = harness
                .claim_native_thread(
                    ThreadId::new(),
                    "native-child".into(),
                    PathBuf::from("/tmp"),
                )
                .await
                .unwrap();
            assert_eq!(child.thread, discovery.thread);
            let mut child_stream = harness.subscribe(&child);

            let started = expect_event(&mut child_stream, "child TurnStarted").await;
            assert!(
                matches!(started, AgentEvent::TurnStarted { thread, .. } if thread == child.thread)
            );
            let message = expect_event(&mut child_stream, "child message").await;
            assert!(
                matches!(&message, AgentEvent::ItemCompleted { thread, item, .. }
                if *thread == child.thread
                    && matches!(&item.payload, ItemPayload::AgentMessage { text } if text == "hello"))
            );
            let completed = expect_event(&mut child_stream, "child TurnCompleted").await;
            assert!(
                matches!(completed, AgentEvent::TurnCompleted { thread, status, .. }
                if thread == child.thread && status.kind == TurnStatusKind::Completed)
            );
        }

        #[tokio::test]
        async fn discovery_before_link_has_no_parent_and_claim_adopts_identity() {
            let (harness, controller) = spawn_fake_harness();
            let mut discoveries = harness.discoveries();
            let (parent, parent_turn, mut parent_stream) =
                parent_with_active_turn(&harness, &controller).await;

            controller
                .send_server_message(turn_started("native-child", "child-turn-1"))
                .await;
            barrier(
                &controller,
                &parent,
                &parent_turn,
                &mut parent_stream,
                "discovery before link",
            )
            .await;
            let discovery = expect_discovery(&mut discoveries, "child discovery").await;
            assert_eq!(discovery.parent_harness_thread_id, None);

            controller
                .send_server_message(subagent_started(
                    &parent.harness_thread_id,
                    &parent_turn,
                    "native-child",
                ))
                .await;
            barrier(
                &controller,
                &parent,
                &parent_turn,
                &mut parent_stream,
                "link after discovery",
            )
            .await;

            let proposed = [ThreadId::new(), ThreadId::new()];
            let sender_count = lock_senders(&harness.senders).len();
            for proposed_thread in proposed {
                let claimed = harness
                    .claim_native_thread(
                        proposed_thread,
                        "native-child".into(),
                        PathBuf::from("/tmp"),
                    )
                    .await
                    .unwrap();
                assert_eq!(claimed.thread, discovery.thread);
                assert_eq!(
                    claimed.parent_harness_thread_id.as_deref(),
                    Some(parent.harness_thread_id.as_str())
                );
                assert!(sender_for_thread(&harness.senders, proposed_thread).is_none());
            }
            assert!(sender_for_thread(&harness.senders, discovery.thread).is_some());
            assert_eq!(lock_senders(&harness.senders).len(), sender_count);
        }

        #[tokio::test]
        async fn discovery_after_link_carries_the_attested_parent() {
            let (harness, controller) = spawn_fake_harness();
            let mut discoveries = harness.discoveries();
            let (parent, parent_turn, mut parent_stream) =
                parent_with_active_turn(&harness, &controller).await;

            controller
                .send_server_message(subagent_started(
                    &parent.harness_thread_id,
                    &parent_turn,
                    "native-child",
                ))
                .await;
            controller
                .send_server_message(turn_started("native-child", "child-turn-1"))
                .await;
            barrier(
                &controller,
                &parent,
                &parent_turn,
                &mut parent_stream,
                "linked child discovery",
            )
            .await;

            let discovery = expect_discovery(&mut discoveries, "linked child discovery").await;
            assert_eq!(
                discovery.parent_harness_thread_id.as_deref(),
                Some(parent.harness_thread_id.as_str())
            );
            let child = harness
                .claim_native_thread(
                    ThreadId::new(),
                    "native-child".into(),
                    PathBuf::from("/tmp"),
                )
                .await
                .unwrap();
            let mut child_stream = harness.subscribe(&child);
            let event = expect_event(&mut child_stream, "child turn start").await;
            assert!(matches!(event, AgentEvent::TurnStarted { thread, .. }
                    if thread == discovery.thread && thread == child.thread));
        }

        #[tokio::test]
        async fn unknown_server_request_discovers_and_routes_the_thread() {
            let (harness, controller) = spawn_fake_harness();
            let mut discoveries = harness.discoveries();
            let (parent, parent_turn, mut parent_stream) =
                parent_with_active_turn(&harness, &controller).await;

            controller
                .send_server_message(command_approval_request(
                    "child-approval",
                    "native-child",
                    "child-turn-1",
                ))
                .await;
            barrier(
                &controller,
                &parent,
                &parent_turn,
                &mut parent_stream,
                "unknown server request",
            )
            .await;

            let discovery = expect_discovery(&mut discoveries, "approval discovery").await;
            assert_eq!(discovery.harness_thread_id, "native-child");
            let child = harness
                .claim_native_thread(
                    ThreadId::new(),
                    "native-child".into(),
                    PathBuf::from("/tmp"),
                )
                .await
                .unwrap();
            assert_eq!(child.thread, discovery.thread);
            let mut child_stream = harness.subscribe(&child);
            let event = expect_event(&mut child_stream, "child approval").await;
            assert!(matches!(event, AgentEvent::ApprovalRequested { thread, .. }
                    if thread == discovery.thread));
            assert!(controller.response_errors().await.is_empty());
        }

        async fn expect_discovery(
            discoveries: &mut DiscoveryStream,
            label: &str,
        ) -> ThreadDiscovered {
            timeout(Duration::from_secs(1), discoveries.recv())
                .await
                .unwrap_or_else(|_| panic!("timed out waiting for {label}"))
                .unwrap_or_else(|error| {
                    panic!("discovery stream closed while waiting for {label}: {error}")
                })
        }

        #[tokio::test]
        async fn events_after_claim_and_before_subscribe_are_retained() {
            let (harness, controller) = spawn_fake_harness();
            let (parent, parent_turn, mut parent_stream) =
                parent_with_active_turn(&harness, &controller).await;
            let child = harness
                .claim_native_thread(
                    ThreadId::new(),
                    "native-child".into(),
                    PathBuf::from("/tmp"),
                )
                .await
                .unwrap();

            controller
                .send_server_message(turn_started("native-child", "child-turn-1"))
                .await;
            controller
                .send_server_message(agent_message_completed(
                    "native-child",
                    "child-turn-1",
                    "m1",
                    "early",
                ))
                .await;
            barrier(
                &controller,
                &parent,
                &parent_turn,
                &mut parent_stream,
                "child events broadcast without receiver",
            )
            .await;

            let mut child_stream = harness.subscribe(&child);
            let started = expect_event(&mut child_stream, "child TurnStarted").await;
            assert!(matches!(started, AgentEvent::TurnStarted { .. }));
            let message = expect_event(&mut child_stream, "child message").await;
            assert_eq!(item_id_of(&message), Some("m1"));
        }

        #[tokio::test]
        async fn slow_subscriber_receives_every_event_in_order() {
            let (harness, controller) = spawn_fake_harness();
            let (parent, parent_turn, mut parent_stream) =
                parent_with_active_turn(&harness, &controller).await;
            let child = harness
                .claim_native_thread(
                    ThreadId::new(),
                    "native-child".into(),
                    PathBuf::from("/tmp"),
                )
                .await
                .unwrap();
            let mut child_stream = harness.subscribe(&child);

            let burst_controller = controller.clone();
            let burst = tokio::spawn(async move {
                burst_controller
                    .send_server_message(turn_started("native-child", "child-turn-1"))
                    .await;
                for i in 0..300 {
                    burst_controller
                        .send_server_message(agent_message_completed(
                            "native-child",
                            "child-turn-1",
                            &format!("m{i}"),
                            "x",
                        ))
                        .await;
                }
                burst_controller
                    .send_server_message(turn_completed("native-child", "child-turn-1"))
                    .await;
            });
            burst.await.unwrap();
            barrier(
                &controller,
                &parent,
                &parent_turn,
                &mut parent_stream,
                "burst processed",
            )
            .await;

            let started = expect_event(&mut child_stream, "child TurnStarted").await;
            assert!(matches!(started, AgentEvent::TurnStarted { .. }));
            for i in 0..300 {
                let event = expect_event(&mut child_stream, &format!("message m{i}")).await;
                assert_eq!(item_id_of(&event), Some(format!("m{i}").as_str()));
            }
            let completed = expect_event(&mut child_stream, "child TurnCompleted").await;
            assert!(matches!(completed, AgentEvent::TurnCompleted { .. }));
        }

        #[tokio::test]
        async fn resubscribing_after_dropping_the_stream_yields_unconsumed_events() {
            let (harness, controller) = spawn_fake_harness();
            let (parent, parent_turn, mut parent_stream) =
                parent_with_active_turn(&harness, &controller).await;
            let child = harness
                .claim_native_thread(
                    ThreadId::new(),
                    "native-child".into(),
                    PathBuf::from("/tmp"),
                )
                .await
                .unwrap();
            let mut first = harness.subscribe(&child);

            controller
                .send_server_message(turn_started("native-child", "child-turn-1"))
                .await;
            let started = expect_event(&mut first, "child TurnStarted").await;
            assert!(matches!(started, AgentEvent::TurnStarted { .. }));
            drop(first);

            controller
                .send_server_message(agent_message_completed(
                    "native-child",
                    "child-turn-1",
                    "after-drop",
                    "tail",
                ))
                .await;
            barrier(
                &controller,
                &parent,
                &parent_turn,
                &mut parent_stream,
                "tail processed without receiver",
            )
            .await;

            let mut second = harness.subscribe(&child);
            let event = expect_event(&mut second, "tail after resubscribe").await;
            assert_eq!(item_id_of(&event), Some("after-drop"));
        }

        #[tokio::test]
        async fn child_events_are_read_while_no_turn_is_active() {
            let (harness, controller) = spawn_fake_harness();
            let _parent = harness
                .open_thread(open_opts(ThreadId::new(), None))
                .await
                .unwrap();
            let child = harness
                .claim_native_thread(
                    ThreadId::new(),
                    "native-child".into(),
                    PathBuf::from("/tmp"),
                )
                .await
                .unwrap();
            let mut child_stream = harness.subscribe(&child);

            controller
                .send_server_message(turn_started("native-child", "child-turn-1"))
                .await;

            let started = expect_event(&mut child_stream, "child TurnStarted while idle").await;
            assert!(matches!(started, AgentEvent::TurnStarted { .. }));
        }
    }
}
