use std::sync::Arc;

use axum::{Router, middleware};

use giskard_persist::PersistStore;

use crate::headers::security_headers_middleware;
use crate::highlight::Highlighter;
use crate::hub::Hub;
use crate::ledger;
use crate::registry::{DriverEventSink, HarnessFactory, HarnessRegistry, LogDriverEventSink};
use crate::routes::{http_request_context_middleware, protected_routes, public_routes};
use crate::thread_metadata::ThreadMetadataService;
use crate::throttle::LoginThrottle;

#[derive(Clone)]
pub struct AppShutdown {
    sender: tokio::sync::watch::Sender<bool>,
}

impl Default for AppShutdown {
    fn default() -> Self {
        let (sender, _) = tokio::sync::watch::channel(false);
        Self { sender }
    }
}

impl AppShutdown {
    pub fn trigger(&self) {
        self.sender.send_replace(true);
    }

    pub async fn wait(&self) {
        let mut receiver = self.sender.subscribe();
        while !*receiver.borrow_and_update() {
            if receiver.changed().await.is_err() {
                return;
            }
        }
    }
}

/// Shared application state passed to all Axum handlers and middleware.
///
/// Created once at startup and cloned (cheaply — everything is behind `Arc`)
/// into each request handler.
#[derive(Clone)]
pub struct AppState {
    pub store: Arc<PersistStore>,
    pub hub: Arc<Hub>,
    pub(crate) thread_metadata: Arc<ThreadMetadataService>,
    pub registry: Arc<HarnessRegistry>,
    pub highlighter: Arc<Highlighter>,
    pub session_key: Arc<[u8]>,
    /// Global brute-force throttle for `/api/login`.
    pub login_throttle: Arc<LoginThrottle>,
    /// Process-shutdown notification for long-lived upgraded connections.
    pub shutdown: AppShutdown,
    /// Global filesystem-capacity projection; no project or thread identities are owned here.
    pub disk_usage: crate::disk_usage::DiskUsageMonitor,
    /// Disk usage of every worktree and project checkout, merged into thread lists; shows nothing
    /// until spawned.
    pub workspace_sizes: crate::workspace_sizes::WorkspaceSizeMonitor,
    /// Background thread deletions in flight, and the last failed one per root thread.
    pub thread_deletions: Arc<crate::thread_deletion::ThreadDeletionService>,
    /// The browser WebSocket's settings (`[websocket]`).
    pub websocket: giskard_persist::config::WebSocketConfig,
}

impl AppState {
    /// Create a new `AppState` with default settings (10 MiB highlight limit).
    pub fn new(
        store: Arc<PersistStore>,
        factory: Arc<dyn HarnessFactory>,
        session_key: Vec<u8>,
    ) -> Self {
        Self::new_with_config(
            store,
            factory,
            session_key,
            None,
            None,
            Arc::new(LogDriverEventSink),
        )
    }

    /// Create a new `AppState` with visualization config from `config.toml`.
    ///
    /// When `viz_config` is `None`, defaults are used (10 MiB highlight limit).
    pub fn new_with_config(
        store: Arc<PersistStore>,
        factory: Arc<dyn HarnessFactory>,
        session_key: Vec<u8>,
        viz_config: Option<&giskard_persist::config::VizConfig>,
        retention_config: Option<&giskard_persist::config::RetentionConfig>,
        driver_events: Arc<dyn DriverEventSink>,
    ) -> Self {
        let hub = Arc::new(Hub::new());
        let max_command_output_bytes = retention_config.map_or(
            giskard_persist::config::RetentionConfig::DEFAULT_MAX_COMMAND_OUTPUT_BYTES,
            |retention| retention.max_command_output_bytes,
        );
        let highlighter = match viz_config {
            Some(viz) => Arc::new(Highlighter::with_max_size(viz.max_highlight_size)),
            None => Arc::new(Highlighter::new()),
        };
        let ledger = ledger::spawn(store.clone());
        let registry = Arc::new(HarnessRegistry::new_with_max_command_output_bytes(
            factory,
            hub.clone(),
            max_command_output_bytes,
            store.clone(),
            ledger,
            driver_events,
        ));
        let thread_metadata = registry.thread_metadata_service();
        Self {
            store,
            hub,
            thread_metadata,
            registry,
            highlighter,
            session_key: session_key.into(),
            login_throttle: Arc::new(LoginThrottle::new()),
            shutdown: AppShutdown::default(),
            disk_usage: crate::disk_usage::DiskUsageMonitor::default(),
            workspace_sizes: crate::workspace_sizes::WorkspaceSizeMonitor::default(),
            thread_deletions: Arc::new(crate::thread_deletion::ThreadDeletionService::new()),
            websocket: giskard_persist::config::WebSocketConfig::default(),
        }
    }
}

pub fn build_app(state: AppState) -> Router {
    Router::new()
        .merge(public_routes())
        .merge(protected_routes(state.clone()))
        .layer(middleware::from_fn(security_headers_middleware))
        .layer(middleware::from_fn(http_request_context_middleware))
        .with_state(state)
}
