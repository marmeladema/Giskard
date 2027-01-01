use std::os::unix::fs::PermissionsExt;
use std::sync::Arc;

use async_trait::async_trait;
use giskard_core::error::{HarnessError, PersistError};
use giskard_harness_claude::{ClaudeHarness, ClaudeLaunchOptions, DEFAULT_IDLE_TIMEOUT};
use giskard_harness_codex::{CodexDeclarationOptions, CodexHarness, CodexLaunchOptions};
use giskard_persist::{Config, HarnessCatalog, HarnessDeclaration};
use giskard_server::{
    AppState, HarnessInstanceSpec, HarnessKind, HarnessKindFactory, LogDriverEventSink, build_app,
};
use tracing::{debug, error, info, warn};
use tracing_subscriber::prelude::*;

const HTTP_GRACEFUL_SHUTDOWN_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(15);

struct CodexKind;

/// Type-check a `codex` declaration's kind-specific keys.
fn codex_options(declaration: &HarnessDeclaration) -> Result<CodexDeclarationOptions, String> {
    let options: CodexDeclarationOptions = toml::Value::Table(declaration.options.clone())
        .try_into()
        .map_err(|error: toml::de::Error| error.message().to_owned())?;
    options.validate()?;
    Ok(options)
}

#[async_trait]
impl HarnessKind for CodexKind {
    fn name(&self) -> &str {
        "codex"
    }

    fn validate(&self, declaration: &HarnessDeclaration) -> Result<(), String> {
        codex_options(declaration).map(|_| ())
    }

    async fn create(
        &self,
        spec: HarnessInstanceSpec<'_>,
        bootstrap: giskard_harness::HarnessBootstrap,
    ) -> Result<Arc<dyn giskard_harness::AgentHarness>, HarnessError> {
        let declaration = spec.declaration;
        // Validated at boot; re-checked rather than trusted so a failure is an error, not a panic.
        let options = codex_options(declaration).map_err(|message| {
            HarnessError::Unsupported(format!("[harnesses.{}] {message}", spec.name))
        })?;
        let launch = CodexLaunchOptions {
            command: declaration.command.as_ref().map(std::path::PathBuf::from),
            args: declaration.args.clone(),
            env: spec.env,
            profile: options.profile,
            project_id: Some(spec.project_id),
            declaration: Some(spec.name.to_owned()),
        };
        Ok(CodexHarness::launch(spec.workspace_root, launch, bootstrap).await?)
    }
}

struct ClaudeCodeKind;

/// A `claude-code` declaration's one kind-specific key: everything else the adapter needs from the
/// environment is the neutral `env` overlay (plan §5.1). Typing the table keeps a misspelt or
/// misplaced key a startup error, as it is for Codex.
#[derive(Default, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ClaudeDeclarationOptions {
    /// Seconds a thread's `claude` process may sit idle before it is stopped (and resumed on the
    /// thread's next message). Absent is the adapter's default; `0` never stops one.
    #[serde(default)]
    idle_shutdown_secs: Option<u64>,
}

impl ClaudeDeclarationOptions {
    /// The adapter's idle timeout: absent → `DEFAULT_IDLE_TIMEOUT`, `0` → never.
    fn idle_timeout(&self) -> Option<std::time::Duration> {
        match self.idle_shutdown_secs {
            None => Some(DEFAULT_IDLE_TIMEOUT),
            Some(0) => None,
            Some(secs) => Some(std::time::Duration::from_secs(secs)),
        }
    }
}

/// Type-check a `claude-code` declaration's kind-specific keys.
fn claude_options(declaration: &HarnessDeclaration) -> Result<ClaudeDeclarationOptions, String> {
    toml::Value::Table(declaration.options.clone())
        .try_into()
        .map_err(|error: toml::de::Error| error.message().to_owned())
}

#[async_trait]
impl HarnessKind for ClaudeCodeKind {
    fn name(&self) -> &str {
        "claude-code"
    }

    fn validate(&self, declaration: &HarnessDeclaration) -> Result<(), String> {
        claude_options(declaration).map(|_| ())
    }

    async fn create(
        &self,
        spec: HarnessInstanceSpec<'_>,
        bootstrap: giskard_harness::HarnessBootstrap,
    ) -> Result<Arc<dyn giskard_harness::AgentHarness>, HarnessError> {
        let declaration = spec.declaration;
        // Validated at boot; re-checked rather than trusted so a failure is an error, not a panic.
        let options = claude_options(declaration).map_err(|message| {
            HarnessError::Unsupported(format!("[harnesses.{}] {message}", spec.name))
        })?;
        let idle_timeout = options.idle_timeout();
        let launch = ClaudeLaunchOptions {
            command: declaration.command.as_ref().map(std::path::PathBuf::from),
            args: declaration.args.clone(),
            env: spec.env,
            project_id: Some(spec.project_id),
            declaration: Some(spec.name.to_owned()),
            idle_timeout,
        };
        // A primary thread's child is spawned from its own stored session id at `open_thread`;
        // the bootstrap binds the persisted sub-agent threads, whose `task:` native ids the
        // adapter could otherwise learn only from a live route.
        debug!(
            project_id = %spec.project_id,
            harness = spec.name,
            known_threads = bootstrap.known_threads.len(),
            idle_timeout_ms = idle_timeout.map(|timeout| timeout.as_millis() as u64),
            "claude-code instance created"
        );
        Ok(ClaudeHarness::new(spec.workspace_root, launch, &bootstrap))
    }
}

async fn load_required_config(
    store: &giskard_persist::PersistStore,
    data_dir: &std::path::Path,
) -> Result<Config, String> {
    let config_path = data_dir.join("config.toml");
    let metadata = tokio::fs::metadata(&config_path).await.map_err(|e| {
        if e.kind() == std::io::ErrorKind::NotFound {
            format!(
                "missing config file {}. GISKARD_DATA_DIR is {}. Copy config.example.toml there, \
                 edit it, and restart giskard-server.",
                config_path.display(),
                data_dir.display()
            )
        } else {
            format!(
                "cannot access config file {}: {e}. Check permissions and GISKARD_DATA_DIR.",
                config_path.display()
            )
        }
    })?;
    if !metadata.is_file() {
        return Err(format!(
            "config path {} exists but is not a regular file. GISKARD_DATA_DIR must point to a \
             data directory containing config.toml.",
            config_path.display()
        ));
    }

    store.load_config().await.map_err(|e| match e {
        PersistError::Io(message) => format!(
            "cannot read config file {}: {message}. Check file permissions and restart \
             giskard-server.",
            config_path.display()
        ),
        PersistError::Invalid(message) => format!(
            "invalid config file {}: {message}. Fix the TOML syntax or unsupported values and \
             restart giskard-server.",
            config_path.display()
        ),
        other => format!(
            "cannot load config file {}: {other}. Fix the config and restart giskard-server.",
            config_path.display()
        ),
    })
}

/// Say once, at startup, how many threads still store their turns in the format 1 flat layout.
///
/// Such a thread is listed but refused when opened, with the same instructions; this is for an
/// operator who reads the log before anyone clicks one. It never refuses to start: every other
/// thread works.
async fn unmigrated_thread_count(store: &giskard_persist::PersistStore) -> usize {
    let Ok(index) = store.load_project_index().await else {
        return 0;
    };
    let mut count = 0;
    for project in &index.projects {
        let Ok(threads) = store.list_threads(project.id).await else {
            continue;
        };
        for thread in threads {
            if store
                .require_current_turns(project.id, thread)
                .await
                .is_err()
            {
                count += 1;
            }
        }
    }
    count
}

async fn warn_about_unmigrated_threads(store: &giskard_persist::PersistStore) {
    let count = unmigrated_thread_count(store).await;
    if count > 0 {
        warn!(
            threads = count,
            action = "check_storage_layout",
            "{count} thread(s) still store their turns in the old flat format and cannot be \
             opened. Stop giskard-server, run `giskard-admin migrate-storage`, then start it again."
        );
    }
}

/// Name each `browse.roots` entry that does not resolve, such as a misspelt one: it allows nothing,
/// and the refusals that follow do not say why. It is not an error, since the directory may appear
/// later (a mount, say) and works from then on.
fn warn_about_unresolved_browse_roots(roots: &[String]) {
    for root in roots {
        if let Err(error) = std::fs::canonicalize(root) {
            warn!(
                root = ?root,
                %error,
                action = "check_browse_roots",
                "a [browse] roots entry cannot be resolved and allows nothing until it can"
            );
        }
    }
}

/// Take the data-directory lock, or refuse to start.
///
/// Two servers on one data directory would interleave writes that each believes are serialized by
/// its own in-process per-thread locks — which order nothing between processes. Refusing here is
/// also what makes `giskard-admin`'s destructive commands able to assume no server is running.
fn acquire_data_dir_lock(
    data_dir: &std::path::Path,
) -> Result<giskard_persist::DataDirLock, String> {
    match giskard_persist::DataDirLock::try_acquire(data_dir) {
        Ok(Some(lock)) => Ok(lock),
        Ok(None) => Err(format!(
            "another Giskard process is using the data directory {}. Stop it (or set \
             GISKARD_DATA_DIR to a different directory) and start giskard-server again.",
            data_dir.display()
        )),
        Err(e) => Err(format!(
            "cannot lock data directory {}: {e}",
            data_dir.display()
        )),
    }
}

fn load_or_create_session_key(data_dir: &std::path::Path) -> std::io::Result<Vec<u8>> {
    let key_path = data_dir.join("session.key");
    if key_path.exists() {
        match std::fs::read(&key_path) {
            Ok(key) if key.len() == 32 => return Ok(key),
            Ok(key) => {
                warn!(
                    path = ?key_path,
                    len = key.len(),
                    "ignoring invalid session key length"
                );
            }
            Err(e) => {
                warn!(path = ?key_path, "failed to read session key: {e}");
            }
        }
    }
    use rand::TryRng;
    let mut key = [0u8; 32];
    rand::rngs::SysRng
        .try_fill_bytes(&mut key)
        .map_err(std::io::Error::other)?;
    std::fs::create_dir_all(data_dir)?;
    std::fs::set_permissions(data_dir, std::fs::Permissions::from_mode(0o700))?;
    std::fs::write(&key_path, key)?;
    std::fs::set_permissions(&key_path, std::fs::Permissions::from_mode(0o600))?;
    Ok(key.to_vec())
}

#[tokio::main]
async fn main() {
    let startup = match prepare_startup().await {
        Ok(startup) => startup,
        Err(error) => {
            eprintln!("giskard-server: {error}");
            std::process::exit(1);
        }
    };
    // Acquire exclusion before the rolling appender opens files at the configured location. Keep
    // the guard in `main` so it outlives the server and the file logger.
    let _data_dir_lock = match acquire_data_dir_lock(&startup.data_dir) {
        Ok(lock) => lock,
        Err(error) => {
            eprintln!("giskard-server: {error}");
            std::process::exit(1);
        }
    };
    let configured_file =
        match configured_file_writer(&startup.config.logging.file, &startup.data_dir) {
            Ok(configured) => configured,
            Err(error) => {
                eprintln!("giskard-server: {error}");
                std::process::exit(1);
            }
        };
    let (file_writer, file_log_guard, file_log_path) = match configured_file {
        Some(configured) => (
            Some(configured.writer),
            Some(configured.guard),
            Some(configured.path),
        ),
        None => (None, None, None),
    };
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| "giskard=info".into());
    let file_layer = file_writer.map(|writer| {
        tracing_subscriber::fmt::layer()
            .with_ansi(false)
            .with_writer(writer)
    });
    tracing_subscriber::registry()
        .with(filter)
        .with(tracing_subscriber::fmt::layer())
        .with(file_layer)
        .init();

    if let Some(path) = file_log_path {
        info!(path = %path.display(), "file logging enabled");
    }
    info!(data_dir = ?startup.data_dir, "starting giskard server");

    let shutdown = giskard_server::shutdown::install_signal_handler();
    match giskard_server::shutdown::run_until_forced(run(startup, shutdown.clone()), shutdown).await
    {
        giskard_server::shutdown::RunOutcome::Completed(Ok(())) => {}
        giskard_server::shutdown::RunOutcome::Completed(Err(error)) => {
            error!(%error, "giskard server stopped with an error");
            eprintln!("giskard-server: {error}");
            drop(file_log_guard);
            std::process::exit(1);
        }
        giskard_server::shutdown::RunOutcome::Forced(signal) => {
            error!(
                signal,
                "second shutdown signal received; forcing process exit"
            );
            eprintln!("giskard-server: second {signal} received; forcing process exit");
            drop(file_log_guard);
            std::process::exit(1);
        }
    }
}

struct Startup {
    data_dir: std::path::PathBuf,
    store: Arc<giskard_persist::PersistStore>,
    config: giskard_persist::Config,
}

async fn prepare_startup() -> Result<Startup, String> {
    let data_dir = giskard_persist::default_data_dir();
    std::fs::create_dir_all(&data_dir)
        .map_err(|e| format!("cannot create data dir {}: {e}", data_dir.display()))?;

    let store = Arc::new(giskard_persist::PersistStore::new(data_dir.clone()));
    let config = load_required_config(store.as_ref(), &data_dir).await?;
    Ok(Startup {
        data_dir,
        store,
        config,
    })
}

struct ConfiguredFileWriter {
    writer: tracing_appender::non_blocking::NonBlocking,
    guard: tracing_appender::non_blocking::WorkerGuard,
    path: std::path::PathBuf,
}

fn configured_file_writer(
    config: &giskard_persist::config::FileLoggingConfig,
    data_dir: &std::path::Path,
) -> Result<Option<ConfiguredFileWriter>, String> {
    if !config.enabled {
        return Ok(None);
    }
    let configured_path = std::path::PathBuf::from(&config.path);
    let path = if configured_path.is_absolute() {
        configured_path
    } else {
        data_dir.join(configured_path)
    };
    let directory = path
        .parent()
        .ok_or_else(|| format!("file log path {} has no parent directory", path.display()))?;
    let prefix = path
        .file_name()
        .and_then(std::ffi::OsStr::to_str)
        .ok_or_else(|| {
            format!(
                "file log path {} has no valid UTF-8 file name",
                path.display()
            )
        })?;
    let appender = tracing_appender::rolling::RollingFileAppender::builder()
        .rotation(tracing_appender::rolling::Rotation::DAILY)
        .filename_prefix(prefix)
        .build(directory)
        .map_err(|error| {
            format!(
                "cannot initialize file logging at {}: {error}",
                path.display()
            )
        })?;
    let (writer, guard) = tracing_appender::non_blocking::NonBlockingBuilder::default()
        .lossy(false)
        .finish(appender);
    Ok(Some(ConfiguredFileWriter {
        writer,
        guard,
        path,
    }))
}

fn harness_catalog(config: &Config) -> Result<HarnessCatalog, String> {
    HarnessCatalog::resolve(config).map_err(|error| format!("invalid config.toml: {error}"))
}

/// The production factory: the `codex` and `claude-code` kinds over the given catalog, every
/// declaration validated.
fn production_factory(catalog: HarnessCatalog) -> Result<HarnessKindFactory, String> {
    let factory = HarnessKindFactory::new()
        .register(Arc::new(CodexKind))
        .map_err(|error| error.to_string())?
        .register(Arc::new(ClaudeCodeKind))
        .map_err(|error| error.to_string())?
        .with_catalog(catalog);
    factory
        .validate()
        .map_err(|error| format!("invalid config.toml: {error}"))?;
    for (name, declaration) in factory.catalog().iter() {
        info!(
            harness = name,
            kind = %declaration.kind(),
            default = declaration.default,
            env_names = ?declaration.env.names().collect::<Vec<_>>(),
            "declared harness"
        );
    }
    Ok(factory)
}

async fn run(
    startup: Startup,
    shutdown: tokio::sync::watch::Receiver<giskard_server::shutdown::Phase>,
) -> Result<(), String> {
    let session_key = load_or_create_session_key(&startup.data_dir).map_err(|e| {
        format!(
            "cannot load session key from {}: {e}",
            startup.data_dir.display()
        )
    })?;
    let bind = startup.config.server.bind.clone();
    let viz = startup.config.viz.clone();
    let retention = startup.config.retention.clone();

    // Declarations are read once, from the startup config, and every one is checked before the
    // listener binds, so a typo refuses startup instead of surfacing on the first project open.
    let catalog = harness_catalog(&startup.config)?;
    let factory = Arc::new(production_factory(catalog)?.with_data_dir(&startup.data_dir));

    // Before any request can start a deletion: the sweep assumes none is in flight.
    giskard_server::thread_deletion::sweep_abandoned_deletions(&startup.store).await;
    warn_about_unmigrated_threads(&startup.store).await;
    warn_about_unresolved_browse_roots(&startup.config.browse.roots);
    let mut state = AppState::new_with_config(
        startup.store,
        factory,
        session_key,
        Some(&viz),
        Some(&retention),
        Arc::new(LogDriverEventSink),
    );
    let registry = state.registry.clone();
    let app_shutdown = state.shutdown.clone();

    let listener = tokio::net::TcpListener::bind(&bind)
        .await
        .map_err(|e| format!("cannot bind {bind}: {e}"))?;
    let (monitor, monitor_task) = giskard_server::disk_usage::DiskUsageMonitor::spawn(
        startup.data_dir,
        startup.config.disk_usage,
        app_shutdown.clone(),
    );
    state.disk_usage = monitor;
    let (workspace_sizes, workspace_sizes_task) =
        giskard_server::workspace_sizes::WorkspaceSizeMonitor::spawn(
            state.store.clone(),
            registry.clone(),
            state.hub.clone(),
            app_shutdown.clone(),
        );
    state.workspace_sizes = workspace_sizes;
    state.websocket = startup.config.websocket;
    let app = build_app(state);
    info!(bind = %bind, "listening");
    let result = giskard_server::shutdown::serve_then_shutdown_registry(
        listener,
        app,
        app_shutdown.clone(),
        shutdown,
        HTTP_GRACEFUL_SHUTDOWN_TIMEOUT,
        "giskard-server",
        &registry,
    )
    .await;
    app_shutdown.trigger();
    if let Err(error) = monitor_task.await {
        error!(action = "join_disk_usage_monitor", %error, "disk usage monitor task failed during shutdown");
    }
    if let Err(error) = workspace_sizes_task.await {
        error!(action = "join_workspace_size_monitor", %error, "workspace size monitor task failed during shutdown");
    }
    result
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use super::*;

    #[test]
    fn configured_file_writer_writes_without_pruning_prefix_matches() {
        let tmp = tempfile::tempdir().expect("create temporary data directory");
        let log_dir = tmp.path().join("logs");
        std::fs::create_dir(&log_dir).expect("create log directory");
        let unrelated = log_dir.join("server.log.backup");
        std::fs::write(&unrelated, "keep me").expect("seed unrelated prefix match");
        let config = giskard_persist::config::FileLoggingConfig {
            enabled: true,
            path: "logs/server.log".into(),
        };
        let configured = configured_file_writer(&config, tmp.path())
            .expect("configure")
            .expect("enabled file logging");
        assert_eq!(configured.path, tmp.path().join("logs/server.log"));

        let mut writer = configured.writer;
        writeln!(writer, "file logging probe").expect("enqueue log record");
        drop(writer);
        drop(configured.guard);

        let entries = std::fs::read_dir(&log_dir)
            .expect("read log directory")
            .collect::<Result<Vec<_>, _>>()
            .expect("read log entries");
        assert_eq!(entries.len(), 2);
        assert_eq!(
            std::fs::read_to_string(unrelated).expect("read unrelated file"),
            "keep me"
        );
        let generated = entries
            .iter()
            .find(|entry| entry.file_name() != "server.log.backup")
            .expect("generated daily log");
        assert!(
            generated
                .file_name()
                .to_string_lossy()
                .starts_with("server.log.")
        );
        let contents = std::fs::read_to_string(generated.path()).expect("read log file");
        assert_eq!(contents, "file logging probe\n");
    }

    fn startup_factory(src: &str) -> Result<HarnessKindFactory, String> {
        let config: Config = toml::from_str(src).expect("config parses");
        harness_catalog(&config).and_then(production_factory)
    }

    #[test]
    fn every_kind_implied_by_name_is_one_this_server_builds() {
        for kind in HarnessCatalog::KINDS_IMPLIED_BY_NAME {
            let factory = startup_factory(&format!("[harnesses.{kind}]\n"))
                .unwrap_or_else(|error| panic!("[harnesses.{kind}] without `kind`: {error}"));
            assert_eq!(
                factory
                    .catalog()
                    .get(kind)
                    .map(|declaration| declaration.kind()),
                Some(*kind)
            );
        }
    }

    #[test]
    fn startup_accepts_no_harnesses_table_and_two_codex_declarations() {
        let factory = startup_factory("").expect("the synthesized codex is valid");
        assert_eq!(factory.catalog().default_name(), "codex");

        let factory = startup_factory(
            r#"
[harnesses.codex-stable]
kind = "codex"
default = true

[harnesses.codex-nightly]
kind = "codex"
command = "/opt/codex-nightly/bin/codex"
profile = "nightly"
[harnesses.codex-nightly.env]
CODEX_HOME = "/home/you/.codex-nightly"
"#,
        )
        .expect("the README example is valid");
        assert_eq!(factory.catalog().default_name(), "codex-stable");

        let factory = startup_factory(
            r#"
[harnesses.codex]
kind = "codex"
default = true

[harnesses.claude]
kind = "claude-code"
idle_shutdown_secs = 600
[harnesses.claude.env]
CLAUDE_CONFIG_DIR = "/home/you/.claude"
"#,
        )
        .expect("the README Claude Code example is valid");
        assert_eq!(factory.catalog().default_name(), "codex");
        assert_eq!(
            factory
                .catalog()
                .get("claude")
                .map(|declaration| declaration.kind()),
            Some("claude-code")
        );
    }

    #[test]
    fn startup_refuses_invalid_declarations_naming_the_key() {
        for (src, expected) in [
            (
                "[harnesses.x]\nkind = \"nope\"\n",
                "invalid config.toml: [harnesses.x] names kind \"nope\"",
            ),
            (
                "[harnesses.x]\nkind = \"claude\"\n",
                "invalid config.toml: [harnesses.x] names kind \"claude\", which this server \
                 cannot construct; supported kinds: codex, claude-code",
            ),
            (
                "[harnesses.x]\nkind = \"claude-code\"\nprofile = \"x\"\n",
                "invalid config.toml: [harnesses.x] unknown field `profile`",
            ),
            (
                "[harnesses.x]\nkind = \"claude-code\"\nidle_shutdown_secs = \"soon\"\n",
                "invalid config.toml: [harnesses.x] invalid type: string \"soon\"",
            ),
            (
                "[harnesses.x]\nkind = \"codex\"\nidle_shutdown_secs = 30\n",
                "invalid config.toml: [harnesses.x] unknown field `idle_shutdown_secs`",
            ),
            (
                "[harnesses.x]\nkind = \"codex\"\nprofile = \"\"\n",
                "invalid config.toml: [harnesses.x] `profile` must not be blank",
            ),
            (
                "[harnesses.x]\nkind = \"codex\"\nprofiel = \"p\"\n",
                "invalid config.toml: [harnesses.x] unknown field `profiel`",
            ),
            (
                "[harnesses.x]\nkind = \"codex\"\ndefault = true\n\
                 [harnesses.y]\nkind = \"codex\"\ndefault = true\n",
                "invalid config.toml: [harnesses.x], [harnesses.y] are all marked",
            ),
            (
                "[harnesses.x]\nkind = \"codex\"\n[harnesses.x.env]\n\"A=B\" = \"v\"\n",
                "invalid config.toml: [harnesses.x.env] has an invalid variable name",
            ),
        ] {
            let error = match startup_factory(src) {
                Err(error) => error,
                Ok(_) => panic!("{src:?} must refuse startup"),
            };
            assert!(error.starts_with(expected), "{src:?}: {error}");
        }
    }

    #[test]
    fn idle_shutdown_secs_is_a_claude_code_key() {
        for (src, expected) in [
            ("", Some(DEFAULT_IDLE_TIMEOUT)),
            ("idle_shutdown_secs = 0\n", None),
            (
                "idle_shutdown_secs = 30\n",
                Some(std::time::Duration::from_secs(30)),
            ),
            // TOML's largest integer: accepted, and the adapter never reaps on a deadline the
            // clock cannot hold.
            (
                "idle_shutdown_secs = 9223372036854775807\n",
                Some(std::time::Duration::from_secs(i64::MAX as u64)),
            ),
        ] {
            let factory = startup_factory(&format!(
                "[harnesses.claude]\nkind = \"claude-code\"\n{src}"
            ))
            .unwrap_or_else(|error| panic!("{src:?} must be accepted: {error}"));
            let declaration = factory.catalog().get("claude").expect("declared");
            let options = claude_options(declaration).expect("typed");
            assert_eq!(options.idle_timeout(), expected, "{src:?}");
        }
    }

    /// A second server on one data directory would interleave writes that each believes its own
    /// in-process per-thread locks serialize — and those order nothing between processes.
    #[test]
    fn startup_refuses_a_data_directory_another_process_holds() {
        let tmp = tempfile::tempdir().expect("create tempdir");
        let held = acquire_data_dir_lock(tmp.path()).expect("first server takes the directory");

        let error =
            acquire_data_dir_lock(tmp.path()).expect_err("a second server must refuse to start");
        assert!(
            error.contains("another Giskard process is using the data directory"),
            "unexpected error: {error}"
        );
        assert!(
            error.contains("GISKARD_DATA_DIR"),
            "unexpected error: {error}"
        );

        drop(held);
        assert!(
            acquire_data_dir_lock(tmp.path()).is_ok(),
            "the directory is takeable once the first server is gone"
        );
    }

    /// Only threads whose turns are still format 1 are counted, in every project.
    #[tokio::test]
    async fn startup_counts_threads_whose_turns_are_still_format_1() {
        let tmp = tempfile::tempdir().expect("create tempdir");
        let store = giskard_persist::PersistStore::new(tmp.path().to_path_buf());
        assert_eq!(unmigrated_thread_count(&store).await, 0);

        for name in ["one", "two"] {
            let project = giskard_core::ProjectId::new();
            store
                .create_project(project, name, "/tmp/proj", "codex")
                .await
                .expect("create project");
            let threads_dir = store.threads_dir(project);
            tokio::fs::create_dir_all(&threads_dir)
                .await
                .expect("threads dir");
            let flat = giskard_core::ThreadId::new();
            tokio::fs::write(threads_dir.join(format!("{flat}.json")), b"{}")
                .await
                .expect("write a format 1 record");
            tokio::fs::create_dir_all(threads_dir.join(giskard_core::ThreadId::new().to_string()))
                .await
                .expect("a current thread directory");
        }

        assert_eq!(unmigrated_thread_count(&store).await, 2);
    }

    #[tokio::test]
    async fn required_config_rejects_missing_file() {
        let tmp = tempfile::tempdir().expect("create tempdir");
        let store = giskard_persist::PersistStore::new(tmp.path().to_path_buf());

        let error = load_required_config(&store, tmp.path())
            .await
            .expect_err("missing config.toml should fail startup");

        assert!(
            error.contains("missing config file"),
            "unexpected error: {error}"
        );
        assert!(error.contains("config.toml"), "unexpected error: {error}");
    }

    #[tokio::test]
    async fn required_config_accepts_existing_empty_file() {
        let tmp = tempfile::tempdir().expect("create tempdir");
        tokio::fs::write(tmp.path().join("config.toml"), "")
            .await
            .expect("write config");
        let store = giskard_persist::PersistStore::new(tmp.path().to_path_buf());

        let config = load_required_config(&store, tmp.path())
            .await
            .expect("existing empty config should use defaults");

        assert_eq!(config.server.bind, "127.0.0.1:8787");
        assert!(config.providers.is_empty());
    }

    #[tokio::test]
    async fn required_config_reports_invalid_toml() {
        let tmp = tempfile::tempdir().expect("create tempdir");
        tokio::fs::write(tmp.path().join("config.toml"), "[server\nbind = 1")
            .await
            .expect("write config");
        let store = giskard_persist::PersistStore::new(tmp.path().to_path_buf());

        let error = load_required_config(&store, tmp.path())
            .await
            .expect_err("invalid config.toml should fail startup");

        assert!(
            error.contains("invalid config file"),
            "unexpected error: {error}"
        );
        assert!(error.contains("config.toml"), "unexpected error: {error}");
        assert!(
            error.contains("restart giskard-server"),
            "unexpected error: {error}"
        );
    }
}
