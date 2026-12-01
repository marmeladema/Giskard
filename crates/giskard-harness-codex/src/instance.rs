use super::*;
use crate::native_routes::UnknownNativeThread;
use crate::uploads::{cleanup_active_turn_upload, cleanup_all_active_turn_uploads};

/// One task-owned runtime for one Codex app-server process.
///
/// Exactly one instance is created for each spawned transport and moved into exactly one Tokio
/// task. Its mapper, active turns, pending steering requests, and pending context restores never
/// leave that task; helper futures may borrow this state only through `&mut self`. No independent
/// worker may mutate protocol state.
///
/// This runtime serves every native thread on the process and is unrelated to a primary-thread or
/// sub-agent hierarchy.
pub(super) struct CodexInstance<C> {
    client: C,
    receivers: WorkerReceivers,
    senders: SenderMap,
    discoveries: Arc<EventLog<ThreadDiscovered>>,
    worker_queue: Arc<WorkerQueueWatchdog>,
    workspace_root: PathBuf,
    writable_roots: Vec<PathBuf>,
    mapper: CodexMapper,
    active_turns: ActiveTurns,
    pending_steers: Vec<PendingSteer>,
    pending_context_restores: HashMap<NativeThreadId, PendingContextRestore>,
}

impl<C> CodexInstance<C> {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn new(
        client: C,
        receivers: WorkerReceivers,
        senders: SenderMap,
        discoveries: Arc<EventLog<ThreadDiscovered>>,
        worker_queue: Arc<WorkerQueueWatchdog>,
        workspace_root: PathBuf,
        writable_roots: Vec<PathBuf>,
        bootstrap: HarnessBootstrap,
    ) -> Result<Self, HarnessError> {
        let mapper = CodexMapper::new(workspace_root.clone());
        let mut instance = Self {
            client,
            receivers,
            senders,
            discoveries,
            worker_queue,
            workspace_root,
            writable_roots,
            mapper,
            active_turns: HashMap::new(),
            pending_steers: Vec::new(),
            pending_context_restores: HashMap::new(),
        };
        for binding in bootstrap.known_threads {
            instance.claim_thread_route(binding.harness_thread_id, binding.thread_id)?;
        }
        Ok(instance)
    }

    fn claim_thread_route(
        &mut self,
        harness_thread_id: String,
        thread_id: ThreadId,
    ) -> Result<(), HarnessError> {
        self.mapper.claim_thread(harness_thread_id, thread_id)?;
        self.ensure_thread_route_sender(thread_id);
        Ok(())
    }

    fn claim_or_adopt_thread_route(
        &mut self,
        harness_thread_id: String,
        proposed_thread_id: ThreadId,
    ) -> Result<ThreadId, HarnessError> {
        let thread_id = self
            .mapper
            .claim_or_adopt_thread(harness_thread_id, proposed_thread_id)?;
        self.ensure_thread_route_sender(thread_id);
        Ok(thread_id)
    }

    fn replace_thread_route(
        &mut self,
        expected_harness_thread_id: String,
        new_harness_thread_id: String,
        thread_id: ThreadId,
    ) -> Result<(), HarnessError> {
        self.mapper.replace_thread_route(
            expected_harness_thread_id,
            new_harness_thread_id,
            thread_id,
        )?;
        self.ensure_thread_route_sender(thread_id);
        Ok(())
    }

    fn ensure_thread_route_sender(&self, thread_id: ThreadId) {
        lock_senders(&self.senders)
            .entry(thread_id)
            .or_insert_with(|| Arc::new(EventLog::new()));
    }
}

impl<C> CodexInstance<C>
where
    C: CodexTransport,
{
    pub(super) async fn run(mut self) {
        let mut first_event_warn_tick = tokio::time::interval(Duration::from_secs(1));

        loop {
            tokio::select! {
                biased;
                _ = wait_for_shutdown_request(&mut self.receivers.shutdown) => {
                    self.fail_pending_steers("Codex harness shut down before turn steering completed")
                        .await;
                    cleanup_all_active_turn_uploads(&mut self.client, &mut self.active_turns).await;
                    shutdown_codex_transport(self.client, &self.workspace_root).await;
                    self.worker_queue.close();
                    self.discoveries.close();
                    self.receivers.done.send_replace(true);
                    return;
                }
                msg = self.client.next_message() => {
                    match msg {
                        Ok(Some(msg)) => {
                            observe_pending_context_restore(&mut self.pending_context_restores, &msg);
                            self.handle_server_message(msg).await;
                        }
                        Ok(None) => {
                            // Before the turns end, so each steer's row is an item of its turn.
                            self.fail_pending_steers("Codex stopped before reporting the steering input")
                                .await;
                            cleanup_all_active_turn_uploads(&mut self.client, &mut self.active_turns).await;
                            emit_incomplete_active_turns(
                                &self.senders,
                                &mut self.mapper,
                                &mut self.active_turns,
                                "Codex stream ended before turn completion",
                            )
                            .await;
                            break;
                        }
                        Err(CodexStreamError::NonJsonStdout {
                            parse_error,
                            raw_preview,
                            raw_bytes,
                        }) => {
                            warn!(
                                active_turns = self.active_turns.len(),
                                workspace_root = %self.workspace_root.display(),
                                error = %parse_error,
                                raw_bytes,
                                raw_preview = ?raw_preview,
                                "Ignoring non-JSON line from Codex app-server stdout"
                            );
                        }
                        Err(CodexStreamError::Fatal(e)) => {
                            let message = e.to_string();
                            if self.active_turns.is_empty() {
                                warn!(
                                    action = "read_codex_stream",
                                    error = %message,
                                    workspace_root = %self.workspace_root.display(),
                                    "Codex idle stream failed while background work was running"
                                );
                            } else {
                                warn!(
                                    action = "read_codex_stream",
                                    error = %message,
                                    active_turns = self.active_turns.len(),
                                    active_turn_states = ?active_turn_states(&self.active_turns),
                                    workspace_root = %self.workspace_root.display(),
                                    "Codex stream failed before all active turns completed"
                                );
                                self.fail_pending_steers("Codex stopped before reporting the steering input")
                                    .await;
                                cleanup_all_active_turn_uploads(&mut self.client, &mut self.active_turns).await;
                                emit_incomplete_active_turns(
                                    &self.senders,
                                    &mut self.mapper,
                                    &mut self.active_turns,
                                    format!("Codex stream failed before turn completion: {message}"),
                                )
                                .await;
                            }
                            break;
                        }
                    }
                }
                answered = poll_pending_steer(&mut self.pending_steers), if self.pending_steers.iter().any(|pending| pending.request.is_some()) => {
                    let (index, result) = answered;
                    self.on_steer_answer(index, result).await;
                }
                queued = self.receivers.commands.recv() => {
                    let queued = match queued {
                        Some(queued) => queued,
                        None => {
                            cleanup_all_active_turn_uploads(&mut self.client, &mut self.active_turns).await;
                            break;
                        }
                    };
                    self.worker_queue.mark_started(queued.token);
                    let token = queued.token;
                    self.handle_harness_command(queued).await;
                    self.worker_queue.mark_finished(token);
                }
                queued = self.receivers.controls.recv() => {
                    let Some(queued) = queued else {
                        cleanup_all_active_turn_uploads(&mut self.client, &mut self.active_turns).await;
                        break;
                    };
                    self.worker_queue.mark_started(queued.token);
                    let token = queued.token;
                    if self.handle_control_command(queued.command, token).await {
                        self.worker_queue.mark_finished(token);
                    }
                }
                _ = first_event_warn_tick.tick(), if !self.active_turns.is_empty() => {
                    warn_slow_first_events(&mut self.active_turns);
                }
            }
        }
        self.fail_pending_steers("Codex worker stopped before turn steering completed")
            .await;
        self.worker_queue.close();
        self.discoveries.close();
        self.receivers.done.send_replace(true);
    }

    async fn handle_harness_command(&mut self, queued: QueuedHarnessCommand) {
        match queued.command {
            HarnessCommand::OpenThread { opts, response } => {
                let result = self.handle_open_thread(&opts).await;
                match result {
                    Ok(outcome) => {
                        let handle = outcome.handle;
                        if let Some(model) = outcome.resume_replay_model {
                            let replaced = self.pending_context_restores.insert(
                                NativeThreadId::new(handle.harness_thread_id.clone()),
                                PendingContextRestore {
                                    thread: handle.thread,
                                    model,
                                    sink: opts.updates.clone(),
                                },
                            );
                            if let Some(replaced) = replaced {
                                warn!(
                                    thread_id = %handle.thread,
                                    replaced_thread_id = %replaced.thread,
                                    harness_thread_id = %handle.harness_thread_id,
                                    "replaced an overlapping pending context restore"
                                );
                            }
                        }
                        let _ = response.send(Ok(handle));
                    }
                    Err(error) => {
                        let _ = response.send(Err(error));
                    }
                }
            }
            HarnessCommand::StartTurn {
                thread,
                input,
                overrides,
                response,
            } => {
                match handle_start_turn(
                    &mut self.client,
                    &mut self.mapper,
                    &thread,
                    &input,
                    &overrides,
                    &self.writable_roots,
                )
                .await
                {
                    Ok(started) => {
                        let _ = response.send(Ok(started.turn));
                        self.active_turns.insert(
                            thread.thread,
                            ActiveTurn::new(*thread, started.turn)
                                .with_upload_dir(started.upload_dir),
                        );
                    }
                    Err(error) => {
                        let _ = response.send(Err(error));
                    }
                }
            }
        }
    }

    async fn handle_open_thread(
        &mut self,
        opts: &OpenThreadOptions,
    ) -> Result<OpenThreadOutcome, HarnessError> {
        let cwd = opts.workspace_root.to_string_lossy().to_string();
        let thread_id = opts.thread;

        // Track whether resume-by-id failed and we fell back to a fresh native thread (C5), so we
        // can warn the caller that agent context was lost while keeping the Giskard-side history.
        let mut resume_warning = None;

        let opened = if let Some(ref resume_id) = opts.resume {
            let context = CodexOperationContext::for_project("thread_resume", opts.project)
                .with_thread_id(thread_id)
                .with_harness_thread_id(resume_id);
            match resume_thread(
                &mut self.client,
                context,
                resume_id,
                &cwd,
                &opts.initial_model,
            )
            .await
            {
                Ok(opened) => opened,
                Err(e) => {
                    // C5: Codex thread store purged/rotated. Start fresh instead of hard-failing.
                    resume_warning = Some(HarnessNotice {
                        code: "codex_resume_failed".into(),
                        message: "Agent context was lost; started a fresh Codex session. History is intact."
                            .into(),
                        detail: Some(e.to_string()),
                    });
                    let context = CodexOperationContext::for_project(
                        "thread_start_after_resume_failed",
                        opts.project,
                    )
                    .with_thread_id(thread_id);
                    start_thread(&mut self.client, context, &cwd, &opts.initial_model).await?
                }
            }
        } else {
            let context = CodexOperationContext::for_project("thread_start", opts.project)
                .with_thread_id(thread_id);
            start_thread(&mut self.client, context, &cwd, &opts.initial_model).await?
        };

        // B4: bind the (possibly re-established) native id to the durable ThreadId. A failed
        // resume replaces the exact bootstrapped native route with the fresh provider identity.
        if let (Some(expected_harness_thread_id), Some(_)) = (&opts.resume, &resume_warning) {
            self.replace_thread_route(
                expected_harness_thread_id.clone(),
                opened.harness_thread_id.clone(),
                thread_id,
            )?;
        } else {
            self.claim_thread_route(opened.harness_thread_id.clone(), thread_id)?;
        }

        let _ = broadcast_event(&self.senders, thread_id, || AgentEvent::ThreadOpened {
            thread: thread_id,
            harness_thread_id: opened.harness_thread_id.clone(),
        })
        .await;

        if let Some(warning) = &resume_warning {
            let message = warning.message.clone();
            let _ = broadcast_event(&self.senders, thread_id, || AgentEvent::Error {
                thread: thread_id,
                turn: None,
                error: HarnessError::Transport(message),
            })
            .await;
        }

        let resume_replay_model = (opts.resume.is_some() && resume_warning.is_none())
            .then(|| opened.model.clone())
            .flatten();
        Ok(OpenThreadOutcome {
            handle: ThreadHandle {
                warning: resume_warning,
                resumed_model: opened.model,
                agent_name: opened.agent_name,
                parent_harness_thread_id: opened.parent_harness_thread_id,
                ..ThreadHandle::opened(
                    thread_id,
                    opened.harness_thread_id,
                    opts.workspace_root.clone(),
                )
            },
            resume_replay_model,
        })
    }
}

impl<C> CodexInstance<C>
where
    C: CodexTransport,
{
    fn map_or_discover<T>(
        &mut self,
        map: impl Fn(&mut CodexMapper) -> Result<T, UnknownNativeThread>,
        frame: &'static str,
    ) -> Option<T> {
        match map(&mut self.mapper) {
            Ok(mapped) => Some(mapped),
            Err(UnknownNativeThread { native_thread_id }) => {
                let thread = ThreadId::new();
                if let Err(error) = self.claim_thread_route(native_thread_id.to_string(), thread) {
                    warn!(
                        native_thread_id = %native_thread_id,
                        %thread,
                        %error,
                        frame,
                        "could not bind a native thread discovered from traffic; dropping frame"
                    );
                    return None;
                }
                let parent = self.mapper.native_parent(native_thread_id.as_str());
                info!(
                    native_thread_id = %native_thread_id,
                    %thread,
                    parent_harness_thread_id = parent.as_deref(),
                    frame,
                    "bound a native thread discovered from traffic"
                );
                self.discoveries.append(ThreadDiscovered {
                    thread,
                    harness_thread_id: native_thread_id.to_string(),
                    parent_harness_thread_id: parent,
                });
                match map(&mut self.mapper) {
                    Ok(mapped) => Some(mapped),
                    Err(error) => {
                        error!(
                            native_thread_id = %error.native_thread_id,
                            frame,
                            "native thread still unknown after binding; dropping frame"
                        );
                        None
                    }
                }
            }
        }
    }

    async fn handle_server_message(&mut self, message: codex_codes::ServerMessage) {
        let fallback_thread = fallback_thread(&self.mapper, &self.active_turns);
        match message {
            codex_codes::ServerMessage::Notification(notif) => {
                if let Some(event) = self
                    .map_or_discover(
                        |mapper| mapper.try_map_notification(&notif, fallback_thread),
                        "notification",
                    )
                    .flatten()
                {
                    let thread = event.thread_id();
                    if let Some(active) = self.active_turns.get_mut(&thread) {
                        active.mark_server_message();
                        if let AgentEvent::TurnStarted { turn, .. } = &event
                            && *turn == active.acknowledged_turn
                        {
                            active.active_turn = Some(*turn);
                        }
                    }
                    let completed_active_turn =
                        completed_current_active_turn(&self.active_turns, &event)
                            .map(|(_, turn)| turn);
                    if self.active_turns.contains_key(&thread)
                        && matches!(&event, AgentEvent::TurnCompleted { .. })
                        && completed_active_turn.is_none()
                    {
                        debug!(
                            %thread,
                            acknowledged_turn = display_opt(self.active_turns.get(&thread).map(|active| active.acknowledged_turn)),
                            event_turn = display_opt(event.turn()),
                            "ignoring Codex turn completion for a non-current turn"
                        );
                    }
                    let fatal_completion = self.active_turns.get(&thread).and_then(|active| {
                        active
                            .event_is_current_turn(&event)
                            .then(|| {
                                mapping::fatal_turn_error(&notif)
                                    .map(|message| (active.active_turn, message))
                            })
                            .flatten()
                    });
                    // A steer's outcome row comes before its turn's completion, so it is an item of
                    // the turn; a steer's echo settles it once broadcast (spec SO1–SO2).
                    if let AgentEvent::TurnCompleted { turn, status, .. } = &event {
                        let reason = if status.kind == TurnStatusKind::Interrupted {
                            SteerFailureReason::Interrupted
                        } else {
                            SteerFailureReason::NotTakenIn
                        };
                        self.fail_steers_of_turn(thread, *turn, reason, status.message.clone())
                            .await;
                    }
                    let echoed_steer = delivered_input_id(&event);
                    let _ = broadcast_event(&self.senders, thread, || event).await;
                    if let Some(input_id) = echoed_steer {
                        self.settle_echoed_steer(thread, input_id);
                    }
                    if let Some(turn) = completed_active_turn {
                        cleanup_active_turn_upload(
                            &mut self.client,
                            &mut self.active_turns,
                            thread,
                        )
                        .await;
                        self.active_turns.remove(&thread);
                        self.mapper.clear_active_turn(thread);
                        debug!(
                            %thread,
                            %turn,
                            remaining_active_turns = self.active_turns.len(),
                            "Codex turn completion observed"
                        );
                    } else if let Some((turn, message)) = fatal_completion {
                        if let Some(turn) = turn {
                            self.fail_steers_of_turn(
                                thread,
                                turn,
                                SteerFailureReason::NotTakenIn,
                                Some(message.clone()),
                            )
                            .await;
                        }
                        if emit_fatal_turn_completion(&self.senders, thread, turn, message).await {
                            cleanup_active_turn_upload(
                                &mut self.client,
                                &mut self.active_turns,
                                thread,
                            )
                            .await;
                            self.active_turns.remove(&thread);
                            self.mapper.clear_active_turn(thread);
                        }
                    }
                } else if let Some(message) = mapping::fatal_turn_error(&notif) {
                    let (harness_thread_id, native_turn_id) = match &notif {
                        codex_codes::messages::Notification::Error(error) => {
                            (Some(error.thread_id.as_str()), Some(error.turn_id.as_str()))
                        }
                        _ => (None, notif.turn_id()),
                    };
                    warn!(
                        action = "map_fatal_notification",
                        method = notif.method(),
                        harness_thread_id,
                        native_turn_id,
                        fallback_thread = %fallback_thread,
                        error = %message,
                        "dropping fatal Codex error notification that could not be mapped to a known thread"
                    );
                }
            }
            codex_codes::ServerMessage::Request { id, request } => {
                let Some(event) = self
                    .map_or_discover(
                        |mapper| mapper.try_map_server_request(&id, &request, fallback_thread),
                        "server_request",
                    )
                    .flatten()
                else {
                    respond_unroutable_server_request(&mut self.client, &id, &request).await;
                    return;
                };
                let thread = event.thread_id();
                if let Some(active) = self.active_turns.get_mut(&thread) {
                    active.mark_server_message();
                }
                let _ = broadcast_event(&self.senders, thread, || event).await;
            }
        }
    }
}

impl<C> CodexInstance<C>
where
    C: CodexTransport,
{
    /// Codex answered a steer's `turn/steer` (spec SO2). Queued, the steer waits for its echo or
    /// its turn's end; refused, it gets its `refused` row and is answered; an unclear answer is
    /// logged and the steer waits as a queued one does, since Codex may have queued it.
    async fn on_steer_answer(&mut self, index: usize, answer: SteerAnswer) {
        let refused = {
            let Some(pending) = self.pending_steers.get_mut(index) else {
                return;
            };
            if !pending.token_finished {
                pending.token_finished = true;
                self.worker_queue.mark_finished(pending.token);
            }
            match answer {
                SteerAnswer::Queued => {
                    debug!(
                        thread_id = %pending.thread.thread,
                        harness_thread_id = %pending.thread.harness_thread_id,
                        turn_id = %pending.expected_turn,
                        input_id = %pending.input_id,
                        native_turn_id = %pending.native_turn_id,
                        elapsed_ms = pending.started_at.elapsed().as_millis(),
                        "Codex queued the steering input; waiting for its echo or its turn's end"
                    );
                    None
                }
                SteerAnswer::Unclear(error) => {
                    warn!(
                        action = "steer_turn",
                        method = codex_codes::protocol::methods::TURN_STEER,
                        thread_id = %pending.thread.thread,
                        harness_thread_id = %pending.thread.harness_thread_id,
                        turn_id = %pending.expected_turn,
                        input_id = %pending.input_id,
                        native_turn_id = %pending.native_turn_id,
                        error = %error,
                        elapsed_ms = pending.started_at.elapsed().as_millis(),
                        "Codex's answer to the steering input is unclear; waiting for its echo or its turn's end"
                    );
                    None
                }
                SteerAnswer::Refused(error) => {
                    warn!(
                        action = "steer_turn",
                        method = codex_codes::protocol::methods::TURN_STEER,
                        thread_id = %pending.thread.thread,
                        harness_thread_id = %pending.thread.harness_thread_id,
                        turn_id = %pending.expected_turn,
                        input_id = %pending.input_id,
                        native_turn_id = %pending.native_turn_id,
                        error = %error,
                        elapsed_ms = pending.started_at.elapsed().as_millis(),
                        "Codex refused the steering input"
                    );
                    Some((
                        pending.thread.thread,
                        pending.expected_turn,
                        pending.input_id,
                        pending.text.clone(),
                        error,
                    ))
                }
            }
        };
        if let Some((thread, turn, input_id, text, error)) = refused {
            self.refuse_steer(thread, turn, input_id, &text, &error)
                .await;
            if let Some(index) = self
                .pending_steers
                .iter()
                .position(|pending| pending.input_id == input_id)
            {
                self.settle_steer(index, Err(error));
            }
        }
    }

    /// Emit a refused steer's row (spec SO1). Borrows only the senders: `&self` would hold the
    /// pending steers' request futures, which are not `Sync`, across the await.
    fn refuse_steer(
        &self,
        thread: ThreadId,
        turn: TurnId,
        input_id: InputId,
        text: &str,
        error: &HarnessError,
    ) -> impl std::future::Future<Output = ()> + Send + 'static {
        let senders = self.senders.clone();
        let text = text.to_owned();
        let failure = SteerFailure::new(SteerFailureReason::Refused, Some(error.to_string()));
        async move {
            emit_failed_steer_row(&senders, thread, turn, input_id, &text, failure).await;
        }
    }

    /// The steer's echo was broadcast: it reached the agent.
    fn settle_echoed_steer(&mut self, thread: ThreadId, input_id: InputId) {
        if let Some(index) = self
            .pending_steers
            .iter()
            .position(|pending| pending.thread.thread == thread && pending.input_id == input_id)
        {
            self.settle_steer(index, Ok(()));
        }
    }

    /// The steered turn ended and the steers still waiting were not echoed: emit their rows,
    /// before the turn's completion is broadcast, and answer them.
    async fn fail_steers_of_turn(
        &mut self,
        thread: ThreadId,
        turn: TurnId,
        reason: SteerFailureReason,
        detail: Option<String>,
    ) {
        while let Some((input_id, text)) = self.next_steer_of_turn(thread, turn) {
            let failure = SteerFailure::new(reason, detail.clone());
            emit_failed_steer_row(&self.senders, thread, turn, input_id, &text, failure).await;
            let Some(index) = self
                .pending_steers
                .iter()
                .position(|pending| pending.input_id == input_id)
            else {
                break;
            };
            let message = match reason {
                SteerFailureReason::Interrupted => {
                    format!("turn {turn} was stopped before Codex took the steering input")
                }
                _ => format!("turn {turn} ended before Codex took the steering input"),
            };
            self.settle_steer(index, Err(HarnessError::Protocol(message)));
        }
    }

    /// The next steer still waiting on `turn`, as owned values: no borrow of the pending steers,
    /// whose request futures are not `Sync`, may live across the awaits that follow.
    fn next_steer_of_turn(&self, thread: ThreadId, turn: TurnId) -> Option<(InputId, String)> {
        self.pending_steers
            .iter()
            .find(|pending| pending.thread.thread == thread && pending.expected_turn == turn)
            .map(|pending| (pending.input_id, pending.text.clone()))
    }

    /// Answer a steer whose outcome is known, its row already emitted, and forget it.
    fn settle_steer(&mut self, index: usize, result: Result<(), HarnessError>) {
        let pending = self.pending_steers.swap_remove(index);
        if !pending.token_finished {
            self.worker_queue.mark_finished(pending.token);
        }
        match &result {
            Ok(()) => debug!(
                thread_id = %pending.thread.thread,
                harness_thread_id = %pending.thread.harness_thread_id,
                turn_id = %pending.expected_turn,
                input_id = %pending.input_id,
                native_turn_id = %pending.native_turn_id,
                elapsed_ms = pending.started_at.elapsed().as_millis(),
                action = "steer_settled",
                "Codex took the steering input in"
            ),
            Err(error) => info!(
                thread_id = %pending.thread.thread,
                harness_thread_id = %pending.thread.harness_thread_id,
                turn_id = %pending.expected_turn,
                input_id = %pending.input_id,
                native_turn_id = %pending.native_turn_id,
                error = %error,
                elapsed_ms = pending.started_at.elapsed().as_millis(),
                action = "steer_settled",
                "the steering input did not reach Codex's agent"
            ),
        }
        let _ = pending.response.send(result);
    }

    /// Codex is going away: every steer still waiting gets a `lost` row (it may have reached the
    /// agent) and its answer.
    async fn fail_pending_steers(&mut self, message: &str) {
        for pending in std::mem::take(&mut self.pending_steers) {
            warn!(
                action = "steer_turn",
                thread_id = %pending.thread.thread,
                harness_thread_id = %pending.thread.harness_thread_id,
                turn_id = %pending.expected_turn,
                input_id = %pending.input_id,
                native_turn_id = %pending.native_turn_id,
                error = message,
                elapsed_ms = pending.started_at.elapsed().as_millis(),
                "Codex went away before the steering input settled"
            );
            let failure = SteerFailure::new(SteerFailureReason::Lost, Some(message.to_owned()));
            emit_failed_steer_row(
                &self.senders,
                pending.thread.thread,
                pending.expected_turn,
                pending.input_id,
                &pending.text,
                failure,
            )
            .await;
            if !pending.token_finished {
                self.worker_queue.mark_finished(pending.token);
            }
            let _ = pending
                .response
                .send(Err(HarnessError::Transport(message.to_owned())));
        }
    }

    async fn handle_control_command(
        &mut self,
        control: ControlCommand,
        token: WorkerQueueToken,
    ) -> bool {
        match control {
            ControlCommand::ClaimNativeThread {
                thread,
                harness_thread_id,
                workspace_root,
                response,
            } => {
                let result = self
                    .claim_or_adopt_thread_route(harness_thread_id.clone(), thread)
                    .map(|accepted_thread| {
                        // A claim answers with the identity facts this harness lifetime already
                        // attested through its own events. It must not resume the thread to learn
                        // more: the native model stays unreported until an event names it.
                        let parent_harness_thread_id =
                            self.mapper.native_parent(&harness_thread_id);
                        ThreadHandle {
                            parent_harness_thread_id,
                            ..ThreadHandle::opened(
                                accepted_thread,
                                harness_thread_id,
                                workspace_root,
                            )
                        }
                    });
                let _ = response.send(result);
            }
            ControlCommand::RespondApproval {
                id,
                decision,
                response,
            } => {
                let result =
                    handle_respond_approval(&mut self.client, &mut self.mapper, &id, &decision)
                        .await;
                let _ = response.send(result);
            }
            ControlCommand::RespondServerRequest {
                id,
                response_payload,
                response,
            } => {
                let result = handle_respond_server_request(
                    &mut self.client,
                    &mut self.mapper,
                    &self.senders,
                    &id,
                    response_payload,
                )
                .await;
                let _ = response.send(result);
            }
            ControlCommand::Interrupt { thread, response } => {
                let native_turn_id = self
                    .mapper
                    .active_native_turn_for_thread(thread.thread)
                    .map(str::to_owned);
                let result = timeout_codex_control(
                    "interrupt",
                    Some(&thread),
                    None,
                    native_turn_id.as_deref(),
                    handle_interrupt(&mut self.client, &self.mapper, &thread),
                )
                .await;
                if result.is_ok() {
                    reject_pending_requests_for_interrupted_thread(
                        &mut self.client,
                        &mut self.mapper,
                        &self.senders,
                        thread.thread,
                    )
                    .await;
                }
                let _ = response.send(result);
            }
            ControlCommand::SteerTurn {
                thread,
                expected_turn,
                input_id,
                text,
                response,
            } => {
                let refusal = match self.active_turns.get(&thread.thread) {
                    None => Some(format!(
                        "cannot steer turn {expected_turn}: thread {} has no active turn",
                        thread.thread
                    )),
                    Some(active) if active.acknowledged_turn != expected_turn => Some(format!(
                        "cannot steer stale turn {expected_turn}: active turn for thread {} is {}",
                        thread.thread, active.acknowledged_turn
                    )),
                    Some(_) => None,
                };
                if let Some(refusal) = refusal {
                    let error = HarnessError::Protocol(refusal);
                    self.refuse_steer(thread.thread, expected_turn, input_id, &text, &error)
                        .await;
                    let _ = response.send(Err(error));
                    return true;
                }
                let Some(native_turn_id) = self
                    .mapper
                    .active_native_turn_for_thread(thread.thread)
                    .map(str::to_owned)
                else {
                    let error = HarnessError::Protocol(format!(
                        "cannot steer turn {expected_turn}: Codex has no active native turn for thread {}",
                        thread.thread
                    ));
                    self.refuse_steer(thread.thread, expected_turn, input_id, &text, &error)
                        .await;
                    let _ = response.send(Err(error));
                    return true;
                };
                let request = match start_steer_request(
                    &mut self.client,
                    &thread,
                    &native_turn_id,
                    input_id,
                    &text,
                ) {
                    Ok(request) => request,
                    Err(error) => {
                        warn!(
                            action = "steer_turn",
                            thread_id = %thread.thread,
                            harness_thread_id = %thread.harness_thread_id,
                            turn_id = %expected_turn,
                            %input_id,
                            native_turn_id,
                            error = %error,
                            "could not start Codex turn steering request"
                        );
                        self.refuse_steer(thread.thread, expected_turn, input_id, &text, &error)
                            .await;
                        let _ = response.send(Err(error));
                        return true;
                    }
                };
                self.pending_steers.push(PendingSteer {
                    token,
                    token_finished: false,
                    response,
                    thread,
                    expected_turn,
                    input_id,
                    text,
                    native_turn_id,
                    started_at: Instant::now(),
                    request: Some(request),
                });
                return false;
            }
            ControlCommand::TerminateCommand {
                thread,
                process_id,
                response,
            } => {
                let native_turn_id = self
                    .mapper
                    .native_turn_for_process(thread.thread, &process_id)
                    .or_else(|| self.mapper.active_native_turn_for_thread(thread.thread))
                    .map(str::to_owned);
                let result = timeout_codex_control(
                    "terminate_command",
                    Some(&thread),
                    Some(&process_id),
                    native_turn_id.as_deref(),
                    handle_terminate_command(&mut self.client, &thread, &process_id),
                )
                .await;
                let _ = response.send(result);
            }
            ControlCommand::CompactThread { thread, response } => {
                if self.active_turns.contains_key(&thread.thread) {
                    let _ = response.send(Err(HarnessError::Unsupported(
                        "context compaction is not available during an active turn".into(),
                    )));
                    return true;
                }
                let started = Instant::now();
                info!(
                    thread = %thread.thread,
                    harness_thread_id = %thread.harness_thread_id,
                    "requesting Codex context compaction"
                );
                let result = handle_compact_thread(&mut self.client, &thread).await;
                match &result {
                    Ok(()) => {
                        info!(
                            thread = %thread.thread,
                            harness_thread_id = %thread.harness_thread_id,
                            ack_elapsed_ms = started.elapsed().as_millis(),
                            "Codex accepted context compaction request"
                        );
                    }
                    Err(error) => {
                        warn!(
                            action = "compact_thread",
                            thread_id = %thread.thread,
                            harness_thread_id = %thread.harness_thread_id,
                            error = %error,
                            elapsed_ms = started.elapsed().as_millis(),
                            "Codex context compaction request failed"
                        );
                    }
                }
                let _ = response.send(result);
            }
            ControlCommand::SetThreadName {
                thread,
                name,
                response,
            } => {
                let result = handle_set_thread_name(&mut self.client, &thread, &name).await;
                let _ = response.send(result);
            }
            ControlCommand::SetThreadArchived {
                thread,
                archived,
                response,
            } => {
                let result = if self.active_turns.contains_key(&thread.thread) {
                    Err(HarnessError::Unsupported(
                        "thread archiving is not available during an active turn".into(),
                    ))
                } else {
                    handle_set_thread_archived(&mut self.client, &thread, archived).await
                };
                let _ = response.send(result);
            }
            ControlCommand::DeleteThread { thread, response } => {
                let result = if self.active_turns.contains_key(&thread.thread) {
                    Err(HarnessError::Unsupported(
                        "thread deletion is not available during an active turn".into(),
                    ))
                } else {
                    handle_delete_thread(&mut self.client, &thread).await
                };
                if result.is_ok() {
                    if let Some(log) = lock_senders(&self.senders).remove(&thread.thread) {
                        log.close();
                    }
                    self.pending_context_restores
                        .remove(thread.harness_thread_id.as_str());
                }
                let _ = response.send(result);
            }
            ControlCommand::ListMcpServers { response } => {
                let result = timeout_codex_control(
                    "list_mcp_servers",
                    None,
                    None,
                    None,
                    handle_list_mcp_servers(&mut self.client),
                )
                .await;
                let _ = response.send(result);
            }
            ControlCommand::ReloadMcpServers { response } => {
                let result = timeout_codex_control(
                    "reload_mcp_servers",
                    None,
                    None,
                    None,
                    handle_reload_mcp_servers(&mut self.client),
                )
                .await;
                let _ = response.send(result);
            }
            ControlCommand::StartMcpOauthLogin { name, response } => {
                let result = timeout_codex_control(
                    "start_mcp_oauth_login",
                    None,
                    Some(&name),
                    None,
                    handle_start_mcp_oauth_login(&mut self.client, &name),
                )
                .await;
                let _ = response.send(result);
            }
            ControlCommand::ListProviders { cwd, response } => {
                let result = timeout_codex_control(
                    "list_providers",
                    None,
                    None,
                    None,
                    handle_list_providers(&mut self.client, cwd),
                )
                .await;
                let _ = response.send(result);
            }
            ControlCommand::ListModels { cwd, response } => {
                let result = timeout_codex_control(
                    "list_models",
                    None,
                    None,
                    None,
                    handle_list_models(&mut self.client, cwd),
                )
                .await;
                let _ = response.send(result);
            }
        }
        true
    }
}
