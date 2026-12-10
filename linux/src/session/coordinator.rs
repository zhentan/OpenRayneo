// Copyright 2026 OpenRayneo Contributors
// SPDX-License-Identifier: Apache-2.0

//! Session coordinator: owns business sequencing (`0x4000..`), contention matrix,
//! generation-fenced inbound dispatch with owner-tagged [`DeferredAction`]s,
//! bounded `wire_op_lock` sends, and deadline-bounded shutdown.

use super::captions::apply_captions_inbound_locked;
use super::glasses::apply_launcher_inbound_locked;
use super::mic_demand::{
    DeferredAction, PeerCaptionsState, PeerState, StopReason, AUDIO_RECOVERY_RETRY_DELAY,
    DEMAND_RETRY_COOLDOWN, PEER_RECONCILE_GRACE, SHUTDOWN_BUDGET, STOP_ADMISSION_TIMEOUT,
    WIRE_WRITE_TIMEOUT,
};
use super::native::apply_native_inbound_locked;
use super::{
    apply_prompt_inbound_locked, capture_vm_stop_base, freeze_vm_terminal_status, Inner,
    SessionState, CROWN_DISMISS_GRACE,
};
use crate::protocol::messages::{
    build_native_assistant_control_frame, build_notification_frame, build_prompt_exit_frame,
    parse_crown_telemetry, CrownTelemetry,
};
use crate::protocol::{PROTO_CAPTIONS, PROTO_LAUNCHER, PROTO_NATIVE_ASSISTANT, PROTO_PROMPT};
use crate::types::{
    now_unix_ms, AudioEngine, AudioMode, BridgeError, ConsumerSnapshot, GlassesTransport,
    InboundEvent, MicModeConfig, PreWriteCheck, RemoteMessage, TransportDiagnostics,
    VirtualAudioDeviceInfo,
};
use serde_json::{json, Map, Value};
use std::sync::atomic::{AtomicU16, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;
use tokio::sync::broadcast::error::RecvError;
use tokio::sync::Notify;
use tokio::task::JoinHandle;

pub use super::SessionState as CoordSessionState;

/// First business sequence number (transport owns `0x0000..`).
pub const SEQUENCE_START: u16 = 0x4000;
/// Last business sequence before wrapping (transport uses `0x78xx` for cmd 31).
pub const SEQUENCE_END: u16 = 0x77FF;
/// `0x0d type=9` assistant state envelope (`{rc:1}` = listening).
pub const NATIVE_TYPE_STATE: u64 = 9;
const DEFAULT_APP_ID: &str = "com.openrayneo.bridge";
const DEFAULT_APP_NAME: &str = "OpenRayneo Bridge";

/// Owns business sequencing, contention, and inbound `0x17`/`0x13`/`0x0d`/`0x0f` routing.
pub struct SessionCoordinator {
    pub(super) transport: Arc<dyn GlassesTransport>,
    pub(super) audio: Arc<dyn AudioEngine>,
    pub(super) prompt_accept_timeout: Duration,
    pub(super) caption_accept_timeout: Duration,
    pub(super) duration_unit: Duration,
    pub(super) prompt_duration_unit: Duration,
    pub(super) crown_grace: Duration,
    pub(super) caption_settle: Duration,
    pub(super) launcher_read_timeout: Duration,
    pub(super) launcher_cmd_timeout: Duration,
    pub(super) launcher_stale_grace: Duration,
    pub(super) peer_reconcile_grace: Duration,
    pub(super) demand_retry_cooldown: Duration,
    pub(super) wire_write_timeout: Duration,
    pub(super) stop_admission_timeout: Duration,
    pub(super) audio_recovery_retry_delay: Duration,
    pub(super) client_id: String,
    sequence: Arc<AtomicU16>,
    pub(super) inner: Arc<Mutex<Inner>>,
    pub(super) demand_notify: Arc<Notify>,
    pub(super) wire_op_lock: tokio::sync::Mutex<()>,
    pub(super) launcher_op_lock: tokio::sync::Mutex<()>,
}

impl SessionCoordinator {
    pub fn new(
        transport: Arc<dyn GlassesTransport>,
        audio: Arc<dyn AudioEngine>,
        prompt_accept_timeout: Duration,
    ) -> Self {
        let diag = transport.diagnostics();
        let initial = Inner {
            coord_ready: diag.data_channel_ready,
            coord_generation: diag.connection_generation,
            peer_state: if diag.data_channel_ready {
                PeerState::Reconciled
            } else {
                PeerState::Disconnected
            },
            ..Inner::default()
        };
        audio.set_source_mode(initial.mic_config.source_mode);
        Self {
            transport,
            audio,
            prompt_accept_timeout,
            caption_accept_timeout: Duration::from_secs(8),
            duration_unit: Duration::from_secs(1),
            prompt_duration_unit: Duration::from_secs(1),
            crown_grace: CROWN_DISMISS_GRACE,
            caption_settle: Duration::from_millis(500),
            launcher_read_timeout: Duration::from_secs(5),
            launcher_cmd_timeout: Duration::from_secs(3),
            launcher_stale_grace: Duration::from_secs(3),
            peer_reconcile_grace: PEER_RECONCILE_GRACE,
            demand_retry_cooldown: DEMAND_RETRY_COOLDOWN,
            wire_write_timeout: WIRE_WRITE_TIMEOUT,
            stop_admission_timeout: STOP_ADMISSION_TIMEOUT,
            audio_recovery_retry_delay: AUDIO_RECOVERY_RETRY_DELAY,
            client_id: uuid::Uuid::new_v4().simple().to_string(),
            sequence: Arc::new(AtomicU16::new(SEQUENCE_START)),
            inner: Arc::new(Mutex::new(initial)),
            demand_notify: Arc::new(Notify::new()),
            wire_op_lock: tokio::sync::Mutex::new(()),
            launcher_op_lock: tokio::sync::Mutex::new(()),
        }
    }

    pub fn with_default_timeout(
        transport: Arc<dyn GlassesTransport>,
        audio: Arc<dyn AudioEngine>,
    ) -> Self {
        Self::new(transport, audio, Duration::from_secs(5))
    }

    /// Configures initial virtual-mic demand and source routing settings (CLI / env).
    pub fn with_mic_config(self, config: MicModeConfig) -> Self {
        self.audio.set_source_mode(config.source_mode);
        self.lock().mic_config = config;
        self
    }

    #[cfg(test)]
    pub(crate) fn with_duration_unit(mut self, unit: Duration) -> Self { self.duration_unit = unit; self }
    #[cfg(test)]
    pub(crate) fn with_caption_accept_timeout(mut self, t: Duration) -> Self { self.caption_accept_timeout = t; self }
    #[cfg(test)]
    pub(crate) fn with_caption_settle(mut self, s: Duration) -> Self { self.caption_settle = s; self }
    #[cfg(test)]
    pub(crate) fn with_launcher_timeouts(mut self, read: Duration, cmd: Duration) -> Self {
        self.launcher_read_timeout = read; self.launcher_cmd_timeout = cmd; self.launcher_stale_grace = cmd; self
    }
    #[cfg(test)]
    pub(crate) fn with_launcher_stale_grace(mut self, g: Duration) -> Self { self.launcher_stale_grace = g; self }
    #[cfg(test)]
    pub(crate) fn with_crown_grace(mut self, g: Duration) -> Self { self.crown_grace = g; self }
    #[cfg(test)]
    pub(crate) fn with_prompt_duration_scale(mut self, u: Duration) -> Self { self.prompt_duration_unit = u; self }
    #[cfg(test)]
    pub(crate) fn with_peer_reconcile_grace(mut self, g: Duration) -> Self { self.peer_reconcile_grace = g; self }
    #[cfg(test)]
    pub(crate) fn with_demand_cooldown(mut self, c: Duration) -> Self { self.demand_retry_cooldown = c; self }
    #[cfg(test)]
    pub(crate) fn with_wire_write_timeout(mut self, t: Duration) -> Self { self.wire_write_timeout = t; self }
    #[cfg(test)]
    pub(crate) fn with_stop_admission_timeout(mut self, t: Duration) -> Self { self.stop_admission_timeout = t; self }
    #[cfg(test)]
    pub(crate) fn with_audio_recovery_retry(mut self, d: Duration) -> Self { self.audio_recovery_retry_delay = d; self }
    #[cfg(test)]
    pub(crate) async fn hold_wire_ops(&self) -> tokio::sync::MutexGuard<'_, ()> { self.wire_op_lock.lock().await }

    /// Subscribes atomically via `subscribe_inbound_synced` and drives [`Self::handle_inbound`].
    pub fn spawn_inbound_loop(self: &Arc<Self>) -> JoinHandle<()> {
        let (diag, handshake, mut rx) = self.transport.subscribe_inbound_synced();
        self.sync_transport_snapshot(diag, handshake);
        let me = Arc::clone(self);
        tokio::spawn(async move {
            loop {
                match rx.recv().await {
                    Ok(event) => me.handle_inbound(event),
                    Err(RecvError::Lagged(n)) => {
                        tracing::warn!("inbound loop lagged {n} events; retiring active link");
                        let transport_gen = me.transport.retire_active_for_lag().await;
                        let coord_gen = me.lock().coord_generation;
                        me.connection_lost(coord_gen, "inbound broadcast lagged");
                        if let Some(t_gen) = transport_gen.filter(|&g| g != coord_gen) {
                            me.connection_lost(t_gen, "inbound broadcast lagged");
                        }
                        let (diag, handshake, new_rx) = me.transport.subscribe_inbound_synced();
                        me.sync_transport_snapshot(diag, handshake);
                        rx = new_rx;
                    }
                    Err(RecvError::Closed) => break,
                }
            }
        })
    }

    fn sync_transport_snapshot(&self, diag: TransportDiagnostics, handshake: Vec<RemoteMessage>) {
        if !diag.data_channel_ready {
            let mut inner = self.lock();
            if inner.coord_ready {
                inner.coord_ready = false;
                inner.peer_state = PeerState::Disconnected;
            }
            return;
        }
        let needs_sync = {
            let mut inner = self.lock();
            if inner.shutting_down {
                false
            } else {
                if diag.connection_generation == inner.coord_generation && !handshake.is_empty() {
                    inner.coord_ready = false;
                }
                diag.connection_generation > inner.coord_generation || !inner.coord_ready
            }
        };
        if needs_sync {
            self.handle_inbound(InboundEvent::LinkReady { generation: diag.connection_generation, handshake });
        }
    }

    pub(super) fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub(super) fn next_sequence(&self) -> u16 {
        alloc_sequence(&self.sequence)
    }

    pub(super) fn require_connected(&self) -> Result<(), BridgeError> {
        {
            let inner = self.lock();
            if inner.shutting_down {
                return Err(BridgeError::service_unavailable("daemon is shutting down"));
            }
            if inner.handoff_depth > 0 {
                return Err(BridgeError::service_unavailable("Disconnected for handoff"));
            }
        }
        if self.transport.diagnostics().data_channel_ready {
            Ok(())
        } else {
            Err(BridgeError::service_unavailable("glasses data channel is not ready"))
        }
    }

    async fn run_bounded_write<F: std::future::Future<Output = Result<(), BridgeError>>>(
        &self, expected_gen: u64, deadline: Option<tokio::time::Instant>, fut: F,
    ) -> Result<(), BridgeError> {
        let budget = match deadline {
            Some(dl) => { let r = dl.saturating_duration_since(tokio::time::Instant::now()); (!r.is_zero()).then(|| r.min(self.wire_write_timeout)) }
            None => Some(self.wire_write_timeout),
        };
        if let Some(res) = match budget { Some(b) => tokio::time::timeout(b, fut).await.ok(), None => None } {
            return res;
        }
        if let Some(dl) = deadline {
            if !self.transport.detach_generation_now(expected_gen) {
                let t = Arc::clone(&self.transport);
                let _ = tokio::time::timeout_at(dl, tokio::spawn(async move { t.interrupt_data_channel_if_generation(expected_gen).await })).await;
            }
        } else {
            self.transport.interrupt_data_channel_if_generation(expected_gen).await;
        }
        Err(BridgeError::gateway_timeout("timed out writing frame to glasses"))
    }

    /// Bounded send for `wire_op_lock` holders: interrupts active generation on timeout.
    pub(super) async fn send_bounded(&self, frame: Vec<u8>) -> Result<(), BridgeError> {
        self.send_bounded_until(frame, None).await
    }

    pub(super) async fn send_bounded_until(&self, frame: Vec<u8>, deadline: Option<tokio::time::Instant>) -> Result<(), BridgeError> {
        let conn_gen = self.transport.diagnostics().connection_generation;
        self.run_bounded_write(conn_gen, deadline, self.transport.send_frame(frame)).await
    }

    /// Bounded generation-pinned send executing `pre_write_check` inside the link write lock.
    pub(super) async fn send_bounded_checked(&self, expected_gen: u64, frame: Vec<u8>, pre_write_check: PreWriteCheck) -> Result<(), BridgeError> {
        self.send_bounded_checked_until(expected_gen, frame, pre_write_check, None).await
    }

    pub(super) async fn send_bounded_checked_until(
        &self, expected_gen: u64, frame: Vec<u8>, pre_write_check: PreWriteCheck, deadline: Option<tokio::time::Instant>,
    ) -> Result<(), BridgeError> {
        self.run_bounded_write(expected_gen, deadline, self.transport.send_frame_checked(expected_gen, frame, pre_write_check)).await
    }

    pub(super) async fn send_native(&self, msg_type: u64, rc: i64) -> Result<(), BridgeError> {
        let frame = build_native_assistant_control_frame(self.next_sequence(), msg_type, &json!({ "rc": rc }))?;
        self.send_bounded(frame).await
    }

    pub(super) async fn send_prompt_exit_until(&self, sid: &str, deadline: Option<tokio::time::Instant>) -> Result<(), BridgeError> {
        let frame = build_prompt_exit_frame(self.next_sequence(), sid)?;
        self.send_bounded_until(frame, deadline).await
    }

    pub(crate) async fn send_prompt_exit_for_gen_until(&self, expected_gen: u64, sid: &str, deadline: Option<tokio::time::Instant>) -> Result<(), BridgeError> {
        let frame = build_prompt_exit_frame(self.next_sequence(), sid)?;
        self.send_bounded_checked_until(expected_gen, frame, Box::new(|| Ok(())), deadline).await
    }

    /// Starts the decoder owned by the session holding `state`; returns its owner epoch.
    pub(super) fn start_audio(&self, inner: &mut Inner, mode: AudioMode) -> Result<u64, BridgeError> {
        let next_owner = inner.audio_owner + 1;
        self.audio.start_stream_owned(mode, next_owner)?;
        inner.audio_owner = next_owner;
        inner.session_audio = Some(next_owner);
        Ok(next_owner)
    }

    /// Stops the decoder only while `owner` still owns it (stale holders are no-ops).
    pub(super) fn release_audio(&self, inner: &mut Inner, owner: u64) {
        if inner.session_audio == Some(owner) {
            inner.session_audio = None;
        }
        if inner.audio_owner == owner {
            self.audio.stop_stream_owned(owner);
            inner.audio_owner += 1;
        }
    }

    /// Unconditional stop (link loss / shutdown); invalidates every holder.
    fn force_stop_audio(&self, inner: &mut Inner) {
        inner.session_audio = None;
        self.audio.stop_stream();
        inner.audio_owner += 1;
    }

    pub fn state(&self) -> SessionState { self.lock().state.clone() }
    pub fn diagnostics(&self) -> TransportDiagnostics { self.transport.diagnostics() }
    pub async fn connect(&self) -> Result<TransportDiagnostics, BridgeError> { self.transport.connect().await }
    pub async fn prepare_pairing(&self) -> Result<TransportDiagnostics, BridgeError> { self.transport.prepare_pairing().await }
    pub fn audio_devices(&self) -> Vec<VirtualAudioDeviceInfo> { self.audio.devices() }

    pub async fn recover_data_channel(&self) -> TransportDiagnostics {
        self.transport.interrupt_data_channel().await;
        self.transport.diagnostics()
    }

    pub async fn suspend_recovery(&self) -> TransportDiagnostics {
        self.transport.suspend_recovery().await;
        self.transport.diagnostics()
    }

    /// Gracefully stops any active session, suspends background recovery, and drops
    /// the active BLE link so another host (e.g. macOS) can connect immediately.
    ///
    /// Preserves `demandMode` and `DemandAuto` suppression state across reconnects.
    pub async fn handoff(&self) -> TransportDiagnostics {
        struct HandoffGuard<'a>(&'a SessionCoordinator);
        impl Drop for HandoffGuard<'_> {
            fn drop(&mut self) {
                let done = {
                    let mut inner = self.0.lock();
                    inner.handoff_depth = inner.handoff_depth.saturating_sub(1);
                    inner.handoff_depth == 0
                };
                if done {
                    self.0.demand_notify.notify_one();
                }
            }
        }
        {
            let mut inner = self.lock();
            inner.handoff_depth = inner.handoff_depth.saturating_add(1);
            if inner.replacement_token.is_some() {
                inner.replacement_cancelled = true;
            }
        }
        let _guard = HandoffGuard(self);
        self.transport.suspend_recovery().await;
        let _ = tokio::time::timeout(self.stop_admission_timeout, async {
            self.stop_virtual_mic_with_reason(StopReason::Shutdown).await;
            let _ = self.stop_prompt_alert().await;
            self.stop_captions_any().await;
            let _ = self.stop_native(None).await;
        })
        .await;
        self.transport.handoff_disconnect().await;
        let diag = self.transport.diagnostics();
        if !diag.data_channel_ready {
            let sync_gen = {
                let inner = self.lock();
                (inner.coord_generation <= diag.connection_generation
                    && (inner.coord_ready || inner.state != SessionState::Idle || inner.native.active))
                    .then_some(inner.coord_generation)
            };
            if let Some(gen) = sync_gen {
                self.connection_lost(gen, "Disconnected for handoff");
            }
        }
        diag
    }

    /// `0x15` HUD notification; allowed in every connected state (non-exclusive).
    pub async fn post_notification(
        &self,
        title: &str,
        body: &str,
        source: &Map<String, Value>,
    ) -> Result<(), BridgeError> {
        self.require_connected()?;
        let now = now_unix_ms().to_string();
        let text = |key: &str, default: &str| {
            source.get(key).and_then(Value::as_str).unwrap_or(default).to_string()
        };
        let payload = json!({
            "notificationUID": text("notificationUID", &now),
            "appId": text("appId", DEFAULT_APP_ID),
            "appName": text("appName", DEFAULT_APP_NAME),
            "title": title,
            "subtitle": source.get("subtitle").and_then(Value::as_str),
            "content": body,
            "timestamp": text("timestamp", &now),
            "category": source.get("category").and_then(Value::as_i64).unwrap_or(0),
            "reply": false,
            "type": 1,
        });
        let frame = build_notification_frame(self.next_sequence(), &payload)?;
        self.send_bounded(frame).await
    }

    /// Zero-arg graceful shutdown wrapper delegating to `shutdown_with_deadline(now + 6 s)`.
    pub async fn shutdown(&self) {
        self.shutdown_with_deadline(tokio::time::Instant::now() + SHUTDOWN_BUDGET).await;
    }

    /// Deadline-bounded daemon shutdown: cancels waiters, tears down active sessions,
    /// cancels kicks/PipeWire waits, and stops audio within `deadline`.
    pub async fn shutdown_with_deadline(&self, deadline: tokio::time::Instant) {
        {
            let mut inner = self.lock();
            inner.shutting_down = true;
            if inner.replacement_token.is_some() {
                inner.replacement_cancelled = true;
            }
            inner.cancel_launcher_waiters(&BridgeError::service_unavailable("daemon is shutting down"));
        }
        self.demand_notify.notify_waiters();
        self.transport.begin_shutdown_admission();
        self.audio.begin_shutdown();
        let teardown = async {
            self.stop_virtual_mic_with_reason(StopReason::Shutdown).await;
            let _ = self.stop_prompt_alert().await;
            self.stop_captions_any().await;
            let _ = self.stop_native(None).await;
        };
        if tokio::time::timeout_at(deadline, teardown).await.is_err() {
            tracing::warn!("shutdown teardown hit deadline; detaching BLE link");
        }
        self.transport.finish_shutdown(deadline).await;
        let mut inner = self.lock();
        inner.cancel_launcher_waiters(&BridgeError::service_unavailable("daemon is shutting down"));
        let freeze_vm = inner.vm_holds_mic();
        self.force_stop_audio(&mut inner);
        if freeze_vm {
            freeze_vm_terminal_status(&mut inner, self.audio.status(), &self.audio.devices());
        }
    }

    /// Applies one generation-tagged transport event without re-locking `inner`.
    pub fn handle_inbound(&self, event: InboundEvent) {
        match event {
            InboundEvent::LinkReady { generation, handshake } => {
                let snap = self.audio.consumer_snapshot();
                let mut deferred = Vec::new();
                {
                    let mut inner = self.lock();
                    if inner.shutting_down
                        || generation < inner.coord_generation
                        || (generation == inner.coord_generation && inner.coord_ready)
                    {
                        return;
                    }
                    inner.coord_generation = generation;
                    inner.coord_ready = true;
                    inner.had_prior_0x17_on_generation = false;
                    inner.last_foreign_exit_sent = None;
                    inner.peer_captions = PeerCaptionsState::Inactive;
                    inner.peer_state = PeerState::Unknown { generation, grace_elapsed: false };
                    for msg in &handshake {
                        apply_inbound_locked(
                            &mut inner, generation, msg, self.crown_grace, snap,
                            self.audio.as_ref(), &mut deferred,
                        );
                    }
                    if matches!(inner.peer_state, PeerState::Unknown { generation: g, .. } if g == generation) {
                        deferred.push(DeferredAction::SpawnPeerReconcileGrace { generation });
                    }
                }
                self.execute_deferred(deferred);
                self.demand_notify.notify_one();
            }
            InboundEvent::ConnectionLost { generation, reason } => {
                self.connection_lost(generation, &reason);
            }
            InboundEvent::RemoteMessage { generation, message } => {
                if message.is_ack {
                    return;
                }
                let snap = self.audio.consumer_snapshot();
                let mut deferred = Vec::new();
                {
                    let mut inner = self.lock();
                    if !inner.coord_ready || generation != inner.coord_generation {
                        return;
                    }
                    apply_inbound_locked(
                        &mut inner, generation, &message, self.crown_grace, snap,
                        self.audio.as_ref(), &mut deferred,
                    );
                }
                self.execute_deferred(deferred);
            }
        }
    }

    fn execute_deferred(&self, deferred: Vec<DeferredAction>) {
        for action in deferred {
            match action {
                DeferredAction::ReleaseAudio { expected_owner } => {
                    self.audio.stop_stream_owned(expected_owner);
                }
                DeferredAction::PushVmAudio { expected_owner, data } => {
                    if let Err(err) = self.audio.push_opus_packet_owned(&data, expected_owner) {
                        tracing::debug!("virtual mic packet rejected: {err}");
                    }
                }
                DeferredAction::PushNativeAudio { expected_owner, capture_gen, data } => {
                    let pushed = self.audio.push_opus_packet_owned(&data, expected_owner);
                    let decoded = self.audio.status().decoded_seconds;
                    let mut inner = self.lock();
                    if matches!(inner.state, SessionState::NativeCapturing(_))
                        && inner.native.capture_gen == capture_gen
                        && inner.session_audio == Some(expected_owner)
                    {
                        inner.native.decoded_seconds = decoded;
                        if let Err(err) = pushed {
                            inner.native.error = Some(err.message);
                        }
                    }
                }
                DeferredAction::SendPromptExit { expected_gen, sid } => {
                    if let Ok(handle) = tokio::runtime::Handle::try_current() {
                        let (transport, seq, timeout) =
                            (Arc::clone(&self.transport), Arc::clone(&self.sequence), self.wire_write_timeout);
                        handle.spawn(async move {
                            if let Ok(frame) = build_prompt_exit_frame(alloc_sequence(&seq), &sid) {
                                let _ = tokio::time::timeout(
                                    timeout,
                                    transport.send_frame_checked(expected_gen, frame, Box::new(|| Ok(()))),
                                )
                                .await;
                            }
                        });
                    }
                }
                DeferredAction::SpawnPeerReconcileGrace { generation } => {
                    if let Ok(handle) = tokio::runtime::Handle::try_current() {
                        let (inner_arc, notify, delay) =
                            (Arc::clone(&self.inner), Arc::clone(&self.demand_notify), self.peer_reconcile_grace);
                        handle.spawn(async move {
                            tokio::time::sleep(delay).await;
                            let settled = {
                                let mut inner = inner_arc.lock().unwrap_or_else(|e| e.into_inner());
                                if inner.coord_generation == generation
                                    && matches!(inner.peer_state, PeerState::Unknown { generation: g, .. } if g == generation)
                                {
                                    inner.peer_state = PeerState::Unknown { generation, grace_elapsed: true };
                                    inner.try_settle_peer_reconciled()
                                } else {
                                    false
                                }
                            };
                            if settled {
                                notify.notify_one();
                            }
                        });
                    }
                }
                DeferredAction::TriggerCaptionsCrownDismiss => {
                    let _ = self.trigger_captions_crown_dismiss();
                }
                DeferredAction::WakeDemand => self.demand_notify.notify_one(),
            }
        }
    }

    fn connection_lost(&self, generation: u64, reason: &str) {
        {
            let mut inner = self.lock();
            if generation != inner.coord_generation {
                return;
            }
            let freeze_vm = inner.vm_holds_mic();
            let stop_in_flight = inner.state == SessionState::Stopping && inner.vm.sid.is_some();
            self.force_stop_audio(&mut inner);
            if freeze_vm {
                if stop_in_flight {
                    capture_vm_stop_base(&mut inner, self.audio.status(), &self.audio.devices());
                } else {
                    freeze_vm_terminal_status(&mut inner, self.audio.status(), &self.audio.devices());
                }
            }
            inner.reset_on_connection_lost(reason);
        }
        self.demand_notify.notify_one();
    }
}

fn alloc_sequence(seq: &AtomicU16) -> u16 {
    let mut current = seq.load(Ordering::SeqCst);
    loop {
        let next = if current >= SEQUENCE_END { SEQUENCE_START } else { current + 1 };
        match seq.compare_exchange_weak(current, next, Ordering::SeqCst, Ordering::SeqCst) {
            Ok(_) => return current,
            Err(actual) => current = actual,
        }
    }
}

fn apply_inbound_locked(
    inner: &mut Inner,
    generation: u64,
    msg: &RemoteMessage,
    crown_grace: Duration,
    snap: ConsumerSnapshot,
    audio: &dyn AudioEngine,
    deferred: &mut Vec<DeferredAction>,
) {
    if msg.is_ack {
        return;
    }
    match msg.protocol_id {
        PROTO_PROMPT => apply_prompt_inbound_locked(inner, generation, msg, snap, audio, deferred),
        PROTO_CAPTIONS => apply_captions_inbound_locked(inner, msg, deferred),
        PROTO_NATIVE_ASSISTANT => apply_native_inbound_locked(inner, msg, deferred),
        PROTO_LAUNCHER => {
            apply_launcher_inbound_locked(inner, msg);
            let Some(telemetry) = parse_crown_telemetry(msg) else { return };
            if telemetry == CrownTelemetry::Click {
                let ms = if msg.received_at_ms == 0 { now_unix_ms() } else { msg.received_at_ms };
                inner.native.crown_click_sequence += 1;
                inner.native.crown_click_received_at = Some(ms as f64 / 1000.0);
            }
            if matches!(inner.state, SessionState::PromptAlert(_)) && inner.alert.accepted {
                if inner.alert.opened_at.is_some_and(|t| t.elapsed() >= crown_grace) {
                    if let Some(tx) = inner.alert.dismiss_tx.take() {
                        let _ = tx.send(());
                    }
                }
                return;
            }
            deferred.push(DeferredAction::TriggerCaptionsCrownDismiss);
        }
        _ => {}
    }
}
