// Copyright 2026 OpenRayneo Contributors
// SPDX-License-Identifier: Apache-2.0

//! On-demand virtual-microphone controller, peer `0x17` reconciliation,
//! split eligibility predicates, and mode configuration API on [`SessionCoordinator`].

use super::coordinator::SessionCoordinator;
use super::{json_str, Inner, SessionState};
use crate::types::{BridgeError, ConsumerSnapshot, DemandMode, RemoteMessage, SourceMode};
use serde_json::Value;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// `0x17 type=11` glasses status/recovery report (`{"state": "idle"|"paused"|"active", "sid"?: ...}`).
pub const PROMPT_TYPE_STATUS: u64 = 11;
/// Quiet-link bootstrap grace before settling `PeerState::Unknown -> Reconciled`.
pub const PEER_RECONCILE_GRACE: Duration = Duration::from_millis(300);
/// Cooldown after a failed on-demand start before retrying.
pub const DEMAND_RETRY_COOLDOWN: Duration = Duration::from_secs(2);
/// Per-operation write deadline inside `wire_op_lock` holders.
pub const WIRE_WRITE_TIMEOUT: Duration = Duration::from_secs(4);
/// Monotonic admission deadline while waiting for `wire_op_lock` on HTTP stop endpoints.
pub const STOP_ADMISSION_TIMEOUT: Duration = Duration::from_secs(12);
/// Retry interval for background PipeWire node recovery while backend is down.
pub const AUDIO_RECOVERY_RETRY_DELAY: Duration = Duration::from_secs(2);
/// Total graceful shutdown deadline budget (`<= 6 s`).
pub const SHUTDOWN_BUDGET: Duration = Duration::from_secs(6);

/// Peer `0x17` reconciliation state on the active BLE generation.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(crate) enum PeerState {
    #[default]
    Disconnected,
    Unknown { generation: u64, grace_elapsed: bool },
    BusyPrompt(Option<String>),
    Reconciled,
}

/// Complete peer `0x13` captions observation state on the active BLE generation.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(crate) enum PeerCaptionsState {
    #[default]
    Inactive,
    KnownSid(String),
    UnknownSidActive,
}

/// Origin of a `0x17` virtual-mic start attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum StartOrigin {
    Manual,
    ManualReplacement { token: u64 },
    DemandAuto { expected_gen: u64, expected_config_rev: u64, expected_epoch: u64, expected_zero_crossings: u64 },
    DemandOn { expected_gen: u64, expected_config_rev: u64 },
}

impl StartOrigin {
    pub(super) fn is_demand(&self) -> bool {
        matches!(self, Self::DemandAuto { .. } | Self::DemandOn { .. })
    }

    pub(super) fn demand_config_rev(&self) -> Option<u64> {
        match self {
            Self::DemandAuto { expected_config_rev, .. } | Self::DemandOn { expected_config_rev, .. } => {
                Some(*expected_config_rev)
            }
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct GraceCheck {
    pub(super) owner_id: Option<u64>, pub(super) grace_gen: u64, pub(super) config_rev: u64,
    pub(super) epoch: u64, pub(super) zero_crossings: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum StopReason {
    ExplicitHttp, DurationExpiry, DemandGrace(GraceCheck), DemandOff, Replacement, Shutdown,
}

/// Authoritative settlement outcome for a single `VirtualMic` reservation.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(crate) enum VmOutcome {
    #[default]
    Pending,
    Accepted,
    Failed(BridgeError),
}

/// Owner/generation-tagged side effects emitted by `apply_inbound_locked` and
/// executed strictly AFTER releasing `Inner`'s mutex.
pub(crate) enum DeferredAction {
    ReleaseAudio { expected_owner: u64 },
    PushVmAudio { expected_owner: u64, data: Vec<u8> },
    PushNativeAudio { expected_owner: u64, capture_gen: u64, data: Vec<u8> },
    SendPromptExit { expected_gen: u64, sid: String },
    SpawnPeerReconcileGrace { generation: u64 },
    TriggerCaptionsCrownDismiss,
    WakeDemand,
}

/// Validated partial update for `POST /v1/virtual-mic/mode`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MicModePatch {
    pub demand_mode: Option<DemandMode>,
    pub source_mode: Option<SourceMode>,
    pub start_debounce_ms: Option<u64>,
    pub stop_grace_ms: Option<u64>,
    pub preempt_captions: Option<bool>,
}

pub(super) fn json_i64(msg: &RemoteMessage, key: &str) -> Option<i64> {
    msg.json.as_ref().and_then(|j| j.get(key)).and_then(Value::as_i64)
}

/// Allowlisted `0x17 type=3` close reasons (`1..=7 | 10 | 11 | 14` or absent).
pub(super) fn is_0x17_close_reason(reason: Option<i64>) -> bool {
    matches!(reason, None | Some(1..=7 | 10 | 11 | 14))
}

/// Terminal `0x13 type=3` close reasons (`1..=7 | 10 | 11 | 14` or absent).
pub(super) fn is_0x13_terminal_close_reason(reason: Option<i64>) -> bool {
    matches!(reason, None | Some(1..=7 | 10 | 11 | 14))
}

/// Positive active/paused/weak-network `0x13 type=3` status reasons (`8 | 9 | 17`).
pub(super) fn is_0x13_active_status_reason(reason: Option<i64>) -> bool {
    matches!(reason, Some(8 | 9 | 17))
}

impl Inner {
    pub(super) fn refresh_suppression(&mut self, snap: &ConsumerSnapshot) {
        if let Some((se, sz)) = self.suppressed_at {
            if snap.count == 0 || snap.epoch != se || snap.zero_crossings > sz {
                self.suppressed_at = None;
            }
        }
    }

    pub(super) fn is_suppressed(&self, snap: &ConsumerSnapshot) -> bool {
        self.suppressed_at
            .is_some_and(|(se, sz)| snap.count > 0 && snap.epoch == se && snap.zero_crossings <= sz)
    }

    pub(super) fn apply_user_dismissal_downgrade(&mut self, snap: ConsumerSnapshot) {
        if self.mic_config.demand_mode == DemandMode::On {
            self.mic_config.demand_mode = DemandMode::Auto;
            self.config_rev = self.config_rev.wrapping_add(1);
        }
        self.debounce_gen = self.debounce_gen.wrapping_add(1);
        self.grace_gen = self.grace_gen.wrapping_add(1);
        self.suppressed_at = (snap.count > 0).then_some((snap.epoch, snap.zero_crossings));
    }

    pub(super) fn try_settle_peer_reconciled(&mut self) -> bool {
        let PeerState::Unknown { generation, grace_elapsed: true } = self.peer_state else {
            return false;
        };
        if !self.coord_ready || self.coord_generation != generation { return false; }
        if !self.mic_config.preempt_captions && self.peer_captions != PeerCaptionsState::Inactive {
            return false;
        }
        self.peer_state = PeerState::Reconciled;
        true
    }

    /// Origin-level demand eligibility (shared by claim, pre-preempt, pre-audio, chunk-0).
    pub(super) fn is_demand_origin_eligible(
        &self, origin: &StartOrigin, snap: &ConsumerSnapshot, now: Instant,
    ) -> bool {
        if self.shutting_down
            || self.handoff_depth > 0
            || !self.coord_ready
            || self.peer_state != PeerState::Reconciled
            || !(self.mic_config.preempt_captions || self.peer_captions == PeerCaptionsState::Inactive)
            || self.cooldown_until.is_some_and(|t| now < t)
            || self.replacement_token.is_some()
        {
            return false;
        }
        match origin {
            StartOrigin::DemandAuto {
                expected_gen, expected_config_rev, expected_epoch, expected_zero_crossings,
            } => {
                self.mic_config.demand_mode == DemandMode::Auto
                    && self.coord_generation == *expected_gen
                    && self.config_rev == *expected_config_rev
                    && snap.count > 0
                    && snap.epoch == *expected_epoch
                    && snap.zero_crossings == *expected_zero_crossings
                    && !self.is_suppressed(snap)
            }
            StartOrigin::DemandOn { expected_gen, expected_config_rev } => {
                self.mic_config.demand_mode == DemandMode::On
                    && self.coord_generation == *expected_gen
                    && self.config_rev == *expected_config_rev
            }
            _ => false,
        }
    }

    pub(super) fn is_demand_claimable(
        &self, origin: &StartOrigin, snap: &ConsumerSnapshot, now: Instant,
    ) -> bool {
        self.is_demand_origin_eligible(origin, snap, now)
            && (matches!(self.state, SessionState::Idle | SessionState::PromptAlert(_))
                || (self.mic_config.preempt_captions && matches!(self.state, SessionState::Captions(_))))
    }

    /// Re-verifies `claim_eligibility` under `wire_op_lock -> inner` before preempting alert/captions.
    pub(super) fn is_preempt_eligible(
        &self, origin: &StartOrigin, snap: &ConsumerSnapshot, now: Instant,
    ) -> bool {
        if self.shutting_down || self.handoff_depth > 0 || !self.coord_ready { return false; }
        match origin {
            StartOrigin::Manual => self.replacement_token.is_none(),
            StartOrigin::ManualReplacement { token } => {
                self.replacement_token == Some(*token) && !self.replacement_cancelled
            }
            StartOrigin::DemandAuto { .. } | StartOrigin::DemandOn { .. } => {
                self.is_demand_origin_eligible(origin, snap, now)
            }
        }
    }
}

/// Stage 2 (`submit_eligibility_pre_audio`) — also used as the base of Stage 3 (`submit_eligibility_chunk0`).
pub(super) fn check_submit_pre_audio(
    inner: &Inner, origin: &StartOrigin, sid: &str, my_res_id: u64,
    expected_gen: u64, snap: &ConsumerSnapshot, now: Instant,
) -> Result<(), BridgeError> {
    if inner.shutting_down {
        return Err(BridgeError::service_unavailable("daemon is shutting down"));
    }
    if inner.handoff_depth > 0 {
        return Err(BridgeError::service_unavailable("Disconnected for handoff"));
    }
    if inner.state != SessionState::VirtualMic(sid.to_string())
        || inner.vm.reservation_id != my_res_id
        || inner.vm.connection_generation != expected_gen
        || !inner.coord_ready
        || inner.coord_generation != expected_gen
    {
        return Err(BridgeError::service_unavailable("virtual microphone start superseded"));
    }
    let origin_ok = match origin {
        StartOrigin::Manual => inner.replacement_token.is_none(),
        StartOrigin::ManualReplacement { token } => {
            inner.replacement_token == Some(*token) && !inner.replacement_cancelled
        }
        StartOrigin::DemandAuto { .. } | StartOrigin::DemandOn { .. } => {
            inner.is_demand_origin_eligible(origin, snap, now)
        }
    };
    if !origin_ok {
        return Err(BridgeError::conflict("virtual microphone start no longer eligible"));
    }
    Ok(())
}

/// Reconciles all 4 `0x17 type=11` status transitions against both `VirtualMic` and `PromptAlert`.
pub(super) fn apply_prompt_status_locked(
    inner: &mut Inner, generation: u64, msg: &RemoteMessage, deferred: &mut Vec<DeferredAction>,
) {
    let state = json_str(msg, "state").map(str::trim);
    let reported_sid = json_str(msg, "sid").map(str::trim).filter(|s| !s.is_empty());
    match state {
        Some("idle") => {
            inner.peer_state = PeerState::Reconciled;
            deferred.push(DeferredAction::WakeDemand);
        }
        Some("paused" | "active") => {
            let local_0x17 = match &inner.state {
                SessionState::VirtualMic(s) | SessionState::PromptAlert(s) => Some(s.as_str()),
                _ => None,
            };
            if reported_sid.is_some() && reported_sid == local_0x17 {
                inner.peer_state = PeerState::Reconciled;
                return;
            }
            if let Some(foreign) = reported_sid {
                inner.peer_state = PeerState::BusyPrompt(Some(foreign.to_string()));
                let key = (generation, foreign.to_string());
                if inner.last_foreign_exit_sent.as_ref() != Some(&key) {
                    inner.last_foreign_exit_sent = Some(key);
                    deferred.push(DeferredAction::SendPromptExit {
                        expected_gen: generation, sid: foreign.to_string(),
                    });
                }
            } else {
                inner.peer_state = PeerState::BusyPrompt(None);
                if matches!(inner.state, SessionState::VirtualMic(_)) && inner.vm.outcome == VmOutcome::Pending {
                    let err = BridgeError::conflict("glasses reported active prompt without sid");
                    inner.vm.outcome = VmOutcome::Failed(err.clone());
                    inner.cancel_pending(err);
                }
            }
        }
        _ => {}
    }
}

impl SessionCoordinator {
    /// Exact 8-key `GET /v1/virtual-mic/mode` snapshot.
    pub fn mic_mode_status(&self) -> Value {
        self.lock().mic_mode_json(self.audio.consumer_snapshot().count)
    }

    /// Applies a validated [`MicModePatch`] and returns the exact 8-key mode JSON.
    pub async fn set_mic_mode(&self, patch: MicModePatch) -> Value {
        let cancel_target = {
            let mut inner = self.lock();
            let prev_mode = inner.mic_config.demand_mode;
            let mut changed = false;
            if let Some(dm) = patch.demand_mode.filter(|&d| d != inner.mic_config.demand_mode) {
                inner.mic_config.demand_mode = dm;
                inner.cooldown_until = None;
                if dm == DemandMode::On || (prev_mode == DemandMode::Off && dm == DemandMode::Auto) {
                    inner.suppressed_at = None;
                }
                changed = true;
            }
            if let Some(sm) = patch.source_mode.filter(|&s| s != inner.mic_config.source_mode) {
                inner.mic_config.source_mode = sm;
                self.audio.set_source_mode(sm);
                changed = true;
            }
            if let Some(ms) = patch.start_debounce_ms.filter(|&v| v != inner.mic_config.start_debounce_ms) {
                inner.mic_config.start_debounce_ms = ms;
                changed = true;
            }
            if let Some(ms) = patch.stop_grace_ms.filter(|&v| v != inner.mic_config.stop_grace_ms) {
                inner.mic_config.stop_grace_ms = ms;
                changed = true;
            }
            if let Some(pc) = patch.preempt_captions.filter(|&v| v != inner.mic_config.preempt_captions) {
                inner.mic_config.preempt_captions = pc;
                changed = true;
            }
            if changed {
                inner.config_rev = inner.config_rev.wrapping_add(1);
                inner.debounce_gen = inner.debounce_gen.wrapping_add(1);
                inner.grace_gen = inner.grace_gen.wrapping_add(1);
                let _ = inner.try_settle_peer_reconciled();
            }
            match (&inner.state, inner.mic_config.demand_mode) {
                (SessionState::VirtualMic(sid), DemandMode::Off) if inner.vm.demand_owned => {
                    Some((sid.clone(), inner.vm.reservation_id, inner.vm.ownership_rev))
                }
                _ => None,
            }
        };
        if let Some((sid, res_id, own_rev)) = cancel_target {
            let _ = self.stop_virtual_mic_targeted(&sid, res_id, own_rev, true, StopReason::DemandOff).await;
        }
        self.demand_notify.notify_one();
        self.mic_mode_status()
    }

    /// Spawns the background on-demand virtual-microphone supervisor task.
    pub fn spawn_mic_demand_loop(self: &Arc<Self>) -> tokio::task::JoinHandle<()> {
        let me = Arc::clone(self);
        tokio::spawn(async move { me.run_mic_demand_loop().await })
    }

    async fn run_mic_demand_loop(self: &Arc<Self>) {
        let mut consumer_rx = self.audio.subscribe_consumers();
        let backend_failed = self.audio.backend_failed_notify();
        let mut audio_retry_at: Option<Instant> = None;
        if let Some(rx) = consumer_rx.as_mut() { let _ = *rx.borrow_and_update(); }
        loop {
            if self.lock().shutting_down { return; }
            if self.audio.is_backend_down() {
                if audio_retry_at.is_none_or(|t| Instant::now() >= t) {
                    match self.audio.prepare_output().await {
                        Ok(()) => { audio_retry_at = None; continue; }
                        Err(err) => {
                            tracing::warn!("idle PipeWire backend recovery failed: {err}");
                            audio_retry_at = Some(Instant::now() + self.audio_recovery_retry_delay);
                        }
                    }
                }
            } else { audio_retry_at = None; }
            let snap = read_consumer_snap(&mut consumer_rx, self.audio.as_ref());
            match self.plan_demand_step(snap, Instant::now()) {
                DemandStep::Exit => return,
                DemandStep::Wait(until) => {
                    let eff = match (until, audio_retry_at) { (Some(a), Some(b)) => Some(a.min(b)), (a, b) => a.or(b) };
                    let watch_fail = audio_retry_at.is_none().then_some(backend_failed.as_deref()).flatten();
                    wait_demand_event(&self.demand_notify, &mut consumer_rx, watch_fail, self.audio.as_ref(), eff).await;
                }
                DemandStep::CancelDemandOff { sid, res_id, own_rev } => {
                    let _ = self.stop_virtual_mic_targeted(&sid, res_id, own_rev, true, StopReason::DemandOff).await;
                }
                DemandStep::GraceStop(g) => {
                    if self.wait_grace_window(&g, &mut consumer_rx).await {
                        let check = GraceCheck {
                            owner_id: g.owner_id, grace_gen: g.grace_gen, config_rev: g.config_rev,
                            epoch: g.epoch, zero_crossings: g.zero_crossings,
                        };
                        let _ = self.stop_virtual_mic_targeted(&g.sid, g.res_id, g.own_rev, true, StopReason::DemandGrace(check)).await;
                    }
                }
                DemandStep::Start { origin, debounce } => {
                    if let Some((delay, deb_gen, cfg_rev)) = debounce {
                        if !self.wait_debounce_window(&origin, delay, deb_gen, cfg_rev, &mut consumer_rx).await {
                            continue;
                        }
                    }
                    let attempt_rev = origin.demand_config_rev();
                    if self.start_virtual_mic_with_origin(origin, None, None).await.is_err() {
                        let notify = {
                            let mut inner = self.lock();
                            let arm = !inner.shutting_down
                                && attempt_rev.is_none_or(|r| inner.config_rev == r)
                                && inner.mic_config.demand_mode != DemandMode::Off;
                            if arm { inner.cooldown_until = Some(Instant::now() + self.demand_retry_cooldown); }
                            arm
                        };
                        if notify { self.demand_notify.notify_one(); }
                    }
                }
            }
        }
    }

    async fn wait_grace_window(
        &self, g: &GracePlan, consumer_rx: &mut Option<tokio::sync::watch::Receiver<ConsumerSnapshot>>,
    ) -> bool {
        let deadline = Instant::now() + g.delay;
        loop {
            let cur = read_consumer_snap(consumer_rx, self.audio.as_ref());
            let valid = {
                let inner = self.lock();
                !inner.shutting_down
                    && inner.state == SessionState::VirtualMic(g.sid.clone())
                    && inner.vm.reservation_id == g.res_id
                    && inner.vm.audio_owner_id == g.owner_id
                    && inner.vm.ownership_rev == g.own_rev
                    && inner.vm.demand_owned
                    && inner.mic_config.demand_mode == DemandMode::Auto
                    && inner.grace_gen == g.grace_gen
                    && inner.config_rev == g.config_rev
                    && cur.count == 0
                    && cur.epoch == g.epoch
                    && cur.zero_crossings == g.zero_crossings
            };
            if !valid { return false; }
            if Instant::now() >= deadline { return true; }
            wait_demand_event(&self.demand_notify, consumer_rx, None, self.audio.as_ref(), Some(deadline)).await;
        }
    }

    async fn wait_debounce_window(
        &self, origin: &StartOrigin, delay: Duration, exp_deb_gen: u64, exp_cfg_rev: u64,
        consumer_rx: &mut Option<tokio::sync::watch::Receiver<ConsumerSnapshot>>,
    ) -> bool {
        let deadline = Instant::now() + delay;
        loop {
            let cur = read_consumer_snap(consumer_rx, self.audio.as_ref());
            let valid = {
                let inner = self.lock();
                inner.debounce_gen == exp_deb_gen
                    && inner.config_rev == exp_cfg_rev
                    && inner.is_demand_claimable(origin, &cur, Instant::now())
            };
            if !valid { return false; }
            if Instant::now() >= deadline { return true; }
            wait_demand_event(&self.demand_notify, consumer_rx, None, self.audio.as_ref(), Some(deadline)).await;
        }
    }

    fn plan_demand_step(&self, snap: ConsumerSnapshot, now: Instant) -> DemandStep {
        let mut inner = self.lock();
        if inner.shutting_down { return DemandStep::Exit; }
        inner.refresh_suppression(&snap);
        match inner.mic_config.demand_mode {
            DemandMode::Off => match &inner.state {
                SessionState::VirtualMic(sid) if inner.vm.demand_owned => DemandStep::CancelDemandOff {
                    sid: sid.clone(), res_id: inner.vm.reservation_id, own_rev: inner.vm.ownership_rev,
                },
                _ => DemandStep::Wait(None),
            },
            DemandMode::Auto => match &inner.state {
                SessionState::VirtualMic(sid) if inner.vm.demand_owned && inner.vm.is_accepted() && snap.count == 0 => {
                    DemandStep::GraceStop(GracePlan {
                        delay: Duration::from_millis(inner.mic_config.stop_grace_ms),
                        sid: sid.clone(), res_id: inner.vm.reservation_id, owner_id: inner.vm.audio_owner_id,
                        own_rev: inner.vm.ownership_rev, grace_gen: inner.grace_gen, config_rev: inner.config_rev,
                        epoch: snap.epoch, zero_crossings: snap.zero_crossings,
                    })
                }
                _ if snap.count > 0 && !inner.is_suppressed(&snap) => {
                    if let Some(until) = inner.cooldown_until.filter(|&t| now < t) {
                        return DemandStep::Wait(Some(until));
                    }
                    let origin = StartOrigin::DemandAuto {
                        expected_gen: inner.coord_generation, expected_config_rev: inner.config_rev,
                        expected_epoch: snap.epoch, expected_zero_crossings: snap.zero_crossings,
                    };
                    if inner.is_demand_claimable(&origin, &snap, now) {
                        DemandStep::Start {
                            origin,
                            debounce: Some((
                                Duration::from_millis(inner.mic_config.start_debounce_ms),
                                inner.debounce_gen,
                                inner.config_rev,
                            )),
                        }
                    } else { DemandStep::Wait(None) }
                }
                _ => DemandStep::Wait(None),
            },
            DemandMode::On => {
                if let Some(until) = inner.cooldown_until.filter(|&t| now < t) {
                    return DemandStep::Wait(Some(until));
                }
                let origin = StartOrigin::DemandOn {
                    expected_gen: inner.coord_generation, expected_config_rev: inner.config_rev,
                };
                if inner.is_demand_claimable(&origin, &snap, now) {
                    DemandStep::Start { origin, debounce: None }
                } else { DemandStep::Wait(None) }
            }
        }
    }
}

struct GracePlan {
    delay: Duration, sid: String, res_id: u64, owner_id: Option<u64>, own_rev: u64,
    grace_gen: u64, config_rev: u64, epoch: u64, zero_crossings: u64,
}

enum DemandStep {
    Exit,
    Wait(Option<Instant>),
    Start { origin: StartOrigin, debounce: Option<(Duration, u64, u64)> },
    GraceStop(GracePlan),
    CancelDemandOff { sid: String, res_id: u64, own_rev: u64 },
}

fn read_consumer_snap(
    rx: &mut Option<tokio::sync::watch::Receiver<ConsumerSnapshot>>, audio: &dyn crate::types::AudioEngine,
) -> ConsumerSnapshot {
    match rx.as_mut() {
        Some(rx) => *rx.borrow_and_update(),
        None => audio.consumer_snapshot(),
    }
}

async fn wait_demand_event(
    notify: &tokio::sync::Notify,
    consumer_rx: &mut Option<tokio::sync::watch::Receiver<ConsumerSnapshot>>,
    backend_failed: Option<&tokio::sync::Notify>,
    audio: &dyn crate::types::AudioEngine,
    until: Option<Instant>,
) {
    let timer = async {
        match until {
            Some(t) => tokio::time::sleep_until(tokio::time::Instant::from_std(t)).await,
            None => std::future::pending::<()>().await,
        }
    };
    let consumer_change = async {
        match consumer_rx.as_mut() {
            Some(rx) => { let _ = rx.changed().await; }
            None => std::future::pending::<()>().await,
        }
    };
    let backend_fail = async {
        let Some(nf) = backend_failed else { std::future::pending::<()>().await; return; };
        let fut = nf.notified();
        tokio::pin!(fut);
        fut.as_mut().enable();
        if !audio.is_backend_down() { fut.await; }
    };
    tokio::select! {
        _ = notify.notified() => {}
        _ = consumer_change => {}
        _ = backend_fail => {}
        _ = timer => {}
    }
}
