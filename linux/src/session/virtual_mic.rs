// Copyright 2026 OpenRayneo Contributors
// SPDX-License-Identifier: Apache-2.0

//! `0x17` virtual-microphone start/stop lifecycle, 3-stage non-circular
//! eligibility, separate `wire_submitted` rollback, language-compatible
//! promotion vs reserved replacement, and complete terminal freezing on
//! [`SessionCoordinator`].

use super::coordinator::SessionCoordinator;
use super::mic_demand::{check_submit_pre_audio, PeerState, StartOrigin, StopReason, VmOutcome};
use super::{
    finalize_vm_stop_after_loss, stopped_vm_json_from_devices, AcceptResult, Inner, SessionState,
    StopResultSlot, VirtualMicData,
};
use crate::protocol::messages::build_prompt_start_frame;
use crate::types::{next_receive_order, AudioMode, BridgeError, ConsumerSnapshot, DemandMode};
use serde_json::Value;
use std::sync::{Arc, Mutex, Weak};
use std::time::Instant;
use tokio::sync::oneshot;

fn cancelled_start_error(mut rx: oneshot::Receiver<AcceptResult>) -> BridgeError {
    match rx.try_recv() {
        Ok(Err(err)) => err,
        _ => BridgeError::service_unavailable("prompt start cancelled"),
    }
}

enum ClaimDecision {
    Reserved { res_id: u64, expected_gen: u64, initial_rev: u64 },
    Promoted(Value),
    ReplaceDemand { token: u64, old_sid: String, old_res_id: u64, old_own_rev: u64 },
    PreemptAlert,
    PreemptCaptions,
}

#[derive(Default)]
struct StopFilter<'a> {
    sid: Option<&'a str>,
    strict_sid: bool,
    res_id: Option<u64>,
    owner: Option<u64>,
    own_rev: Option<u64>,
    demand_only: bool,
    from_timer: bool,
}

struct ReplacementTokenGuard<'a> {
    coordinator: &'a SessionCoordinator,
    token: Option<u64>,
}

impl Drop for ReplacementTokenGuard<'_> {
    fn drop(&mut self) {
        if let Some(tok) = self.token.take() {
            let mut inner = self.coordinator.lock();
            if inner.replacement_token == Some(tok) {
                inner.replacement_token = None;
                inner.replacement_cancelled = false;
            }
        }
    }
}

struct VmStartGuard {
    coordinator: Arc<SessionCoordinator>,
    sid: String,
    res_id: u64,
    expected_gen: u64,
    armed: bool,
}

impl Drop for VmStartGuard {
    fn drop(&mut self) {
        if !self.armed { return; }
        let spawn_exit = {
            let mut inner = self.coordinator.lock();
            if inner.state == SessionState::VirtualMic(self.sid.clone()) && inner.vm.reservation_id == self.res_id {
                if inner.vm.wire_submitted {
                    true
                } else {
                    if let Some(owner) = inner.vm.audio_owner_id.take() {
                        self.coordinator.release_audio(&mut inner, owner);
                    }
                    inner.vm.pending = None;
                    inner.vm.outcome = VmOutcome::Failed(BridgeError::conflict("start cancelled"));
                    inner.finalize_vm_idle(self.coordinator.audio.status(), &self.coordinator.audio.devices());
                    false
                }
            } else {
                false
            }
        };
        if spawn_exit {
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                let (c, sid, res_id, exp_gen) =
                    (Arc::clone(&self.coordinator), self.sid.clone(), self.res_id, self.expected_gen);
                handle.spawn(async move {
                    let _ = c.abort_vm_if_matching(&sid, res_id, None, exp_gen, "start cancelled").await;
                });
            }
        }
    }
}

fn validate_sid(raw: &str) -> Result<String, BridgeError> {
    if raw.bytes().any(|b| b < 0x20 || b == 0x7f) {
        return Err(BridgeError::bad_request(
            "sid must be a non-empty string without control characters (max 128 chars)",
        ));
    }
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > 128 {
        return Err(BridgeError::bad_request(
            "sid must be a non-empty string without control characters (max 128 chars)",
        ));
    }
    Ok(trimmed.to_string())
}

impl SessionCoordinator {
    /// Manual `0x17` virtual-mic start (`POST /v1/virtual-mic/start` and `/v1/prompts/start`).
    pub async fn start_virtual_mic(
        self: &Arc<Self>, duration: Option<i64>, language: Option<&str>,
    ) -> Result<Value, BridgeError> {
        self.start_virtual_mic_with_sid(duration, language, None).await
    }

    /// Manual `0x17` virtual-mic start accepting an optional client-supplied `sid`.
    pub async fn start_virtual_mic_with_sid(
        self: &Arc<Self>, duration: Option<i64>, language: Option<&str>, requested_sid: Option<&str>,
    ) -> Result<Value, BridgeError> {
        self.start_virtual_mic_with_origin_and_sid(StartOrigin::Manual, duration, language, requested_sid).await
    }

    pub(super) async fn start_virtual_mic_with_origin(
        self: &Arc<Self>, origin: StartOrigin, duration: Option<i64>, language: Option<&str>,
    ) -> Result<Value, BridgeError> {
        self.start_virtual_mic_with_origin_and_sid(origin, duration, language, None).await
    }

    async fn start_virtual_mic_with_origin_and_sid(
        self: &Arc<Self>, mut origin: StartOrigin, duration: Option<i64>, language: Option<&str>,
        requested_sid: Option<&str>,
    ) -> Result<Value, BridgeError> {
        self.require_connected()?;
        let duration = duration.unwrap_or(3_600);
        if !(10..=21_600).contains(&duration) {
            return Err(BridgeError::bad_request("duration must be between 10 and 21600 seconds"));
        }
        let sid = match requested_sid {
            Some(raw) => validate_sid(raw)?,
            None => uuid::Uuid::new_v4().to_string(),
        };
        let req_lang = language.unwrap_or("en-US");
        // Pre-destructive wire-frame validation BEFORE touching any session state!
        build_prompt_start_frame(0, &sid, req_lang)?;

        let (tx, rx) = oneshot::channel();
        let mut pending_tx = Some(tx);
        let mut rep_guard = ReplacementTokenGuard { coordinator: self, token: None };

        let (my_res_id, expected_gen, initial_rev) = loop {
            let snap = self.audio.consumer_snapshot();
            let decision = {
                let mut inner = self.lock();
                self.evaluate_claim_locked(
                    &mut inner, &origin, &sid, language, req_lang, duration, &snap, &mut pending_tx,
                )?
            };
            match decision {
                ClaimDecision::Promoted(json) => return Ok(json),
                ClaimDecision::Reserved { res_id, expected_gen, initial_rev } => {
                    break (res_id, expected_gen, initial_rev);
                }
                ClaimDecision::ReplaceDemand { token, old_sid, old_res_id, old_own_rev } => {
                    rep_guard.token = Some(token);
                    let _ = self
                        .stop_virtual_mic_targeted(&old_sid, old_res_id, old_own_rev, true, StopReason::Replacement)
                        .await;
                    origin = StartOrigin::ManualReplacement { token };
                }
                ClaimDecision::PreemptAlert => {
                    let (o, audio) = (origin.clone(), Arc::clone(&self.audio));
                    let ok = self
                        .preempt_prompt_alert_if(move |i| i.is_preempt_eligible(&o, &audio.consumer_snapshot(), Instant::now()))
                        .await;
                    self.require_connected()?;
                    if !ok { return Err(BridgeError::conflict("virtual microphone start no longer eligible")); }
                }
                ClaimDecision::PreemptCaptions => {
                    let (o, audio) = (origin.clone(), Arc::clone(&self.audio));
                    let ok = self
                        .preempt_captions_if(move |i| i.is_preempt_eligible(&o, &audio.consumer_snapshot(), Instant::now()))
                        .await;
                    self.require_connected()?;
                    if !ok { return Err(BridgeError::conflict("virtual microphone start no longer eligible")); }
                }
            }
        };

        let mut start_guard = VmStartGuard {
            coordinator: Arc::clone(self), sid: sid.clone(), res_id: my_res_id, expected_gen, armed: true,
        };

        // Async PipeWire respawn BEFORE acquiring wire_op_lock / EngineState.
        if let Err(err) = self.audio.prepare_output().await {
            self.abort_pre_audio_reservation_locked(&mut self.lock(), &sid, my_res_id, &err.message);
            start_guard.armed = false;
            return Err(err);
        }

        let owner_id = {
            let _wire_guard = self.wire_op_lock.lock().await;
            let snap = self.audio.consumer_snapshot();
            let owner_id = {
                let mut inner = self.lock();
                if let Err(err) = check_submit_pre_audio(
                    &inner, &origin, &sid, my_res_id, expected_gen, &snap, Instant::now(),
                ) {
                    let cancelled = inner.state != SessionState::VirtualMic(sid.clone())
                        || inner.vm.reservation_id != my_res_id;
                    self.abort_pre_audio_reservation_locked(&mut inner, &sid, my_res_id, &err.message);
                    start_guard.armed = false;
                    return Err(if cancelled { cancelled_start_error(rx) } else { err });
                }
                match self.start_audio(&mut inner, AudioMode::Dual48k) {
                    Ok(owner) => { inner.vm.audio_owner_id = Some(owner); owner }
                    Err(err) => {
                        self.abort_pre_audio_reservation_locked(&mut inner, &sid, my_res_id, &err.message);
                        start_guard.armed = false;
                        return Err(err);
                    }
                }
            };

            let frame = build_prompt_start_frame(self.next_sequence(), &sid, req_lang)?;
            let (chk_inner, chk_audio, chk_origin, chk_sid) =
                (Arc::clone(&self.inner), Arc::clone(&self.audio), origin.clone(), sid.clone());
            let pre_write_check = move || {
                let snap = chk_audio.consumer_snapshot();
                let mut inner = chk_inner.lock().unwrap_or_else(|e| e.into_inner());
                check_submit_pre_audio(
                    &inner, &chk_origin, &chk_sid, my_res_id, expected_gen, &snap, Instant::now(),
                )?;
                if inner.audio_owner != owner_id || inner.session_audio != Some(owner_id) {
                    return Err(BridgeError::conflict("audio owner changed before chunk 0"));
                }
                inner.vm.min_receive_order = next_receive_order();
                inner.vm.audio_armed = true;
                inner.vm.wire_submitted = true;
                Ok(())
            };
            if let Err(err) = self.send_bounded_checked(expected_gen, frame, Box::new(pre_write_check)).await {
                self.abort_virtual_mic_locked(&sid, my_res_id, Some(owner_id), expected_gen, &err.message).await;
                start_guard.armed = false;
                return Err(err);
            }
            owner_id
        };

        let verdict = match tokio::time::timeout(self.prompt_accept_timeout, rx).await {
            Ok(Ok(Ok(1))) => Ok(()),
            Ok(Ok(Ok(code))) => Err(BridgeError::new(502, format!("glasses rejected live prompt (code {code})"))),
            Ok(Ok(Err(err))) => Err(err),
            Ok(Err(_)) => Err(BridgeError::service_unavailable("prompt start cancelled")),
            Err(_) => Err(BridgeError::gateway_timeout(format!(
                "glasses did not accept the live prompt within {} ms",
                self.prompt_accept_timeout.as_millis()
            ))),
        };

        let result = self
            .finalize_start_outcome(&origin, &sid, my_res_id, owner_id, expected_gen, initial_rev, duration, verdict)
            .await;
        start_guard.armed = false;
        if result.is_ok() { rep_guard.token = None; }
        result
    }

    #[allow(clippy::too_many_arguments)]
    fn evaluate_claim_locked(
        self: &Arc<Self>, inner: &mut Inner, origin: &StartOrigin, sid: &str,
        requested_lang: Option<&str>, req_lang: &str, duration: i64,
        snap: &ConsumerSnapshot, pending_tx: &mut Option<oneshot::Sender<AcceptResult>>,
    ) -> Result<ClaimDecision, BridgeError> {
        if inner.shutting_down { return Err(BridgeError::service_unavailable("daemon is shutting down")); }
        if inner.handoff_depth > 0 { return Err(BridgeError::service_unavailable("Disconnected for handoff")); }
        if !inner.coord_ready { return Err(BridgeError::service_unavailable("glasses data channel is not ready")); }
        match origin {
            StartOrigin::Manual | StartOrigin::ManualReplacement { .. } => {
                if matches!(origin, StartOrigin::Manual) && inner.replacement_token.is_some() {
                    return Err(BridgeError::conflict("A replacement start is already in progress"));
                }
                if let StartOrigin::ManualReplacement { token } = origin {
                    if inner.replacement_token != Some(*token) || inner.replacement_cancelled {
                        return Err(BridgeError::conflict("replacement start cancelled"));
                    }
                }
                match inner.state.clone() {
                    SessionState::PromptAlert(_) => return Ok(ClaimDecision::PreemptAlert),
                    SessionState::Stopping if inner.alert.sid.is_some() => return Ok(ClaimDecision::PreemptAlert),
                    SessionState::Captions(_) => return Ok(ClaimDecision::PreemptCaptions),
                    SessionState::Stopping if inner.caption.sid.is_some() => return Ok(ClaimDecision::PreemptCaptions),
                    SessionState::VirtualMic(active_sid)
                        if matches!(origin, StartOrigin::Manual) && inner.vm.demand_owned && inner.vm.is_accepted() =>
                    {
                        if requested_lang.is_none() || requested_lang == Some(inner.vm.language.as_str()) {
                            inner.vm.demand_owned = false;
                            inner.vm.ownership_rev = inner.vm.ownership_rev.wrapping_add(1);
                            inner.grace_gen = inner.grace_gen.wrapping_add(1);
                            inner.debounce_gen = inner.debounce_gen.wrapping_add(1);
                            let (r, o, rev) = (inner.vm.reservation_id, inner.vm.audio_owner_id, inner.vm.ownership_rev);
                            self.arm_duration_timer(inner, &active_sid, r, o, rev, duration);
                            return Ok(ClaimDecision::Promoted(inner.virtual_mic_post_json(self.audio.status(), true)));
                        }
                        inner.next_replacement_token = inner.next_replacement_token.wrapping_add(1);
                        let token = inner.next_replacement_token;
                        inner.replacement_token = Some(token);
                        inner.replacement_cancelled = false;
                        return Ok(ClaimDecision::ReplaceDemand {
                            token, old_sid: active_sid, old_res_id: inner.vm.reservation_id, old_own_rev: inner.vm.ownership_rev,
                        });
                    }
                    SessionState::Idle | SessionState::NativeWakeReady(_) => {}
                    _ => return Err(BridgeError::conflict("An audio session is running or its page is still closing")),
                }
            }
            StartOrigin::DemandAuto { .. } | StartOrigin::DemandOn { .. } => {
                if !inner.is_demand_claimable(origin, snap, Instant::now()) {
                    return Err(BridgeError::conflict("demand start not eligible"));
                }
                match inner.state {
                    SessionState::PromptAlert(_) => return Ok(ClaimDecision::PreemptAlert),
                    SessionState::Captions(_) => return Ok(ClaimDecision::PreemptCaptions),
                    SessionState::Idle => {}
                    _ => return Err(BridgeError::conflict("session busy")),
                }
            }
        }
        if matches!(inner.state, SessionState::NativeWakeReady(_)) { inner.invalidate_wake(); }
        if matches!(inner.peer_state, PeerState::BusyPrompt(None)) && !origin.is_demand() {
            inner.peer_state = PeerState::Reconciled;
        }
        inner.next_reservation_id = inner.next_reservation_id.wrapping_add(1);
        let (res_id, expected_gen, initial_rev) = (inner.next_reservation_id, inner.coord_generation, 1u64);
        inner.state = SessionState::VirtualMic(sid.to_string());
        inner.vm = VirtualMicData {
            sid: Some(sid.to_string()), language: req_lang.to_string(), reservation_id: res_id,
            ownership_rev: initial_rev, connection_generation: expected_gen, demand_owned: origin.is_demand(),
            pending: Some((sid.to_string(), pending_tx.take().expect("virtual-mic tx"))),
            ..VirtualMicData::default()
        };
        Ok(ClaimDecision::Reserved { res_id, expected_gen, initial_rev })
    }

    #[allow(clippy::too_many_arguments)]
    async fn finalize_start_outcome(
        self: &Arc<Self>, origin: &StartOrigin, sid: &str, my_res_id: u64, owner_id: u64,
        expected_gen: u64, initial_rev: u64, duration: i64, verdict: Result<(), BridgeError>,
    ) -> Result<Value, BridgeError> {
        let Err(err) = verdict else {
            let need_abort = {
                let mut inner = self.lock();
                let live_ok = !inner.shutting_down
                    && inner.state == SessionState::VirtualMic(sid.to_string())
                    && inner.vm.reservation_id == my_res_id
                    && inner.vm.outcome == VmOutcome::Pending
                    && inner.audio_owner == owner_id
                    && inner.session_audio == Some(owner_id)
                    && inner.vm.connection_generation == expected_gen
                    && inner.coord_ready
                    && inner.coord_generation == expected_gen
                    && self.transport.is_generation_live(expected_gen);
                if live_ok {
                    inner.vm.outcome = VmOutcome::Accepted;
                    inner.vm.accepted = true;
                    if let StartOrigin::ManualReplacement { token } = origin {
                        if inner.replacement_token == Some(*token) {
                            inner.replacement_token = None;
                            inner.replacement_cancelled = false;
                        }
                    }
                    if inner.vm.ownership_rev == initial_rev && !inner.vm.demand_owned {
                        self.arm_duration_timer(&mut inner, sid, my_res_id, Some(owner_id), initial_rev, duration);
                    }
                    return Ok(inner.virtual_mic_post_json(self.audio.status(), true));
                }
                let still_ours = inner.state == SessionState::VirtualMic(sid.to_string())
                    && inner.vm.reservation_id == my_res_id;
                if !still_ours
                    && inner.vm.reservation_id == my_res_id
                    && !(inner.state == SessionState::Stopping && inner.vm.sid.as_deref() == Some(sid))
                {
                    self.release_audio(&mut inner, owner_id);
                }
                still_ours
            };
            if need_abort {
                self.abort_vm_if_matching(sid, my_res_id, Some(owner_id), expected_gen, "virtual microphone session ended").await;
            }
            return Err(BridgeError::service_unavailable("virtual microphone session ended"));
        };
        self.abort_vm_if_matching(sid, my_res_id, Some(owner_id), expected_gen, &err.message).await;
        Err(err)
    }

    fn arm_duration_timer(
        self: &Arc<Self>, inner: &mut Inner, sid: &str, res_id: u64,
        owner_id: Option<u64>, ownership_rev: u64, duration: i64,
    ) {
        let (weak, delay, expected) = (Arc::downgrade(self), self.duration_unit * duration as u32, sid.to_string());
        inner.clear_timer(false);
        inner.timer = Some(tokio::spawn(async move {
            tokio::time::sleep(delay).await;
            if let Some(me) = Weak::upgrade(&weak) {
                let filter = StopFilter {
                    sid: Some(&expected), strict_sid: false, res_id: Some(res_id), owner: owner_id,
                    own_rev: Some(ownership_rev), demand_only: false, from_timer: true,
                };
                let _ = me.stop_virtual_mic_inner(filter, StopReason::DurationExpiry).await;
            }
        }));
    }

    fn abort_pre_audio_reservation_locked(&self, inner: &mut Inner, sid: &str, res_id: u64, reason: &str) {
        if inner.state != SessionState::VirtualMic(sid.to_string()) || inner.vm.reservation_id != res_id { return; }
        inner.vm.error = Some(reason.to_string());
        if inner.vm.outcome == VmOutcome::Pending {
            inner.vm.outcome = VmOutcome::Failed(BridgeError::service_unavailable(reason));
        }
        if let Some(owner) = inner.vm.audio_owner_id.take() { self.release_audio(inner, owner); }
        inner.vm.pending = None;
        inner.finalize_vm_idle(self.audio.status(), &self.audio.devices());
    }

    async fn abort_vm_if_matching(&self, sid: &str, res_id: u64, owner_id: Option<u64>, expected_gen: u64, reason: &str) {
        let _wire_guard = self.wire_op_lock.lock().await;
        self.abort_virtual_mic_locked(sid, res_id, owner_id, expected_gen, reason).await;
    }

    /// Rejection / timeout / send-failure cleanup while holding `wire_op_lock`.
    /// Sends `0x17 type=3` ONLY when `vm.wire_submitted == true`!
    async fn abort_virtual_mic_locked(
        &self, sid: &str, res_id: u64, owner_id: Option<u64>, expected_gen: u64, reason: &str,
    ) {
        let exit_plan = {
            let mut inner = self.lock();
            if inner.state != SessionState::VirtualMic(sid.to_string())
                || inner.vm.reservation_id != res_id
                || inner.vm.connection_generation != expected_gen
                || owner_id.is_some_and(|o| inner.audio_owner != o)
            {
                return;
            }
            inner.vm.error = Some(reason.to_string());
            if inner.vm.outcome == VmOutcome::Pending {
                inner.vm.outcome = VmOutcome::Failed(BridgeError::service_unavailable(reason));
            }
            inner.vm.pending = None;
            inner.clear_timer(false);
            if !inner.vm.wire_submitted {
                if let Some(o) = owner_id.or(inner.vm.audio_owner_id.take()) { self.release_audio(&mut inner, o); }
                inner.finalize_vm_idle(self.audio.status(), &self.audio.devices());
                None
            } else {
                let slot = Arc::clone(&inner.vm.stop_result_slot);
                inner.state = SessionState::Stopping;
                Some((owner_id.or(inner.vm.audio_owner_id), expected_gen, slot))
            }
        };
        if let Some((own, exp_gen, slot)) = exit_plan {
            if let Err(err) = self.send_prompt_exit_for_gen_until(exp_gen, sid, None).await {
                tracing::warn!("prompt cleanup exit failed: {err}");
            }
            self.finish_virtual_mic_stop(&mut self.lock(), sid, res_id, own, &slot, None);
        }
        self.demand_notify.notify_one();
    }

    fn finish_virtual_mic_stop(
        &self, inner: &mut Inner, sid: &str, res_id: u64, owner_id: Option<u64>,
        slot: &Arc<Mutex<StopResultSlot>>, send_err: Option<BridgeError>,
    ) {
        if let Some(owner) = owner_id { self.release_audio(inner, owner); }
        if inner.state == SessionState::Stopping && inner.vm.sid.as_deref() == Some(sid) && inner.vm.reservation_id == res_id {
            let http_status = if send_err.as_ref().is_some_and(|e| e.status == 504) { 504 } else { 200 };
            if let Some(err) = send_err { inner.vm.error = Some(err.message); }
            if inner.vm.wire_submitted { inner.had_prior_0x17_on_generation = true; }
            inner.finalize_vm_idle_with_code(self.audio.status(), &self.audio.devices(), http_status);
        } else {
            finalize_vm_stop_after_loss(inner, slot, res_id, &self.audio.devices(), send_err.as_ref());
        }
    }

    async fn lock_wire_for_http_stop(
        &self, deadline: tokio::time::Instant,
    ) -> Result<tokio::sync::MutexGuard<'_, ()>, BridgeError> {
        let guard = tokio::time::timeout_at(deadline, self.wire_op_lock.lock())
            .await
            .map_err(|_| BridgeError::gateway_timeout("timed out waiting for stop admission"))?;
        if tokio::time::Instant::now() >= deadline {
            return Err(BridgeError::gateway_timeout("timed out waiting for stop admission"));
        }
        Ok(guard)
    }

    /// Bounded explicit HTTP `0x17` stop (`POST /v1/virtual-mic/stop`).
    ///
    /// When `expected_sid` is `Some`, rejects stale or mismatched SIDs with `409` without
    /// interrupting any active session or downgrading demand mode. When `None`, preserves
    /// legacy idempotent stop semantics.
    pub async fn stop_virtual_mic_http(&self, expected_sid: Option<&str>) -> Result<(u16, Value), BridgeError> {
        let validated = match expected_sid {
            Some(raw) => Some(validate_sid(raw)?),
            None => None,
        };
        let deadline = tokio::time::Instant::now() + self.stop_admission_timeout;
        let _wire_guard = self.lock_wire_for_http_stop(deadline).await?;
        let filter = StopFilter {
            sid: validated.as_deref(),
            strict_sid: validated.is_some(),
            ..StopFilter::default()
        };
        self.stop_virtual_mic_locked(filter, StopReason::ExplicitHttp, Some(deadline)).await
    }

    /// Bounded explicit HTTP prompt/virtual-mic stop (`POST /v1/prompts/stop`).
    pub async fn stop_prompts_http(&self, expected_sid: Option<&str>) -> Result<(u16, Value), BridgeError> {
        let validated = match expected_sid {
            Some(raw) => Some(validate_sid(raw)?),
            None => None,
        };
        let deadline = tokio::time::Instant::now() + self.stop_admission_timeout;
        let _wire_guard = self.lock_wire_for_http_stop(deadline).await?;
        if let Some(ref req_sid) = validated {
            let (alert_closed, alert_err) =
                self.close_prompt_alert_locked(Some(req_sid), None, false, Some(deadline)).await;
            if alert_closed {
                let mut body = self.lock().last_vm_terminal_json.clone()
                    .unwrap_or_else(|| stopped_vm_json_from_devices(&self.audio.devices()));
                let mut status = 200;
                if let Some(err) = alert_err.filter(|e| e.status == 504) {
                    status = 504;
                    body["error"] = serde_json::json!(err.message);
                }
                return Ok((status, body));
            }
            let filter = StopFilter {
                sid: Some(req_sid.as_str()),
                strict_sid: true,
                ..StopFilter::default()
            };
            return self.stop_virtual_mic_locked(filter, StopReason::ExplicitHttp, Some(deadline)).await;
        }
        let (alert_closed, alert_err) = self.close_prompt_alert_locked(None, None, false, Some(deadline)).await;
        let (mut status, mut body) =
            self.stop_virtual_mic_locked(StopFilter::default(), StopReason::ExplicitHttp, Some(deadline)).await?;
        if alert_closed {
            if let Some(err) = alert_err.filter(|e| e.status == 504) {
                status = 504;
                if body["error"].is_null() { body["error"] = serde_json::json!(err.message); }
            }
        }
        Ok((status, body))
    }

    /// Idempotent explicit `0x17` stop helper returning the JSON body.
    pub async fn stop_virtual_mic(&self) -> Value {
        self.stop_virtual_mic_http(None).await.map_or_else(|e| serde_json::json!({ "error": e.message }), |(_, b)| b)
    }

    pub(super) async fn stop_virtual_mic_with_reason(&self, reason: StopReason) -> Value {
        self.stop_virtual_mic_inner(StopFilter::default(), reason).await.1
    }

    pub(super) async fn stop_virtual_mic_targeted(
        &self, sid: &str, res_id: u64, ownership_rev: u64, demand_only: bool, reason: StopReason,
    ) -> Value {
        let filter = StopFilter {
            sid: Some(sid), strict_sid: false, res_id: Some(res_id), owner: None,
            own_rev: Some(ownership_rev), demand_only, from_timer: false,
        };
        self.stop_virtual_mic_inner(filter, reason).await.1
    }

    async fn stop_virtual_mic_inner(&self, f: StopFilter<'_>, reason: StopReason) -> (u16, Value) {
        let _wire_guard = self.wire_op_lock.lock().await;
        self.stop_virtual_mic_locked(f, reason, None)
            .await
            .unwrap_or_else(|e| (e.status, serde_json::json!({ "error": e.message })))
    }

    async fn stop_virtual_mic_locked(
        &self, f: StopFilter<'_>, reason: StopReason, deadline: Option<tokio::time::Instant>,
    ) -> Result<(u16, Value), BridgeError> {
        let (stop_target, result_slot, fallback_json) = {
            let mut inner = self.lock();
            if f.strict_sid {
                let matches_active = matches!(&inner.state, SessionState::VirtualMic(s) if f.sid == Some(s.as_str()));
                if !matches_active {
                    return Err(BridgeError::conflict(
                        "virtual microphone session sid does not match active session",
                    ));
                }
            }
            let snap = self.audio.consumer_snapshot();
            if reason == StopReason::ExplicitHttp {
                inner.apply_user_dismissal_downgrade(snap);
                if inner.replacement_token.is_some() { inner.replacement_cancelled = true; }
            }
            let reason_ok = match reason {
                StopReason::DemandGrace(gc) => {
                    !inner.shutting_down && inner.mic_config.demand_mode == DemandMode::Auto
                        && inner.config_rev == gc.config_rev && inner.grace_gen == gc.grace_gen
                        && inner.vm.audio_owner_id == gc.owner_id && inner.vm.demand_owned
                        && snap.count == 0 && snap.epoch == gc.epoch && snap.zero_crossings == gc.zero_crossings
                }
                StopReason::DemandOff => inner.mic_config.demand_mode == DemandMode::Off,
                _ => true,
            };
            match inner.state.clone() {
                SessionState::VirtualMic(sid)
                    if reason_ok
                        && f.sid.is_none_or(|e| e == sid)
                        && f.res_id.is_none_or(|r| inner.vm.reservation_id == r)
                        && f.owner.is_none_or(|o| inner.session_audio == Some(o))
                        && f.own_rev.is_none_or(|rev| inner.vm.ownership_rev == rev)
                        && (!f.demand_only || inner.vm.demand_owned) =>
                {
                    let (res_id, conn_gen) = (inner.vm.reservation_id, inner.vm.connection_generation);
                    let slot = Arc::clone(&inner.vm.stop_result_slot);
                    inner.clear_timer(f.from_timer);
                    if inner.vm.outcome == VmOutcome::Pending {
                        inner.vm.outcome = VmOutcome::Failed(BridgeError::conflict("virtual microphone stopped"));
                    }
                    inner.cancel_pending(BridgeError::conflict("virtual microphone stopped"));
                    if !inner.vm.wire_submitted {
                        if let Some(owner) = inner.vm.audio_owner_id.take() { self.release_audio(&mut inner, owner); }
                        inner.finalize_vm_idle(self.audio.status(), &self.audio.devices());
                        (None, Some(slot), None)
                    } else {
                        let owner_id = inner.session_audio;
                        inner.state = SessionState::Stopping;
                        (Some((sid, res_id, owner_id, conn_gen)), Some(slot), None)
                    }
                }
                _ => {
                    let cached = inner.last_vm_terminal_json.clone()
                        .unwrap_or_else(|| stopped_vm_json_from_devices(&self.audio.devices()));
                    (None, None, Some(cached))
                }
            }
        };
        if let (Some((sid, res_id, owner_id, conn_gen)), Some(slot)) = (stop_target, result_slot.as_ref()) {
            let send_err = self.send_prompt_exit_for_gen_until(conn_gen, &sid, deadline).await.err();
            self.finish_virtual_mic_stop(&mut self.lock(), &sid, res_id, owner_id, slot, send_err);
        }
        self.demand_notify.notify_one();
        if let Some(slot) = result_slot {
            if let StopResultSlot::Finalized(status, ref frozen) = *slot.lock().expect("vm stop slot lock") {
                return Ok((status, frozen.clone()));
            }
        }
        Ok((200, fallback_json.unwrap_or_else(|| stopped_vm_json_from_devices(&self.audio.devices()))))
    }

    /// Exact 18-key `GET /v1/virtual-mic` snapshot.
    pub fn virtual_mic_status(&self) -> Value {
        let audio = self.audio.status();
        let connected = self.transport.diagnostics().data_channel_ready;
        let consumers = self.audio.consumer_snapshot().count;
        self.lock().virtual_mic_get_json(audio, connected, consumers)
    }
}
