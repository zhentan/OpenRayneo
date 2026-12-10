// Copyright 2026 OpenRayneo Contributors
// SPDX-License-Identifier: Apache-2.0

//! `0x13` live captions (`20x5` temporary display) lifecycle, drop-safe
//! two-step handshake (`type=1→2→7→8→settle`), text/clear/timer management,
//! Smart Crown dismissal, and preemption.

use super::coordinator::SessionCoordinator;
use super::mic_demand::{
    is_0x13_active_status_reason, is_0x13_terminal_close_reason, json_i64, DeferredAction,
    PeerCaptionsState,
};
use super::{json_str, AcceptResult, CaptionData, Inner, SessionState};
use crate::protocol::captions::{
    build_captions_clear_frame, build_captions_exit_frame, build_captions_layout_frame,
    build_captions_start_frame, build_captions_text_frame, effective_config_matches,
    CaptionStartOptions, CAPTIONS_BLANK, CAPTIONS_TYPE_AUDIO, CAPTIONS_TYPE_EXIT,
    CAPTIONS_TYPE_LAYOUT_RESULT, CAPTIONS_TYPE_START_RESULT,
};
use crate::types::{now_unix_ms, BridgeError, RemoteMessage};
use serde_json::{json, Map, Value};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};
use tokio::sync::oneshot;

const MAX_CLEAR_AFTER_MS: u64 = 600_000;

enum StopPlan { NotActive, MismatchedSid, ClearedLocal(String), SendExit(String, u64) }

fn finish_caption_stopping(inner: &mut Inner, sid: &str, stop_gen: u64) {
    if inner.state == SessionState::Stopping
        && inner.caption.sid.as_deref() == Some(sid)
        && inner.caption.gen == stop_gen
    {
        inner.state = inner.idle_or_wake();
        inner.clear_caption_local(BridgeError::conflict("captions stopped"));
    }
}

struct CaptionStopGuard<'a> { coordinator: &'a SessionCoordinator, sid: &'a str, stop_gen: u64, armed: bool }

impl Drop for CaptionStopGuard<'_> {
    fn drop(&mut self) {
        if self.armed { finish_caption_stopping(&mut self.coordinator.lock(), self.sid, self.stop_gen); }
    }
}

struct CaptionStartGuard { coordinator: Arc<SessionCoordinator>, sid: String, gen: u64, armed: bool, aborting_stop_gen: Option<u64> }

impl Drop for CaptionStartGuard {
    fn drop(&mut self) {
        if !self.armed { return; }
        let should_spawn = {
            let mut inner = self.coordinator.lock();
            if inner.state == SessionState::Captions(self.sid.clone()) && inner.caption.gen == self.gen {
                if inner.caption.start_sent { true } else {
                    inner.state = inner.idle_or_wake();
                    inner.clear_caption_local(BridgeError::conflict("captions start cancelled"));
                    false
                }
            } else {
                if let Some(stop_gen) = self.aborting_stop_gen { finish_caption_stopping(&mut inner, &self.sid, stop_gen); }
                false
            }
        };
        if !should_spawn { return; }
        let (me, sid, gen) = (Arc::clone(&self.coordinator), self.sid.clone(), self.gen);
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move { let _ = me.close_captions_inner(Some(&sid), Some(gen), "captions start cancelled", None).await; });
        } else {
            let mut inner = me.lock();
            if inner.state == SessionState::Captions(sid) && inner.caption.gen == gen {
                inner.state = inner.idle_or_wake();
                inner.clear_caption_local(BridgeError::conflict("captions start cancelled"));
            }
        }
    }
}

fn owns_caption(inner: &Inner, sid: &str, expected_gen: u64) -> bool {
    !inner.shutting_down && inner.state == SessionState::Captions(sid.to_string()) && inner.caption.gen == expected_gen
}

fn cancelled_start_error(mut rx: oneshot::Receiver<AcceptResult>) -> BridgeError {
    match rx.try_recv() {
        Ok(Err(err)) => err,
        _ => BridgeError::service_unavailable("captions start cancelled"),
    }
}

fn require_confirmed_captions(inner: &Inner, req_sid: Option<&str>) -> Result<(String, u64), BridgeError> {
    if inner.shutting_down {
        return Err(BridgeError::service_unavailable("daemon is shutting down"));
    }
    let (SessionState::Captions(active), true) = (&inner.state, inner.caption.accepted) else {
        return Err(BridgeError::conflict("A confirmed captions session is required"));
    };
    if req_sid.is_some_and(|req| req != active) {
        return Err(BridgeError::conflict("Captions session has changed"));
    }
    Ok((active.clone(), inner.caption.gen))
}

fn plan_caption_stop(
    inner: &mut Inner, expected_sid: Option<&str>, expected_gen: Option<u64>, reject_mismatch: bool, reason: &str,
) -> StopPlan {
    let SessionState::Captions(active_sid) = inner.state.clone() else {
        return StopPlan::NotActive;
    };
    if expected_sid.is_some_and(|req| req != active_sid) {
        return if reject_mismatch { StopPlan::MismatchedSid } else { StopPlan::NotActive };
    }
    if expected_gen.is_some_and(|g| inner.caption.gen != g) {
        return StopPlan::NotActive;
    }
    let start_sent = inner.caption.start_sent;
    inner.clear_caption_local(BridgeError::conflict(reason));
    if !start_sent {
        inner.state = inner.idle_or_wake();
        return StopPlan::ClearedLocal(active_sid);
    }
    let stop_gen = inner.caption.gen;
    inner.state = SessionState::Stopping;
    inner.caption.sid = Some(active_sid.clone());
    inner.caption.phase = "stopping";
    StopPlan::SendExit(active_sid, stop_gen)
}

fn observe_positive_captions(inner: &mut Inner, sid: Option<&str>, allow_sidless_keep: bool) {
    match &inner.peer_captions {
        PeerCaptionsState::UnknownSidActive => {}
        PeerCaptionsState::Inactive => {
            inner.peer_captions = sid
                .map(|s| PeerCaptionsState::KnownSid(s.to_string()))
                .unwrap_or(PeerCaptionsState::UnknownSidActive);
        }
        PeerCaptionsState::KnownSid(b) => match sid {
            Some(s) if s == b => {}
            None if allow_sidless_keep => {}
            _ => inner.peer_captions = PeerCaptionsState::UnknownSidActive,
        },
    }
}

/// Pure `&mut Inner` reducer for inbound `0x13` frames (local captions + `PeerCaptionsState`).
pub(super) fn apply_captions_inbound_locked(
    inner: &mut Inner, msg: &RemoteMessage, deferred: &mut Vec<DeferredAction>,
) {
    let sid = json_str(msg, "sid").filter(|s| !s.is_empty());
    match msg.message_type {
        Some(CAPTIONS_TYPE_START_RESULT) => {
            let code = json_i64(msg, "code").unwrap_or(-1);
            if matches!(&inner.caption.pending_start, Some((s, _)) if Some(s.as_str()) == sid) {
                if let Some((_, tx)) = inner.caption.pending_start.take() { let _ = tx.send(Ok(code)); }
            }
            if code == 1 { observe_positive_captions(inner, sid, false); }
        }
        Some(CAPTIONS_TYPE_LAYOUT_RESULT) => {
            let code = json_i64(msg, "code");
            if matches!(&inner.caption.pending_layout, Some((s, _)) if Some(s.as_str()) == sid) {
                let payload = msg.json.clone().unwrap_or_else(|| json!({}));
                if let Some((_, tx)) = inner.caption.pending_layout.take() { let _ = tx.send(Ok(payload)); }
            }
            let display = msg.json.as_ref().and_then(|j| j.get("effective_config"))
                .and_then(|c| c.get("is_display")).and_then(Value::as_bool) == Some(true);
            if code == Some(1) && display { observe_positive_captions(inner, sid, false); }
        }
        Some(CAPTIONS_TYPE_AUDIO) => observe_positive_captions(inner, sid, true),
        Some(CAPTIONS_TYPE_EXIT) => {
            let reason = json_i64(msg, "reason_code");
            if is_0x13_active_status_reason(reason) {
                observe_positive_captions(inner, sid, true);
                return;
            }
            if !is_0x13_terminal_close_reason(reason) { return; }
            if let Some(s) = sid {
                if matches!(&inner.state, SessionState::Captions(active) if active == s) {
                    inner.state = inner.idle_or_wake();
                    inner.clear_caption_local(BridgeError::conflict("glasses closed captions"));
                    deferred.push(DeferredAction::WakeDemand);
                }
                if matches!(&inner.peer_captions, PeerCaptionsState::KnownSid(b) if b == s) {
                    inner.peer_captions = PeerCaptionsState::Inactive;
                    let _ = inner.try_settle_peer_reconciled();
                    deferred.push(DeferredAction::WakeDemand);
                }
            }
        }
        _ => {}
    }
}

impl SessionCoordinator {
    fn scale_caption_ms(&self, ms: u64) -> Duration {
        if ms == 0 { return Duration::ZERO; }
        let nanos = (self.prompt_duration_unit.as_nanos() * u128::from(ms)) / 1_000;
        Duration::from_nanos(u64::try_from(nanos.max(1)).unwrap_or(u64::MAX))
    }

    fn interrupted_captions_error(&self, inner: &Inner) -> BridgeError {
        if inner.shutting_down { BridgeError::service_unavailable("daemon is shutting down") }
        else if !self.transport.diagnostics().data_channel_ready { BridgeError::service_unavailable("glasses data channel is not ready") }
        else { BridgeError::conflict("captions session was interrupted") }
    }

    fn caption_timeout_err(&self, label: &str) -> BridgeError {
        BridgeError::gateway_timeout(format!("glasses did not confirm captions {label} within {} ms", self.caption_accept_timeout.as_millis()))
    }

    async fn send_caption_step(
        &self, sid: &str, my_gen: u64, frame: Vec<u8>, deadline: tokio::time::Instant,
        label: &str, guard: &mut CaptionStartGuard,
    ) -> Result<(), BridgeError> {
        let conn_gen = self.transport.diagnostics().connection_generation;
        match tokio::time::timeout_at(deadline, self.transport.send_frame(frame)).await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(err)) => { self.abort_captions_locked(Some(sid), Some(my_gen), &err.message, Some(guard)).await; Err(err) }
            Err(_) => {
                self.transport.interrupt_data_channel_if_generation(conn_gen).await;
                let err = self.caption_timeout_err(label);
                let mut inner = self.lock();
                if inner.state == SessionState::Captions(sid.to_string()) && inner.caption.gen == my_gen {
                    inner.state = inner.idle_or_wake();
                    inner.clear_caption_local(err.clone());
                }
                Err(err)
            }
        }
    }

    async fn await_caption_reply<T>(
        &self, rx: oneshot::Receiver<Result<T, BridgeError>>, deadline: tokio::time::Instant, label: &str,
    ) -> Result<T, BridgeError> {
        match tokio::time::timeout_at(deadline, rx).await {
            Ok(Ok(Ok(val))) => Ok(val),
            Ok(Ok(Err(err))) => Err(err),
            Ok(Err(_)) => Err(self.interrupted_captions_error(&self.lock())),
            Err(_) => Err(self.caption_timeout_err(label)),
        }
    }

    /// Fires Smart Crown dismissal on an active `Captions` session after `crown_grace`.
    pub(super) fn trigger_captions_crown_dismiss(&self) -> bool {
        let mut inner = self.lock();
        if !matches!(inner.state, SessionState::Captions(_)) || !inner.caption.accepted || !inner.caption.crown_dismiss
            || inner.caption.opened_at.is_none_or(|t| t.elapsed() < self.crown_grace)
        { return false; }
        inner.caption.dismiss_tx.take().is_some_and(|tx| tx.send(()).is_ok())
    }

    pub(super) async fn preempt_captions_if<F: FnOnce(&Inner) -> bool>(&self, check: F) -> bool {
        let _wire_guard = self.wire_op_lock.lock().await;
        if !check(&self.lock()) { return false; }
        self.abort_captions_locked(None, None, "captions preempted", None).await;
        true
    }

    pub(super) async fn stop_captions_any(&self) { let _ = self.close_captions_inner(None, None, "captions stopped", None).await; }

    /// `GET /v1/captions` status snapshot.
    pub fn captions_status(&self) -> Value {
        let inner = self.lock();
        let active = inner.caption.accepted && matches!(inner.state, SessionState::Captions(_));
        json!({
            "active": active, "sid": inner.caption.sid,
            "phase": inner.caption.phase, "effectiveConfig": inner.caption.effective_config,
        })
    }

    /// Two-step `0x13` captions start (`type=1→2→7→8+effective_config→settle`).
    pub async fn start_captions(self: &Arc<Self>, body: &Map<String, Value>) -> Result<Value, BridgeError> {
        self.require_connected()?;
        let mut opts = CaptionStartOptions::from_body(body)?;
        let sid = opts.sid.take().unwrap_or_else(|| uuid::Uuid::new_v4().simple().to_string());
        let (start_tx, start_rx) = oneshot::channel();
        let mut pending_start_tx = Some(start_tx);

        let my_gen = loop {
            let preempt_alert = {
                let mut inner = self.lock();
                if inner.shutting_down {
                    return Err(BridgeError::service_unavailable("daemon is shutting down"));
                }
                if inner.handoff_depth > 0 {
                    return Err(BridgeError::service_unavailable("Disconnected for handoff"));
                }
                match &inner.state {
                    SessionState::PromptAlert(_) => true,
                    SessionState::Idle | SessionState::NativeWakeReady(_) => {
                        if matches!(inner.state, SessionState::NativeWakeReady(_)) {
                            inner.invalidate_wake();
                        }
                        inner.cancel_caption_clear_timer();
                        let (gen, clear_rev) = (inner.caption.gen.wrapping_add(1), inner.caption.clear_rev);
                        inner.state = SessionState::Captions(sid.clone());
                        inner.caption = CaptionData {
                            sid: Some(sid.clone()), phase: "starting", gen, crown_dismiss: opts.crown_dismiss,
                            pending_start: Some((sid.clone(), pending_start_tx.take().expect("start tx"))),
                            clear_rev, ..CaptionData::default()
                        };
                        break gen;
                    }
                    _ => return Err(BridgeError::conflict("Another display or audio session is active")),
                }
            };
            if preempt_alert {
                self.preempt_prompt_alert().await;
                self.require_connected()?;
            }
        };

        let mut drop_guard = CaptionStartGuard {
            coordinator: Arc::clone(self), sid: sid.clone(), gen: my_gen,
            armed: true, aborting_stop_gen: None,
        };
        let result = self.finish_captions_start(&sid, my_gen, &opts, start_rx, &mut drop_guard).await;
        if let Err(ref err) = result {
            let _ = self.close_captions_inner(Some(&sid), Some(my_gen), &err.message, Some(&mut drop_guard)).await;
        }
        drop_guard.armed = false;
        result
    }

    async fn finish_captions_start(
        self: &Arc<Self>, sid: &str, my_gen: u64, opts: &CaptionStartOptions,
        start_rx: oneshot::Receiver<AcceptResult>, guard: &mut CaptionStartGuard,
    ) -> Result<Value, BridgeError> {
        let type1 = build_captions_start_frame(
            self.next_sequence(), sid, &opts.source_language, &opts.target_language,
        )?;

        // Step 1: mark `start_sent` BEFORE awaiting `type=1` write under `wire_op_lock`.
        let step1_deadline = {
            let _wire_guard = self.wire_op_lock.lock().await;
            let ready = {
                let mut inner = self.lock();
                if inner.state == SessionState::Captions(sid.to_string()) && inner.caption.gen == my_gen {
                    if inner.shutting_down {
                        return Err(BridgeError::service_unavailable("daemon is shutting down"));
                    }
                    if inner.handoff_depth > 0 {
                        return Err(BridgeError::service_unavailable("Disconnected for handoff"));
                    }
                    inner.caption.start_sent = true;
                    true
                } else {
                    false
                }
            };
            if !ready { return Err(cancelled_start_error(start_rx)); }
            let deadline = tokio::time::Instant::now() + self.caption_accept_timeout;
            self.send_caption_step(sid, my_gen, type1, deadline, "start", guard).await?;
            deadline
        };

        let start_code = self.await_caption_reply(start_rx, step1_deadline, "start").await?;
        if start_code != 1 {
            return Err(BridgeError::new(502, format!("glasses rejected captions start (code {start_code})")));
        }

        // Step 2: register `pending_layout`, send `0x13 type=7`, await `type=8` + `effective_config`.
        let (layout_tx, layout_rx) = oneshot::channel();
        let step2_deadline = {
            let _wire_guard = self.wire_op_lock.lock().await;
            let still_ours = {
                let mut inner = self.lock();
                let ok = owns_caption(&inner, sid, my_gen);
                if ok {
                    inner.caption.phase = "layout";
                    inner.caption.pending_layout = Some((sid.to_string(), layout_tx));
                }
                ok
            };
            if !still_ours {
                self.abort_captions_locked(Some(sid), Some(my_gen), "captions start interrupted", Some(guard)).await;
                return Err(self.interrupted_captions_error(&self.lock()));
            }
            let type7 = build_captions_layout_frame(self.next_sequence(), sid, &opts.layout)?;
            let deadline = tokio::time::Instant::now() + self.caption_accept_timeout;
            self.send_caption_step(sid, my_gen, type7, deadline, "layout", guard).await?;
            deadline
        };

        let layout_reply = self.await_caption_reply(layout_rx, step2_deadline, "layout").await?;
        let Some(effective_config) = effective_config_matches(&layout_reply, &opts.layout) else {
            return Err(BridgeError::new(502, "glasses returned missing or mismatched captions effective_config"));
        };

        // Step 3: settle delay (`500 ms`), interruptible via `dismiss_tx` (inactive until `accepted`).
        let settle_rx = {
            let mut inner = self.lock();
            if !owns_caption(&inner, sid, my_gen) {
                return Err(self.interrupted_captions_error(&inner));
            }
            inner.caption.phase = "settling";
            inner.caption.effective_config = Some(effective_config.clone());
            (!self.caption_settle.is_zero()).then(|| {
                let (tx, rx) = oneshot::channel();
                inner.caption.dismiss_tx = Some(tx);
                rx
            })
        };
        if let Some(settle_rx) = settle_rx {
            tokio::select! { _ = tokio::time::sleep(self.caption_settle) => {} _ = settle_rx => {} }
        }
        {
            let mut inner = self.lock();
            if !owns_caption(&inner, sid, my_gen) {
                return Err(self.interrupted_captions_error(&inner));
            }
            inner.caption.dismiss_tx = None;
            inner.caption.accepted = true;
            inner.caption.phase = "active";
            inner.caption.opened_at = Some(Instant::now());
            inner.peer_captions = PeerCaptionsState::KnownSid(sid.to_string());
            if opts.crown_dismiss {
                let (dismiss_tx, dismiss_rx) = oneshot::channel();
                inner.caption.dismiss_tx = Some(dismiss_tx);
                let (weak, expected_sid) = (Arc::downgrade(self), sid.to_string());
                tokio::spawn(async move {
                    if dismiss_rx.await.is_ok() {
                        if let Some(me) = Weak::upgrade(&weak) {
                            let _ = me.close_captions_inner(Some(&expected_sid), Some(my_gen), "crown dismissed", None).await;
                        }
                    }
                });
            }
        }

        Ok(json!({
            "sid": sid, "sent": "start", "acknowledged": true,
            "accepted": true, "effective_config": effective_config,
        }))
    }

    /// Sends `0x13 type=5` text on a confirmed `Captions` session with optional
    /// replacement blank prepend and `clear_after_ms` scheduled clear.
    pub async fn send_caption_text(
        self: &Arc<Self>, sid: Option<&str>, text: &str, translation: Option<&str>,
        is_final: bool, clear_after_ms: Option<u64>, replace: bool,
    ) -> Result<Value, BridgeError> {
        self.require_connected()?;
        let clear_after = clear_after_ms.unwrap_or(0);
        if clear_after > MAX_CLEAR_AFTER_MS {
            return Err(BridgeError::bad_request("clear_after_ms must be between 0 and 600000"));
        }
        let _wire_guard = self.wire_op_lock.lock().await;
        let (active_sid, my_gen, wire_text) = {
            let inner = self.lock();
            let (active, gen) = require_confirmed_captions(&inner, None)?;
            if text.is_empty() { return Err(BridgeError::bad_request("text must not be empty")); }
            if sid.is_some_and(|req| req != active) {
                return Err(BridgeError::conflict("Captions session has changed"));
            }
            let prepend = replace && inner.caption.rendered_once && !text.starts_with(CAPTIONS_BLANK);
            let wire = if prepend { format!("{CAPTIONS_BLANK}{text}") } else { text.to_string() };
            (active, gen, wire)
        };

        let frame = build_captions_text_frame(self.next_sequence(), &active_sid, &wire_text, translation, is_final)?;
        self.send_bounded(frame).await?;

        let mut inner = self.lock();
        inner.cancel_caption_clear_timer();
        let clear_at = if owns_caption(&inner, &active_sid, my_gen) && inner.caption.accepted {
            inner.caption.rendered_once = true;
            if clear_after > 0 {
                let expected_rev = inner.caption.clear_rev;
                let (weak, expected_sid, delay) =
                    (Arc::downgrade(self), active_sid.clone(), self.scale_caption_ms(clear_after));
                inner.caption.clear_timer = Some(tokio::spawn(async move {
                    tokio::time::sleep(delay).await;
                    if let Some(me) = Weak::upgrade(&weak) {
                        me.run_scheduled_caption_clear(&expected_sid, my_gen, expected_rev).await;
                    }
                }));
                Value::from((now_unix_ms() + clear_after) as f64 / 1000.0)
            } else { Value::Null }
        } else { Value::Null };

        Ok(json!({
            "sid": active_sid, "sent": "text", "clear_after_ms": clear_after,
            "clearAt": clear_at, "visible": "unverified",
        }))
    }

    async fn run_scheduled_caption_clear(&self, expected_sid: &str, expected_gen: u64, expected_rev: u64) {
        let _wire_guard = self.wire_op_lock.lock().await;
        {
            let inner = self.lock();
            if !owns_caption(&inner, expected_sid, expected_gen)
                || !inner.caption.accepted
                || inner.caption.clear_rev != expected_rev
                || !self.transport.diagnostics().data_channel_ready
            {
                return;
            }
        }
        if let Ok(frame) = build_captions_clear_frame(self.next_sequence(), expected_sid) {
            if let Err(err) = self.send_bounded(frame).await {
                tracing::warn!("scheduled captions clear failed: {err}");
            }
        }
        let mut inner = self.lock();
        if inner.caption.gen == expected_gen && inner.caption.clear_rev == expected_rev {
            inner.caption.clear_timer = None;
            inner.caption.clear_rev = inner.caption.clear_rev.wrapping_add(1);
            inner.caption.rendered_once = true;
        }
    }

    /// Sends a full-width blank `0x13 type=5` clear frame keeping the session open.
    pub async fn clear_caption_text(&self, sid: Option<&str>) -> Result<Value, BridgeError> {
        self.require_connected()?;
        let _wire_guard = self.wire_op_lock.lock().await;
        let (active_sid, my_gen) = require_confirmed_captions(&self.lock(), sid)?;
        let frame = build_captions_clear_frame(self.next_sequence(), &active_sid)?;
        self.send_bounded(frame).await?;
        let mut inner = self.lock();
        if inner.state == SessionState::Captions(active_sid.clone()) && inner.caption.gen == my_gen {
            inner.cancel_caption_clear_timer();
            inner.caption.rendered_once = true;
        }
        Ok(json!({ "sid": active_sid, "sent": "clear", "session_kept": true, "visible": "unverified" }))
    }

    /// Stops an active `Captions` session (`409` on mismatched `sid`; idempotent if idle).
    pub async fn stop_captions(&self, sid: Option<&str>) -> Result<Value, BridgeError> {
        let _wire_guard = self.wire_op_lock.lock().await;
        let plan = plan_caption_stop(&mut self.lock(), sid, None, true, "captions stopped");
        match plan {
            StopPlan::MismatchedSid => Err(BridgeError::conflict("Captions session has changed")),
            StopPlan::NotActive => Ok(json!({ "sid": sid, "sent": "stop" })),
            StopPlan::ClearedLocal(active) => {
                self.demand_notify.notify_one();
                Ok(json!({ "sid": active, "sent": "stop" }))
            }
            StopPlan::SendExit(active, stop_gen) => {
                self.send_captions_exit_and_finish(&active, stop_gen).await?;
                Ok(json!({ "sid": active, "sent": "stop" }))
            }
        }
    }

    async fn abort_captions_locked(
        &self, expected_sid: Option<&str>, expected_gen: Option<u64>,
        reason: &str, start_guard: Option<&mut CaptionStartGuard>,
    ) -> bool {
        let plan = plan_caption_stop(&mut self.lock(), expected_sid, expected_gen, false, reason);
        match plan {
            StopPlan::NotActive | StopPlan::MismatchedSid => false,
            StopPlan::ClearedLocal(_) => { self.demand_notify.notify_one(); true }
            StopPlan::SendExit(active, stop_gen) => {
                let mut sg = start_guard;
                if let Some(g) = sg.as_deref_mut() { g.aborting_stop_gen = Some(stop_gen); }
                if let Err(err) = self.send_captions_exit_and_finish(&active, stop_gen).await {
                    tracing::warn!("captions exit failed: {err}");
                }
                if let Some(g) = sg { g.aborting_stop_gen = None; }
                true
            }
        }
    }

    async fn close_captions_inner(
        &self, expected_sid: Option<&str>, expected_gen: Option<u64>,
        reason: &str, start_guard: Option<&mut CaptionStartGuard>,
    ) -> bool {
        let _wire_guard = self.wire_op_lock.lock().await;
        self.abort_captions_locked(expected_sid, expected_gen, reason, start_guard).await
    }

    async fn send_captions_exit_and_finish(&self, sid: &str, stop_gen: u64) -> Result<(), BridgeError> {
        let mut guard = CaptionStopGuard { coordinator: self, sid, stop_gen, armed: true };
        let stop_conn_gen = self.lock().coord_generation;
        let res = match build_captions_exit_frame(self.next_sequence(), sid) {
            Ok(frame) => self.send_bounded(frame).await,
            Err(err) => Err(err),
        };
        {
            let mut inner = self.lock();
            finish_caption_stopping(&mut inner, sid, stop_gen);
            if res.is_ok()
                && inner.coord_generation == stop_conn_gen
                && matches!(&inner.peer_captions, PeerCaptionsState::KnownSid(b) if b == sid)
            {
                inner.peer_captions = PeerCaptionsState::Inactive;
                let _ = inner.try_settle_peer_reconciled();
            }
        }
        guard.armed = false;
        self.demand_notify.notify_one();
        res
    }
}

#[cfg(test)]
#[path = "captions_tests.rs"]
mod tests;
