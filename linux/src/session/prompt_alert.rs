// Copyright 2026 OpenRayneo Contributors
// SPDX-License-Identifier: Apache-2.0

//! Daemon-managed `0x17` Live Prompt HUD alert lifecycle, crown dismissal,
//! preemption, and direct `0x17 type=5` text/clear commands.

use super::coordinator::SessionCoordinator;
use super::{AcceptResult, Inner, PromptAlertData, SessionState};
use crate::protocol::messages::{
    build_prompt_clear_frame, build_prompt_start_frame, build_prompt_text_frame,
};
use crate::types::{next_receive_order, now_unix_ms, BridgeError};
use serde_json::{json, Map, Value};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};
use tokio::sync::oneshot;

/// Default Live Prompt alert lifetime in milliseconds (`15 s`).
pub const DEFAULT_PROMPT_ALERT_MS: u64 = 15_000;
/// Minimum allowed Live Prompt alert duration in milliseconds.
pub const MIN_PROMPT_ALERT_MS: u64 = 1_000;
/// Maximum allowed Live Prompt alert duration in milliseconds.
pub const MAX_PROMPT_ALERT_MS: u64 = 60_000;
/// Startup grace window after `0x17 type=5` send before crown input dismisses.
pub const CROWN_DISMISS_GRACE: Duration = Duration::from_millis(300);

const MAX_PROMPT_ACCEPT_TIMEOUT: Duration = Duration::from_millis(2_500);
const MAX_CLEAR_AFTER_MS: u64 = 600_000;
const PROMPT_DEFAULT_LANG: &str = "en-US";

/// Result of a notification request on [`SessionCoordinator`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NotificationOutcome {
    Toast,
    Prompt { sid: String, duration_ms: u64, updated: bool },
    ToastFallback { reason: String },
}

enum PromptAction {
    OpenNew,
    UpdateInPlace,
    Fallback(String),
}

enum StartSendOutcome {
    Sent,
    Cancelled,
    SendFailed(String),
}

enum DisplaySendOutcome {
    Displayed(String),
    Fallback(String),
}

fn require_confirmed_sid(inner: &Inner, requested_sid: Option<&str>) -> Result<String, BridgeError> {
    let active = inner
        .confirmed_0x17_sid()
        .ok_or_else(|| BridgeError::conflict("A confirmed display session is required"))?;
    if requested_sid.is_some_and(|req| req != active) {
        return Err(BridgeError::conflict("Prompt session has changed"));
    }
    Ok(active.to_string())
}

impl SessionCoordinator {
    /// Capped `0x17 type=2` accept wait so prompt fallback finishes well under 4 s.
    pub(crate) fn prompt_accept_wait(&self) -> Duration {
        self.prompt_accept_timeout.min(MAX_PROMPT_ACCEPT_TIMEOUT)
    }

    fn scale_prompt_ms(&self, ms: u64) -> Duration {
        if ms == 0 {
            return Duration::ZERO;
        }
        let nanos = (self.prompt_duration_unit.as_nanos() * u128::from(ms)) / 1_000;
        Duration::from_nanos(u64::try_from(nanos.max(1)).unwrap_or(u64::MAX))
    }

    async fn toast_fallback(
        &self,
        title: &str,
        body: &str,
        source: &Map<String, Value>,
        reason: impl Into<String>,
    ) -> Result<NotificationOutcome, BridgeError> {
        self.post_notification(title, body, source).await?;
        Ok(NotificationOutcome::ToastFallback { reason: reason.into() })
    }

    fn spawn_alert_timer(self: &Arc<Self>, inner: &mut Inner, sid: &str, delay: Duration) {
        inner.clear_timer(false);
        inner.alert.gen = inner.alert.gen.wrapping_add(1);
        let expected_gen = inner.alert.gen;
        let (dismiss_tx, dismiss_rx) = oneshot::channel();
        inner.alert.dismiss_tx = Some(dismiss_tx);
        let weak = Arc::downgrade(self);
        let expected_sid = sid.to_string();
        inner.timer = Some(tokio::spawn(async move {
            tokio::select! {
                _ = tokio::time::sleep(delay) => {
                    if let Some(me) = Weak::upgrade(&weak) {
                        me.close_prompt_alert_inner(Some(&expected_sid), Some(expected_gen), true).await;
                    }
                }
                res = dismiss_rx => {
                    if res.is_ok() {
                        if let Some(me) = Weak::upgrade(&weak) {
                            me.close_prompt_alert_inner(Some(&expected_sid), Some(expected_gen), true).await;
                        }
                    }
                }
            }
        }));
    }

    /// Displays an alert using `0x17` Live Prompt when idle (or updates in place),
    /// falling back to `0x15` toast if busy, rejected, or timed out.
    pub async fn post_prompt_notification(
        self: &Arc<Self>,
        title: &str,
        body: &str,
        duration_ms: Option<u64>,
        source: &Map<String, Value>,
    ) -> Result<NotificationOutcome, BridgeError> {
        self.require_connected()?;
        let duration_ms = duration_ms.unwrap_or(DEFAULT_PROMPT_ALERT_MS);
        if !(MIN_PROMPT_ALERT_MS..=MAX_PROMPT_ALERT_MS).contains(&duration_ms) {
            return Err(BridgeError::bad_request(format!(
                "duration_ms must be between {MIN_PROMPT_ALERT_MS} and {MAX_PROMPT_ALERT_MS}"
            )));
        }
        // Validate `0x17 type=5` payload limit before opening `0x17` or mutating timers.
        build_prompt_text_frame(
            0,
            "00000000-0000-0000-0000-000000000000",
            title,
            Some(body),
            true,
        )?;

        let action = {
            let inner = self.lock();
            match &inner.state {
                SessionState::Idle => PromptAction::OpenNew,
                SessionState::PromptAlert(_) if inner.alert.accepted => PromptAction::UpdateInPlace,
                SessionState::PromptAlert(_) => {
                    PromptAction::Fallback("prompt alert handshake in progress".into())
                }
                SessionState::VirtualMic(_) => PromptAction::Fallback("virtual-mic active".into()),
                SessionState::NativeWakeReady(_) => PromptAction::Fallback("native wake active".into()),
                SessionState::NativeCapturing(_) => {
                    PromptAction::Fallback("native capture active".into())
                }
                SessionState::Captions(_) => PromptAction::Fallback("captions active".into()),
                SessionState::Stopping => PromptAction::Fallback("session stopping".into()),
            }
        };

        match action {
            PromptAction::Fallback(reason) => self.toast_fallback(title, body, source, reason).await,
            PromptAction::UpdateInPlace => {
                self.send_alert_display(None, title, body, duration_ms, source).await
            }
            PromptAction::OpenNew => {
                self.open_new_prompt_alert(title, body, duration_ms, source).await
            }
        }
    }

    async fn open_new_prompt_alert(
        self: &Arc<Self>,
        title: &str,
        body: &str,
        duration_ms: u64,
        source: &Map<String, Value>,
    ) -> Result<NotificationOutcome, BridgeError> {
        let sid = uuid::Uuid::new_v4().to_string();
        let (tx, mut rx) = oneshot::channel();
        let reserved = {
            let mut inner = self.lock();
            if inner.shutting_down {
                return Err(BridgeError::service_unavailable("daemon is shutting down"));
            }
            if inner.handoff_depth > 0 {
                return Err(BridgeError::service_unavailable("Disconnected for handoff"));
            }
            if inner.state != SessionState::Idle {
                None
            } else {
                inner.clear_timer(false);
                inner.cancel_clear_timer();
                let gen = inner.alert.gen.wrapping_add(1);
                let clear_rev = inner.alert.clear_rev;
                inner.state = SessionState::PromptAlert(sid.clone());
                inner.alert = PromptAlertData {
                    sid: Some(sid.clone()),
                    gen,
                    pending: Some((sid.clone(), tx)),
                    clear_rev,
                    ..PromptAlertData::default()
                };
                Some(gen)
            }
        };
        let Some(my_gen) = reserved else {
            return self.toast_fallback(title, body, source, "session became busy").await;
        };

        let start_frame =
            match build_prompt_start_frame(self.next_sequence(), &sid, PROMPT_DEFAULT_LANG) {
                Ok(frame) => frame,
                Err(err) => {
                    self.lock().abort_alert_to_idle(&sid, my_gen, "prompt start build failed");
                    return Err(err);
                }
            };

        let send_outcome = {
            let _wire_guard = self.wire_op_lock.lock().await;
            let still_ours = {
                let mut inner = self.lock();
                let ok = !inner.shutting_down
                    && inner.handoff_depth == 0
                    && inner.state == SessionState::PromptAlert(sid.clone())
                    && inner.alert.gen == my_gen;
                if ok {
                    inner.alert.start_sent = true;
                    inner.alert.min_receive_order = next_receive_order();
                }
                ok
            };
            if !still_ours {
                StartSendOutcome::Cancelled
            } else if let Err(err) = self.send_bounded(start_frame).await {
                self.lock().abort_alert_to_idle(&sid, my_gen, "prompt start send failed");
                StartSendOutcome::SendFailed(err.message)
            } else {
                StartSendOutcome::Sent
            }
        };
        match send_outcome {
            StartSendOutcome::Sent => {}
            StartSendOutcome::Cancelled => {
                return self.cancelled_open_fallback(&mut rx, title, body, source).await;
            }
            StartSendOutcome::SendFailed(reason) => {
                return self.toast_fallback(title, body, source, reason).await;
            }
        }

        let wait = self.prompt_accept_wait();
        match tokio::time::timeout(wait, &mut rx).await {
            Ok(Ok(Ok(1))) => {}
            Ok(Ok(Ok(code))) => {
                {
                    let _wire_guard = self.wire_op_lock.lock().await;
                    self.lock().abort_alert_to_idle(&sid, my_gen, "glasses rejected live prompt");
                }
                return self
                    .toast_fallback(
                        title,
                        body,
                        source,
                        format!("glasses rejected live prompt (code {code})"),
                    )
                    .await;
            }
            Ok(Ok(Err(err))) => {
                if err.status == 503 {
                    return Err(err);
                }
                return self.toast_fallback(title, body, source, err.message).await;
            }
            Ok(Err(_)) => {
                return self.toast_fallback(title, body, source, "prompt start cancelled").await;
            }
            Err(_) => {
                self.close_prompt_alert_inner(Some(&sid), Some(my_gen), false).await;
                return self
                    .toast_fallback(
                        title,
                        body,
                        source,
                        format!("glasses did not accept live prompt within {} ms", wait.as_millis()),
                    )
                    .await;
            }
        }

        self.send_alert_display(Some((&sid, my_gen)), title, body, duration_ms, source)
            .await
    }

    async fn cancelled_open_fallback(
        &self,
        rx: &mut oneshot::Receiver<AcceptResult>,
        title: &str,
        body: &str,
        source: &Map<String, Value>,
    ) -> Result<NotificationOutcome, BridgeError> {
        if let Ok(Err(err)) = rx.try_recv() {
            if err.status == 503 {
                return Err(err);
            }
            return self.toast_fallback(title, body, source, err.message).await;
        }
        self.toast_fallback(title, body, source, "prompt alert preempted before send")
            .await
    }

    /// Sends `0x17 type=5` for initial display (`expected = Some(...)`) or in-place update (`None`).
    pub(super) async fn send_alert_display(
        self: &Arc<Self>,
        expected: Option<(&str, u64)>,
        title: &str,
        body: &str,
        duration_ms: u64,
        source: &Map<String, Value>,
    ) -> Result<NotificationOutcome, BridgeError> {
        let updated = expected.is_none();
        let outcome = {
            let _wire_guard = self.wire_op_lock.lock().await;
            let target = {
                let inner = self.lock();
                match (&inner.state, expected) {
                    (SessionState::PromptAlert(s), Some((exp_sid, exp_gen)))
                        if s == exp_sid && inner.alert.gen == exp_gen =>
                    {
                        Some((s.clone(), exp_gen))
                    }
                    (SessionState::PromptAlert(s), None) if inner.alert.accepted => {
                        Some((s.clone(), inner.alert.gen))
                    }
                    _ => None,
                }
            };
            match target {
                None => DisplaySendOutcome::Fallback("prompt alert closed before display".into()),
                Some((sid, expected_gen)) => {
                    let frame = match build_prompt_text_frame(
                        self.next_sequence(),
                        &sid,
                        title,
                        Some(body),
                        true,
                    ) {
                        Ok(frame) => frame,
                        Err(err) => {
                            if !updated {
                                self.finish_failed_display_locked(&sid, expected_gen).await;
                            }
                            return Err(err);
                        }
                    };
                    if let Err(err) = self.send_bounded(frame).await {
                        self.finish_failed_display_locked(&sid, expected_gen).await;
                        DisplaySendOutcome::Fallback(err.message)
                    } else {
                        let mut inner = self.lock();
                        let valid = inner.state == SessionState::PromptAlert(sid.clone())
                            && inner.alert.gen == expected_gen
                            && (!updated || inner.alert.accepted);
                        if !valid {
                            DisplaySendOutcome::Fallback("prompt alert closed during display".into())
                        } else {
                            inner.cancel_clear_timer();
                            if !updated {
                                inner.alert.accepted = true;
                                inner.alert.opened_at = Some(Instant::now());
                            }
                            // In-place updates keep `opened_at` unchanged so grace does not re-arm.
                            self.spawn_alert_timer(
                                &mut inner,
                                &sid,
                                self.scale_prompt_ms(duration_ms),
                            );
                            DisplaySendOutcome::Displayed(sid)
                        }
                    }
                }
            }
        };
        match outcome {
            DisplaySendOutcome::Displayed(sid) => {
                Ok(NotificationOutcome::Prompt { sid, duration_ms, updated })
            }
            DisplaySendOutcome::Fallback(reason) => {
                self.toast_fallback(title, body, source, reason).await
            }
        }
    }

    async fn finish_failed_display_locked(&self, sid: &str, expected_gen: u64) {
        let stop_gen = {
            let mut inner = self.lock();
            if inner.state != SessionState::PromptAlert(sid.to_string())
                || inner.alert.gen != expected_gen
            {
                return;
            }
            inner.clear_alert_local(false, BridgeError::conflict("prompt text send failed"));
            inner.state = SessionState::Stopping;
            inner.alert.sid = Some(sid.to_string());
            inner.alert.gen
        };
        let _ = self.send_exit_and_finish(sid, stop_gen, None).await;
    }

    async fn send_exit_and_finish(
        &self, sid: &str, stop_gen: u64, deadline: Option<tokio::time::Instant>,
    ) -> Option<BridgeError> {
        struct PromptStopGuard<'a> { coordinator: &'a SessionCoordinator, sid: &'a str, stop_gen: u64, armed: bool }
        impl Drop for PromptStopGuard<'_> {
            fn drop(&mut self) {
                if self.armed { self.coordinator.finish_prompt_stopping(self.sid, self.stop_gen); }
            }
        }
        let mut guard = PromptStopGuard { coordinator: self, sid, stop_gen, armed: true };
        let err = self.send_prompt_exit_until(sid, deadline).await.err();
        if let Some(ref e) = err { tracing::warn!("prompt alert exit failed: {e}"); }
        self.finish_prompt_stopping(sid, stop_gen);
        guard.armed = false;
        err
    }

    fn finish_prompt_stopping(&self, sid: &str, stop_gen: u64) {
        {
            let mut inner = self.lock();
            if inner.state == SessionState::Stopping && inner.alert.sid.as_deref() == Some(sid) && inner.alert.gen == stop_gen {
                inner.had_prior_0x17_on_generation = true;
                inner.state = inner.idle_or_wake();
                inner.alert.sid = None;
            }
        }
        self.demand_notify.notify_one();
    }

    /// Sends `0x17 type=5` prompt text on an active confirmed `VirtualMic` or `PromptAlert`.
    pub async fn send_prompt_text(
        self: &Arc<Self>,
        sid: Option<&str>,
        text: &str,
        translation: Option<&str>,
        is_final: bool,
        clear_after_ms: Option<u64>,
    ) -> Result<Value, BridgeError> {
        self.require_connected()?;
        let _wire_guard = self.wire_op_lock.lock().await;
        let active_sid = {
            let inner = self.lock();
            let active = require_confirmed_sid(&inner, None)?;
            if text.is_empty() {
                return Err(BridgeError::bad_request("text must not be empty"));
            }
            if sid.is_some_and(|req| req != active) {
                return Err(BridgeError::conflict("Prompt session has changed"));
            }
            active
        };
        let clear_after = clear_after_ms.unwrap_or(0);
        if clear_after > MAX_CLEAR_AFTER_MS {
            return Err(BridgeError::bad_request("clear_after_ms must be between 0 and 600000"));
        }

        let frame =
            build_prompt_text_frame(self.next_sequence(), &active_sid, text, translation, is_final)?;
        self.send_bounded(frame).await?;

        let mut inner = self.lock();
        inner.cancel_clear_timer();
        let clear_at = if clear_after > 0 && inner.confirmed_0x17_sid() == Some(active_sid.as_str()) {
            let rev = inner.alert.clear_rev;
            let weak = Arc::downgrade(self);
            let expected_sid = active_sid.clone();
            let delay = self.scale_prompt_ms(clear_after);
            inner.alert.clear_timer = Some(tokio::spawn(async move {
                tokio::time::sleep(delay).await;
                if let Some(me) = Weak::upgrade(&weak) {
                    me.run_scheduled_clear(&expected_sid, rev).await;
                }
            }));
            Value::from((now_unix_ms() + clear_after) as f64 / 1000.0)
        } else {
            Value::Null
        };

        Ok(json!({
            "sid": active_sid,
            "sent": "text",
            "clear_after_ms": clear_after,
            "clearAt": clear_at,
            "visible": "unverified",
        }))
    }

    async fn run_scheduled_clear(&self, expected_sid: &str, expected_rev: u64) {
        let _wire_guard = self.wire_op_lock.lock().await;
        {
            let inner = self.lock();
            if inner.alert.clear_rev != expected_rev
                || inner.confirmed_0x17_sid() != Some(expected_sid)
                || !self.transport.diagnostics().data_channel_ready
            {
                return;
            }
        }
        if let Ok(frame) = build_prompt_clear_frame(self.next_sequence(), expected_sid) {
            if let Err(err) = self.send_bounded(frame).await {
                tracing::warn!("scheduled prompt clear failed: {err}");
            }
        }
        let mut inner = self.lock();
        if inner.alert.clear_rev == expected_rev {
            inner.alert.clear_timer = None;
            inner.alert.clear_rev = inner.alert.clear_rev.wrapping_add(1);
        }
    }

    /// Sends a full-width blank `0x17 type=5` clear frame while keeping the session open.
    pub async fn clear_prompt_text(&self, sid: Option<&str>) -> Result<Value, BridgeError> {
        self.require_connected()?;
        let _wire_guard = self.wire_op_lock.lock().await;
        let active_sid = require_confirmed_sid(&self.lock(), sid)?;
        let frame = build_prompt_clear_frame(self.next_sequence(), &active_sid)?;
        self.send_bounded(frame).await?;
        self.lock().cancel_clear_timer();

        Ok(json!({
            "sid": active_sid,
            "sent": "clear",
            "session_kept": true,
            "visible": "unverified",
        }))
    }

    /// Closes an active `PromptAlert` cleanly under `wire_op_lock`. Returns `true` if closed.
    pub async fn stop_prompt_alert(&self) -> bool { self.close_prompt_alert_inner(None, None, false).await }

    pub(super) async fn preempt_prompt_alert(&self) { let _ = self.close_prompt_alert_inner(None, None, false).await; }

    pub(super) async fn preempt_prompt_alert_if<F: FnOnce(&Inner) -> bool>(&self, check: F) -> bool {
        let _wire_guard = self.wire_op_lock.lock().await;
        if !check(&self.lock()) { return false; }
        let _ = self.close_prompt_alert_locked(None, None, false, None).await;
        true
    }

    async fn close_prompt_alert_inner(&self, expected_sid: Option<&str>, expected_gen: Option<u64>, from_timer: bool) -> bool {
        let _wire_guard = self.wire_op_lock.lock().await;
        self.close_prompt_alert_locked(expected_sid, expected_gen, from_timer, None).await.0
    }

    pub(super) async fn close_prompt_alert_locked(
        &self, expected_sid: Option<&str>, expected_gen: Option<u64>, from_timer: bool,
        deadline: Option<tokio::time::Instant>,
    ) -> (bool, Option<BridgeError>) {
        let stop_target = {
            let mut inner = self.lock();
            match inner.state.clone() {
                SessionState::PromptAlert(sid)
                    if expected_sid.is_none_or(|e| e == sid) && expected_gen.is_none_or(|g| inner.alert.gen == g) =>
                {
                    let start_sent = inner.alert.start_sent;
                    inner.clear_alert_local(from_timer, BridgeError::conflict("prompt alert stopped"));
                    if !start_sent {
                        inner.state = inner.idle_or_wake();
                        drop(inner);
                        self.demand_notify.notify_one();
                        return (true, None);
                    }
                    let stop_gen = inner.alert.gen;
                    inner.state = SessionState::Stopping;
                    inner.alert.sid = Some(sid.clone());
                    Some((sid, stop_gen))
                }
                _ => None,
            }
        };
        let Some((sid, stop_gen)) = stop_target else { return (false, None) };
        let err = self.send_exit_and_finish(&sid, stop_gen, deadline).await;
        (true, err)
    }
}
