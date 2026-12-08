// Copyright 2026 OpenRayneo Contributors
// SPDX-License-Identifier: Apache-2.0

//! Session layer: contention-matrix state, frozen JSON snapshots and pure
//! inbound state transitions. [`coordinator`] drives the transport/audio I/O.
//!
//! Ownership invariants:
//! - `Inner::audio_owner` is the decoder epoch: bumped on every `start_stream` and
//!   every owned `stop_stream`, so a stale start/stop/timer path never matches it.
//! - `Inner::session_audio` is the epoch started by the session currently holding
//!   `state`. `None` while a reserved start has not yet reached the wire.
//! - Every `0x17` / `0x0d` start/stop frame sequence runs under the coordinator's
//!   async `wire_op_lock`, so a stop is never sent before the start it cancels.

pub mod captions;
pub mod coordinator;
pub mod glasses;
mod native;
pub mod native_reply;
pub mod prompt_alert;
mod virtual_mic;
#[cfg(test)]
mod prompt_alert_tests;
#[cfg(test)]
mod race_tests;
#[cfg(test)]
mod tests;

pub use coordinator::SessionCoordinator;
pub use prompt_alert::{
    NotificationOutcome, CROWN_DISMISS_GRACE, DEFAULT_PROMPT_ALERT_MS, MAX_PROMPT_ALERT_MS,
    MIN_PROMPT_ALERT_MS,
};

use crate::protocol::messages::{NATIVE_TYPE_EXIT, NATIVE_TYPE_NEXT_ROUND, NATIVE_TYPE_WAKE};
use crate::types::{now_unix_ms, AudioStatus, BridgeError, RemoteMessage};
use serde_json::{json, Map, Value};
use std::collections::VecDeque;
use std::time::{Duration, Instant};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

/// Native assistant event history cap (matches upstream).
pub const MAX_NATIVE_EVENTS: usize = 64;
const MAX_RETIRED_REPLY_SIDS: usize = 16;

/// Session contention state (see the frozen contention matrix).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum SessionState {
    #[default]
    Idle,
    NativeWakeReady(String),
    VirtualMic(String),
    NativeCapturing(String),
    PromptAlert(String),
    Captions(String),
    Stopping,
}

type AcceptResult = Result<i64, BridgeError>;

#[derive(Default)]
struct VirtualMicData {
    sid: Option<String>,
    start_sent: bool,
    pending: Option<(String, oneshot::Sender<AcceptResult>)>,
    audio_packets: u64,
    last_audio_at: Option<Instant>,
    error: Option<String>,
}

#[derive(Default)]
struct NativeData {
    active: bool,
    wake_id: Option<String>,
    wake: Map<String, Value>,
    capture_id: Option<String>,
    pub(super) capture_gen: u64,
    start_sent: bool,
    audio_packets: u64,
    audio_bytes: u64,
    decoded_seconds: f64,
    error: Option<String>,
    events: VecDeque<Value>,
    sequence: u64,
    pub(super) crown_click_sequence: u64,
    pub(super) crown_click_received_at: Option<f64>,
    pub(super) last_reply_sid: Option<String>,
    last_advanced_sid: Option<String>,
    retired_reply_sids: VecDeque<String>,
    pub(super) vad_active: bool,
}

impl NativeData {
    fn retire_reply_sid(&mut self, sid: String) {
        if let Some(pos) = self.retired_reply_sids.iter().position(|s| s == &sid) {
            self.retired_reply_sids.remove(pos);
        }
        self.retired_reply_sids.push_back(sid);
        while self.retired_reply_sids.len() > MAX_RETIRED_REPLY_SIDS {
            self.retired_reply_sids.pop_front();
        }
    }

    pub(super) fn set_last_reply_sid(&mut self, sid: String) {
        if let Some(prev) = self.last_reply_sid.replace(sid) {
            if self.last_reply_sid.as_deref() != Some(prev.as_str()) {
                self.retire_reply_sid(prev);
            }
        }
    }
}

#[derive(Default)]
struct PromptAlertData {
    sid: Option<String>,
    accepted: bool,
    start_sent: bool,
    gen: u64,
    opened_at: Option<Instant>,
    pending: Option<(String, oneshot::Sender<AcceptResult>)>,
    dismiss_tx: Option<oneshot::Sender<()>>,
    clear_timer: Option<JoinHandle<()>>,
    clear_rev: u64,
}

pub(super) struct LauncherWaiter {
    pub(super) id: u64,
    pub(super) reply_type: u64,
    pub(super) match_cmd: Option<String>,
    pub(super) match_field: Option<&'static str>,
    pub(super) accept_ai_sync: bool,
    pub(super) min_received_order: u64,
    pub(super) tx: oneshot::Sender<Result<Value, BridgeError>>,
}

pub(super) struct UnsettledLauncherReply {
    pub(super) reply_type: u64,
    pub(super) match_cmd: Option<String>,
    pub(super) match_field: Option<&'static str>,
    pub(super) accept_ai_sync: bool,
    pub(super) min_received_order: u64,
    pub(super) expires_at: Instant,
}

#[derive(Default)]
pub(super) struct LauncherStore {
    pub(super) next_waiter_id: u64,
    pub(super) link_epoch: u64,
    pub(super) latest_status: Option<Value>,
    pub(super) latest_settings: Option<Value>,
    pub(super) changes: VecDeque<Value>,
    pub(super) waiters: Vec<LauncherWaiter>,
    pub(super) unsettled: Vec<UnsettledLauncherReply>,
}

pub(super) struct CaptionData {
    pub(super) sid: Option<String>,
    pub(super) phase: &'static str,
    pub(super) accepted: bool,
    pub(super) start_sent: bool,
    pub(super) gen: u64,
    pub(super) opened_at: Option<Instant>,
    pub(super) crown_dismiss: bool,
    pub(super) rendered_once: bool,
    pub(super) effective_config: Option<Value>,
    pub(super) pending_start: Option<(String, oneshot::Sender<AcceptResult>)>,
    pub(super) pending_layout: Option<(String, oneshot::Sender<Result<Value, BridgeError>>)>,
    pub(super) dismiss_tx: Option<oneshot::Sender<()>>,
    pub(super) clear_timer: Option<JoinHandle<()>>,
    pub(super) clear_rev: u64,
}

impl Default for CaptionData {
    fn default() -> Self {
        Self {
            sid: None,
            phase: "idle",
            accepted: false,
            start_sent: false,
            gen: 0,
            opened_at: None,
            crown_dismiss: false,
            rendered_once: false,
            effective_config: None,
            pending_start: None,
            pending_layout: None,
            dismiss_tx: None,
            clear_timer: None,
            clear_rev: 0,
        }
    }
}

#[derive(Default)]
struct Inner {
    state: SessionState,
    pub(super) shutting_down: bool,
    vm: VirtualMicData,
    native: NativeData,
    alert: PromptAlertData,
    launcher: LauncherStore,
    caption: CaptionData,
    timer: Option<JoinHandle<()>>,
    audio_owner: u64,
    session_audio: Option<u64>,
}

fn json_str<'a>(msg: &'a RemoteMessage, key: &str) -> Option<&'a str> {
    msg.json.as_ref().and_then(|j| j.get(key)).and_then(Value::as_str)
}

impl Inner {
    /// Detaches (timer firing itself) or aborts (explicit stop) the auto-stop timer.
    fn clear_timer(&mut self, from_timer: bool) {
        if let Some(handle) = self.timer.take() {
            if !from_timer {
                handle.abort();
            }
        }
    }

    fn cancel_pending(&mut self, err: BridgeError) {
        if let Some((_, tx)) = self.vm.pending.take() {
            let _ = tx.send(Err(err));
        }
    }

    pub(super) fn cancel_clear_timer(&mut self) {
        if let Some(handle) = self.alert.clear_timer.take() {
            handle.abort();
        }
        self.alert.clear_rev = self.alert.clear_rev.wrapping_add(1);
    }

    pub(super) fn clear_alert_local(&mut self, from_timer: bool, err: BridgeError) {
        self.clear_timer(from_timer);
        self.cancel_clear_timer();
        if let Some((_, tx)) = self.alert.pending.take() {
            let _ = tx.send(Err(err));
        }
        self.alert.sid = None;
        self.alert.accepted = false;
        self.alert.start_sent = false;
        self.alert.opened_at = None;
        self.alert.dismiss_tx = None;
        self.alert.gen = self.alert.gen.wrapping_add(1);
    }

    pub(super) fn abort_alert_to_idle(&mut self, sid: &str, expected_gen: u64, reason: &str) {
        if self.state == SessionState::PromptAlert(sid.to_string())
            && self.alert.gen == expected_gen
        {
            self.state = self.idle_or_wake();
            self.clear_alert_local(false, BridgeError::conflict(reason));
        }
    }

    pub(super) fn confirmed_0x17_sid(&self) -> Option<&str> {
        match &self.state {
            SessionState::VirtualMic(sid) if self.vm.start_sent && self.vm.pending.is_none() => {
                Some(sid.as_str())
            }
            SessionState::PromptAlert(sid) if self.alert.accepted => Some(sid.as_str()),
            _ => None,
        }
    }

    fn idle_or_wake(&self) -> SessionState {
        match (&self.native.wake_id, self.native.active) {
            (Some(id), true) => SessionState::NativeWakeReady(id.clone()),
            _ => SessionState::Idle,
        }
    }

    /// Ends a native capture locally (no `rc:2`); returns true if audio must stop.
    fn end_native_capture(&mut self) -> bool {
        if matches!(self.state, SessionState::NativeCapturing(_)) {
            self.state = SessionState::Idle;
            self.native.start_sent = false;
            self.native.capture_gen = self.native.capture_gen.wrapping_add(1);
            self.clear_timer(false);
            return true;
        }
        false
    }

    /// True while a virtual-mic session (running or closing) owns the shared mic.
    fn vm_holds_mic(&self) -> bool {
        match self.state {
            SessionState::VirtualMic(_) => true,
            SessionState::Stopping => self.vm.sid.is_some(),
            _ => false,
        }
    }

    /// Drops the Crown wake so neither the snapshot nor `next_round` can revive it,
    /// while retiring prior reply SIDs so delayed `type=11` frames cannot kill a future wake.
    pub(super) fn invalidate_wake(&mut self) {
        let n = &mut self.native;
        if let Some(sid) = n.last_reply_sid.take() {
            n.retire_reply_sid(sid);
        }
        if let Some(sid) = n.last_advanced_sid.take() {
            n.retire_reply_sid(sid);
        }
        (n.active, n.wake_id, n.wake, n.vad_active) = (false, None, Map::new(), false);
    }

    /// True while the current native assistant round matches `wake_id` and daemon is live.
    pub(super) fn native_turn_matches(&self, wake_id: &str) -> bool {
        !self.shutting_down
            && self.native.active
            && self.native.wake_id.as_deref() == Some(wake_id)
    }

    /// Moves to `NativeWakeReady(id)` unless a virtual-mic, captions, or closing session holds the lock.
    fn offer_wake(&mut self, id: &str) {
        if !matches!(
            self.state,
            SessionState::VirtualMic(_) | SessionState::Captions(_) | SessionState::Stopping
        ) {
            self.state = SessionState::NativeWakeReady(id.to_string());
        }
    }

    pub(super) fn cancel_caption_clear_timer(&mut self) {
        if let Some(handle) = self.caption.clear_timer.take() {
            handle.abort();
        }
        self.caption.clear_rev = self.caption.clear_rev.wrapping_add(1);
    }

    pub(super) fn clear_caption_local(&mut self, err: BridgeError) {
        self.cancel_caption_clear_timer();
        if let Some((_, tx)) = self.caption.pending_start.take() {
            let _ = tx.send(Err(err.clone()));
        }
        if let Some((_, tx)) = self.caption.pending_layout.take() {
            let _ = tx.send(Err(err));
        }
        self.caption.sid = None;
        self.caption.phase = "idle";
        self.caption.accepted = false;
        self.caption.start_sent = false;
        self.caption.opened_at = None;
        self.caption.crown_dismiss = false;
        self.caption.rendered_once = false;
        self.caption.effective_config = None;
        self.caption.dismiss_tx = None;
        self.caption.gen = self.caption.gen.wrapping_add(1);
    }

    pub(super) fn cancel_launcher_waiters(&mut self, err: &BridgeError) {
        self.launcher.link_epoch = self.launcher.link_epoch.wrapping_add(1);
        for waiter in self.launcher.waiters.drain(..) {
            let _ = waiter.tx.send(Err(err.clone()));
        }
        self.launcher.unsettled.clear();
    }

    /// Resets to `Idle`; the caller force-stops the decoder.
    fn connection_lost(&mut self, reason: &str) {
        self.state = SessionState::Idle;
        let err = BridgeError::service_unavailable(format!("glasses connection lost: {reason}"));
        self.cancel_pending(err.clone());
        self.clear_alert_local(false, err.clone());
        self.clear_caption_local(err.clone());
        self.cancel_launcher_waiters(&err);
        self.vm.sid = None;
        self.vm.start_sent = false;
        self.native.start_sent = false;
        self.native.capture_id = None;
        self.native.capture_gen = self.native.capture_gen.wrapping_add(1);
        self.native.vad_active = false;
        self.invalidate_wake();
        self.native.retired_reply_sids.clear();
    }

    /// Glasses `0x17 type=2` start result for the pending sid.
    fn resolve_prompt_start(&mut self, msg: &RemoteMessage) {
        let sid = json_str(msg, "sid");
        let code = msg.json.as_ref().and_then(|j| j.get("code")).and_then(Value::as_i64);
        if matches!(&self.vm.pending, Some((s, _)) if Some(s.as_str()) == sid) {
            if let Some((_, tx)) = self.vm.pending.take() {
                let _ = tx.send(Ok(code.unwrap_or(-1)));
            }
            return;
        }
        if matches!(&self.alert.pending, Some((s, _)) if Some(s.as_str()) == sid) {
            if let Some((_, tx)) = self.alert.pending.take() {
                let _ = tx.send(Ok(code.unwrap_or(-1)));
            }
        }
    }

    /// Glasses `0x17 type=3` exit; returns true if the audio engine must stop.
    fn remote_prompt_exit(&mut self, msg: &RemoteMessage) -> bool {
        let sid = json_str(msg, "sid");
        match &self.state {
            SessionState::VirtualMic(s) if sid.is_none_or(|x| x == s) => {
                self.state = SessionState::Idle;
                self.vm.sid = None;
                self.vm.start_sent = false;
                self.clear_timer(false);
                self.cancel_clear_timer();
                self.cancel_pending(BridgeError::conflict("glasses closed the prompt"));
                true
            }
            SessionState::PromptAlert(s) if sid.is_none_or(|x| x == s) => {
                self.state = SessionState::Idle;
                self.clear_alert_local(false, BridgeError::conflict("glasses closed the prompt"));
                false
            }
            _ => false,
        }
    }

    /// Applies `0x0d` wake / exit / next_round. `None` = ignored, else whether audio must stop.
    fn apply_native_event(&mut self, msg_type: u64, msg: &RemoteMessage) -> Option<bool> {
        if self.shutting_down {
            return None;
        }
        let stop_audio;
        let kind = match msg_type {
            NATIVE_TYPE_WAKE => {
                stop_audio = self.end_native_capture();
                if matches!(self.state, SessionState::PromptAlert(_)) {
                    self.state = SessionState::Idle;
                    self.clear_alert_local(
                        false,
                        BridgeError::conflict("preempted by native assistant wake"),
                    );
                }
                if matches!(self.state, SessionState::Captions(_)) {
                    self.state = SessionState::Idle;
                    self.clear_caption_local(BridgeError::conflict(
                        "preempted by native assistant wake",
                    ));
                }
                let id = uuid::Uuid::new_v4().to_string();
                let wake = msg.json.as_ref().and_then(Value::as_object).cloned().unwrap_or_default();
                let can_activate = !self.vm_holds_mic();
                let n = &mut self.native;
                (n.active, n.wake_id, n.wake, n.error) = (can_activate, Some(id.clone()), wake, None);
                (n.audio_packets, n.audio_bytes, n.decoded_seconds) = (0, 0, 0.0);
                if let Some(prev) = n.last_reply_sid.take() {
                    n.retire_reply_sid(prev);
                }
                if let Some(prev) = n.last_advanced_sid.take() {
                    n.retire_reply_sid(prev);
                }
                n.vad_active = false;
                if can_activate {
                    self.offer_wake(&id);
                }
                "wake"
            }
            NATIVE_TYPE_EXIT => {
                stop_audio = self.end_native_capture();
                self.native.active = false;
                self.native.vad_active = false;
                if matches!(self.state, SessionState::NativeWakeReady(_)) {
                    self.state = SessionState::Idle;
                }
                "exit"
            }
            NATIVE_TYPE_NEXT_ROUND => {
                if !self.native.active {
                    return None;
                }
                if let Some(sid) = json_str(msg, "sid").filter(|s| !s.is_empty()) {
                    if self.native.last_reply_sid.as_deref().is_some_and(|last| last != sid)
                        || self.native.last_advanced_sid.as_deref() == Some(sid)
                        || (self.native.last_reply_sid.is_none()
                            && self.native.retired_reply_sids.iter().any(|s| s == sid))
                    {
                        return None;
                    }
                    self.native.last_advanced_sid = Some(sid.to_string());
                }
                stop_audio = self.end_native_capture();
                let id = uuid::Uuid::new_v4().to_string();
                self.native.wake_id = Some(id.clone());
                self.native.vad_active = false;
                self.offer_wake(&id);
                "next_round"
            }
            _ => return None,
        };
        let received_ms = if msg.received_at_ms == 0 { now_unix_ms() } else { msg.received_at_ms };
        let n = &mut self.native;
        n.sequence += 1;
        n.events.push_back(json!({
            "sequence": n.sequence,
            "kind": kind,
            "wakeID": n.wake_id,
            "receivedAt": received_ms as f64 / 1000.0,
            "body": msg.json,
        }));
        while n.events.len() > MAX_NATIVE_EVENTS {
            n.events.pop_front();
        }
        Some(stop_audio)
    }

    /// `GET /v1/assistant/native` (frozen schema, `NativeAssistantController.swift:91-95`).
    fn native_json(&self) -> Value {
        let n = &self.native;
        json!({
            "active": n.active,
            "capturing": matches!(self.state, SessionState::NativeCapturing(_)),
            "wakeID": n.wake_id,
            "wake": n.wake,
            "captureID": n.capture_id,
            "audioPackets": n.audio_packets,
            "audioBytes": n.audio_bytes,
            "decodedSeconds": n.decoded_seconds,
            "error": n.error,
            "events": n.events,
            "sequence": n.sequence,
            "crownClickSequence": n.crown_click_sequence,
            "crownClickReceivedAt": n.crown_click_received_at,
            "lastReplySID": n.last_reply_sid,
            "officialCloudEnabled": false,
        })
    }

    /// `GET /v1/virtual-mic` (frozen schema, `SpeechController.swift:505-531` subset).
    fn virtual_mic_json(&self, audio: AudioStatus, connected: bool) -> Value {
        let vm = &self.vm;
        let running = matches!(self.state, SessionState::VirtualMic(_));
        let stale = vm.last_audio_at.is_none_or(|t| t.elapsed() > Duration::from_secs(10));
        let audio_state = match () {
            _ if !running => "stopped",
            _ if !connected => "disconnected",
            _ if vm.audio_packets == 0 || vm.error.is_some() || stale => "waiting",
            _ => "receiving",
        };
        let channels = serde_json::to_value(&audio.channels).unwrap_or_else(|_| json!([]));
        let (decoded, errors, rms, audio_error) = if running {
            (audio.decoded_seconds, audio.decode_errors, audio.audio_rms, audio.error)
        } else if vm.audio_packets > 0 {
            (audio.decoded_seconds, audio.decode_errors, 0.0, None)
        } else {
            (0.0, 0, 0.0, None)
        };
        json!({
            "running": running,
            "audioState": audio_state,
            "source": "glasses",
            "engine": "virtual-microphone",
            "stopping": self.state == SessionState::Stopping && vm.sid.is_some(),
            "sid": vm.sid,
            "audioPackets": vm.audio_packets,
            "decodedSeconds": decoded,
            "decodeErrors": errors,
            "audioRMS": rms,
            "recording": Value::Null,
            "virtualMicrophone": channels.get(0).cloned().unwrap_or(Value::Null),
            "virtualMicrophones": channels,
            "error": vm.error.clone().or(audio_error),
        })
    }
}
