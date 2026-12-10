// Copyright 2026 OpenRayneo Contributors
// SPDX-License-Identifier: Apache-2.0

//! Session layer: contention-matrix state, frozen JSON snapshots, and pure
//! inbound `0x17` state transitions. [`coordinator`] drives transport/audio I/O,
//! [`virtual_mic`] owns the `0x17` lifecycle, and [`mic_demand`] drives
//! on-demand activation and peer reconciliation.

pub mod captions;
pub mod coordinator;
pub mod glasses;
pub mod mic_demand;
mod native;
pub mod native_reply;
pub mod prompt_alert;
mod virtual_mic;
#[cfg(test)]
mod mic_demand_tests;
#[cfg(test)]
mod prompt_alert_tests;
#[cfg(test)]
mod race_tests;
#[cfg(test)]
mod tests;

pub use coordinator::SessionCoordinator;
pub use mic_demand::{MicModePatch, SHUTDOWN_BUDGET};
pub use prompt_alert::{
    NotificationOutcome, CROWN_DISMISS_GRACE, DEFAULT_PROMPT_ALERT_MS, MAX_PROMPT_ALERT_MS,
    MIN_PROMPT_ALERT_MS,
};

use crate::protocol::messages::{PROMPT_TYPE_AUDIO, PROMPT_TYPE_EXIT, PROMPT_TYPE_RESULT};
use crate::types::{
    AudioEngine, AudioStatus, BridgeError, ConsumerSnapshot, MicModeConfig, RemoteMessage,
    VirtualAudioDeviceInfo, VirtualMicChannelStatus,
};
use glasses::LauncherStore;
use mic_demand::{
    apply_prompt_status_locked, is_0x17_close_reason, json_i64, DeferredAction, PeerCaptionsState,
    PeerState, VmOutcome, PROMPT_TYPE_STATUS,
};
use native::NativeData;
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

/// Native assistant event history cap (matches upstream).
pub const MAX_NATIVE_EVENTS: usize = 64;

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

pub(super) type AcceptResult = Result<i64, BridgeError>;

#[derive(Default)]
pub(super) enum StopResultSlot { #[default] Empty, PendingBase(Value), Finalized(u16, Value) }

pub(super) struct VirtualMicData {
    pub(super) sid: Option<String>,
    pub(super) language: String,
    pub(super) reservation_id: u64,
    pub(super) ownership_rev: u64,
    pub(super) connection_generation: u64,
    pub(super) demand_owned: bool,
    pub(super) audio_armed: bool,
    pub(super) wire_submitted: bool,
    pub(super) accepted: bool,
    pub(super) outcome: VmOutcome,
    pub(super) min_receive_order: u64,
    pub(super) type2_accept_order: Option<u64>,
    pub(super) audio_owner_id: Option<u64>,
    pub(super) pending: Option<(String, oneshot::Sender<AcceptResult>)>,
    pub(super) stop_result_slot: Arc<Mutex<StopResultSlot>>,
    pub(super) audio_packets: u64,
    pub(super) last_audio_at: Option<Instant>,
    pub(super) error: Option<String>,
}

impl Default for VirtualMicData {
    fn default() -> Self {
        Self {
            sid: None, language: "en-US".to_string(), reservation_id: 0, ownership_rev: 0,
            connection_generation: 0, demand_owned: false, audio_armed: false,
            wire_submitted: false, accepted: false, outcome: VmOutcome::Pending,
            min_receive_order: 0, type2_accept_order: None, audio_owner_id: None, pending: None,
            stop_result_slot: Arc::new(Mutex::new(StopResultSlot::Empty)), audio_packets: 0,
            last_audio_at: None, error: None,
        }
    }
}

impl VirtualMicData {
    pub(super) fn is_accepted(&self) -> bool {
        self.accepted && self.outcome == VmOutcome::Accepted
    }
}

#[derive(Default)]
pub(super) struct PromptAlertData {
    pub(super) sid: Option<String>,
    pub(super) accepted: bool,
    pub(super) start_sent: bool,
    pub(super) gen: u64,
    pub(super) min_receive_order: u64,
    pub(super) opened_at: Option<Instant>,
    pub(super) pending: Option<(String, oneshot::Sender<AcceptResult>)>,
    pub(super) dismiss_tx: Option<oneshot::Sender<()>>,
    pub(super) clear_timer: Option<JoinHandle<()>>,
    pub(super) clear_rev: u64,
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
            sid: None, phase: "idle", accepted: false, start_sent: false, gen: 0,
            opened_at: None, crown_dismiss: false, rendered_once: false, effective_config: None,
            pending_start: None, pending_layout: None, dismiss_tx: None, clear_timer: None,
            clear_rev: 0,
        }
    }
}

#[derive(Default)]
pub(super) struct Inner {
    pub(super) state: SessionState,
    pub(super) shutting_down: bool,
    pub(super) handoff_depth: usize,
    pub(super) coord_ready: bool,
    pub(super) coord_generation: u64,
    pub(super) peer_state: PeerState,
    pub(super) peer_captions: PeerCaptionsState,
    pub(super) mic_config: MicModeConfig,
    pub(super) config_rev: u64,
    pub(super) debounce_gen: u64,
    pub(super) grace_gen: u64,
    pub(super) suppressed_at: Option<(u64, u64)>,
    pub(super) cooldown_until: Option<Instant>,
    pub(super) had_prior_0x17_on_generation: bool,
    pub(super) next_reservation_id: u64,
    pub(super) next_replacement_token: u64,
    pub(super) replacement_token: Option<u64>,
    pub(super) replacement_cancelled: bool,
    pub(super) last_vm_terminal_json: Option<Value>,
    pub(super) last_vm_terminal_res_id: u64,
    pub(super) last_foreign_exit_sent: Option<(u64, String)>,
    pub(super) vm: VirtualMicData,
    pub(super) native: NativeData,
    pub(super) alert: PromptAlertData,
    pub(super) launcher: LauncherStore,
    pub(super) caption: CaptionData,
    pub(super) timer: Option<JoinHandle<()>>,
    pub(super) audio_owner: u64,
    pub(super) session_audio: Option<u64>,
}

pub(super) fn json_str<'a>(msg: &'a RemoteMessage, key: &str) -> Option<&'a str> {
    msg.json.as_ref().and_then(|j| j.get(key)).and_then(Value::as_str)
}

fn stopped_channels_from_devices(devices: &[VirtualAudioDeviceInfo]) -> Vec<VirtualMicChannelStatus> {
    devices
        .iter()
        .enumerate()
        .map(|(i, dev)| VirtualMicChannelStatus {
            device_uid: dev.uid.clone(), device_name: dev.name.clone(), channel: (i + 1) as u8,
            sample_rate: 48_000, running: false, buffered_seconds: 0.0, dropped_frames: 0,
            underrun_frames: 0, rms: 0.0, error: None,
        })
        .collect()
}

/// Builds a stopped 14-key POST JSON directly from `devices` without touching
/// any live `Mono48k` native capture state.
pub(super) fn stopped_vm_json_from_devices(devices: &[VirtualAudioDeviceInfo]) -> Value {
    let ch_val = serde_json::to_value(stopped_channels_from_devices(devices))
        .unwrap_or_else(|_| json!([]));
    json!({
        "running": false, "audioState": "stopped", "source": "glasses",
        "engine": "virtual-microphone", "stopping": false, "sid": Value::Null,
        "audioPackets": 0, "decodedSeconds": 0.0, "decodeErrors": 0, "audioRMS": 0.0,
        "recording": Value::Null,
        "virtualMicrophone": ch_val.get(0).cloned().unwrap_or(Value::Null),
        "virtualMicrophones": ch_val, "error": Value::Null,
    })
}

fn build_vm_terminal_json(vm: &VirtualMicData, mut audio: AudioStatus, devices: &[VirtualAudioDeviceInfo]) -> Value {
    if audio.channels.is_empty() && !devices.is_empty() {
        audio.channels = stopped_channels_from_devices(devices);
    } else {
        for ch in &mut audio.channels {
            ch.running = false; ch.buffered_seconds = 0.0; ch.rms = 0.0; ch.error = None;
        }
    }
    let ch_val = serde_json::to_value(&audio.channels).unwrap_or_else(|_| json!([]));
    let (decoded, errors) = if vm.audio_packets > 0 { (audio.decoded_seconds, audio.decode_errors) } else { (0.0, 0) };
    json!({
        "running": false, "audioState": "stopped", "source": "glasses",
        "engine": "virtual-microphone", "stopping": false, "sid": Value::Null,
        "audioPackets": vm.audio_packets, "decodedSeconds": decoded,
        "decodeErrors": errors, "audioRMS": 0.0, "recording": Value::Null,
        "virtualMicrophone": ch_val.get(0).cloned().unwrap_or(Value::Null),
        "virtualMicrophones": ch_val, "error": vm.error,
    })
}

/// Captures audio counters on link loss while an admitted stop is still in flight,
/// deferring immutable finalization to the stop's single publish path.
pub(super) fn capture_vm_stop_base(inner: &mut Inner, audio: AudioStatus, devices: &[VirtualAudioDeviceInfo]) {
    let base = build_vm_terminal_json(&inner.vm, audio, devices);
    if inner.vm.reservation_id >= inner.last_vm_terminal_res_id {
        inner.last_vm_terminal_json = Some(base.clone());
        inner.last_vm_terminal_res_id = inner.vm.reservation_id;
    }
    let mut slot = inner.vm.stop_result_slot.lock().expect("vm stop slot lock");
    if matches!(*slot, StopResultSlot::Empty) {
        *slot = StopResultSlot::PendingBase(base);
    }
}

/// Freezes the exact 14-key stopped virtual-mic JSON ONCE into BOTH `vm.stop_result_slot`
/// (paired with its HTTP outcome code) and `inner.last_vm_terminal_json` under `inner`.
pub(super) fn freeze_vm_terminal_status(inner: &mut Inner, audio: AudioStatus, devices: &[VirtualAudioDeviceInfo]) {
    freeze_vm_terminal_status_with_code(inner, audio, devices, 200);
}

pub(super) fn freeze_vm_terminal_status_with_code(
    inner: &mut Inner, audio: AudioStatus, devices: &[VirtualAudioDeviceInfo], http_status: u16,
) {
    let frozen = build_vm_terminal_json(&inner.vm, audio, devices);
    let (res_id, slot_arc) = (inner.vm.reservation_id, Arc::clone(&inner.vm.stop_result_slot));
    let mut slot = slot_arc.lock().expect("vm stop slot lock");
    if matches!(*slot, StopResultSlot::Finalized(..)) { return; }
    *slot = StopResultSlot::Finalized(http_status, frozen.clone());
    if res_id >= inner.last_vm_terminal_res_id {
        inner.last_vm_terminal_json = Some(frozen);
        inner.last_vm_terminal_res_id = res_id;
    }
}

/// Finalizes an admitted stop whose VM was already reset by concurrent link loss,
/// publishing the exact same immutable terminal body to `slot_arc` and `last_vm_terminal_json`.
pub(super) fn finalize_vm_stop_after_loss(
    inner: &mut Inner, slot_arc: &Arc<Mutex<StopResultSlot>>, res_id: u64,
    devices: &[VirtualAudioDeviceInfo], send_err: Option<&BridgeError>,
) {
    let http_status = if send_err.is_some_and(|e| e.status == 504) { 504 } else { 200 };
    let mut slot = slot_arc.lock().expect("vm stop slot lock");
    let mut frozen = match std::mem::take(&mut *slot) {
        StopResultSlot::PendingBase(base) => base,
        StopResultSlot::Empty => stopped_vm_json_from_devices(devices),
        StopResultSlot::Finalized(st, body) => { *slot = StopResultSlot::Finalized(st, body); return; }
    };
    if let Some(err) = send_err {
        if frozen["error"].is_null() { frozen["error"] = json!(err.message); }
    }
    *slot = StopResultSlot::Finalized(http_status, frozen.clone());
    if res_id >= inner.last_vm_terminal_res_id {
        inner.last_vm_terminal_json = Some(frozen);
        inner.last_vm_terminal_res_id = res_id;
    }
}

/// Pure `&mut Inner` reducer for inbound `0x17` frames (`type=2/3/4/11`).
pub(super) fn apply_prompt_inbound_locked(
    inner: &mut Inner,
    generation: u64,
    msg: &RemoteMessage,
    snap: ConsumerSnapshot,
    audio: &dyn AudioEngine,
    deferred: &mut Vec<DeferredAction>,
) {
    match msg.message_type {
        Some(PROMPT_TYPE_RESULT) => {
            let sid = json_str(msg, "sid");
            let code = json_i64(msg, "code").unwrap_or(-1);
            if matches!(&inner.vm.pending, Some((s, _)) if Some(s.as_str()) == sid) {
                if code == 1 { inner.vm.type2_accept_order = Some(msg.received_order); }
                if let Some((_, tx)) = inner.vm.pending.take() { let _ = tx.send(Ok(code)); }
                return;
            }
            if matches!(&inner.alert.pending, Some((s, _)) if Some(s.as_str()) == sid) {
                if let Some((_, tx)) = inner.alert.pending.take() { let _ = tx.send(Ok(code)); }
            }
        }
        Some(PROMPT_TYPE_AUDIO) => {
            let Some(data) = msg.audio_data.as_deref() else { return };
            let SessionState::VirtualMic(my_sid) = &inner.state else { return };
            if !inner.vm.audio_armed || msg.received_order < inner.vm.min_receive_order { return; }
            let sid = json_str(msg, "sid").filter(|s| !s.is_empty());
            let sid_ok = match sid {
                Some(s) => s == my_sid,
                None => !inner.had_prior_0x17_on_generation
                    || inner.vm.type2_accept_order.is_some_and(|t2| msg.received_order > t2),
            };
            if !sid_ok { return; }
            let Some(expected_owner) = inner.vm.audio_owner_id.filter(|o| inner.session_audio == Some(*o)) else {
                return;
            };
            inner.vm.audio_packets += 1;
            inner.vm.last_audio_at = Some(Instant::now());
            deferred.push(DeferredAction::PushVmAudio { expected_owner, data: data.to_vec() });
        }
        Some(PROMPT_TYPE_EXIT) => {
            if !is_0x17_close_reason(json_i64(msg, "reason_code")) { return; }
            let sid = json_str(msg, "sid").filter(|s| !s.is_empty());
            match &inner.peer_state {
                PeerState::BusyPrompt(Some(f)) if sid == Some(f.as_str()) => {
                    inner.peer_state = PeerState::Reconciled;
                    deferred.push(DeferredAction::WakeDemand);
                }
                PeerState::BusyPrompt(None) if sid.is_none() => {
                    inner.peer_state = PeerState::Reconciled;
                    deferred.push(DeferredAction::WakeDemand);
                }
                _ => {}
            }
            match inner.state.clone() {
                SessionState::VirtualMic(active_sid) => {
                    if msg.received_order < inner.vm.min_receive_order { return; }
                    let (matched, explicit_sid) = match sid {
                        Some(s) if s == active_sid => (true, true),
                        None if !inner.had_prior_0x17_on_generation => (true, false),
                        _ => (false, false),
                    };
                    if !matched { return; }
                    if explicit_sid && inner.vm.is_accepted() {
                        inner.apply_user_dismissal_downgrade(snap);
                    }
                    if inner.vm.wire_submitted { inner.had_prior_0x17_on_generation = true; }
                    let expected_owner = inner.detach_session_audio_owner();
                    if inner.vm.outcome == VmOutcome::Pending {
                        inner.vm.outcome = VmOutcome::Failed(BridgeError::conflict("glasses closed the prompt"));
                    }
                    inner.clear_timer(false);
                    inner.cancel_pending(BridgeError::conflict("glasses closed the prompt"));
                    inner.finalize_vm_idle(audio.status(), &audio.devices());
                    if let Some(expected_owner) = expected_owner {
                        deferred.push(DeferredAction::ReleaseAudio { expected_owner });
                    }
                    deferred.push(DeferredAction::WakeDemand);
                }
                SessionState::PromptAlert(active_sid) => {
                    if msg.received_order < inner.alert.min_receive_order { return; }
                    let matched = match sid {
                        Some(s) => s == active_sid,
                        None => !inner.had_prior_0x17_on_generation,
                    };
                    if !matched { return; }
                    if inner.alert.start_sent { inner.had_prior_0x17_on_generation = true; }
                    inner.state = inner.idle_or_wake();
                    inner.clear_alert_local(false, BridgeError::conflict("glasses closed the prompt"));
                    deferred.push(DeferredAction::WakeDemand);
                }
                _ => {}
            }
        }
        Some(PROMPT_TYPE_STATUS) => apply_prompt_status_locked(inner, generation, msg, deferred),
        _ => {}
    }
}

impl Inner {
    pub(super) fn clear_timer(&mut self, from_timer: bool) {
        if let Some(handle) = self.timer.take() {
            if !from_timer { handle.abort(); }
        }
    }

    pub(super) fn cancel_pending(&mut self, err: BridgeError) {
        if let Some((_, tx)) = self.vm.pending.take() { let _ = tx.send(Err(err)); }
    }

    pub(super) fn detach_session_audio_owner(&mut self) -> Option<u64> {
        let owner = self.session_audio.take()?;
        if self.audio_owner == owner { self.audio_owner += 1; }
        Some(owner)
    }

    /// Freezes terminal VM JSON and resets active VM flags to `Idle`.
    pub(super) fn finalize_vm_idle(&mut self, audio: AudioStatus, devices: &[VirtualAudioDeviceInfo]) {
        self.finalize_vm_idle_with_code(audio, devices, 200);
    }

    pub(super) fn finalize_vm_idle_with_code(
        &mut self, audio: AudioStatus, devices: &[VirtualAudioDeviceInfo], http_status: u16,
    ) {
        freeze_vm_terminal_status_with_code(self, audio, devices, http_status);
        self.cancel_clear_timer();
        self.state = SessionState::Idle;
        self.vm.sid = None;
        self.vm.audio_armed = false;
        self.vm.wire_submitted = false;
        self.vm.accepted = false;
        self.vm.demand_owned = false;
        self.vm.audio_owner_id = None;
    }

    pub(super) fn cancel_clear_timer(&mut self) {
        if let Some(handle) = self.alert.clear_timer.take() { handle.abort(); }
        self.alert.clear_rev = self.alert.clear_rev.wrapping_add(1);
    }

    pub(super) fn clear_alert_local(&mut self, from_timer: bool, err: BridgeError) {
        self.clear_timer(from_timer);
        self.cancel_clear_timer();
        if let Some((_, tx)) = self.alert.pending.take() { let _ = tx.send(Err(err)); }
        self.alert.sid = None;
        self.alert.accepted = false;
        self.alert.start_sent = false;
        self.alert.min_receive_order = 0;
        self.alert.opened_at = None;
        self.alert.dismiss_tx = None;
        self.alert.gen = self.alert.gen.wrapping_add(1);
    }

    pub(super) fn abort_alert_to_idle(&mut self, sid: &str, expected_gen: u64, reason: &str) {
        if self.state == SessionState::PromptAlert(sid.to_string()) && self.alert.gen == expected_gen {
            if self.alert.start_sent { self.had_prior_0x17_on_generation = true; }
            self.state = self.idle_or_wake();
            self.clear_alert_local(false, BridgeError::conflict(reason));
        }
    }

    pub(super) fn confirmed_0x17_sid(&self) -> Option<&str> {
        match &self.state {
            SessionState::VirtualMic(sid) if self.vm.is_accepted() => Some(sid.as_str()),
            SessionState::PromptAlert(sid) if self.alert.accepted => Some(sid.as_str()),
            _ => None,
        }
    }

    pub(super) fn idle_or_wake(&self) -> SessionState {
        match (&self.native.wake_id, self.native.active) {
            (Some(id), true) => SessionState::NativeWakeReady(id.clone()),
            _ => SessionState::Idle,
        }
    }

    pub(super) fn vm_holds_mic(&self) -> bool {
        matches!(self.state, SessionState::VirtualMic(_))
            || (self.state == SessionState::Stopping && self.vm.sid.is_some())
    }

    pub(super) fn cancel_caption_clear_timer(&mut self) {
        if let Some(handle) = self.caption.clear_timer.take() { handle.abort(); }
        self.caption.clear_rev = self.caption.clear_rev.wrapping_add(1);
    }

    pub(super) fn clear_caption_local(&mut self, err: BridgeError) {
        self.cancel_caption_clear_timer();
        if let Some((_, tx)) = self.caption.pending_start.take() { let _ = tx.send(Err(err.clone())); }
        if let Some((_, tx)) = self.caption.pending_layout.take() { let _ = tx.send(Err(err)); }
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

    /// Resets session state on link loss (caller stops audio and freezes VM terminal JSON first).
    pub(super) fn reset_on_connection_lost(&mut self, reason: &str) {
        self.state = SessionState::Idle;
        self.coord_ready = false;
        self.peer_state = PeerState::Disconnected;
        self.peer_captions = PeerCaptionsState::Inactive;
        self.had_prior_0x17_on_generation = false;
        self.last_foreign_exit_sent = None;
        if self.replacement_token.is_some() { self.replacement_cancelled = true; }
        let err = BridgeError::service_unavailable(format!("glasses connection lost: {reason}"));
        if self.vm.outcome == VmOutcome::Pending { self.vm.outcome = VmOutcome::Failed(err.clone()); }
        self.cancel_pending(err.clone());
        self.clear_alert_local(false, err.clone());
        self.clear_caption_local(err.clone());
        self.cancel_launcher_waiters(&err);
        self.vm.sid = None;
        self.vm.audio_armed = false;
        self.vm.wire_submitted = false;
        self.vm.accepted = false;
        self.vm.demand_owned = false;
        self.vm.audio_owner_id = None;
        self.native.start_sent = false;
        self.native.capture_id = None;
        self.native.capture_gen = self.native.capture_gen.wrapping_add(1);
        self.native.vad_active = false;
        self.invalidate_wake();
        self.native.retired_reply_sids.clear();
    }

    /// Exact 8-key `GET/POST /v1/virtual-mic/mode` payload.
    pub(super) fn mic_mode_json(&self, active_consumers: usize) -> Value {
        let running = matches!(self.state, SessionState::VirtualMic(_));
        json!({
            "demandMode": self.mic_config.demand_mode.as_str(),
            "sourceMode": self.mic_config.source_mode.as_str(),
            "startDebounceMs": self.mic_config.start_debounce_ms,
            "stopGraceMs": self.mic_config.stop_grace_ms,
            "preemptCaptions": self.mic_config.preempt_captions,
            "activeConsumers": active_consumers,
            "demandOwned": running && self.vm.demand_owned,
            "running": running,
        })
    }

    /// Exact 14-key POST virtual-mic payload (strictly omits the 4 GET-only mode keys).
    pub(super) fn virtual_mic_post_json(&self, audio: AudioStatus, connected: bool) -> Value {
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
            "running": running, "audioState": audio_state, "source": "glasses",
            "engine": "virtual-microphone",
            "stopping": self.state == SessionState::Stopping && vm.sid.is_some(),
            "sid": vm.sid, "audioPackets": vm.audio_packets, "decodedSeconds": decoded,
            "decodeErrors": errors, "audioRMS": rms, "recording": Value::Null,
            "virtualMicrophone": channels.get(0).cloned().unwrap_or(Value::Null),
            "virtualMicrophones": channels, "error": vm.error.clone().or(audio_error),
        })
    }

    /// Exact 18-key `GET /v1/virtual-mic` payload (14 base keys + 4 mode keys).
    pub(super) fn virtual_mic_get_json(&self, audio: AudioStatus, connected: bool, active_consumers: usize) -> Value {
        let mut obj = self.virtual_mic_post_json(audio, connected);
        let running = matches!(self.state, SessionState::VirtualMic(_));
        if let Some(map) = obj.as_object_mut() {
            map.insert("demandMode".into(), json!(self.mic_config.demand_mode.as_str()));
            map.insert("sourceMode".into(), json!(self.mic_config.source_mode.as_str()));
            map.insert("activeConsumers".into(), json!(active_consumers));
            map.insert("demandOwned".into(), json!(running && self.vm.demand_owned));
        }
        obj
    }
}
