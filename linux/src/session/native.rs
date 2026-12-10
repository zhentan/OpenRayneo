// Copyright 2026 OpenRayneo Contributors
// SPDX-License-Identifier: Apache-2.0

//! `0x0d` native-assistant capture lifecycle and inbound routing on [`SessionCoordinator`].

use super::coordinator::{SessionCoordinator, NATIVE_TYPE_STATE};
use super::mic_demand::DeferredAction;
use super::{json_str, Inner, SessionState, MAX_NATIVE_EVENTS};
use crate::protocol::messages::{
    NATIVE_TYPE_AUDIO, NATIVE_TYPE_CONTROL, NATIVE_TYPE_EXIT, NATIVE_TYPE_NEXT_ROUND,
    NATIVE_TYPE_WAKE,
};
use crate::types::{now_unix_ms, AudioMode, BridgeError, RemoteMessage};
use serde_json::{json, Map, Value};
use std::collections::VecDeque;
use std::sync::{Arc, Weak};

const MAX_RETIRED_REPLY_SIDS: usize = 16;

#[derive(Default)]
pub(crate) struct NativeData {
    pub(super) active: bool,
    pub(super) wake_id: Option<String>,
    pub(super) wake: Map<String, Value>,
    pub(super) capture_id: Option<String>,
    pub(super) capture_gen: u64,
    pub(super) start_sent: bool,
    pub(super) audio_packets: u64,
    pub(super) audio_bytes: u64,
    pub(super) decoded_seconds: f64,
    pub(super) error: Option<String>,
    pub(super) events: VecDeque<Value>,
    pub(super) sequence: u64,
    pub(super) crown_click_sequence: u64,
    pub(super) crown_click_received_at: Option<f64>,
    pub(super) last_reply_sid: Option<String>,
    pub(super) last_advanced_sid: Option<String>,
    pub(super) retired_reply_sids: VecDeque<String>,
    pub(super) vad_active: bool,
}

impl NativeData {
    pub(super) fn retire_reply_sid(&mut self, sid: String) {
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

struct NativeStartGuard<'a> {
    coordinator: Arc<SessionCoordinator>,
    id: String,
    capture_gen: u64,
    owner_id: Option<u64>,
    control_sent: bool,
    _wire_guard: Option<tokio::sync::MutexGuard<'a, ()>>,
    armed: bool,
}

impl NativeStartGuard<'_> {
    fn rollback(&mut self, inner: &mut Inner, err_msg: Option<&str>) {
        if !self.armed {
            return;
        }
        self.armed = false;
        let owns_reservation = inner.state == SessionState::NativeCapturing(self.id.clone())
            && inner.native.capture_gen == self.capture_gen;
        let owns_audio = self.owner_id.is_some_and(|owner| inner.audio_owner == owner);
        if let Some(owner) = self.owner_id {
            self.coordinator.release_audio(inner, owner);
        }
        if owns_reservation || owns_audio {
            if let Some(msg) = err_msg {
                inner.native.error = Some(msg.to_string());
            }
            if owns_reservation {
                inner.native.capture_gen = inner.native.capture_gen.wrapping_add(1);
                inner.native.start_sent = false;
                if inner.native.capture_id.as_deref() == Some(self.id.as_str()) {
                    inner.native.capture_id = None;
                }
                inner.state = inner.idle_or_wake();
            }
        }
    }
}

impl Drop for NativeStartGuard<'_> {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let coordinator = Arc::clone(&self.coordinator);
        let mut inner = coordinator.lock();
        let still_owner = self.control_sent
            && inner.state == SessionState::NativeCapturing(self.id.clone())
            && inner.native.capture_gen == self.capture_gen
            && self.owner_id.is_some_and(|owner| inner.audio_owner == owner);
        if still_owner {
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                self.armed = false;
                let id = self.id.clone();
                let owner_id = self.owner_id;
                drop(inner);
                handle.spawn(async move {
                    let _ = coordinator.stop_native_inner(Some(&id), owner_id, false).await;
                });
                return;
            }
        }
        self.rollback(&mut inner, None);
    }
}

struct NativeStopGuard<'a> {
    coordinator: &'a SessionCoordinator,
    cid: String,
    owner_id: Option<u64>,
    armed: bool,
}

impl NativeStopGuard<'_> {
    fn finish(&mut self, inner: &mut Inner, send_err: Option<&BridgeError>) {
        if !self.armed {
            return;
        }
        self.armed = false;
        if let Some(owner) = self.owner_id {
            if inner.audio_owner == owner {
                if let Some(err) = send_err {
                    inner.native.error = Some(err.message.clone());
                }
                self.coordinator.release_audio(inner, owner);
                inner.native.start_sent = false;
                if inner.native.capture_id.as_deref() == Some(self.cid.as_str()) {
                    inner.native.capture_id = None;
                }
                if inner.state == SessionState::Stopping {
                    inner.state = inner.idle_or_wake();
                }
            }
        } else if inner.state == SessionState::Stopping {
            if let Some(err) = send_err {
                inner.native.error = Some(err.message.clone());
            }
            inner.native.start_sent = false;
            if inner.native.capture_id.as_deref() == Some(self.cid.as_str()) {
                inner.native.capture_id = None;
            }
            inner.state = inner.idle_or_wake();
        }
    }
}

impl Drop for NativeStopGuard<'_> {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let mut inner = self.coordinator.lock();
        self.finish(&mut inner, None);
    }
}

impl SessionCoordinator {
    /// `POST /v1/assistant/native/start`: requires `NativeWakeReady(wakeID)` and `rc` 1..=6.
    pub async fn start_native(
        self: &Arc<Self>,
        wake_id: Option<&str>,
        duration: Option<i64>,
    ) -> Result<Value, BridgeError> {
        self.require_connected()?;
        let (id, duration, capture_gen) = {
            let mut inner = self.lock();
            if inner.shutting_down {
                return Err(BridgeError::service_unavailable("daemon is shutting down"));
            }
            if inner.handoff_depth > 0 {
                return Err(BridgeError::service_unavailable("Disconnected for handoff"));
            }
            let id = match (&inner.state, wake_id) {
                (SessionState::NativeWakeReady(id), Some(w)) if id == w => id.clone(),
                _ => {
                    return Err(BridgeError::conflict(
                        "Wake the glasses first and use the current wakeID",
                    ))
                }
            };
            let rc = inner.native.wake.get("rc").and_then(Value::as_i64).unwrap_or(0);
            if !(1..=6).contains(&rc) {
                return Err(BridgeError::conflict(
                    "Shared-audio wake is managed by another feature; end it first",
                ));
            }
            let duration = duration.unwrap_or(60);
            if !(10..=600).contains(&duration) {
                return Err(BridgeError::bad_request(
                    "duration must be between 10 and 600 seconds",
                ));
            }
            inner.native.capture_gen = inner.native.capture_gen.wrapping_add(1);
            let capture_gen = inner.native.capture_gen;
            inner.state = SessionState::NativeCapturing(id.clone());
            inner.native.capture_id = Some(id.clone());
            inner.native.start_sent = false;
            inner.native.error = None;
            (id, duration, capture_gen)
        };

        let mut guard = NativeStartGuard {
            coordinator: Arc::clone(self),
            id: id.clone(),
            capture_gen,
            owner_id: None,
            control_sent: false,
            _wire_guard: None,
            armed: true,
        };
        if let Err(err) = self.audio.prepare_output().await {
            let mut inner = self.lock();
            guard.rollback(&mut inner, Some(&err.message));
            return Err(err);
        }
        guard._wire_guard = Some(self.wire_op_lock.lock().await);
        let owner_id = {
            let mut inner = self.lock();
            if inner.shutting_down
                || inner.handoff_depth > 0
                || inner.state != SessionState::NativeCapturing(id.clone())
                || inner.native.capture_gen != capture_gen
            {
                guard.rollback(&mut inner, None);
                return Err(BridgeError::service_unavailable("native capture ended before start"));
            }
            match self.start_audio(&mut inner, AudioMode::Mono48k) {
                Ok(owner) => {
                    inner.native.start_sent = true;
                    guard.owner_id = Some(owner);
                    owner
                }
                Err(err) => {
                    guard.rollback(&mut inner, Some(&err.message));
                    return Err(err);
                }
            }
        };

        guard.control_sent = true;
        let sent = match self.send_native(NATIVE_TYPE_CONTROL, 1).await {
            Ok(()) => {
                let abort_err = {
                    let mut inner = self.lock();
                    if inner.shutting_down {
                        Some(BridgeError::service_unavailable("daemon is shutting down"))
                    } else if inner.state != SessionState::NativeCapturing(id.clone())
                        || inner.native.capture_gen != capture_gen
                        || inner.audio_owner != owner_id
                    {
                        guard.rollback(&mut inner, None);
                        Some(BridgeError::service_unavailable(
                            "native capture ended before start",
                        ))
                    } else {
                        None
                    }
                };
                if let Some(err) = abort_err {
                    Err(err)
                } else {
                    self.send_native(NATIVE_TYPE_STATE, 1).await
                }
            }
            Err(err) => {
                guard.control_sent = false;
                Err(err)
            }
        };
        if let Err(err) = sent {
            let still_owner = {
                let inner = self.lock();
                inner.audio_owner == owner_id
                    && inner.state == SessionState::NativeCapturing(id.clone())
                    && inner.native.capture_gen == capture_gen
            };
            if still_owner && guard.control_sent {
                if let Err(stop_err) = self.send_native(NATIVE_TYPE_CONTROL, 2).await {
                    tracing::warn!("native cleanup rc:2 failed: {stop_err}");
                }
            }
            let mut inner = self.lock();
            guard.rollback(&mut inner, Some(&err.message));
            return Err(err);
        }

        let post_err = {
            let mut inner = self.lock();
            if inner.shutting_down {
                Some(BridgeError::service_unavailable("daemon is shutting down"))
            } else if inner.state != SessionState::NativeCapturing(id.clone())
                || inner.native.capture_gen != capture_gen
                || inner.audio_owner != owner_id
            {
                guard.rollback(&mut inner, None);
                Some(BridgeError::service_unavailable("native capture ended before start"))
            } else {
                None
            }
        };
        if let Some(err) = post_err {
            if guard.armed {
                if let Err(stop_err) = self.send_native(NATIVE_TYPE_CONTROL, 2).await {
                    tracing::warn!("native shutdown cleanup rc:2 failed: {stop_err}");
                }
                let mut inner = self.lock();
                guard.rollback(&mut inner, Some(&err.message));
            }
            return Err(err);
        }

        let snapshot = {
            let mut inner = self.lock();
            let weak = Arc::downgrade(self);
            let delay = self.duration_unit * duration as u32;
            let expected = id.clone();
            inner.clear_timer(false);
            inner.timer = Some(tokio::spawn(async move {
                tokio::time::sleep(delay).await;
                if let Some(me) = Weak::upgrade(&weak) {
                    let _ = me.stop_native_inner(Some(&expected), Some(owner_id), true).await;
                }
            }));
            guard.armed = false;
            inner.native_json()
        };
        Ok(snapshot)
    }

    /// `POST /v1/assistant/native/stop`: `rc:2`, audio stop, back to wake-ready.
    pub async fn stop_native(&self, wake_id: Option<&str>) -> Result<Value, BridgeError> {
        self.stop_native_inner(wake_id, None, false).await
    }

    async fn stop_native_inner(
        &self,
        wake_id: Option<&str>,
        expected_owner: Option<u64>,
        from_timer: bool,
    ) -> Result<Value, BridgeError> {
        let _wire_guard = self.wire_op_lock.lock().await;
        self.stop_native_locked(wake_id, expected_owner, from_timer, false).await
    }

    /// Stops an active native capture while the caller already holds `wire_op_lock`.
    /// When `propagate_send_err` is true, cleans up local state/audio and returns any `rc:2` send error.
    pub(super) async fn stop_native_locked(
        &self,
        wake_id: Option<&str>,
        expected_owner: Option<u64>,
        from_timer: bool,
        propagate_send_err: bool,
    ) -> Result<Value, BridgeError> {
        let stop_target = {
            let mut inner = self.lock();
            match inner.state.clone() {
                SessionState::NativeCapturing(cid) => {
                    if wake_id.is_some_and(|w| w != cid) {
                        return Err(BridgeError::conflict("Native assistant round has changed"));
                    }
                    if expected_owner.is_some_and(|o| inner.session_audio != Some(o)) {
                        return Ok(inner.native_json());
                    }
                    inner.clear_timer(from_timer);
                    inner.native.capture_gen = inner.native.capture_gen.wrapping_add(1);
                    if !inner.native.start_sent {
                        if inner.native.capture_id.as_deref() == Some(cid.as_str()) {
                            inner.native.capture_id = None;
                        }
                        inner.state = inner.idle_or_wake();
                        return Ok(inner.native_json());
                    }
                    let owner_id = inner.session_audio;
                    inner.state = SessionState::Stopping;
                    Some((cid, owner_id))
                }
                _ => None,
            }
        };
        if let Some((cid, owner_id)) = stop_target {
            let mut guard = NativeStopGuard {
                coordinator: self,
                cid,
                owner_id,
                armed: true,
            };
            let send_err = self.send_native(NATIVE_TYPE_CONTROL, 2).await.err();
            {
                let mut inner = self.lock();
                guard.finish(&mut inner, send_err.as_ref());
            }
            self.demand_notify.notify_one();
            if propagate_send_err {
                if let Some(err) = send_err {
                    return Err(err);
                }
            }
        }
        Ok(self.native_snapshot())
    }

    /// `GET /v1/assistant/native` snapshot (frozen schema).
    pub fn native_snapshot(&self) -> Value {
        self.lock().native_json()
    }
}

/// Pure `&mut Inner` reducer for inbound `0x0d` native-assistant frames.
pub(super) fn apply_native_inbound_locked(
    inner: &mut Inner,
    msg: &RemoteMessage,
    deferred: &mut Vec<DeferredAction>,
) {
    let Some(msg_type) = msg.message_type.filter(|t| *t < 161) else {
        return;
    };
    if msg_type == NATIVE_TYPE_AUDIO {
        let Some(data) = msg.audio_data.as_deref() else { return };
        if !matches!(inner.state, SessionState::NativeCapturing(_)) {
            return;
        }
        let Some(expected_owner) = inner.session_audio else { return };
        inner.native.audio_packets += 1;
        inner.native.audio_bytes += data.len() as u64;
        deferred.push(DeferredAction::PushNativeAudio {
            expected_owner,
            capture_gen: inner.native.capture_gen,
            data: data.to_vec(),
        });
        return;
    }
    if inner.apply_native_event(msg_type, msg) == Some(true) {
        if let Some(expected_owner) = inner.detach_session_audio_owner() {
            deferred.push(DeferredAction::ReleaseAudio { expected_owner });
        }
    }
    if msg_type == NATIVE_TYPE_EXIT && inner.state == SessionState::Idle {
        deferred.push(DeferredAction::WakeDemand);
    }
}

impl Inner {
    pub(super) fn end_native_capture(&mut self) -> bool {
        if matches!(self.state, SessionState::NativeCapturing(_)) {
            self.state = SessionState::Idle;
            self.native.start_sent = false;
            self.native.capture_gen = self.native.capture_gen.wrapping_add(1);
            self.clear_timer(false);
            return true;
        }
        false
    }

    pub(super) fn invalidate_wake(&mut self) {
        let n = &mut self.native;
        if let Some(sid) = n.last_reply_sid.take() { n.retire_reply_sid(sid); }
        if let Some(sid) = n.last_advanced_sid.take() { n.retire_reply_sid(sid); }
        (n.active, n.wake_id, n.wake, n.vad_active) = (false, None, Map::new(), false);
    }

    pub(super) fn native_turn_matches(&self, wake_id: &str) -> bool {
        !self.shutting_down && self.native.active && self.native.wake_id.as_deref() == Some(wake_id)
    }

    pub(super) fn offer_wake(&mut self, id: &str) {
        if !matches!(self.state, SessionState::VirtualMic(_) | SessionState::Captions(_) | SessionState::Stopping) {
            self.state = SessionState::NativeWakeReady(id.to_string());
        }
    }

    pub(super) fn apply_native_event(&mut self, msg_type: u64, msg: &RemoteMessage) -> Option<bool> {
        if self.shutting_down {
            return None;
        }
        let stop_audio;
        let kind = match msg_type {
            NATIVE_TYPE_WAKE => {
                stop_audio = self.end_native_capture();
                if matches!(self.state, SessionState::PromptAlert(_)) {
                    if self.alert.start_sent {
                        self.had_prior_0x17_on_generation = true;
                    }
                    self.state = SessionState::Idle;
                    self.clear_alert_local(false, BridgeError::conflict("preempted by native assistant wake"));
                }
                if matches!(self.state, SessionState::Captions(_)) {
                    self.state = SessionState::Idle;
                    self.clear_caption_local(BridgeError::conflict("preempted by native assistant wake"));
                }
                let id = uuid::Uuid::new_v4().to_string();
                let wake = msg.json.as_ref().and_then(Value::as_object).cloned().unwrap_or_default();
                let can_activate = !self.vm_holds_mic();
                let n = &mut self.native;
                (n.active, n.wake_id, n.wake, n.error) = (can_activate, Some(id.clone()), wake, None);
                (n.audio_packets, n.audio_bytes, n.decoded_seconds) = (0, 0, 0.0);
                if let Some(prev) = n.last_reply_sid.take() { n.retire_reply_sid(prev); }
                if let Some(prev) = n.last_advanced_sid.take() { n.retire_reply_sid(prev); }
                n.vad_active = false;
                if can_activate { self.offer_wake(&id); }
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
                if !self.native.active { return None; }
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
            "sequence": n.sequence, "kind": kind, "wakeID": n.wake_id,
            "receivedAt": received_ms as f64 / 1000.0, "body": msg.json,
        }));
        while n.events.len() > MAX_NATIVE_EVENTS { n.events.pop_front(); }
        Some(stop_audio)
    }

    pub(super) fn native_json(&self) -> Value {
        let n = &self.native;
        json!({
            "active": n.active, "capturing": matches!(self.state, SessionState::NativeCapturing(_)),
            "wakeID": n.wake_id, "wake": n.wake, "captureID": n.capture_id,
            "audioPackets": n.audio_packets, "audioBytes": n.audio_bytes,
            "decodedSeconds": n.decoded_seconds, "error": n.error, "events": n.events,
            "sequence": n.sequence, "crownClickSequence": n.crown_click_sequence,
            "crownClickReceivedAt": n.crown_click_received_at,
            "lastReplySID": n.last_reply_sid, "officialCloudEnabled": false,
        })
    }
}
