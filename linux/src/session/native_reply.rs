// Copyright 2026 OpenRayneo Contributors
// SPDX-License-Identifier: Apache-2.0

//! `0x0d` native assistant ASR echo and scrollable reply methods on [`SessionCoordinator`].

use super::coordinator::SessionCoordinator;
use super::{Inner, SessionState};
use crate::protocol::native::{
    build_native_asr_frame, build_native_host_exit_frame, build_native_reply_done_frame,
    build_native_reply_stream_frame, build_native_state_frame, build_native_vad_frame,
    reply_sid_for_wake, NATIVE_STATE_RESPONDING, NATIVE_STATE_THINKING,
};
use crate::types::{now_unix_ms, BridgeError};
use serde_json::{json, Value};

fn require_native_turn(inner: &Inner, wake_id: &str) -> Result<(), BridgeError> {
    if inner.shutting_down {
        return Err(BridgeError::service_unavailable("daemon is shutting down"));
    }
    if !inner.native_turn_matches(wake_id) {
        return Err(BridgeError::conflict(
            "Native assistant round has changed or is not active",
        ));
    }
    Ok(())
}

impl SessionCoordinator {
    /// `POST /v1/assistant/native/asr`: echoes recognized speech and drives `0x0d` VAD/thinking.
    pub async fn post_native_asr(
        &self,
        wake_id: &str,
        text: &str,
        is_final: bool,
    ) -> Result<Value, BridgeError> {
        if text.is_empty() {
            return Err(BridgeError::bad_request("ASR text must not be empty"));
        }
        build_native_asr_frame(0, text, is_final)?;
        self.require_connected()?;
        let _wire_guard = self.wire_op_lock.lock().await;
        self.require_connected()?;

        let vad_start = {
            let inner = self.lock();
            require_native_turn(&inner, wake_id)?;
            if !inner.native.vad_active {
                Some(build_native_vad_frame(self.next_sequence(), true)?)
            } else {
                None
            }
        };
        if let Some(frame) = vad_start {
            self.transport.send_frame(frame).await?;
            self.require_connected()?;
            let mut inner = self.lock();
            require_native_turn(&inner, wake_id)?;
            inner.native.vad_active = true;
        }

        self.require_connected()?;
        let asr_frame = {
            let inner = self.lock();
            require_native_turn(&inner, wake_id)?;
            build_native_asr_frame(self.next_sequence(), text, is_final)?
        };
        self.transport.send_frame(asr_frame).await?;

        if is_final {
            self.require_connected()?;
            let vad_end = {
                let inner = self.lock();
                require_native_turn(&inner, wake_id)?;
                build_native_vad_frame(self.next_sequence(), false)?
            };
            self.transport.send_frame(vad_end).await?;

            self.require_connected()?;
            let thinking = {
                let mut inner = self.lock();
                require_native_turn(&inner, wake_id)?;
                inner.native.vad_active = false;
                build_native_state_frame(self.next_sequence(), NATIVE_STATE_THINKING)?
            };
            self.transport.send_frame(thinking).await?;
        }

        Ok(json!({
            "sent": "asr",
            "wakeID": wake_id,
            "visible": "unverified",
        }))
    }

    /// `POST /v1/assistant/native/reply`: stops active capture (if any) and sends scrollable answer.
    pub async fn post_native_reply(
        &self,
        wake_id: &str,
        text: &str,
        query: &str,
    ) -> Result<Value, BridgeError> {
        self.post_native_reply_streaming(wake_id, text, query, true).await
    }

    /// Streaming/final variant of `POST /v1/assistant/native/reply`.
    /// When `is_final` is `false`, sends `type=9 {rc:2}` (responding) + `type=32` (`isFinal: false`)
    /// without closing the reply stream (`type=12`).
    pub async fn post_native_reply_streaming(
        &self,
        wake_id: &str,
        text: &str,
        query: &str,
        is_final: bool,
    ) -> Result<Value, BridgeError> {
        if text.is_empty() {
            return Err(BridgeError::bad_request("Reply text must not be empty"));
        }
        let sid = reply_sid_for_wake(wake_id);
        let now_secs = now_unix_ms() / 1000;
        build_native_reply_stream_frame(
            0, text, query, &sid, &self.client_id, now_secs, is_final,
        )?;
        self.require_connected()?;
        let _wire_guard = self.wire_op_lock.lock().await;
        self.require_connected()?;

        let capturing_this_turn = {
            let inner = self.lock();
            require_native_turn(&inner, wake_id)?;
            matches!(&inner.state, SessionState::NativeCapturing(cid) if cid == wake_id)
        };
        if capturing_this_turn {
            self.stop_native_locked(Some(wake_id), None, false, true).await?;
        }

        self.require_connected()?;
        let state_rc = if is_final { NATIVE_STATE_THINKING } else { NATIVE_STATE_RESPONDING };
        let state_frame = {
            let inner = self.lock();
            require_native_turn(&inner, wake_id)?;
            build_native_state_frame(self.next_sequence(), state_rc)?
        };
        self.transport.send_frame(state_frame).await?;

        self.require_connected()?;
        let reply = {
            let inner = self.lock();
            require_native_turn(&inner, wake_id)?;
            build_native_reply_stream_frame(
                self.next_sequence(),
                text,
                query,
                &sid,
                &self.client_id,
                now_secs,
                is_final,
            )?
        };
        self.transport.send_frame(reply).await?;

        if is_final {
            self.require_connected()?;
            let done = {
                let mut inner = self.lock();
                require_native_turn(&inner, wake_id)?;
                inner.native.set_last_reply_sid(sid.clone());
                inner.native.vad_active = false;
                build_native_reply_done_frame(self.next_sequence())?
            };
            self.transport.send_frame(done).await?;
        }

        let mut resp = json!({
            "sent": "reply",
            "wakeID": wake_id,
            "sid": sid,
            "visible": "unverified",
        });
        if !is_final {
            resp["final"] = json!(false);
        }
        Ok(resp)
    }

    /// `POST /v1/assistant/native/exit`: stops active capture (if any) and sends `0x0d type=7 {}`
    /// to dismiss the glasses' native assistant page cleanly.
    pub async fn exit_native(&self, wake_id: Option<&str>) -> Result<Value, BridgeError> {
        self.require_connected()?;
        let _wire_guard = self.wire_op_lock.lock().await;
        self.require_connected()?;

        let (active_wake, capturing) = {
            let inner = self.lock();
            if inner.shutting_down {
                return Err(BridgeError::service_unavailable("daemon is shutting down"));
            }
            if let Some(req) = wake_id {
                require_native_turn(&inner, req)?;
            } else if !inner.native.active {
                return Ok(json!({ "sent": "exit", "wakeID": Value::Null, "wasActive": false }));
            }
            let current = inner.native.wake_id.clone();
            let capturing = matches!(inner.state, SessionState::NativeCapturing(_));
            (current, capturing)
        };

        if capturing {
            self.stop_native_locked(active_wake.as_deref(), None, false, true).await?;
        }

        self.require_connected()?;
        let exit_frame = {
            let inner = self.lock();
            if let Some(req) = wake_id {
                require_native_turn(&inner, req)?;
            } else if !inner.native.active {
                return Ok(json!({ "sent": "exit", "wakeID": Value::Null, "wasActive": false }));
            }
            build_native_host_exit_frame(self.next_sequence())?
        };
        self.transport.send_frame(exit_frame).await?;

        {
            let mut inner = self.lock();
            if wake_id.is_none_or(|req| inner.native.wake_id.as_deref() == Some(req)) {
                inner.invalidate_wake();
                if matches!(inner.state, SessionState::NativeWakeReady(_)) {
                    inner.state = SessionState::Idle;
                }
            }
        }

        Ok(json!({
            "sent": "exit",
            "wakeID": active_wake,
            "wasActive": true,
        }))
    }
}

#[cfg(test)]
#[path = "native_reply_tests.rs"]
mod tests;
