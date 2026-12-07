// Copyright 2026 OpenRayneo Contributors
// SPDX-License-Identifier: Apache-2.0

//! v2 HTTP routes (`/v1/glasses/*`, `/v1/assistant/native/{asr,reply}`,
//! `/v1/captions/*`) decoupled from [`SessionCoordinator`] via [`V2Bridge`].

use crate::session::SessionCoordinator;
use crate::types::BridgeError;
use async_trait::async_trait;
use serde_json::{Map, Value};
use std::sync::Arc;

/// Frozen seam between v2 HTTP routes and [`SessionCoordinator`].
#[async_trait]
pub trait V2Bridge: Send + Sync {
    async fn glasses_status(&self) -> Result<Value, BridgeError>;
    async fn glasses_settings(&self) -> Result<Value, BridgeError>;
    fn glasses_changes(&self) -> Value;
    async fn glasses_set_brightness(&self, value: i64) -> Result<Value, BridgeError>;
    async fn glasses_patch_named_config(
        &self,
        cmd: &str,
        body: &Map<String, Value>,
    ) -> Result<Value, BridgeError>;
    async fn glasses_patch_dashboard(&self, body: &Map<String, Value>) -> Result<Value, BridgeError>;
    async fn glasses_patch_control(
        &self,
        command: &str,
        value: i64,
        mode: i64,
        data: Option<&Value>,
    ) -> Result<Value, BridgeError>;
    async fn glasses_patch_assistant(
        &self,
        command: &str,
        mode: i64,
        data: Option<&str>,
    ) -> Result<Value, BridgeError>;
    async fn glasses_patch_focus(&self, body: &Map<String, Value>) -> Result<Value, BridgeError>;
    async fn glasses_patch_focus_enabled(&self, enabled: bool) -> Result<Value, BridgeError>;
    async fn post_native_asr(
        &self,
        wake_id: &str,
        text: &str,
        is_final: bool,
    ) -> Result<Value, BridgeError>;
    async fn post_native_reply(
        &self,
        wake_id: &str,
        text: &str,
        query: &str,
        is_final: bool,
    ) -> Result<Value, BridgeError>;
    async fn exit_native(&self, wake_id: Option<&str>) -> Result<Value, BridgeError>;
    fn captions_status(&self) -> Value;
    async fn start_captions(&self, body: &Map<String, Value>) -> Result<Value, BridgeError>;
    async fn send_caption_text(
        &self,
        sid: Option<&str>,
        text: &str,
        translation: Option<&str>,
        is_final: bool,
        clear_after_ms: Option<u64>,
        replace: bool,
    ) -> Result<Value, BridgeError>;
    async fn clear_caption_text(&self, sid: Option<&str>) -> Result<Value, BridgeError>;
    async fn stop_captions(&self, sid: Option<&str>) -> Result<Value, BridgeError>;
}

#[async_trait]
impl V2Bridge for Arc<SessionCoordinator> {
    async fn glasses_status(&self) -> Result<Value, BridgeError> {
        SessionCoordinator::glasses_status(self).await
    }
    async fn glasses_settings(&self) -> Result<Value, BridgeError> {
        SessionCoordinator::glasses_settings(self).await
    }
    fn glasses_changes(&self) -> Value {
        SessionCoordinator::glasses_changes(self)
    }
    async fn glasses_set_brightness(&self, value: i64) -> Result<Value, BridgeError> {
        SessionCoordinator::glasses_set_brightness(self, value).await
    }
    async fn glasses_patch_named_config(
        &self,
        cmd: &str,
        body: &Map<String, Value>,
    ) -> Result<Value, BridgeError> {
        SessionCoordinator::glasses_patch_named_config(self, cmd, body).await
    }
    async fn glasses_patch_dashboard(&self, body: &Map<String, Value>) -> Result<Value, BridgeError> {
        SessionCoordinator::glasses_patch_dashboard(self, body).await
    }
    async fn glasses_patch_control(
        &self,
        command: &str,
        value: i64,
        mode: i64,
        data: Option<&Value>,
    ) -> Result<Value, BridgeError> {
        SessionCoordinator::glasses_patch_control(self, command, value, mode, data).await
    }
    async fn glasses_patch_assistant(
        &self,
        command: &str,
        mode: i64,
        data: Option<&str>,
    ) -> Result<Value, BridgeError> {
        SessionCoordinator::glasses_patch_assistant(self, command, mode, data).await
    }
    async fn glasses_patch_focus(&self, body: &Map<String, Value>) -> Result<Value, BridgeError> {
        SessionCoordinator::glasses_patch_focus(self, body).await
    }
    async fn glasses_patch_focus_enabled(&self, enabled: bool) -> Result<Value, BridgeError> {
        SessionCoordinator::glasses_patch_focus_enabled(self, enabled).await
    }
    async fn post_native_asr(
        &self,
        wake_id: &str,
        text: &str,
        is_final: bool,
    ) -> Result<Value, BridgeError> {
        SessionCoordinator::post_native_asr(self, wake_id, text, is_final).await
    }
    async fn post_native_reply(
        &self,
        wake_id: &str,
        text: &str,
        query: &str,
        is_final: bool,
    ) -> Result<Value, BridgeError> {
        SessionCoordinator::post_native_reply_streaming(self, wake_id, text, query, is_final).await
    }
    async fn exit_native(&self, wake_id: Option<&str>) -> Result<Value, BridgeError> {
        SessionCoordinator::exit_native(self, wake_id).await
    }
    fn captions_status(&self) -> Value {
        SessionCoordinator::captions_status(self)
    }
    async fn start_captions(&self, body: &Map<String, Value>) -> Result<Value, BridgeError> {
        SessionCoordinator::start_captions(self, body).await
    }
    async fn send_caption_text(
        &self,
        sid: Option<&str>,
        text: &str,
        translation: Option<&str>,
        is_final: bool,
        clear_after_ms: Option<u64>,
        replace: bool,
    ) -> Result<Value, BridgeError> {
        SessionCoordinator::send_caption_text(
            self,
            sid,
            text,
            translation,
            is_final,
            clear_after_ms,
            replace,
        )
        .await
    }
    async fn clear_caption_text(&self, sid: Option<&str>) -> Result<Value, BridgeError> {
        SessionCoordinator::clear_caption_text(self, sid).await
    }
    async fn stop_captions(&self, sid: Option<&str>) -> Result<Value, BridgeError> {
        SessionCoordinator::stop_captions(self, sid).await
    }
}

const CONTROL_COMMANDS: &[&str] = &[
    "head_gestures",
    "auto_lock_time",
    "language_change",
    "privacy_config",
    "crown_config",
    "sync_time",
    "device_name_change",
    "system_unints_config",
];

const ASSISTANT_COMMANDS: &[&str] = &[
    "set_ai_voice_wakeup",
    "set_ai_work_mode",
    "set_ai_lang",
    "set_ai_model_str",
    "set_ai_wakeup_word",
    "set_ai_state",
];

fn required_int(body: &Map<String, Value>, key: &str) -> Result<i64, BridgeError> {
    match body.get(key) {
        Some(value) => value
            .as_i64()
            .ok_or_else(|| BridgeError::bad_request(format!("{key} must be an integer"))),
        None => Err(BridgeError::bad_request(format!("{key} is required"))),
    }
}

fn optional_int(body: &Map<String, Value>, key: &str) -> Result<Option<i64>, BridgeError> {
    match body.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(value) => value
            .as_i64()
            .map(Some)
            .ok_or_else(|| BridgeError::bad_request(format!("{key} must be an integer"))),
    }
}

fn optional_u64(body: &Map<String, Value>, key: &str) -> Result<Option<u64>, BridgeError> {
    match body.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(value) => value
            .as_u64()
            .map(Some)
            .ok_or_else(|| BridgeError::bad_request(format!("{key} must be a non-negative integer"))),
    }
}

fn required_bool(body: &Map<String, Value>, key: &str) -> Result<bool, BridgeError> {
    match body.get(key) {
        Some(Value::Bool(b)) => Ok(*b),
        Some(_) => Err(BridgeError::bad_request(format!("{key} must be a boolean"))),
        None => Err(BridgeError::bad_request(format!("{key} is required"))),
    }
}

fn optional_bool(body: &Map<String, Value>, key: &str) -> Result<Option<bool>, BridgeError> {
    match body.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Bool(b)) => Ok(Some(*b)),
        Some(_) => Err(BridgeError::bad_request(format!("{key} must be a boolean"))),
    }
}

fn optional_str<'a>(body: &'a Map<String, Value>, key: &str) -> Result<Option<&'a str>, BridgeError> {
    match body.get(key) {
        None => Ok(None),
        Some(Value::String(s)) => Ok(Some(s.as_str())),
        Some(_) => Err(BridgeError::bad_request(format!("{key} must be a string"))),
    }
}

fn optional_non_empty_str<'a>(
    body: &'a Map<String, Value>,
    key: &str,
) -> Result<Option<&'a str>, BridgeError> {
    match body.get(key) {
        None => Ok(None),
        Some(Value::String(s)) if !s.is_empty() => Ok(Some(s.as_str())),
        Some(_) => Err(BridgeError::bad_request(format!("{key} must be a non-empty string"))),
    }
}

fn required_non_empty_str<'a>(
    body: &'a Map<String, Value>,
    key: &str,
) -> Result<&'a str, BridgeError> {
    match body.get(key) {
        Some(Value::String(s)) if !s.is_empty() => Ok(s.as_str()),
        _ => Err(BridgeError::bad_request(format!("{key} must be a non-empty string"))),
    }
}

fn required_wake_id(body: &Map<String, Value>) -> Result<&str, BridgeError> {
    match body.get("wakeID") {
        Some(Value::String(s)) if !s.is_empty() => Ok(s.as_str()),
        _ => Err(BridgeError::conflict("wakeID is required and must match the active turn")),
    }
}

fn required_allowed_command<'a>(
    body: &'a Map<String, Value>,
    allowed: &[&str],
    kind: &str,
) -> Result<&'a str, BridgeError> {
    match body.get("command").and_then(Value::as_str) {
        Some(cmd) if allowed.contains(&cmd) => Ok(cmd),
        _ => Err(BridgeError::bad_request(format!("Unknown {kind} command"))),
    }
}

fn optional_object_or_str<'a>(
    body: &'a Map<String, Value>,
    key: &str,
) -> Result<Option<&'a Value>, BridgeError> {
    match body.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(v @ (Value::Object(_) | Value::String(_))) => Ok(Some(v)),
        Some(_) => Err(BridgeError::bad_request(format!("{key} must be a JSON object or string"))),
    }
}

/// Dispatches v2 routes (`2A` glasses, `2B` native ASR/reply, `2C` captions).
/// Returns `None` for unknown `(method, path)` so `routes.rs` returns `404`.
pub async fn dispatch_v2<B: V2Bridge>(
    bridge: &B,
    method: &str,
    path: &str,
    body: &Map<String, Value>,
) -> Option<Result<(u16, Value), BridgeError>> {
    Some(match (method, path) {
        // 2A — 0x0f Glasses status, settings, control, dashboard, focus
        ("GET", "/v1/glasses/status") => bridge.glasses_status().await.map(|v| (200, v)),
        ("GET", "/v1/glasses/settings") => bridge.glasses_settings().await.map(|v| (200, v)),
        ("GET", "/v1/glasses/changes") => Ok((200, bridge.glasses_changes())),
        ("PATCH", "/v1/glasses/brightness") => dispatch_brightness(bridge, body).await,
        ("PATCH", "/v1/glasses/display") => {
            bridge.glasses_patch_named_config("display_config", body).await.map(|v| (202, v))
        }
        ("PATCH", "/v1/glasses/wakeup") => {
            bridge.glasses_patch_named_config("wakeup_config", body).await.map(|v| (202, v))
        }
        ("PATCH", "/v1/glasses/units") => {
            bridge.glasses_patch_named_config("system_unints_config", body).await.map(|v| (202, v))
        }
        ("PATCH", "/v1/glasses/dashboard") => {
            bridge.glasses_patch_dashboard(body).await.map(|v| (202, v))
        }
        ("PATCH", "/v1/glasses/control") => dispatch_control(bridge, body).await,
        ("PATCH", "/v1/glasses/assistant") => dispatch_assistant(bridge, body).await,
        ("PATCH", "/v1/glasses/focus") => bridge.glasses_patch_focus(body).await.map(|v| (202, v)),
        ("PATCH", "/v1/glasses/focus/enabled") => dispatch_focus_enabled(bridge, body).await,

        // 2B — 0x0d Native assistant ASR echo, streaming/final reply & host exit
        ("POST", "/v1/assistant/native/asr") => dispatch_native_asr(bridge, body).await,
        ("POST", "/v1/assistant/native/reply") => dispatch_native_reply(bridge, body).await,
        ("POST", "/v1/assistant/native/exit") => dispatch_native_exit(bridge, body).await,

        // 2C — 0x13 Live captions (20x5 temporary display)
        ("GET", "/v1/captions") => Ok((200, bridge.captions_status())),
        ("POST", "/v1/captions/start") => bridge.start_captions(body).await.map(|v| (200, v)),
        ("POST", "/v1/captions/text") => dispatch_caption_text(bridge, body).await,
        ("POST", "/v1/captions/clear") => dispatch_caption_clear(bridge, body).await,
        ("POST", "/v1/captions/stop") => dispatch_caption_stop(bridge, body).await,

        _ => return None,
    })
}

async fn dispatch_brightness<B: V2Bridge>(
    bridge: &B,
    body: &Map<String, Value>,
) -> Result<(u16, Value), BridgeError> {
    let value = required_int(body, "value")?;
    Ok((202, bridge.glasses_set_brightness(value).await?))
}

async fn dispatch_control<B: V2Bridge>(
    bridge: &B,
    body: &Map<String, Value>,
) -> Result<(u16, Value), BridgeError> {
    let command = required_allowed_command(body, CONTROL_COMMANDS, "settings")?;
    let value = optional_int(body, "value")?.unwrap_or(0);
    let mode = optional_int(body, "mode")?.unwrap_or(0);
    let data = optional_object_or_str(body, "data")?;
    Ok((202, bridge.glasses_patch_control(command, value, mode, data).await?))
}

async fn dispatch_assistant<B: V2Bridge>(
    bridge: &B,
    body: &Map<String, Value>,
) -> Result<(u16, Value), BridgeError> {
    let command = required_allowed_command(body, ASSISTANT_COMMANDS, "voice assistant")?;
    let mode = optional_int(body, "mode")?.unwrap_or(0);
    if command == "set_ai_wakeup_word" && !matches!(mode, 1 | 2) {
        return Err(BridgeError::bad_request("set_ai_wakeup_word requires mode 1 or 2"));
    }
    let data = optional_str(body, "data")?;
    Ok((202, bridge.glasses_patch_assistant(command, mode, data).await?))
}

async fn dispatch_focus_enabled<B: V2Bridge>(
    bridge: &B,
    body: &Map<String, Value>,
) -> Result<(u16, Value), BridgeError> {
    let enabled = required_bool(body, "enabled")?;
    Ok((202, bridge.glasses_patch_focus_enabled(enabled).await?))
}

async fn dispatch_native_asr<B: V2Bridge>(
    bridge: &B,
    body: &Map<String, Value>,
) -> Result<(u16, Value), BridgeError> {
    let wake_id = required_wake_id(body)?;
    let text = required_non_empty_str(body, "text")?;
    let is_final = optional_bool(body, "final")?.unwrap_or(true);
    Ok((202, bridge.post_native_asr(wake_id, text, is_final).await?))
}

async fn dispatch_native_reply<B: V2Bridge>(
    bridge: &B,
    body: &Map<String, Value>,
) -> Result<(u16, Value), BridgeError> {
    let wake_id = required_wake_id(body)?;
    let text = required_non_empty_str(body, "text")?;
    let query = optional_str(body, "query")?.unwrap_or("");
    let is_final = optional_bool(body, "final")?.unwrap_or(true);
    Ok((202, bridge.post_native_reply(wake_id, text, query, is_final).await?))
}

async fn dispatch_native_exit<B: V2Bridge>(
    bridge: &B,
    body: &Map<String, Value>,
) -> Result<(u16, Value), BridgeError> {
    let wake_id = optional_non_empty_str(body, "wakeID")?;
    Ok((202, bridge.exit_native(wake_id).await?))
}

async fn dispatch_caption_text<B: V2Bridge>(
    bridge: &B,
    body: &Map<String, Value>,
) -> Result<(u16, Value), BridgeError> {
    let text = required_non_empty_str(body, "text")?;
    let sid = optional_non_empty_str(body, "sid")?;
    let translation = optional_str(body, "translation")?;
    let is_final = optional_bool(body, "final")?.unwrap_or(true);
    let clear_after_ms = optional_u64(body, "clear_after_ms")?;
    let replace = optional_bool(body, "replace")?.unwrap_or(true);
    Ok((
        202,
        bridge
            .send_caption_text(sid, text, translation, is_final, clear_after_ms, replace)
            .await?,
    ))
}

async fn dispatch_caption_clear<B: V2Bridge>(
    bridge: &B,
    body: &Map<String, Value>,
) -> Result<(u16, Value), BridgeError> {
    let sid = optional_non_empty_str(body, "sid")?;
    Ok((202, bridge.clear_caption_text(sid).await?))
}

async fn dispatch_caption_stop<B: V2Bridge>(
    bridge: &B,
    body: &Map<String, Value>,
) -> Result<(u16, Value), BridgeError> {
    let sid = optional_non_empty_str(body, "sid")?;
    Ok((202, bridge.stop_captions(sid).await?))
}

#[cfg(test)]
#[path = "v2_tests.rs"]
mod tests;
