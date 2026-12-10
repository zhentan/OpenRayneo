// Copyright 2026 OpenRayneo Contributors
// SPDX-License-Identifier: Apache-2.0

//! v1 route table (frozen HTTP JSON contract). `Host` is checked first (`403`),
//! `/health` is unauthenticated, everything else needs the bearer (`401`).

use super::auth::{is_allowed_host_header, is_valid_bearer_header};
use super::server::Request;
use crate::session::{MicModePatch, NotificationOutcome, SessionCoordinator};
use crate::types::{BridgeError, DemandMode, SourceMode, TransportDiagnostics};
use serde_json::{json, Map, Value};
use std::str::FromStr;
use std::sync::Arc;

/// `{"error": message}`.
pub fn error_body(message: &str) -> Value {
    json!({ "error": message })
}

/// Routes one request to `(status, JSON body)`.
pub async fn route(coordinator: &Arc<SessionCoordinator>, token: &str, request: &Request) -> (u16, Value) {
    if !is_allowed_host_header(request.header("host")) {
        return (403, error_body("forbidden host header"));
    }
    if request.method == "GET" && request.path == "/health" {
        let d = coordinator.diagnostics();
        let body = json!({
            "ok": true,
            "bleReady": d.ble_ready,
            "rfcommConnected": d.rfcomm_connected,
            "dataChannelReady": d.data_channel_ready,
            "transport": d.transport,
        });
        return (200, body);
    }
    if !is_valid_bearer_header(request.header("authorization"), token) {
        return (401, error_body("missing or invalid bearer token"));
    }
    match dispatch(coordinator, request).await {
        Ok(response) => response,
        Err(err) => (err.status, error_body(&err.message)),
    }
}

fn diagnostics_json(d: TransportDiagnostics) -> Value {
    serde_json::to_value(d).unwrap_or_else(|_| json!({}))
}

fn json_object(body: &[u8]) -> Result<Map<String, Value>, BridgeError> {
    if body.is_empty() {
        return Ok(Map::new());
    }
    match serde_json::from_slice::<Value>(body) {
        Ok(Value::Object(object)) => Ok(object),
        Ok(_) => Err(BridgeError::bad_request("JSON body must be an object")),
        Err(e) => Err(BridgeError::bad_request(format!("invalid JSON body: {e}"))),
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

fn optional_bool(body: &Map<String, Value>, key: &str) -> Result<Option<bool>, BridgeError> {
    match body.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Bool(b)) => Ok(Some(*b)),
        Some(_) => Err(BridgeError::bad_request(format!("{key} must be a boolean"))),
    }
}

fn optional_str<'a>(body: &'a Map<String, Value>, key: &str) -> Result<Option<&'a str>, BridgeError> {
    match body.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => Ok(Some(s.as_str())),
        Some(_) => Err(BridgeError::bad_request(format!("{key} must be a string"))),
    }
}

fn strict_u64_range(
    body: &Map<String, Value>,
    key: &str,
    min: u64,
    max: u64,
) -> Result<Option<u64>, BridgeError> {
    let Some(value) = body.get(key) else {
        return Ok(None);
    };
    let Value::Number(num) = value else {
        return Err(BridgeError::bad_request(format!(
            "{key} must be an integer between {min} and {max}"
        )));
    };
    let Some(v) = num.as_u64() else {
        return Err(BridgeError::bad_request(format!(
            "{key} must be an integer between {min} and {max}"
        )));
    };
    if !num.is_u64() || !(min..=max).contains(&v) {
        return Err(BridgeError::bad_request(format!(
            "{key} must be an integer between {min} and {max}"
        )));
    }
    Ok(Some(v))
}

fn parse_mic_mode_patch(request: &Request) -> Result<MicModePatch, BridgeError> {
    if request.has_query {
        return Err(BridgeError::bad_request(
            "query parameters are not supported on /v1/virtual-mic/mode",
        ));
    }
    if request.raw_body.iter().all(|b| b.is_ascii_whitespace()) {
        return Err(BridgeError::bad_request("JSON body must be an object"));
    }
    let body = json_object(&request.raw_body)?;
    let demand_mode = match body.get("demandMode") {
        None => None,
        Some(Value::String(s)) => Some(DemandMode::from_str(s).map_err(BridgeError::bad_request)?),
        Some(_) => return Err(BridgeError::bad_request("demandMode must be 'auto', 'on', or 'off'")),
    };
    let source_mode = match body.get("sourceMode") {
        None => None,
        Some(Value::String(s)) => Some(SourceMode::from_str(s).map_err(BridgeError::bad_request)?),
        Some(_) => {
            return Err(BridgeError::bad_request(
                "sourceMode must be 'wearer', 'ambient', or 'mix'",
            ))
        }
    };
    let start_debounce_ms = strict_u64_range(&body, "startDebounceMs", 0, 5_000)?;
    let stop_grace_ms = strict_u64_range(&body, "stopGraceMs", 0, 30_000)?;
    let preempt_captions = match body.get("preemptCaptions") {
        None => None,
        Some(Value::Bool(b)) => Some(*b),
        Some(_) => return Err(BridgeError::bad_request("preemptCaptions must be a boolean")),
    };
    Ok(MicModePatch {
        demand_mode,
        source_mode,
        start_debounce_ms,
        stop_grace_ms,
        preempt_captions,
    })
}

async fn dispatch(c: &Arc<SessionCoordinator>, request: &Request) -> Result<(u16, Value), BridgeError> {
    if request.method == "POST" && request.path == "/v1/virtual-mic/mode" {
        let patch = parse_mic_mode_patch(request)?;
        return Ok((200, c.set_mic_mode(patch).await));
    }
    let body = json_object(&request.body)?;
    let response = match (request.method.as_str(), request.path.as_str()) {
        ("GET", "/v1/device") => {
            let mut device = diagnostics_json(c.diagnostics());
            device["nativeAssistant"] = c.native_snapshot();
            (200, device)
        }
        ("POST", "/v1/device/connect") => (200, diagnostics_json(c.connect().await?)),
        ("POST", "/v1/device/pairing/prepare") => (200, diagnostics_json(c.prepare_pairing().await?)),
        ("POST", "/v1/device/recover-data-channel") => {
            (202, diagnostics_json(c.recover_data_channel().await))
        }
        ("POST", "/v1/device/recovery/suspend") => (200, diagnostics_json(c.suspend_recovery().await)),
        ("POST", "/v1/device/handoff") => (200, diagnostics_json(c.handoff().await)),
        ("POST", "/v1/notifications") => {
            let field = |key: &str| body.get(key).and_then(Value::as_str);
            let (Some(title), Some(text)) = (field("title"), field("body")) else {
                return Err(BridgeError::bad_request("title and body are required"));
            };
            match optional_str(&body, "mode")? {
                None | Some("toast") => {
                    c.post_notification(title, text, &body).await?;
                    (202, json!({ "ok": true, "sent": "notification" }))
                }
                Some("prompt") => {
                    let duration_ms = optional_u64(&body, "duration_ms")?;
                    let payload = match c
                        .post_prompt_notification(title, text, duration_ms, &body)
                        .await?
                    {
                        NotificationOutcome::Toast => json!({ "ok": true, "sent": "notification" }),
                        NotificationOutcome::Prompt { sid, duration_ms, updated } => json!({
                            "ok": true,
                            "sent": "prompt",
                            "sid": sid,
                            "duration_ms": duration_ms,
                            "updated": updated,
                        }),
                        NotificationOutcome::ToastFallback { reason } => {
                            tracing::debug!("prompt notification fell back to toast: {reason}");
                            json!({ "ok": true, "sent": "notification", "fallback": true })
                        }
                    };
                    (202, payload)
                }
                Some(_) => return Err(BridgeError::bad_request("mode must be 'toast' or 'prompt'")),
            }
        }
        ("GET", "/v1/virtual-mic") => (200, c.virtual_mic_status()),
        ("GET", "/v1/virtual-mic/mode") => (200, c.mic_mode_status()),
        ("GET", "/v1/virtual-mic/devices") => (200, json!({ "devices": c.audio_devices() })),
        ("POST", "/v1/virtual-mic/start") => {
            let (duration, language, sid) = (
                optional_int(&body, "duration")?,
                optional_str(&body, "language")?,
                optional_str(&body, "sid")?,
            );
            (200, c.start_virtual_mic_with_sid(duration, language, sid).await?)
        }
        ("POST", "/v1/virtual-mic/stop") => c.stop_virtual_mic_http(optional_str(&body, "sid")?).await?,
        ("POST", "/v1/prompts/stop") => c.stop_prompts_http(optional_str(&body, "sid")?).await?,
        ("POST", "/v1/prompts/text") => {
            let Some(text) = optional_str(&body, "text")?.filter(|s| !s.is_empty()) else {
                return Err(BridgeError::bad_request("text must be a non-empty string"));
            };
            let sid = optional_str(&body, "sid")?;
            let translation = optional_str(&body, "translation")?;
            let is_final = optional_bool(&body, "final")?.unwrap_or(false);
            let clear_after_ms = optional_u64(&body, "clear_after_ms")?;
            (202, c.send_prompt_text(sid, text, translation, is_final, clear_after_ms).await?)
        }
        ("POST", "/v1/prompts/clear") => {
            let sid = optional_str(&body, "sid")?;
            (202, c.clear_prompt_text(sid).await?)
        }
        ("POST", "/v1/prompts/start") => {
            if body.get("microphone_enabled") != Some(&Value::Bool(true)) {
                return Err(BridgeError::bad_request("microphone_enabled must be true"));
            }
            let (duration, language, sid) = (
                optional_int(&body, "duration")?,
                optional_str(&body, "language")?,
                optional_str(&body, "sid")?,
            );
            let mut status = c.start_virtual_mic_with_sid(duration, language, sid).await?;
            status["accepted"] = json!(true);
            (200, status)
        }
        ("GET", "/v1/assistant/native") => (200, c.native_snapshot()),
        ("POST", "/v1/assistant/native/start") => {
            let wake_id = body.get("wakeID").and_then(Value::as_str);
            (200, c.start_native(wake_id, optional_int(&body, "duration")?).await?)
        }
        ("POST", "/v1/assistant/native/stop") => {
            (200, c.stop_native(optional_str(&body, "wakeID")?).await?)
        }
        _ => match super::v2_routes::dispatch_v2(c, request.method.as_str(), request.path.as_str(), &body).await {
            Some(result) => return result,
            None => return Err(BridgeError::not_found("route not found")),
        },
    };
    Ok(response)
}
