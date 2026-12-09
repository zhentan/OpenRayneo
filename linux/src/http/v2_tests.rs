// Copyright 2026 OpenRayneo Contributors
// SPDX-License-Identifier: Apache-2.0

use super::{dispatch_v2, V2Bridge};
use crate::http::routes::route;
use crate::http::server::Request;
use crate::http::test_support::{TestAudio, TestTransport};
use crate::session::SessionCoordinator;
use crate::types::BridgeError;
use async_trait::async_trait;
use serde_json::{json, Map, Value};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[derive(Debug, Clone, PartialEq)]
enum Call {
    GlassesStatus,
    GlassesSettings,
    GlassesChanges,
    GlassesSetBrightness(i64),
    GlassesPatchNamedConfig(String, Map<String, Value>),
    GlassesPatchDashboard(Map<String, Value>),
    GlassesPatchControl(String, i64, i64, Option<Value>),
    GlassesPatchAssistant(String, i64, Option<String>),
    GlassesPatchFocus(Map<String, Value>),
    GlassesPatchFocusEnabled(bool),
    PostNativeAsr(String, String, bool),
    PostNativeReply(String, String, String, bool),
    ExitNative(Option<String>),
    CaptionsStatus,
    StartCaptions(Map<String, Value>),
    SendCaptionText {
        sid: Option<String>,
        text: String,
        translation: Option<String>,
        is_final: bool,
        clear_after_ms: Option<u64>,
        replace: bool,
    },
    ClearCaptionText(Option<String>),
    StopCaptions(Option<String>),
}

struct FakeV2Bridge {
    calls: Mutex<Vec<Call>>,
    next_result: Mutex<Result<Value, BridgeError>>,
    changes_value: Mutex<Value>,
    captions_value: Mutex<Value>,
}

impl FakeV2Bridge {
    fn new() -> Self {
        Self {
            calls: Mutex::new(Vec::new()),
            next_result: Mutex::new(Ok(json!({ "ok": true }))),
            changes_value: Mutex::new(json!({ "changes": [{ "type": 3 }] })),
            captions_value: Mutex::new(json!({
                "active": true, "sid": "cap1", "phase": "active", "effectiveConfig": { "max_lines": 5 }
            })),
        }
    }
    fn set_ok(&self, value: Value) {
        *self.next_result.lock().unwrap() = Ok(value);
    }
    fn set_err(&self, err: BridgeError) {
        *self.next_result.lock().unwrap() = Err(err);
    }
    fn record(&self, call: Call) -> Result<Value, BridgeError> {
        self.calls.lock().unwrap().push(call);
        self.next_result.lock().unwrap().clone()
    }
    fn take_calls(&self) -> Vec<Call> {
        std::mem::take(&mut *self.calls.lock().unwrap())
    }
}

#[async_trait]
impl V2Bridge for FakeV2Bridge {
    async fn glasses_status(&self) -> Result<Value, BridgeError> {
        self.record(Call::GlassesStatus)
    }
    async fn glasses_settings(&self) -> Result<Value, BridgeError> {
        self.record(Call::GlassesSettings)
    }
    fn glasses_changes(&self) -> Value {
        self.calls.lock().unwrap().push(Call::GlassesChanges);
        self.changes_value.lock().unwrap().clone()
    }
    async fn glasses_set_brightness(&self, value: i64) -> Result<Value, BridgeError> {
        self.record(Call::GlassesSetBrightness(value))
    }
    async fn glasses_patch_named_config(&self, cmd: &str, body: &Map<String, Value>) -> Result<Value, BridgeError> {
        self.record(Call::GlassesPatchNamedConfig(cmd.into(), body.clone()))
    }
    async fn glasses_patch_dashboard(&self, body: &Map<String, Value>) -> Result<Value, BridgeError> {
        self.record(Call::GlassesPatchDashboard(body.clone()))
    }
    async fn glasses_patch_control(&self, command: &str, value: i64, mode: i64, data: Option<&Value>) -> Result<Value, BridgeError> {
        self.record(Call::GlassesPatchControl(command.into(), value, mode, data.cloned()))
    }
    async fn glasses_patch_assistant(&self, command: &str, mode: i64, data: Option<&str>) -> Result<Value, BridgeError> {
        self.record(Call::GlassesPatchAssistant(command.into(), mode, data.map(ToOwned::to_owned)))
    }
    async fn glasses_patch_focus(&self, body: &Map<String, Value>) -> Result<Value, BridgeError> {
        self.record(Call::GlassesPatchFocus(body.clone()))
    }
    async fn glasses_patch_focus_enabled(&self, enabled: bool) -> Result<Value, BridgeError> {
        self.record(Call::GlassesPatchFocusEnabled(enabled))
    }
    async fn post_native_asr(&self, wake_id: &str, text: &str, is_final: bool) -> Result<Value, BridgeError> {
        self.record(Call::PostNativeAsr(wake_id.into(), text.into(), is_final))
    }
    async fn post_native_reply(
        &self,
        wake_id: &str,
        text: &str,
        query: &str,
        is_final: bool,
    ) -> Result<Value, BridgeError> {
        self.record(Call::PostNativeReply(wake_id.into(), text.into(), query.into(), is_final))
    }
    async fn exit_native(&self, wake_id: Option<&str>) -> Result<Value, BridgeError> {
        self.record(Call::ExitNative(wake_id.map(ToOwned::to_owned)))
    }
    fn captions_status(&self) -> Value {
        self.calls.lock().unwrap().push(Call::CaptionsStatus);
        self.captions_value.lock().unwrap().clone()
    }
    async fn start_captions(&self, body: &Map<String, Value>) -> Result<Value, BridgeError> {
        self.record(Call::StartCaptions(body.clone()))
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
        self.record(Call::SendCaptionText {
            sid: sid.map(ToOwned::to_owned),
            text: text.into(),
            translation: translation.map(ToOwned::to_owned),
            is_final,
            clear_after_ms,
            replace,
        })
    }
    async fn clear_caption_text(&self, sid: Option<&str>) -> Result<Value, BridgeError> {
        self.record(Call::ClearCaptionText(sid.map(ToOwned::to_owned)))
    }
    async fn stop_captions(&self, sid: Option<&str>) -> Result<Value, BridgeError> {
        self.record(Call::StopCaptions(sid.map(ToOwned::to_owned)))
    }
}

fn obj(value: Value) -> Map<String, Value> {
    value.as_object().expect("JSON object").clone()
}

async fn call_v2(b: &FakeV2Bridge, method: &str, path: &str, body: Value) -> Result<(u16, Value), BridgeError> {
    dispatch_v2(b, method, path, &obj(body)).await.expect("route should match")
}

async fn assert_err_status(b: &FakeV2Bridge, method: &str, path: &str, bodies: &[Value], status: u16) {
    for body in bodies {
        let err = call_v2(b, method, path, body.clone()).await.unwrap_err();
        assert_eq!(err.status, status, "{method} {path} body={body}");
    }
    assert!(b.take_calls().is_empty(), "validation failure must not call bridge");
}

#[tokio::test]
async fn glasses_read_and_simple_patch_routes() {
    let b = FakeV2Bridge::new();

    b.set_ok(json!({ "generalStatus": { "battery": 88 } }));
    assert_eq!(call_v2(&b, "GET", "/v1/glasses/status", json!({})).await.unwrap(), (200, json!({ "generalStatus": { "battery": 88 } })));
    b.set_ok(json!({ "generalSettings": { "autoLock": 60 } }));
    assert_eq!(call_v2(&b, "GET", "/v1/glasses/settings", json!({})).await.unwrap(), (200, json!({ "generalSettings": { "autoLock": 60 } })));
    assert_eq!(call_v2(&b, "GET", "/v1/glasses/changes", json!({})).await.unwrap(), (200, json!({ "changes": [{ "type": 3 }] })));
    assert_eq!(b.take_calls(), vec![Call::GlassesStatus, Call::GlassesSettings, Call::GlassesChanges]);

    b.set_ok(json!({ "sent": "brightness_change", "acknowledged": true }));
    for v in [0, 7] {
        assert_eq!(call_v2(&b, "PATCH", "/v1/glasses/brightness", json!({ "value": v })).await.unwrap().0, 202);
    }
    assert_eq!(b.take_calls(), vec![Call::GlassesSetBrightness(0), Call::GlassesSetBrightness(7)]);
    assert_err_status(
        &b,
        "PATCH",
        "/v1/glasses/brightness",
        &[json!({}), json!({ "value": null }), json!({ "value": "5" }), json!({ "value": true }), json!({ "value": 4.5 })],
        400,
    )
    .await;

    let display = json!({ "mode": 1 });
    let wakeup = json!({ "tilt": true });
    let units = json!({ "temp": "c" });
    let dash = json!({ "simple_mode": 0, "widgets": [] });
    let focus = json!({ "enabled": true, "begin": "09:00", "end": "18:00" });
    assert_eq!(call_v2(&b, "PATCH", "/v1/glasses/display", display.clone()).await.unwrap().0, 202);
    assert_eq!(call_v2(&b, "PATCH", "/v1/glasses/wakeup", wakeup.clone()).await.unwrap().0, 202);
    assert_eq!(call_v2(&b, "PATCH", "/v1/glasses/units", units.clone()).await.unwrap().0, 202);
    assert_eq!(call_v2(&b, "PATCH", "/v1/glasses/dashboard", dash.clone()).await.unwrap().0, 202);
    assert_eq!(call_v2(&b, "PATCH", "/v1/glasses/focus", focus.clone()).await.unwrap().0, 202);
    assert_eq!(
        b.take_calls(),
        vec![
            Call::GlassesPatchNamedConfig("display_config".into(), obj(display)),
            Call::GlassesPatchNamedConfig("wakeup_config".into(), obj(wakeup)),
            Call::GlassesPatchNamedConfig("system_unints_config".into(), obj(units)),
            Call::GlassesPatchDashboard(obj(dash)),
            Call::GlassesPatchFocus(obj(focus)),
        ]
    );

    assert_eq!(call_v2(&b, "PATCH", "/v1/glasses/focus/enabled", json!({ "enabled": true })).await.unwrap().0, 202);
    assert_eq!(call_v2(&b, "PATCH", "/v1/glasses/focus/enabled", json!({ "enabled": false })).await.unwrap().0, 202);
    assert_eq!(b.take_calls(), vec![Call::GlassesPatchFocusEnabled(true), Call::GlassesPatchFocusEnabled(false)]);
    assert_err_status(
        &b,
        "PATCH",
        "/v1/glasses/focus/enabled",
        &[json!({}), json!({ "enabled": null }), json!({ "enabled": 1 }), json!({ "enabled": "true" })],
        400,
    )
    .await;
}

#[tokio::test]
async fn glasses_control_route_allowlist_defaults_and_validation() {
    let b = FakeV2Bridge::new();
    let allowed = [
        "head_gestures", "auto_lock_time", "language_change", "privacy_config",
        "crown_config", "sync_time", "device_name_change", "system_unints_config",
    ];
    for cmd in allowed {
        assert_eq!(call_v2(&b, "PATCH", "/v1/glasses/control", json!({ "command": cmd })).await.unwrap().0, 202);
    }
    let expected: Vec<Call> = allowed.iter().map(|c| Call::GlassesPatchControl((*c).into(), 0, 0, None)).collect();
    assert_eq!(b.take_calls(), expected);

    assert_eq!(call_v2(&b, "PATCH", "/v1/glasses/control", json!({ "command": "crown_config", "value": 1, "mode": 2, "data": { "dir": 1 } })).await.unwrap().0, 202);
    assert_eq!(call_v2(&b, "PATCH", "/v1/glasses/control", json!({ "command": "device_name_change", "data": "RayNeo" })).await.unwrap().0, 202);
    assert_eq!(call_v2(&b, "PATCH", "/v1/glasses/control", json!({ "command": "sync_time", "value": null, "mode": null, "data": null })).await.unwrap().0, 202);
    assert_eq!(
        b.take_calls(),
        vec![
            Call::GlassesPatchControl("crown_config".into(), 1, 2, Some(json!({ "dir": 1 }))),
            Call::GlassesPatchControl("device_name_change".into(), 0, 0, Some(json!("RayNeo"))),
            Call::GlassesPatchControl("sync_time".into(), 0, 0, None),
        ]
    );
    assert_err_status(
        &b,
        "PATCH",
        "/v1/glasses/control",
        &[
            json!({}),
            json!({ "command": 1 }),
            json!({ "command": "unknown_cmd" }),
            json!({ "command": "auto_lock_time", "value": "60" }),
            json!({ "command": "auto_lock_time", "value": true }),
            json!({ "command": "auto_lock_time", "mode": 1.5 }),
            json!({ "command": "sync_time", "data": 42 }),
            json!({ "command": "sync_time", "data": true }),
            json!({ "command": "sync_time", "data": [1, 2] }),
        ],
        400,
    )
    .await;
}

#[tokio::test]
async fn glasses_assistant_route_allowlist_wakeup_word_and_validation() {
    let b = FakeV2Bridge::new();
    for cmd in ["set_ai_voice_wakeup", "set_ai_work_mode", "set_ai_lang", "set_ai_model_str", "set_ai_state"] {
        assert_eq!(call_v2(&b, "PATCH", "/v1/glasses/assistant", json!({ "command": cmd })).await.unwrap().0, 202);
    }
    assert_eq!(b.take_calls().len(), 5);

    for mode in [1, 2] {
        assert_eq!(call_v2(&b, "PATCH", "/v1/glasses/assistant", json!({ "command": "set_ai_wakeup_word", "mode": mode })).await.unwrap().0, 202);
    }
    assert_eq!(call_v2(&b, "PATCH", "/v1/glasses/assistant", json!({ "command": "set_ai_model_str", "mode": 0, "data": "custom-model" })).await.unwrap().0, 202);
    assert_eq!(
        b.take_calls(),
        vec![
            Call::GlassesPatchAssistant("set_ai_wakeup_word".into(), 1, None),
            Call::GlassesPatchAssistant("set_ai_wakeup_word".into(), 2, None),
            Call::GlassesPatchAssistant("set_ai_model_str".into(), 0, Some("custom-model".into())),
        ]
    );
    assert_err_status(
        &b,
        "PATCH",
        "/v1/glasses/assistant",
        &[
            json!({}),
            json!({ "command": 9 }),
            json!({ "command": "set_ai_invalid" }),
            json!({ "command": "set_ai_wakeup_word" }),
            json!({ "command": "set_ai_wakeup_word", "mode": 0 }),
            json!({ "command": "set_ai_wakeup_word", "mode": 3 }),
            json!({ "command": "set_ai_wakeup_word", "mode": -1 }),
            json!({ "command": "set_ai_wakeup_word", "mode": null }),
            json!({ "command": "set_ai_state", "mode": "1" }),
            json!({ "command": "set_ai_model_str", "data": 123 }),
            json!({ "command": "set_ai_model_str", "data": null }),
            json!({ "command": "set_ai_model_str", "data": { "k": "v" } }),
        ],
        400,
    )
    .await;
}

#[tokio::test]
async fn native_asr_and_reply_routes_defaults_and_validation() {
    let b = FakeV2Bridge::new();

    assert_eq!(call_v2(&b, "POST", "/v1/assistant/native/asr", json!({ "wakeID": "w1", "text": "hello" })).await.unwrap().0, 202);
    assert_eq!(call_v2(&b, "POST", "/v1/assistant/native/asr", json!({ "wakeID": "w1", "text": "hel", "final": false })).await.unwrap().0, 202);
    assert_eq!(call_v2(&b, "POST", "/v1/assistant/native/asr", json!({ "wakeID": "w1", "text": "hello", "final": null })).await.unwrap().0, 202);
    assert_eq!(
        b.take_calls(),
        vec![
            Call::PostNativeAsr("w1".into(), "hello".into(), true),
            Call::PostNativeAsr("w1".into(), "hel".into(), false),
            Call::PostNativeAsr("w1".into(), "hello".into(), true),
        ]
    );
    assert_err_status(
        &b,
        "POST",
        "/v1/assistant/native/asr",
        &[json!({}), json!({ "text": "hi" }), json!({ "wakeID": null, "text": "hi" }), json!({ "wakeID": "", "text": "hi" }), json!({ "wakeID": 42, "text": "hi" })],
        409,
    )
    .await;
    assert_err_status(
        &b,
        "POST",
        "/v1/assistant/native/asr",
        &[
            json!({ "wakeID": "w1" }),
            json!({ "wakeID": "w1", "text": null }),
            json!({ "wakeID": "w1", "text": "" }),
            json!({ "wakeID": "w1", "text": 123 }),
            json!({ "wakeID": "w1", "text": "ok", "final": "true" }),
            json!({ "wakeID": "w1", "text": "ok", "final": 1 }),
        ],
        400,
    )
    .await;

    assert_eq!(call_v2(&b, "POST", "/v1/assistant/native/reply", json!({ "wakeID": "w2", "text": "done" })).await.unwrap().0, 202);
    assert_eq!(call_v2(&b, "POST", "/v1/assistant/native/reply", json!({ "wakeID": "w2", "text": "thinking...", "query": "status?", "final": false })).await.unwrap().0, 202);
    assert_eq!(call_v2(&b, "POST", "/v1/assistant/native/exit", json!({})).await.unwrap().0, 202);
    assert_eq!(call_v2(&b, "POST", "/v1/assistant/native/exit", json!({ "wakeID": "w2" })).await.unwrap().0, 202);
    assert_eq!(
        b.take_calls(),
        vec![
            Call::PostNativeReply("w2".into(), "done".into(), "".into(), true),
            Call::PostNativeReply("w2".into(), "thinking...".into(), "status?".into(), false),
            Call::ExitNative(None),
            Call::ExitNative(Some("w2".into())),
        ]
    );
    assert_err_status(
        &b,
        "POST",
        "/v1/assistant/native/reply",
        &[json!({}), json!({ "text": "done" }), json!({ "wakeID": "", "text": "done" }), json!({ "wakeID": null, "text": "done" }), json!({ "wakeID": 7, "text": "done" })],
        409,
    )
    .await;
    assert_err_status(
        &b,
        "POST",
        "/v1/assistant/native/reply",
        &[
            json!({ "wakeID": "w2" }),
            json!({ "wakeID": "w2", "text": "" }),
            json!({ "wakeID": "w2", "text": true }),
            json!({ "wakeID": "w2", "text": "ok", "query": null }),
            json!({ "wakeID": "w2", "text": "ok", "query": 99 }),
            json!({ "wakeID": "w2", "text": "ok", "query": false }),
        ],
        400,
    )
    .await;
}

#[tokio::test]
async fn captions_routes_defaults_and_validation() {
    let b = FakeV2Bridge::new();

    let (status, cap) = call_v2(&b, "GET", "/v1/captions", json!({})).await.unwrap();
    assert_eq!((status, cap["active"].clone(), cap["sid"].clone()), (200, json!(true), json!("cap1")));
    let start_body = json!({ "max_lines": 5, "crown_dismiss": true });
    b.set_ok(json!({ "sid": "cap1", "sent": "start", "accepted": true }));
    assert_eq!(call_v2(&b, "POST", "/v1/captions/start", start_body.clone()).await.unwrap().0, 200);
    assert_eq!(b.take_calls(), vec![Call::CaptionsStatus, Call::StartCaptions(obj(start_body))]);

    b.set_ok(json!({ "sid": "cap1", "sent": "text" }));
    assert_eq!(call_v2(&b, "POST", "/v1/captions/text", json!({ "text": "HUD line" })).await.unwrap().0, 202);
    assert_eq!(
        call_v2(&b, "POST", "/v1/captions/text", json!({ "sid": "cap1", "text": "HUD line", "translation": "sub", "final": false, "clear_after_ms": 5000, "replace": false })).await.unwrap().0,
        202
    );
    assert_eq!(
        call_v2(&b, "POST", "/v1/captions/text", json!({ "text": "HUD line", "final": null, "clear_after_ms": null, "replace": null })).await.unwrap().0,
        202
    );
    assert_eq!(
        b.take_calls(),
        vec![
            Call::SendCaptionText { sid: None, text: "HUD line".into(), translation: None, is_final: true, clear_after_ms: None, replace: true },
            Call::SendCaptionText { sid: Some("cap1".into()), text: "HUD line".into(), translation: Some("sub".into()), is_final: false, clear_after_ms: Some(5000), replace: false },
            Call::SendCaptionText { sid: None, text: "HUD line".into(), translation: None, is_final: true, clear_after_ms: None, replace: true },
        ]
    );
    assert_err_status(
        &b,
        "POST",
        "/v1/captions/text",
        &[
            json!({}),
            json!({ "text": "" }),
            json!({ "text": 5 }),
            json!({ "text": "x", "sid": 1 }),
            json!({ "text": "x", "sid": null }),
            json!({ "text": "x", "sid": "" }),
            json!({ "text": "x", "translation": null }),
            json!({ "text": "x", "translation": false }),
            json!({ "text": "x", "final": "yes" }),
            json!({ "text": "x", "clear_after_ms": -1 }),
            json!({ "text": "x", "clear_after_ms": "100" }),
            json!({ "text": "x", "clear_after_ms": 1.5 }),
            json!({ "text": "x", "replace": "no" }),
            json!({ "text": "x", "replace": 0 }),
        ],
        400,
    )
    .await;

    assert_eq!(call_v2(&b, "POST", "/v1/captions/clear", json!({})).await.unwrap().0, 202);
    assert_eq!(call_v2(&b, "POST", "/v1/captions/clear", json!({ "sid": "cap1" })).await.unwrap().0, 202);
    assert_eq!(call_v2(&b, "POST", "/v1/captions/stop", json!({})).await.unwrap().0, 202);
    assert_eq!(call_v2(&b, "POST", "/v1/captions/stop", json!({ "sid": "cap1" })).await.unwrap().0, 202);
    assert_eq!(
        b.take_calls(),
        vec![
            Call::ClearCaptionText(None),
            Call::ClearCaptionText(Some("cap1".into())),
            Call::StopCaptions(None),
            Call::StopCaptions(Some("cap1".into())),
        ]
    );
    assert_err_status(
        &b,
        "POST",
        "/v1/captions/clear",
        &[json!({ "sid": 7 }), json!({ "sid": null }), json!({ "sid": "" })],
        400,
    )
    .await;
    assert_err_status(
        &b,
        "POST",
        "/v1/captions/stop",
        &[json!({ "sid": true }), json!({ "sid": null }), json!({ "sid": "" })],
        400,
    )
    .await;
}

#[tokio::test]
async fn unknown_routes_and_bridge_error_propagation() {
    let b = FakeV2Bridge::new();
    let empty = Map::new();
    for (method, path) in [
        ("GET", "/v1/nope"),
        ("POST", "/v1/glasses/status"),
        ("GET", "/v1/glasses/brightness"),
        ("POST", "/v1/glasses/cards"),
        ("GET", "/v1/assistant/native/asr"),
        ("GET", "/v1/assistant/native/reply"),
        ("GET", "/v1/captions/start"),
        ("DELETE", "/v1/captions"),
    ] {
        assert!(dispatch_v2(&b, method, path, &empty).await.is_none(), "{method} {path}");
    }
    assert!(b.take_calls().is_empty());

    let cases = [
        ("GET", "/v1/glasses/status", json!({}), BridgeError::gateway_timeout("timed out")),
        ("GET", "/v1/glasses/settings", json!({}), BridgeError::service_unavailable("offline")),
        ("PATCH", "/v1/glasses/brightness", json!({ "value": 5 }), BridgeError::service_unavailable("offline")),
        ("PATCH", "/v1/glasses/focus/enabled", json!({ "enabled": true }), BridgeError::new(502, "missing focus policy")),
        ("PATCH", "/v1/glasses/control", json!({ "command": "sync_time" }), BridgeError::conflict("unsettled reply")),
        ("PATCH", "/v1/glasses/assistant", json!({ "command": "set_ai_state", "mode": 1 }), BridgeError::new(502, "write failed")),
        ("POST", "/v1/assistant/native/asr", json!({ "wakeID": "w1", "text": "hi" }), BridgeError::conflict("turn changed")),
        ("POST", "/v1/assistant/native/reply", json!({ "wakeID": "w1", "text": "yo" }), BridgeError::service_unavailable("disconnected")),
        ("POST", "/v1/captions/start", json!({}), BridgeError::gateway_timeout("caption accept timeout")),
        ("POST", "/v1/captions/text", json!({ "text": "hi" }), BridgeError::conflict("no active captions")),
        ("POST", "/v1/captions/clear", json!({}), BridgeError::new(502, "send failed")),
        ("POST", "/v1/captions/stop", json!({}), BridgeError::conflict("sid mismatch")),
    ];
    for (method, path, body, expected) in cases {
        b.set_err(expected.clone());
        assert_eq!(call_v2(&b, method, path, body).await.unwrap_err(), expected, "{method} {path}");
    }
}

#[tokio::test]
async fn outer_routes_enforce_host_bearer_and_json_on_v2_paths() {
    const TOKEN: &str = "v2-test-token-0123456789";
    let coordinator = Arc::new(SessionCoordinator::new(
        TestTransport::new(true),
        TestAudio::new(),
        Duration::from_millis(200),
    ));

    let req = |method: &str, path: &str, host: &str, token: Option<&str>, raw_body: &[u8]| {
        let mut headers = HashMap::new();
        headers.insert("host".into(), host.into());
        if let Some(t) = token {
            headers.insert("authorization".into(), format!("Bearer {t}"));
        }
        Request {
            method: method.into(),
            path: path.into(),
            headers,
            body: raw_body.to_vec(),
            raw_body: raw_body.to_vec(),
            has_query: false,
        }
    };

    for (method, path) in [
        ("GET", "/v1/glasses/status"),
        ("GET", "/v1/glasses/changes"),
        ("PATCH", "/v1/glasses/brightness"),
        ("POST", "/v1/assistant/native/asr"),
        ("POST", "/v1/assistant/native/reply"),
        ("GET", "/v1/captions"),
        ("POST", "/v1/captions/start"),
        ("POST", "/v1/captions/text"),
    ] {
        let evil = req(method, path, "attacker.example:8765", Some(TOKEN), b"{}");
        assert_eq!(route(&coordinator, TOKEN, &evil).await, (403, json!({ "error": "forbidden host header" })));

        let no_auth = req(method, path, "127.0.0.1:8765", None, b"{}");
        assert_eq!(route(&coordinator, TOKEN, &no_auth).await, (401, json!({ "error": "missing or invalid bearer token" })));

        let bad_auth = req(method, path, "127.0.0.1:8765", Some("wrong"), b"{}");
        assert_eq!(route(&coordinator, TOKEN, &bad_auth).await.0, 401);

        let bad_json = req(method, path, "127.0.0.1:8765", Some(TOKEN), b"{broken");
        let (status, body) = route(&coordinator, TOKEN, &bad_json).await;
        assert_eq!(status, 400, "bad JSON on {method} {path}");
        assert!(body["error"].as_str().unwrap().contains("invalid JSON body"));
    }

    assert_eq!(route(&coordinator, TOKEN, &req("GET", "/v1/glasses/changes", "127.0.0.1:8765", Some(TOKEN), b"")).await, (200, json!({ "changes": [] })));
    assert_eq!(route(&coordinator, TOKEN, &req("POST", "/v1/captions/stop", "127.0.0.1:8765", Some(TOKEN), b" \n\t ")).await.0, 400);
    let (status, cap) = route(&coordinator, TOKEN, &req("GET", "/v1/captions", "127.0.0.1:8765", Some(TOKEN), b"")).await;
    assert_eq!((status, cap["active"].clone(), cap["phase"].clone()), (200, json!(false), json!("idle")));
    for non_obj in [&b"[]"[..], b"null", b"\"str\"", b"123", b"true"] {
        let (status, body) = route(&coordinator, TOKEN, &req("POST", "/v1/captions/stop", "127.0.0.1:8765", Some(TOKEN), non_obj)).await;
        assert_eq!((status, body), (400, json!({ "error": "JSON body must be an object" })), "non-object body={}", String::from_utf8_lossy(non_obj));
    }
    for bad_sid in [&br#"{"sid":null}"#[..], br#"{"sid":""}"#] {
        let (status, body) = route(&coordinator, TOKEN, &req("POST", "/v1/captions/stop", "127.0.0.1:8765", Some(TOKEN), bad_sid)).await;
        assert_eq!((status, body), (400, json!({ "error": "sid must be a non-empty string" })));
    }
    assert_eq!(route(&coordinator, TOKEN, &req("PATCH", "/v1/glasses/brightness", "127.0.0.1:8765", Some(TOKEN), b"{}")).await.0, 400);
    assert_eq!(route(&coordinator, TOKEN, &req("POST", "/v1/assistant/native/asr", "127.0.0.1:8765", Some(TOKEN), b"{}")).await.0, 409);
    assert_eq!(route(&coordinator, TOKEN, &req("POST", "/v1/assistant/native/reply", "127.0.0.1:8765", Some(TOKEN), br#"{"wakeID":"w1"}"#)).await.0, 400);
    assert_eq!(route(&coordinator, TOKEN, &req("POST", "/v1/captions/text", "127.0.0.1:8765", Some(TOKEN), b"{}")).await.0, 400);
    assert_eq!(route(&coordinator, TOKEN, &req("GET", "/v1/glasses/does-not-exist", "127.0.0.1:8765", Some(TOKEN), b"")).await, (404, json!({ "error": "route not found" })));
}
