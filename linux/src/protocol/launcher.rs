// Copyright 2026 OpenRayneo Contributors
// SPDX-License-Identifier: Apache-2.0

//! `0x0f` launcher status, settings, dashboard, focus, control, and assistant
//! frame builders and allowlist validators (parity with
//! `Sources/OpenRayneoBridge/GlassesSettingsController.swift`).

use super::messages::build_display_frame;
use super::protobuf::encode_canonical_json;
use super::PROTO_LAUNCHER;
use crate::types::BridgeError;
use serde_json::{json, Map, Value};

/// `0x0f` general status query / unsolicited status push (`generalStatus`).
pub const LAUNCHER_TYPE_STATUS: u64 = 1;
/// `0x0f` state mutation command (`brightness_change`, `focus_mode`).
pub const LAUNCHER_TYPE_STATE_SET: u64 = 2;
/// `0x0f` state mutation reply / live push (`battery_change`, `brightness_change`, `focus_mode`, ...).
pub const LAUNCHER_TYPE_STATE_REPLY: u64 = 3;
/// `0x0f` general settings query / unsolicited settings push (`generalSettings`).
pub const LAUNCHER_TYPE_SETTINGS: u64 = 4;
/// `0x0f` settings/config mutation command (`display_config`, `crown_config`, `sync_time`, ...).
pub const LAUNCHER_TYPE_CONFIG_SET: u64 = 5;
/// `0x0f` settings/config mutation reply / push.
pub const LAUNCHER_TYPE_CONFIG_REPLY: u64 = 6;
/// `0x0f` voice assistant configuration command.
pub const LAUNCHER_TYPE_ASSISTANT_SET: u64 = 16;
/// `0x0f` voice assistant configuration reply / `sync_ai_settings` push.
pub const LAUNCHER_TYPE_ASSISTANT_REPLY: u64 = 17;
/// `0x0f` dashboard layout update command (`dashboard_update`).
pub const LAUNCHER_TYPE_DASHBOARD_SET: u64 = 18;
/// `0x0f` dashboard layout update reply.
pub const LAUNCHER_TYPE_DASHBOARD_REPLY: u64 = 19;

/// Inbound `0x0f` message types recorded into the rolling `/v1/glasses/changes` buffer.
pub const LAUNCHER_CHANGE_TYPES: &[u64] = &[
    LAUNCHER_TYPE_STATUS,
    LAUNCHER_TYPE_STATE_REPLY,
    LAUNCHER_TYPE_SETTINGS,
    LAUNCHER_TYPE_CONFIG_REPLY,
    LAUNCHER_TYPE_ASSISTANT_REPLY,
];

pub const CMD_REQUEST_GENERAL_STATUS: &str = "request_general_status";
pub const CMD_REQUEST_GENERAL_SETTINGS: &str = "request_general_settings";
pub const CMD_BRIGHTNESS_CHANGE: &str = "brightness_change";
pub const CMD_DASHBOARD_UPDATE: &str = "dashboard_update";
pub const CMD_FOCUS_MODE: &str = "focus_mode";
pub const CMD_SYNC_AI_SETTINGS: &str = "sync_ai_settings";

/// Named config routes (`PATCH /v1/glasses/{display,wakeup,units}`).
pub const NAMED_CONFIG_COMMANDS: &[&str] = &[
    "display_config",
    "wakeup_config",
    "system_unints_config",
];

/// Allowlisted `PATCH /v1/glasses/control` commands (`0x0f type=5`).
pub const CONTROL_COMMANDS: &[&str] = &[
    "head_gestures",
    "auto_lock_time",
    "language_change",
    "privacy_config",
    "crown_config",
    "sync_time",
    "device_name_change",
    "system_unints_config",
];

/// Allowlisted `PATCH /v1/glasses/assistant` commands (`0x0f type=16`).
pub const ASSISTANT_COMMANDS: &[&str] = &[
    "set_ai_voice_wakeup",
    "set_ai_work_mode",
    "set_ai_lang",
    "set_ai_model_str",
    "set_ai_wakeup_word",
    "set_ai_state",
];

/// Encodes `value` as a compact canonical UTF-8 JSON string for `payload.data`.
pub fn encode_json_string(value: &Value) -> Result<String, BridgeError> {
    let bytes = encode_canonical_json(value)?;
    String::from_utf8(bytes)
        .map_err(|e| BridgeError::internal(format!("JSON UTF-8 encoding failed: {e}")))
}

pub fn is_allowed_named_config(cmd: &str) -> bool {
    NAMED_CONFIG_COMMANDS.contains(&cmd)
}

pub fn is_allowed_control_command(cmd: &str) -> bool {
    CONTROL_COMMANDS.contains(&cmd)
}

pub fn is_allowed_assistant_command(cmd: &str) -> bool {
    ASSISTANT_COMMANDS.contains(&cmd)
}

pub fn validate_named_config(cmd: &str) -> Result<(), BridgeError> {
    if is_allowed_named_config(cmd) {
        Ok(())
    } else {
        Err(BridgeError::bad_request(format!("Unknown config command: {cmd}")))
    }
}

pub fn validate_control_command(cmd: &str) -> Result<(), BridgeError> {
    if is_allowed_control_command(cmd) {
        Ok(())
    } else {
        Err(BridgeError::bad_request("Unknown settings command"))
    }
}

pub fn validate_assistant_command(cmd: &str, mode: i64) -> Result<(), BridgeError> {
    if !is_allowed_assistant_command(cmd) {
        return Err(BridgeError::bad_request("Unknown voice assistant command"));
    }
    if cmd == "set_ai_wakeup_word" && !matches!(mode, 1 | 2) {
        return Err(BridgeError::bad_request(
            "set_ai_wakeup_word requires mode 1 or 2",
        ));
    }
    Ok(())
}

/// Normalizes assistant `mode` to its wire value (`GlassesSettingsController.swift:72-80`).
pub fn normalize_assistant_wire_mode(cmd: &str, mode: i64) -> i64 {
    match cmd {
        "set_ai_state" | "set_ai_voice_wakeup" | "set_ai_work_mode" => i64::from(mode != 0),
        "set_ai_model_str" => 0,
        _ => mode,
    }
}

/// Builds a `0x0f` launcher frame with envelope `{"cmd": cmd, "payload": payload}`.
pub fn build_launcher_frame(
    sequence: u16,
    msg_type: u64,
    cmd: &str,
    payload: Value,
) -> Result<Vec<u8>, BridgeError> {
    let body = json!({ "cmd": cmd, "payload": payload });
    build_display_frame(PROTO_LAUNCHER, sequence, msg_type, &body)
}

/// `0x0f type=1` `request_general_status`.
pub fn build_request_general_status_frame(sequence: u16) -> Result<Vec<u8>, BridgeError> {
    build_launcher_frame(
        sequence,
        LAUNCHER_TYPE_STATUS,
        CMD_REQUEST_GENERAL_STATUS,
        json!({ "value": 0, "mode": 0, "data": "" }),
    )
}

/// `0x0f type=4` `request_general_settings`.
pub fn build_request_general_settings_frame(sequence: u16) -> Result<Vec<u8>, BridgeError> {
    build_launcher_frame(
        sequence,
        LAUNCHER_TYPE_SETTINGS,
        CMD_REQUEST_GENERAL_SETTINGS,
        json!({ "value": 0, "mode": 0, "data": "" }),
    )
}

/// `0x0f type=2` `brightness_change`.
pub fn build_brightness_change_frame(sequence: u16, value: i64) -> Result<Vec<u8>, BridgeError> {
    build_launcher_frame(
        sequence,
        LAUNCHER_TYPE_STATE_SET,
        CMD_BRIGHTNESS_CHANGE,
        json!({ "value": value, "mode": 0, "data": "" }),
    )
}

/// Validates and prepares the JSON-string `payload.data` for `dashboard_update`.
/// Never fabricates `widgets_data` (per `docs/protocol.md:313`).
pub fn encode_dashboard_data(body: &Map<String, Value>) -> Result<String, BridgeError> {
    if body.contains_key("widgets_data") {
        return Err(BridgeError::bad_request(
            "dashboard_update does not accept widgets_data",
        ));
    }
    if let Some(v) = body.get("simple_mode") {
        if v.as_i64().is_none() {
            return Err(BridgeError::bad_request("simple_mode must be an integer"));
        }
    }
    if let Some(v) = body.get("widgets") {
        let Some(items) = v.as_array() else {
            return Err(BridgeError::bad_request("widgets must be an array of integers"));
        };
        if items.iter().any(|item| item.as_i64().is_none()) {
            return Err(BridgeError::bad_request("widgets must be an array of integers"));
        }
    }
    encode_json_string(&Value::Object(body.clone()))
}

/// `0x0f type=18` `dashboard_update` with Unix seconds `ts` string.
pub fn build_dashboard_update_frame(
    sequence: u16,
    body: &Map<String, Value>,
    unix_secs: u64,
) -> Result<Vec<u8>, BridgeError> {
    let data = encode_dashboard_data(body)?;
    build_launcher_frame(
        sequence,
        LAUNCHER_TYPE_DASHBOARD_SET,
        CMD_DASHBOARD_UPDATE,
        json!({
            "value": 0,
            "mode": 0,
            "data": data,
            "ts": unix_secs.to_string(),
        }),
    )
}

/// `0x0f type=5` named config (`display_config`, `wakeup_config`, `system_unints_config`).
pub fn build_named_config_frame(
    sequence: u16,
    cmd: &str,
    body: &Map<String, Value>,
) -> Result<Vec<u8>, BridgeError> {
    validate_named_config(cmd)?;
    let data = encode_json_string(&Value::Object(body.clone()))?;
    build_launcher_frame(
        sequence,
        LAUNCHER_TYPE_CONFIG_SET,
        cmd,
        json!({ "value": 0, "mode": 0, "data": data }),
    )
}

/// Encodes `control` `data` as a JSON string (object -> JSON string, string -> as-is, null/none -> "").
pub fn encode_control_data(data: Option<&Value>) -> Result<String, BridgeError> {
    match data {
        None | Some(Value::Null) => Ok(String::new()),
        Some(Value::String(text)) => Ok(text.clone()),
        Some(obj @ Value::Object(_)) => encode_json_string(obj),
        Some(_) => Err(BridgeError::bad_request(
            "control data must be an object or string",
        )),
    }
}

/// `0x0f type=5` allowlisted `control` command.
pub fn build_control_frame(
    sequence: u16,
    command: &str,
    value: i64,
    mode: i64,
    data: Option<&Value>,
) -> Result<Vec<u8>, BridgeError> {
    validate_control_command(command)?;
    let data_str = encode_control_data(data)?;
    build_launcher_frame(
        sequence,
        LAUNCHER_TYPE_CONFIG_SET,
        command,
        json!({ "value": value, "mode": mode, "data": data_str }),
    )
}

/// `0x0f type=16` allowlisted `assistant` command with upstream `wireMode` normalization.
pub fn build_assistant_frame(
    sequence: u16,
    command: &str,
    mode: i64,
    data: Option<&str>,
) -> Result<Vec<u8>, BridgeError> {
    validate_assistant_command(command, mode)?;
    let wire_mode = normalize_assistant_wire_mode(command, mode);
    let wire_data = if command == "set_ai_model_str" {
        data.unwrap_or("")
    } else {
        ""
    };
    build_launcher_frame(
        sequence,
        LAUNCHER_TYPE_ASSISTANT_SET,
        command,
        json!({ "value": 0, "mode": wire_mode, "data": wire_data }),
    )
}

/// `0x0f type=2` `focus_mode` full policy update (`data.type = 2`, Swift lines 81-85).
pub fn build_focus_policy_frame(
    sequence: u16,
    body: &Map<String, Value>,
) -> Result<Vec<u8>, BridgeError> {
    let enabled = body.get("enabled").and_then(Value::as_bool) == Some(true);
    let enable_glass_close = body.get("enableGlassClose").and_then(Value::as_bool) != Some(false);
    let automatic = body.get("automatic").and_then(Value::as_bool) == Some(true);
    let begin = body.get("begin").and_then(Value::as_str).unwrap_or("09:00");
    let end = body.get("end").and_then(Value::as_str).unwrap_or("18:00");
    let weekday: Vec<i64> = body
        .get("weekday")
        .and_then(Value::as_array)
        .and_then(|arr| arr.iter().map(Value::as_i64).collect::<Option<Vec<_>>>())
        .unwrap_or_else(|| (0..=6).collect());
    let policy = json!({
        "type": 2,
        "auto": i64::from(automatic),
        "begin": begin,
        "end": end,
        "weekday": weekday,
    });
    let data = encode_json_string(&policy)?;
    build_launcher_frame(
        sequence,
        LAUNCHER_TYPE_STATE_SET,
        CMD_FOCUS_MODE,
        json!({
            "value": i64::from(enabled),
            "mode": i64::from(enable_glass_close),
            "data": data,
        }),
    )
}

/// Extracts `(policy_object, enableGlassClose)` from a `generalStatus` reply (`502` if missing).
pub fn extract_focus_policy(status: &Value) -> Result<(Map<String, Value>, i64), BridgeError> {
    let focus = status
        .get("generalStatus")
        .and_then(|s| s.get("focusMode"))
        .and_then(Value::as_object)
        .ok_or_else(|| BridgeError::new(502, "glasses did not return current focus policy"))?;
    let policy = focus
        .get("policy")
        .and_then(Value::as_object)
        .cloned()
        .ok_or_else(|| BridgeError::new(502, "glasses did not return current focus policy"))?;
    let enable_glass_close = focus
        .get("enableGlassClose")
        .and_then(Value::as_i64)
        .ok_or_else(|| BridgeError::new(502, "glasses did not return current focus policy"))?;
    Ok((policy, enable_glass_close))
}

/// `0x0f type=2` `focus_mode` manual toggle preserving the freshly read policy (`data.type = 1`).
pub fn build_focus_enabled_frame(
    sequence: u16,
    enabled: bool,
    enable_glass_close: i64,
    policy: &Map<String, Value>,
) -> Result<Vec<u8>, BridgeError> {
    let mut updated = policy.clone();
    updated.insert("type".to_string(), json!(1));
    let data = encode_json_string(&Value::Object(updated))?;
    build_launcher_frame(
        sequence,
        LAUNCHER_TYPE_STATE_SET,
        CMD_FOCUS_MODE,
        json!({
            "value": i64::from(enabled),
            "mode": enable_glass_close,
            "data": data,
        }),
    )
}

#[cfg(test)]
mod tests {
    use super::super::codec::decode_data_frame;
    use super::*;

    fn decode(frame: Vec<u8>) -> (u64, Value) {
        let msg = decode_data_frame(&frame).expect("valid 0x0f frame");
        assert_eq!(msg.protocol_id, PROTO_LAUNCHER);
        assert_eq!(msg.version, Some(1));
        (msg.message_type.expect("msg type"), msg.json.expect("json body"))
    }

    #[test]
    fn status_settings_and_brightness_frames_encode_exact_envelopes() {
        let (ty, body) = decode(build_request_general_status_frame(0x4000).unwrap());
        assert_eq!(ty, LAUNCHER_TYPE_STATUS);
        assert_eq!(body, json!({"cmd": "request_general_status", "payload": {"value": 0, "mode": 0, "data": ""}}));

        let (ty, body) = decode(build_request_general_settings_frame(0x4001).unwrap());
        assert_eq!(ty, LAUNCHER_TYPE_SETTINGS);
        assert_eq!(body, json!({"cmd": "request_general_settings", "payload": {"value": 0, "mode": 0, "data": ""}}));

        let (ty, body) = decode(build_brightness_change_frame(0x4002, 7).unwrap());
        assert_eq!(ty, LAUNCHER_TYPE_STATE_SET);
        assert_eq!(body, json!({"cmd": "brightness_change", "payload": {"value": 7, "mode": 0, "data": ""}}));
    }

    #[test]
    fn dashboard_update_uses_json_string_data_unix_ts_and_forbids_widgets_data() {
        let mut body = Map::new();
        body.insert("simple_mode".into(), json!(0));
        body.insert("widgets".into(), json!([]));
        let (ty, decoded) = decode(build_dashboard_update_frame(0x4003, &body, 1_700_000_123).unwrap());
        assert_eq!(ty, LAUNCHER_TYPE_DASHBOARD_SET);
        assert_eq!(decoded["cmd"], "dashboard_update");
        assert_eq!(decoded["payload"]["ts"], "1700000123");
        let data_str = decoded["payload"]["data"].as_str().expect("payload.data must be string");
        let parsed: Value = serde_json::from_str(data_str).unwrap();
        assert_eq!(parsed, json!({"simple_mode": 0, "widgets": []}));
        assert!(parsed.get("widgets_data").is_none());

        body.insert("widgets_data".into(), json!([]));
        assert_eq!(build_dashboard_update_frame(0x4004, &body, 1).unwrap_err().status, 400);
    }

    #[test]
    fn named_config_and_control_enforce_allowlists_and_string_data() {
        let mut cfg = Map::new();
        cfg.insert("height".into(), json!(2));
        cfg.insert("distance".into(), json!(3));
        let (ty, body) = decode(build_named_config_frame(0x4005, "display_config", &cfg).unwrap());
        assert_eq!(ty, LAUNCHER_TYPE_CONFIG_SET);
        assert_eq!(body["cmd"], "display_config");
        assert_eq!(body["payload"]["data"], r#"{"distance":3,"height":2}"#);
        assert_eq!(build_named_config_frame(0x4005, "unknown_cfg", &cfg).unwrap_err().status, 400);

        let crown = json!({"double": 0, "longPress": 1});
        let (ty, body) = decode(build_control_frame(0x4006, "crown_config", 1, 0, Some(&crown)).unwrap());
        assert_eq!(ty, LAUNCHER_TYPE_CONFIG_SET);
        assert_eq!(body["cmd"], "crown_config");
        assert_eq!(body["payload"]["value"], 1);
        assert_eq!(body["payload"]["data"], r#"{"double":0,"longPress":1}"#);

        let (_, rename) = decode(build_control_frame(0x4007, "device_name_change", 0, 0, Some(&json!("RayNeo"))).unwrap());
        assert_eq!(rename["payload"]["data"], "RayNeo");
        assert_eq!(build_control_frame(0x4008, "factory_reset", 1, 0, None).unwrap_err().status, 400);
        assert_eq!(build_control_frame(0x4009, "sync_time", 0, 0, Some(&json!([1, 2]))).unwrap_err().status, 400);
    }

    #[test]
    fn assistant_commands_validate_wakeup_word_and_normalize_wire_mode() {
        let (ty, body) = decode(build_assistant_frame(0x4010, "set_ai_voice_wakeup", 5, Some("ignored")).unwrap());
        assert_eq!(ty, LAUNCHER_TYPE_ASSISTANT_SET);
        assert_eq!(body["payload"], json!({"value": 0, "mode": 1, "data": ""}));

        let (_, body) = decode(build_assistant_frame(0x4011, "set_ai_state", 0, None).unwrap());
        assert_eq!(body["payload"]["mode"], 0);

        let (_, body) = decode(build_assistant_frame(0x4012, "set_ai_work_mode", 2, None).unwrap());
        assert_eq!(body["payload"]["mode"], 1);

        let (_, body) = decode(build_assistant_frame(0x4013, "set_ai_lang", 3, None).unwrap());
        assert_eq!(body["payload"], json!({"value": 0, "mode": 3, "data": ""}));

        let (_, body) = decode(build_assistant_frame(0x4014, "set_ai_model_str", 9, Some("gpt")).unwrap());
        assert_eq!(body["payload"], json!({"value": 0, "mode": 0, "data": "gpt"}));

        let (_, body) = decode(build_assistant_frame(0x4015, "set_ai_wakeup_word", 2, None).unwrap());
        assert_eq!(body["payload"], json!({"value": 0, "mode": 2, "data": ""}));

        assert_eq!(build_assistant_frame(0x4016, "set_ai_wakeup_word", 3, None).unwrap_err().status, 400);
        assert_eq!(build_assistant_frame(0x4017, "set_ai_wakeup_word", 0, None).unwrap_err().status, 400);
        assert_eq!(build_assistant_frame(0x4018, "set_ai_timbre", 1, None).unwrap_err().status, 400);
    }

    #[test]
    fn focus_policy_and_enabled_frames_preserve_swift_parity() {
        let mut req = Map::new();
        req.insert("enabled".into(), json!(true));
        let (ty, body) = decode(build_focus_policy_frame(0x4020, &req).unwrap());
        assert_eq!(ty, LAUNCHER_TYPE_STATE_SET);
        assert_eq!(body["cmd"], "focus_mode");
        assert_eq!(body["payload"]["value"], 1);
        assert_eq!(body["payload"]["mode"], 1); // enableGlassClose defaults true
        let policy: Value = serde_json::from_str(body["payload"]["data"].as_str().unwrap()).unwrap();
        assert_eq!(policy, json!({"type": 2, "auto": 0, "begin": "09:00", "end": "18:00", "weekday": [0, 1, 2, 3, 4, 5, 6]}));

        let status = json!({
            "generalStatus": {
                "focusMode": {
                    "enable": 0,
                    "enableGlassClose": 0,
                    "policy": {"type": 2, "auto": 1, "begin": "22:00", "end": "07:00", "weekday": [1, 2, 3]}
                }
            }
        });
        let (pol, close) = extract_focus_policy(&status).unwrap();
        assert_eq!(close, 0);
        let (_, toggled) = decode(build_focus_enabled_frame(0x4021, true, close, &pol).unwrap());
        assert_eq!(toggled["payload"]["value"], 1);
        assert_eq!(toggled["payload"]["mode"], 0);
        let toggled_pol: Value = serde_json::from_str(toggled["payload"]["data"].as_str().unwrap()).unwrap();
        assert_eq!(toggled_pol["type"], 1);
        assert_eq!(toggled_pol["begin"], "22:00");
        assert_eq!(toggled_pol["weekday"], json!([1, 2, 3]));

        assert_eq!(extract_focus_policy(&json!({"generalStatus": {}})).unwrap_err().status, 502);
    }
}
