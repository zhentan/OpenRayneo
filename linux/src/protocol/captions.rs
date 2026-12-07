// Copyright 2026 OpenRayneo Contributors
// SPDX-License-Identifier: Apache-2.0

//! `0x13` live captions (`20x5` temporary display) wire protocol constants,
//! option validation, `effective_config` matching, and frame builders.
//!
//! Uses [`build_display_frame`] over [`PROTO_CAPTIONS`] (`0x13`), which
//! enforces the `MAX_FRAME_PAYLOAD` (`65_531` bytes) wire frame budget.

use super::messages::build_display_frame;
use super::PROTO_CAPTIONS;
use crate::types::BridgeError;
use serde_json::{json, Map, Value};

/// `0x13` host → glasses start captions session.
pub const CAPTIONS_TYPE_START: u64 = 1;
/// `0x13` glasses → host start result (`code=1` accepted).
pub const CAPTIONS_TYPE_START_RESULT: u64 = 2;
/// `0x13` bidirectional captions exit (`reason_code=10` host close).
pub const CAPTIONS_TYPE_EXIT: u64 = 3;
/// `0x13` glasses → host audio packet (ignored; PipeWire is not started).
pub const CAPTIONS_TYPE_AUDIO: u64 = 4;
/// `0x13` host → glasses caption text / clear (`mode=3`).
pub const CAPTIONS_TYPE_TEXT: u64 = 5;
/// `0x13` host → glasses temporary layout configuration request.
pub const CAPTIONS_TYPE_LAYOUT: u64 = 7;
/// `0x13` glasses → host layout configuration result (`code=1`, `effective_config`).
pub const CAPTIONS_TYPE_LAYOUT_RESULT: u64 = 8;

/// Host-initiated `0x13 type=3` exit reason code (matches `GlassesDisplay.kt` / `DisplayController.swift`).
pub const CAPTIONS_EXIT_REASON_CODE: i64 = 10;
/// Full-width ideographic space used for grid clear and refresh-prepend frames.
pub const CAPTIONS_BLANK: &str = "\u{3000}";
/// Default source/target language for `0x13 type=1`.
pub const CAPTIONS_DEFAULT_LANGUAGE: &str = "en-US";

/// Temporary `0x13 type=7` layout parameters (default: `20x5` temporary grid).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CaptionLayoutConfig {
    pub font_size: i64,
    pub content_width: i64,
    pub max_lines: i64,
    pub position: String,
    pub is_display: bool,
    pub straight_view: String,
}

impl Default for CaptionLayoutConfig {
    fn default() -> Self {
        Self {
            font_size: 2,
            content_width: 100,
            max_lines: 5,
            position: "center".to_string(),
            is_display: true,
            straight_view: "original".to_string(),
        }
    }
}

/// Validated overrides for `POST /v1/captions/start`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CaptionStartOptions {
    pub sid: Option<String>,
    pub layout: CaptionLayoutConfig,
    pub source_language: String,
    pub target_language: String,
    pub crown_dismiss: bool,
}

impl CaptionStartOptions {
    /// Validates and applies defaults for `POST /v1/captions/start` overrides.
    pub fn from_body(body: &Map<String, Value>) -> Result<Self, BridgeError> {
        parse_start_options(body)
    }
}

fn opt_int(body: &Map<String, Value>, key: &str, default: i64, min: i64, max: i64) -> Result<i64, BridgeError> {
    match body.get(key) {
        None | Some(Value::Null) => Ok(default),
        Some(value) => {
            let v = value
                .as_i64()
                .ok_or_else(|| BridgeError::bad_request(format!("{key} must be an integer")))?;
            if !(min..=max).contains(&v) {
                return Err(BridgeError::bad_request(format!(
                    "{key} must be between {min} and {max}"
                )));
            }
            Ok(v)
        }
    }
}

fn opt_str(body: &Map<String, Value>, key: &str, default: &str) -> Result<String, BridgeError> {
    match body.get(key) {
        None | Some(Value::Null) => Ok(default.to_string()),
        Some(Value::String(s)) if !s.trim().is_empty() => Ok(s.clone()),
        Some(Value::String(_)) => Err(BridgeError::bad_request(format!("{key} must not be empty"))),
        Some(_) => Err(BridgeError::bad_request(format!("{key} must be a string"))),
    }
}

fn opt_bool(body: &Map<String, Value>, key: &str, default: bool) -> Result<bool, BridgeError> {
    match body.get(key) {
        None => Ok(default),
        Some(Value::Bool(b)) => Ok(*b),
        Some(_) => Err(BridgeError::bad_request(format!("{key} must be a boolean"))),
    }
}

fn opt_sid(body: &Map<String, Value>) -> Result<Option<String>, BridgeError> {
    match body.get("sid") {
        None => Ok(None),
        Some(Value::String(s))
            if s.len() == 32 && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')) =>
        {
            Ok(Some(s.clone()))
        }
        Some(_) => Err(BridgeError::bad_request(
            "sid must be a 32-character lowercase hex string",
        )),
    }
}

/// Validates and applies defaults for `POST /v1/captions/start` overrides.
pub fn parse_start_options(body: &Map<String, Value>) -> Result<CaptionStartOptions, BridgeError> {
    let d = CaptionLayoutConfig::default();
    let sid = opt_sid(body)?;
    let font_size = opt_int(body, "font_size", d.font_size, 1, 5)?;
    let content_width = opt_int(body, "content_width", d.content_width, 1, 100)?;
    let max_lines = opt_int(body, "max_lines", d.max_lines, 1, 10)?;
    let position = opt_str(body, "position", &d.position)?;
    let is_display = opt_bool(body, "is_display", d.is_display)?;
    let straight_view = opt_str(body, "straight_view", &d.straight_view)?;
    if straight_view != "original" && straight_view != "translation" {
        return Err(BridgeError::bad_request(
            "straight_view must be 'original' or 'translation'",
        ));
    }
    Ok(CaptionStartOptions {
        sid,
        layout: CaptionLayoutConfig {
            font_size,
            content_width,
            max_lines,
            position,
            is_display,
            straight_view,
        },
        source_language: opt_str(body, "source_language", CAPTIONS_DEFAULT_LANGUAGE)?,
        target_language: opt_str(body, "target_language", CAPTIONS_DEFAULT_LANGUAGE)?,
        crown_dismiss: opt_bool(body, "crown_dismiss", true)?,
    })
}

/// Verifies `0x13 type=8` reply has `code == 1` and matching `effective_config`
/// (`font_size`, `content_width`, `max_lines`, and `is_display` when present),
/// returning the `effective_config` object.
pub fn effective_config_matches(reply: &Value, expected: &CaptionLayoutConfig) -> Option<Value> {
    if reply.get("code").and_then(Value::as_i64) != Some(1) {
        return None;
    }
    let cfg = reply.get("effective_config").filter(|v| v.is_object())?;
    let is_display_ok = cfg
        .get("is_display")
        .is_none_or(|v| v.as_bool() == Some(expected.is_display));
    let ok = cfg.get("font_size").and_then(Value::as_i64) == Some(expected.font_size)
        && cfg.get("content_width").and_then(Value::as_i64) == Some(expected.content_width)
        && cfg.get("max_lines").and_then(Value::as_i64) == Some(expected.max_lines)
        && is_display_ok;
    ok.then(|| cfg.clone())
}

/// `0x13 type=1` translation-mode start frame for `sid`.
pub fn build_captions_start_frame(
    sequence: u16,
    sid: &str,
    source_language: &str,
    target_language: &str,
) -> Result<Vec<u8>, BridgeError> {
    let body = json!({
        "sid": sid,
        "trigger": 1,
        "force": false,
        "code": 0,
        "settings": {
            "mode": "translation",
            "source_language": source_language,
            "target_language": target_language,
            "save_audio": false,
            "direction": "ahead",
        },
    });
    build_display_frame(PROTO_CAPTIONS, sequence, CAPTIONS_TYPE_START, &body)
}

/// `0x13 type=7` temporary layout configuration frame for `sid`.
pub fn build_captions_layout_frame(
    sequence: u16,
    sid: &str,
    config: &CaptionLayoutConfig,
) -> Result<Vec<u8>, BridgeError> {
    let body = json!({
        "sid": sid,
        "force": false,
        "scope": "temporary",
        "config": {
            "font_size": config.font_size,
            "content_width": config.content_width,
            "max_lines": config.max_lines,
            "position": config.position,
            "is_display": config.is_display,
            "straight_view": config.straight_view,
        },
    });
    build_display_frame(PROTO_CAPTIONS, sequence, CAPTIONS_TYPE_LAYOUT, &body)
}

/// `0x13 type=5` caption text frame (`mode=3`, `status=1` final / `0` partial).
pub fn build_captions_text_frame(
    sequence: u16,
    sid: &str,
    text: &str,
    translation: Option<&str>,
    is_final: bool,
) -> Result<Vec<u8>, BridgeError> {
    let mut content = Map::new();
    content.insert("source_transcript".to_string(), json!(text));
    if let Some(translation) = translation {
        content.insert("target_translation".to_string(), json!(translation));
    }
    let body = json!({
        "sid": sid,
        "mode": 3,
        "status": i32::from(is_final),
        "content": Value::Object(content),
    });
    build_display_frame(PROTO_CAPTIONS, sequence, CAPTIONS_TYPE_TEXT, &body)
}

/// `0x13 type=5` clear frame blanking both `source_transcript` and `target_translation`.
pub fn build_captions_clear_frame(sequence: u16, sid: &str) -> Result<Vec<u8>, BridgeError> {
    build_captions_text_frame(sequence, sid, CAPTIONS_BLANK, Some(CAPTIONS_BLANK), true)
}

/// `0x13 type=3` captions exit frame (`reason_code=10`).
pub fn build_captions_exit_frame(sequence: u16, sid: &str) -> Result<Vec<u8>, BridgeError> {
    let body = json!({
        "sid": sid,
        "reason_code": CAPTIONS_EXIT_REASON_CODE,
        "text": "",
    });
    build_display_frame(PROTO_CAPTIONS, sequence, CAPTIONS_TYPE_EXIT, &body)
}

#[cfg(test)]
mod tests {
    use super::super::codec::decode_data_frame;
    use super::super::MAX_FRAME_PAYLOAD;
    use super::*;

    #[test]
    fn start_layout_and_exit_frames_match_wire_contract() {
        let start = build_captions_start_frame(0x4001, "abcdef0123456789", "en-US", "zh-CN")
            .expect("start frame");
        let decoded = decode_data_frame(&start).expect("decode start");
        assert_eq!(
            (decoded.protocol_id, decoded.sequence, decoded.version, decoded.message_type),
            (PROTO_CAPTIONS, 0x4001, Some(1), Some(CAPTIONS_TYPE_START))
        );
        let body = decoded.json.expect("start json");
        assert_eq!(body["sid"], "abcdef0123456789");
        assert_eq!(body["trigger"], 1);
        assert_eq!(body["force"], false);
        assert_eq!(body["code"], 0);
        assert_eq!(body["settings"]["mode"], "translation");
        assert_eq!(body["settings"]["source_language"], "en-US");
        assert_eq!(body["settings"]["target_language"], "zh-CN");
        assert_eq!(body["settings"]["save_audio"], false);
        assert_eq!(body["settings"]["direction"], "ahead");

        let cfg = CaptionLayoutConfig::default();
        let layout = build_captions_layout_frame(0x4002, "abcdef0123456789", &cfg)
            .expect("layout frame");
        let decoded_layout = decode_data_frame(&layout).expect("decode layout");
        assert_eq!(
            (decoded_layout.protocol_id, decoded_layout.sequence, decoded_layout.message_type),
            (PROTO_CAPTIONS, 0x4002, Some(CAPTIONS_TYPE_LAYOUT))
        );
        let layout_body = decoded_layout.json.expect("layout json");
        assert_eq!(layout_body["sid"], "abcdef0123456789");
        assert_eq!(layout_body["force"], false);
        assert_eq!(layout_body["scope"], "temporary");
        assert_eq!(layout_body["config"]["font_size"], 2);
        assert_eq!(layout_body["config"]["content_width"], 100);
        assert_eq!(layout_body["config"]["max_lines"], 5);
        assert_eq!(layout_body["config"]["position"], "center");
        assert_eq!(layout_body["config"]["is_display"], true);
        assert_eq!(layout_body["config"]["straight_view"], "original");

        let exit = build_captions_exit_frame(0x4003, "abcdef0123456789").expect("exit frame");
        let decoded_exit = decode_data_frame(&exit).expect("decode exit");
        assert_eq!(
            (decoded_exit.protocol_id, decoded_exit.sequence, decoded_exit.message_type),
            (PROTO_CAPTIONS, 0x4003, Some(CAPTIONS_TYPE_EXIT))
        );
        assert_eq!(
            decoded_exit.json.expect("exit json"),
            json!({"sid": "abcdef0123456789", "reason_code": 10, "text": ""})
        );
    }

    #[test]
    fn text_and_clear_frames_match_display_contract_and_budget() {
        let final_frame =
            build_captions_text_frame(0x4010, "sid-1", "HUD line 1", None, true).expect("text");
        let decoded = decode_data_frame(&final_frame).expect("decode text");
        assert_eq!(
            (decoded.protocol_id, decoded.sequence, decoded.message_type),
            (PROTO_CAPTIONS, 0x4010, Some(CAPTIONS_TYPE_TEXT))
        );
        let body = decoded.json.expect("text json");
        assert_eq!(body["sid"], "sid-1");
        assert_eq!(body["mode"], 3);
        assert_eq!(body["status"], 1);
        assert_eq!(body["content"]["source_transcript"], "HUD line 1");
        assert!(body["content"].get("target_translation").is_none());
        assert!(body["content"].get("keyword_info").is_none());

        let partial = build_captions_text_frame(0x4011, "sid-1", "Hello", Some("你好"), false)
            .expect("partial");
        let partial_body = decode_data_frame(&partial).expect("decode partial").json.unwrap();
        assert_eq!(partial_body["status"], 0);
        assert_eq!(partial_body["content"]["source_transcript"], "Hello");
        assert_eq!(partial_body["content"]["target_translation"], "你好");

        let clear = build_captions_clear_frame(0x4012, "sid-1").expect("clear");
        let clear_body = decode_data_frame(&clear).expect("decode clear").json.unwrap();
        assert_eq!(clear_body["sid"], "sid-1");
        assert_eq!(clear_body["mode"], 3);
        assert_eq!(clear_body["status"], 1);
        assert_eq!(clear_body["content"]["source_transcript"], CAPTIONS_BLANK);
        assert_eq!(clear_body["content"]["target_translation"], CAPTIONS_BLANK);

        let huge = "x".repeat(MAX_FRAME_PAYLOAD);
        let err = build_captions_text_frame(0x4013, "sid-1", &huge, None, true).unwrap_err();
        assert_eq!(err.status, 413);
    }

    #[test]
    fn start_options_validation_and_effective_config_matching() {
        let defaults = CaptionStartOptions::from_body(&Map::new()).expect("defaults");
        assert_eq!(defaults.sid, None);
        assert_eq!(defaults.layout, CaptionLayoutConfig::default());
        assert!(defaults.layout.is_display);
        assert_eq!((defaults.source_language.as_str(), defaults.target_language.as_str()), ("en-US", "en-US"));
        assert!(defaults.crown_dismiss);

        let valid_sid = "0123456789abcdef0123456789abcdef";
        let custom_body = json!({"sid": valid_sid, "is_display": false});
        let custom = CaptionStartOptions::from_body(custom_body.as_object().unwrap()).expect("custom");
        assert_eq!(custom.sid.as_deref(), Some(valid_sid));
        assert!(!custom.layout.is_display);
        let hidden_layout = build_captions_layout_frame(0x4004, valid_sid, &custom.layout).expect("hidden layout");
        let hidden_body = decode_data_frame(&hidden_layout).expect("decode hidden").json.unwrap();
        assert_eq!(hidden_body["config"]["is_display"], false);

        let bad_cases = [
            json!({"font_size": 0}),
            json!({"font_size": "2"}),
            json!({"content_width": 101}),
            json!({"max_lines": 0}),
            json!({"position": ""}),
            json!({"straight_view": "sideways"}),
            json!({"crown_dismiss": "true"}),
            json!({"crown_dismiss": null}),
            json!({"source_language": 123}),
            json!({"is_display": "false"}),
            json!({"is_display": 0}),
            json!({"is_display": null}),
            json!({"sid": ""}),
            json!({"sid": null}),
            json!({"sid": 12345}),
            json!({"sid": "0123456789abcdef0123456789abcde"}),
            json!({"sid": "0123456789abcdef0123456789abcdef0"}),
            json!({"sid": "0123456789ABCDEF0123456789abcdef"}),
            json!({"sid": "0123456789abcdef0123456789abcdeg"}),
            json!({"sid": "01234567-89ab-cdef-0123-456789abcdef"}),
        ];
        for case in bad_cases {
            let err = CaptionStartOptions::from_body(case.as_object().unwrap()).unwrap_err();
            assert_eq!(err.status, 400, "case {case}");
        }

        let cfg = CaptionLayoutConfig::default();
        let good = json!({"code": 1, "effective_config": {"font_size": 2, "content_width": 100, "max_lines": 5}});
        assert!(effective_config_matches(&good, &cfg).is_some());
        let good_display = json!({"code": 1, "effective_config": {"font_size": 2, "content_width": 100, "max_lines": 5, "is_display": true}});
        assert!(effective_config_matches(&good_display, &cfg).is_some());
        let wrong_display = json!({"code": 1, "effective_config": {"font_size": 2, "content_width": 100, "max_lines": 5, "is_display": false}});
        assert!(effective_config_matches(&wrong_display, &cfg).is_none());
        let bad_display_type = json!({"code": 1, "effective_config": {"font_size": 2, "content_width": 100, "max_lines": 5, "is_display": "true"}});
        assert!(effective_config_matches(&bad_display_type, &cfg).is_none());
        let hidden_cfg = CaptionLayoutConfig { is_display: false, ..CaptionLayoutConfig::default() };
        assert!(effective_config_matches(&wrong_display, &hidden_cfg).is_some());
        assert!(effective_config_matches(&good_display, &hidden_cfg).is_none());
        assert!(effective_config_matches(&good, &hidden_cfg).is_some());
        let wrong_lines = json!({"code": 1, "effective_config": {"font_size": 2, "content_width": 100, "max_lines": 3}});
        assert!(effective_config_matches(&wrong_lines, &cfg).is_none());
        let missing_cfg = json!({"code": 1});
        assert!(effective_config_matches(&missing_cfg, &cfg).is_none());
        let bad_code = json!({"code": 2, "effective_config": {"font_size": 2, "content_width": 100, "max_lines": 5}});
        assert!(effective_config_matches(&bad_code, &cfg).is_none());
    }
}
