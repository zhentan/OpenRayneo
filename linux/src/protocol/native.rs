// Copyright 2026 OpenRayneo Contributors
// SPDX-License-Identifier: Apache-2.0

//! `0x0d` native assistant ASR echo and scrollable reply payload builders.
//!
//! Field names and message types mirror `Sources/OpenRayneoBridge/NativeAssistantPayload.swift`
//! and `NativeAssistantController.swift:152-182`.

use super::messages::build_native_assistant_control_frame;
use crate::types::BridgeError;
use serde_json::json;

/// `0x0d` host → glasses VAD indicator (`{"rc": 1}` start, `{"rc": 2}` end).
pub const NATIVE_TYPE_VAD: u64 = 4;
/// `0x0d` host → glasses ASR transcript echo (`{"text": ..., "final": ...}`).
pub const NATIVE_TYPE_ASR: u64 = 5;
/// `0x0d` host → glasses assistant exit (`{}`).
pub const NATIVE_TYPE_HOST_EXIT: u64 = 7;
/// `0x0d` host → glasses state indicator (`{"rc": 1}` listening, `{"rc": 2}` responding, `{"rc": 3}` thinking).
pub const NATIVE_TYPE_STATE: u64 = 9;
/// `0x0d` host → glasses reply completion marker (`{}`).
pub const NATIVE_TYPE_REPLY_DONE: u64 = 12;
/// `0x0d` host → glasses scrollable assistant answer payload.
pub const NATIVE_TYPE_REPLY: u64 = 32;

/// `type=4` VAD start (`rc=1`) or end (`rc=2`).
pub const NATIVE_VAD_START: i64 = 1;
pub const NATIVE_VAD_END: i64 = 2;
/// `type=9` assistant responding state (`rc=2`).
pub const NATIVE_STATE_RESPONDING: i64 = 2;
/// `type=9` assistant thinking state (`rc=3`).
pub const NATIVE_STATE_THINKING: i64 = 3;

/// Normalizes a `wakeID` into the wire `sid` format (lowercase hex without hyphens).
pub fn reply_sid_for_wake(wake_id: &str) -> String {
    wake_id.replace('-', "").to_lowercase()
}

/// `0x0d type=4` VAD state frame (`{"rc": 1}` when `active`, else `{"rc": 2}`).
pub fn build_native_vad_frame(sequence: u16, active: bool) -> Result<Vec<u8>, BridgeError> {
    let rc = if active { NATIVE_VAD_START } else { NATIVE_VAD_END };
    build_native_assistant_control_frame(sequence, NATIVE_TYPE_VAD, &json!({ "rc": rc }))
}

/// `0x0d type=5` recognized ASR transcript frame (`{"text": text, "final": is_final}`).
pub fn build_native_asr_frame(
    sequence: u16,
    text: &str,
    is_final: bool,
) -> Result<Vec<u8>, BridgeError> {
    let body = json!({
        "text": text,
        "final": is_final,
    });
    build_native_assistant_control_frame(sequence, NATIVE_TYPE_ASR, &body)
}

/// `0x0d type=9` assistant UI state frame (e.g. `rc=3` thinking).
pub fn build_native_state_frame(sequence: u16, rc: i64) -> Result<Vec<u8>, BridgeError> {
    build_native_assistant_control_frame(sequence, NATIVE_TYPE_STATE, &json!({ "rc": rc }))
}

/// `0x0d type=32` scrollable assistant reply frame (`isFinal = true` for final, `false` for stream).
pub fn build_native_reply_stream_frame(
    sequence: u16,
    text: &str,
    query: &str,
    sid: &str,
    client_id: &str,
    timestamp_secs: u64,
    is_final: bool,
) -> Result<Vec<u8>, BridgeError> {
    let body = json!({
        "sub": "workflow",
        "vendor": "OpenRayneo",
        "uuid": client_id,
        "sid": sid,
        "round": -1,
        "timestamp": timestamp_secs,
        "query": query,
        "domain": "chat",
        "intent": "chat",
        "offline": false,
        "answer": {
            "text": text,
            "isFinal": is_final,
        },
    });
    build_native_assistant_control_frame(sequence, NATIVE_TYPE_REPLY, &body)
}

/// `0x0d type=32` final scrollable assistant reply frame matching `NativeAssistantPayload.swift`.
pub fn build_native_reply_frame(
    sequence: u16,
    text: &str,
    query: &str,
    sid: &str,
    client_id: &str,
    timestamp_secs: u64,
) -> Result<Vec<u8>, BridgeError> {
    build_native_reply_stream_frame(sequence, text, query, sid, client_id, timestamp_secs, true)
}

/// `0x0d type=7` host-initiated assistant exit frame (`{}`).
pub fn build_native_host_exit_frame(sequence: u16) -> Result<Vec<u8>, BridgeError> {
    build_native_assistant_control_frame(sequence, NATIVE_TYPE_HOST_EXIT, &json!({}))
}

/// `0x0d type=12` reply stream completion frame (`{}`).
pub fn build_native_reply_done_frame(sequence: u16) -> Result<Vec<u8>, BridgeError> {
    build_native_assistant_control_frame(sequence, NATIVE_TYPE_REPLY_DONE, &json!({}))
}

#[cfg(test)]
mod tests {
    use super::super::codec::decode_data_frame;
    use super::super::PROTO_NATIVE_ASSISTANT;
    use super::*;

    #[test]
    fn vad_asr_state_and_done_frames_roundtrip() {
        let vad_on = decode_data_frame(&build_native_vad_frame(0x4010, true).unwrap()).unwrap();
        assert_eq!(vad_on.protocol_id, PROTO_NATIVE_ASSISTANT);
        assert_eq!(vad_on.sequence, 0x4010);
        assert_eq!(vad_on.version, Some(1));
        assert_eq!(vad_on.message_type, Some(NATIVE_TYPE_VAD));
        assert_eq!(vad_on.json, Some(json!({ "rc": 1 })));
        assert!(vad_on.audio_data.is_none());

        let vad_off = decode_data_frame(&build_native_vad_frame(0x4011, false).unwrap()).unwrap();
        assert_eq!(vad_off.message_type, Some(NATIVE_TYPE_VAD));
        assert_eq!(vad_off.json, Some(json!({ "rc": 2 })));

        let partial =
            decode_data_frame(&build_native_asr_frame(0x4012, "check build", false).unwrap())
                .unwrap();
        assert_eq!(partial.protocol_id, PROTO_NATIVE_ASSISTANT);
        assert_eq!(partial.message_type, Some(NATIVE_TYPE_ASR));
        assert_eq!(partial.json, Some(json!({ "text": "check build", "final": false })));

        let final_asr =
            decode_data_frame(&build_native_asr_frame(0x4013, "构建状态", true).unwrap()).unwrap();
        assert_eq!(final_asr.message_type, Some(NATIVE_TYPE_ASR));
        assert_eq!(final_asr.json, Some(json!({ "text": "构建状态", "final": true })));

        let thinking = decode_data_frame(
            &build_native_state_frame(0x4014, NATIVE_STATE_THINKING).unwrap(),
        )
        .unwrap();
        assert_eq!(thinking.message_type, Some(NATIVE_TYPE_STATE));
        assert_eq!(thinking.json, Some(json!({ "rc": 3 })));

        let done = decode_data_frame(&build_native_reply_done_frame(0x4015).unwrap()).unwrap();
        assert_eq!(done.protocol_id, PROTO_NATIVE_ASSISTANT);
        assert_eq!(done.message_type, Some(NATIVE_TYPE_REPLY_DONE));
        assert_eq!(done.json, Some(json!({})));
        assert!(done.audio_data.is_none());
    }

    #[test]
    fn reply_frame_matches_upstream_native_assistant_payload_schema() {
        let sid = reply_sid_for_wake("A1B2C3D4-E5F6-7890-ABCD-EF0123456789");
        assert_eq!(sid, "a1b2c3d4e5f67890abcdef0123456789");

        let client_id = "0123456789abcdef0123456789abcdef";
        let frame = build_native_reply_frame(
            0x4020,
            "All 12 tests passed.",
            "How is the build?",
            &sid,
            client_id,
            1_700_000_123,
        )
        .unwrap();
        let decoded = decode_data_frame(&frame).unwrap();
        assert_eq!(decoded.protocol_id, PROTO_NATIVE_ASSISTANT);
        assert_eq!(decoded.sequence, 0x4020);
        assert_eq!(decoded.version, Some(1));
        assert_eq!(decoded.message_type, Some(NATIVE_TYPE_REPLY));
        assert!(decoded.audio_data.is_none());

        let body = decoded.json.unwrap();
        assert_eq!(body["sub"], json!("workflow"));
        assert_eq!(body["vendor"], json!("OpenRayneo"));
        assert_eq!(body["uuid"], json!(client_id));
        assert_eq!(body["sid"], json!(sid));
        assert_eq!(body["round"], json!(-1));
        assert_eq!(body["timestamp"], json!(1_700_000_123));
        assert_eq!(body["query"], json!("How is the build?"));
        assert_eq!(body["domain"], json!("chat"));
        assert_eq!(body["intent"], json!("chat"));
        assert_eq!(body["offline"], json!(false));
        assert_eq!(
            body["answer"],
            json!({
                "text": "All 12 tests passed.",
                "isFinal": true,
            })
        );
    }
}
