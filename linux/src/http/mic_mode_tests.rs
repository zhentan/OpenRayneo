// Copyright 2026 OpenRayneo Contributors
// SPDX-License-Identifier: Apache-2.0

//! HTTP contract tests for `/v1/virtual-mic/mode` raw-entity strict JSON
//! validation, exact 8/14/15/18 JSON key sets, additive Mac-field tolerance,
//! and pre-destructive `413` validation.

use super::server::{bind_and_serve, ServerHandle};
use super::test_support::{inbound, TestAudio, TestTransport};
use crate::protocol::{PROTO_NATIVE_ASSISTANT as NA, PROTO_PROMPT as PR};
use crate::session::SessionCoordinator;
use crate::types::{AudioEngine, AudioMode, SourceMode};
use serde_json::{json, Value};
use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const TOKEN: &str = "mode-test-token-0123456789";

async fn serve() -> (ServerHandle, Arc<SessionCoordinator>, Arc<TestTransport>, Arc<TestAudio>) {
    let t = TestTransport::new(true);
    let a = TestAudio::new();
    let c = Arc::new(SessionCoordinator::new(t.clone(), a.clone(), Duration::from_millis(1500)));
    let server = bind_and_serve("127.0.0.1:0".parse().unwrap(), c.clone(), TOKEN.into())
        .await
        .unwrap();
    (server, c, t, a)
}

async fn send_raw(addr: SocketAddr, raw: &[u8]) -> (u16, Value) {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream.write_all(raw).await.unwrap();
    let mut out = Vec::new();
    stream.read_to_end(&mut out).await.unwrap();
    let text = String::from_utf8(out).unwrap();
    let (head, body) = text.split_once("\r\n\r\n").expect("response head");
    let status = head.split(' ').nth(1).unwrap().parse().unwrap();
    (status, serde_json::from_str(body).unwrap())
}

async fn post_raw_body(addr: SocketAddr, target: &str, body: &[u8]) -> (u16, Value) {
    let mut req = format!(
        "POST {target} HTTP/1.1\r\nHost: 127.0.0.1:8765\r\nAuthorization: Bearer {TOKEN}\r\nContent-Length: {}\r\n\r\n",
        body.len()
    )
    .into_bytes();
    req.extend_from_slice(body);
    send_raw(addr, &req).await
}

async fn get(addr: SocketAddr, target: &str) -> (u16, Value) {
    let req = format!(
        "GET {target} HTTP/1.1\r\nHost: 127.0.0.1:8765\r\nAuthorization: Bearer {TOKEN}\r\n\r\n"
    );
    send_raw(addr, req.as_bytes()).await
}

fn keys(v: &Value) -> BTreeSet<String> {
    v.as_object().expect("JSON object").keys().cloned().collect()
}

fn expected_set(items: &[&str]) -> BTreeSet<String> {
    items.iter().map(|s| (*s).to_string()).collect()
}

const MODE_KEYS: &[&str] = &[
    "activeConsumers",
    "demandMode",
    "demandOwned",
    "preemptCaptions",
    "running",
    "sourceMode",
    "startDebounceMs",
    "stopGraceMs",
];

const POST_VM_KEYS: &[&str] = &[
    "audioPackets",
    "audioRMS",
    "audioState",
    "decodeErrors",
    "decodedSeconds",
    "engine",
    "error",
    "recording",
    "running",
    "sid",
    "source",
    "stopping",
    "virtualMicrophone",
    "virtualMicrophones",
];

const GET_VM_KEYS: &[&str] = &[
    "activeConsumers",
    "audioPackets",
    "audioRMS",
    "audioState",
    "decodeErrors",
    "decodedSeconds",
    "demandMode",
    "demandOwned",
    "engine",
    "error",
    "recording",
    "running",
    "sid",
    "source",
    "sourceMode",
    "stopping",
    "virtualMicrophone",
    "virtualMicrophones",
];

#[tokio::test]
async fn mode_get_post_exact_8_keys_and_strict_raw_entity_validation() {
    let (server, _c, _t, a) = serve().await;
    let addr = server.addr;

    // Default GET /v1/virtual-mic/mode has exact 8 keys and exact spec defaults.
    let (status, mode) = get(addr, "/v1/virtual-mic/mode").await;
    assert_eq!(status, 200);
    assert_eq!(keys(&mode), expected_set(MODE_KEYS));
    assert_eq!(
        mode,
        json!({
            "demandMode": "auto",
            "sourceMode": "wearer",
            "startDebounceMs": 250,
            "stopGraceMs": 3000,
            "preemptCaptions": true,
            "activeConsumers": 0,
            "demandOwned": false,
            "running": false,
        })
    );

    // Valid partial update mutates only supplied fields and syncs AudioEngine sourceMode.
    let (status, updated) = post_raw_body(
        addr,
        "/v1/virtual-mic/mode",
        br#"{"demandMode":"on","sourceMode":"mix","startDebounceMs":0,"stopGraceMs":30000,"preemptCaptions":false}"#,
    )
    .await;
    assert_eq!(status, 200);
    assert_eq!(keys(&updated), expected_set(MODE_KEYS));
    assert_eq!(updated["demandMode"], "on");
    assert_eq!(updated["sourceMode"], "mix");
    assert_eq!(updated["startDebounceMs"], 0);
    assert_eq!(updated["stopGraceMs"], 30000);
    assert_eq!(updated["preemptCaptions"], false);
    assert_eq!(a.source_mode(), SourceMode::Mix);

    // Every invalid raw-entity case MUST return 400 with ZERO partial mutation!
    let query_cases = [
        "/v1/virtual-mic/mode?demandMode=off",
        "/v1/virtual-mic/mode?foo=bar",
        "/v1/virtual-mic/mode?",
    ];
    for target in query_cases {
        assert_eq!(post_raw_body(addr, target, b"{}").await.0, 400, "{target}");
        assert_eq!(post_raw_body(addr, target, b"").await.0, 400, "empty {target}");
    }

    // #28: Zero-byte query-free POST /v1/virtual-mic/mode MUST return 400 (with or without Content-Length).
    assert_eq!(post_raw_body(addr, "/v1/virtual-mic/mode", b"").await.0, 400, "zero-byte Content-Length: 0");
    let no_cl = format!(
        "POST /v1/virtual-mic/mode HTTP/1.1\r\nHost: 127.0.0.1:8765\r\nAuthorization: Bearer {TOKEN}\r\n\r\n"
    );
    assert_eq!(send_raw(addr, no_cl.as_bytes()).await.0, 400, "zero-byte without Content-Length");

    let bad_bodies: &[&[u8]] = &[
        b"",
        b"   ",
        b"[]",
        b"null",
        b"123",
        b"true",
        b"\"auto\"",
        b"{broken",
        br#"{"demandMode":null}"#,
        br#"{"sourceMode":null}"#,
        br#"{"startDebounceMs":null}"#,
        br#"{"stopGraceMs":null}"#,
        br#"{"preemptCaptions":null}"#,
        br#"{"demandMode":"bogus"}"#,
        br#"{"sourceMode":"stereo"}"#,
        br#"{"demandMode":"off","startDebounceMs":true}"#,
        br#"{"demandMode":"off","startDebounceMs":false}"#,
        br#"{"demandMode":"off","startDebounceMs":250.0}"#,
        br#"{"demandMode":"off","startDebounceMs":2.5e2}"#,
        br#"{"demandMode":"off","startDebounceMs":2e2}"#,
        br#"{"demandMode":"off","startDebounceMs":250e0}"#,
        br#"{"demandMode":"off","startDebounceMs":-1}"#,
        br#"{"demandMode":"off","startDebounceMs":5001}"#,
        br#"{"demandMode":"off","stopGraceMs":30001}"#,
        br#"{"demandMode":"off","stopGraceMs":3000.0}"#,
        br#"{"demandMode":"off","stopGraceMs":3e3}"#,
        br#"{"demandMode":"off","stopGraceMs":true}"#,
        br#"{"demandMode":"off","preemptCaptions":1}"#,
        br#"{"demandMode":"off","preemptCaptions":"true"}"#,
    ];
    for raw in bad_bodies {
        let (st, _) = post_raw_body(addr, "/v1/virtual-mic/mode", raw).await;
        assert_eq!(st, 400, "expected 400 for {}", String::from_utf8_lossy(raw));
    }

    // Confirm ZERO partial mutation occurred across all invalid requests!
    let (status, after) = get(addr, "/v1/virtual-mic/mode").await;
    assert_eq!(status, 200);
    assert_eq!(after, updated);
    assert_eq!(a.source_mode(), SourceMode::Mix);
}

#[tokio::test]
async fn exact_key_sets_across_get_and_all_four_post_routes_and_additive_mac_fields() {
    let (server, c, t, a) = serve().await;
    let addr = server.addr;

    // 1. GET /v1/virtual-mic has exact 18 keys; primary display name is OpenRayneo iO Microphone.
    a.set_consumers(2);
    let (st, vm_get) = get(addr, "/v1/virtual-mic").await;
    assert_eq!(st, 200);
    assert_eq!(keys(&vm_get), expected_set(GET_VM_KEYS));
    assert_eq!(vm_get["activeConsumers"], 2);
    assert_eq!(vm_get["demandMode"], "auto");
    assert_eq!(vm_get["sourceMode"], "wearer");
    assert_eq!(vm_get["demandOwned"], false);

    let (st, devs) = get(addr, "/v1/virtual-mic/devices").await;
    assert_eq!(st, 200);
    assert_eq!(devs["devices"][0]["uid"], "openrayneo.channel1");
    assert_eq!(devs["devices"][0]["name"], "OpenRayneo iO Microphone");

    // 2. POST /v1/virtual-mic/start ignores additive Mac fields & returns exact 14 keys.
    t.clear();
    let start_task = tokio::spawn(async move {
        post_raw_body(
            addr,
            "/v1/virtual-mic/start",
            br#"{"duration":60,"language":"en-US","deviceUID":"com.openrayneo.microphone.channel1","channel":2,"clientOperationID":"op-123"}"#,
        )
        .await
    });
    let sid = t.wait_frame(PR, 1).await.json.unwrap()["sid"].as_str().unwrap().to_string();
    c.handle_inbound(inbound(PR, 2, Some(json!({"sid": sid, "code": 1})), None));
    let (st, vm_start) = start_task.await.unwrap();
    assert_eq!(st, 200);
    assert_eq!(keys(&vm_start), expected_set(POST_VM_KEYS));
    assert_eq!(vm_start["running"], true);

    // 3. POST /v1/virtual-mic/stop returns exact 14 keys (omits the 4 GET-only mode keys).
    let (st, vm_stop) = post_raw_body(addr, "/v1/virtual-mic/stop", b"{}").await;
    assert_eq!(st, 200);
    assert_eq!(keys(&vm_stop), expected_set(POST_VM_KEYS));
    assert_eq!((vm_stop["running"].clone(), vm_stop["sid"].clone()), (json!(false), Value::Null));

    // 4. POST /v1/prompts/start preserves 400 when microphone_enabled != true,
    //    and returns exact 15 keys (+ "accepted": true) when true, ignoring Mac fields.
    assert_eq!(post_raw_body(addr, "/v1/prompts/start", b"{}").await.0, 400);
    assert_eq!(post_raw_body(addr, "/v1/prompts/start", br#"{"microphone_enabled":false}"#).await.0, 400);
    t.clear();
    let p_task = tokio::spawn(async move {
        post_raw_body(
            addr,
            "/v1/prompts/start",
            br#"{"microphone_enabled":true,"duration":60,"deviceUID":"ignored","channel":1,"clientOperationID":"op-456"}"#,
        )
        .await
    });
    let psid = t.wait_frame(PR, 1).await.json.unwrap()["sid"].as_str().unwrap().to_string();
    c.handle_inbound(inbound(PR, 2, Some(json!({"sid": psid, "code": 1})), None));
    let (st, p_start) = p_task.await.unwrap();
    assert_eq!(st, 200);
    let mut expected_p = expected_set(POST_VM_KEYS);
    expected_p.insert("accepted".into());
    assert_eq!(keys(&p_start), expected_p);
    assert_eq!(p_start["accepted"], true);

    // 5. POST /v1/prompts/stop returns exact 14 keys.
    let (st, p_stop) = post_raw_body(addr, "/v1/prompts/stop", b"{}").await;
    assert_eq!(st, 200);
    assert_eq!(keys(&p_stop), expected_set(POST_VM_KEYS));
    assert_eq!(p_stop["running"], false);
}

#[tokio::test]
async fn oversized_language_413_is_pre_destructive_and_no_target_stop_preserves_native_mono() {
    let (server, c, t, a) = serve().await;
    let addr = server.addr;

    // Wake native assistant and start Mono48k capture.
    c.handle_inbound(inbound(NA, 1, Some(json!({"rc": 1})), None));
    let wake_id = c.native_snapshot()["wakeID"].as_str().unwrap().to_string();
    c.start_native(Some(&wake_id), Some(60)).await.unwrap();
    assert_eq!(a.mode(), Some(AudioMode::Mono48k));
    t.clear();

    // No-target POST /v1/virtual-mic/stop while Mono48k is live returns stopped 14-key JSON
    // built from devices WITHOUT touching live Mono48k capture!
    let (st, stop_json) = post_raw_body(addr, "/v1/virtual-mic/stop", b"{}").await;
    assert_eq!(st, 200);
    assert_eq!(keys(&stop_json), expected_set(POST_VM_KEYS));
    assert_eq!(stop_json["running"], false);
    assert_eq!(stop_json["virtualMicrophones"][0]["deviceName"], "OpenRayneo iO Microphone");
    assert_eq!(a.mode(), Some(AudioMode::Mono48k));
    assert!(t.frames().is_empty());

    // Stop native capture back to NativeWakeReady; send oversized language -> 413 leaves wakeID intact!
    c.stop_native(Some(&wake_id)).await.unwrap();
    t.clear();
    let huge_lang = "x".repeat(70_000);
    let body = serde_json::to_vec(&json!({ "language": huge_lang })).unwrap();
    assert_eq!(post_raw_body(addr, "/v1/virtual-mic/start", &body).await.0, 413);
    assert_eq!(c.native_snapshot()["wakeID"], json!(wake_id));
    assert!(t.frames().is_empty());

    // Same pre-destructive 413 on /v1/prompts/start!
    let body = serde_json::to_vec(&json!({ "microphone_enabled": true, "language": huge_lang })).unwrap();
    assert_eq!(post_raw_body(addr, "/v1/prompts/start", &body).await.0, 413);
    assert_eq!(c.native_snapshot()["wakeID"], json!(wake_id));
    assert!(t.frames().is_empty());
}

#[tokio::test]
async fn stop_endpoints_return_504_on_exit_timeout_and_on_admission_timeout_without_mutation() {
    use crate::session::MicModePatch;
    use crate::types::DemandMode;

    let t = TestTransport::new(true);
    let a = TestAudio::new();
    let c = Arc::new(
        SessionCoordinator::new(t.clone(), a.clone(), Duration::from_millis(1500))
            .with_wire_write_timeout(Duration::from_millis(50))
            .with_stop_admission_timeout(Duration::from_millis(60)),
    );
    let inbound_loop = c.spawn_inbound_loop();
    let server = bind_and_serve("127.0.0.1:0".parse().unwrap(), c.clone(), TOKEN.into())
        .await
        .unwrap();
    let addr = server.addr;

    // #27: Pre-admission wire_op_lock timeout -> 504 with ZERO mutation (On stays On, no suppression, VM untouched).
    a.set_consumers(1);
    c.set_mic_mode(MicModePatch { demand_mode: Some(DemandMode::On), ..Default::default() }).await;
    let start_task = tokio::spawn(async move { post_raw_body(addr, "/v1/virtual-mic/start", b"{}").await });
    let sid = t.wait_frame(PR, 1).await.json.unwrap()["sid"].as_str().unwrap().to_string();
    let _ = t.tx.send(inbound(PR, 2, Some(json!({"sid": sid, "code": 1})), None));
    assert_eq!(start_task.await.unwrap().0, 200);
    t.clear();

    let wire_guard = c.hold_wire_ops().await;
    for path in ["/v1/virtual-mic/stop", "/v1/prompts/stop"] {
        let (st, body) = post_raw_body(addr, path, b"{}").await;
        assert_eq!(st, 504, "{path} must return 504 on admission timeout");
        assert!(body["error"].is_string());
    }
    assert_eq!(c.mic_mode_status()["demandMode"], "on", "pre-admission 504 must NOT downgrade On->Auto");
    assert_eq!(c.virtual_mic_status()["running"], json!(true), "pre-admission 504 must NOT stop VM");
    assert!(t.frames().is_empty());
    drop(wire_guard);

    // #26: Remote 0x17 type=3 exit write timeout -> HTTP 504 WITH exact 14-key frozen stopped body!
    let gate = t.gate_protocol(PR);
    let (st, body) = post_raw_body(addr, "/v1/virtual-mic/stop", b"{}").await;
    assert_eq!(st, 504, "remote exit timeout must return HTTP 504, not 200");
    assert_eq!(keys(&body), expected_set(POST_VM_KEYS));
    assert_eq!(body["running"], json!(false));
    assert!(body["error"].is_string());
    t.clear_gate();
    gate.add_permits(4);

    // Idempotent second stop while already idle returns HTTP 200.
    let (st, idle_body) = post_raw_body(addr, "/v1/virtual-mic/stop", b"{}").await;
    assert_eq!((st, idle_body["running"].clone()), (200, json!(false)));

    // Same 504 on /v1/prompts/stop when remote exit times out.
    t.clear();
    let p_task = tokio::spawn(async move {
        post_raw_body(addr, "/v1/prompts/start", br#"{"microphone_enabled":true}"#).await
    });
    let psid = t.wait_frame(PR, 1).await.json.unwrap()["sid"].as_str().unwrap().to_string();
    let _ = t.tx.send(inbound(PR, 2, Some(json!({"sid": psid, "code": 1})), None));
    assert_eq!(p_task.await.unwrap().0, 200);
    let gate2 = t.gate_protocol(PR);
    let (st, pbody) = post_raw_body(addr, "/v1/prompts/stop", b"{}").await;
    assert_eq!(st, 504, "/v1/prompts/stop remote exit timeout must return 504");
    assert_eq!(keys(&pbody), expected_set(POST_VM_KEYS));
    assert_eq!(pbody["running"], json!(false));
    t.clear_gate();
    gate2.add_permits(4);

    // Stopping while BLE is already disconnected (503) preserves idempotent HTTP 200!
    t.clear();
    let s3 = tokio::spawn(async move { post_raw_body(addr, "/v1/virtual-mic/start", b"{}").await });
    let sid3 = t.wait_frame(PR, 1).await.json.unwrap()["sid"].as_str().unwrap().to_string();
    let _ = t.tx.send(inbound(PR, 2, Some(json!({"sid": sid3, "code": 1})), None));
    assert_eq!(s3.await.unwrap().0, 200);
    t.set_ready(false);
    let (st, disc_body) = post_raw_body(addr, "/v1/virtual-mic/stop", b"{}").await;
    assert_eq!((st, disc_body["running"].clone()), (200, json!(false)));
    inbound_loop.abort();
}

#[tokio::test]
async fn sid_scoped_virtual_mic_and_prompts_stop_and_device_handoff() {
    use crate::session::MicModePatch;
    use crate::types::DemandMode;

    let (server, c, t, a) = serve().await;
    let addr = server.addr;

    // Invalid SID validation -> 400.
    for path in ["/v1/virtual-mic/start", "/v1/virtual-mic/stop", "/v1/prompts/stop"] {
        assert_eq!(post_raw_body(addr, path, br#"{"sid":""}"#).await.0, 400);
        assert_eq!(post_raw_body(addr, path, br#"{"sid":"   "}"#).await.0, 400);
        assert_eq!(post_raw_body(addr, path, br#"{"sid":"bad\nid"}"#).await.0, 400);
        assert_eq!(post_raw_body(addr, path, br#"{"sid":"sid-1\n"}"#).await.0, 400);
        assert_eq!(post_raw_body(addr, path, br#"{"sid":"\tsid-1"}"#).await.0, 400);
        assert_eq!(post_raw_body(addr, path, br#"{"sid":123}"#).await.0, 400);
    }
    assert_eq!(post_raw_body(addr, "/v1/virtual-mic/stop", br#"{"sid":"idle-sid"}"#).await.0, 409);

    // Client-supplied SID start + stale SID 409 preserves active session & demandMode=on.
    c.set_mic_mode(MicModePatch { demand_mode: Some(DemandMode::On), ..Default::default() }).await;
    t.clear();
    let start_task = tokio::spawn(async move {
        post_raw_body(addr, "/v1/virtual-mic/start", br#"{"sid":"client-sid-1","duration":60}"#).await
    });
    assert_eq!(t.wait_frame(PR, 1).await.json.unwrap()["sid"], json!("client-sid-1"));
    c.handle_inbound(inbound(PR, 2, Some(json!({"sid": "client-sid-1", "code": 1})), None));
    let (st, vm) = start_task.await.unwrap();
    assert_eq!((st, vm["sid"].clone()), (200, json!("client-sid-1")));

    assert_eq!(post_raw_body(addr, "/v1/virtual-mic/stop", br#"{"sid":"stale-sid"}"#).await.0, 409);
    assert_eq!(post_raw_body(addr, "/v1/prompts/stop", br#"{"sid":"stale-sid"}"#).await.0, 409);
    assert_eq!(c.mic_mode_status()["demandMode"], "on", "stale sid 409 must not downgrade demandMode");
    assert_eq!(c.virtual_mic_status()["running"], json!(true));

    let (st, stopped) = post_raw_body(addr, "/v1/virtual-mic/stop", br#"{"sid":"client-sid-1"}"#).await;
    assert_eq!((st, stopped["running"].clone(), stopped["sid"].clone()), (200, json!(false), Value::Null));
    assert_eq!(post_raw_body(addr, "/v1/virtual-mic/stop", br#"{"sid":"client-sid-1"}"#).await.0, 409);

    // Scoped /v1/prompts/stop also closes a matching PromptAlert and rejects mismatched SID.
    t.clear();
    let alert_task = tokio::spawn(async move {
        post_raw_body(addr, "/v1/notifications", br#"{"title":"Hi","body":"Alert","mode":"prompt"}"#).await
    });
    let alert_sid = t.wait_frame(PR, 1).await.json.unwrap()["sid"].as_str().unwrap().to_string();
    c.handle_inbound(inbound(PR, 2, Some(json!({"sid": alert_sid, "code": 1})), None));
    assert_eq!(alert_task.await.unwrap().0, 202);
    assert_eq!(post_raw_body(addr, "/v1/prompts/stop", br#"{"sid":"wrong-alert"}"#).await.0, 409);
    let body = serde_json::to_vec(&json!({"sid": alert_sid})).unwrap();
    assert_eq!(post_raw_body(addr, "/v1/prompts/stop", &body).await.0, 200);

    // POST /v1/device/handoff stops an active session, suspends recovery, and releases the link.
    t.clear();
    let s2 = tokio::spawn(async move {
        post_raw_body(addr, "/v1/prompts/start", br#"{"microphone_enabled":true,"sid":"handoff-sid"}"#).await
    });
    assert_eq!(t.wait_frame(PR, 1).await.json.unwrap()["sid"], json!("handoff-sid"));
    c.handle_inbound(inbound(PR, 2, Some(json!({"sid": "handoff-sid", "code": 1})), None));
    assert_eq!(s2.await.unwrap().0, 200);
    t.clear();
    let (st, diag) = post_raw_body(addr, "/v1/device/handoff", b"").await;
    assert_eq!(st, 200);
    assert_eq!((diag["dataChannelReady"].clone(), diag["recoverySuspended"].clone()), (json!(false), json!(true)));
    assert_eq!(t.handoffs.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert_eq!(a.mode(), None);
    assert!(t.frames().iter().any(|m| m.protocol_id == PR && m.message_type == Some(3)));
}
