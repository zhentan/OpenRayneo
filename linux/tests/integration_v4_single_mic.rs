// Copyright 2026 OpenRayneo Contributors
// SPDX-License-Identifier: Apache-2.0

//! Loopback E2E integration tests for single plug-and-play virtual mic,
//! `/v1/virtual-mic/mode` strict validation, exact 8/14/15/18 JSON schemas,
//! on-demand activation/suppression/live routing, manual promotion vs reserved
//! replacement, `0x0d` voice-agent coexistence, and graceful SIGTERM shutdown.

use openrayneo_linux::audio::{FakeAudioEngine, CHANNEL1_NAME, CHANNEL1_UID};
use openrayneo_linux::http::server::{bind_and_serve, ServerHandle};
use openrayneo_linux::protocol::codec::StreamParser;
use openrayneo_linux::protocol::messages::{
    NATIVE_TYPE_AUDIO, NATIVE_TYPE_EXIT, NATIVE_TYPE_WAKE, PROMPT_TYPE_EXIT, PROMPT_TYPE_RESULT,
    PROMPT_TYPE_START,
};
use openrayneo_linux::protocol::{PROTO_NATIVE_ASSISTANT, PROTO_PROMPT};
use openrayneo_linux::session::{SessionCoordinator, SessionState, SHUTDOWN_BUDGET};
use openrayneo_linux::transport::FakeTransport;
use openrayneo_linux::types::{
    next_receive_order, now_unix_ms, AudioEngine, AudioMode, DemandMode, GlassesTransport,
    MicModeConfig, RemoteMessage, SourceMode,
};
use serde_json::{json, Value};
use std::collections::BTreeSet;
use std::net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener};
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const TOKEN: &str = "v4-single-mic-e2e-token";

const MODE_KEYS: &[&str] = &[
    "activeConsumers", "demandMode", "demandOwned", "preemptCaptions",
    "running", "sourceMode", "startDebounceMs", "stopGraceMs",
];
const POST_VM_KEYS: &[&str] = &[
    "audioPackets", "audioRMS", "audioState", "decodeErrors", "decodedSeconds",
    "engine", "error", "recording", "running", "sid", "source", "stopping",
    "virtualMicrophone", "virtualMicrophones",
];
const GET_VM_KEYS: &[&str] = &[
    "activeConsumers", "audioPackets", "audioRMS", "audioState", "decodeErrors",
    "decodedSeconds", "demandMode", "demandOwned", "engine", "error", "recording",
    "running", "sid", "source", "sourceMode", "stopping", "virtualMicrophone",
    "virtualMicrophones",
];

fn keys(v: &Value) -> BTreeSet<String> {
    v.as_object().expect("JSON object").keys().cloned().collect()
}

fn expected_keys(items: &[&str]) -> BTreeSet<String> {
    items.iter().map(|s| (*s).to_string()).collect()
}

fn inbound(protocol_id: u8, message_type: u64, json: Option<Value>, audio: Option<Vec<u8>>) -> RemoteMessage {
    RemoteMessage {
        is_ack: false, protocol_id, sequence: 1, flags: 0,
        received_at_ms: now_unix_ms(), received_order: next_receive_order(),
        raw_payload: Vec::new(), version: Some(1), message_type: Some(message_type),
        json, audio_data: audio,
    }
}

struct E2eHarness {
    transport: Arc<FakeTransport>,
    audio: Arc<FakeAudioEngine>,
    coordinator: Arc<SessionCoordinator>,
    handle: ServerHandle,
    inbound_task: tokio::task::JoinHandle<()>,
    demand_task: tokio::task::JoinHandle<()>,
}

impl E2eHarness {
    async fn start(cfg: MicModeConfig) -> Self {
        let transport = Arc::new(FakeTransport::new());
        transport.set_connected(true);
        let audio = Arc::new(FakeAudioEngine::new());
        let coordinator = Arc::new(
            SessionCoordinator::new(transport.clone(), audio.clone(), Duration::from_millis(800))
                .with_mic_config(cfg),
        );
        let inbound_task = coordinator.spawn_inbound_loop();
        let demand_task = coordinator.spawn_mic_demand_loop();
        let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
        let handle = bind_and_serve(addr, coordinator.clone(), TOKEN.to_string())
            .await
            .expect("bind loopback");
        Self { transport, audio, coordinator, handle, inbound_task, demand_task }
    }

    async fn raw_http(&self, method: &str, target: &str, body: &[u8]) -> (u16, Value) {
        send_http(self.handle.addr, method, target, Some(TOKEN), body).await
    }

    async fn get(&self, target: &str) -> (u16, Value) {
        self.raw_http("GET", target, b"").await
    }

    async fn post_json(&self, target: &str, body: Value) -> (u16, Value) {
        self.raw_http("POST", target, &serde_json::to_vec(&body).unwrap()).await
    }

    fn decoded_frames(&self) -> Vec<RemoteMessage> {
        let mut parser = StreamParser::new();
        let mut out = Vec::new();
        for frame in self.transport.sent_frames() {
            out.extend(parser.feed(&frame));
        }
        out
    }

    async fn wait_frame(&self, proto: u8, msg_type: u64) -> RemoteMessage {
        for _ in 0..300 {
            if let Some(msg) = self
                .decoded_frames()
                .into_iter()
                .rev()
                .find(|m| m.protocol_id == proto && m.message_type == Some(msg_type))
            {
                return msg;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("timed out waiting for outbound proto=0x{proto:02x} type={msg_type}");
    }

    async fn accept_next_vm(&self) -> String {
        let frame = self.wait_frame(PROTO_PROMPT, PROMPT_TYPE_START).await;
        let sid = frame.json.unwrap()["sid"].as_str().unwrap().to_string();
        self.transport.emit_inbound(inbound(
            PROTO_PROMPT, PROMPT_TYPE_RESULT, Some(json!({"sid": sid, "code": 1})), None,
        ));
        self.wait_state(|s| *s == SessionState::VirtualMic(sid.clone())).await;
        for _ in 0..200 {
            if self.get("/v1/virtual-mic/mode").await.1["running"] == json!(true) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        sid
    }

    async fn wait_state(&self, pred: impl Fn(&SessionState) -> bool) {
        for _ in 0..300 {
            if pred(&self.coordinator.state()) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("state never matched; current={:?}", self.coordinator.state());
    }

    async fn shutdown(self) {
        self.coordinator.shutdown().await;
        let _ = self.handle.shutdown.send(());
        let _ = self.handle.task.await;
        self.demand_task.abort();
        self.inbound_task.abort();
    }
}

async fn send_http(
    addr: SocketAddr, method: &str, target: &str, token: Option<&str>, body: &[u8],
) -> (u16, Value) {
    let mut stream = TcpStream::connect(addr).await.expect("connect loopback");
    let mut req = format!("{method} {target} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n");
    if let Some(tok) = token {
        req.push_str(&format!("Authorization: Bearer {tok}\r\n"));
    }
    if !body.is_empty() {
        req.push_str(&format!("Content-Type: application/json\r\nContent-Length: {}\r\n", body.len()));
    }
    req.push_str("\r\n");
    stream.write_all(req.as_bytes()).await.unwrap();
    if !body.is_empty() {
        stream.write_all(body).await.unwrap();
    }
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await.unwrap();
    let split = raw.windows(4).position(|w| w == b"\r\n\r\n").expect("HTTP separator");
    let status = std::str::from_utf8(&raw[..split]).unwrap().lines().next().unwrap()
        .split_whitespace().nth(1).unwrap().parse::<u16>().unwrap();
    (status, serde_json::from_slice(&raw[split + 4..]).unwrap())
}

#[tokio::test]
async fn single_mic_identity_mode_validation_and_exact_get_vs_post_schemas() {
    let h = E2eHarness::start(MicModeConfig::default()).await;

    // 1. Single primary mic identity.
    let (st, devs) = h.get("/v1/virtual-mic/devices").await;
    assert_eq!((st, devs["devices"].as_array().unwrap().len()), (200, 1));
    assert_eq!(devs["devices"][0]["uid"], json!(CHANNEL1_UID));
    assert_eq!(devs["devices"][0]["name"], json!(CHANNEL1_NAME));

    // 2. GET /v1/virtual-mic/mode exact 8 keys & default values.
    let (st, mode) = h.get("/v1/virtual-mic/mode").await;
    assert_eq!(st, 200);
    assert_eq!(keys(&mode), expected_keys(MODE_KEYS));
    assert_eq!(mode, json!({
        "demandMode": "auto", "sourceMode": "wearer", "startDebounceMs": 250,
        "stopGraceMs": 3000, "preemptCaptions": true, "activeConsumers": 0,
        "demandOwned": false, "running": false,
    }));

    // 3. Strict raw-entity 400 validation with ZERO partial mutation.
    for target in ["/v1/virtual-mic/mode?demandMode=off", "/v1/virtual-mic/mode?foo=1", "/v1/virtual-mic/mode?"] {
        assert_eq!(h.raw_http("POST", target, b"{}").await.0, 400, "{target}");
    }
    let invalid_bodies: &[&[u8]] = &[
        b"", b"   ", b"[]", b"null", br#"{"demandMode":null}"#, br#"{"sourceMode":null}"#,
        br#"{"startDebounceMs":250.0}"#, br#"{"startDebounceMs":2.5e2}"#,
        br#"{"startDebounceMs":true}"#, br#"{"startDebounceMs":5001}"#,
        br#"{"stopGraceMs":3000.0}"#, br#"{"stopGraceMs":false}"#,
        br#"{"stopGraceMs":30001}"#, br#"{"demandMode":"off","preemptCaptions":1}"#,
    ];
    for raw in invalid_bodies {
        assert_eq!(
            h.raw_http("POST", "/v1/virtual-mic/mode", raw).await.0, 400,
            "expected 400 for {}", String::from_utf8_lossy(raw)
        );
    }
    assert_eq!(h.get("/v1/virtual-mic/mode").await.1, mode);

    // 4. GET /v1/virtual-mic exact 18 keys vs all 4 POST routes (omitting 4 GET-only mode keys).
    let (st, vm_get) = h.get("/v1/virtual-mic").await;
    assert_eq!((st, keys(&vm_get)), (200, expected_keys(GET_VM_KEYS)));

    let addr = h.handle.addr;
    let start_task = tokio::spawn(async move {
        send_http(
            addr, "POST", "/v1/virtual-mic/start", Some(TOKEN),
            br#"{"duration":60,"deviceUID":"ignored","channel":1,"clientOperationID":"op-1"}"#,
        ).await
    });
    let sid = h.accept_next_vm().await;
    let (st, vm_start) = start_task.await.unwrap();
    assert_eq!((st, keys(&vm_start), vm_start["sid"].clone()), (200, expected_keys(POST_VM_KEYS), json!(sid)));

    let (st, vm_stop) = h.post_json("/v1/virtual-mic/stop", json!({})).await;
    assert_eq!((st, keys(&vm_stop), vm_stop["running"].clone()), (200, expected_keys(POST_VM_KEYS), json!(false)));

    h.transport.clear_sent_frames();
    assert_eq!(h.post_json("/v1/prompts/start", json!({})).await.0, 400);
    let p_task = tokio::spawn(async move {
        send_http(addr, "POST", "/v1/prompts/start", Some(TOKEN), br#"{"microphone_enabled":true,"duration":60}"#).await
    });
    let _psid = h.accept_next_vm().await;
    let (st, p_start) = p_task.await.unwrap();
    let mut expected_p = expected_keys(POST_VM_KEYS);
    expected_p.insert("accepted".into());
    assert_eq!((st, keys(&p_start), p_start["accepted"].clone()), (200, expected_p, json!(true)));

    let (st, p_stop) = h.post_json("/v1/prompts/stop", json!({})).await;
    assert_eq!((st, keys(&p_stop), p_stop["running"].clone()), (200, expected_keys(POST_VM_KEYS), json!(false)));
    h.shutdown().await;
}

#[tokio::test]
async fn demand_auto_debounce_live_source_switch_grace_and_dismissal_recovery() {
    let h = E2eHarness::start(MicModeConfig {
        demand_mode: DemandMode::Auto, source_mode: SourceMode::Wearer,
        start_debounce_ms: 40, stop_grace_ms: 60, preempt_captions: true,
    }).await;

    // Brief consumer blip < startDebounceMs does not activate.
    h.audio.set_consumer_count(1);
    tokio::time::sleep(Duration::from_millis(15)).await;
    h.audio.set_consumer_count(0);
    tokio::time::sleep(Duration::from_millis(60)).await;
    assert!(h.decoded_frames().is_empty());

    // Sustained consumer opens demand-owned 0x17 virtual mic.
    h.audio.set_consumer_count(1);
    let sid1 = h.accept_next_vm().await;
    let (_, vm) = h.get("/v1/virtual-mic").await;
    assert_eq!((vm["running"].clone(), vm["demandOwned"].clone(), vm["activeConsumers"].clone()),
               (json!(true), json!(true), json!(1)));

    // Live sourceMode switching (wearer -> ambient -> mix) keeps same SID with ZERO extra wire frames.
    h.transport.clear_sent_frames();
    for (name, expected) in [("ambient", SourceMode::Ambient), ("mix", SourceMode::Mix), ("wearer", SourceMode::Wearer)] {
        let (st, updated) = h.post_json("/v1/virtual-mic/mode", json!({"sourceMode": name})).await;
        assert_eq!((st, updated["sourceMode"].clone(), h.audio.source_mode()), (200, json!(name), expected));
        assert_eq!(h.coordinator.state(), SessionState::VirtualMic(sid1.clone()));
    }
    assert!(h.decoded_frames().is_empty(), "live source switch must not restart 0x17");

    // Idle consumer drop -> stopGraceMs shuts down session cleanly.
    h.audio.set_consumer_count(0);
    assert_eq!(h.wait_frame(PROTO_PROMPT, PROMPT_TYPE_EXIT).await.json.unwrap()["sid"], json!(sid1));
    h.wait_state(|s| *s == SessionState::Idle).await;

    // Re-open, then glasses dismisses (0x17 type=3 with matching SID) -> suppresses positive interval.
    h.transport.clear_sent_frames();
    h.audio.set_consumer_count(1);
    let sid2 = h.accept_next_vm().await;
    h.transport.clear_sent_frames();
    h.transport.emit_inbound(inbound(
        PROTO_PROMPT, PROMPT_TYPE_EXIT, Some(json!({"sid": sid2, "reason_code": 2})), None,
    ));
    h.wait_state(|s| *s == SessionState::Idle).await;
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert!(h.decoded_frames().is_empty(), "suppressed positive interval must stay idle");

    // Consumer 1 -> 0 -> 1 turnover clears suppression and re-opens.
    h.audio.set_consumer_count(0);
    tokio::time::sleep(Duration::from_millis(15)).await;
    h.audio.set_consumer_count(1);
    let sid3 = h.accept_next_vm().await;
    assert_ne!(sid3, sid2);
    h.shutdown().await;
}

#[tokio::test]
async fn manual_promotion_reserved_replacement_and_pre_destructive_413() {
    let h = E2eHarness::start(MicModeConfig {
        demand_mode: DemandMode::Auto, source_mode: SourceMode::Wearer,
        start_debounce_ms: 20, stop_grace_ms: 50, preempt_captions: true,
    }).await;

    h.audio.set_consumer_count(1);
    let demand_sid = h.accept_next_vm().await;
    h.transport.clear_sent_frames();

    // 40 KB language -> 413 Payload Too Large BEFORE touching active demand-owned session or wire!
    let huge_lang = "a".repeat(40_960);
    assert_eq!(h.post_json("/v1/virtual-mic/start", json!({"language": huge_lang})).await.0, 413);
    assert_eq!(h.coordinator.state(), SessionState::VirtualMic(demand_sid.clone()));
    assert_eq!(h.get("/v1/virtual-mic/mode").await.1["demandOwned"], json!(true));
    assert!(h.decoded_frames().is_empty());

    // Matching language promotes in-place with same SID and ZERO wire frames.
    let (st, promoted) = h.post_json("/v1/virtual-mic/start", json!({"duration": 60, "language": "en-US"})).await;
    assert_eq!((st, promoted["sid"].clone()), (200, json!(demand_sid)));
    assert_eq!(h.get("/v1/virtual-mic/mode").await.1["demandOwned"], json!(false));
    assert!(h.decoded_frames().is_empty());

    // Stop manual session, re-open demand-owned (en-US), then request different language -> reserved replacement!
    assert_eq!(h.post_json("/v1/virtual-mic/stop", json!({})).await.0, 200);
    h.audio.set_consumer_count(0);
    tokio::time::sleep(Duration::from_millis(15)).await;
    h.transport.clear_sent_frames();
    h.audio.set_consumer_count(1);
    let old_sid = h.accept_next_vm().await;
    h.transport.clear_sent_frames();

    let addr = h.handle.addr;
    let rep_task = tokio::spawn(async move {
        send_http(addr, "POST", "/v1/virtual-mic/start", Some(TOKEN), br#"{"duration":60,"language":"ja-JP"}"#).await
    });
    assert_eq!(h.wait_frame(PROTO_PROMPT, PROMPT_TYPE_EXIT).await.json.unwrap()["sid"], json!(old_sid));
    let new_start = h.wait_frame(PROTO_PROMPT, PROMPT_TYPE_START).await;
    let new_sid = new_start.json.as_ref().unwrap()["sid"].as_str().unwrap().to_string();
    assert_eq!(new_start.json.unwrap()["settings"]["target_language"], json!("ja-JP"));
    h.transport.emit_inbound(inbound(
        PROTO_PROMPT, PROMPT_TYPE_RESULT, Some(json!({"sid": new_sid, "code": 1})), None,
    ));
    let (st, replaced) = rep_task.await.unwrap();
    assert_eq!((st, replaced["sid"].clone()), (200, json!(new_sid)));
    assert_ne!(new_sid, old_sid);
    assert_eq!(h.get("/v1/virtual-mic/mode").await.1["demandOwned"], json!(false));
    h.shutdown().await;
}

#[tokio::test]
async fn demand_on_downgrades_to_auto_on_explicit_stop_and_off_ignores_os_consumers() {
    let h = E2eHarness::start(MicModeConfig {
        demand_mode: DemandMode::Off, start_debounce_ms: 20, stop_grace_ms: 40, ..MicModeConfig::default()
    }).await;

    // demandMode="off" ignores OS consumers completely.
    h.audio.set_consumer_count(2);
    tokio::time::sleep(Duration::from_millis(70)).await;
    assert_eq!(h.coordinator.state(), SessionState::Idle);
    assert!(h.decoded_frames().is_empty());

    // Switch to demandMode="on" -> activates even with 0 consumers.
    h.audio.set_consumer_count(0);
    let (st, m) = h.post_json("/v1/virtual-mic/mode", json!({"demandMode": "on"})).await;
    assert_eq!((st, m["demandMode"].clone()), (200, json!("on")));
    let sid = h.accept_next_vm().await;

    // Explicit stop tears down session AND downgrades demandMode On -> Auto!
    let (st, stopped) = h.post_json("/v1/virtual-mic/stop", json!({})).await;
    assert_eq!((st, stopped["running"].clone()), (200, json!(false)));
    assert_eq!(h.wait_frame(PROTO_PROMPT, PROMPT_TYPE_EXIT).await.json.unwrap()["sid"], json!(sid));
    assert_eq!(h.get("/v1/virtual-mic/mode").await.1["demandMode"], json!("auto"));
    h.shutdown().await;
}

#[tokio::test]
async fn native_0x0d_coexistence_pauses_demand_and_no_target_vm_stop_preserves_mono() {
    let h = E2eHarness::start(MicModeConfig {
        demand_mode: DemandMode::Auto, start_debounce_ms: 60, stop_grace_ms: 50, ..MicModeConfig::default()
    }).await;

    // Consumer connects (debounce pending), then 0x0d wake arrives -> pauses/preempts pending demand!
    h.audio.set_consumer_count(1);
    tokio::time::sleep(Duration::from_millis(15)).await;
    h.transport.emit_inbound(inbound(
        PROTO_NATIVE_ASSISTANT, NATIVE_TYPE_WAKE, Some(json!({"rc": 3, "mode": 1, "linkType": 1})), None,
    ));
    h.wait_state(|s| matches!(s, SessionState::NativeWakeReady(_))).await;
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert!(h.decoded_frames().is_empty(), "demand must not open 0x17 while NativeWakeReady");

    let wake_id = h.get("/v1/assistant/native").await.1["wakeID"].as_str().unwrap().to_string();
    let (st, cap) = h.post_json("/v1/assistant/native/start", json!({"wakeID": wake_id, "duration": 60})).await;
    assert_eq!((st, cap["capturing"].clone(), h.audio.active_mode()), (200, json!(true), Some(AudioMode::Mono48k)));

    h.transport.emit_inbound(inbound(PROTO_NATIVE_ASSISTANT, NATIVE_TYPE_AUDIO, None, Some(vec![0xAB; 80])));
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(h.audio.pushed_packets().len(), 1);

    // No-target POST /v1/virtual-mic/stop returns stopped 14-key JSON WITHOUT touching live Mono48k!
    let (st, vm_stop) = h.post_json("/v1/virtual-mic/stop", json!({})).await;
    assert_eq!((st, keys(&vm_stop), vm_stop["running"].clone()), (200, expected_keys(POST_VM_KEYS), json!(false)));
    assert_eq!(h.audio.active_mode(), Some(AudioMode::Mono48k));

    // POST /v1/assistant/native/stop returns to NativeWakeReady (still holding off demand).
    let (st, after_stop) = h.post_json("/v1/assistant/native/stop", json!({"wakeID": wake_id})).await;
    assert_eq!((st, after_stop["active"].clone(), after_stop["capturing"].clone()), (200, json!(true), json!(false)));
    assert_eq!(h.coordinator.state(), SessionState::NativeWakeReady(wake_id));

    // Glasses 0x0d exit returns to Idle -> consumer 0 -> 1 turnover activates demand cleanly.
    h.transport.clear_sent_frames();
    h.audio.set_consumer_count(0);
    h.transport.emit_inbound(inbound(PROTO_NATIVE_ASSISTANT, NATIVE_TYPE_EXIT, None, None));
    h.wait_state(|s| *s == SessionState::Idle).await;
    h.audio.set_consumer_count(1);
    let vm_sid = h.accept_next_vm().await;
    assert_eq!(h.coordinator.state(), SessionState::VirtualMic(vm_sid));
    h.shutdown().await;
}

#[tokio::test(flavor = "current_thread")]
async fn single_worker_graceful_shutdown_and_binary_sigterm_exit_within_budget() {
    // 1. Always-hermetic single-worker Tokio shutdown test (<= 6 s budget).
    let h = E2eHarness::start(MicModeConfig {
        demand_mode: DemandMode::On, start_debounce_ms: 0, stop_grace_ms: 50, ..MicModeConfig::default()
    }).await;
    let sid = h.accept_next_vm().await;
    h.transport.clear_sent_frames();
    let started = Instant::now();
    let deadline = tokio::time::Instant::now() + SHUTDOWN_BUDGET;
    h.transport.begin_shutdown_admission();
    h.audio.begin_shutdown();
    h.coordinator.shutdown_with_deadline(deadline).await;
    h.transport.finish_shutdown(deadline).await;
    let decoded = h.decoded_frames();
    let _ = h.handle.shutdown.send(());
    let _ = h.handle.task.await;
    h.demand_task.abort();
    h.inbound_task.abort();
    assert!(started.elapsed() <= SHUTDOWN_BUDGET);
    assert_eq!(h.audio.active_mode(), None);
    let exit = decoded
        .into_iter()
        .find(|m| m.protocol_id == PROTO_PROMPT && m.message_type == Some(PROMPT_TYPE_EXIT));
    assert_eq!(
        exit.and_then(|m| m.json).and_then(|j| j.get("sid").cloned()),
        Some(json!(sid)),
        "SIGTERM shutdown sequence must transmit active VM 0x17 type=3 exit frame"
    );

    // 2. Real compiled binary SIGTERM exit-0 test (<= 6 s) when a PipeWire socket is present.
    let has_pw = std::env::var_os("XDG_RUNTIME_DIR")
        .is_some_and(|dir| Path::new(&dir).join("pipewire-0").exists());
    if !has_pw {
        return;
    }
    let port = TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let tok_path = std::env::temp_dir().join(format!(
        "openrayneo-sigterm-tok-{}-{}", std::process::id(), now_unix_ms()
    ));
    let _ = std::fs::remove_file(&tok_path);
    let mut child = Command::new(env!("CARGO_BIN_EXE_openrayneo-linux"))
        .args(["--no-connect-on-start", "--port", &port.to_string(), "--token-file"])
        .arg(&tok_path)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn openrayneo-linux");

    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port);
    let mut ready = false;
    for _ in 0..100 {
        if TcpStream::connect(addr).await.is_ok() {
            ready = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(ready, "openrayneo-linux did not bind loopback port");
    let tok = std::fs::read_to_string(&tok_path).unwrap().trim().to_string();
    let (st, devs) = send_http(addr, "GET", "/v1/virtual-mic/devices", Some(&tok), b"").await;
    assert_eq!(st, 200);
    assert_eq!(devs["devices"][0]["uid"], json!(CHANNEL1_UID));
    assert_eq!(devs["devices"][0]["name"], json!(CHANNEL1_NAME));

    let t_sig = Instant::now();
    // SAFETY: child is an active process spawned by this test and not yet reaped.
    assert_eq!(unsafe { libc::kill(child.id() as libc::pid_t, libc::SIGTERM) }, 0);
    let status = tokio::task::spawn_blocking(move || child.wait()).await.unwrap().expect("wait child");
    let _ = std::fs::remove_file(&tok_path);
    assert!(t_sig.elapsed() <= SHUTDOWN_BUDGET, "SIGTERM shutdown exceeded 6 s");
    assert_eq!(status.code(), Some(0), "expected graceful exit 0 on SIGTERM, got {status:?}");
}
