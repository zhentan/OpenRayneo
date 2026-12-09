// Copyright 2026 OpenRayneo Contributors
// SPDX-License-Identifier: Apache-2.0

//! Unit tests for `0x13` live captions handshake, drop-safe cancellation,
//! text/clear timers, Smart Crown dismissal, preemption, and shutdown.

use super::super::tests::{start_vm, wake};
use super::super::*;
use crate::http::test_support::{inbound, TestAudio, TestTransport};
use crate::protocol::captions::CAPTIONS_BLANK;
use crate::protocol::{
    PROTO_CAPTIONS as CP, PROTO_LAUNCHER as LN, PROTO_NATIVE_ASSISTANT as NA,
    PROTO_NOTIFICATION as NT, PROTO_PROMPT as PR,
};
use crate::types::{AudioMode, InboundEvent};
use serde_json::{json, Map, Value};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

fn cap_harness(accept_ms: u64, settle_ms: u64, grace_ms: u64, scale_ms: u64) -> (Arc<SessionCoordinator>, Arc<TestTransport>, Arc<TestAudio>) {
    let (t, a) = (TestTransport::new(true), TestAudio::new());
    let c = SessionCoordinator::new(t.clone(), a.clone(), Duration::from_millis(accept_ms))
        .with_caption_accept_timeout(Duration::from_millis(accept_ms))
        .with_caption_settle(Duration::from_millis(settle_ms))
        .with_duration_unit(Duration::from_millis(10))
        .with_crown_grace(Duration::from_millis(grace_ms))
        .with_prompt_duration_scale(Duration::from_millis(scale_ms));
    (Arc::new(c), t, a)
}

fn default_effective_cfg() -> Value {
    json!({
        "font_size": 2, "content_width": 100, "max_lines": 5,
        "position": "center", "is_display": true, "straight_view": "original",
    })
}

fn crown_event(cmd: &str, data: Value) -> InboundEvent {
    inbound(LN, 76, Some(json!({"cmd": cmd, "payload": {"data": data.to_string()}})), None)
}

async fn wait_for_state(c: &SessionCoordinator, pred: impl Fn(&SessionState) -> bool) {
    for _ in 0..200 {
        if pred(&c.state()) { return; }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    panic!("timed out waiting for state; current={:?}", c.state());
}

async fn open_captions(c: &Arc<SessionCoordinator>, t: &TestTransport, body: Map<String, Value>) -> (String, Value) {
    let task = tokio::spawn({ let c = c.clone(); async move { c.start_captions(&body).await } });
    let sid = t.wait_frame(CP, 1).await.json.unwrap()["sid"].as_str().unwrap().to_string();
    c.handle_inbound(inbound(CP, 2, Some(json!({"sid": "wrong", "code": 1})), None));
    c.handle_inbound(inbound(CP, 2, Some(json!({"sid": sid, "code": 1})), None));
    let layout = t.wait_frame(CP, 7).await.json.unwrap();
    assert_eq!(layout["sid"], json!(sid));
    c.handle_inbound(inbound(CP, 8, Some(json!({"sid": sid, "code": 1, "effective_config": layout["config"]})), None));
    (sid, task.await.unwrap().unwrap())
}

#[tokio::test]
async fn captions_happy_path_handshake_text_prepend_clear_and_stop() {
    let (c, t, a) = cap_harness(1000, 15, 40, 10);
    assert_eq!(c.captions_status()["phase"], json!("idle"));
    assert_eq!(c.captions_status()["active"], json!(false));

    let (sid, res) = open_captions(&c, &t, Map::new()).await;
    assert_eq!(sid.len(), 32);
    assert!(sid.chars().all(|ch| ch.is_ascii_hexdigit() && !ch.is_ascii_uppercase()));
    assert_eq!(
        (res["sid"].clone(), res["sent"].clone(), res["acknowledged"].clone(), res["accepted"].clone(), res["effective_config"]["max_lines"].clone()),
        (json!(sid), json!("start"), json!(true), json!(true), json!(5))
    );
    assert_eq!(c.state(), SessionState::Captions(sid.clone()));
    assert_eq!((c.captions_status()["active"].clone(), c.captions_status()["phase"].clone()), (json!(true), json!("active")));

    // Inbound 0x13 type=4 audio must be discarded without starting PipeWire.
    c.handle_inbound(inbound(CP, 4, None, Some(vec![0xfc, 1, 2])));
    assert_eq!((a.mode(), a.stops(), a.packets().len()), (None, 0, 0));

    // 1st text frame: no leading \u{3000}.
    t.clear();
    c.send_caption_text(Some(&sid), "Line 1", None, true, None, true).await.unwrap();
    let f1 = t.wait_frame(CP, 5).await.json.unwrap();
    assert_eq!((f1["mode"].clone(), f1["status"].clone(), f1["content"]["source_transcript"].clone()), (json!(3), json!(1), json!("Line 1")));

    // 2nd text frame with replace=true: prepends \u{3000}.
    t.clear();
    c.send_caption_text(Some(&sid), "Line 2", Some("行2"), false, None, true).await.unwrap();
    let f2 = t.wait_frame(CP, 5).await.json.unwrap();
    assert_eq!((f2["status"].clone(), f2["content"]["source_transcript"].clone(), f2["content"]["target_translation"].clone()), (json!(0), json!(format!("{CAPTIONS_BLANK}Line 2")), json!("行2")));

    // 3rd frame with replace=false: no prepend; 4th already starting with \u{3000}: no double prepend.
    t.clear();
    c.send_caption_text(None, "Line 3", None, true, None, false).await.unwrap();
    assert_eq!(t.wait_frame(CP, 5).await.json.unwrap()["content"]["source_transcript"], json!("Line 3"));
    t.clear();
    c.send_caption_text(None, &format!("{CAPTIONS_BLANK}Line 4"), None, true, None, true).await.unwrap();
    assert_eq!(t.wait_frame(CP, 5).await.json.unwrap()["content"]["source_transcript"], json!(format!("{CAPTIONS_BLANK}Line 4")));

    // Clear frame blanks BOTH source_transcript and target_translation with \u{3000}.
    t.clear();
    let cleared = c.clear_caption_text(Some(&sid)).await.unwrap();
    assert_eq!((cleared["sent"].clone(), cleared["session_kept"].clone()), (json!("clear"), json!(true)));
    let clr = t.wait_frame(CP, 5).await.json.unwrap();
    assert_eq!((clr["status"].clone(), clr["content"]["source_transcript"].clone(), clr["content"]["target_translation"].clone()), (json!(1), json!(CAPTIONS_BLANK), json!(CAPTIONS_BLANK)));
    assert_eq!(c.state(), SessionState::Captions(sid.clone()));

    // Stop emits type=3 reason_code=10 and resets to Idle; second stop is idempotent.
    t.clear();
    let stopped = c.stop_captions(Some(&sid)).await.unwrap();
    assert_eq!((stopped["sid"].clone(), stopped["sent"].clone()), (json!(sid), json!("stop")));
    let exit = t.wait_frame(CP, 3).await.json.unwrap();
    assert_eq!(exit, json!({"sid": sid, "reason_code": 10, "text": ""}));
    assert_eq!(c.state(), SessionState::Idle);
    assert_eq!(c.captions_status()["phase"], json!("idle"));

    t.clear();
    let idem = c.stop_captions(None).await.unwrap();
    assert_eq!(idem["sent"], json!("stop"));
    assert!(t.frames().is_empty());
}

#[tokio::test]
async fn layout_mismatch_missing_config_and_timeouts_reject_and_emit_exit() {
    let (c, t, _a) = cap_harness(80, 0, 40, 10);

    // 1. type=8 code=1 but mismatched max_lines -> 502 + type=3 reason_code=10.
    let task = tokio::spawn({ let c = c.clone(); async move { c.start_captions(&Map::new()).await } });
    let sid1 = t.wait_frame(CP, 1).await.json.unwrap()["sid"].as_str().unwrap().to_string();
    c.handle_inbound(inbound(CP, 2, Some(json!({"sid": sid1, "code": 1})), None));
    t.wait_frame(CP, 7).await;
    c.handle_inbound(inbound(
        CP,
        8,
        Some(json!({"sid": sid1, "code": 1, "effective_config": {"font_size": 2, "content_width": 100, "max_lines": 3}})),
        None,
    ));
    assert_eq!(task.await.unwrap().unwrap_err().status, 502);
    let exit1 = t.wait_frame(CP, 3).await.json.unwrap();
    assert_eq!((exit1["sid"].clone(), exit1["reason_code"].clone()), (json!(sid1), json!(10)));
    assert_eq!(c.state(), SessionState::Idle);

    // 2. type=8 code=1 with missing effective_config -> 502 + type=3 reason_code=10.
    t.clear();
    let task2 = tokio::spawn({ let c = c.clone(); async move { c.start_captions(&Map::new()).await } });
    let sid2 = t.wait_frame(CP, 1).await.json.unwrap()["sid"].as_str().unwrap().to_string();
    c.handle_inbound(inbound(CP, 2, Some(json!({"sid": sid2, "code": 1})), None));
    t.wait_frame(CP, 7).await;
    c.handle_inbound(inbound(CP, 8, Some(json!({"sid": sid2, "code": 1})), None));
    assert_eq!(task2.await.unwrap().unwrap_err().status, 502);
    let exit2 = t.wait_frame(CP, 3).await.json.unwrap();
    assert_eq!((exit2["sid"].clone(), exit2["reason_code"].clone()), (json!(sid2), json!(10)));
    assert_eq!(c.state(), SessionState::Idle);

    // 3. type=2 rejection -> 502 + type=3 reason_code=10.
    t.clear();
    let task3 = tokio::spawn({ let c = c.clone(); async move { c.start_captions(&Map::new()).await } });
    let sid3 = t.wait_frame(CP, 1).await.json.unwrap()["sid"].as_str().unwrap().to_string();
    c.handle_inbound(inbound(CP, 2, Some(json!({"sid": sid3, "code": 2})), None));
    assert_eq!(task3.await.unwrap().unwrap_err().status, 502);
    assert_eq!(t.wait_frame(CP, 3).await.json.unwrap()["sid"], json!(sid3));
    assert_eq!(c.state(), SessionState::Idle);

    // 4. type=2 timeout -> 504 + type=3 reason_code=10.
    t.clear();
    assert_eq!(c.start_captions(&Map::new()).await.unwrap_err().status, 504);
    let sid4 = t.wait_frame(CP, 1).await.json.unwrap()["sid"].clone();
    assert_eq!(t.wait_frame(CP, 3).await.json.unwrap()["sid"], sid4);
    assert_eq!(c.state(), SessionState::Idle);
}

#[tokio::test]
async fn dropping_start_during_gated_write_or_settle_emits_exit_and_resets_idle() {
    let (c, t, _a) = cap_harness(1000, 200, 40, 10);

    // Case A: drop during gated type=1 send_frame.
    let gate = t.gate_protocol(CP);
    let task1 = tokio::spawn({ let c = c.clone(); async move { c.start_captions(&Map::new()).await } });
    let sid1 = t.wait_frame(CP, 1).await.json.unwrap()["sid"].as_str().unwrap().to_string();
    t.clear_gate();
    task1.abort();
    let _ = task1.await;
    gate.add_permits(1);

    let exit1 = t.wait_frame(CP, 3).await.json.unwrap();
    assert_eq!((exit1["sid"].clone(), exit1["reason_code"].clone()), (json!(sid1), json!(10)));
    wait_for_state(&c, |s| *s == SessionState::Idle).await;
    assert_eq!(c.captions_status()["phase"], json!("idle"));

    // Case B: drop during caption_settle sleep.
    t.clear();
    let (sid2, task2) = drive_to_settling(&c, &t).await;
    assert_eq!(c.captions_status()["active"], json!(false));
    task2.abort();
    let _ = task2.await;
    let exit2 = t.wait_frame(CP, 3).await.json.unwrap();
    assert_eq!((exit2["sid"].clone(), exit2["reason_code"].clone()), (json!(sid2), json!(10)));
    wait_for_state(&c, |s| *s == SessionState::Idle).await;

    // Case C: drop before wire_op_lock (start_sent == false) cleans locally without stray type=3.
    t.clear();
    let wire_guard = c.hold_wire_ops().await;
    let task3 = tokio::spawn({ let c = c.clone(); async move { c.start_captions(&Map::new()).await } });
    wait_for_state(&c, |s| matches!(s, SessionState::Captions(_))).await;
    task3.abort();
    let _ = task3.await;
    drop(wire_guard);
    assert_eq!(c.state(), SessionState::Idle);
    assert!(t.frames().is_empty(), "pre-send drop must not emit type=3");
}

#[tokio::test]
async fn replacing_text_while_old_clear_timer_waits_on_wire_lock_suppresses_stale_clear() {
    // scale_ms=10 -> 2000 ms clear_after_ms sleeps 20 ms.
    let (c, t, _a) = cap_harness(1000, 0, 40, 10);
    let (sid, _) = open_captions(&c, &t, Map::new()).await;
    t.clear();

    // Validation bounds on send_caption_text.
    assert_eq!(c.send_caption_text(None, "", None, true, None, true).await.unwrap_err().status, 400);
    assert_eq!(c.send_caption_text(None, "x", None, true, Some(600_001), true).await.unwrap_err().status, 400);

    // Schedule clear in 20 ms, then immediately start a replacement send gated under wire_op_lock
    // so the old timer fires and parks on wire_op_lock while replacement is in flight.
    let first = c.send_caption_text(Some(&sid), "Temp", None, true, Some(2_000), true).await.unwrap();
    assert_eq!(first["clear_after_ms"], json!(2_000));
    t.clear();

    let gate = t.gate_protocol(CP);
    let replace_task = tokio::spawn({
        let c = c.clone();
        let sid = sid.clone();
        async move { c.send_caption_text(Some(&sid), "Keep", None, true, None, true).await }
    });
    let rep_frame = t.wait_frame(CP, 5).await.json.unwrap();
    assert_eq!(rep_frame["content"]["source_transcript"], json!(format!("{CAPTIONS_BLANK}Keep")));

    // Wait > 20 ms so the old clear timer wakes from sleep and parks on wire_op_lock.
    tokio::time::sleep(Duration::from_millis(50)).await;
    t.clear_gate();
    gate.add_permits(1);
    replace_task.await.unwrap().unwrap();

    // Give any parked task time to run; no stale clear frame may be emitted.
    tokio::time::sleep(Duration::from_millis(50)).await;
    let texts: Vec<_> = t.frames().into_iter().filter(|m| m.protocol_id == CP && m.message_type == Some(5)).collect();
    assert_eq!(texts.len(), 1, "stale clear waiting on wire_op_lock must be suppressed");
    assert_eq!(texts[0].json.as_ref().unwrap()["content"]["source_transcript"], json!(format!("{CAPTIONS_BLANK}Keep")));

    // Also verify a live clear_after_ms timer DOES emit both-field blank when not replaced.
    t.clear();
    c.send_caption_text(Some(&sid), "Ephemeral", None, true, Some(1_000), true).await.unwrap();
    t.clear();
    let auto_clr = t.wait_frame(CP, 5).await.json.unwrap();
    assert_eq!((auto_clr["content"]["source_transcript"].clone(), auto_clr["content"]["target_translation"].clone()), (json!(CAPTIONS_BLANK), json!(CAPTIONS_BLANK)));
    c.stop_captions(Some(&sid)).await.unwrap();
}

#[tokio::test]
async fn smart_crown_dismiss_respects_grace_and_crown_dismiss_flag() {
    let (c, t, _a) = cap_harness(1000, 0, 80, 10);
    let (sid1, _) = open_captions(&c, &t, Map::new()).await;
    t.clear();

    // During 80 ms grace: KEY_PRESS is ignored.
    c.handle_inbound(crown_event("analytics_log", json!({"extras": {"event_name": "KEY_PRESS"}})));
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(c.state(), SessionState::Captions(sid1.clone()));

    // Past grace: bulk telemetry is ignored; live KEY_PRESS dismisses with type=3 reason_code=10.
    tokio::time::sleep(Duration::from_millis(80)).await;
    c.handle_inbound(crown_event("analytics_log_bulk", json!([{"extras": {"event_name": "KEY_PRESS"}}])));
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(c.state(), SessionState::Captions(sid1.clone()));

    c.handle_inbound(crown_event("analytics_log", json!({"extras": {"event_name": "KEY_PRESS"}})));
    let exit1 = t.wait_frame(CP, 3).await.json.unwrap();
    assert_eq!((exit1["sid"].clone(), exit1["reason_code"].clone()), (json!(sid1), json!(10)));
    wait_for_state(&c, |s| *s == SessionState::Idle).await;

    // Live scroll after grace also dismisses.
    t.clear();
    let (sid2, _) = open_captions(&c, &t, Map::new()).await;
    t.clear();
    tokio::time::sleep(Duration::from_millis(95)).await;
    c.handle_inbound(crown_event("analytics_log", json!({"extras": {"action_type": "scroll"}})));
    let exit2 = t.wait_frame(CP, 3).await.json.unwrap();
    assert_eq!((exit2["sid"].clone(), exit2["reason_code"].clone()), (json!(sid2), json!(10)));
    wait_for_state(&c, |s| *s == SessionState::Idle).await;

    // crown_dismiss=false ignores live crown input even after grace.
    t.clear();
    let mut no_crown = Map::new();
    no_crown.insert("crown_dismiss".into(), json!(false));
    let (sid3, _) = open_captions(&c, &t, no_crown).await;
    t.clear();
    tokio::time::sleep(Duration::from_millis(95)).await;
    c.handle_inbound(crown_event("analytics_log", json!({"extras": {"event_name": "KEY_PRESS"}})));
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(c.state(), SessionState::Captions(sid3.clone()));
    assert!(t.frames().is_empty());
    c.stop_captions(Some(&sid3)).await.unwrap();
}

#[tokio::test]
async fn sid_scoped_stop_and_text_reject_stale_sid_without_closing_newer_session() {
    let (c, t, _a) = cap_harness(1000, 0, 40, 10);
    let (sid1, _) = open_captions(&c, &t, Map::new()).await;
    c.stop_captions(Some(&sid1)).await.unwrap();
    t.clear();

    let (sid2, _) = open_captions(&c, &t, Map::new()).await;
    assert_ne!(sid1, sid2);
    t.clear();

    assert_eq!(c.stop_captions(Some(&sid1)).await.unwrap_err().status, 409);
    assert_eq!(c.send_caption_text(Some(&sid1), "stale", None, true, None, true).await.unwrap_err().status, 409);
    assert_eq!(c.clear_caption_text(Some(&sid1)).await.unwrap_err().status, 409);
    assert_eq!(c.state(), SessionState::Captions(sid2.clone()));
    assert!(t.frames().is_empty(), "stale sid must not emit any wire frame");

    c.send_caption_text(Some(&sid2), "still alive", None, true, None, true).await.unwrap();
    assert_eq!(t.wait_frame(CP, 5).await.json.unwrap()["sid"], json!(sid2));
    c.stop_captions(Some(&sid2)).await.unwrap();
}

#[tokio::test]
async fn preemption_contention_wake_invalidation_and_shutdown_admission() {
    let (c, t, a) = cap_harness(1000, 0, 40, 50);

    // 1. start_captions preempts active PromptAlert cleanly.
    let alert_task = tokio::spawn({
        let c = c.clone();
        async move { c.post_prompt_notification("Alert", "Body", Some(10_000), &Map::new()).await }
    });
    let alert_sid = t.wait_frame(PR, 1).await.json.unwrap()["sid"].as_str().unwrap().to_string();
    c.handle_inbound(inbound(PR, 2, Some(json!({"sid": alert_sid, "code": 1})), None));
    alert_task.await.unwrap().unwrap();
    t.clear();

    let (cap_sid, _) = open_captions(&c, &t, Map::new()).await;
    assert_eq!(t.wait_frame(PR, 3).await.json.unwrap()["sid"], json!(alert_sid));
    assert_eq!(c.state(), SessionState::Captions(cap_sid.clone()));

    // Prompt notification during Captions falls back to 0x15 toast without disturbing Captions.
    t.clear();
    let fallback = c.post_prompt_notification("Toast", "During HUD", None, &Map::new()).await.unwrap();
    assert!(matches!(fallback, NotificationOutcome::ToastFallback { .. }));
    assert!(t.frames().iter().any(|m| m.protocol_id == NT && m.message_type == Some(2)));
    assert_eq!(c.state(), SessionState::Captions(cap_sid.clone()));

    // Duplicate start_captions while Captions active -> 409.
    assert_eq!(c.start_captions(&Map::new()).await.unwrap_err().status, 409);

    // 2. start_virtual_mic preempts active Captions with 0x13 type=3 reason_code=10.
    t.clear();
    let vm_task = tokio::spawn({ let c = c.clone(); async move { c.start_virtual_mic(None, None).await } });
    let cap_exit = t.wait_frame(CP, 3).await.json.unwrap();
    assert_eq!((cap_exit["sid"].clone(), cap_exit["reason_code"].clone()), (json!(cap_sid), json!(10)));
    let vm_sid = t.wait_frame(PR, 1).await.json.unwrap()["sid"].as_str().unwrap().to_string();
    c.handle_inbound(inbound(PR, 2, Some(json!({"sid": vm_sid, "code": 1})), None));
    vm_task.await.unwrap().unwrap();
    assert_eq!((c.state(), a.mode()), (SessionState::VirtualMic(vm_sid), Some(AudioMode::Dual48k)));
    assert_eq!(c.start_captions(&Map::new()).await.unwrap_err().status, 409);
    c.stop_virtual_mic().await;

    // 3. Inbound 0x0d wake preempts active Captions locally (no 0x13 type=3).
    t.clear();
    let (_cap_sid2, _) = open_captions(&c, &t, Map::new()).await;
    t.clear();
    let wid = wake(&c, 1);
    assert_eq!(c.state(), SessionState::NativeWakeReady(wid.clone()));
    assert!(!t.frames().iter().any(|m| m.protocol_id == CP && m.message_type == Some(3)));

    // 4. start_captions from NativeWakeReady invalidates wake so late type=11 cannot clobber Captions.
    let (cap_sid3, _) = open_captions(&c, &t, Map::new()).await;
    assert_eq!(c.native_snapshot()["active"], json!(false));
    c.handle_inbound(inbound(NA, 11, Some(json!({"sid": "late-round"})), None));
    assert_eq!(c.state(), SessionState::Captions(cap_sid3.clone()));

    // Glasses-side 0x13 type=3 exit requires exact non-empty active SID (no wildcard).
    t.clear();
    for bad in [None, Some(json!({})), Some(json!({"sid": null})), Some(json!({"sid": 123})), Some(json!({"sid": ""})), Some(json!({"sid": "other"}))] {
        c.handle_inbound(inbound(CP, 3, bad, None));
        assert_eq!(c.state(), SessionState::Captions(cap_sid3.clone()));
    }
    c.handle_inbound(inbound(CP, 3, Some(json!({"sid": cap_sid3})), None));
    assert_eq!(c.state(), SessionState::Idle);
    assert!(t.frames().is_empty());

    // 5. Shutdown closes active Captions with type=3 reason_code=10 and rejects new starts with 503.
    t.clear();
    let (cap_sid4, _) = open_captions(&c, &t, Map::new()).await;
    t.clear();
    c.shutdown().await;
    let shut_exit = t.wait_frame(CP, 3).await.json.unwrap();
    assert_eq!((shut_exit["sid"].clone(), shut_exit["reason_code"].clone()), (json!(cap_sid4), json!(10)));
    assert_eq!(c.state(), SessionState::Idle);
    assert_eq!(c.start_captions(&Map::new()).await.unwrap_err().status, 503);
    assert_eq!(c.send_caption_text(None, "x", None, true, None, true).await.unwrap_err().status, 503);
    assert_eq!(c.clear_caption_text(None).await.unwrap_err().status, 503);

    // Extra coverage: unused import sanity with start_vm rejection when disconnected/active.
    let (c2, t2, _) = cap_harness(1000, 0, 40, 10);
    let _vm = start_vm(&c2, &t2).await;
    assert_eq!(c2.start_captions(&Map::new()).await.unwrap_err().status, 409);
}

async fn drive_to_settling(c: &Arc<SessionCoordinator>, t: &TestTransport) -> (String, tokio::task::JoinHandle<Result<Value, BridgeError>>) {
    let task = tokio::spawn({ let c = c.clone(); async move { c.start_captions(&Map::new()).await } });
    let sid = t.wait_frame(CP, 1).await.json.unwrap()["sid"].as_str().unwrap().to_string();
    c.handle_inbound(inbound(CP, 2, Some(json!({"sid": sid, "code": 1})), None));
    t.wait_frame(CP, 7).await;
    c.handle_inbound(inbound(CP, 8, Some(json!({"sid": sid, "code": 1, "effective_config": default_effective_cfg()})), None));
    for _ in 0..200 {
        if c.captions_status()["phase"] == json!("settling") { break; }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    assert_eq!(c.captions_status()["phase"], json!("settling"));
    (sid, task)
}

#[tokio::test]
async fn interrupting_settle_by_wake_stop_or_disconnect_returns_immediately_without_deadlock() {
    let (c, t, _a) = cap_harness(1000, 500, 40, 10);

    // 1. Inbound wake during settle returns 409 promptly without deadlocking.
    let (_sid1, task1) = drive_to_settling(&c, &t).await;
    let wid = wake(&c, 1);
    let err1 = tokio::time::timeout(Duration::from_millis(250), task1).await.expect("wake must not deadlock").unwrap().unwrap_err();
    assert_eq!(err1.status, 409);
    assert_eq!(c.state(), SessionState::NativeWakeReady(wid));

    // 2. Explicit stop during settle returns 409 promptly and emits type=3.
    t.clear();
    let (sid2, task2) = drive_to_settling(&c, &t).await;
    c.stop_captions(Some(&sid2)).await.unwrap();
    let err2 = tokio::time::timeout(Duration::from_millis(250), task2).await.expect("stop must not deadlock").unwrap().unwrap_err();
    assert_eq!(err2.status, 409);
    assert_eq!(t.wait_frame(CP, 3).await.json.unwrap()["sid"], json!(sid2));
    assert_eq!(c.state(), SessionState::Idle);

    // 3. Disconnect during settle returns 503 promptly without deadlocking.
    t.clear();
    let (_sid3, task3) = drive_to_settling(&c, &t).await;
    t.set_ready(false);
    c.handle_inbound(InboundEvent::ConnectionLost { generation: 1, reason: "ble drop".into() });
    let err3 = tokio::time::timeout(Duration::from_millis(250), task3).await.expect("disconnect must not deadlock").unwrap().unwrap_err();
    assert_eq!(err3.status, 503);
    assert_eq!(c.state(), SessionState::Idle);
}

#[tokio::test]
async fn drop_during_gated_stop_or_abort_never_strands_stopping_and_alert_stopping_returns_409() {
    let (c, t, _a) = cap_harness(1000, 0, 40, 10);
    let (sid, _) = open_captions(&c, &t, Map::new()).await;
    t.clear();

    // 1. Dropping in-flight stop_captions while type=3 write is gated restores Idle immediately.
    let gate = t.gate_protocol(CP);
    let stop_task = tokio::spawn({ let c = c.clone(); let sid = sid.clone(); async move { c.stop_captions(Some(&sid)).await } });
    t.wait_frame(CP, 3).await;
    wait_for_state(&c, |s| *s == SessionState::Stopping).await;
    stop_task.abort();
    let _ = stop_task.await;
    assert_eq!(c.state(), SessionState::Idle);
    assert_eq!(c.captions_status()["phase"], json!("idle"));
    t.clear_gate();
    gate.add_permits(1);

    // 2. Dropping start_captions while its abort type=3 write is gated also restores Idle.
    t.clear();
    let start_task = tokio::spawn({ let c = c.clone(); async move { c.start_captions(&Map::new()).await } });
    let sid2 = t.wait_frame(CP, 1).await.json.unwrap()["sid"].as_str().unwrap().to_string();
    let gate2 = t.gate_protocol(CP);
    c.handle_inbound(inbound(CP, 2, Some(json!({"sid": sid2, "code": 2})), None));
    t.wait_frame(CP, 3).await;
    wait_for_state(&c, |s| *s == SessionState::Stopping).await;
    start_task.abort();
    let _ = start_task.await;
    assert_eq!(c.state(), SessionState::Idle);
    t.clear_gate();
    gate2.add_permits(1);

    // 3. Stopping PromptAlert must return 409 immediately (never wait/preempt while Stopping).
    t.clear();
    let alert = tokio::spawn({ let c = c.clone(); async move { c.post_prompt_notification("A", "B", Some(10_000), &Map::new()).await } });
    let asid = t.wait_frame(PR, 1).await.json.unwrap()["sid"].as_str().unwrap().to_string();
    c.handle_inbound(inbound(PR, 2, Some(json!({"sid": asid, "code": 1})), None));
    alert.await.unwrap().unwrap();
    let pr_gate = t.gate_protocol(PR);
    let alert_stop = tokio::spawn({ let c = c.clone(); async move { c.stop_prompt_alert().await } });
    t.wait_frame(PR, 3).await;
    wait_for_state(&c, |s| *s == SessionState::Stopping).await;
    let err = tokio::time::timeout(Duration::from_millis(150), c.start_captions(&Map::new())).await.expect("must return 409 immediately").unwrap_err();
    assert_eq!(err.status, 409);
    t.clear_gate();
    pr_gate.add_permits(1);
    alert_stop.await.unwrap();
    assert_eq!(c.state(), SessionState::Idle);
}

#[tokio::test]
async fn failed_stop_propagates_error_and_failed_clear_preserves_scheduled_timer() {
    let (c, t, _a) = cap_harness(1000, 0, 40, 10);
    let (sid, _) = open_captions(&c, &t, Map::new()).await;
    t.clear();

    // Schedule clear in 30 ms (3000 ms * 10ms/1000ms), then fail manual clear_caption_text.
    c.send_caption_text(Some(&sid), "KeepTimer", None, true, Some(3_000), true).await.unwrap();
    t.clear();
    t.fail_protocol(Some(CP));
    assert_eq!(c.clear_caption_text(Some(&sid)).await.unwrap_err().status, 502);
    t.fail_protocol(None);
    let auto_clr = t.wait_frame(CP, 5).await.json.unwrap();
    assert_eq!((auto_clr["content"]["source_transcript"].clone(), auto_clr["content"]["target_translation"].clone()), (json!(CAPTIONS_BLANK), json!(CAPTIONS_BLANK)));

    // Failed stop_captions cleans local state to Idle AND propagates the BLE error (not 202).
    t.fail_protocol(Some(CP));
    assert_eq!(c.stop_captions(Some(&sid)).await.unwrap_err().status, 502);
    assert_eq!(c.state(), SessionState::Idle);
    assert_eq!(c.captions_status()["phase"], json!("idle"));
    t.fail_protocol(None);
    let (sid2, _) = open_captions(&c, &t, Map::new()).await;
    c.stop_captions(Some(&sid2)).await.unwrap();
}

#[tokio::test]
async fn gated_send_timeout_interrupts_link_and_custom_sid_and_is_display_are_enforced() {
    let (c, t, _a) = cap_harness(60, 0, 40, 10);

    // 1. Step 1 gated send_frame timeout -> 504, interrupt_data_channel called, Idle.
    let gate1 = t.gate_protocol(CP);
    let err1 = tokio::time::timeout(Duration::from_millis(300), c.start_captions(&Map::new())).await.expect("step1 write timeout").unwrap_err();
    assert_eq!(err1.status, 504);
    assert_eq!(t.interrupts.load(Ordering::SeqCst), 1);
    assert_eq!(c.state(), SessionState::Idle);
    t.clear_gate();
    gate1.add_permits(1);

    // 2. Step 2 gated send_frame timeout -> 504, interrupt_data_channel called, Idle.
    t.clear();
    let gate2 = t.gate_protocol(CP);
    let task2 = tokio::spawn({ let c = c.clone(); async move { c.start_captions(&Map::new()).await } });
    let sid2 = t.wait_frame(CP, 1).await.json.unwrap()["sid"].as_str().unwrap().to_string();
    gate2.add_permits(1);
    c.handle_inbound(inbound(CP, 2, Some(json!({"sid": sid2, "code": 1})), None));
    t.wait_frame(CP, 7).await;
    let err2 = tokio::time::timeout(Duration::from_millis(300), task2).await.expect("step2 write timeout").unwrap().unwrap_err();
    assert_eq!(err2.status, 504);
    assert_eq!(t.interrupts.load(Ordering::SeqCst), 2);
    assert_eq!(c.state(), SessionState::Idle);
    t.clear_gate();
    gate2.add_permits(1);

    // 3. Client-supplied sid & is_display=false validation, wire emission, and effective_config check.
    let (c, t, _a) = cap_harness(1000, 0, 40, 10);
    let bad_sid = json!({"sid": "not-32-hex"}).as_object().unwrap().clone();
    assert_eq!(c.start_captions(&bad_sid).await.unwrap_err().status, 400);
    let bad_disp = json!({"is_display": "no"}).as_object().unwrap().clone();
    assert_eq!(c.start_captions(&bad_disp).await.unwrap_err().status, 400);
    assert!(t.frames().is_empty());

    let custom_sid = "0123456789abcdef0123456789abcdef";
    let body = json!({"sid": custom_sid, "is_display": false}).as_object().unwrap().clone();
    let mismatch_task = tokio::spawn({ let c = c.clone(); let b = body.clone(); async move { c.start_captions(&b).await } });
    assert_eq!(t.wait_frame(CP, 1).await.json.unwrap()["sid"], json!(custom_sid));
    c.handle_inbound(inbound(CP, 2, Some(json!({"sid": custom_sid, "code": 1})), None));
    assert_eq!(t.wait_frame(CP, 7).await.json.unwrap()["config"]["is_display"], json!(false));
    c.handle_inbound(inbound(CP, 8, Some(json!({"sid": custom_sid, "code": 1, "effective_config": default_effective_cfg()})), None));
    assert_eq!(mismatch_task.await.unwrap().unwrap_err().status, 502);
    assert_eq!(t.wait_frame(CP, 3).await.json.unwrap()["sid"], json!(custom_sid));

    t.clear();
    let (sid_ok, res) = open_captions(&c, &t, body).await;
    assert_eq!(sid_ok, custom_sid);
    assert_eq!(res["effective_config"]["is_display"], json!(false));
    c.stop_captions(Some(custom_sid)).await.unwrap();
}
