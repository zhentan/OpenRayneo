// Copyright 2026 OpenRayneo Contributors
// SPDX-License-Identifier: Apache-2.0

//! Deterministic regression tests for session wire ordering, audio-owner
//! epochs, and invalidated-wake cleanup.

use super::tests::{harness, start_vm, wake};
use super::*;
use crate::http::test_support::inbound;
use crate::protocol::{PROTO_NATIVE_ASSISTANT as NA, PROTO_PROMPT as PR};
use crate::types::{AudioMode, InboundEvent};
use serde_json::{json, Value};
use std::time::Duration;
use tokio::sync::oneshot;

#[tokio::test]
async fn concurrent_stop_during_virtual_mic_start_orders_exit_after_start() {
    let (c, t, a) = harness(1000);
    let gate = t.gate_protocol(PR);
    let start = tokio::spawn({
        let c = c.clone();
        async move { c.start_virtual_mic(None, None).await }
    });
    let start_frame = t.wait_frame(PR, 1).await;
    let sid = start_frame.json.unwrap()["sid"].as_str().unwrap().to_string();

    let stop = tokio::spawn({
        let c = c.clone();
        async move { c.stop_virtual_mic().await }
    });
    tokio::time::sleep(Duration::from_millis(30)).await;
    let mid_frames: Vec<_> = t.frames().into_iter().filter(|m| m.protocol_id == PR).collect();
    assert_eq!(mid_frames.len(), 1, "type=3 must wait until type=1 finishes");
    assert_eq!(mid_frames[0].message_type, Some(1));

    t.clear_gate();
    gate.add_permits(2);
    let start_err = start.await.unwrap().unwrap_err();
    let stop_status = stop.await.unwrap();

    assert_eq!(start_err.status, 409);
    assert_eq!((stop_status["running"].clone(), stop_status["sid"].clone()), (json!(false), Value::Null));
    let pr_frames: Vec<_> = t.frames().into_iter().filter(|m| m.protocol_id == PR).collect();
    assert_eq!(pr_frames.len(), 2);
    assert_eq!((pr_frames[0].message_type, pr_frames[1].message_type), (Some(1), Some(3)));
    assert_eq!(pr_frames[1].json.as_ref().unwrap()["sid"], json!(sid));
    assert_eq!((c.state(), a.mode(), a.stops()), (SessionState::Idle, None, 1));
}

#[tokio::test]
async fn virtual_mic_start_cancelled_before_wire_lock_never_sends_type1() {
    let (c, t, a) = harness(1000);
    let wire_guard = c.hold_wire_ops().await;
    let start = tokio::spawn({
        let c = c.clone();
        async move { c.start_virtual_mic(None, None).await }
    });
    for _ in 0..200 {
        if matches!(c.state(), SessionState::VirtualMic(_)) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(matches!(c.state(), SessionState::VirtualMic(_)));
    c.handle_inbound(InboundEvent::ConnectionLost { generation: 1, reason: "dropped".into() });
    drop(wire_guard);

    assert_eq!(start.await.unwrap().unwrap_err().status, 503);
    assert!(t.frames().is_empty(), "cancelled start must not send 0x17 type=1");
    assert_eq!((c.state(), a.mode()), (SessionState::Idle, None));

    // Also exercise stop winning wire_op_lock while a start is reserved (`wire_submitted == false`).
    let (tx, rx) = oneshot::channel();
    {
        let mut inner = c.lock();
        inner.state = SessionState::VirtualMic("pre-wire-sid".into());
        inner.vm = VirtualMicData {
            sid: Some("pre-wire-sid".into()),
            wire_submitted: false,
            pending: Some(("pre-wire-sid".into(), tx)),
            ..VirtualMicData::default()
        };
    }
    let st = c.stop_virtual_mic().await;
    assert_eq!((st["running"].clone(), st["sid"].clone()), (json!(false), Value::Null));
    assert_eq!(rx.await.unwrap().unwrap_err().status, 409);
    assert!(t.frames().is_empty(), "pre-wire stop must not emit stray type=3");
    assert_eq!(c.state(), SessionState::Idle);
}

#[tokio::test]
async fn stale_native_start_failure_never_stops_superseding_capture() {
    let (c, t, a) = harness(1000);
    let id1 = wake(&c, 1);
    let gate = t.gate_protocol(NA);
    let start1 = tokio::spawn({
        let c = c.clone();
        let id1 = id1.clone();
        async move { c.start_native(Some(&id1), Some(10)).await }
    });
    t.wait_frame(NA, 2).await;

    // Superseding Crown wake ends id1's capture locally and opens id2.
    let id2 = wake(&c, 1);
    assert_eq!((c.state(), a.stops()), (SessionState::NativeWakeReady(id2.clone()), 1));

    t.fail_next_gated();
    t.clear_gate();
    let start2 = tokio::spawn({
        let c = c.clone();
        let id2 = id2.clone();
        async move { c.start_native(Some(&id2), Some(60)).await }
    });
    for _ in 0..200 {
        if c.state() == SessionState::NativeCapturing(id2.clone()) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(c.state(), SessionState::NativeCapturing(id2.clone()));

    // Unblock stale start1 so its send fails with 502 while id2 takes over.
    gate.add_permits(1);
    assert_eq!(start1.await.unwrap().unwrap_err().status, 502);
    let snap2 = start2.await.unwrap().unwrap();

    assert_eq!((snap2["capturing"].clone(), snap2["captureID"].clone()), (json!(true), json!(id2)));
    assert_eq!(c.state(), SessionState::NativeCapturing(id2.clone()));
    assert_eq!((a.mode(), a.stops()), (Some(AudioMode::Mono48k), 1));
    let rc2_sent = t.frames().into_iter().any(|m| {
        m.protocol_id == NA
            && m.message_type == Some(2)
            && m.json.as_ref().and_then(|j| j.get("rc")) == Some(&json!(2))
    });
    assert!(!rc2_sent, "superseded start1 must not send rc:2 over id2");

    // Stale native auto-stop timer from an earlier round must never stop a newer capture.
    c.stop_native(Some(&id2)).await.unwrap();
    let id3 = wake(&c, 1);
    c.start_native(Some(&id3), Some(10)).await.unwrap();
    let id4 = wake(&c, 1);
    c.start_native(Some(&id4), Some(60)).await.unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(c.state(), SessionState::NativeCapturing(id4.clone()));
    assert_eq!(a.mode(), Some(AudioMode::Mono48k));
    assert_eq!(c.native_snapshot()["captureID"], json!(id4));
}

#[tokio::test]
async fn stale_virtual_mic_stop_never_stops_newer_decoder_or_clears_newer_sid() {
    let (c, t, a) = harness(1000);
    let sid1 = start_vm(&c, &t).await;
    let gate = t.gate_protocol(PR);
    let stop1 = tokio::spawn({
        let c = c.clone();
        async move { c.stop_virtual_mic().await }
    });
    t.wait_frame(PR, 3).await;
    assert_eq!(c.state(), SessionState::Stopping);

    // Link drops while stop1's exit frame is still in flight; new session reserves sid2.
    c.handle_inbound(InboundEvent::ConnectionLost { generation: 1, reason: "reconnect".into() });
    assert_eq!((c.state(), a.stops()), (SessionState::Idle, 1));
    c.handle_inbound(InboundEvent::LinkReady { generation: 1, handshake: vec![] });
    t.clear();
    t.clear_gate();

    let start2 = tokio::spawn({
        let c = c.clone();
        async move { c.start_virtual_mic(Some(60), None).await }
    });
    for _ in 0..200 {
        if matches!(c.state(), SessionState::VirtualMic(_)) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(matches!(c.state(), SessionState::VirtualMic(_)));

    // Unblock stale stop1; it must NOT clear sid2 or stop sid2's decoder.
    gate.add_permits(1);
    stop1.await.unwrap();

    let start2_frame = t.wait_frame(PR, 1).await;
    let sid2 = start2_frame.json.unwrap()["sid"].as_str().unwrap().to_string();
    assert_ne!(sid1, sid2);
    c.handle_inbound(inbound(PR, 2, Some(json!({"sid": sid2, "code": 1})), None));
    let st2 = start2.await.unwrap().unwrap();

    assert_eq!((st2["running"].clone(), st2["sid"].clone()), (json!(true), json!(sid2)));
    assert_eq!(c.virtual_mic_status()["sid"], json!(sid2));
    assert_eq!((c.state(), a.mode(), a.stops()), (SessionState::VirtualMic(sid2), Some(AudioMode::Dual48k), 1));

    // Stale virtual-mic auto-stop timer must not stop a superseding virtual-mic session.
    c.stop_virtual_mic().await;
    t.clear();
    let short_start = tokio::spawn({
        let c = c.clone();
        async move { c.start_virtual_mic(Some(10), None).await }
    });
    let short_sid = t.wait_frame(PR, 1).await.json.unwrap()["sid"].as_str().unwrap().to_string();
    c.handle_inbound(inbound(PR, 2, Some(json!({"sid": short_sid, "code": 1})), None));
    short_start.await.unwrap().unwrap();
    c.stop_virtual_mic().await;
    t.clear();
    let long_sid = start_vm(&c, &t).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(c.state(), SessionState::VirtualMic(long_sid.clone()));
    assert_eq!((a.mode(), c.virtual_mic_status()["sid"].clone()), (Some(AudioMode::Dual48k), json!(long_sid)));
}

#[tokio::test]
async fn virtual_mic_superseding_wake_clears_native_snapshot_and_rejects_next_round() {
    let (c, t, _a) = harness(1000);
    let old_wake = wake(&c, 1);
    let before = c.native_snapshot();
    assert_eq!((before["active"].clone(), before["wakeID"].clone()), (json!(true), json!(old_wake)));
    assert_eq!((before["wake"]["rc"].clone(), before["sequence"].clone()), (json!(1), json!(1)));

    start_vm(&c, &t).await;
    let during = c.native_snapshot();
    assert_eq!(during["active"], json!(false));
    assert_eq!(during["wakeID"], Value::Null);
    assert_eq!(during["wake"], json!({}));

    // `0x0d type=11` during virtual-mic must be ignored.
    c.handle_inbound(inbound(NA, 11, Some(json!({"sid": "r-during"})), None));
    assert_eq!(c.native_snapshot()["sequence"], json!(1));

    c.stop_virtual_mic().await;
    assert_eq!(c.state(), SessionState::Idle);
    let after = c.native_snapshot();
    assert_eq!(after["active"], json!(false));
    assert_eq!(after["wakeID"], Value::Null);
    assert_eq!(after["wake"], json!({}));

    // `0x0d type=11` after virtual-mic must NOT resurrect the invalidated wake.
    c.handle_inbound(inbound(NA, 11, Some(json!({"sid": "r-after"})), None));
    assert_eq!(c.state(), SessionState::Idle);
    let after_nr = c.native_snapshot();
    assert_eq!((after_nr["active"].clone(), after_nr["wakeID"].clone()), (json!(false), Value::Null));
    assert_eq!(after_nr["sequence"], json!(1));
    assert_eq!(c.start_native(Some(&old_wake), None).await.unwrap_err().status, 409);

    // A fresh Crown wake after virtual-mic stops still works normally.
    let fresh = wake(&c, 1);
    assert_eq!(c.state(), SessionState::NativeWakeReady(fresh.clone()));
    c.start_native(Some(&fresh), None).await.unwrap();
}

#[tokio::test]
async fn accept_right_before_stop_never_wedges_in_stopping() {
    let (c, t, a) = harness(1000);
    let start = tokio::spawn({
        let c = c.clone();
        async move { c.start_virtual_mic(None, None).await }
    });
    let sid = t.wait_frame(PR, 1).await.json.unwrap()["sid"].as_str().unwrap().to_string();

    // Gate the outbound exit frame so stop sits in `Stopping` while the accepted start wakes up.
    let exit_gate = t.gate_protocol(PR);
    c.handle_inbound(inbound(PR, 2, Some(json!({"sid": sid, "code": 1})), None));
    let stop = tokio::spawn({
        let c = c.clone();
        async move { c.stop_virtual_mic().await }
    });
    t.wait_frame(PR, 3).await;
    tokio::time::sleep(Duration::from_millis(20)).await;
    t.clear_gate();
    exit_gate.add_permits(2);

    let _ = start.await.unwrap();
    let st = stop.await.unwrap();
    assert_eq!(c.state(), SessionState::Idle, "bridge must never wedge in Stopping");
    assert_eq!((st["running"].clone(), st["sid"].clone()), (json!(false), Value::Null));
    assert_eq!(a.mode(), None);

    // Subsequent start must succeed cleanly without 409 conflict.
    t.clear();
    let next_sid = start_vm(&c, &t).await;
    assert_eq!(c.state(), SessionState::VirtualMic(next_sid));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn demand_grace_stop_samples_consumers_after_acquiring_inner_mutex() {
    use super::mic_demand::{GraceCheck, StopReason};
    use crate::types::{DemandMode, MicModeConfig};

    let (c, t, a) = harness(1000);
    c.lock().mic_config = MicModeConfig {
        demand_mode: DemandMode::Auto,
        start_debounce_ms: 0,
        stop_grace_ms: 20,
        ..MicModeConfig::default()
    };
    a.set_consumers(1);
    let sid = start_vm(&c, &t).await;
    let (res_id, own_rev, owner_id, grace_gen, config_rev) = {
        let mut inner = c.lock();
        inner.vm.demand_owned = true;
        (inner.vm.reservation_id, inner.vm.ownership_rev, inner.vm.audio_owner_id, inner.grace_gen, inner.config_rev)
    };
    t.clear();

    // Consumer drops to 0; prepare matching GraceCheck.
    a.set_consumers(0);
    let snap0 = a.consumer_snapshot();
    assert_eq!(snap0.count, 0);
    let gc = GraceCheck {
        owner_id,
        grace_gen,
        config_rev,
        epoch: snap0.epoch,
        zero_crossings: snap0.zero_crossings,
    };

    // Hold `inner` mutex on an OS thread (while `wire_op_lock` is free!) so DemandGrace
    // acquires `wire_op_lock` and blocks on `self.lock()`. A consumer returning BEFORE `inner`
    // unlocks MUST cancel teardown!
    let (locked_tx, locked_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let holder = std::thread::spawn({
        let c = c.clone();
        move || {
            let _guard = c.lock();
            locked_tx.send(()).unwrap();
            release_rx.recv().unwrap();
        }
    });
    locked_rx.recv().unwrap();
    let stop_task = tokio::spawn({
        let c = c.clone();
        let sid = sid.clone();
        async move {
            c.stop_virtual_mic_targeted(&sid, res_id, own_rev, true, StopReason::DemandGrace(gc))
                .await
        }
    });
    for _ in 0..200 {
        if c.wire_op_lock.try_lock().is_err() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(c.wire_op_lock.try_lock().is_err(), "DemandGrace should hold wire_op_lock while waiting on inner");
    tokio::time::sleep(Duration::from_millis(10)).await;
    a.set_consumers(1);
    release_tx.send(()).unwrap();
    holder.join().unwrap();

    stop_task.await.unwrap();
    assert_eq!(c.state(), SessionState::VirtualMic(sid));
    assert!(t.frames().is_empty(), "consumer returning before inner mutex acquired must abort DemandGrace stop");
    assert_eq!(a.mode(), Some(AudioMode::Dual48k));
}

#[tokio::test]
async fn timed_out_stop_with_concurrent_connection_loss_freezes_identical_body_for_idle_retry() {
    let t = crate::http::test_support::TestTransport::new(true);
    let c = Arc::new(
        SessionCoordinator::new(t.clone(), crate::http::test_support::TestAudio::new(), Duration::from_millis(1000))
            .with_wire_write_timeout(Duration::from_millis(45))
            .with_stop_admission_timeout(Duration::from_millis(400)),
    );
    let sid = start_vm(&c, &t).await;
    c.handle_inbound(inbound(PR, 4, Some(json!({"sid": sid})), Some(vec![0xfc, 1, 2])));
    t.clear();

    // Gate outbound 0x17 type=3 so the stop hits wire_write_timeout, and fire ConnectionLost
    // while the stop is still in `Stopping` (exact BleTransport timeout-retirement interleaving).
    let gate = t.gate_protocol(PR);
    let stop_task = tokio::spawn({
        let c = c.clone();
        async move { c.stop_virtual_mic_http(None).await }
    });
    t.wait_frame(PR, 3).await;
    assert_eq!(c.state(), SessionState::Stopping);
    c.handle_inbound(InboundEvent::ConnectionLost { generation: 1, reason: "timeout disconnect".into() });
    assert_eq!(c.state(), SessionState::Idle);

    let (status1, body1) = stop_task.await.unwrap().unwrap();
    t.clear_gate();
    gate.add_permits(2);

    assert_eq!(status1, 504);
    assert_eq!(body1["running"], json!(false));
    assert_eq!(body1["audioPackets"], json!(1));
    assert!(body1["decodedSeconds"].as_f64().unwrap() > 0.0);
    assert!(body1["error"].as_str().is_some_and(|e| e.contains("timed out")));

    // Idle retry MUST return the exact same frozen terminal JSON (including error & counters)!
    let (status2, body2) = c.stop_virtual_mic_http(None).await.unwrap();
    assert_eq!(status2, 200);
    assert_eq!(body2, body1, "idle retry after timed-out stop must return identical frozen terminal body");
}

#[tokio::test]
async fn http_stop_endpoints_share_single_deadline_across_admission_and_exit_write() {
    use serde_json::Map;

    let t = crate::http::test_support::TestTransport::new(true);
    let a = crate::http::test_support::TestAudio::new();
    // stop_admission_timeout (80ms) << wire_write_timeout (350ms):
    // spending 55ms waiting on wire_op_lock leaves ~25ms for exit write, NOT a fresh 350ms!
    let c = Arc::new(
        SessionCoordinator::new(t.clone(), a, Duration::from_millis(1000))
            .with_stop_admission_timeout(Duration::from_millis(80))
            .with_wire_write_timeout(Duration::from_millis(350)),
    );

    // 1. /v1/virtual-mic/stop: 55ms wire-lock wait + 120ms exit write must 504 near 80ms!
    start_vm(&c, &t).await;
    t.clear();
    let wire_guard = c.hold_wire_ops().await;
    let exit_gate = t.gate_protocol(PR);
    let started = std::time::Instant::now();
    let stop_vm = tokio::spawn({ let c = c.clone(); async move { c.stop_virtual_mic_http(None).await } });
    tokio::time::sleep(Duration::from_millis(55)).await;
    drop(wire_guard);
    let (st, body) = stop_vm.await.unwrap().unwrap();
    let elapsed = started.elapsed();
    t.clear_gate();
    exit_gate.add_permits(2);
    assert_eq!(st, 504, "/v1/virtual-mic/stop must not grant a fresh wire budget after admission wait");
    assert!(body["error"].is_string());
    assert!(elapsed < Duration::from_millis(160), "exceeded single deadline: {elapsed:?}");

    // 2. /v1/prompts/stop on active VirtualMic: same single deadline!
    t.clear();
    start_vm(&c, &t).await;
    t.clear();
    let wire_guard = c.hold_wire_ops().await;
    let exit_gate = t.gate_protocol(PR);
    let started = std::time::Instant::now();
    let stop_pr = tokio::spawn({ let c = c.clone(); async move { c.stop_prompts_http(None).await } });
    tokio::time::sleep(Duration::from_millis(55)).await;
    drop(wire_guard);
    let (st, body) = stop_pr.await.unwrap().unwrap();
    let elapsed = started.elapsed();
    t.clear_gate();
    exit_gate.add_permits(2);
    assert_eq!(st, 504, "/v1/prompts/stop on VM must not grant a fresh wire budget");
    assert!(body["error"].is_string());
    assert!(elapsed < Duration::from_millis(160), "exceeded single deadline: {elapsed:?}");

    // 3. /v1/prompts/stop on active PromptAlert: same single deadline!
    t.clear();
    let alert_task = tokio::spawn({
        let c = c.clone();
        async move { c.post_prompt_notification("Hi", "Body", Some(5000), &Map::new()).await }
    });
    let asid = t.wait_frame(PR, 1).await.json.unwrap()["sid"].as_str().unwrap().to_string();
    c.handle_inbound(inbound(PR, 2, Some(json!({"sid": asid, "code": 1})), None));
    alert_task.await.unwrap().unwrap();
    t.clear();
    let wire_guard = c.hold_wire_ops().await;
    let exit_gate = t.gate_protocol(PR);
    let started = std::time::Instant::now();
    let stop_alert = tokio::spawn({ let c = c.clone(); async move { c.stop_prompts_http(None).await } });
    tokio::time::sleep(Duration::from_millis(55)).await;
    drop(wire_guard);
    let (st, body) = stop_alert.await.unwrap().unwrap();
    let elapsed = started.elapsed();
    t.clear_gate();
    exit_gate.add_permits(2);
    assert_eq!(st, 504, "/v1/prompts/stop on PromptAlert must not grant a fresh wire budget");
    assert!(body["error"].is_string());
    assert!(elapsed < Duration::from_millis(160), "exceeded single deadline: {elapsed:?}");

    // 4. Already-expired deadline returns 504 immediately WITHOUT writing a frame!
    t.clear();
    let expired = tokio::time::Instant::now() - Duration::from_millis(1);
    let err = c.send_prompt_exit_for_gen_until(1, "expired-sid", Some(expired)).await.unwrap_err();
    assert_eq!(err.status, 504);
    assert!(t.frames().is_empty(), "already-expired deadline must not send an exit frame");
}

/// Regression #13: link loss during an admitted stop caches the captured base
/// terminal body immediately so shutdown cancellation before finalization still
/// serves that VM's counters on an idle retry (never an older VM or zeroes).
#[tokio::test]
async fn link_loss_during_admitted_stop_then_abort_preserves_vm_terminal_body() {
    let t = crate::http::test_support::TestTransport::new(true);
    let c = Arc::new(
        SessionCoordinator::new(t.clone(), crate::http::test_support::TestAudio::new(), Duration::from_secs(2))
            .with_wire_write_timeout(Duration::from_secs(5))
            .with_stop_admission_timeout(Duration::from_secs(5)),
    );
    let sid = start_vm(&c, &t).await;
    c.handle_inbound(inbound(PR, 4, Some(json!({"sid": sid})), Some(vec![0xfc, 1, 2])));
    t.clear();

    let gate = t.gate_protocol(PR);
    let stop_task = tokio::spawn({ let c = c.clone(); async move { c.stop_virtual_mic_http(None).await } });
    t.wait_frame(PR, 3).await;
    assert_eq!(c.state(), SessionState::Stopping);

    // Link drops while stop is in Stopping, then shutdown cancels stop_task before finalization!
    c.handle_inbound(InboundEvent::ConnectionLost { generation: 1, reason: "link drop".into() });
    assert_eq!(c.state(), SessionState::Idle);
    stop_task.abort();
    let _ = stop_task.await;
    t.clear_gate();
    gate.add_permits(2);

    let (status, body) = c.stop_virtual_mic_http(None).await.unwrap();
    assert_eq!(status, 200);
    assert_eq!(body["audioPackets"], json!(1), "captured base body must survive cancelled stop: {body}");
    assert!(body["decodedSeconds"].as_f64().unwrap() > 0.0);
}
