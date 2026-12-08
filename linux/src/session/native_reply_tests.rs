// Copyright 2026 OpenRayneo Contributors
// SPDX-License-Identifier: Apache-2.0

use super::super::tests::{harness, wake};
use super::super::SessionState;
use crate::http::test_support::inbound;
use crate::protocol::messages::{NATIVE_TYPE_CONTROL, NATIVE_TYPE_EXIT, NATIVE_TYPE_NEXT_ROUND};
use crate::protocol::native::{
    reply_sid_for_wake, NATIVE_STATE_RESPONDING, NATIVE_STATE_THINKING, NATIVE_TYPE_ASR,
    NATIVE_TYPE_HOST_EXIT, NATIVE_TYPE_REPLY, NATIVE_TYPE_REPLY_DONE, NATIVE_TYPE_STATE,
    NATIVE_TYPE_VAD,
};
use crate::protocol::PROTO_NATIVE_ASSISTANT as NA;
use crate::types::{AudioMode, InboundEvent};
use serde_json::{json, Value};
use std::time::Duration;

#[tokio::test]
async fn asr_partial_then_final_vad_lifecycle_and_validation() {
    let (c, t, _a) = harness(500);
    assert_eq!(c.post_native_asr("any", "", true).await.unwrap_err().status, 400);
    assert_eq!(c.post_native_asr("missing", "hi", true).await.unwrap_err().status, 409);

    let id = wake(&c, 1);
    t.set_ready(false);
    assert_eq!(c.post_native_asr(&id, "hi", true).await.unwrap_err().status, 503);
    t.set_ready(true);
    assert_eq!(c.post_native_asr("stale", "hi", true).await.unwrap_err().status, 409);

    // First partial opens VAD (type=4 rc:1) then sends type=5 final=false.
    let res = c.post_native_asr(&id, "check", false).await.unwrap();
    assert_eq!(res, json!({"sent": "asr", "wakeID": id, "visible": "unverified"}));
    let frames = t.frames();
    assert_eq!(frames.len(), 2);
    assert_eq!((frames[0].message_type, frames[0].json.clone()), (Some(NATIVE_TYPE_VAD), Some(json!({"rc": 1}))));
    assert_eq!(
        (frames[1].message_type, frames[1].json.clone()),
        (Some(NATIVE_TYPE_ASR), Some(json!({"text": "check", "final": false})))
    );

    // Second partial reuses active VAD without repeating type=4 rc:1.
    t.clear();
    c.post_native_asr(&id, "check build", false).await.unwrap();
    let frames = t.frames();
    assert_eq!(frames.len(), 1);
    assert_eq!(
        (frames[0].message_type, frames[0].json.clone()),
        (Some(NATIVE_TYPE_ASR), Some(json!({"text": "check build", "final": false})))
    );

    // Final closes VAD (type=4 rc:2) and enters thinking (type=9 rc:3).
    t.clear();
    c.post_native_asr(&id, "check build status", true).await.unwrap();
    let frames = t.frames();
    assert_eq!(frames.len(), 3);
    assert_eq!(
        (frames[0].message_type, frames[0].json.clone()),
        (Some(NATIVE_TYPE_ASR), Some(json!({"text": "check build status", "final": true})))
    );
    assert_eq!((frames[1].message_type, frames[1].json.clone()), (Some(NATIVE_TYPE_VAD), Some(json!({"rc": 2}))));
    assert_eq!((frames[2].message_type, frames[2].json.clone()), (Some(NATIVE_TYPE_STATE), Some(json!({"rc": 3}))));

    // Single-shot final when vad_active == false runs the full 4-frame sequence.
    t.clear();
    c.post_native_asr(&id, "ping", true).await.unwrap();
    let types: Vec<_> = t.frames().into_iter().map(|m| (m.message_type, m.json)).collect();
    assert_eq!(
        types,
        vec![
            (Some(NATIVE_TYPE_VAD), Some(json!({"rc": 1}))),
            (Some(NATIVE_TYPE_ASR), Some(json!({"text": "ping", "final": true}))),
            (Some(NATIVE_TYPE_VAD), Some(json!({"rc": 2}))),
            (Some(NATIVE_TYPE_STATE), Some(json!({"rc": 3}))),
        ]
    );

    // Shutdown rejects with 503.
    c.shutdown().await;
    assert_eq!(c.post_native_asr(&id, "after shutdown", true).await.unwrap_err().status, 503);
}

#[tokio::test]
async fn vad_resets_on_wake_next_round_exit_and_disconnect() {
    let (c, t, _a) = harness(500);

    // 1. New wake resets vad_active.
    let id1 = wake(&c, 1);
    c.post_native_asr(&id1, "partial", false).await.unwrap();
    t.clear();
    let id2 = wake(&c, 1);
    c.post_native_asr(&id2, "fresh", false).await.unwrap();
    assert_eq!(t.frames()[0].message_type, Some(NATIVE_TYPE_VAD));
    assert_eq!(t.frames()[0].json, Some(json!({"rc": 1})));

    // 2. next_round resets vad_active.
    t.clear();
    c.handle_inbound(inbound(NA, NATIVE_TYPE_NEXT_ROUND, None, None));
    let id3 = c.native_snapshot()["wakeID"].as_str().unwrap().to_string();
    assert_ne!(id2, id3);
    c.post_native_asr(&id3, "round2", false).await.unwrap();
    assert_eq!(t.frames()[0].message_type, Some(NATIVE_TYPE_VAD));
    assert_eq!(t.frames()[0].json, Some(json!({"rc": 1})));

    // 3. exit resets vad_active and deactivates turn.
    t.clear();
    c.handle_inbound(inbound(NA, NATIVE_TYPE_EXIT, None, None));
    assert_eq!(c.post_native_asr(&id3, "after exit", false).await.unwrap_err().status, 409);
    let id4 = wake(&c, 1);
    c.post_native_asr(&id4, "after wake", false).await.unwrap();
    assert_eq!(t.frames()[0].message_type, Some(NATIVE_TYPE_VAD));
    assert_eq!(t.frames()[0].json, Some(json!({"rc": 1})));

    // 4. ConnectionLost resets vad_active and invalidates wake.
    t.clear();
    c.handle_inbound(InboundEvent::ConnectionLost { generation: 1, reason: "drop".into() });
    assert_eq!(c.post_native_asr(&id4, "after drop", false).await.unwrap_err().status, 409);
    c.handle_inbound(InboundEvent::LinkReady { generation: 1, handshake: vec![] });
    let id5 = wake(&c, 1);
    c.post_native_asr(&id5, "reconnected", false).await.unwrap();
    assert_eq!(t.frames()[0].message_type, Some(NATIVE_TYPE_VAD));
    assert_eq!(t.frames()[0].json, Some(json!({"rc": 1})));
}

#[tokio::test]
async fn reply_auto_stops_capture_verifies_sid_client_id_and_updates_last_reply_sid() {
    let (c, t, a) = harness(500);
    assert_eq!(c.post_native_reply("any", "", "q").await.unwrap_err().status, 400);
    assert_eq!(c.post_native_reply("none", "a", "q").await.unwrap_err().status, 409);

    let id = wake(&c, 1);
    c.start_native(Some(&id), Some(60)).await.unwrap();
    assert_eq!((c.state(), a.mode()), (SessionState::NativeCapturing(id.clone()), Some(AudioMode::Mono48k)));
    // Leave vad_active=true from a partial ASR to verify reply resets it.
    c.post_native_asr(&id, "how is ci", false).await.unwrap();
    t.clear();

    let res = c.post_native_reply(&id, "All tests passed.", "how is ci").await.unwrap();
    let expected_sid = reply_sid_for_wake(&id);
    assert_eq!(
        res,
        json!({"sent": "reply", "wakeID": id, "sid": expected_sid, "visible": "unverified"})
    );

    let frames = t.frames();
    assert_eq!(frames.len(), 4);
    assert_eq!(
        (frames[0].message_type, frames[0].json.clone()),
        (Some(NATIVE_TYPE_CONTROL), Some(json!({"rc": 2})))
    );
    assert_eq!(
        (frames[1].message_type, frames[1].json.clone()),
        (Some(NATIVE_TYPE_STATE), Some(json!({"rc": 3})))
    );
    assert_eq!(frames[2].message_type, Some(NATIVE_TYPE_REPLY));
    let body = frames[2].json.as_ref().unwrap();
    let uuid = body["uuid"].as_str().unwrap();
    assert_eq!(uuid.len(), 32);
    assert!(uuid.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)));
    assert_eq!(body["sub"], json!("workflow"));
    assert_eq!(body["vendor"], json!("OpenRayneo"));
    assert_eq!(body["sid"], json!(expected_sid));
    assert_eq!(body["round"], json!(-1));
    assert!(body["timestamp"].as_u64().is_some_and(|ts| ts > 0));
    assert_eq!(body["query"], json!("how is ci"));
    assert_eq!(body["domain"], json!("chat"));
    assert_eq!(body["intent"], json!("chat"));
    assert_eq!(body["offline"], json!(false));
    assert_eq!(body["answer"], json!({"text": "All tests passed.", "isFinal": true}));
    assert_eq!(
        (frames[3].message_type, frames[3].json.clone()),
        (Some(NATIVE_TYPE_REPLY_DONE), Some(json!({})))
    );

    // Capture stopped, audio released, turn stays NativeWakeReady with lastReplySID set.
    assert_eq!((c.state(), a.mode(), a.stops()), (SessionState::NativeWakeReady(id.clone()), None, 1));
    let snap = c.native_snapshot();
    assert_eq!(
        (snap["active"].clone(), snap["capturing"].clone(), snap["lastReplySID"].clone()),
        (json!(true), json!(false), json!(expected_sid))
    );

    // vad_active was reset by reply, so a subsequent partial ASR emits type=4 rc:1 again.
    t.clear();
    c.post_native_asr(&id, "again", false).await.unwrap();
    assert_eq!(t.frames()[0].message_type, Some(NATIVE_TYPE_VAD));
}

#[tokio::test]
async fn gated_wake_during_reply_and_asr_never_emits_stale_frames_or_mutates_new_turn() {
    let (c, t, _a) = harness(500);

    // 1. New 0x0d type=1 wake arrives while type=9 is gated in post_native_reply.
    let id1 = wake(&c, 1);
    let gate = t.gate_protocol(NA);
    let reply_task = tokio::spawn({
        let c = c.clone();
        let id1 = id1.clone();
        async move { c.post_native_reply(&id1, "stale reply", "stale q").await }
    });
    t.wait_frame(NA, NATIVE_TYPE_STATE).await;

    let id2 = wake(&c, 1);
    assert_ne!(id1, id2);
    t.clear_gate();
    gate.add_permits(4);

    assert_eq!(reply_task.await.unwrap().unwrap_err().status, 409);
    let types: Vec<_> = t.frames().into_iter().map(|m| m.message_type).collect();
    assert_eq!(types, vec![Some(NATIVE_TYPE_STATE)], "ZERO type=32 or type=12 frames allowed");
    assert_eq!(c.native_snapshot()["wakeID"], json!(id2));
    assert_eq!(c.native_snapshot()["lastReplySID"], Value::Null);

    // 2. New wake arrives while type=32 is gated: ZERO type=12 emitted and lastReplySID stays null.
    t.clear();
    let gate2 = t.gate_protocol(NA);
    let reply_task2 = tokio::spawn({
        let c = c.clone();
        let id2 = id2.clone();
        async move { c.post_native_reply(&id2, "mid-flight", "q2").await }
    });
    t.wait_frame(NA, NATIVE_TYPE_STATE).await;
    gate2.add_permits(1);
    t.wait_frame(NA, NATIVE_TYPE_REPLY).await;

    let id3 = wake(&c, 1);
    t.clear_gate();
    gate2.add_permits(4);
    assert_eq!(reply_task2.await.unwrap().unwrap_err().status, 409);
    let types: Vec<_> = t.frames().into_iter().map(|m| m.message_type).collect();
    assert_eq!(types, vec![Some(NATIVE_TYPE_STATE), Some(NATIVE_TYPE_REPLY)]);
    assert_eq!(c.native_snapshot()["lastReplySID"], Value::Null);

    // 3. New wake arrives while type=4 is gated in post_native_asr: no type=5 and vad_active not set on new turn.
    t.clear();
    let gate3 = t.gate_protocol(NA);
    let asr_task = tokio::spawn({
        let c = c.clone();
        let id3 = id3.clone();
        async move { c.post_native_asr(&id3, "old speech", true).await }
    });
    t.wait_frame(NA, NATIVE_TYPE_VAD).await;

    let id4 = wake(&c, 1);
    t.clear_gate();
    gate3.add_permits(4);
    assert_eq!(asr_task.await.unwrap().unwrap_err().status, 409);
    let types: Vec<_> = t.frames().into_iter().map(|m| m.message_type).collect();
    assert_eq!(types, vec![Some(NATIVE_TYPE_VAD)]);

    t.clear();
    c.post_native_asr(&id4, "new speech", false).await.unwrap();
    assert_eq!(t.frames()[0].message_type, Some(NATIVE_TYPE_VAD), "vad_active stayed false on id4");
}

#[tokio::test]
async fn stale_type11_ignored_after_reply_b_and_matching_type11_deduplicates() {
    let (c, _t, _a) = harness(500);
    let id1 = wake(&c, 1);
    let reply_a = c.post_native_reply(&id1, "Answer A", "Question A").await.unwrap();
    let sid_a = reply_a["sid"].as_str().unwrap().to_string();

    // Advance from reply A to round 2.
    c.handle_inbound(inbound(NA, NATIVE_TYPE_NEXT_ROUND, Some(json!({"sid": sid_a})), None));
    let snap2 = c.native_snapshot();
    let id2 = snap2["wakeID"].as_str().unwrap().to_string();
    assert_ne!(id1, id2);
    assert_eq!(snap2["sequence"], json!(2));

    let reply_b = c.post_native_reply(&id2, "Answer B", "Question B").await.unwrap();
    let sid_b = reply_b["sid"].as_str().unwrap().to_string();
    assert_ne!(sid_a, sid_b);

    // Delayed type=11 carrying reply A's sid is ignored.
    c.handle_inbound(inbound(NA, NATIVE_TYPE_NEXT_ROUND, Some(json!({"sid": sid_a})), None));
    let after_stale = c.native_snapshot();
    assert_eq!((after_stale["sequence"].clone(), after_stale["wakeID"].clone()), (json!(2), json!(id2)));

    // Matching type=11 carrying reply B's sid advances once, then deduplicates repeat.
    c.handle_inbound(inbound(NA, NATIVE_TYPE_NEXT_ROUND, Some(json!({"sid": sid_b})), None));
    let snap3 = c.native_snapshot();
    let id3 = snap3["wakeID"].as_str().unwrap().to_string();
    assert_ne!(id2, id3);
    assert_eq!(snap3["sequence"], json!(3));

    c.handle_inbound(inbound(NA, NATIVE_TYPE_NEXT_ROUND, Some(json!({"sid": sid_b})), None));
    let after_dup = c.native_snapshot();
    assert_eq!((after_dup["sequence"].clone(), after_dup["wakeID"].clone()), (json!(3), json!(id3)));
}

#[tokio::test]
async fn queued_start_native_cancellation_never_steals_same_wake_reservation() {
    let (c, t, a) = harness(500);
    let id = wake(&c, 1);
    let wire_guard = c.hold_wire_ops().await;

    // Start A reserves NativeCapturing(id) with capture_gen=1 and queues on wire_op_lock.
    let start_a = tokio::spawn({
        let c = c.clone();
        let id = id.clone();
        async move { c.start_native(Some(&id), Some(60)).await }
    });
    for _ in 0..200 {
        if c.state() == SessionState::NativeCapturing(id.clone()) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(c.state(), SessionState::NativeCapturing(id.clone()));

    // Cancel start A's pre-wire reservation under held wire_op_lock (bumps capture_gen -> 2).
    c.stop_native_locked(Some(&id), None, false, false).await.unwrap();
    assert_eq!(c.state(), SessionState::NativeWakeReady(id.clone()));

    // Start B reserves the SAME wakeID with capture_gen=3 and queues behind start A.
    let start_b = tokio::spawn({
        let c = c.clone();
        let id = id.clone();
        async move { c.start_native(Some(&id), Some(60)).await }
    });
    for _ in 0..200 {
        if c.state() == SessionState::NativeCapturing(id.clone()) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(c.state(), SessionState::NativeCapturing(id.clone()));

    // Release wire_op_lock: start A wakes first but sees mismatched capture_gen and aborts;
    // start B runs cleanly as the sole owner.
    drop(wire_guard);
    assert_eq!(start_a.await.unwrap().unwrap_err().status, 503);
    let snap_b = start_b.await.unwrap().unwrap();
    assert_eq!((snap_b["capturing"].clone(), snap_b["captureID"].clone()), (json!(true), json!(id)));
    assert_eq!((c.state(), a.mode(), a.stops()), (SessionState::NativeCapturing(id), Some(AudioMode::Mono48k), 0));
    let frames = t.frames();
    assert_eq!(frames.len(), 2, "only start B may emit rc:1 and type=9 rc:1");
    assert_eq!((frames[0].message_type, frames[0].json.clone()), (Some(NATIVE_TYPE_CONTROL), Some(json!({"rc": 1}))));
    assert_eq!((frames[1].message_type, frames[1].json.clone()), (Some(NATIVE_TYPE_STATE), Some(json!({"rc": 1}))));
}

#[tokio::test]
async fn reply_propagates_rc2_send_error_and_releases_local_capture() {
    let (c, t, a) = harness(500);
    let id = wake(&c, 1);
    c.start_native(Some(&id), Some(60)).await.unwrap();
    assert_eq!(a.mode(), Some(AudioMode::Mono48k));
    t.clear();

    t.fail_protocol(Some(NA));
    let err = c.post_native_reply(&id, "answer", "query").await.unwrap_err();
    assert_eq!(err.status, 502);
    assert_eq!((c.state(), a.mode(), a.stops()), (SessionState::NativeWakeReady(id), None, 1));
    let snap = c.native_snapshot();
    assert_eq!(
        (snap["capturing"].clone(), snap["lastReplySID"].clone()),
        (json!(false), Value::Null)
    );
    assert!(snap["error"].is_string());
    assert!(t.frames().is_empty(), "must not emit type=9/32/12 after rc:2 failure");
}

#[tokio::test]
async fn drop_cancelling_native_start_or_stop_restores_state_and_releases_audio() {
    let (c, t, a) = harness(500);
    let id = wake(&c, 1);

    // 1. Drop start_native while waiting on wire_op_lock restores NativeWakeReady.
    let wire_guard = c.hold_wire_ops().await;
    let queued = tokio::spawn({
        let c = c.clone();
        let id = id.clone();
        async move { c.start_native(Some(&id), Some(60)).await }
    });
    for _ in 0..200 {
        if c.state() == SessionState::NativeCapturing(id.clone()) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(c.state(), SessionState::NativeCapturing(id.clone()));
    queued.abort();
    let _ = queued.await;
    assert_eq!((c.state(), a.mode()), (SessionState::NativeWakeReady(id.clone()), None));
    assert_eq!(c.native_snapshot()["captureID"], Value::Null);
    drop(wire_guard);

    // 2. Drop start_native mid-send_native(rc:1) releases audio and restores wake-ready.
    let gate = t.gate_protocol(NA);
    let starting = tokio::spawn({
        let c = c.clone();
        let id = id.clone();
        async move { c.start_native(Some(&id), Some(60)).await }
    });
    t.wait_frame(NA, NATIVE_TYPE_CONTROL).await;
    assert_eq!((c.state(), a.mode()), (SessionState::NativeCapturing(id.clone()), Some(AudioMode::Mono48k)));
    starting.abort();
    let _ = starting.await;
    t.clear_gate();
    gate.add_permits(4);
    for _ in 0..50 {
        if c.state() == SessionState::NativeWakeReady(id.clone()) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!((c.state(), a.mode(), a.stops()), (SessionState::NativeWakeReady(id.clone()), None, 1));
    assert!(t.frames().iter().any(|m| m.message_type == Some(NATIVE_TYPE_CONTROL) && m.json == Some(json!({"rc": 2}))));
    assert_eq!((c.native_snapshot()["capturing"].clone(), c.native_snapshot()["captureID"].clone()), (json!(false), Value::Null));

    // 3. Drop post_native_reply mid-implicit-stop (rc:2) never strands Stopping or leaks audio.
    t.clear();
    c.start_native(Some(&id), Some(60)).await.unwrap();
    t.clear();
    let stop_gate = t.gate_protocol(NA);
    let stopping_reply = tokio::spawn({
        let c = c.clone();
        let id = id.clone();
        async move { c.post_native_reply(&id, "answer", "query").await }
    });
    t.wait_frame(NA, NATIVE_TYPE_CONTROL).await;
    assert_eq!(c.state(), SessionState::Stopping);
    stopping_reply.abort();
    let _ = stopping_reply.await;
    t.clear_gate();
    stop_gate.add_permits(2);
    assert_eq!((c.state(), a.mode(), a.stops()), (SessionState::NativeWakeReady(id.clone()), None, 2));
    assert_eq!((c.native_snapshot()["capturing"].clone(), c.native_snapshot()["captureID"].clone()), (json!(false), Value::Null));

    // Clean subsequent capture succeeds after all drop cancellations.
    c.start_native(Some(&id), Some(60)).await.unwrap();
    assert_eq!(c.state(), SessionState::NativeCapturing(id));
}

#[tokio::test]
async fn stale_type11_from_previous_wake_rejected_before_first_reply_on_fresh_wake() {
    let (c, _t, _a) = harness(500);
    let id1 = wake(&c, 1);
    let sid_a = c.post_native_reply(&id1, "Answer A", "Q A").await.unwrap()["sid"]
        .as_str()
        .unwrap()
        .to_string();

    // Fresh wake 2 (no reply yet): delayed type=11 carrying reply A's SID is rejected.
    let id2 = wake(&c, 1);
    assert_eq!(c.native_snapshot()["lastReplySID"], Value::Null);
    let seq2 = c.native_snapshot()["sequence"].clone();
    c.handle_inbound(inbound(NA, NATIVE_TYPE_NEXT_ROUND, Some(json!({"sid": sid_a})), None));
    assert_eq!((c.native_snapshot()["sequence"].clone(), c.native_snapshot()["wakeID"].clone()), (seq2.clone(), json!(id2)));

    // Brand-new SID before first reply on wake 2 is still accepted.
    c.handle_inbound(inbound(NA, NATIVE_TYPE_NEXT_ROUND, Some(json!({"sid": "fresh-sid-2"})), None));
    let id2b = c.native_snapshot()["wakeID"].as_str().unwrap().to_string();
    assert_ne!(id2, id2b);

    // Multi-round wake 3 -> reply C -> next_round -> reply D -> wake 4 retires both C and D.
    let id3 = wake(&c, 1);
    let sid_c = c.post_native_reply(&id3, "C", "qc").await.unwrap()["sid"].as_str().unwrap().to_string();
    c.handle_inbound(inbound(NA, NATIVE_TYPE_NEXT_ROUND, Some(json!({"sid": sid_c})), None));
    let id3b = c.native_snapshot()["wakeID"].as_str().unwrap().to_string();
    let sid_d = c.post_native_reply(&id3b, "D", "qd").await.unwrap()["sid"].as_str().unwrap().to_string();
    let id4 = wake(&c, 1);
    let seq4 = c.native_snapshot()["sequence"].clone();
    for stale in [&sid_a, &sid_c, &sid_d] {
        c.handle_inbound(inbound(NA, NATIVE_TYPE_NEXT_ROUND, Some(json!({"sid": stale})), None));
        assert_eq!((c.native_snapshot()["sequence"].clone(), c.native_snapshot()["wakeID"].clone()), (seq4.clone(), json!(id4)));
    }

    // ConnectionLost clears retired SIDs.
    c.handle_inbound(InboundEvent::ConnectionLost { generation: 1, reason: "reset".into() });
    c.handle_inbound(InboundEvent::LinkReady { generation: 1, handshake: vec![] });
    let id5 = wake(&c, 1);
    c.handle_inbound(inbound(NA, NATIVE_TYPE_NEXT_ROUND, Some(json!({"sid": sid_a})), None));
    assert_ne!(c.native_snapshot()["wakeID"], json!(id5));
}

#[tokio::test]
async fn oversized_native_asr_and_reply_return_413_before_side_effects() {
    let (c, t, a) = harness(500);
    let huge = "x".repeat(70_000);
    let id = wake(&c, 1);

    // Oversized ASR fails 413 with zero frames and leaves vad_active=false.
    assert_eq!(c.post_native_asr(&id, &huge, true).await.unwrap_err().status, 413);
    assert!(t.frames().is_empty());
    c.post_native_asr(&id, "ok", false).await.unwrap();
    assert_eq!(t.frames()[0].message_type, Some(NATIVE_TYPE_VAD));

    // Oversized reply (text or query) fails 413 without stopping active capture or emitting thinking.
    c.start_native(Some(&id), Some(60)).await.unwrap();
    t.clear();
    assert_eq!(c.post_native_reply(&id, &huge, "q").await.unwrap_err().status, 413);
    assert_eq!(c.post_native_reply(&id, "ok", &huge).await.unwrap_err().status, 413);
    assert!(t.frames().is_empty());
    assert_eq!((c.state(), a.mode(), a.stops()), (SessionState::NativeCapturing(id), Some(AudioMode::Mono48k), 0));
}

#[tokio::test]
async fn native_ownership_disconnect_and_shutdown_races() {
    let (c, t, a) = harness(500);

    // 1. Ownership change during start_native rc:1 returns 503 and emits zero type=9 {rc:1}.
    let id1 = wake(&c, 1);
    let gate = t.gate_protocol(NA);
    let start1 = tokio::spawn({
        let c = c.clone();
        let id1 = id1.clone();
        async move { c.start_native(Some(&id1), Some(60)).await }
    });
    t.wait_frame(NA, NATIVE_TYPE_CONTROL).await;
    let id2 = wake(&c, 1);
    t.clear_gate();
    gate.add_permits(2);
    assert_eq!(start1.await.unwrap().unwrap_err().status, 503);
    let types: Vec<_> = t.frames().into_iter().map(|m| m.message_type).collect();
    assert_eq!(types, vec![Some(NATIVE_TYPE_CONTROL)], "must not send stale type=9 rc:1");
    assert_eq!((c.state(), a.mode()), (SessionState::NativeWakeReady(id2.clone()), None));

    // 2. Disconnect while queued on wire_op_lock returns 503 (not 409) for ASR and reply.
    t.clear();
    let wire_guard = c.hold_wire_ops().await;
    let asr_q = tokio::spawn({
        let c = c.clone();
        let id2 = id2.clone();
        async move { c.post_native_asr(&id2, "queued", false).await }
    });
    let reply_q = tokio::spawn({
        let c = c.clone();
        let id2 = id2.clone();
        async move { c.post_native_reply(&id2, "queued", "q").await }
    });
    tokio::time::sleep(Duration::from_millis(20)).await;
    t.set_ready(false);
    c.handle_inbound(InboundEvent::ConnectionLost { generation: 1, reason: "ble drop".into() });
    drop(wire_guard);
    assert_eq!(asr_q.await.unwrap().unwrap_err().status, 503);
    assert_eq!(reply_q.await.unwrap().unwrap_err().status, 503);
    assert!(t.frames().is_empty());

    // 3. Inbound 0x0d wake after shutdown() never republishes an active turn.
    let (c2, _t2, _a2) = harness(500);
    c2.shutdown().await;
    c2.handle_inbound(inbound(NA, 1, Some(json!({"rc": 1, "mode": 1})), None));
    assert_eq!(c2.state(), SessionState::Idle);
    let snap = c2.native_snapshot();
    assert_eq!((snap["active"].clone(), snap["wakeID"].clone(), snap["sequence"].clone()), (json!(false), Value::Null, json!(0)));
}

#[tokio::test]
async fn native_streaming_reply_and_host_exit_lifecycle() {
    let (c, t, a) = harness(500);
    let id = wake(&c, 1);

    // Non-final streaming reply emits type=9 rc:2 + type=32 isFinal:false without type=12.
    let mid = c.post_native_reply_streaming(&id, "Thinking.", "q", false).await.unwrap();
    assert_eq!(mid["final"], json!(false));
    let frames = t.frames();
    assert_eq!(frames.len(), 2);
    assert_eq!((frames[0].message_type, frames[0].json.clone()), (Some(NATIVE_TYPE_STATE), Some(json!({"rc": NATIVE_STATE_RESPONDING}))));
    let inner = frames[1].json.as_ref().unwrap();
    assert_eq!((frames[1].message_type, inner["answer"]["isFinal"].clone(), inner["answer"]["text"].clone()), (Some(NATIVE_TYPE_REPLY), json!(false), json!("Thinking.")));
    assert_eq!(c.native_snapshot()["lastReplySID"], Value::Null);

    // Final reply emits type=9 rc:3 + type=32 isFinal:true + type=12 and omits "final" key.
    t.clear();
    let fin = c.post_native_reply(&id, "Done.", "q").await.unwrap();
    assert!(fin.get("final").is_none());
    let frames = t.frames();
    assert_eq!(frames.len(), 3);
    assert_eq!((frames[0].message_type, frames[0].json.clone()), (Some(NATIVE_TYPE_STATE), Some(json!({"rc": NATIVE_STATE_THINKING}))));
    assert_eq!((frames[1].message_type, frames[1].json.as_ref().unwrap()["answer"]["isFinal"].clone(), frames[2].message_type), (Some(NATIVE_TYPE_REPLY), json!(true), Some(NATIVE_TYPE_REPLY_DONE)));
    assert_eq!(c.native_snapshot()["lastReplySID"], json!(reply_sid_for_wake(&id)));

    // exit_native rejects stale wakeID, stops capture if active, sends type=7 {}, and resets Idle.
    t.clear();
    assert_eq!(c.exit_native(Some("wrong")).await.unwrap_err().status, 409);
    assert!(t.frames().is_empty());
    c.start_native(Some(&id), Some(60)).await.unwrap();
    t.clear();
    let res = c.exit_native(Some(&id)).await.unwrap();
    assert_eq!(res, json!({"sent": "exit", "wakeID": id, "wasActive": true}));
    let types: Vec<_> = t.frames().into_iter().map(|m| m.message_type).collect();
    assert_eq!(types, vec![Some(NATIVE_TYPE_CONTROL), Some(NATIVE_TYPE_HOST_EXIT)]);
    assert_eq!(t.frames()[1].json, Some(json!({})));
    assert_eq!((c.state(), a.mode(), c.native_snapshot()["active"].clone()), (SessionState::Idle, None, json!(false)));

    // Unscoped exit_native when already idle is an idempotent no-op with zero wire frames.
    t.clear();
    assert_eq!(c.exit_native(None).await.unwrap(), json!({"sent": "exit", "wakeID": Value::Null, "wasActive": false}));
    assert!(t.frames().is_empty());
}
