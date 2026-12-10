// Copyright 2026 OpenRayneo Contributors
// SPDX-License-Identifier: Apache-2.0

//! `BleTransport` link-lifecycle tests on in-memory links (no BlueZ).

use super::ble::{BleAuthContext, BleProtocolProcessor, ByteStream, FrameSink, ReasonStream};
use super::gatt::{is_device_gone_error, DeviceRetirement, DisconnectProbe};
use super::recovery::{RecoveryDecision, RecoveryPolicy};
use super::*;
use crate::protocol::codec::{build_ack_frame, build_frame, DATA_MAGIC};
use crate::types::{AudioEngine, BleDiagnostics, TransportKind};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::time::Duration;
use tokio::sync::mpsc;

#[derive(Default)]
pub(crate) struct RecordingSink {
    pub frames: Mutex<Vec<Vec<u8>>>,
    pub released: AtomicBool,
    pub poisoned: AtomicBool,
    pub fail_writes: AtomicBool,
}

#[async_trait]
impl FrameSink for RecordingSink {
    async fn write_frame(&self, frame: &[u8]) -> Result<(), BridgeError> {
        if self.poisoned.load(Ordering::SeqCst) {
            return Err(BridgeError::service_unavailable("sink poisoned"));
        }
        if self.fail_writes.load(Ordering::SeqCst) {
            self.poisoned.store(true, Ordering::SeqCst);
            return Err(BridgeError::service_unavailable("injected write error"));
        }
        self.frames.lock().unwrap().push(frame.to_vec());
        Ok(())
    }
    fn poison(&self) {
        self.poisoned.store(true, Ordering::SeqCst);
    }
    fn is_poisoned(&self) -> bool {
        self.poisoned.load(Ordering::SeqCst)
    }
    async fn release(&self) {
        self.released.store(true, Ordering::SeqCst);
    }
}

pub(crate) fn test_processor() -> BleProtocolProcessor {
    BleProtocolProcessor::new(BleAuthContext {
        local_device_id: [1; 6],
        classic_mac: [2; 6],
        hostname: "h".into(),
        platform_tag: 2,
        vendor: "Linux".into(),
        pair_value: 2,
    })
}

/// An authenticated in-memory link, as `gatt::establish` would return it.
pub(super) fn fake_established(sink: Arc<dyn FrameSink>, notify: ByteStream) -> Established {
    Established {
        link: sink,
        probe: None,
        processor: test_processor(),
        notify,
        link_down: Box::pin(futures::stream::pending()),
        early_inbound: Vec::new(),
        ble: BleDiagnostics::default(),
    }
}

/// Installs an in-memory link on a real `BleTransport`; returns the notify feeder.
pub(crate) fn install_fake_link(
    t: &BleTransport,
    sink: Arc<dyn FrameSink>,
) -> mpsc::UnboundedSender<Vec<u8>> {
    let (feed, rx) = mpsc::unbounded_channel::<Vec<u8>>();
    let notify: ByteStream = Box::pin(futures::stream::unfold(rx, |mut rx| async move {
        rx.recv().await.map(|chunk| (chunk, rx))
    }));
    t.inner
        .try_install(fake_established(sink, notify), ConnectMode::Explicit)
        .expect("explicit install");
    feed
}

pub(crate) async fn next_event(rx: &mut broadcast::Receiver<InboundEvent>) -> InboundEvent {
    tokio::time::timeout(Duration::from_secs(2), rx.recv())
        .await
        .unwrap()
        .unwrap()
}

pub(super) async fn wait_until(what: &str, cond: impl Fn() -> bool) {
    for _ in 0..200 {
        if cond() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("timed out waiting for {what}");
}

fn fast_policy() -> RecoveryPolicy {
    RecoveryPolicy {
        attempts: 3,
        backoff: vec![Duration::from_millis(5), Duration::from_millis(10)],
        budget: Duration::from_secs(5),
        steady_interval: Duration::from_millis(20),
    }
}

#[tokio::test]
async fn connection_lost_event_resets_ready_flags() {
    let t = BleTransport::new(BleTransportConfig::default());
    let mut rx = t.subscribe_inbound();
    t.suspend_recovery().await; // keep the test hermetic: no live reconnect
    t.inner.supervisor.lock().unwrap().on_connected();
    let sink = Arc::new(RecordingSink::default());
    let feed = install_fake_link(&t, sink.clone());
    assert!(matches!(
        next_event(&mut rx).await,
        InboundEvent::LinkReady { generation: 1, .. }
    ));
    let d = t.diagnostics();
    assert!(d.ble_ready && d.data_channel_ready && d.ble.ready && !d.rfcomm_connected);
    assert_eq!(
        (d.transport, d.connection_generation, d.recovery_suspended),
        (TransportKind::Ble, 1, true)
    );

    t.send_frame(vec![0xaa, 0x55]).await.unwrap();
    feed.send(build_frame(0x15, 3, &[0x08, 0x01], DATA_MAGIC, 1).unwrap())
        .unwrap();
    match next_event(&mut rx).await {
        InboundEvent::RemoteMessage { generation: 1, message } => {
            assert_eq!((message.protocol_id, message.sequence), (0x15, 3));
            assert!(message.received_order > 0);
        }
        other => panic!("unexpected {other:?}"),
    }
    wait_until("auto-ACK written", || sink.frames.lock().unwrap().len() == 2).await;
    assert_eq!(
        *sink.frames.lock().unwrap(),
        vec![vec![0xaa, 0x55], build_ack_frame(0x15, 3)]
    );

    drop(feed); // notify stream closes -> link lost
    match next_event(&mut rx).await {
        InboundEvent::ConnectionLost { generation: 1, reason } => {
            assert!(reason.contains("notify stream closed"))
        }
        other => panic!("unexpected {other:?}"),
    }
    let d = t.diagnostics();
    assert!(!d.ble_ready && !d.data_channel_ready && !d.ble.ready && !d.rfcomm_connected);
    assert_eq!(d.connection_generation, 1);
    assert_eq!(d.ble.phase, "disconnected");
    assert!(d.last_error.unwrap().contains("notify stream closed"));
    assert!(t.inner.supervisor.lock().unwrap().has_ever_connected());
    assert_eq!(t.send_frame(vec![1]).await.unwrap_err().status, 503);
}

#[tokio::test]
async fn recovery_suspended_mid_attempt_does_not_install_link() {
    let sinks: Arc<Mutex<Vec<Arc<RecordingSink>>>> = Arc::default();
    let entered = Arc::new(Notify::new());
    let gate = Arc::new(Notify::new());
    let (created, e2, g2) = (sinks.clone(), entered.clone(), gate.clone());
    let t = Arc::new(BleTransport::with_recovery_attempt(
        BleTransportConfig::default(),
        Arc::new(move |inner: Arc<Inner>| {
            let sink = Arc::new(RecordingSink::default());
            created.lock().unwrap().push(sink.clone());
            let (entered, gate) = (e2.clone(), g2.clone());
            Box::pin(async move {
                // Pause mid-discovery/auth while the caller suspends recovery.
                entered.notify_one();
                gate.notified().await;
                let mut est = fake_established(sink, Box::pin(futures::stream::pending()));
                est.early_inbound.push(
                    crate::protocol::codec::decode_data_frame(
                        &build_frame(0x0d, 1, &[0x10, 0x01], DATA_MAGIC, 0).unwrap(),
                    )
                    .unwrap(),
                );
                inner
                    .install(est, ConnectMode::Recovery, tokio::time::Instant::now() + Duration::from_secs(2))
                    .await
                    .map(|_| ())
            })
        }),
    ));
    let mut rx = t.subscribe_inbound();
    let runner = t.clone();
    let recovery = tokio::spawn(async move {
        let inner = runner.inner.clone();
        drive_recovery(&runner.inner.supervisor, &runner.inner.cancel, move || {
            (inner.recovery_attempt)(inner.clone())
        })
        .await
    });

    entered.notified().await;
    t.suspend_recovery().await;
    gate.notify_one();
    assert_eq!(recovery.await.unwrap(), RecoveryDecision::Suspended);

    let sinks = sinks.lock().unwrap().clone();
    assert_eq!(sinks.len(), 1, "exactly one attempt ran");
    assert!(
        sinks[0].released.load(Ordering::SeqCst),
        "new link released"
    );
    assert!(t.inner.active.lock().unwrap().is_none());
    assert!(
        !t.inner.supervisor.lock().unwrap().has_ever_connected(),
        "suspended attempt must not record recovery success"
    );
    let d = t.diagnostics();
    assert!(!d.data_channel_ready && !d.ble_ready && d.recovery_suspended);
    assert_eq!(d.connection_generation, 0);
    assert_eq!(d.ble.phase, "recoverySuspended");
    assert!(rx.try_recv().is_err(), "no events from a rejected link");
    assert_eq!(t.send_frame(vec![1]).await.unwrap_err().status, 503);

    // A recovery attempt that starts after suspension never reaches BlueZ.
    let err = t.inner.clone().connect_link(ConnectMode::Recovery).await;
    assert_eq!(err.unwrap_err().message, "Recovery suspended");

    // Explicit connect clears suspension and installs normally.
    t.inner.supervisor.lock().unwrap().resume_explicit();
    let explicit_sink = Arc::new(RecordingSink::default());
    let _feed = install_fake_link(&t, explicit_sink);
    let d = t.diagnostics();
    assert!(d.data_channel_ready && !d.recovery_suspended && d.connection_generation == 1);
}

/// A sink whose disconnect blocks until the test opens `gate`.
#[derive(Default)]
struct GatedSink {
    entered: Notify,
    gate: Notify,
}

#[async_trait]
impl FrameSink for GatedSink {
    async fn write_frame(&self, _frame: &[u8]) -> Result<(), BridgeError> {
        Ok(())
    }
    async fn release(&self) {
        self.entered.notify_one();
        self.gate.notified().await;
    }
}

#[tokio::test]
async fn stale_interrupt_does_not_mark_replacement_link_lost() {
    let recovery_calls = Arc::new(AtomicU32::new(0));
    let calls = recovery_calls.clone();
    let t = Arc::new(BleTransport::with_recovery_attempt(
        BleTransportConfig::default(),
        Arc::new(move |_| {
            calls.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Err(BridgeError::service_unavailable("unexpected recovery")) })
        }),
    ));
    let mut rx = t.subscribe_inbound();
    let gated = Arc::new(GatedSink::default());
    let _old_feed = install_fake_link(&t, gated.clone());
    assert!(matches!(next_event(&mut rx).await, InboundEvent::LinkReady { generation: 1, .. }));
    assert_eq!(t.diagnostics().connection_generation, 1);

    let interrupter = t.clone();
    let interrupt = tokio::spawn(async move { interrupter.interrupt_data_channel().await });
    gated.entered.notified().await; // generation 1 detached; disconnect in flight
    assert!(
        matches!(rx.try_recv(), Ok(InboundEvent::ConnectionLost { generation: 1, .. })),
        "generation 1 must emit ConnectionLost before replacement installs"
    );
    let replacement = Arc::new(RecordingSink::default());
    let _new_feed = install_fake_link(&t, replacement.clone()); // concurrent connect
    assert!(matches!(next_event(&mut rx).await, InboundEvent::LinkReady { generation: 2, .. }));
    gated.gate.notify_one();
    interrupt.await.unwrap();

    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(
        recovery_calls.load(Ordering::SeqCst),
        0,
        "stale interrupt must not trigger recovery over generation 2"
    );
    let d = t.diagnostics();
    assert!(d.data_channel_ready && d.ble_ready && d.ble.ready);
    assert_eq!(d.connection_generation, 2);
    assert_eq!((d.last_error, d.ble.phase.as_str()), (None, "ready"));
    assert!(rx.try_recv().is_err(), "no ConnectionLost for generation 2");
    t.send_frame(vec![7]).await.unwrap();
    assert_eq!(*replacement.frames.lock().unwrap(), vec![vec![7]]);
}

#[tokio::test]
async fn recover_data_channel_before_first_connect_runs_one_burst() {
    let calls = Arc::new(AtomicU32::new(0));
    let succeed_from = Arc::new(AtomicU32::new(u32::MAX));
    let (c, s) = (calls.clone(), succeed_from.clone());
    let t = BleTransport::with_recovery_attempt(
        BleTransportConfig::default(),
        Arc::new(move |inner: Arc<Inner>| {
            let n = c.fetch_add(1, Ordering::SeqCst) + 1;
            let unfolded = n >= s.load(Ordering::SeqCst);
            Box::pin(async move {
                if !unfolded {
                    return Err(BridgeError::service_unavailable("glasses folded"));
                }
                let sink = Arc::new(RecordingSink::default());
                let est = fake_established(sink, Box::pin(futures::stream::pending()));
                inner
                    .install(est, ConnectMode::Recovery, tokio::time::Instant::now() + Duration::from_secs(2))
                    .await
                    .map(|_| ())
            })
        }),
    );
    *t.inner.supervisor.lock().unwrap() = RecoverySupervisor::new(fast_policy());
    let ever = || t.inner.supervisor.lock().unwrap().has_ever_connected();
    assert!(!ever());

    // Suspended: recover is a no-op.
    t.suspend_recovery().await;
    t.interrupt_data_channel().await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    t.inner.supervisor.lock().unwrap().resume_explicit();

    // Folded at startup: recover runs one 3-attempt burst, then no 60s retry.
    t.interrupt_data_channel().await;
    wait_until("burst", || calls.load(Ordering::SeqCst) == 3).await;
    tokio::time::sleep(Duration::from_millis(100)).await; // > steady interval
    assert_eq!(calls.load(Ordering::SeqCst), 3, "no steady-state retry");
    assert!(!t.diagnostics().data_channel_ready && !ever());

    // Unfolded: the next recover establishes the first connection.
    succeed_from.store(5, Ordering::SeqCst);
    t.interrupt_data_channel().await;
    wait_until("first connection", ever).await;
    assert_eq!(calls.load(Ordering::SeqCst), 5);
    let d = t.diagnostics();
    assert!(d.data_channel_ready && d.ble_ready);
    assert_eq!(d.connection_generation, 1);
}

struct MockProbe {
    results: Mutex<VecDeque<Result<bool, bluer::Error>>>,
    calls: AtomicU32,
}

#[async_trait]
impl DisconnectProbe for MockProbe {
    async fn disconnect_and_check(&self) -> Result<bool, bluer::Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.results.lock().unwrap().pop_front().unwrap_or(Ok(false))
    }
}

#[tokio::test]
async fn device_retirement_handles_real_dbus_unknown_object_and_transient_retries() {
    let dbus_err = dbus::Error::new_custom(
        "org.freedesktop.DBus.Error.UnknownObject",
        "Method \"Disconnect\" on interface \"org.bluez.Device1\" doesn't exist",
    );
    let bluer_err = bluer::Error::from(dbus_err);
    assert_eq!(bluer_err.kind, bluer::ErrorKind::NotFound);
    assert!(is_device_gone_error(&bluer_err));

    let probe = Arc::new(MockProbe {
        results: Mutex::new(VecDeque::from([
            Ok(true),
            Err(bluer::Error { kind: bluer::ErrorKind::Failed, message: "transient".into() }),
            Err(bluer_err),
        ])),
        calls: AtomicU32::new(0),
    });
    let mut ret = DeviceRetirement::for_provisional(None, Some(probe.clone()), None);
    ret.retry_delay = Duration::from_millis(5);
    ret.release().await;
    assert_eq!(probe.calls.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn notify_loop_disconnect_writer_failure_and_atomic_shutdown_kick_cancel() {
    let notify: ByteStream = Box::pin(futures::stream::pending());
    let down: ReasonStream = Box::pin(futures::stream::iter(["BLE device disconnected".to_string()]));
    let (tx, _rx) = broadcast::channel(4);
    let (wtx, _wrx) = mpsc::channel(4);
    let reason = run_notify_loop(1, notify, down, test_processor(), wtx, tx).await;
    assert_eq!(reason, "BLE device disconnected");

    // Outbound writer failure retires link asynchronously without self-joining.
    let t = BleTransport::new(BleTransportConfig::default());
    t.suspend_recovery().await;
    let mut rx = t.subscribe_inbound();
    let sink = Arc::new(RecordingSink::default());
    sink.fail_writes.store(true, Ordering::SeqCst);
    let feed = install_fake_link(&t, sink.clone());
    assert!(matches!(next_event(&mut rx).await, InboundEvent::LinkReady { generation: 1, .. }));
    feed.send(build_frame(0x15, 4, &[0x08, 0x01], DATA_MAGIC, 1).unwrap()).unwrap();
    assert!(matches!(next_event(&mut rx).await, InboundEvent::RemoteMessage { generation: 1, .. }));
    match next_event(&mut rx).await {
        InboundEvent::ConnectionLost { generation: 1, reason } => assert!(reason.contains("auto-reply write failed")),
        other => panic!("unexpected {other:?}"),
    }
    wait_until("sink retired", || sink.released.load(Ordering::SeqCst)).await;
    assert!(sink.is_poisoned());

    // send_frame_checked binds strictly to expected_gen and rejects on pre_write_check without writing.
    let sink2 = Arc::new(RecordingSink::default());
    let _feed2 = install_fake_link(&t, sink2.clone());
    assert_eq!(t.diagnostics().connection_generation, 2);
    assert_eq!(t.send_frame_checked(1, vec![1], Box::new(|| Ok(()))).await.unwrap_err().status, 503);
    assert_eq!(t.send_frame_checked(2, vec![1], Box::new(|| Err(BridgeError::conflict("aborted")))).await.unwrap_err().status, 409);
    assert!(sink2.frames.lock().unwrap().is_empty() && !sink2.is_poisoned());

    // Atomic shutdown_state flips registered kick flags and blocks new kicks WITHOUT
    // poisoning live sink yet (#18), then finish_shutdown poisons & detaches live sink!
    let k1 = t.inner.register_kick_cancel().unwrap();
    assert!(!k1.load(Ordering::SeqCst));
    t.begin_shutdown_admission();
    assert!(k1.load(Ordering::SeqCst));
    assert_eq!(t.inner.register_kick_cancel().unwrap_err().status, 503);
    assert!(!sink2.is_poisoned(), "admission shutdown must keep live sink writable for exit frames");
    t.send_frame(vec![0xaa, 0x55]).await.unwrap();
    assert_eq!(sink2.frames.lock().unwrap().len(), 1);
    t.finish_shutdown(tokio::time::Instant::now() + Duration::from_secs(1)).await;
    assert!(sink2.is_poisoned() && sink2.released.load(Ordering::SeqCst));
}

#[tokio::test]
async fn connect_link_enforces_entry_anchored_deadline_over_stuck_retirement() {
    let mut t = BleTransport::new(BleTransportConfig::default());
    Arc::get_mut(&mut t.inner).unwrap().retirement_wait_timeout = Duration::from_millis(60);
    let gated = Arc::new(GatedSink::default());
    let _feed = install_fake_link(&t, gated.clone());
    let _done = t.inner.retire_active_link(Some(1), "stuck", false);
    // #19: pending_retirements MUST already hold the uncompleted barrier synchronously
    // the moment retire_active_link detaches active (even before gated.entered fires).
    assert!(t.inner.active.lock().unwrap().is_none());
    assert!(!t.inner.pending_retirements.lock().unwrap().is_empty());
    gated.entered.notified().await;

    let started = std::time::Instant::now();
    let err = t.connect().await.unwrap_err();
    assert_eq!(err.status, 503);
    assert!(started.elapsed() < Duration::from_millis(250));
    gated.gate.notify_one();
}

#[tokio::test]
async fn concurrent_retirement_subscribe_and_install_never_deadlock() {
    // #17: Stress active <-> supervisor lock ordering across retire, subscribe_inbound_synced, and install.
    let t = Arc::new(BleTransport::new(BleTransportConfig::default()));
    t.suspend_recovery().await;
    let (t1, t2) = (t.clone(), t.clone());
    let sub_task = tokio::task::spawn_blocking(move || {
        for _ in 0..400 { let _ = t1.subscribe_inbound_synced(); }
    });
    let churn_task = tokio::spawn(async move {
        for _ in 0..200 {
            let _feed = install_fake_link(&t2, Arc::new(RecordingSink::default()));
            let _ = t2.inner.retire_active_link(None, "churn", false);
        }
    });
    tokio::time::timeout(Duration::from_secs(3), async {
        sub_task.await.unwrap();
        churn_task.await.unwrap();
    })
    .await
    .expect("must never deadlock on active <-> supervisor lock order");
}

#[tokio::test]
async fn failed_business_write_retires_poisoned_generation_and_triggers_recovery() {
    // #20: Business write error poisoning sink MUST immediately retire generation and trigger recovery.
    let recovery_calls = Arc::new(AtomicU32::new(0));
    let calls = recovery_calls.clone();
    let t = BleTransport::with_recovery_attempt(
        BleTransportConfig::default(),
        Arc::new(move |inner: Arc<Inner>| {
            calls.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move {
                let sink = Arc::new(RecordingSink::default());
                let est = fake_established(sink, Box::pin(futures::stream::pending()));
                inner.install(est, ConnectMode::Recovery, tokio::time::Instant::now() + Duration::from_secs(1)).await.map(|_| ())
            })
        }),
    );
    *t.inner.supervisor.lock().unwrap() = RecoverySupervisor::new(fast_policy());
    let mut rx = t.subscribe_inbound();
    let sink = Arc::new(RecordingSink::default());
    sink.fail_writes.store(true, Ordering::SeqCst);
    let _feed = install_fake_link(&t, sink.clone());
    assert!(matches!(next_event(&mut rx).await, InboundEvent::LinkReady { generation: 1, .. }));

    let err = t.send_frame_checked(1, vec![0xaa, 0x55], Box::new(|| Ok(()))).await.unwrap_err();
    assert_eq!(err.status, 503);
    assert!(sink.is_poisoned());
    assert!(matches!(next_event(&mut rx).await, InboundEvent::ConnectionLost { generation: 1, .. }));
    wait_until("recovery after poisoned business write", || {
        recovery_calls.load(Ordering::SeqCst) >= 1 && t.diagnostics().connection_generation == 2
    })
    .await;
    assert!(t.diagnostics().data_channel_ready);

    // #20 + connect(): an already-poisoned sink in `active` must NOT be reported ready by connect().
    t.suspend_recovery().await;
    let poisoned = Arc::new(RecordingSink::default());
    poisoned.poison();
    let _feed_p = install_fake_link(&t, poisoned.clone());
    assert_eq!(t.send_frame(vec![1]).await.unwrap_err().status, 503);
    assert!(!t.diagnostics().data_channel_ready);
}

#[tokio::test]
async fn pairing_handoff_timeout_returns_503_and_sigterm_sends_exit_within_deadline() {
    use crate::audio::FakeAudioEngine;
    use crate::protocol::codec::decode_data_frame;
    use crate::protocol::messages::{build_display_frame, PROMPT_TYPE_RESULT};
    use crate::protocol::PROTO_PROMPT;
    use crate::session::SessionCoordinator;

    // #21: Pairing provisional retirement exceeding caller_deadline MUST return 503 (never pairingPrepared).
    let t = BleTransport::new(BleTransportConfig::default());
    let gated = Arc::new(GatedSink::default());
    let est = fake_established(gated.clone(), Box::pin(futures::stream::pending()));
    let dl = tokio::time::Instant::now() + Duration::from_millis(40);
    let err = t.inner.finish_pairing_handoff(est, dl).await.unwrap_err();
    assert_eq!(err.status, 503);
    assert_ne!(t.diagnostics().ble.phase, "pairingPrepared");
    gated.gate.notify_one();

    // #18: Exact main.rs shutdown sequence transmits active VM 0x17 type=3 over live BleTransport,
    // then finish_shutdown poisons/releases sink; wedged retirement incurs ZERO wait past deadline.
    let bt = Arc::new(BleTransport::new(BleTransportConfig::default()));
    bt.suspend_recovery().await;
    let sink = Arc::new(RecordingSink::default());
    let _feed = install_fake_link(&bt, sink.clone());
    let audio = Arc::new(FakeAudioEngine::new());
    let coord = Arc::new(SessionCoordinator::new(bt.clone(), audio.clone(), Duration::from_millis(500)));
    let inbound = coord.spawn_inbound_loop();
    let start_task = tokio::spawn({ let c = coord.clone(); async move { c.start_virtual_mic(Some(60), None).await } });
    wait_until("0x17 type=1 written", || !sink.frames.lock().unwrap().is_empty()).await;
    let start_msg = decode_data_frame(&sink.frames.lock().unwrap()[0]).unwrap();
    let sid = start_msg.json.unwrap()["sid"].as_str().unwrap().to_string();
    let accept = build_display_frame(PROTO_PROMPT, 2, PROMPT_TYPE_RESULT, &serde_json::json!({"sid": sid, "code": 1})).unwrap();
    let _ = _feed.send(accept);
    start_task.await.unwrap().unwrap();
    sink.frames.lock().unwrap().clear();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    bt.begin_shutdown_admission();
    audio.begin_shutdown();
    coord.shutdown_with_deadline(deadline).await;
    bt.finish_shutdown(deadline).await;
    inbound.abort();
    let sent = sink.frames.lock().unwrap().clone();
    assert!(sent.iter().any(|f| decode_data_frame(f).is_some_and(|m| m.protocol_id == PROTO_PROMPT && m.message_type == Some(3))),
        "active VM exit frame MUST be sent before sink is poisoned");
    assert!(sink.is_poisoned() && sink.released.load(Ordering::SeqCst));

    // Stuck sink release during finish_shutdown must NOT exceed deadline!
    let bt2 = Arc::new(BleTransport::new(BleTransportConfig::default()));
    let stuck = Arc::new(GatedSink::default());
    let _f2 = install_fake_link(&bt2, stuck.clone());
    let t0 = std::time::Instant::now();
    bt2.finish_shutdown(tokio::time::Instant::now() + Duration::from_millis(50)).await;
    assert!(t0.elapsed() < Duration::from_millis(180), "finish_shutdown must not overrun deadline");
    stuck.gate.notify_one();
}

#[tokio::test]
async fn handoff_disconnect_suspends_recovery_and_releases_active_ble_link() {
    let recovery_calls = Arc::new(AtomicU32::new(0));
    let calls = recovery_calls.clone();
    let t = BleTransport::with_recovery_attempt(
        BleTransportConfig::default(),
        Arc::new(move |_| {
            calls.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Err(BridgeError::service_unavailable("unexpected recovery")) })
        }),
    );
    *t.inner.supervisor.lock().unwrap() = RecoverySupervisor::new(fast_policy());
    let mut rx = t.subscribe_inbound();
    let sink = Arc::new(RecordingSink::default());
    let _feed = install_fake_link(&t, sink.clone());
    assert!(matches!(next_event(&mut rx).await, InboundEvent::LinkReady { generation: 1, .. }));

    // suspend_recovery keeps the live BLE link connected.
    t.suspend_recovery().await;
    assert!(t.diagnostics().data_channel_ready);
    assert!(!sink.released.load(Ordering::SeqCst));

    // handoff_disconnect retires and releases the active BLE link without spawning recovery.
    t.handoff_disconnect().await;
    match next_event(&mut rx).await {
        InboundEvent::ConnectionLost { generation: 1, reason } => assert!(reason.contains("handoff")),
        other => panic!("unexpected {other:?}"),
    }
    assert!(sink.released.load(Ordering::SeqCst), "handoff must release active BLE sink");
    let d = t.diagnostics();
    assert!(!d.data_channel_ready && !d.ble_ready && d.recovery_suspended);
    tokio::time::sleep(Duration::from_millis(40)).await;
    assert_eq!(recovery_calls.load(Ordering::SeqCst), 0, "handoff must not spawn recovery");

    // Calling handoff_disconnect again while disconnected keeps recoverySuspended phase.
    t.handoff_disconnect().await;
    assert_eq!(t.diagnostics().ble.phase, "recoverySuspended");

    // In-flight Explicit connect (holding connect_lock + kick flag) is aborted by handoff_disconnect
    // and cannot install its provisional link after handoff returns.
    let t_handoff = Arc::new(t);
    let start_epoch = {
        let mut sup = t_handoff.inner.supervisor.lock().unwrap();
        sup.resume_explicit();
        t_handoff.inner.handoff_epoch.load(Ordering::SeqCst)
    };
    let kick_flag = t_handoff.inner.register_kick_cancel_for_epoch(Some(start_epoch)).unwrap();
    let held_guard = t_handoff.inner.connect_lock.lock().await;
    let h_task = tokio::spawn({
        let t = t_handoff.clone();
        async move { t.handoff_disconnect().await }
    });
    wait_until("handoff cancels kick flag", || kick_flag.load(Ordering::SeqCst)).await;
    assert!(!h_task.is_finished(), "handoff must wait for connect_lock holder to exit");
    let stale_sink = Arc::new(RecordingSink::default());
    let stale_est = fake_established(stale_sink.clone(), Box::pin(futures::stream::pending()));
    let err = t_handoff
        .inner
        .install_epoch(stale_est, ConnectMode::Explicit, Some(start_epoch), tokio::time::Instant::now() + Duration::from_secs(1))
        .await
        .unwrap_err();
    assert_eq!(err.status, 503);
    assert!(stale_sink.released.load(Ordering::SeqCst), "stale explicit connect sink must be released");
    drop(held_guard);
    h_task.await.unwrap();
    let d = t_handoff.diagnostics();
    assert!(!d.data_channel_ready && d.recovery_suspended);
}
