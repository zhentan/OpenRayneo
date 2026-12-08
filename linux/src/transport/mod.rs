// Copyright 2026 OpenRayneo Contributors
// SPDX-License-Identifier: Apache-2.0

//! Glasses transports: the BlueZ pure-BLE GATT [`BleTransport`] (LE kick,
//! `0x10` auth, auto-ACK/`0x06`, automatic recovery) and the in-memory
//! [`FakeTransport`] used by session and integration tests.

pub mod ble;
pub mod fake;
pub mod gatt;
pub mod le_kick;
pub mod recovery;

pub use self::fake::FakeTransport;

use self::ble::{run_notify_loop, run_outbound_writer, OUTBOUND_QUEUE_CAPACITY};
use self::gatt::{bt_err, DeviceRetirement, DisconnectProbe, Established};
use self::recovery::{drive_recovery, RecoverySupervisor};
use crate::types::{
    BleDiagnostics, BleTransportConfig, BridgeError, GlassesTransport, InboundEvent, PreWriteCheck,
    TransportDiagnostics, TransportKind,
};
use async_trait::async_trait;
use futures::future::BoxFuture;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{broadcast, mpsc, watch, Notify};
use tokio::task::JoinHandle;

const INBOUND_CAPACITY: usize = 256;
const DEFAULT_RETIREMENT_WAIT_TIMEOUT: Duration = Duration::from_secs(5);

/// Marks the BLE data channel ready and bumps the connection generation.
fn mark_ready(diag: &mut TransportDiagnostics, mut ble: BleDiagnostics) {
    ble.ready = true;
    ble.phase = "ready".into();
    ble.last_error = None;
    diag.ble = ble;
    diag.ble_ready = true;
    diag.data_channel_ready = true;
    diag.rfcomm_connected = false;
    diag.transport = TransportKind::Ble;
    diag.connection_generation += 1;
    diag.last_error = None;
}

/// Clears every readiness flag after a link loss (generation is kept).
fn mark_lost(diag: &mut TransportDiagnostics, reason: &str) {
    diag.ble_ready = false;
    diag.data_channel_ready = false;
    diag.rfcomm_connected = false;
    diag.ble.ready = false;
    diag.ble.phase = "disconnected".into();
    diag.last_error = Some(reason.to_string());
}

/// Why `connect_link` runs: an explicit `connect()` (clears suspension
/// itself), an automatic recovery attempt (aborts if suspended), or pairing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ConnectMode {
    Explicit,
    Recovery,
    Pairing,
}

/// One automatic reconnect attempt (`connect_link(Recovery)` in production).
type RecoveryAttempt =
    Arc<dyn Fn(Arc<Inner>) -> BoxFuture<'static, Result<(), BridgeError>> + Send + Sync>;

#[derive(Default)]
struct ShutdownState {
    shutting_down: bool,
    active_kick_cancels: Vec<Arc<AtomicBool>>,
}

struct ActiveLink {
    sink: Arc<dyn ble::FrameSink>,
    writer_tx: mpsc::Sender<Vec<u8>>,
    reader: JoinHandle<()>,
    writer: JoinHandle<()>,
    probe: Option<Arc<dyn DisconnectProbe>>,
    generation: u64,
}

struct Inner {
    config: BleTransportConfig,
    retirement_wait_timeout: Duration,
    tx: broadcast::Sender<InboundEvent>,
    diag: Mutex<TransportDiagnostics>,
    active: Mutex<Option<ActiveLink>>,
    supervisor: Mutex<RecoverySupervisor>,
    shutdown_state: Mutex<ShutdownState>,
    pending_retirements: Mutex<Vec<watch::Receiver<bool>>>,
    cancel: Notify,
    connect_lock: tokio::sync::Mutex<()>,
    /// One BlueZ D-Bus session reused by every (re)connect attempt.
    session: tokio::sync::OnceCell<bluer::Session>,
    recovery_attempt: RecoveryAttempt,
}

impl Inner {
    fn snapshot(&self) -> TransportDiagnostics {
        let mut diag = self.diag.lock().unwrap().clone();
        diag.recovery_suspended = self.supervisor.lock().unwrap().is_suspended();
        diag
    }

    fn set_phase(&self, phase: &str) {
        self.diag.lock().unwrap().ble.phase = phase.to_string();
    }

    fn record_error(&self, err: &BridgeError) {
        let mut diag = self.diag.lock().unwrap();
        diag.ble.phase = "failed".into();
        diag.ble.last_error = Some(err.message.clone());
        diag.last_error = Some(err.message.clone());
    }

    fn is_suspended(&self) -> bool {
        self.supervisor.lock().unwrap().is_suspended()
    }

    fn is_shutting_down(&self) -> bool {
        self.shutdown_state.lock().unwrap().shutting_down
    }

    /// Atomically checks `!shutting_down` and registers a fresh kick cancel flag
    /// under `shutdown_state` BEFORE spawning a blocking LE kick.
    fn register_kick_cancel(&self) -> Result<Arc<AtomicBool>, BridgeError> {
        let mut st = self.shutdown_state.lock().unwrap();
        if st.shutting_down {
            return Err(BridgeError::service_unavailable("daemon is shutting down"));
        }
        st.active_kick_cancels.retain(|c| Arc::strong_count(c) > 1);
        let flag = Arc::new(AtomicBool::new(false));
        st.active_kick_cancels.push(flag.clone());
        Ok(flag)
    }

    fn begin_shutdown(&self) {
        {
            let mut st = self.shutdown_state.lock().unwrap();
            st.shutting_down = true;
            for cancel in &st.active_kick_cancels {
                cancel.store(true, Ordering::SeqCst);
            }
        }
        self.supervisor.lock().unwrap().suspend();
        self.cancel.notify_waiters();
        if let Some(link) = self.active.lock().unwrap().as_ref() {
            link.sink.poison();
        }
    }

    fn spawn_retirement(&self, retirement: DeviceRetirement) -> watch::Receiver<bool> {
        let (done_tx, done_rx) = watch::channel(false);
        tokio::spawn(async move {
            retirement.release().await;
            let _ = done_tx.send(true);
        });
        let mut pending = self.pending_retirements.lock().unwrap();
        pending.retain(|rx| !*rx.borrow());
        pending.push(done_rx.clone());
        done_rx
    }

    async fn drain_retirements(&self, deadline: tokio::time::Instant) -> Result<(), BridgeError> {
        let waiters: Vec<_> = {
            let mut pending = self.pending_retirements.lock().unwrap();
            pending.retain(|rx| !*rx.borrow());
            pending.clone()
        };
        for mut rx in waiters {
            match tokio::time::timeout_at(deadline, rx.wait_for(|&d| d)).await {
                Ok(_) => {}
                Err(_) => {
                    return Err(BridgeError::service_unavailable(
                        "previous BLE link retirement did not finish within budget",
                    ));
                }
            }
        }
        self.pending_retirements.lock().unwrap().retain(|rx| !*rx.borrow());
        Ok(())
    }

    async fn retire_provisional_bounded(
        &self,
        link: Arc<dyn ble::FrameSink>,
        probe: Option<Arc<dyn DisconnectProbe>>,
        deadline: tokio::time::Instant,
    ) {
        let mut done = self.spawn_retirement(DeviceRetirement::for_provisional(Some(link), probe, None));
        let _ = tokio::time::timeout_at(deadline, done.wait_for(|&d| d)).await;
    }

    /// Installs an authenticated link (marks ready, emits `LinkReady { generation, handshake }`,
    /// spawns decoupled reader & FIFO outbound writer). Rejects if recovery was suspended.
    async fn install(
        self: &Arc<Self>,
        est: Established,
        mode: ConnectMode,
        caller_deadline: tokio::time::Instant,
    ) -> Result<TransportDiagnostics, BridgeError> {
        let (link, probe) = (est.link.clone(), est.probe.clone());
        if let Some(diag) = self.try_install(est, mode) {
            return Ok(diag);
        }
        self.retire_provisional_bounded(link, probe, caller_deadline).await;
        self.set_phase("recoverySuspended");
        tracing::info!("recovery suspended mid-attempt; reconnected link released");
        Err(BridgeError::service_unavailable(
            "Recovery suspended before the reconnected link was installed",
        ))
    }

    /// Lock order: supervisor → active → diag. Holding the supervisor makes
    /// the suspension check, link install, and `on_connected` atomic w.r.t.
    /// `suspend_recovery()`.
    fn try_install(
        self: &Arc<Self>,
        est: Established,
        mode: ConnectMode,
    ) -> Option<TransportDiagnostics> {
        let mut supervisor = self.supervisor.lock().unwrap();
        if self.is_shutting_down() || (mode == ConnectMode::Recovery && supervisor.is_suspended()) {
            return None;
        }
        let mut active = self.active.lock().unwrap();
        let (generation, snapshot) = {
            let mut diag = self.diag.lock().unwrap();
            mark_ready(&mut diag, est.ble);
            let mut snap = diag.clone();
            snap.recovery_suspended = supervisor.is_suspended();
            (diag.connection_generation, snap)
        };
        let _ = self.tx.send(InboundEvent::LinkReady {
            generation,
            handshake: est.early_inbound,
        });
        let (writer_tx, writer_rx) = mpsc::channel(OUTBOUND_QUEUE_CAPACITY);
        let writer_inner = self.clone();
        let writer_sink = est.link.clone();
        let writer = tokio::spawn(async move {
            run_outbound_writer(writer_rx, writer_sink, move |reason| {
                writer_inner.trigger_async_retire(generation, reason);
            })
            .await;
        });
        let reader_inner = self.clone();
        let reader_tx = self.tx.clone();
        let reader_writer_tx = writer_tx.clone();
        let (notify, link_down, processor) = (est.notify, est.link_down, est.processor);
        let reader = tokio::spawn(async move {
            let reason = run_notify_loop(generation, notify, link_down, processor, reader_writer_tx, reader_tx).await;
            reader_inner.trigger_async_retire(generation, reason);
        });
        *active = Some(ActiveLink { sink: est.link, writer_tx, reader, writer, probe: est.probe, generation });
        supervisor.on_connected();
        drop(active);
        drop(supervisor);
        Some(snapshot)
    }

    /// Non-blocking retirement invoked from sibling writer or reader (zero self-join).
    fn trigger_async_retire(self: &Arc<Self>, generation: u64, reason: String) {
        let _ = self.retire_active_link(Some(generation), &reason, true);
    }

    /// Detaches the active link, marks lost, emits `ConnectionLost` while holding `active`,
    /// spawns ordered `DeviceRetirement`, and optionally schedules recovery.
    fn retire_active_link(
        self: &Arc<Self>,
        expected_gen: Option<u64>,
        reason: &str,
        trigger_recovery: bool,
    ) -> Option<watch::Receiver<bool>> {
        let (link, should_recover) = {
            let mut active = self.active.lock().unwrap();
            if let Some(expected) = expected_gen {
                if active.as_ref().is_none_or(|l| l.generation != expected) {
                    return None;
                }
            }
            let link = active.take()?;
            {
                let mut diag = self.diag.lock().unwrap();
                if diag.connection_generation == link.generation {
                    mark_lost(&mut diag, reason);
                }
            }
            tracing::warn!(generation = link.generation, %reason, "BLE data link retired");
            let _ = self.tx.send(InboundEvent::ConnectionLost {
                generation: link.generation,
                reason: reason.to_string(),
            });
            link.sink.poison();
            link.reader.abort();
            let recover = trigger_recovery && !self.is_suspended() && !self.is_shutting_down();
            (link, recover)
        };
        let done_rx = self.spawn_retirement(DeviceRetirement::for_active(link.sink, link.writer_tx, link.writer, link.probe));
        if should_recover {
            let me = self.clone();
            let lost_gen = link.generation;
            let mut done_watch = done_rx.clone();
            tokio::spawn(async move {
                let _ = done_watch.wait_for(|&d| d).await;
                if me.is_suspended() || me.is_shutting_down() {
                    return;
                }
                let still_down = {
                    let active = me.active.lock().unwrap();
                    let diag = me.diag.lock().unwrap();
                    active.is_none() && diag.connection_generation == lost_gen
                };
                if still_down {
                    me.spawn_recovery();
                }
            });
        }
        Some(done_rx)
    }

    fn spawn_recovery(self: &Arc<Self>) {
        let inner = self.clone();
        tokio::spawn(async move {
            let attempt = inner.clone();
            let outcome = drive_recovery(&inner.supervisor, &inner.cancel, move || {
                (attempt.recovery_attempt)(attempt.clone())
            })
            .await;
            tracing::info!(?outcome, "BLE recovery finished");
        });
    }

    /// Entry-bounded connect: single `caller_deadline` spans `connect_lock`,
    /// `pending_retirements` drain, and any provisional release.
    fn connect_link(
        self: Arc<Self>,
        mode: ConnectMode,
    ) -> BoxFuture<'static, Result<TransportDiagnostics, BridgeError>> {
        Box::pin(async move {
            let caller_deadline = tokio::time::Instant::now() + self.retirement_wait_timeout;
            let pairing = mode == ConnectMode::Pairing;
            let _guard = tokio::time::timeout_at(caller_deadline, self.connect_lock.lock())
                .await
                .map_err(|_| BridgeError::service_unavailable("BLE connect lock wait timed out"))?;
            if self.is_shutting_down() {
                return Err(BridgeError::service_unavailable("daemon is shutting down"));
            }
            if mode == ConnectMode::Recovery && self.is_suspended() {
                return Err(BridgeError::service_unavailable("Recovery suspended"));
            }
            if !pairing && self.active.lock().unwrap().is_some() {
                return Ok(self.snapshot());
            }
            if pairing {
                let _ = self.retire_active_link(None, "Link released for pairing preparation", false);
            }
            self.drain_retirements(caller_deadline).await?;
            let pair_value = if pairing {
                1
            } else {
                self.config.pair_value_override.unwrap_or(2)
            };
            let phase = |p: &str| self.set_phase(p);
            let session = self.session.get_or_try_init(|| async {
                bluer::Session::new()
                    .await
                    .map_err(bt_err("BlueZ D-Bus session"))
            });
            let is_aborted = || {
                self.is_shutting_down() || (mode == ConnectMode::Recovery && self.is_suspended())
            };
            let abort = Some((&self.cancel, &is_aborted as &(dyn Fn() -> bool + Sync)));
            let register_kick = || self.register_kick_cancel();
            let retire_provisional = |r: DeviceRetirement| self.spawn_retirement(r);
            let attempt = async {
                gatt::establish(session.await?, &self.config, pair_value, &phase, abort, &register_kick, &retire_provisional, caller_deadline).await
            };
            let established = match attempt.await {
                Ok(established) => established,
                Err(err) => {
                    if mode == ConnectMode::Recovery && self.is_suspended() {
                        self.set_phase("recoverySuspended");
                    } else {
                        self.record_error(&err);
                    }
                    return Err(err);
                }
            };
            if pairing {
                self.retire_provisional_bounded(established.link, established.probe, caller_deadline).await;
                let mut diag = self.diag.lock().unwrap();
                diag.ble = established.ble;
                diag.ble.phase = "pairingPrepared".into();
                drop(diag);
                return Ok(self.snapshot());
            }
            if self.is_shutting_down() || (mode == ConnectMode::Recovery && self.is_suspended()) {
                self.retire_provisional_bounded(established.link, established.probe, caller_deadline).await;
                self.set_phase("recoverySuspended");
                return Err(BridgeError::service_unavailable("Recovery suspended before foreground sync"));
            }
            let foreground = established.processor.foreground_frame()?;
            if let Err(err) = established.link.write_frame(&foreground).await {
                self.retire_provisional_bounded(established.link, established.probe, caller_deadline).await;
                self.record_error(&err);
                return Err(err);
            }
            self.install(established, mode, caller_deadline).await
        })
    }
}

/// BlueZ pure-BLE GATT transport with automatic recovery after the first
/// successful `connect()` (unless `suspend_recovery()` is called).
pub struct BleTransport {
    inner: Arc<Inner>,
}

impl BleTransport {
    pub fn new(config: BleTransportConfig) -> Self {
        Self::with_recovery_attempt(
            config,
            Arc::new(|inner: Arc<Inner>| {
                Box::pin(async move { inner.connect_link(ConnectMode::Recovery).await.map(|_| ()) })
            }),
        )
    }

    fn with_recovery_attempt(
        config: BleTransportConfig,
        recovery_attempt: RecoveryAttempt,
    ) -> Self {
        let (tx, _) = broadcast::channel(INBOUND_CAPACITY);
        Self {
            inner: Arc::new(Inner {
                config,
                retirement_wait_timeout: DEFAULT_RETIREMENT_WAIT_TIMEOUT,
                tx,
                diag: Mutex::new(TransportDiagnostics::default()),
                active: Mutex::new(None),
                supervisor: Mutex::new(RecoverySupervisor::default()),
                shutdown_state: Mutex::new(ShutdownState::default()),
                pending_retirements: Mutex::new(Vec::new()),
                cancel: Notify::new(),
                connect_lock: tokio::sync::Mutex::new(()),
                session: tokio::sync::OnceCell::new(),
                recovery_attempt,
            }),
        }
    }
}

#[async_trait]
impl GlassesTransport for BleTransport {
    async fn connect(&self) -> Result<TransportDiagnostics, BridgeError> {
        self.inner.supervisor.lock().unwrap().resume_explicit();
        self.inner.cancel.notify_waiters();
        let diag = self
            .inner
            .clone()
            .connect_link(ConnectMode::Explicit)
            .await?;
        self.inner.supervisor.lock().unwrap().on_connected();
        Ok(diag)
    }

    async fn prepare_pairing(&self) -> Result<TransportDiagnostics, BridgeError> {
        self.inner.clone().connect_link(ConnectMode::Pairing).await
    }

    async fn send_frame(&self, frame: Vec<u8>) -> Result<(), BridgeError> {
        let sink = self
            .inner
            .active
            .lock()
            .unwrap()
            .as_ref()
            .filter(|a| !a.sink.is_poisoned())
            .map(|a| a.sink.clone());
        let sink =
            sink.ok_or_else(|| BridgeError::service_unavailable("BLE data channel is not ready"))?;
        sink.write_frame(&frame).await
    }

    async fn send_frame_checked(
        &self,
        expected_gen: u64,
        frame: Vec<u8>,
        pre_write_check: PreWriteCheck,
    ) -> Result<(), BridgeError> {
        let sink = self
            .inner
            .active
            .lock()
            .unwrap()
            .as_ref()
            .filter(|a| a.generation == expected_gen && !a.sink.is_poisoned())
            .map(|a| a.sink.clone());
        let sink = sink.ok_or_else(|| {
            BridgeError::service_unavailable("BLE data channel generation changed or is not ready")
        })?;
        sink.write_frame_checked(&frame, pre_write_check).await
    }

    fn is_generation_live(&self, expected_gen: u64) -> bool {
        self.inner
            .active
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(|a| a.generation == expected_gen && !a.sink.is_poisoned())
    }

    fn subscribe_inbound(&self) -> broadcast::Receiver<InboundEvent> {
        self.inner.tx.subscribe()
    }

    fn subscribe_inbound_synced(
        &self,
    ) -> (TransportDiagnostics, broadcast::Receiver<InboundEvent>) {
        let supervisor = self.inner.supervisor.lock().unwrap();
        let _active = self.inner.active.lock().unwrap();
        let mut diag = self.inner.diag.lock().unwrap().clone();
        diag.recovery_suspended = supervisor.is_suspended();
        let rx = self.inner.tx.subscribe();
        (diag, rx)
    }

    async fn interrupt_data_channel(&self) {
        self.interrupt_inner(None).await;
    }

    async fn interrupt_data_channel_if_generation(&self, expected_gen: u64) {
        self.interrupt_inner(Some(expected_gen)).await;
    }

    async fn retire_active_for_lag(&self) -> Option<u64> {
        let active_gen = self
            .inner
            .active
            .lock()
            .unwrap()
            .as_ref()
            .map(|a| a.generation)?;
        self.interrupt_inner(Some(active_gen)).await;
        Some(active_gen)
    }

    fn begin_shutdown(&self) {
        self.inner.begin_shutdown();
    }

    async fn suspend_recovery(&self) {
        self.inner.supervisor.lock().unwrap().suspend();
        self.inner.cancel.notify_waiters();
    }

    fn diagnostics(&self) -> TransportDiagnostics {
        self.inner.snapshot()
    }
}

impl BleTransport {
    async fn interrupt_inner(&self, expected_gen: Option<u64>) {
        match self.inner.retire_active_link(
            expected_gen,
            "Data channel interrupted for recovery",
            true,
        ) {
            Some(mut done_rx) => {
                let deadline =
                    tokio::time::Instant::now() + self.inner.retirement_wait_timeout;
                let _ = tokio::time::timeout_at(deadline, done_rx.wait_for(|&d| d)).await;
            }
            None if expected_gen.is_none()
                && !self.inner.is_suspended()
                && !self.inner.is_shutting_down() =>
            {
                self.inner.spawn_recovery();
            }
            None => {}
        }
    }
}

#[cfg(test)]
pub(crate) mod tests;
