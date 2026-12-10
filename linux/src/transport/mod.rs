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

#[cfg(test)]
use self::ble::run_notify_loop;
use self::ble::{mark_lost, mark_ready, record_replay_control, run_notify_loop_with, run_outbound_writer, OUTBOUND_QUEUE_CAPACITY};
use self::gatt::{bt_err, DeviceRetirement, DisconnectProbe, Established};
use self::recovery::{drive_recovery, RecoverySupervisor};
use crate::types::{
    BleTransportConfig, BridgeError, GlassesTransport, InboundEvent, PreWriteCheck, RemoteMessage,
    TransportDiagnostics,
};
use async_trait::async_trait;
use futures::future::BoxFuture;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{broadcast, mpsc, watch, Notify};
use tokio::task::JoinHandle;

const INBOUND_CAPACITY: usize = 256;
const DEFAULT_RETIREMENT_WAIT_TIMEOUT: Duration = Duration::from_secs(5);

/// Why `connect_link` runs: explicit `connect()`, automatic recovery, or pairing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ConnectMode { Explicit, Recovery, Pairing }

/// One automatic reconnect attempt (`connect_link(Recovery)` in production).
type RecoveryAttempt =
    Arc<dyn Fn(Arc<Inner>) -> BoxFuture<'static, Result<(), BridgeError>> + Send + Sync>;

struct DoneOnDrop(watch::Sender<bool>);
impl Drop for DoneOnDrop {
    fn drop(&mut self) { let _ = self.0.send(true); }
}

struct RetireIfPoisonedOnDrop<'a> {
    inner: &'a Arc<Inner>,
    generation: u64,
    sink: &'a Arc<dyn ble::FrameSink>,
}
impl Drop for RetireIfPoisonedOnDrop<'_> {
    fn drop(&mut self) {
        if self.sink.is_poisoned() {
            self.inner.trigger_async_retire(self.generation, "BLE write cancelled after sink poisoned".into());
        }
    }
}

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
    handshake: Vec<RemoteMessage>,
}

struct Inner {
    config: BleTransportConfig,
    retirement_wait_timeout: Duration,
    tx: broadcast::Sender<InboundEvent>,
    diag: Mutex<TransportDiagnostics>,
    active: Mutex<Option<ActiveLink>>,
    supervisor: Mutex<RecoverySupervisor>,
    shutdown_state: Mutex<ShutdownState>,
    handoff_epoch: AtomicU64,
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

    fn set_phase(&self, phase: &str) { self.diag.lock().unwrap().ble.phase = phase.to_string(); }
    fn is_suspended(&self) -> bool { self.supervisor.lock().unwrap().is_suspended() }
    fn is_shutting_down(&self) -> bool { self.shutdown_state.lock().unwrap().shutting_down }

    fn record_error(&self, err: &BridgeError) {
        let mut diag = self.diag.lock().unwrap();
        diag.ble.phase = "failed".into();
        diag.ble.last_error = Some(err.message.clone());
        diag.last_error = Some(err.message.clone());
    }

    /// Atomically checks `!shutting_down` (and optional `expected_epoch`) and registers a fresh
    /// kick cancel flag under `shutdown_state` BEFORE spawning a blocking LE kick.
    #[cfg(test)]
    fn register_kick_cancel(&self) -> Result<Arc<AtomicBool>, BridgeError> {
        self.register_kick_cancel_for_epoch(None)
    }

    fn register_kick_cancel_for_epoch(&self, expected_epoch: Option<u64>) -> Result<Arc<AtomicBool>, BridgeError> {
        let mut st = self.shutdown_state.lock().unwrap();
        if st.shutting_down {
            return Err(BridgeError::service_unavailable("daemon is shutting down"));
        }
        if expected_epoch.is_some_and(|e| self.handoff_epoch.load(Ordering::SeqCst) != e) {
            return Err(BridgeError::service_unavailable("Disconnected for handoff"));
        }
        st.active_kick_cancels.retain(|c| Arc::strong_count(c) > 1);
        let flag = Arc::new(AtomicBool::new(false));
        st.active_kick_cancels.push(flag.clone());
        Ok(flag)
    }

    fn cancel_active_kicks(&self) {
        let mut st = self.shutdown_state.lock().unwrap();
        st.active_kick_cancels.retain(|c| Arc::strong_count(c) > 1);
        for cancel in &st.active_kick_cancels {
            cancel.store(true, Ordering::SeqCst);
        }
    }

    fn is_connect_aborted(&self, mode: ConnectMode, start_epoch: u64) -> bool {
        self.is_shutting_down()
            || self.handoff_epoch.load(Ordering::SeqCst) != start_epoch
            || (mode == ConnectMode::Recovery && self.is_suspended())
    }

    /// Closes connect/pairing admission, cancels active LE kicks, and suspends recovery
    /// WITHOUT poisoning the live sink so active sessions can transmit exit frames.
    fn begin_shutdown_admission(&self) {
        {
            let mut st = self.shutdown_state.lock().unwrap();
            st.shutting_down = true;
            for cancel in &st.active_kick_cancels {
                cancel.store(true, Ordering::SeqCst);
            }
        }
        self.supervisor.lock().unwrap().suspend();
        self.cancel.notify_waiters();
    }

    async fn finish_shutdown(self: &Arc<Self>, deadline: tokio::time::Instant) {
        self.begin_shutdown_admission();
        let _ = self.retire_active_link(None, "daemon is shutting down", false);
        if tokio::time::Instant::now() < deadline {
            let _ = self.drain_retirements(deadline).await;
        }
    }

    /// Registers a pending retirement watcher (caller may hold `active`, never `supervisor`).
    fn register_pending_retirement(&self) -> (watch::Sender<bool>, watch::Receiver<bool>) {
        let (done_tx, done_rx) = watch::channel(false);
        let mut pending = self.pending_retirements.lock().unwrap();
        pending.retain(|rx| !*rx.borrow());
        pending.push(done_rx.clone());
        (done_tx, done_rx)
    }

    fn drive_registered_retirement(&self, retirement: DeviceRetirement, done_tx: watch::Sender<bool>) {
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                let _done = DoneOnDrop(done_tx);
                retirement.release().await;
            });
        } else {
            let _ = done_tx.send(true);
        }
    }

    fn spawn_retirement(&self, retirement: DeviceRetirement) -> watch::Receiver<bool> {
        let (done_tx, done_rx) = self.register_pending_retirement();
        self.drive_registered_retirement(retirement, done_tx);
        done_rx
    }

    async fn drain_retirements(&self, deadline: tokio::time::Instant) -> Result<(), BridgeError> {
        let waiters: Vec<_> = {
            let mut pending = self.pending_retirements.lock().unwrap();
            pending.retain(|rx| !*rx.borrow());
            pending.clone()
        };
        for mut rx in waiters {
            if *rx.borrow() { continue; }
            if tokio::time::Instant::now() >= deadline {
                return Err(BridgeError::service_unavailable("previous BLE link retirement did not finish within budget"));
            }
            let _ = tokio::time::timeout_at(deadline, rx.wait_for(|&d| d))
                .await
                .map_err(|_| BridgeError::service_unavailable("previous BLE link retirement did not finish within budget"))?;
        }
        self.pending_retirements.lock().unwrap().retain(|rx| !*rx.borrow());
        Ok(())
    }

    async fn retire_provisional_bounded(
        &self,
        link: Arc<dyn ble::FrameSink>,
        probe: Option<Arc<dyn DisconnectProbe>>,
        deadline: tokio::time::Instant,
    ) -> Result<(), BridgeError> {
        let mut done = self.spawn_retirement(DeviceRetirement::for_provisional(Some(link), probe, None));
        tokio::time::timeout_at(deadline, done.wait_for(|&d| d))
            .await
            .map(|_| ())
            .map_err(|_| BridgeError::service_unavailable("BLE provisional link disconnect did not finish within budget"))
    }

    async fn finish_pairing_handoff(
        &self,
        established: Established,
        caller_deadline: tokio::time::Instant,
    ) -> Result<TransportDiagnostics, BridgeError> {
        if let Err(err) = self.retire_provisional_bounded(established.link, established.probe, caller_deadline).await {
            self.record_error(&err);
            return Err(err);
        }
        let mut diag = self.diag.lock().unwrap();
        diag.ble = established.ble;
        diag.ble.phase = "pairingPrepared".into();
        drop(diag);
        Ok(self.snapshot())
    }

    /// Installs an authenticated link (marks ready, emits `LinkReady { generation, handshake }`,
    /// spawns decoupled reader & FIFO outbound writer). Rejects if recovery was suspended.
    #[cfg(test)]
    async fn install(
        self: &Arc<Self>,
        est: Established,
        mode: ConnectMode,
        caller_deadline: tokio::time::Instant,
    ) -> Result<TransportDiagnostics, BridgeError> {
        self.install_epoch(est, mode, None, caller_deadline).await
    }

    async fn install_epoch(
        self: &Arc<Self>,
        est: Established,
        mode: ConnectMode,
        expected_epoch: Option<u64>,
        caller_deadline: tokio::time::Instant,
    ) -> Result<TransportDiagnostics, BridgeError> {
        let (link, probe) = (est.link.clone(), est.probe.clone());
        if let Some(diag) = self.try_install_epoch(est, mode, expected_epoch) {
            return Ok(diag);
        }
        let _ = self.retire_provisional_bounded(link, probe, caller_deadline).await;
        self.set_phase("recoverySuspended");
        tracing::info!("connect aborted before link installation; provisional link released");
        Err(BridgeError::service_unavailable("Recovery suspended before the reconnected link was installed"))
    }

    /// Lock order: supervisor → active → diag. Holding the supervisor makes
    /// the suspension/handoff check, link install, and `on_connected` atomic w.r.t.
    /// `suspend_recovery()` and `handoff_disconnect()`.
    #[cfg(test)]
    fn try_install(
        self: &Arc<Self>,
        est: Established,
        mode: ConnectMode,
    ) -> Option<TransportDiagnostics> {
        self.try_install_epoch(est, mode, None)
    }

    fn try_install_epoch(
        self: &Arc<Self>,
        est: Established,
        mode: ConnectMode,
        expected_epoch: Option<u64>,
    ) -> Option<TransportDiagnostics> {
        let mut supervisor = self.supervisor.lock().unwrap();
        if self.is_shutting_down()
            || expected_epoch.is_some_and(|e| self.handoff_epoch.load(Ordering::SeqCst) != e)
            || (mode == ConnectMode::Recovery && supervisor.is_suspended())
        {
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
            handshake: est.early_inbound.clone(),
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
        let (reader_inner, pub_inner, reader_wtx) = (self.clone(), self.clone(), writer_tx.clone());
        let (notify, link_down, processor) = (est.notify, est.link_down, est.processor);
        let reader = tokio::spawn(async move {
            let reason = run_notify_loop_with(notify, link_down, processor, reader_wtx, |message| {
                let mut active = pub_inner.active.lock().unwrap();
                if let Some(link) = active.as_mut().filter(|l| l.generation == generation) {
                    record_replay_control(&mut link.handshake, &message);
                    let _ = pub_inner.tx.send(InboundEvent::RemoteMessage { generation, message });
                }
            }).await;
            reader_inner.trigger_async_retire(generation, reason);
        });
        *active = Some(ActiveLink {
            sink: est.link, writer_tx, reader, writer, probe: est.probe, generation,
            handshake: est.early_inbound,
        });
        supervisor.on_connected();
        drop(active);
        drop(supervisor);
        Some(snapshot)
    }

    /// Non-blocking retirement invoked from sibling writer or reader (zero self-join).
    fn trigger_async_retire(self: &Arc<Self>, generation: u64, reason: String) {
        let _ = self.retire_active_link(Some(generation), &reason, true);
    }

    /// Detaches the active link, publishes its retirement barrier atomically under
    /// `active` lock (NEVER acquiring `supervisor` while holding `active`), emits
    /// `ConnectionLost`, drives ordered `DeviceRetirement`, and schedules recovery.
    fn retire_active_link(
        self: &Arc<Self>,
        expected_gen: Option<u64>,
        reason: &str,
        trigger_recovery: bool,
    ) -> Option<watch::Receiver<bool>> {
        let (link, done_tx, done_rx) = {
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
            let _ = self.tx.send(InboundEvent::ConnectionLost { generation: link.generation, reason: reason.to_string() });
            link.sink.poison();
            link.reader.abort();
            let (done_tx, done_rx) = self.register_pending_retirement();
            (link, done_tx, done_rx)
        };
        let lost_gen = link.generation;
        self.drive_registered_retirement(
            DeviceRetirement::for_active(link.sink, link.writer_tx, link.writer, link.probe),
            done_tx,
        );
        if trigger_recovery && !self.is_suspended() && !self.is_shutting_down() {
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                let (me, mut done_watch) = (self.clone(), done_rx.clone());
                handle.spawn(async move {
                    let _ = done_watch.wait_for(|&d| d).await;
                    if me.is_suspended() || me.is_shutting_down() { return; }
                    let still_down = {
                        let active = me.active.lock().unwrap();
                        let diag = me.diag.lock().unwrap();
                        active.is_none() && diag.connection_generation == lost_gen
                    };
                    if still_down { me.spawn_recovery(); }
                });
            }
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
        self.connect_link_epoch(mode, None)
    }

    fn connect_link_epoch(
        self: Arc<Self>,
        mode: ConnectMode,
        start_epoch: Option<u64>,
    ) -> BoxFuture<'static, Result<TransportDiagnostics, BridgeError>> {
        Box::pin(async move {
            let my_epoch = start_epoch.unwrap_or_else(|| self.handoff_epoch.load(Ordering::SeqCst));
            let caller_deadline = tokio::time::Instant::now() + self.retirement_wait_timeout;
            let pairing = mode == ConnectMode::Pairing;
            let _guard = tokio::time::timeout_at(caller_deadline, self.connect_lock.lock())
                .await
                .map_err(|_| BridgeError::service_unavailable("BLE connect lock wait timed out"))?;
            if self.is_shutting_down() {
                return Err(BridgeError::service_unavailable("daemon is shutting down"));
            }
            if self.handoff_epoch.load(Ordering::SeqCst) != my_epoch {
                return Err(BridgeError::service_unavailable("Disconnected for handoff"));
            }
            if mode == ConnectMode::Recovery && self.is_suspended() {
                return Err(BridgeError::service_unavailable("Recovery suspended"));
            }
            if !pairing {
                let live = self.active.lock().unwrap().as_ref().map(|a| (a.generation, a.sink.is_poisoned()));
                match live {
                    Some((_, false)) => {
                        let mut sup = self.supervisor.lock().unwrap();
                        if self.handoff_epoch.load(Ordering::SeqCst) != my_epoch {
                            return Err(BridgeError::service_unavailable("Disconnected for handoff"));
                        }
                        sup.on_connected();
                        drop(sup);
                        return Ok(self.snapshot());
                    }
                    Some((gen, true)) => { let _ = self.retire_active_link(Some(gen), "BLE link poisoned", false); }
                    None => {}
                }
            }
            if pairing {
                let _ = self.retire_active_link(None, "Link released for pairing preparation", false);
            }
            self.drain_retirements(caller_deadline).await?;
            let pair_value = if pairing { 1 } else { self.config.pair_value_override.unwrap_or(2) };
            let phase = |p: &str| self.set_phase(p);
            let session = self.session.get_or_try_init(|| async {
                bluer::Session::new().await.map_err(bt_err("BlueZ D-Bus session"))
            });
            let is_aborted = || self.is_connect_aborted(mode, my_epoch);
            let abort = Some((&self.cancel, &is_aborted as &(dyn Fn() -> bool + Sync)));
            let register_kick = || self.register_kick_cancel_for_epoch(Some(my_epoch));
            let retire_provisional = |r: DeviceRetirement| self.spawn_retirement(r);
            let attempt = async {
                gatt::establish(session.await?, &self.config, pair_value, &phase, abort, &register_kick, &retire_provisional, caller_deadline).await
            };
            let established = match attempt.await {
                Ok(established) => established,
                Err(err) => {
                    if self.is_suspended() && (mode == ConnectMode::Recovery || self.handoff_epoch.load(Ordering::SeqCst) != my_epoch) {
                        self.set_phase("recoverySuspended");
                    } else {
                        self.record_error(&err);
                    }
                    return Err(err);
                }
            };
            if pairing {
                return self.finish_pairing_handoff(established, caller_deadline).await;
            }
            if self.is_connect_aborted(mode, my_epoch) {
                let _ = self.retire_provisional_bounded(established.link, established.probe, caller_deadline).await;
                self.set_phase("recoverySuspended");
                return Err(BridgeError::service_unavailable("Recovery suspended before foreground sync"));
            }
            let foreground = established.processor.foreground_frame()?;
            if let Err(err) = established.link.write_frame(&foreground).await {
                let out = self
                    .retire_provisional_bounded(established.link, established.probe, caller_deadline)
                    .await
                    .err()
                    .unwrap_or(err);
                self.record_error(&out);
                return Err(out);
            }
            self.install_epoch(established, mode, Some(my_epoch), caller_deadline).await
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

    fn with_recovery_attempt(config: BleTransportConfig, recovery_attempt: RecoveryAttempt) -> Self {
        let (tx, _) = broadcast::channel(INBOUND_CAPACITY);
        Self {
            inner: Arc::new(Inner {
                config, retirement_wait_timeout: DEFAULT_RETIREMENT_WAIT_TIMEOUT, tx,
                diag: Mutex::new(TransportDiagnostics::default()), active: Mutex::new(None),
                supervisor: Mutex::new(RecoverySupervisor::default()),
                shutdown_state: Mutex::new(ShutdownState::default()),
                handoff_epoch: AtomicU64::new(0),
                pending_retirements: Mutex::new(Vec::new()), cancel: Notify::new(),
                connect_lock: tokio::sync::Mutex::new(()), session: tokio::sync::OnceCell::new(),
                recovery_attempt,
            }),
        }
    }
}

#[async_trait]
impl GlassesTransport for BleTransport {
    async fn connect(&self) -> Result<TransportDiagnostics, BridgeError> {
        let start_epoch = {
            let mut sup = self.inner.supervisor.lock().unwrap();
            sup.resume_explicit();
            self.inner.handoff_epoch.load(Ordering::SeqCst)
        };
        self.inner.cancel.notify_waiters();
        self.inner.clone().connect_link_epoch(ConnectMode::Explicit, Some(start_epoch)).await
    }

    async fn prepare_pairing(&self) -> Result<TransportDiagnostics, BridgeError> {
        self.inner.clone().connect_link(ConnectMode::Pairing).await
    }

    async fn send_frame(&self, frame: Vec<u8>) -> Result<(), BridgeError> {
        self.write_on_active(None, &frame, None).await
    }

    async fn send_frame_checked(
        &self, expected_gen: u64, frame: Vec<u8>, pre_write_check: PreWriteCheck,
    ) -> Result<(), BridgeError> {
        self.write_on_active(Some(expected_gen), &frame, Some(pre_write_check)).await
    }

    fn is_generation_live(&self, expected_gen: u64) -> bool {
        self.inner.active.lock().unwrap().as_ref()
            .is_some_and(|a| a.generation == expected_gen && !a.sink.is_poisoned())
    }

    fn subscribe_inbound(&self) -> broadcast::Receiver<InboundEvent> { self.inner.tx.subscribe() }

    fn subscribe_inbound_synced(
        &self,
    ) -> (TransportDiagnostics, Vec<RemoteMessage>, broadcast::Receiver<InboundEvent>) {
        let supervisor = self.inner.supervisor.lock().unwrap();
        let active = self.inner.active.lock().unwrap();
        let mut diag = self.inner.diag.lock().unwrap().clone();
        diag.recovery_suspended = supervisor.is_suspended();
        let handshake = active.as_ref()
            .filter(|a| diag.data_channel_ready && a.generation == diag.connection_generation)
            .map(|a| a.handshake.clone()).unwrap_or_default();
        (diag, handshake, self.inner.tx.subscribe())
    }

    async fn interrupt_data_channel(&self) { self.interrupt_inner(None).await; }

    async fn interrupt_data_channel_if_generation(&self, expected_gen: u64) {
        self.interrupt_inner(Some(expected_gen)).await;
    }

    fn detach_generation_now(&self, expected_gen: u64) -> bool {
        let _ = self.inner.retire_active_link(Some(expected_gen), "Data channel interrupted for recovery", true);
        true
    }

    async fn retire_active_for_lag(&self) -> Option<u64> {
        let active_gen = self.inner.active.lock().unwrap().as_ref().map(|a| a.generation)?;
        self.interrupt_inner(Some(active_gen)).await;
        Some(active_gen)
    }

    fn begin_shutdown_admission(&self) { self.inner.begin_shutdown_admission(); }
    async fn finish_shutdown(&self, deadline: tokio::time::Instant) { self.inner.finish_shutdown(deadline).await; }
    async fn suspend_recovery(&self) { self.inner.supervisor.lock().unwrap().suspend(); self.inner.cancel.notify_waiters(); }
    async fn handoff_disconnect(&self) {
        let deadline = tokio::time::Instant::now() + self.inner.retirement_wait_timeout;
        {
            let mut sup = self.inner.supervisor.lock().unwrap();
            sup.suspend();
            self.inner.handoff_epoch.fetch_add(1, Ordering::SeqCst);
        }
        self.inner.cancel_active_kicks();
        self.inner.cancel.notify_waiters();
        let retired1 = self.inner.retire_active_link(None, "Disconnected for handoff", false);
        let retired2 = match tokio::time::timeout_at(deadline, self.inner.connect_lock.lock()).await {
            Ok(_guard) => self.inner.retire_active_link(None, "Disconnected for handoff", false),
            Err(_) => None,
        };
        let _ = self.inner.drain_retirements(deadline).await;
        if retired1.is_none() && retired2.is_none() {
            let active = self.inner.active.lock().unwrap();
            let mut diag = self.inner.diag.lock().unwrap();
            if active.is_none() && !diag.data_channel_ready {
                diag.ble.phase = "recoverySuspended".into();
            }
        }
    }
    fn diagnostics(&self) -> TransportDiagnostics { self.inner.snapshot() }
}

impl BleTransport {
    async fn write_on_active(
        &self, expected_gen: Option<u64>, frame: &[u8], check: Option<PreWriteCheck>,
    ) -> Result<(), BridgeError> {
        let picked = self.inner.active.lock().unwrap().as_ref()
            .map(|a| (a.generation, a.sink.clone(), a.sink.is_poisoned()));
        let (generation, sink) = match picked {
            Some((gen, _, _)) if expected_gen.is_some_and(|e| e != gen) => {
                return Err(BridgeError::service_unavailable(
                    "BLE data channel generation changed or is not ready",
                ));
            }
            Some((gen, _, true)) => {
                self.inner.trigger_async_retire(gen, "BLE link poisoned".into());
                return Err(BridgeError::service_unavailable("BLE link is poisoned"));
            }
            Some((gen, sink, false)) => (gen, sink),
            None => {
                let msg = if expected_gen.is_some() {
                    "BLE data channel generation changed or is not ready"
                } else {
                    "BLE data channel is not ready"
                };
                return Err(BridgeError::service_unavailable(msg));
            }
        };
        let _guard = RetireIfPoisonedOnDrop { inner: &self.inner, generation, sink: &sink };
        let res = match check {
            Some(pre) => sink.write_frame_checked(frame, pre).await,
            None => sink.write_frame(frame).await,
        };
        if let Err(ref err) = res {
            if sink.is_poisoned() {
                self.inner.trigger_async_retire(generation, format!("BLE write failed: {}", err.message));
            }
        }
        res
    }

    async fn interrupt_inner(&self, expected_gen: Option<u64>) {
        match self.inner.retire_active_link(expected_gen, "Data channel interrupted for recovery", true) {
            Some(mut done_rx) => {
                if self.inner.is_shutting_down() { return; }
                let deadline = tokio::time::Instant::now() + self.inner.retirement_wait_timeout;
                let _ = tokio::time::timeout_at(deadline, done_rx.wait_for(|&d| d)).await;
            }
            None if expected_gen.is_none() && !self.inner.is_suspended() && !self.inner.is_shutting_down() => {
                self.inner.spawn_recovery();
            }
            None => {}
        }
    }
}

#[cfg(test)]
pub(crate) mod tests;
#[cfg(test)]
mod regression_tests;
