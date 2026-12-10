// Copyright 2026 OpenRayneo Contributors
// SPDX-License-Identifier: Apache-2.0

//! Live `bluer` bring-up around the LE kick: device discovery, polling for
//! `ServicesResolved` with all three `B81D` characteristics, the
//! [`GattLink`] write path (write-without-response chunking) and disconnect
//! watch, and [`establish`], which runs the `0x10` handshake through the
//! I/O-free [`BleProtocolProcessor`].

use super::ble::{BleAuthContext, BleProtocolProcessor, ByteStream, FrameSink, ReasonStream};
pub use super::le_kick::is_device_gone_error;
pub(crate) use super::le_kick::{DeviceRetirement, DisconnectProbe};
use super::le_kick::{kick_le_acl_for_bluez, KickOutcome};
use crate::protocol::tlv::PairInfo;
use crate::protocol::{BLE_PAIR_INFO_UUID, BLE_RECV_UUID, BLE_SEND_UUID, BLE_SERVICE_UUID};
use crate::types::{
    BleDiagnostics, BleTransportConfig, BridgeError, PreWriteCheck, RemoteMessage,
};
use async_trait::async_trait;
use bluer::gatt::remote::{Characteristic, CharacteristicWriteRequest};
use bluer::gatt::WriteOp;
use bluer::{AdapterEvent, Address, Device, DeviceEvent, DeviceProperty, Uuid};
use futures::{Stream, StreamExt};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;

/// Default bounded write timeout for a single chunked GATT frame write.
pub const DEFAULT_WRITE_TIMEOUT: Duration = Duration::from_secs(5);
const RETIRE_RETRY_DELAY: Duration = Duration::from_millis(100);

async fn retire_bounded(
    retire_provisional: &(dyn Fn(DeviceRetirement) -> watch::Receiver<bool> + Send + Sync),
    caller_deadline: tokio::time::Instant,
    retirement: DeviceRetirement,
) -> Result<(), BridgeError> {
    let mut done = retire_provisional(retirement);
    let completed = tokio::time::timeout_at(caller_deadline, done.wait_for(|&d| d))
        .await
        .is_ok_and(|r| r.is_ok());
    if completed {
        Ok(())
    } else {
        Err(BridgeError::service_unavailable(
            "BLE provisional link disconnect did not finish within budget",
        ))
    }
}

/// Ensures EVERY post-acquisition error path (PairInfo, device events, StartNotify,
/// handshake) schedules provisional `DeviceRetirement` before returning `Err`.
/// Returns `503 Service Unavailable` if provisional retirement exhausts `caller_deadline`,
/// preserving `err` (including `504` auth timeouts) when retirement completes in budget.
pub(super) async fn run_post_gatt_guarded<T, F, Fut>(
    probe: Arc<dyn DisconnectProbe>,
    retire_provisional: &(dyn Fn(DeviceRetirement) -> watch::Receiver<bool> + Send + Sync),
    caller_deadline: tokio::time::Instant,
    f: F,
) -> Result<T, BridgeError>
where
    F: FnOnce(Arc<std::sync::Mutex<Option<Arc<dyn FrameSink>>>>) -> Fut,
    Fut: std::future::Future<Output = Result<T, BridgeError>>,
{
    let link_slot: Arc<std::sync::Mutex<Option<Arc<dyn FrameSink>>>> =
        Arc::new(std::sync::Mutex::new(None));
    match f(link_slot.clone()).await {
        Ok(val) => Ok(val),
        Err(err) => {
            let sink = link_slot.lock().unwrap().take();
            retire_bounded(
                retire_provisional,
                caller_deadline,
                DeviceRetirement::for_provisional(sink, Some(probe), None),
            )
            .await?;
            Err(err)
        }
    }
}

/// RayNeo manufacturer company IDs seen in advertisements.
pub const RAYNEO_COMPANY_IDS: [u16; 2] = [0x5716, 0x1657];
/// ATT MTU assumed when BlueZ does not report one (`240B` chunks).
pub const FALLBACK_MTU: usize = 243;

/// Write-without-response chunk size for a raw ATT MTU: `MTU - 3`, at least 20.
pub fn write_chunk_size(att_mtu: usize) -> usize {
    att_mtu.saturating_sub(3).max(20)
}

/// Chunk size for a `bluer` `Characteristic::mtu()` value. `bluer` 0.17 already
/// applies `mtu_workaround` (`ATT_MTU - 5`), so `ATT_MTU - 3` is `bluer_mtu + 2`.
pub fn bluer_mtu_to_write_command_chunk_size(bluer_mtu: usize) -> usize {
    bluer_mtu.saturating_add(2).max(20)
}

/// Production chunk size from the `Characteristic::mtu()` result.
pub fn chunk_size_from_bluer_mtu(mtu: bluer::Result<usize>) -> usize {
    match mtu {
        Ok(bluer_mtu) => bluer_mtu_to_write_command_chunk_size(bluer_mtu),
        Err(_) => write_chunk_size(FALLBACK_MTU),
    }
}

/// Splits `frame` into ordered GATT write chunks of at most `chunk_size` bytes.
pub fn chunk_frame(frame: &[u8], chunk_size: usize) -> std::slice::Chunks<'_, u8> {
    frame.chunks(chunk_size.max(20))
}

pub(crate) fn bt_err(context: &'static str) -> impl Fn(bluer::Error) -> BridgeError {
    move |err| BridgeError::service_unavailable(format!("{context}: {err}"))
}

pub(crate) struct GattChars {
    pub send: Characteristic,
    pub recv: Characteristic,
    pub pair_info: Characteristic,
}

fn uuid(text: &str) -> Uuid {
    Uuid::parse_str(text).expect("protocol UUID constant")
}

async fn is_rayneo(device: &Device, mac_filter: Option<&str>) -> bool {
    if let Some(mac) = mac_filter {
        return device.address().to_string().eq_ignore_ascii_case(mac);
    }
    let name = device.name().await.ok().flatten().unwrap_or_default();
    let has_service = device.uuids().await.ok().flatten().is_some_and(|u| u.contains(&uuid(BLE_SERVICE_UUID)));
    let has_mfg = device.manufacturer_data().await.ok().flatten()
        .is_some_and(|m| RAYNEO_COMPANY_IDS.iter().any(|id| m.contains_key(id)));
    name.to_ascii_lowercase().contains("rayneo io") || has_service || has_mfg
}

async fn wait_discovery_stopped(adapter: &bluer::Adapter) {
    // Allow bluer's SingleSessionToken drop task to complete StopDiscovery before LE connect;
    // otherwise BlueZ can reject StopDiscovery with InProgress and leave active BLE scanning
    // running permanently, periodically halving BLE audio throughput.
    for _ in 0..20 {
        if !adapter.is_discovering().await.unwrap_or(false) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    tracing::warn!("BlueZ adapter still reporting Discovering=true after BLE scan stop");
}

pub(crate) async fn locate_device(
    adapter: &bluer::Adapter,
    config: &BleTransportConfig,
    abort: Option<(&tokio::sync::Notify, &(dyn Fn() -> bool + Sync))>,
) -> Result<Device, BridgeError> {
    let mac_filter = config.mac_filter.as_deref().map(str::trim);
    let known_addrs = adapter
        .device_addresses()
        .await
        .map_err(bt_err("BlueZ device list"))?;
    if let Some(mac) = mac_filter {
        let addr: Address = mac
            .parse()
            .map_err(|_| BridgeError::bad_request(format!("Invalid --mac {mac}")))?;
        if known_addrs.contains(&addr) {
            return adapter.device(addr).map_err(bt_err("BlueZ device"));
        }
    } else {
        // Check already-known BlueZ devices first so starts/reconnects avoid StartDiscovery.
        let mut fallback: Option<Device> = None;
        for addr in known_addrs {
            if let Ok(device) = adapter.device(addr) {
                if is_rayneo(&device, None).await {
                    if device.is_connected().await.unwrap_or(false) {
                        tracing::info!(%addr, "reusing connected RayNeo iO BLE device");
                        return Ok(device);
                    }
                    if fallback.is_none() {
                        fallback = Some(device);
                    }
                }
            }
        }
        if let Some(device) = fallback {
            tracing::info!(addr = %device.address(), "reusing known RayNeo iO BLE device");
            return Ok(device);
        }
    }

    if abort.is_some_and(|(_, f)| f()) {
        return Err(BridgeError::service_unavailable("Recovery suspended"));
    }

    let found = {
        let events = adapter
            .discover_devices_with_changes()
            .await
            .map_err(bt_err("BLE scan failed"))?;
        tokio::pin!(events);
        let scan = async {
            while let Some(event) = events.next().await {
                if let AdapterEvent::DeviceAdded(addr) = event {
                    let device = adapter.device(addr).map_err(bt_err("BlueZ device"))?;
                    if is_rayneo(&device, mac_filter).await {
                        tracing::info!(%addr, "found RayNeo iO BLE candidate");
                        return Ok(device);
                    }
                }
            }
            Err(BridgeError::service_unavailable("BLE scan ended"))
        };
        tokio::select! {
            biased;
            _ = wait_cancelled(abort) => Err(BridgeError::service_unavailable("Recovery suspended")),
            res = tokio::time::timeout(Duration::from_secs(8), scan) => res.unwrap_or_else(|_| {
                Err(BridgeError::service_unavailable(
                    "No RayNeo iO BLE peripheral found. Check glasses are unfolded and disconnected from phone.",
                ))
            }),
        }
    };
    wait_discovery_stopped(adapter).await;
    found
}

async fn find_chars(device: &Device) -> Result<Option<GattChars>, bluer::Error> {
    if !device.is_connected().await? || !device.is_services_resolved().await? {
        return Ok(None);
    }
    let (mut send, mut recv, mut pair_info) = (None, None, None);
    for service in device.services().await? {
        for ch in service.characteristics().await? {
            let id = ch.uuid().await?;
            if id == uuid(BLE_SEND_UUID) {
                send = Some(ch);
            } else if id == uuid(BLE_RECV_UUID) {
                recv = Some(ch);
            } else if id == uuid(BLE_PAIR_INFO_UUID) {
                pair_info = Some(ch);
            }
        }
    }
    Ok(match (send, recv, pair_info) {
        (Some(send), Some(recv), Some(pair_info)) => Some(GattChars {
            send,
            recv,
            pair_info,
        }),
        _ => None,
    })
}

async fn wait_cancelled(abort: Option<(&tokio::sync::Notify, &(dyn Fn() -> bool + Sync))>) {
    let Some((cancel, is_cancelled)) = abort else {
        std::future::pending::<()>().await;
        return;
    };
    loop {
        let notified = cancel.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if is_cancelled() {
            return;
        }
        notified.await;
    }
}

struct SignalOnDrop(watch::Sender<bool>);
impl Drop for SignalOnDrop {
    fn drop(&mut self) {
        let _ = self.0.send(true);
    }
}

/// Returns the `B81D` characteristics, LE-kicking from the `local` adapter
/// address first when BlueZ has not resolved them.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn ensure_gatt(
    device: &Device,
    local: Address,
    config: &BleTransportConfig,
    phase: &(dyn Fn(&str) + Sync),
    abort: Option<(&tokio::sync::Notify, &(dyn Fn() -> bool + Sync))>,
    register_kick: &(dyn Fn() -> Result<Arc<AtomicBool>, BridgeError> + Send + Sync),
    retire_provisional: &(dyn Fn(DeviceRetirement) -> watch::Receiver<bool> + Send + Sync),
    caller_deadline: tokio::time::Instant,
) -> Result<GattChars, BridgeError> {
    if let Ok(Some(chars)) = find_chars(device).await {
        return Ok(chars);
    }
    if abort.is_some_and(|(_, f)| f()) {
        return Err(BridgeError::service_unavailable("Recovery suspended"));
    }
    phase("leKick");
    let kick_cancel = register_kick()?;
    let (kick_done_tx, kick_done_rx) = watch::channel(false);
    let remote = device.address();
    let timeout = Duration::from_secs(config.le_kick_timeout_secs);
    let task_cancel = kick_cancel.clone();
    let mut kick_handle = tokio::task::spawn_blocking(move || {
        let _done = SignalOnDrop(kick_done_tx);
        kick_le_acl_for_bluez(remote, Some(local), timeout, &task_cancel)
    });
    let outcome: KickOutcome = tokio::select! {
        biased;
        _ = wait_cancelled(abort) => {
            kick_cancel.store(true, Ordering::SeqCst);
            let _ = retire_bounded(retire_provisional, caller_deadline, DeviceRetirement::for_provisional(None, Some(Arc::new(device.clone())), Some((kick_cancel, kick_done_rx)))).await;
            return Err(BridgeError::service_unavailable("Recovery suspended"));
        }
        res = &mut kick_handle => match res {
            Ok(Ok(outcome)) => outcome,
            Ok(Err(err)) => {
                retire_bounded(retire_provisional, caller_deadline, DeviceRetirement::for_provisional(None, Some(Arc::new(device.clone())), None)).await?;
                return Err(err);
            }
            Err(err) => {
                retire_bounded(retire_provisional, caller_deadline, DeviceRetirement::for_provisional(None, Some(Arc::new(device.clone())), None)).await?;
                return Err(BridgeError::internal(format!("LE kick task failed: {err}")));
            }
        },
    };
    tracing::info!(?outcome, %local, "LE L2CAP ATT kick done; waiting for ServicesResolved");
    phase("resolvingServices");
    for _ in 0..50 {
        if abort.is_some_and(|(_, f)| f()) {
            let _ = retire_bounded(retire_provisional, caller_deadline, DeviceRetirement::for_provisional(None, Some(Arc::new(device.clone())), None)).await;
            return Err(BridgeError::service_unavailable("Recovery suspended"));
        }
        if let Ok(Some(chars)) = find_chars(device).await {
            return Ok(chars);
        }
        tokio::select! {
            biased;
            _ = wait_cancelled(abort) => {
                let _ = retire_bounded(retire_provisional, caller_deadline, DeviceRetirement::for_provisional(None, Some(Arc::new(device.clone())), None)).await;
                return Err(BridgeError::service_unavailable("Recovery suspended"));
            }
            _ = tokio::time::sleep(Duration::from_millis(200)) => {}
        }
    }
    let _ = retire_bounded(retire_provisional, caller_deadline, DeviceRetirement::for_provisional(None, Some(Arc::new(device.clone())), None)).await;
    Err(BridgeError::service_unavailable(format!(
        "Missing RayNeo GATT characteristics after LE L2CAP kick ({outcome:?})"
    )))
}

struct PoisonOnDrop<'a> {
    tx: &'a watch::Sender<bool>,
    armed: bool,
}

impl Drop for PoisonOnDrop<'_> {
    fn drop(&mut self) {
        if self.armed {
            let _ = self.tx.send(true);
        }
    }
}

/// Live GATT write path (write-without-response, `ATT_MTU - 3` chunks) with
/// persistent `watch::channel(false)` poisoning and a single absolute write deadline.
pub struct GattLink {
    device: Device,
    send: Characteristic,
    chunk_size: usize,
    write_lock: tokio::sync::Mutex<()>,
    write_timeout: Duration,
    poisoned_tx: watch::Sender<bool>,
    poisoned_rx: watch::Receiver<bool>,
}

impl GattLink {
    pub fn new(device: Device, send: Characteristic, chunk_size: usize) -> Self {
        let (poisoned_tx, poisoned_rx) = watch::channel(false);
        Self {
            device,
            send,
            chunk_size,
            write_lock: tokio::sync::Mutex::new(()),
            write_timeout: DEFAULT_WRITE_TIMEOUT,
            poisoned_tx,
            poisoned_rx,
        }
    }
}

#[async_trait]
impl FrameSink for GattLink {
    async fn write_frame(&self, frame: &[u8]) -> Result<(), BridgeError> {
        self.write_frame_checked(frame, Box::new(|| Ok(()))).await
    }

    async fn write_frame_checked(
        &self,
        frame: &[u8],
        pre_write_check: PreWriteCheck,
    ) -> Result<(), BridgeError> {
        let write_deadline = tokio::time::Instant::now() + self.write_timeout;
        let mut rx = self.poisoned_rx.clone();
        if *rx.borrow() {
            return Err(BridgeError::service_unavailable("BLE link is poisoned"));
        }
        let _guard = tokio::select! {
            biased;
            _ = rx.wait_for(|&p| p) => {
                return Err(BridgeError::service_unavailable("BLE link is poisoned"));
            }
            _ = tokio::time::sleep_until(write_deadline) => {
                return Err(BridgeError::gateway_timeout("BLE write lock timed out"));
            }
            guard = self.write_lock.lock() => guard,
        };
        if *rx.borrow() {
            return Err(BridgeError::service_unavailable("BLE link is poisoned"));
        }
        pre_write_check()?;
        let mut poison_on_drop = PoisonOnDrop {
            tx: &self.poisoned_tx,
            armed: true,
        };
        let req = CharacteristicWriteRequest {
            op_type: WriteOp::Command,
            ..Default::default()
        };
        for chunk in chunk_frame(frame, self.chunk_size) {
            if *rx.borrow() {
                return Err(BridgeError::service_unavailable("BLE link is poisoned"));
            }
            tokio::select! {
                biased;
                _ = rx.wait_for(|&p| p) => {
                    return Err(BridgeError::service_unavailable("BLE link is poisoned"));
                }
                _ = tokio::time::sleep_until(write_deadline) => {
                    return Err(BridgeError::gateway_timeout("BLE GATT write timed out"));
                }
                res = self.send.write_ext(chunk, &req) => {
                    res.map_err(bt_err("BLE write failed"))?;
                }
            }
        }
        poison_on_drop.armed = false;
        Ok(())
    }

    fn poison(&self) {
        let _ = self.poisoned_tx.send(true);
    }

    fn is_poisoned(&self) -> bool {
        *self.poisoned_rx.borrow()
    }

    async fn quiesce_writes(&self) {
        self.poison();
        let _guard = self.write_lock.lock().await;
    }

    async fn release(&self) {
        self.quiesce_writes().await;
        loop {
            match self.device.disconnect_and_check().await {
                Ok(false) => break,
                Err(err) if is_device_gone_error(&err) => break,
                Ok(true) | Err(_) => tokio::time::sleep(RETIRE_RETRY_DELAY).await,
            }
        }
    }
}

/// Yields a reason when BlueZ reports the device disconnected.
pub fn device_down_stream(
    events: impl Stream<Item = DeviceEvent> + Send + 'static,
) -> ReasonStream {
    Box::pin(events.filter_map(|event| async move {
        match event {
            DeviceEvent::PropertyChanged(DeviceProperty::Connected(false)) => {
                Some("BLE device disconnected".to_string())
            }
            _ => None,
        }
    }))
}

/// An authenticated link ready for `cmd=31` and the notify loop.
pub(crate) struct Established {
    pub link: Arc<dyn FrameSink>,
    pub probe: Option<Arc<dyn DisconnectProbe>>,
    pub processor: BleProtocolProcessor,
    pub notify: ByteStream,
    pub link_down: ReasonStream,
    pub early_inbound: Vec<RemoteMessage>,
    pub ble: BleDiagnostics,
}

fn local_hostname() -> String {
    std::fs::read_to_string("/proc/sys/kernel/hostname")
        .map(|s| s.trim().to_string())
        .ok()
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "linux".to_string())
}

/// Discover → LE kick → PairInfo → notify → `cmd=17/24/25` SHA-256 auth.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn establish(
    session: &bluer::Session,
    config: &BleTransportConfig,
    pair_value: u8,
    phase: &(dyn Fn(&str) + Sync),
    abort: Option<(&tokio::sync::Notify, &(dyn Fn() -> bool + Sync))>,
    register_kick: &(dyn Fn() -> Result<Arc<AtomicBool>, BridgeError> + Send + Sync),
    retire_provisional: &(dyn Fn(DeviceRetirement) -> watch::Receiver<bool> + Send + Sync),
    caller_deadline: tokio::time::Instant,
) -> Result<Established, BridgeError> {
    let adapter = match &config.adapter_name {
        Some(name) => session.adapter(name).map_err(bt_err("BlueZ adapter"))?,
        None => session
            .default_adapter()
            .await
            .map_err(bt_err("BlueZ default adapter"))?,
    };
    let local_addr = adapter.address().await.map_err(bt_err("Adapter address"))?;
    phase("discovering");
    let device = locate_device(&adapter, config, abort).await?;
    if abort.is_some_and(|(_, f)| f()) {
        return Err(BridgeError::service_unavailable("Recovery suspended"));
    }
    let chars = ensure_gatt(
        &device,
        local_addr,
        config,
        phase,
        abort,
        register_kick,
        retire_provisional,
        caller_deadline,
    )
    .await?;

    let probe: Arc<dyn DisconnectProbe> = Arc::new(device.clone());
    run_post_gatt_guarded(probe.clone(), retire_provisional, caller_deadline, |link_slot| async move {
        phase("readingPairInfo");
        let raw_pair = chars.pair_info.read().await.map_err(bt_err("PairInfo read failed"))?;
        let info = PairInfo::parse(&raw_pair)?;
        let (local_device_id, identity_source) = if info.has_bound_device_id() {
            (info.bound_device_id, "deviceBoundIdentity".to_string())
        } else {
            (local_addr.0, format!("hostBluetoothAddress({})", adapter.name()))
        };
        let chunk_size = chunk_size_from_bluer_mtu(chars.send.mtu().await);
        let link = Arc::new(GattLink::new(device.clone(), chars.send, chunk_size));
        *link_slot.lock().unwrap() = Some(link.clone());
        let mut ble = BleDiagnostics {
            phase: "authenticating".into(), ready: false,
            ble_address: Some(device.address().to_string()),
            classic_address: Some(info.classic_mac_string()),
            identity_source: Some(identity_source),
            reported_bond_state: Some(info.bond_state),
            last_sent_pair_value: Some(pair_value),
            write_chunk_size: chunk_size,
            last_received_pairing_command: None, last_error: None,
        };
        let mut processor = BleProtocolProcessor::new(BleAuthContext {
            local_device_id, classic_mac: info.classic_mac, hostname: local_hostname(),
            platform_tag: config.platform_tag, vendor: config.vendor.clone(), pair_value,
        });

        phase("authenticating");
        let link_down = device_down_stream(device.events().await.map_err(bt_err("BlueZ device events"))?);
        let mut notify: ByteStream = Box::pin(chars.recv.notify().await.map_err(bt_err("StartNotify failed"))?);
        let mut early_inbound = Vec::new();
        let handshake = async {
            link.write_frame(&processor.start_auth(rand::random())?).await?;
            while let Some(chunk) = notify.next().await {
                let out = processor.feed(&chunk);
                for frame in &out.writes { link.write_frame(frame).await?; }
                early_inbound.extend(out.inbound);
                if let Some(verdict) = out.auth { return verdict; }
            }
            Err(BridgeError::service_unavailable("BLE notify stream closed during authentication"))
        };
        let timeout = Duration::from_secs(config.connect_timeout_secs);
        tokio::select! {
            biased;
            _ = wait_cancelled(abort) => return Err(BridgeError::service_unavailable("Recovery suspended")),
            res = tokio::time::timeout(timeout, handshake) => match res {
                Ok(Ok(())) => {}
                Ok(Err(err)) => return Err(err),
                Err(_) => return Err(BridgeError::gateway_timeout(format!(
                    "Timed out after {}s waiting for cmd=17/cmd=25 auth response",
                    config.connect_timeout_secs
                ))),
            },
        }
        ble.last_received_pairing_command = processor.last_pairing_command();
        ble.phase = "authenticated".into();
        Ok(Established { link, probe: Some(probe), processor, notify, link_down, early_inbound, ble })
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ble_chunking_splits_at_514b_mtu_minus_3() {
        assert_eq!((write_chunk_size(517), write_chunk_size(FALLBACK_MTU), write_chunk_size(23), write_chunk_size(0)), (514, 240, 20, 20));
        let frame: Vec<u8> = (0..1200u32).map(|i| i as u8).collect();
        let chunks: Vec<&[u8]> = chunk_frame(&frame, 514).collect();
        assert_eq!(chunks.iter().map(|c| c.len()).collect::<Vec<_>>(), vec![514, 514, 172]);
        assert_eq!(chunks.concat(), frame);
        assert_eq!((chunk_frame(&frame[..514], 514).count(), chunk_frame(&frame[..60], 0).count()), (1, 3));
    }

    #[test]
    fn bluer_mtu_to_write_command_chunk_size() {
        assert_eq!((super::bluer_mtu_to_write_command_chunk_size(512), super::bluer_mtu_to_write_command_chunk_size(18), super::bluer_mtu_to_write_command_chunk_size(0)), (514, 20, 20));
        assert_eq!((chunk_size_from_bluer_mtu(Ok(512)), chunk_size_from_bluer_mtu(Ok(18))), (514, 20));
        let missing = bluer::Error { kind: bluer::ErrorKind::NotFound, message: "MTU".into() };
        assert_eq!(chunk_size_from_bluer_mtu(Err(missing)), 240);
        assert_eq!(chunk_frame(&vec![0u8; 514], chunk_size_from_bluer_mtu(Ok(512))).count(), 1);
    }

    #[tokio::test]
    async fn post_gatt_errors_always_trigger_provisional_retirement() {
        use std::sync::atomic::AtomicU32;
        struct CountProbe(AtomicU32);
        #[async_trait]
        impl DisconnectProbe for CountProbe {
            async fn disconnect_and_check(&self) -> Result<bool, bluer::Error> {
                self.0.fetch_add(1, Ordering::SeqCst); Ok(false)
            }
        }
        let probe = Arc::new(CountProbe(AtomicU32::new(0)));
        let retire = |r: DeviceRetirement| {
            let (tx, rx) = watch::channel(false);
            tokio::spawn(async move { r.release().await; let _ = tx.send(true); });
            rx
        };
        let dl = tokio::time::Instant::now() + Duration::from_secs(1);
        let err = run_post_gatt_guarded::<(), _, _>(probe.clone(), &retire, dl, |slot| async move {
            *slot.lock().unwrap() = Some(Arc::new(crate::transport::tests::RecordingSink::default()));
            Err(BridgeError::service_unavailable("StartNotify failed"))
        }).await.unwrap_err();
        assert_eq!((err.status, probe.0.load(Ordering::SeqCst)), (503, 1));
    }
}
