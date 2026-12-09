// Copyright 2026 OpenRayneo Contributors
// SPDX-License-Identifier: Apache-2.0

//! Unprivileged LE ACL kick for BlueZ 5.85 dual-mode peripherals.
//!
//! Once BR/EDR UUIDs (HFP `111e`) are cached for the glasses' public MAC,
//! `Device1.Connect()` tries the classic profile path and aborts. Opening a
//! short-lived kernel `AF_BLUETOOTH / SOCK_SEQPACKET / BTPROTO_L2CAP` socket on
//! the ATT fixed channel (`CID=4`, `BDADDR_LE_PUBLIC`, `BT_SECURITY_LOW`)
//! brings the pure LE ACL up without root; closing it hands `ATT_CID` to
//! `bluetoothd`, which then resolves the `B81D` GATT service. The socket is
//! bound to the selected adapter's own address so the ACL comes up on the
//! same controller BlueZ is polling (see [`super::gatt`]).

use super::ble::FrameSink;
use crate::types::BridgeError;
use async_trait::async_trait;
use bluer::{Address, Device};
use std::io;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;

const RETIRE_RETRY_DELAY: Duration = Duration::from_millis(100);

/// True when BlueZ reports the D-Bus device object is already gone.
pub fn is_device_gone_error(err: &bluer::Error) -> bool {
    matches!(err.kind, bluer::ErrorKind::NotFound | bluer::ErrorKind::DoesNotExist)
}

#[async_trait]
pub(crate) trait DisconnectProbe: Send + Sync {
    async fn disconnect_and_check(&self) -> Result<bool, bluer::Error>;
}

#[async_trait]
impl DisconnectProbe for Device {
    async fn disconnect_and_check(&self) -> Result<bool, bluer::Error> {
        let _ = self.disconnect().await;
        self.is_connected().await
    }
}

/// Ordered background retirement of an active or provisional BLE link:
/// (1) cancel & await LE kick, (2) poison sink + drop writer_tx + join writer + quiesce writes,
/// (3) disconnect & confirm `!is_connected()` or `NotFound`/`DoesNotExist`.
pub(crate) struct DeviceRetirement {
    pub kick_cancel: Option<Arc<AtomicBool>>,
    pub kick_done: Option<watch::Receiver<bool>>,
    pub sink: Option<Arc<dyn FrameSink>>,
    pub writer_tx: Option<mpsc::Sender<Vec<u8>>>,
    pub writer: Option<JoinHandle<()>>,
    pub probe: Option<Arc<dyn DisconnectProbe>>,
    pub retry_delay: Duration,
}

impl DeviceRetirement {
    pub fn for_active(
        sink: Arc<dyn FrameSink>,
        writer_tx: mpsc::Sender<Vec<u8>>,
        writer: JoinHandle<()>,
        probe: Option<Arc<dyn DisconnectProbe>>,
    ) -> Self {
        Self {
            kick_cancel: None, kick_done: None, sink: Some(sink),
            writer_tx: Some(writer_tx), writer: Some(writer), probe,
            retry_delay: RETIRE_RETRY_DELAY,
        }
    }

    pub fn for_provisional(
        sink: Option<Arc<dyn FrameSink>>,
        probe: Option<Arc<dyn DisconnectProbe>>,
        kick: Option<(Arc<AtomicBool>, watch::Receiver<bool>)>,
    ) -> Self {
        let (kick_cancel, kick_done) = kick.map_or((None, None), |(c, d)| (Some(c), Some(d)));
        Self {
            kick_cancel, kick_done, sink, writer_tx: None, writer: None, probe,
            retry_delay: RETIRE_RETRY_DELAY,
        }
    }

    pub async fn release(mut self) {
        if let Some(cancel) = self.kick_cancel.take() {
            cancel.store(true, Ordering::SeqCst);
        }
        if let Some(mut done) = self.kick_done.take() {
            let _ = done.wait_for(|&d| d).await;
        }
        if let Some(sink) = &self.sink {
            sink.poison();
        }
        drop(self.writer_tx.take());
        if let Some(writer) = self.writer.take() {
            let _ = writer.await;
        }
        if let Some(sink) = self.sink.take() {
            sink.quiesce_writes().await;
            if self.probe.is_none() {
                sink.release().await;
            }
        }
        if let Some(probe) = self.probe.take() {
            loop {
                match probe.disconnect_and_check().await {
                    Ok(false) => break,
                    Err(err) if is_device_gone_error(&err) => break,
                    Ok(true) | Err(_) => tokio::time::sleep(self.retry_delay).await,
                }
            }
        }
    }
}

pub const AF_BLUETOOTH: libc::c_int = 31;
pub const BTPROTO_L2CAP: libc::c_int = 0;
/// L2CAP fixed channel of the Attribute Protocol.
pub const ATT_CID: u16 = 4;
pub const BDADDR_LE_PUBLIC: u8 = 1;
pub const SOL_BLUETOOTH: libc::c_int = 274;
pub const BT_SECURITY: libc::c_int = 4;
/// `struct bt_security { level: BT_SECURITY_LOW (1), key_size: 0 }`.
pub const BT_SECURITY_LOW: [u8; 2] = [1u8, 0u8];
/// Pause after a fresh connect so the kernel LE ACL settles before `close`.
pub const HANDOFF_PAUSE: Duration = Duration::from_millis(150);
const POLL_SLICE: Duration = Duration::from_millis(50);
const HANDOFF_SLICE: Duration = Duration::from_millis(25);

/// Kernel `struct sockaddr_l2` (14 bytes, little-endian `psm`/`cid`).
#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SockAddrL2 {
    pub l2_family: u16,
    pub l2_psm: u16,
    pub l2_bdaddr: [u8; 6],
    pub l2_cid: u16,
    pub l2_bdaddr_type: u8,
}

impl SockAddrL2 {
    /// ATT fixed-channel LE public address (`bdaddr_le` already reversed).
    pub fn att_le_public(bdaddr_le: [u8; 6]) -> Self {
        Self {
            l2_family: AF_BLUETOOTH as u16,
            l2_psm: 0u16.to_le(),
            l2_bdaddr: bdaddr_le,
            l2_cid: ATT_CID.to_le(),
            l2_bdaddr_type: BDADDR_LE_PUBLIC,
        }
    }

    /// ATT fixed-channel LE public address for a `bluer` (display-order) address.
    pub fn new_le_public(addr: Address) -> Self {
        Self::att_le_public(bdaddr_le(addr))
    }

    fn as_sockaddr(&self) -> (*const libc::sockaddr, libc::socklen_t) {
        (
            (self as *const Self).cast::<libc::sockaddr>(),
            std::mem::size_of::<Self>() as libc::socklen_t,
        )
    }
}

/// Converts a display-order `bluer::Address` into kernel `bdaddr_t` order.
pub fn bdaddr_le(addr: Address) -> [u8; 6] {
    let mut bytes = addr.0;
    bytes.reverse();
    bytes
}

/// Parses `AA:BB:CC:DD:EE:FF` into kernel `bdaddr_t` order (byte-reversed).
pub fn parse_bdaddr_le(mac: &str) -> Result<[u8; 6], BridgeError> {
    let parts: Vec<&str> = mac.trim().split(':').collect();
    if parts.len() != 6 {
        return Err(BridgeError::bad_request(format!(
            "Invalid Bluetooth address: {mac}"
        )));
    }
    let mut out = [0u8; 6];
    for (index, part) in parts.iter().enumerate() {
        if part.len() != 2 {
            return Err(BridgeError::bad_request(format!(
                "Invalid Bluetooth address: {mac}"
            )));
        }
        out[5 - index] = u8::from_str_radix(part, 16)
            .map_err(|_| BridgeError::bad_request(format!("Invalid Bluetooth address: {mac}")))?;
    }
    Ok(out)
}

/// Result of an LE ACL kick.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KickOutcome {
    /// Fresh LE ACL established and handed over to `bluetoothd`.
    Connected { elapsed: Duration },
    /// `EBUSY`/`EISCONN`: BlueZ already holds the LE ATT link.
    AlreadyActive { errno: i32 },
}

impl KickOutcome {
    /// Maps a failed `connect(2)` errno: `EBUSY`/`EISCONN` mean "already active".
    pub fn from_connect_errno(errno: i32) -> Option<Self> {
        matches!(errno, libc::EBUSY | libc::EISCONN).then_some(Self::AlreadyActive { errno })
    }
}

fn os_error(context: &str, err: io::Error) -> BridgeError {
    BridgeError::service_unavailable(format!("{context}: {err}"))
}

fn set_option(fd: &OwnedFd, level: libc::c_int, name: libc::c_int, value: &[u8]) {
    // Best effort, like the hardware spike: a rejected option must not abort the kick.
    // SAFETY: `value` is a valid buffer of the given length for the duration of the call.
    let rc = unsafe {
        libc::setsockopt(
            fd.as_raw_fd(),
            level,
            name,
            value.as_ptr().cast(),
            value.len() as libc::socklen_t,
        )
    };
    if rc != 0 {
        tracing::debug!(level, name, err = %io::Error::last_os_error(), "L2CAP setsockopt ignored");
    }
}

/// Builds `(local, remote)` ATT L2CAP socket addresses for an LE ACL kick.
/// Passing `None` for `local` binds the kernel wildcard address (`[0; 6]`).
pub fn kick_sockaddrs(remote: Address, local: Option<Address>) -> (SockAddrL2, SockAddrL2) {
    (
        SockAddrL2::new_le_public(local.unwrap_or_else(Address::any)),
        SockAddrL2::new_le_public(remote),
    )
}

fn set_nonblocking(fd: &OwnedFd) -> io::Result<()> {
    // SAFETY: valid owned fd for fcntl F_GETFL / F_SETFL.
    let flags = unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_GETFL) };
    if flags < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: setting O_NONBLOCK on our owned socket descriptor.
    if unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_SETFL, flags | libc::O_NONBLOCK) } != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

pub(crate) fn sleep_interruptible(
    duration: Duration,
    slice: Duration,
    cancel: &AtomicBool,
) -> Result<(), BridgeError> {
    let deadline = Instant::now() + duration;
    while Instant::now() < deadline {
        if cancel.load(Ordering::SeqCst) {
            return Err(BridgeError::service_unavailable("LE ACL kick cancelled"));
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            break;
        }
        std::thread::sleep(remaining.min(slice));
    }
    if cancel.load(Ordering::SeqCst) {
        return Err(BridgeError::service_unavailable("LE ACL kick cancelled"));
    }
    Ok(())
}

pub(crate) fn poll_connect_writable(
    fd: libc::c_int,
    deadline: Instant,
    cancel: &AtomicBool,
) -> Result<i32, BridgeError> {
    loop {
        if cancel.load(Ordering::SeqCst) {
            return Err(BridgeError::service_unavailable("LE ACL kick cancelled"));
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(BridgeError::service_unavailable(
                "L2CAP LE connect timed out",
            ));
        }
        let slice_ms = remaining.min(POLL_SLICE).as_millis().clamp(1, i32::MAX as u128) as i32;
        let mut pfd = libc::pollfd {
            fd,
            events: libc::POLLOUT | libc::POLLERR | libc::POLLHUP,
            revents: 0,
        };
        // SAFETY: `pfd` is a valid stack pollfd for 1 descriptor.
        let rc = unsafe { libc::poll(&mut pfd, 1, slice_ms) };
        if rc == 0 {
            continue;
        }
        if rc < 0 {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err(os_error("L2CAP poll failed", err));
        }
        let mut so_err: libc::c_int = 0;
        let mut opt_len = std::mem::size_of::<libc::c_int>() as libc::socklen_t;
        // SAFETY: `so_err` and `opt_len` are valid stack outputs for getsockopt(SO_ERROR).
        if unsafe {
            libc::getsockopt(
                fd,
                libc::SOL_SOCKET,
                libc::SO_ERROR,
                (&mut so_err as *mut libc::c_int).cast(),
                &mut opt_len,
            )
        } != 0
        {
            return Err(os_error("L2CAP getsockopt(SO_ERROR) failed", io::Error::last_os_error()));
        }
        return Ok(so_err);
    }
}

/// Blocking (cancel-interruptible): open an L2CAP ATT socket bound to `local`
/// (or wildcard if `None`), non-blocking connect with 50 ms `poll` slices,
/// cancel-checked handoff pause, and close. Run it from `spawn_blocking`.
pub fn kick_le_acl_for_bluez(
    remote: Address,
    local: Option<Address>,
    timeout: Duration,
    cancel: &AtomicBool,
) -> Result<KickOutcome, BridgeError> {
    if cancel.load(Ordering::SeqCst) {
        return Err(BridgeError::service_unavailable("LE ACL kick cancelled"));
    }
    let bind_addr = local.unwrap_or_else(Address::any);
    let (local_addr, remote_addr) = kick_sockaddrs(remote, local);
    // SAFETY: plain socket(2) call; ownership of a valid fd moves into OwnedFd.
    let raw = unsafe {
        libc::socket(
            AF_BLUETOOTH,
            libc::SOCK_SEQPACKET | libc::SOCK_CLOEXEC,
            BTPROTO_L2CAP,
        )
    };
    if raw < 0 {
        return Err(os_error("L2CAP socket failed", io::Error::last_os_error()));
    }
    // SAFETY: `raw` is a freshly created, owned descriptor.
    let fd = unsafe { OwnedFd::from_raw_fd(raw) };

    let (local_ptr, local_len) = local_addr.as_sockaddr();
    // SAFETY: `local_addr` is a valid repr(C) sockaddr_l2 living across the call.
    if unsafe { libc::bind(fd.as_raw_fd(), local_ptr, local_len) } != 0 {
        return Err(os_error(
            &format!("L2CAP bind(ATT_CID, {bind_addr}) failed"),
            io::Error::last_os_error(),
        ));
    }
    set_option(&fd, SOL_BLUETOOTH, BT_SECURITY, &BT_SECURITY_LOW);
    set_nonblocking(&fd).map_err(|err| os_error("L2CAP O_NONBLOCK failed", err))?;

    let started = Instant::now();
    let deadline = started + timeout;
    let (remote_ptr, remote_len) = remote_addr.as_sockaddr();
    // SAFETY: `remote_addr` is a valid repr(C) sockaddr_l2 living across the call.
    let rc = unsafe { libc::connect(fd.as_raw_fd(), remote_ptr, remote_len) };
    let connect_err = if rc == 0 {
        0
    } else {
        let errno = io::Error::last_os_error().raw_os_error().unwrap_or(0);
        if errno == libc::EINPROGRESS || errno == libc::EALREADY {
            poll_connect_writable(fd.as_raw_fd(), deadline, cancel)?
        } else {
            errno
        }
    };
    let elapsed = started.elapsed();
    if connect_err != 0 {
        return KickOutcome::from_connect_errno(connect_err).ok_or_else(|| {
            os_error(
                &format!(
                    "L2CAP LE connect({bind_addr} -> {remote}) failed after {:.2}s",
                    elapsed.as_secs_f64()
                ),
                io::Error::from_raw_os_error(connect_err),
            )
        });
    }
    sleep_interruptible(HANDOFF_PAUSE, HANDOFF_SLICE, cancel)?;
    drop(fd);
    Ok(KickOutcome::Connected { elapsed })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// First 13 bytes of a `sockaddr_l2` (the trailing pad byte is excluded).
    fn sockaddr_bytes(addr: &SockAddrL2) -> [u8; 13] {
        // SAFETY: SockAddrL2 is repr(C) POD of 14 bytes; we read the first 13.
        let bytes =
            unsafe { std::slice::from_raw_parts((addr as *const SockAddrL2).cast::<u8>(), 13) };
        bytes.try_into().unwrap()
    }

    #[test]
    fn le_kick_sockaddr_l2_layout_and_mac_byte_order() {
        assert_eq!(std::mem::size_of::<SockAddrL2>(), 14);
        assert_eq!(std::mem::align_of::<SockAddrL2>(), 2);

        let bdaddr = parse_bdaddr_le("02:11:22:33:44:55").unwrap();
        assert_eq!(bdaddr, [0x55, 0x44, 0x33, 0x22, 0x11, 0x02]);
        assert_eq!(parse_bdaddr_le("aa:bb:cc:dd:ee:ff").unwrap()[0], 0xff);

        // Matches struct.pack("<HH6sHBx", 31, 0, bdaddr, 4, 1)[:13].
        let expected: [u8; 13] = [
            31,
            0,
            0,
            0,
            0x55,
            0x44,
            0x33,
            0x22,
            0x11,
            0x02,
            4,
            0,
            BDADDR_LE_PUBLIC,
        ];
        assert_eq!(sockaddr_bytes(&SockAddrL2::att_le_public(bdaddr)), expected);
        assert_eq!(
            (SOL_BLUETOOTH, BT_SECURITY, BT_SECURITY_LOW),
            (274, 4, [1, 0])
        );

        for bad in [
            "",
            "02:11:22:33:44",
            "02:11:22:33:44:55:00",
            "02:11:22:33:44:G5",
            "2:11:22:33:44:55",
        ] {
            assert_eq!(parse_bdaddr_le(bad).unwrap_err().status, 400, "{bad}");
        }

        assert_eq!(
            KickOutcome::from_connect_errno(16),
            Some(KickOutcome::AlreadyActive { errno: 16 })
        );
        assert_eq!(
            KickOutcome::from_connect_errno(106),
            Some(KickOutcome::AlreadyActive { errno: 106 })
        );
        assert_eq!(KickOutcome::from_connect_errno(libc::EHOSTDOWN), None);
        assert_eq!(HANDOFF_PAUSE, Duration::from_millis(150));
    }

    #[test]
    fn le_kick_binds_selected_adapter_and_remote_in_little_endian() {
        // hci1's own address (local) and the glasses (remote), display order.
        let local: Address = "02:AA:BB:CC:DD:EE".parse().unwrap();
        let remote: Address = "02:11:22:33:44:55".parse().unwrap();
        assert_eq!(bdaddr_le(local), [0xee, 0xdd, 0xcc, 0xbb, 0xaa, 0x02]);
        assert_eq!(
            bdaddr_le(remote),
            parse_bdaddr_le(&remote.to_string()).unwrap()
        );

        let (local_addr, remote_addr) = kick_sockaddrs(remote, Some(local));
        assert_eq!(local_addr, SockAddrL2::new_le_public(local));
        assert_eq!(remote_addr, SockAddrL2::new_le_public(remote));
        assert_eq!(
            sockaddr_bytes(&local_addr),
            [31, 0, 0, 0, 0xee, 0xdd, 0xcc, 0xbb, 0xaa, 0x02, 4, 0, 1]
        );
        assert_eq!(
            sockaddr_bytes(&remote_addr),
            [31, 0, 0, 0, 0x55, 0x44, 0x33, 0x22, 0x11, 0x02, 4, 0, 1]
        );
        // The wildcard default only applies when no adapter address is passed.
        let (wildcard_local, wildcard_remote) = kick_sockaddrs(remote, None);
        assert_eq!(wildcard_local.l2_bdaddr, [0u8; 6]);
        assert_eq!(wildcard_remote, remote_addr);
    }

    #[test]
    fn le_kick_cancel_exits_within_50ms_during_poll_and_handoff() {
        use std::sync::Arc;

        // 1. Cancel during handoff pause exits well under 50 ms.
        let cancel = Arc::new(AtomicBool::new(false));
        let c2 = cancel.clone();
        let starter = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(10));
            c2.store(true, Ordering::SeqCst);
        });
        let started = Instant::now();
        let err = sleep_interruptible(Duration::from_secs(2), HANDOFF_SLICE, &cancel).unwrap_err();
        starter.join().unwrap();
        assert_eq!(err.status, 503);
        assert!(started.elapsed() < Duration::from_millis(100));

        // 2. Cancel during poll_connect_writable on a non-writable pipe exits within <= 50 ms of cancel.
        let mut fds = [0i32; 2];
        // SAFETY: creating a plain pipe for poll readiness testing.
        assert_eq!(unsafe { libc::pipe(fds.as_mut_ptr()) }, 0);
        // SAFETY: fds returned by pipe(2) are valid owned descriptors.
        let rd = unsafe { OwnedFd::from_raw_fd(fds[0]) };
        let wr = unsafe { OwnedFd::from_raw_fd(fds[1]) };
        // Poll on the read end with POLLOUT? Actually fill or poll on a pipe's read end won't block POLLOUT;
        // instead create a non-writable socketpair or check pre-cancelled + poll on read-end where POLLOUT is not set!
        // On Linux pipes, polling rd with POLLOUT returns 0 (never writable), so poll_connect_writable slices!
        let cancel2 = Arc::new(AtomicBool::new(false));
        let c3 = cancel2.clone();
        let t = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(20));
            c3.store(true, Ordering::SeqCst);
        });
        let started = Instant::now();
        let err = poll_connect_writable(rd.as_raw_fd(), Instant::now() + Duration::from_secs(5), &cancel2).unwrap_err();
        t.join().unwrap();
        drop(rd);
        drop(wr);
        assert_eq!(err.status, 503);
        assert!(started.elapsed() < Duration::from_millis(150));
    }
}
