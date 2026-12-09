// Copyright 2026 OpenRayneo Contributors
// SPDX-License-Identifier: Apache-2.0

//! BlueZ pure-BLE GATT link: the I/O-free [`BleProtocolProcessor`] (stream
//! parsing, `0x10` SHA-256 auth, `55AA` auto-ACK, `0x06` capability reply),
//! the [`FrameSink`] seam, and the notify loop that drives exactly that
//! processor over a live link (see [`super::gatt`] for the `bluer` bring-up).

use crate::protocol::codec::{build_ack_frame, StreamParser};
use crate::protocol::messages::build_capabilities_reply_frame;
use crate::protocol::tlv::{
    build_app_visibility_frame, build_auth_challenge_frame, build_device_info_frame,
    parse_pairing_command, verify_auth_response, CMD_AUTH_RESPONSE, CMD_DEVICE_INFO,
    TLV_ECDH_PUBLIC_KEY,
};
use crate::protocol::captions::{
    CAPTIONS_TYPE_AUDIO, CAPTIONS_TYPE_EXIT, CAPTIONS_TYPE_LAYOUT_RESULT, CAPTIONS_TYPE_START_RESULT,
};
use crate::protocol::{
    PROTO_CAPABILITIES, PROTO_CAPTIONS, PROTO_NATIVE_ASSISTANT, PROTO_PAIRING, PROTO_PROMPT,
};
use crate::types::{
    alloc_receive_order_range, now_unix_ms, BleDiagnostics, BridgeError, InboundEvent,
    PreWriteCheck, RemoteMessage, TransportDiagnostics, TransportKind,
};
use async_trait::async_trait;
use futures::{Stream, StreamExt};
use std::pin::Pin;
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::{broadcast, mpsc};

/// Bounded FIFO queue capacity for transport auto-replies (`55AA` ACK / `0x06`).
pub const OUTBOUND_QUEUE_CAPACITY: usize = 64;

/// Marks the BLE data channel ready and bumps the connection generation.
pub(crate) fn mark_ready(diag: &mut TransportDiagnostics, mut ble: BleDiagnostics) {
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
pub(crate) fn mark_lost(diag: &mut TransportDiagnostics, reason: &str) {
    diag.ble_ready = false;
    diag.data_channel_ready = false;
    diag.rfcomm_connected = false;
    diag.ble.ready = false;
    diag.ble.phase = "disconnected".into();
    diag.last_error = Some(reason.to_string());
}

/// Fixed sequence of the `cmd=31` app-foreground frame.
pub const FOREGROUND_SEQUENCE: u16 = 0x7800;
/// `0x10` sub-command forwarded to the session instead of the auth machine.
pub const CMD_APP_EVENT: u8 = 0x1E;

/// Identity material for the `0x10` handshake.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BleAuthContext {
    pub local_device_id: [u8; 6],
    pub classic_mac: [u8; 6],
    pub hostname: String,
    pub platform_tag: u8,
    pub vendor: String,
    pub pair_value: u8,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AuthPhase {
    Idle,
    AwaitingDeviceInfo,
    AwaitingAuthResponse,
    Authenticated,
    Failed(BridgeError),
}

/// Effects of one notify chunk: frames to write back, business frames for
/// the session, and the auth verdict if this chunk settled it.
#[derive(Debug, Default)]
pub struct ProcessorOutput {
    pub writes: Vec<Vec<u8>>,
    pub inbound: Vec<RemoteMessage>,
    pub auth: Option<Result<(), BridgeError>>,
}

/// I/O-free BLE link state. The transport owns the `0x10`/`0x06` sequence
/// counter (starting at 0) and is the sole sender of `55AA` ACKs.
#[derive(Debug)]
pub struct BleProtocolProcessor {
    ctx: BleAuthContext,
    parser: StreamParser,
    next_seq: u16,
    rand4: [u8; 4],
    phase: AuthPhase,
    last_pairing_command: Option<u8>,
}

impl BleProtocolProcessor {
    pub fn new(ctx: BleAuthContext) -> Self {
        Self {
            ctx,
            parser: StreamParser::new(),
            next_seq: 0,
            rand4: [0; 4],
            phase: AuthPhase::Idle,
            last_pairing_command: None,
        }
    }

    pub fn with_next_sequence(mut self, sequence: u16) -> Self {
        self.next_seq = sequence;
        self
    }

    pub fn phase(&self) -> &AuthPhase {
        &self.phase
    }

    pub fn last_pairing_command(&self) -> Option<u8> {
        self.last_pairing_command
    }

    fn next_sequence(&mut self) -> u16 {
        let seq = self.next_seq;
        self.next_seq = self.next_seq.wrapping_add(1);
        seq
    }

    /// Builds `cmd=17` DeviceInfo; `rand4` is reserved for the `cmd=24` challenge.
    pub fn start_auth(&mut self, rand4: [u8; 4]) -> Result<Vec<u8>, BridgeError> {
        self.rand4 = rand4;
        self.parser.clear();
        let seq = self.next_sequence();
        let frame = build_device_info_frame(
            seq,
            &self.ctx.local_device_id,
            &self.ctx.hostname,
            self.ctx.platform_tag,
            &self.ctx.vendor,
            self.ctx.pair_value,
        )?;
        self.phase = AuthPhase::AwaitingDeviceInfo;
        Ok(frame)
    }

    /// `cmd=31` app foreground (`0x7800`).
    pub fn foreground_frame(&self) -> Result<Vec<u8>, BridgeError> {
        build_app_visibility_frame(FOREGROUND_SEQUENCE, true)
    }

    /// Feeds one notify chunk through the stream parser and link rules,
    /// reserving a contiguous monotonic receive-order range for its bytes.
    pub fn feed(&mut self, chunk: &[u8]) -> ProcessorOutput {
        let mut out = ProcessorOutput::default();
        let base_order = alloc_receive_order_range(chunk.len());
        for message in self.parser.feed_with_order(chunk, base_order) {
            self.handle(message, &mut out);
        }
        out
    }

    fn handle(&mut self, mut message: RemoteMessage, out: &mut ProcessorOutput) {
        message.received_at_ms = now_unix_ms();
        if message.is_ack {
            return;
        }
        if message.needs_ack() {
            out.writes
                .push(build_ack_frame(message.protocol_id, message.sequence));
        }
        if message.protocol_id == PROTO_CAPABILITIES && message.message_type == Some(1) {
            let seq = self.next_sequence();
            match build_capabilities_reply_frame(seq) {
                Ok(frame) => out.writes.push(frame),
                Err(err) => tracing::warn!(error = %err, "0x06 capability reply failed"),
            }
        }
        if message.protocol_id == PROTO_PAIRING
            && message.raw_payload.first() != Some(&CMD_APP_EVENT)
        {
            self.handle_pairing(&message, out);
            return;
        }
        out.inbound.push(message);
    }

    fn fail(&mut self, err: BridgeError, out: &mut ProcessorOutput) {
        self.phase = AuthPhase::Failed(err.clone());
        out.auth = Some(Err(err));
    }

    fn handle_pairing(&mut self, message: &RemoteMessage, out: &mut ProcessorOutput) {
        let Some(command) = parse_pairing_command(&message.raw_payload) else {
            tracing::debug!(payload = %hex::encode(&message.raw_payload), "unparsed 0x10 payload");
            return;
        };
        self.last_pairing_command = Some(command.command);
        match (command.command, &self.phase) {
            (CMD_DEVICE_INFO, AuthPhase::AwaitingDeviceInfo) => {
                if command.tlvs.contains_key(&TLV_ECDH_PUBLIC_KEY) {
                    let err = BridgeError::unauthorized(
                        "Glasses requested account-bound ECDH authentication (TLV 25), unsupported in v1",
                    );
                    return self.fail(err, out);
                }
                let seq = self.next_sequence();
                let ctx = &self.ctx;
                match build_auth_challenge_frame(
                    seq,
                    &self.rand4,
                    &ctx.local_device_id,
                    &ctx.classic_mac,
                ) {
                    Ok(frame) => {
                        out.writes.push(frame);
                        self.phase = AuthPhase::AwaitingAuthResponse;
                    }
                    Err(err) => self.fail(err, out),
                }
            }
            (CMD_AUTH_RESPONSE, AuthPhase::AwaitingAuthResponse) => {
                match verify_auth_response(
                    &command.tlvs,
                    &self.ctx.local_device_id,
                    &self.ctx.classic_mac,
                ) {
                    Ok(()) => {
                        self.phase = AuthPhase::Authenticated;
                        out.auth = Some(Ok(()));
                    }
                    Err(err) => self.fail(err, out),
                }
            }
            (cmd, phase) => {
                tracing::debug!(cmd, ?phase, body = %hex::encode(&command.body), "0x10 status")
            }
        }
    }
}

/// Outbound frame writer for an established link (a GATT characteristic live,
/// an in-memory recorder in tests).
#[async_trait]
pub trait FrameSink: Send + Sync {
    async fn write_frame(&self, frame: &[u8]) -> Result<(), BridgeError>;
    /// Runs `pre_write_check` inside the link's write lock right before chunk 0.
    async fn write_frame_checked(
        &self,
        frame: &[u8],
        pre_write_check: PreWriteCheck,
    ) -> Result<(), BridgeError> {
        pre_write_check()?;
        self.write_frame(frame).await
    }
    /// Persistently poisons this sink so in-flight and future writes abort promptly.
    fn poison(&self) {}
    fn is_poisoned(&self) -> bool {
        false
    }
    /// Poisons and waits for any in-flight chunked write to exit the write lock.
    async fn quiesce_writes(&self) {}
    /// Drops the underlying BLE link.
    async fn release(&self);
}

pub type ByteStream = Pin<Box<dyn Stream<Item = Vec<u8>> + Send>>;
pub type ReasonStream = Pin<Box<dyn Stream<Item = String> + Send>>;

fn cap_sid(msg: &RemoteMessage) -> Option<&str> {
    msg.json.as_ref().and_then(|j| j.get("sid")).and_then(|v| v.as_str()).filter(|s| !s.is_empty())
}

fn is_cap_terminal_close(msg: &RemoteMessage) -> bool {
    msg.protocol_id == PROTO_CAPTIONS && msg.message_type == Some(CAPTIONS_TYPE_EXIT)
        && matches!(msg.json.as_ref().and_then(|j| j.get("reason_code")).and_then(|v| v.as_i64()), None | Some(1..=7 | 10 | 11 | 14))
}

fn open_caption_sids(log: &[RemoteMessage]) -> Vec<Option<String>> {
    let mut open: Vec<Option<String>> = Vec::new();
    for m in log.iter().filter(|m| m.protocol_id == PROTO_CAPTIONS) {
        if is_cap_terminal_close(m) {
            if let Some(s) = cap_sid(m) { open.retain(|o| o.as_deref() != Some(s)); }
        } else if !open.iter().any(|o| o.as_deref() == cap_sid(m)) {
            open.push(cap_sid(m).map(str::to_string));
        }
    }
    open
}

fn record_captions_replay(log: &mut Vec<RemoteMessage>, msg: &RemoteMessage) {
    let sid = cap_sid(msg);
    let code = msg.json.as_ref().and_then(|j| j.get("code")).and_then(|v| v.as_i64());
    let is_positive = match msg.message_type {
        Some(CAPTIONS_TYPE_START_RESULT) => code == Some(1),
        Some(CAPTIONS_TYPE_LAYOUT_RESULT) => code == Some(1)
            && msg.json.as_ref().and_then(|j| j.get("effective_config")).and_then(|c| c.get("is_display")).and_then(|v| v.as_bool()) == Some(true),
        Some(CAPTIONS_TYPE_AUDIO) => true,
        Some(CAPTIONS_TYPE_EXIT) => {
            let r = msg.json.as_ref().and_then(|j| j.get("reason_code")).and_then(|v| v.as_i64());
            if matches!(r, Some(8 | 9 | 17)) { true }
            else if matches!(r, None | Some(1..=7 | 10 | 11 | 14)) {
                let Some(close_sid) = sid else { return; };
                let open = open_caption_sids(log);
                if !open.iter().any(|o| o.as_deref() == Some(close_sid)) { return; }
                let still_open = |s: &str| s == close_sid || open.iter().any(|o| o.as_deref() == Some(s));
                log.retain(|m| m.protocol_id != PROTO_CAPTIONS || cap_sid(m).is_none_or(still_open));
                let mut e = msg.clone(); e.audio_data = None; log.push(e); return;
            } else { return; }
        }
        _ => return,
    };
    if !is_positive { return; }
    let open = open_caption_sids(log);
    if open.iter().any(Option::is_none) || open.len() >= 2 || open.iter().any(|o| o.as_deref() == sid) { return; }
    let mut e = msg.clone(); e.audio_data = None;
    if msg.message_type == Some(CAPTIONS_TYPE_AUDIO) { e.raw_payload.clear(); }
    log.push(e);
}

/// Records non-ACK peer/control frames into a link's replay log so late or
/// post-lag `subscribe_inbound_synced()` callers observe post-install state.
pub(crate) fn record_replay_control(log: &mut Vec<RemoteMessage>, msg: &RemoteMessage) {
    if msg.is_ack { return; }
    if msg.protocol_id == PROTO_CAPTIONS {
        record_captions_replay(log, msg);
        return;
    }
    let (proto, limit) = match (msg.protocol_id, msg.message_type) {
        (PROTO_PROMPT, Some(3 | 11)) => (PROTO_PROMPT, 16usize),
        (PROTO_NATIVE_ASSISTANT, Some(1 | 8 | 11)) => (PROTO_NATIVE_ASSISTANT, 8usize),
        _ => return,
    };
    let mut entry = msg.clone();
    entry.audio_data = None;
    log.push(entry);
    let mut excess = log.iter().filter(|m| m.protocol_id == proto).count().saturating_sub(limit);
    if excess > 0 {
        log.retain(|m| if excess > 0 && m.protocol_id == proto { excess -= 1; false } else { true });
    }
}

/// Drives `processor` over the notify stream without blocking on BLE writes:
/// enqueues ACK/`0x06` replies onto `writer_tx` via `try_send(64)` and emits
/// generation-tagged business frames.
pub async fn run_notify_loop(
    generation: u64,
    notify: ByteStream,
    link_down: ReasonStream,
    processor: BleProtocolProcessor,
    writer_tx: mpsc::Sender<Vec<u8>>,
    tx: broadcast::Sender<InboundEvent>,
) -> String {
    run_notify_loop_with(notify, link_down, processor, writer_tx, |message| {
        let _ = tx.send(InboundEvent::RemoteMessage { generation, message });
    })
    .await
}

pub(crate) async fn run_notify_loop_with<F: FnMut(RemoteMessage)>(
    mut notify: ByteStream,
    mut link_down: ReasonStream,
    mut processor: BleProtocolProcessor,
    writer_tx: mpsc::Sender<Vec<u8>>,
    mut publish: F,
) -> String {
    loop {
        let chunk = tokio::select! {
            chunk = notify.next() => chunk,
            reason = link_down.next() => return reason.unwrap_or_else(|| "BLE device events closed".into()),
        };
        let Some(chunk) = chunk else {
            return "BLE notify stream closed".into();
        };
        let out = processor.feed(&chunk);
        for frame in out.writes {
            match writer_tx.try_send(frame) {
                Ok(()) => {}
                Err(TrySendError::Full(_)) => {
                    return "BLE auto-reply queue overflowed".into();
                }
                Err(TrySendError::Closed(_)) => {
                    return "BLE outbound writer closed".into();
                }
            }
        }
        for message in out.inbound {
            publish(message);
        }
    }
}

/// Sibling FIFO outbound writer for transport auto-replies (`55AA` / `0x06`).
/// Discards queued frames once poisoned and invokes non-blocking `on_write_failed`
/// before exiting (never joining itself).
pub async fn run_outbound_writer<F>(
    mut writer_rx: mpsc::Receiver<Vec<u8>>,
    sink: std::sync::Arc<dyn FrameSink>,
    on_write_failed: F,
) where
    F: FnOnce(String) + Send + 'static,
{
    while let Some(frame) = writer_rx.recv().await {
        if sink.is_poisoned() {
            while writer_rx.try_recv().is_ok() {}
            on_write_failed("BLE link poisoned".into());
            return;
        }
        if let Err(err) = sink.write_frame(&frame).await {
            sink.poison();
            while writer_rx.try_recv().is_ok() {}
            on_write_failed(format!("BLE auto-reply write failed: {}", err.message));
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::codec::{build_data_frame, build_frame, ACK_MAGIC, DATA_MAGIC};
    use crate::protocol::tlv::{build_pairing_frame, CMD_APP_VISIBILITY};

    const LOCAL_ID: [u8; 6] = [0x11, 0x22, 0x33, 0x44, 0x55, 0x66];
    const CLASSIC_MAC: [u8; 6] = [0x02, 0x11, 0x22, 0x33, 0x44, 0x55];
    const RAND4: [u8; 4] = [0xde, 0xad, 0xbe, 0xef];
    const CMD17_HEX: &str = "aa55003a000000101100331000010111000611223344556612000874657374686f7374130001021600054c696e757817000874657374686f73741b000102ce47";
    const CMD24_HEX: &str = "aa5500310001001018002a100004deadbeef1100206adaddd37c2370635361e6abc4e810387a972da96759378e6808383188c6a25d8dbc";
    const CMD25_HEX: &str = "aa5500310002001019002a100004deadbeef1100206adaddd37c2370635361e6abc4e810387a972da96759378e6808383188c6a25d769d";
    const CMD31_FG_HEX: &str = "aa550008780000101f00010276b6";
    const CAP_0X06_REPLY_HEX: &str = "aa55002b400000067b226361706162696c6974696573223a5b5d2c22726574223a224f4b222c2274797065223a327dc892";

    fn processor() -> BleProtocolProcessor {
        BleProtocolProcessor::new(BleAuthContext {
            local_device_id: LOCAL_ID,
            classic_mac: CLASSIC_MAC,
            hostname: "testhost".into(),
            platform_tag: 2,
            vendor: "Linux".into(),
            pair_value: 2,
        })
    }

    fn glasses_device_info() -> Vec<u8> {
        build_device_info_frame(0, &[0xaa; 6], "RayNeo iO", 3, "RayNeo", 2).unwrap()
    }

    /// Feeds one byte at a time to exercise the stream parser across chunks.
    fn feed_bytes(p: &mut BleProtocolProcessor, frame: &[u8]) -> ProcessorOutput {
        let mut all = ProcessorOutput::default();
        for byte in frame {
            let out = p.feed(std::slice::from_ref(byte));
            all.writes.extend(out.writes);
            all.inbound.extend(out.inbound);
            all.auth = all.auth.or(out.auth);
        }
        all
    }

    #[test]
    fn ble_auth_state_machine_cmd17_to_cmd24_to_cmd25_golden() {
        let mut p = processor();
        assert_eq!(p.phase(), &AuthPhase::Idle);
        assert_eq!(hex::encode(p.start_auth(RAND4).unwrap()), CMD17_HEX);
        assert_eq!(p.phase(), &AuthPhase::AwaitingDeviceInfo);

        let out = feed_bytes(&mut p, &glasses_device_info());
        assert_eq!(out.writes.len(), 1);
        assert_eq!(hex::encode(&out.writes[0]), CMD24_HEX);
        assert!(out.inbound.is_empty() && out.auth.is_none());
        assert_eq!(p.phase(), &AuthPhase::AwaitingAuthResponse);

        let out = feed_bytes(&mut p, &hex::decode(CMD25_HEX).unwrap());
        assert_eq!(out.auth, Some(Ok(())));
        assert!(out.writes.is_empty() && out.inbound.is_empty());
        assert_eq!(p.phase(), &AuthPhase::Authenticated);
        assert_eq!(p.last_pairing_command(), Some(CMD_AUTH_RESPONSE));
        assert_eq!(hex::encode(p.foreground_frame().unwrap()), CMD31_FG_HEX);
    }

    #[test]
    fn ble_auth_rejects_tlv25_ecdh_and_bad_digest() {
        let mut p = processor();
        p.start_auth(RAND4).unwrap();
        let ecdh = build_pairing_frame(
            0,
            CMD_DEVICE_INFO,
            &[(16, &[1]), (TLV_ECDH_PUBLIC_KEY, &[4; 65])],
        )
        .unwrap();
        let out = p.feed(&ecdh);
        let err = out.auth.unwrap().unwrap_err();
        assert_eq!(err.status, 401);
        assert!(err.message.contains("TLV 25"));
        assert!(out.writes.is_empty(), "no cmd=24 after ECDH demand");
        assert!(matches!(p.phase(), AuthPhase::Failed(_)));

        let mut p = processor();
        p.start_auth(RAND4).unwrap();
        p.feed(&glasses_device_info());
        let mut bad = hex::decode(CMD25_HEX).unwrap();
        let digest_start = bad.len() - 2 - 32;
        bad[digest_start] ^= 0xff;
        let fixed = build_frame(PROTO_PAIRING, 2, &bad[8..bad.len() - 2], DATA_MAGIC, 0).unwrap();
        assert_eq!(p.feed(&fixed).auth.unwrap().unwrap_err().status, 401);

        // Malformed TLVs (4-byte digest) are rejected as 400.
        let mut p = processor();
        p.start_auth(RAND4).unwrap();
        p.feed(&glasses_device_info());
        let short =
            build_pairing_frame(2, CMD_AUTH_RESPONSE, &[(16, &RAND4), (17, &[0; 4])]).unwrap();
        assert_eq!(p.feed(&short).auth.unwrap().unwrap_err().status, 400);
    }

    #[test]
    fn ble_auth_ignores_out_of_order_pairing_and_forwards_app_events() {
        let mut p = processor();
        // cmd=25 before cmd=17 exchange is ignored (no verdict).
        assert!(p.feed(&hex::decode(CMD25_HEX).unwrap()).auth.is_none());
        p.start_auth(RAND4).unwrap();
        let status = build_data_frame(PROTO_PAIRING, 3, &[23, 0, 1, 2]).unwrap();
        let out = p.feed(&status);
        assert!(out.inbound.is_empty() && out.auth.is_none());
        assert_eq!(p.last_pairing_command(), Some(23));
        let app_event = build_data_frame(PROTO_PAIRING, 4, &[CMD_APP_EVENT, 0, 1, 9]).unwrap();
        assert_eq!(p.feed(&app_event).inbound.len(), 1);
        let visibility =
            build_data_frame(PROTO_PAIRING, 5, &[CMD_APP_VISIBILITY, 0, 1, 2]).unwrap();
        assert!(p.feed(&visibility).inbound.is_empty());
    }

    #[test]
    fn ble_inbound_auto_ack_on_flags_bit0_and_never_acks_ack() {
        let mut p = processor();
        let needs_ack = build_frame(0x15, 0x0042, &[0x08, 0x01], DATA_MAGIC, 1).unwrap();
        let out = feed_bytes(&mut p, &needs_ack);
        assert_eq!(out.writes, vec![build_ack_frame(0x15, 0x0042)]);
        assert_eq!(
            &out.writes[0][..8],
            &[0x55, 0xaa, 0x00, 0x04, 0x00, 0x42, 0x00, 0x15]
        );
        assert_eq!(out.inbound.len(), 1);
        assert!(out.inbound[0].received_at_ms > 0);
        assert_eq!(
            (out.inbound[0].protocol_id, out.inbound[0].sequence),
            (0x15, 0x42)
        );

        let no_ack = build_frame(0x17, 7, &[0x08, 0x01], DATA_MAGIC, 0).unwrap();
        let out = p.feed(&no_ack);
        assert!(out.writes.is_empty());
        assert_eq!(out.inbound.len(), 1);

        // A peer `55AA` ACK (even with flags bit 0) is never ACKed nor forwarded.
        let ack = build_frame(0x15, 9, &[], ACK_MAGIC, 1).unwrap();
        let out = p.feed(&ack);
        assert!(out.writes.is_empty() && out.inbound.is_empty());

        // Pairing frames are ACKed when asked but stay inside the transport.
        let pairing = build_frame(PROTO_PAIRING, 11, &[22, 0, 1, 1], DATA_MAGIC, 1).unwrap();
        let out = p.feed(&pairing);
        assert_eq!(out.writes, vec![build_ack_frame(PROTO_PAIRING, 11)]);
        assert!(out.inbound.is_empty());
    }

    #[test]
    fn ble_inbound_auto_replies_0x06_capabilities() {
        let query = build_frame(PROTO_CAPABILITIES, 9, br#"{"type":1}"#, DATA_MAGIC, 1).unwrap();
        let mut p = processor().with_next_sequence(0x4000);
        let out = p.feed(&query);
        assert_eq!(out.writes.len(), 2);
        assert_eq!(out.writes[0], build_ack_frame(PROTO_CAPABILITIES, 9));
        assert_eq!(hex::encode(&out.writes[1]), CAP_0X06_REPLY_HEX);
        assert_eq!(out.inbound[0].message_type, Some(1));

        // Transport counter starts at 0 and is shared with the 0x10 handshake.
        let mut p = processor();
        let query = build_data_frame(PROTO_CAPABILITIES, 1, br#"{"type":1}"#).unwrap();
        let out = p.feed(&query);
        assert_eq!(out.writes, vec![build_capabilities_reply_frame(0).unwrap()]);
        let cmd17 = p.start_auth(RAND4).unwrap();
        assert_eq!(&cmd17[4..6], &[0, 1]);

        // Only `type=1` queries are answered.
        let other = build_data_frame(PROTO_CAPABILITIES, 2, br#"{"type":2}"#).unwrap();
        assert!(p.feed(&other).writes.is_empty());
    }
}
