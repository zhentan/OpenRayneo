// Copyright 2026 OpenRayneo Contributors
// SPDX-License-Identifier: Apache-2.0

//! `0x0f` launcher status, settings, dashboard, focus, control, and assistant
//! session RPCs, single-flight serialization, receive-order barrier, and
//! unsettled late-reply grace handling.

use super::coordinator::SessionCoordinator;
use super::Inner;
use crate::protocol::launcher::{
    build_assistant_frame, build_brightness_change_frame, build_control_frame,
    build_dashboard_update_frame, build_focus_enabled_frame, build_focus_policy_frame,
    build_named_config_frame, build_request_general_settings_frame,
    build_request_general_status_frame, encode_control_data, encode_dashboard_data,
    extract_focus_policy, validate_assistant_command, validate_control_command,
    validate_named_config, CMD_BRIGHTNESS_CHANGE, CMD_DASHBOARD_UPDATE, CMD_FOCUS_MODE,
    CMD_SYNC_AI_SETTINGS, LAUNCHER_CHANGE_TYPES, LAUNCHER_TYPE_ASSISTANT_REPLY,
    LAUNCHER_TYPE_CONFIG_REPLY, LAUNCHER_TYPE_DASHBOARD_REPLY, LAUNCHER_TYPE_SETTINGS,
    LAUNCHER_TYPE_STATE_REPLY, LAUNCHER_TYPE_STATUS,
};
use crate::protocol::PROTO_LAUNCHER;
use crate::types::{next_receive_order, now_unix_ms, BridgeError, RemoteMessage};
use serde_json::{json, Map, Value};
use std::collections::VecDeque;
use std::time::{Duration, Instant};
use tokio::sync::{oneshot, MutexGuard as AsyncMutexGuard};

/// Rolling buffer cap for unconsumed inbound `0x0f` changes (`GET /v1/glasses/changes`).
pub const MAX_LAUNCHER_CHANGES: usize = 64;

pub(super) struct LauncherWaiter {
    pub(super) id: u64,
    pub(super) reply_type: u64,
    pub(super) match_cmd: Option<String>,
    pub(super) match_field: Option<&'static str>,
    pub(super) accept_ai_sync: bool,
    pub(super) min_received_order: u64,
    pub(super) tx: oneshot::Sender<Result<Value, BridgeError>>,
}

pub(super) struct UnsettledLauncherReply {
    pub(super) reply_type: u64,
    pub(super) match_cmd: Option<String>,
    pub(super) match_field: Option<&'static str>,
    pub(super) accept_ai_sync: bool,
    pub(super) min_received_order: u64,
    pub(super) expires_at: Instant,
}

#[derive(Default)]
pub(crate) struct LauncherStore {
    pub(super) next_waiter_id: u64,
    pub(super) link_epoch: u64,
    pub(super) latest_status: Option<Value>,
    pub(super) latest_settings: Option<Value>,
    pub(super) changes: VecDeque<Value>,
    pub(super) waiters: Vec<LauncherWaiter>,
    pub(super) unsettled: Vec<UnsettledLauncherReply>,
}

impl Inner {
    pub(super) fn cancel_launcher_waiters(&mut self, err: &BridgeError) {
        self.launcher.link_epoch = self.launcher.link_epoch.wrapping_add(1);
        for waiter in self.launcher.waiters.drain(..) {
            let _ = waiter.tx.send(Err(err.clone()));
        }
        self.launcher.unsettled.clear();
    }
}

#[derive(Clone, Debug)]
struct LauncherPredicate {
    reply_type: u64,
    match_cmd: Option<String>,
    match_field: Option<&'static str>,
    accept_ai_sync: bool,
}

impl LauncherPredicate {
    fn for_read(reply_type: u64, field: &'static str) -> Self {
        Self {
            reply_type,
            match_cmd: None,
            match_field: Some(field),
            accept_ai_sync: false,
        }
    }

    fn for_command(reply_type: u64, cmd: &str, accept_ai_sync: bool) -> Self {
        Self {
            reply_type,
            match_cmd: Some(cmd.to_string()),
            match_field: None,
            accept_ai_sync,
        }
    }
}

fn predicates_overlap(unsettled: &UnsettledLauncherReply, candidate: &LauncherPredicate) -> bool {
    if unsettled.reply_type != candidate.reply_type {
        return false;
    }
    if let (Some(a), Some(b)) = (unsettled.match_field, candidate.match_field) {
        if a != b {
            return false;
        }
    }
    match (unsettled.match_cmd.as_deref(), candidate.match_cmd.as_deref()) {
        (Some(a), Some(b)) => {
            a == b
                || (unsettled.accept_ai_sync && candidate.accept_ai_sync)
                || (unsettled.accept_ai_sync && b == CMD_SYNC_AI_SETTINGS)
                || (candidate.accept_ai_sync && a == CMD_SYNC_AI_SETTINGS)
        }
        _ => true,
    }
}

fn unsettled_matches(
    unsettled: &UnsettledLauncherReply,
    msg_type: u64,
    received_order: u64,
    json: &Value,
) -> bool {
    if unsettled.reply_type != msg_type {
        return false;
    }
    if received_order < unsettled.min_received_order {
        return false;
    }
    if let Some(field) = unsettled.match_field {
        if !json.get(field).is_some_and(|v| !v.is_null()) {
            return false;
        }
    }
    if let Some(expected_cmd) = unsettled.match_cmd.as_deref() {
        let actual_cmd = json.get("cmd").and_then(Value::as_str);
        if actual_cmd != Some(expected_cmd)
            && !(unsettled.accept_ai_sync && actual_cmd == Some(CMD_SYNC_AI_SETTINGS))
        {
            return false;
        }
    }
    true
}

fn waiter_matches(waiter: &LauncherWaiter, msg_type: u64, received_order: u64, json: &Value) -> bool {
    if waiter.tx.is_closed() || waiter.reply_type != msg_type {
        return false;
    }
    if received_order < waiter.min_received_order {
        return false;
    }
    if let Some(field) = waiter.match_field {
        if !json.get(field).is_some_and(|v| !v.is_null()) {
            return false;
        }
    }
    if let Some(expected_cmd) = waiter.match_cmd.as_deref() {
        let actual_cmd = json.get("cmd").and_then(Value::as_str);
        let cmd_ok = actual_cmd == Some(expected_cmd)
            || (waiter.accept_ai_sync && actual_cmd == Some(CMD_SYNC_AI_SETTINGS));
        if !cmd_ok {
            return false;
        }
    }
    true
}

fn remove_waiter(waiters: &mut Vec<LauncherWaiter>, waiter_id: u64) {
    if let Some(idx) = waiters.iter().position(|w| w.id == waiter_id) {
        waiters.remove(idx);
    }
}

struct LauncherWaiterGuard<'a> {
    coordinator: &'a SessionCoordinator,
    waiter_id: u64,
    link_epoch: u64,
    predicate: LauncherPredicate,
    min_received_order: u64,
    frame_sent: bool,
    resolved: bool,
}

impl Drop for LauncherWaiterGuard<'_> {
    fn drop(&mut self) {
        let mut inner = self.coordinator.lock();
        remove_waiter(&mut inner.launcher.waiters, self.waiter_id);
        if self.frame_sent
            && !self.resolved
            && !inner.shutting_down
            && inner.launcher.link_epoch == self.link_epoch
        {
            inner.launcher.unsettled.push(UnsettledLauncherReply {
                reply_type: self.predicate.reply_type,
                match_cmd: self.predicate.match_cmd.clone(),
                match_field: self.predicate.match_field,
                accept_ai_sync: self.predicate.accept_ai_sync,
                min_received_order: self.min_received_order,
                expires_at: Instant::now() + self.coordinator.launcher_stale_grace,
            });
        }
    }
}

/// Routes inbound `0x0f` frames under `&mut Inner`: refreshes caches, resolves
/// a matching live waiter (never also buffering consumed replies), or appends
/// unconsumed `[1, 3, 4, 6, 17]` pushes to `launcher.changes`. Never clears `unsettled`.
pub(super) fn apply_launcher_inbound_locked(inner: &mut Inner, msg: &RemoteMessage) {
    if msg.is_ack || msg.protocol_id != PROTO_LAUNCHER {
        return;
    }
    let Some(msg_type) = msg.message_type else {
        return;
    };
    let Some(json) = msg.json.as_ref() else {
        return;
    };
    if msg_type == LAUNCHER_TYPE_STATUS && json.get("generalStatus").is_some_and(|v| !v.is_null()) {
        inner.launcher.latest_status = Some(json.clone());
    }
    if msg_type == LAUNCHER_TYPE_SETTINGS
        && json.get("generalSettings").is_some_and(|v| !v.is_null())
    {
        inner.launcher.latest_settings = Some(json.clone());
    }
    let now = Instant::now();
    inner.launcher.unsettled.retain(|u| u.expires_at > now);
    let shadowed = inner
        .launcher
        .unsettled
        .iter()
        .any(|u| unsettled_matches(u, msg_type, msg.received_order, json));
    if !shadowed {
        if let Some(idx) = inner
            .launcher
            .waiters
            .iter()
            .position(|w| waiter_matches(w, msg_type, msg.received_order, json))
        {
            let waiter = inner.launcher.waiters.remove(idx);
            let _ = waiter.tx.send(Ok(json.clone()));
            return;
        }
    }
    if LAUNCHER_CHANGE_TYPES.contains(&msg_type) {
        let received_ms = if msg.received_at_ms == 0 {
            now_unix_ms()
        } else {
            msg.received_at_ms
        };
        inner.launcher.changes.push_back(json!({
            "type": msg_type,
            "receivedAt": received_ms as f64 / 1000.0,
            "body": json,
        }));
        while inner.launcher.changes.len() > MAX_LAUNCHER_CHANGES {
            inner.launcher.changes.pop_front();
        }
    }
}

impl SessionCoordinator {

    fn ensure_not_unsettled(&self, predicate: &LauncherPredicate) -> Result<(), BridgeError> {
        let mut inner = self.lock();
        if inner.shutting_down {
            return Err(BridgeError::service_unavailable("daemon is shutting down"));
        }
        let now = Instant::now();
        inner.launcher.unsettled.retain(|u| u.expires_at > now);
        if inner
            .launcher
            .unsettled
            .iter()
            .any(|u| predicates_overlap(u, predicate))
        {
            return Err(BridgeError::conflict(
                "previous launcher request may still have an unsettled reply",
            ));
        }
        Ok(())
    }

    async fn launcher_roundtrip_locked<F>(
        &self,
        _op: &AsyncMutexGuard<'_, ()>,
        predicate: LauncherPredicate,
        timeout: Duration,
        build_frame: F,
    ) -> Result<Option<Value>, BridgeError>
    where
        F: FnOnce(u16) -> Result<Vec<u8>, BridgeError>,
    {
        self.require_connected()?;
        let conn_gen = self.transport.diagnostics().connection_generation;
        let (frame, waiter_id, link_epoch, min_received_order, rx) = {
            let mut inner = self.lock();
            if inner.shutting_down {
                return Err(BridgeError::service_unavailable("daemon is shutting down"));
            }
            let now = Instant::now();
            inner.launcher.unsettled.retain(|u| u.expires_at > now);
            if inner
                .launcher
                .unsettled
                .iter()
                .any(|u| predicates_overlap(u, &predicate))
            {
                return Err(BridgeError::conflict(
                    "previous launcher request may still have an unsettled reply",
                ));
            }
            let frame = build_frame(self.next_sequence())?;
            inner.launcher.next_waiter_id = inner.launcher.next_waiter_id.wrapping_add(1);
            let waiter_id = inner.launcher.next_waiter_id;
            let link_epoch = inner.launcher.link_epoch;
            let min_received_order = next_receive_order();
            let (tx, rx) = oneshot::channel();
            inner.launcher.waiters.push(LauncherWaiter {
                id: waiter_id,
                reply_type: predicate.reply_type,
                match_cmd: predicate.match_cmd.clone(),
                match_field: predicate.match_field,
                accept_ai_sync: predicate.accept_ai_sync,
                min_received_order,
                tx,
            });
            (frame, waiter_id, link_epoch, min_received_order, rx)
        };

        let mut guard = LauncherWaiterGuard {
            coordinator: self,
            waiter_id,
            link_epoch,
            predicate,
            min_received_order,
            frame_sent: false,
            resolved: false,
        };
        let deadline = tokio::time::Instant::now() + timeout;
        guard.frame_sent = true;
        match tokio::time::timeout_at(deadline, self.transport.send_frame(frame)).await {
            Ok(Ok(())) => {}
            Ok(Err(err)) => return Err(err),
            Err(_elapsed) => {
                self.transport.interrupt_data_channel_if_generation(conn_gen).await;
                return Err(BridgeError::gateway_timeout(
                    "timed out writing launcher request to glasses",
                ));
            }
        }

        match tokio::time::timeout_at(deadline, rx).await {
            Ok(Ok(Ok(reply))) => {
                guard.resolved = true;
                Ok(Some(reply))
            }
            Ok(Ok(Err(err))) => {
                guard.resolved = true;
                Err(err)
            }
            Ok(Err(_closed)) => {
                guard.resolved = true;
                Err(BridgeError::service_unavailable("launcher request cancelled"))
            }
            Err(_elapsed) => Ok(None),
        }
    }

    async fn read_launcher_locked<F>(
        &self,
        op: &AsyncMutexGuard<'_, ()>,
        reply_type: u64,
        field: &'static str,
        build_frame: F,
    ) -> Result<Value, BridgeError>
    where
        F: FnOnce(u16) -> Result<Vec<u8>, BridgeError>,
    {
        let predicate = LauncherPredicate::for_read(reply_type, field);
        match self
            .launcher_roundtrip_locked(op, predicate, self.launcher_read_timeout, build_frame)
            .await?
        {
            Some(reply) => Ok(reply),
            None => Err(BridgeError::gateway_timeout(format!(
                "Glasses did not return {field}"
            ))),
        }
    }

    async fn command_launcher_locked<F>(
        &self,
        op: &AsyncMutexGuard<'_, ()>,
        cmd: &str,
        reply_type: u64,
        accept_ai_sync: bool,
        build_frame: F,
    ) -> Result<Value, BridgeError>
    where
        F: FnOnce(u16) -> Result<Vec<u8>, BridgeError>,
    {
        let predicate = LauncherPredicate::for_command(reply_type, cmd, accept_ai_sync);
        let reply = self
            .launcher_roundtrip_locked(op, predicate, self.launcher_cmd_timeout, build_frame)
            .await?;
        let state_synchronized = accept_ai_sync
            && reply
                .as_ref()
                .and_then(|r| r.get("cmd"))
                .and_then(Value::as_str)
                == Some(CMD_SYNC_AI_SETTINGS);
        let mut out = Map::new();
        out.insert("sent".to_string(), json!(cmd));
        out.insert(
            "acknowledged".to_string(),
            json!(reply.is_some() && !state_synchronized),
        );
        if state_synchronized {
            out.insert("stateSynchronized".to_string(), json!(true));
        }
        if let Some(reply) = reply {
            out.insert("reply".to_string(), reply);
        }
        Ok(Value::Object(out))
    }

    pub async fn glasses_status(&self) -> Result<Value, BridgeError> {
        let op = self.launcher_op_lock.lock().await;
        self.read_launcher_locked(
            &op,
            LAUNCHER_TYPE_STATUS,
            "generalStatus",
            build_request_general_status_frame,
        )
        .await
    }

    pub async fn glasses_settings(&self) -> Result<Value, BridgeError> {
        let op = self.launcher_op_lock.lock().await;
        self.read_launcher_locked(
            &op,
            LAUNCHER_TYPE_SETTINGS,
            "generalSettings",
            build_request_general_settings_frame,
        )
        .await
    }

    pub fn glasses_changes(&self) -> Value {
        let changes: Vec<Value> = self.lock().launcher.changes.drain(..).collect();
        json!({ "changes": changes })
    }

    pub async fn glasses_set_brightness(&self, value: i64) -> Result<Value, BridgeError> {
        let op = self.launcher_op_lock.lock().await;
        self.command_launcher_locked(
            &op,
            CMD_BRIGHTNESS_CHANGE,
            LAUNCHER_TYPE_STATE_REPLY,
            false,
            |seq| build_brightness_change_frame(seq, value),
        )
        .await
    }

    pub async fn glasses_patch_named_config(
        &self,
        cmd: &str,
        body: &Map<String, Value>,
    ) -> Result<Value, BridgeError> {
        validate_named_config(cmd)?;
        let op = self.launcher_op_lock.lock().await;
        self.command_launcher_locked(&op, cmd, LAUNCHER_TYPE_CONFIG_REPLY, false, |seq| {
            build_named_config_frame(seq, cmd, body)
        })
        .await
    }

    pub async fn glasses_patch_dashboard(
        &self,
        body: &Map<String, Value>,
    ) -> Result<Value, BridgeError> {
        encode_dashboard_data(body)?;
        let op = self.launcher_op_lock.lock().await;
        self.command_launcher_locked(
            &op,
            CMD_DASHBOARD_UPDATE,
            LAUNCHER_TYPE_DASHBOARD_REPLY,
            false,
            |seq| build_dashboard_update_frame(seq, body, now_unix_ms() / 1000),
        )
        .await
    }

    pub async fn glasses_patch_control(
        &self,
        command: &str,
        value: i64,
        mode: i64,
        data: Option<&Value>,
    ) -> Result<Value, BridgeError> {
        validate_control_command(command)?;
        encode_control_data(data)?;
        let op = self.launcher_op_lock.lock().await;
        self.command_launcher_locked(&op, command, LAUNCHER_TYPE_CONFIG_REPLY, false, |seq| {
            build_control_frame(seq, command, value, mode, data)
        })
        .await
    }

    pub async fn glasses_patch_assistant(
        &self,
        command: &str,
        mode: i64,
        data: Option<&str>,
    ) -> Result<Value, BridgeError> {
        validate_assistant_command(command, mode)?;
        let op = self.launcher_op_lock.lock().await;
        self.command_launcher_locked(
            &op,
            command,
            LAUNCHER_TYPE_ASSISTANT_REPLY,
            true,
            |seq| build_assistant_frame(seq, command, mode, data),
        )
        .await
    }

    pub async fn glasses_patch_focus(
        &self,
        body: &Map<String, Value>,
    ) -> Result<Value, BridgeError> {
        let op = self.launcher_op_lock.lock().await;
        self.command_launcher_locked(
            &op,
            CMD_FOCUS_MODE,
            LAUNCHER_TYPE_STATE_REPLY,
            false,
            |seq| build_focus_policy_frame(seq, body),
        )
        .await
    }

    pub async fn glasses_patch_focus_enabled(&self, enabled: bool) -> Result<Value, BridgeError> {
        let op = self.launcher_op_lock.lock().await;
        self.require_connected()?;
        self.ensure_not_unsettled(&LauncherPredicate::for_command(
            LAUNCHER_TYPE_STATE_REPLY,
            CMD_FOCUS_MODE,
            false,
        ))?;
        let status = self
            .read_launcher_locked(
                &op,
                LAUNCHER_TYPE_STATUS,
                "generalStatus",
                build_request_general_status_frame,
            )
            .await?;
        let (policy, enable_glass_close) = extract_focus_policy(&status)?;
        self.command_launcher_locked(
            &op,
            CMD_FOCUS_MODE,
            LAUNCHER_TYPE_STATE_REPLY,
            false,
            |seq| build_focus_enabled_frame(seq, enabled, enable_glass_close, &policy),
        )
        .await
    }
}

#[cfg(test)]
#[path = "glasses_tests.rs"]
mod tests;
