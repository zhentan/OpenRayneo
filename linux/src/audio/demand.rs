// Copyright 2026 OpenRayneo Contributors
// SPDX-License-Identifier: Apache-2.0

//! PipeWire consumer-presence tracking for `openrayneo.channel1` only.
//!
//! Tracks distinct eligible peer `Node`s linked to non-monitor output `Port`s of
//! the primary `openrayneo.channel1` node via `PROPS`-mask-guarded `Node`/`Port`
//! proxies and `LinkState::Active` `Link` proxies, with `removed` listeners for
//! leak-free teardown.

use crate::types::ConsumerSnapshot;
use pipewire as pw;
use pw::link::{Link, LinkListener, LinkState};
use pw::node::{Node, NodeChangeMask, NodeListener};
use pw::port::{Port, PortChangeMask, PortListener};
use pw::proxy::{ProxyListener, ProxyT};
use pw::registry::{GlobalObject, RegistryRc};
use pw::spa::utils::dict::DictRef;
use pw::types::ObjectType;
use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use tokio::sync::watch;

use super::{CHANNEL1_UID, CHANNEL2_UID};

const INTERNAL_NATIVE_KEY: &str = "openrayneo.internal";
const VOICE_AGENT_APP_ID: &str = "com.openrayneo.voice-agent";

/// Exact case-sensitive `spa_atob` matching PipeWire's SPA boolean convention.
pub fn spa_atob(value: &str) -> bool {
    matches!(value, "true" | "1")
}

/// True when a peer PipeWire node must be excluded from virtual-mic demand counting.
pub fn is_excluded_peer_props<'a>(mut get: impl FnMut(&str) -> Option<&'a str>) -> bool {
    if matches!(get("node.name"), Some(CHANNEL1_UID | CHANNEL2_UID)) {
        return true;
    }
    if get(INTERNAL_NATIVE_KEY) == Some("native") {
        return true;
    }
    if get("application.id") == Some(VOICE_AGENT_APP_ID) {
        return true;
    }
    if get("stream.monitor").is_some_and(spa_atob) {
        return true;
    }
    if get("media.role") == Some("Peak") {
        return true;
    }
    false
}

/// True when a primary node port is a PipeWire monitor port (`port.monitor`).
pub fn is_monitor_port_props<'a>(mut get: impl FnMut(&str) -> Option<&'a str>) -> bool {
    get("port.monitor").is_some_and(spa_atob)
}

/// Atomic cross-thread publisher of primary consumer presence snapshots.
pub struct ConsumerPublisher {
    state: Mutex<ConsumerSnapshot>,
    tx: watch::Sender<ConsumerSnapshot>,
}

impl ConsumerPublisher {
    pub fn new() -> Arc<Self> {
        let initial = ConsumerSnapshot::default();
        let (tx, _) = watch::channel(initial);
        Arc::new(Self {
            state: Mutex::new(initial),
            tx,
        })
    }

    pub fn subscribe(&self) -> watch::Receiver<ConsumerSnapshot> {
        self.tx.subscribe()
    }

    pub fn snapshot(&self) -> ConsumerSnapshot {
        *self.state.lock().expect("consumer publisher lock")
    }

    /// Advances to a fresh PipeWire backend generation (`epoch`) with count 0.
    pub fn reset_epoch(&self, epoch: u64) {
        let mut st = self.state.lock().expect("consumer publisher lock");
        if epoch < st.epoch {
            return;
        }
        if st.count > 0 {
            st.zero_crossings += 1;
        }
        st.epoch = epoch;
        st.count = 0;
        self.tx.send_replace(*st);
    }

    /// Publishes an updated distinct eligible peer count for `epoch`.
    pub fn publish_count(&self, epoch: u64, count: usize) {
        let mut st = self.state.lock().expect("consumer publisher lock");
        if epoch < st.epoch {
            return;
        }
        let changed = st.epoch != epoch || st.count != count;
        if st.epoch != epoch {
            if st.count > 0 {
                st.zero_crossings += 1;
            }
            st.epoch = epoch;
        } else if st.count > 0 && count == 0 {
            st.zero_crossings += 1;
        }
        st.count = count;
        if changed {
            self.tx.send_replace(*st);
        }
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct NodeEntry {
    props_received: bool,
    excluded: bool,
}

#[derive(Debug, Clone, Copy, Default)]
struct PortEntry {
    node_id: u32,
    props_received: bool,
    is_monitor: bool,
}

#[derive(Debug, Clone, Copy, Default)]
struct LinkEntry {
    output_node: u32,
    output_port: u32,
    input_node: u32,
    active: bool,
}

/// Pure single-threaded PipeWire link/node/port demand tracker for `primary_node_id`.
#[derive(Debug, Default)]
pub struct LinkTracker {
    primary_node_id: Option<u32>,
    nodes: HashMap<u32, NodeEntry>,
    ports: HashMap<u32, PortEntry>,
    links: HashMap<u32, LinkEntry>,
}

impl LinkTracker {
    pub fn new(primary_node_id: Option<u32>) -> Self {
        Self {
            primary_node_id,
            ..Self::default()
        }
    }

    pub fn set_primary_node_id(&mut self, id: u32) -> usize {
        self.primary_node_id = Some(id);
        self.eligible_count()
    }

    pub fn primary_node_id(&self) -> Option<u32> {
        self.primary_node_id
    }

    /// Updates cached `Node` classification ONLY when `PROPS` bit is set in `change_mask`.
    pub fn on_node_info(
        &mut self,
        node_id: u32,
        props_changed: bool,
        excluded: bool,
    ) -> Option<usize> {
        if !props_changed {
            return None;
        }
        self.nodes.insert(
            node_id,
            NodeEntry {
                props_received: true,
                excluded,
            },
        );
        Some(self.eligible_count())
    }

    /// Updates cached primary `Port` classification ONLY when `PROPS` bit is set in `change_mask`.
    pub fn on_port_info(
        &mut self,
        port_id: u32,
        node_id: u32,
        props_changed: bool,
        is_monitor: bool,
    ) -> Option<usize> {
        if !props_changed || self.primary_node_id != Some(node_id) {
            return None;
        }
        self.ports.insert(
            port_id,
            PortEntry {
                node_id,
                props_received: true,
                is_monitor,
            },
        );
        Some(self.eligible_count())
    }

    /// Records a candidate `Link`'s endpoints and active state (`matches!(state, LinkState::Active)`).
    pub fn on_link_info(
        &mut self,
        link_id: u32,
        output_node: u32,
        output_port: u32,
        input_node: u32,
        active: bool,
    ) -> usize {
        self.links.insert(
            link_id,
            LinkEntry {
                output_node,
                output_port,
                input_node,
                active,
            },
        );
        self.eligible_count()
    }

    /// Removes any tracked node, port, or link with global ID `id`.
    pub fn remove_global(&mut self, id: u32) -> usize {
        self.nodes.remove(&id);
        self.ports.remove(&id);
        self.links.remove(&id);
        self.eligible_count()
    }

    /// Exact count of distinct eligible peer nodes actively consuming from `primary_node_id`.
    pub fn eligible_count(&self) -> usize {
        let Some(primary) = self.primary_node_id else {
            return 0;
        };
        let mut peers = HashSet::new();
        for link in self.links.values() {
            if !link.active || link.output_node != primary || link.input_node == primary {
                continue;
            }
            let port_ok = self.ports.get(&link.output_port).is_some_and(|p| {
                p.node_id == primary && p.props_received && !p.is_monitor
            });
            if !port_ok {
                continue;
            }
            let peer_ok = self
                .nodes
                .get(&link.input_node)
                .is_some_and(|n| n.props_received && !n.excluded);
            if peer_ok {
                peers.insert(link.input_node);
            }
        }
        peers.len()
    }
}

#[allow(dead_code)]
enum BoundProxy {
    Node {
        _info: NodeListener,
        _proxy: ProxyListener,
        _obj: Node,
    },
    Port {
        _info: PortListener,
        _proxy: ProxyListener,
        _obj: Port,
    },
    Link {
        _info: LinkListener,
        _proxy: ProxyListener,
        _obj: Link,
    },
}

struct WatcherState {
    tracker: LinkTracker,
    proxies: HashMap<u32, BoundProxy>,
    epoch: u64,
    publisher: Arc<ConsumerPublisher>,
}

impl WatcherState {
    fn publish(&self) {
        self.publisher
            .publish_count(self.epoch, self.tracker.eligible_count());
    }

    fn detach_global(&mut self, id: u32) -> Option<BoundProxy> {
        let removed = self.proxies.remove(&id);
        self.tracker.remove_global(id);
        self.publish();
        removed
    }
}

/// Live PipeWire registry/proxy owner bound to `primary_node_id`.
/// Drop order tears down listeners before proxies before registry.
pub(crate) struct RegistryWatcher {
    state: Rc<RefCell<WatcherState>>,
    _listener: pw::registry::Listener,
    _registry: RegistryRc,
}

impl Drop for RegistryWatcher {
    fn drop(&mut self) {
        let proxies = std::mem::take(&mut self.state.borrow_mut().proxies);
        drop(proxies);
    }
}

impl RegistryWatcher {
    pub fn attach(
        core: &pw::core::CoreRc,
        primary_node_id: u32,
        epoch: u64,
        publisher: Arc<ConsumerPublisher>,
    ) -> Result<Self, String> {
        let registry = core
            .get_registry_rc()
            .map_err(|e| format!("PipeWire get_registry: {e}"))?;
        let state = Rc::new(RefCell::new(WatcherState {
            tracker: LinkTracker::new(Some(primary_node_id)),
            proxies: HashMap::new(),
            epoch,
            publisher,
        }));
        let reg_for_cb = registry.clone();
        let st_add = state.clone();
        let st_rem = state.clone();
        let listener = registry
            .add_listener_local()
            .global(move |global| {
                bind_global(&reg_for_cb, &st_add, primary_node_id, global);
            })
            .global_remove(move |id| {
                let removed = st_rem.borrow_mut().detach_global(id);
                drop(removed);
            })
            .register();
        Ok(Self {
            state,
            _listener: listener,
            _registry: registry,
        })
    }
}

fn bind_global(
    registry: &RegistryRc,
    state: &Rc<RefCell<WatcherState>>,
    primary_node_id: u32,
    global: &GlobalObject<&DictRef>,
) {
    let id = global.id;
    match global.type_ {
        ObjectType::Node => {
            if let Some(cls) = global.props.and_then(|p| p.get("media.class")) {
                if cls.starts_with("Video/") || cls.starts_with("Midi/") {
                    return;
                }
            }
            let Ok(node) = registry.bind::<Node, _>(global) else {
                return;
            };
            let st_info = state.clone();
            let info_l = node
                .add_listener_local()
                .info(move |info| {
                    let props_changed = info.change_mask().contains(NodeChangeMask::PROPS);
                    let excluded = info
                        .props()
                        .is_some_and(|d| is_excluded_peer_props(|k| d.get(k)));
                    let mut st = st_info.borrow_mut();
                    if st.tracker.on_node_info(id, props_changed, excluded).is_some() {
                        st.publish();
                    }
                })
                .register();
            let st_rm = state.clone();
            let proxy_l = node
                .upcast_ref()
                .add_listener_local()
                .removed(move || {
                    let removed = st_rm.borrow_mut().detach_global(id);
                    drop(removed);
                })
                .register();
            let prev = state.borrow_mut().proxies.insert(
                id,
                BoundProxy::Node {
                    _info: info_l,
                    _proxy: proxy_l,
                    _obj: node,
                },
            );
            drop(prev);
        }
        ObjectType::Port => {
            let port_node_id = global
                .props
                .and_then(|p| p.get("node.id"))
                .and_then(|v| v.parse::<u32>().ok());
            if port_node_id != Some(primary_node_id) {
                return;
            }
            let Ok(port) = registry.bind::<Port, _>(global) else {
                return;
            };
            let st_info = state.clone();
            let info_l = port
                .add_listener_local()
                .info(move |info| {
                    let props_changed = info.change_mask().contains(PortChangeMask::PROPS);
                    let is_monitor = info
                        .props()
                        .is_some_and(|d| is_monitor_port_props(|k| d.get(k)));
                    let mut st = st_info.borrow_mut();
                    if st
                        .tracker
                        .on_port_info(id, primary_node_id, props_changed, is_monitor)
                        .is_some()
                    {
                        st.publish();
                    }
                })
                .register();
            let st_rm = state.clone();
            let proxy_l = port
                .upcast_ref()
                .add_listener_local()
                .removed(move || {
                    let removed = st_rm.borrow_mut().detach_global(id);
                    drop(removed);
                })
                .register();
            let prev = state.borrow_mut().proxies.insert(
                id,
                BoundProxy::Port {
                    _info: info_l,
                    _proxy: proxy_l,
                    _obj: port,
                },
            );
            drop(prev);
        }
        ObjectType::Link => {
            if let Some(out_id) = global
                .props
                .and_then(|p| p.get("link.output.node"))
                .and_then(|v| v.parse::<u32>().ok())
            {
                if out_id != primary_node_id {
                    return;
                }
            }
            let Ok(link) = registry.bind::<Link, _>(global) else {
                return;
            };
            let st_info = state.clone();
            let info_l = link
                .add_listener_local()
                .info(move |info| {
                    let active = matches!(info.state(), LinkState::Active);
                    let mut st = st_info.borrow_mut();
                    st.tracker.on_link_info(
                        id,
                        info.output_node_id(),
                        info.output_port_id(),
                        info.input_node_id(),
                        active,
                    );
                    st.publish();
                })
                .register();
            let st_rm = state.clone();
            let proxy_l = link
                .upcast_ref()
                .add_listener_local()
                .removed(move || {
                    let removed = st_rm.borrow_mut().detach_global(id);
                    drop(removed);
                })
                .register();
            let prev = state.borrow_mut().proxies.insert(
                id,
                BoundProxy::Link {
                    _info: info_l,
                    _proxy: proxy_l,
                    _obj: link,
                },
            );
            drop(prev);
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn props<'a>(pairs: &'a [(&'a str, &'a str)]) -> impl FnMut(&str) -> Option<&'a str> + 'a {
        move |k| pairs.iter().find(|(key, _)| *key == k).map(|(_, v)| *v)
    }

    #[test]
    fn spa_atob_is_strictly_case_sensitive_and_peer_exclusions_hold() {
        assert!(spa_atob("true"));
        assert!(spa_atob("1"));
        for falsy in ["TRUE", "True", "false", "0", "yes", ""] {
            assert!(!spa_atob(falsy), "{falsy}");
        }
        assert!(is_excluded_peer_props(props(&[("node.name", CHANNEL1_UID)])));
        assert!(is_excluded_peer_props(props(&[("node.name", CHANNEL2_UID)])));
        assert!(is_excluded_peer_props(props(&[("openrayneo.internal", "native")])));
        assert!(is_excluded_peer_props(props(&[("application.id", "com.openrayneo.voice-agent")])));
        assert!(is_excluded_peer_props(props(&[("stream.monitor", "true")])));
        assert!(is_excluded_peer_props(props(&[("stream.monitor", "1")])));
        assert!(!is_excluded_peer_props(props(&[("stream.monitor", "TRUE")])));
        assert!(is_excluded_peer_props(props(&[("media.role", "Peak")])));
        assert!(!is_excluded_peer_props(props(&[("application.id", "org.mozilla.firefox")])));
        assert!(is_monitor_port_props(props(&[("port.monitor", "true")])));
        assert!(!is_monitor_port_props(props(&[("port.monitor", "TRUE")])));
    }

    #[test]
    fn link_tracker_guards_props_mask_active_state_monitor_ports_and_distinct_peers() {
        let mut t = LinkTracker::new(Some(10));
        // Link active before port & node props arrive -> 0.
        assert_eq!(t.on_link_info(100, 10, 20, 30, true), 0);
        // Non-PROPS update is ignored (cannot clear or populate classification).
        assert_eq!(t.on_port_info(20, 10, false, false), None);
        assert_eq!(t.on_node_info(30, false, false), None);
        assert_eq!(t.eligible_count(), 0);
        // Port PROPS received (non-monitor), still waiting for node PROPS -> 0.
        assert_eq!(t.on_port_info(20, 10, true, false), Some(0));
        // Node PROPS received (eligible) -> 1!
        assert_eq!(t.on_node_info(30, true, false), Some(1));
        // Subsequent non-PROPS node update must NOT wipe classification.
        assert_eq!(t.on_node_info(30, false, true), None);
        assert_eq!(t.eligible_count(), 1);
        // Second active link to SAME peer node 30 still counts 1 distinct peer.
        assert_eq!(t.on_link_info(101, 10, 20, 30, true), 1);
        // Link on a monitor port of primary node is excluded.
        assert_eq!(t.on_port_info(21, 10, true, true), Some(1));
        assert_eq!(t.on_node_info(31, true, false), Some(1));
        assert_eq!(t.on_link_info(102, 10, 21, 31, true), 1);
        // Excluded peer (e.g. Peak meter) on normal port is excluded.
        assert_eq!(t.on_node_info(32, true, true), Some(1));
        assert_eq!(t.on_link_info(103, 10, 20, 32, true), 1);
        // Link on secondary node 11 (channel2) is ignored.
        assert_eq!(t.on_link_info(104, 11, 22, 31, true), 1);
        // Second distinct eligible peer on normal port -> 2.
        assert_eq!(t.on_link_info(105, 10, 20, 31, true), 2);
        // Link pauses (inactive) -> drops back to 1.
        assert_eq!(t.on_link_info(105, 10, 20, 31, false), 1);
        // Removing links to peer 30 -> 0.
        assert_eq!(t.remove_global(100), 1);
        assert_eq!(t.remove_global(101), 0);
    }

    #[test]
    fn consumer_publisher_tracks_zero_crossings_and_epoch_resets() {
        let pub_ = ConsumerPublisher::new();
        let mut rx = pub_.subscribe();
        assert_eq!(*rx.borrow_and_update(), ConsumerSnapshot { count: 0, zero_crossings: 0, epoch: 0 });
        pub_.reset_epoch(1);
        pub_.publish_count(1, 2);
        assert_eq!(pub_.snapshot(), ConsumerSnapshot { count: 2, zero_crossings: 0, epoch: 1 });
        pub_.publish_count(1, 1);
        assert_eq!(pub_.snapshot().zero_crossings, 0);
        pub_.publish_count(1, 0);
        assert_eq!(pub_.snapshot(), ConsumerSnapshot { count: 0, zero_crossings: 1, epoch: 1 });
        // Stale epoch ignored.
        pub_.publish_count(0, 5);
        assert_eq!(pub_.snapshot().count, 0);
        // Epoch bump while positive counts zero crossing and resets count.
        pub_.publish_count(1, 1);
        pub_.reset_epoch(2);
        assert_eq!(pub_.snapshot(), ConsumerSnapshot { count: 0, zero_crossings: 2, epoch: 2 });
    }
}
