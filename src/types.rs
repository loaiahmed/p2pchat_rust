#![allow(dead_code)]
// src/types.rs

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Message {
    pub origin_peer_id: u32,
    pub kind: MessageKind,
    /// Set to true after the originator has displayed locally and relayed once.
    /// When a peer sees travelling=true AND origin_peer_id==my_id, the message
    /// has completed a full ring loop and should be dropped.
    #[serde(default)]
    pub travelling: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", content = "payload")]
pub enum MessageKind {
    /// Plain broadcast visible to everyone.
    Public { text: String },
    /// Whisper — only recipient_id should display it, all others relay.
    Whisper { recipient_id: u32, text: String },
    /// Peer → coordinator: graceful exit.
    Leave,
    /// Coordinator → peer: your new next-hop in the ring.
    /// The receiving peer must update its target_host/target_port immediately.
    UpdateTarget { new_host: String, new_port: u16 },
    /// Coordinator → all peers: refreshed list of peer ids (for whisper UI).
    RingUpdate { peer_ids: Vec<u32> },
    /// Coordinator → all peers: human-readable event text.
    Announcement { text: String },
    /// Coordinator → specific peer: you have been force-removed from the ring.
    Evicted,
}

impl Message {
    pub fn public(origin: u32, text: impl Into<String>) -> Self {
        Self { origin_peer_id: origin, kind: MessageKind::Public { text: text.into() }, travelling: false }
    }
    pub fn whisper(origin: u32, recipient_id: u32, text: impl Into<String>) -> Self {
        Self { origin_peer_id: origin, kind: MessageKind::Whisper { recipient_id, text: text.into() }, travelling: false }
    }
    pub fn leave(origin: u32) -> Self {
        Self { origin_peer_id: origin, kind: MessageKind::Leave, travelling: false }
    }
    pub fn update_target(new_host: impl Into<String>, new_port: u16) -> Self {
        Self { origin_peer_id: 0, kind: MessageKind::UpdateTarget { new_host: new_host.into(), new_port }, travelling: false }
    }
    pub fn ring_update(peer_ids: Vec<u32>) -> Self {
        Self { origin_peer_id: 0, kind: MessageKind::RingUpdate { peer_ids }, travelling: false }
    }
    pub fn evicted() -> Self {
        Self { origin_peer_id: 0, kind: MessageKind::Evicted, travelling: false }
    }
    pub fn announcement(text: impl Into<String>) -> Self {
        Self { origin_peer_id: 0, kind: MessageKind::Announcement { text: text.into() }, travelling: false }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PeerInfo {
    pub id: u32,
    pub port: u16,
    pub target_host: Option<String>,
    pub target_port: Option<u16>,
}

impl PeerInfo {
    pub fn new(id: u32, port: u16) -> Self {
        Self { id, port, target_host: None, target_port: None }
    }
    pub fn with_target(id: u32, port: u16, target_host: String, target_port: u16) -> Self {
        Self { id, port, target_host: Some(target_host), target_port: Some(target_port) }
    }
    pub fn set_target(&mut self, host: String, port: u16) {
        self.target_host = Some(host);
        self.target_port = Some(port);
    }
    pub fn clear_target(&mut self) {
        self.target_host = None;
        self.target_port = None;
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub enum CoordResponse {
    Unregistered,
    Error(String),
}
