#![allow(dead_code)]
// src/error.rs

use thiserror::Error;

#[derive(Debug, Error)]
pub enum CoordError {
    #[error("Peer with id {0} not found in the ring")]
    PeerNotFound(u32),

    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),

    #[error("Serialization error: {0}")]
    Serde(#[from] serde_json::Error),

    #[error("Peer closed connection before sending a message")]
    ConnectionClosed,
}

#[derive(Debug, Error)]
pub enum PeerError {
    #[error("No target assigned — peer is not wired into the ring yet")]
    NoTarget,

    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),

    #[error("Serialization error: {0}")]
    Serde(#[from] serde_json::Error),

    #[error("Coordinator closed connection unexpectedly")]
    ConnectionClosed,

    #[error("Coordinator rejected leave request: {0}")]
    LeaveRejected(String),
}
