// src/coordinator.rs

use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::RwLock;
use tracing::{error, info, warn};

use crate::error::CoordError;
use crate::types::{CoordResponse, Message, MessageKind, PeerInfo};

pub const DEFAULT_PORT: u16 = 8080;
const BASE_PEER_PORT: u16 = 8090;
const BROADCAST_RETRIES: u32 = 8;
const BROADCAST_RETRY_BASE_MS: u64 = 100;

// ---------------------------------------------------------------------------
// CoordinatorState
// ---------------------------------------------------------------------------

#[derive(Debug, Default)]
pub struct CoordinatorState {
    peers: Vec<PeerInfo>,
    next_id: u32,
    next_port_offset: u16,
}

impl CoordinatorState {
    fn next_peer_port(&mut self) -> u16 {
        self.next_port_offset += 10;
        BASE_PEER_PORT + self.next_port_offset
    }
    fn next_id(&mut self) -> u32 {
        self.next_id += 1;
        self.next_id
    }

    /// Register a new peer and return:
    ///   - The new peer's PeerInfo (to pass to the spawned process)
    ///   - Optionally the (port, new_target_host, new_target_port) of the
    ///     predecessor that needs an UpdateTarget notification.
    pub fn register_peer(&mut self) -> (PeerInfo, Option<(u16, String, u16)>) {
        let id = self.next_id();
        let port = self.next_peer_port();

        if self.peers.is_empty() {
            // Single-node ring: points to itself.
            let mut peer = PeerInfo::new(id, port);
            peer.set_target("localhost".into(), port);
            self.peers.push(peer.clone());
            info!("Registered first peer id={id} port={port}");
            return (peer, None);
        }

        // New ring: ... → prev_last → NEW → first → ...
        let first_port = self.peers[0].port;
        let new_peer = PeerInfo::with_target(id, port, "localhost".into(), first_port);

        // The previous last peer now points to the new peer.
        // We record its port so the coordinator can send it an UpdateTarget.
        let prev_last_port = self.peers.last().unwrap().port;
        self.peers.last_mut().unwrap().set_target("localhost".into(), port);

        self.peers.push(new_peer.clone());
        info!("Registered peer id={id} port={port}, ring size={}", self.peers.len());

        (new_peer, Some((prev_last_port, "localhost".into(), port)))
    }

    /// Unregister a peer and return the predecessor update if needed:
    ///   (predecessor_port, new_target_host, new_target_port)
    pub fn unregister_peer(&mut self, id: u32) -> Result<(PeerInfo, Option<(u16, String, u16)>), CoordError> {
        let idx = self.peers.iter().position(|p| p.id == id).ok_or(CoordError::PeerNotFound(id))?;
        let removed = self.peers.remove(idx);

        if self.peers.is_empty() {
            info!("Unregistered last peer id={id}. Ring empty.");
            return Ok((removed, None));
        }

        let (next_host, next_port): (String, u16) = if idx < self.peers.len() {
            ("localhost".into(), self.peers[idx].port)
        } else {
            ("localhost".into(), self.peers[0].port)
        };

        let pred_idx = if idx == 0 { self.peers.len() - 1 } else { idx - 1 };
        let pred_port = self.peers[pred_idx].port;
        self.peers[pred_idx].set_target(next_host.clone(), next_port);

        info!("Unregistered peer id={id}. Peer on port {pred_port} now targets port {next_port}.");
        Ok((removed, Some((pred_port, next_host, next_port))))
    }

    pub fn peer_ids(&self) -> Vec<u32> { self.peers.iter().map(|p| p.id).collect() }
    pub fn peers(&self) -> &[PeerInfo] { &self.peers }
}

// ---------------------------------------------------------------------------
// Coordinator
// ---------------------------------------------------------------------------

#[derive(Clone)]
pub struct Coordinator {
    pub state: Arc<RwLock<CoordinatorState>>,
}

impl Coordinator {
    pub fn new() -> Self {
        Self { state: Arc::new(RwLock::new(CoordinatorState::default())) }
    }

    pub fn start(&self) {
        let coord = self.clone();
        tokio::spawn(async move {
            if let Err(e) = coord.run_listener().await {
                error!("Coordinator listener error: {e}");
            }
        });
    }

    async fn run_listener(&self) -> Result<(), CoordError> {
        let listener = TcpListener::bind(("0.0.0.0", DEFAULT_PORT)).await?;
        info!("Coordinator listening on port {DEFAULT_PORT}");
        loop {
            let (socket, addr) = listener.accept().await?;
            let coord = self.clone();
            tokio::spawn(async move {
                if let Err(e) = coord.handle_peer(socket).await {
                    warn!("Error handling peer from {addr}: {e}");
                }
            });
        }
    }

    async fn handle_peer(&self, stream: TcpStream) -> Result<(), CoordError> {
        let (reader, mut writer) = stream.into_split();
        let mut lines = BufReader::new(reader).lines();
        let line = lines.next_line().await?.ok_or(CoordError::ConnectionClosed)?;
        let msg: Message = serde_json::from_str(&line)?;

        match msg.kind {
            MessageKind::Leave => {
                let (response, predecessor_update, ids) = {
                    let mut state = self.state.write().await;
                    match state.unregister_peer(msg.origin_peer_id) {
                        Ok((_, pred_update)) => {
                            let ids = state.peer_ids();
                            (CoordResponse::Unregistered, pred_update, ids)
                        }
                        Err(e) => (CoordResponse::Error(e.to_string()), None, vec![]),
                    }
                };

                // Notify predecessor of its new target before replying.
                if let Some((pred_port, new_host, new_port)) = predecessor_update {
                    self.send_to_peer_port(
                        pred_port,
                        Message::update_target(new_host, new_port),
                    ).await;
                }

                if matches!(response, CoordResponse::Unregistered) {
                    self.broadcast(Message::announcement(format!(
                        "Peer {} has left the ring.", msg.origin_peer_id
                    ))).await;
                    self.broadcast(Message::ring_update(ids)).await;
                }

                let mut resp = serde_json::to_string(&response)?;
                resp.push('\n');
                writer.write_all(resp.as_bytes()).await?;
            }
            other => warn!("Coordinator received unexpected message: {other:?}"),
        }
        Ok(())
    }

    /// Allocate a peer in state. Returns (PeerInfo, optional predecessor update).
    /// Caller must: spawn peer process, wait for it to be ready, call
    /// notify_predecessor + announce_peer_joined in that order.
    pub async fn register_peer(&self) -> (PeerInfo, Option<(u16, String, u16)>) {
        let mut state = self.state.write().await;
        state.register_peer()
    }

    /// Send UpdateTarget to the predecessor peer process so it rewires itself.
    pub async fn notify_predecessor(&self, pred_port: u16, new_host: String, new_port: u16) {
        self.send_to_peer_port(pred_port, Message::update_target(new_host, new_port)).await;
    }

    /// Broadcast join announcements after the new peer is confirmed ready.
    pub async fn announce_peer_joined(&self, peer_id: u32) {
        let ids = self.state.read().await.peer_ids();
        self.broadcast(Message::announcement(format!("Peer {peer_id} has joined the ring."))).await;
        self.broadcast(Message::ring_update(ids)).await;
    }

    pub async fn unregister_peer(&self, id: u32) -> Result<(), CoordError> {
        let (removed_port, pred_update, ids) = {
            let mut state = self.state.write().await;
            let (removed, pred_update) = state.unregister_peer(id)?;
            let ids = state.peer_ids();
            (removed.port, pred_update, ids)
        };
        // Tell the evicted peer it has been removed so its UI disables input.
        self.send_to_peer_port(removed_port, Message::evicted()).await;
        if let Some((pred_port, new_host, new_port)) = pred_update {
            self.send_to_peer_port(pred_port, Message::update_target(new_host, new_port)).await;
        }
        self.broadcast(Message::announcement(format!("Peer {id} has been removed from the ring."))).await;
        self.broadcast(Message::ring_update(ids)).await;
        Ok(())
    }

    /// Send a message directly to a specific peer port (not broadcast).
    async fn send_to_peer_port(&self, port: u16, msg: Message) {
        let addr = format!("localhost:{port}");
        let payload = match serde_json::to_string(&msg) {
            Ok(p) => p,
            Err(e) => { error!("Serialize error: {e}"); return; }
        };
        tokio::spawn(async move {
            let mut delay = BROADCAST_RETRY_BASE_MS;
            for attempt in 1..=BROADCAST_RETRIES {
                match TcpStream::connect(&addr).await {
                    Ok(mut stream) => {
                        let mut line = payload.clone();
                        line.push('\n');
                        if stream.write_all(line.as_bytes()).await.is_ok() { return; }
                    }
                    Err(_) if attempt < BROADCAST_RETRIES => {
                        tokio::time::sleep(Duration::from_millis(delay)).await;
                        delay *= 2;
                    }
                    Err(e) => warn!("send_to_peer_port {addr} failed: {e}"),
                }
            }
        });
    }

    /// Broadcast to all peers with exponential backoff retry.
    pub async fn broadcast(&self, msg: Message) {
        let peers: Vec<PeerInfo> = self.state.read().await.peers().to_vec();
        let payload = match serde_json::to_string(&msg) {
            Ok(p) => p,
            Err(e) => { error!("Serialize error: {e}"); return; }
        };
        for peer in peers {
            let addr = format!("localhost:{}", peer.port);
            let payload = payload.clone();
            tokio::spawn(async move {
                let mut delay = BROADCAST_RETRY_BASE_MS;
                for attempt in 1..=BROADCAST_RETRIES {
                    match TcpStream::connect(&addr).await {
                        Ok(mut stream) => {
                            let mut line = payload.clone();
                            line.push('\n');
                            if stream.write_all(line.as_bytes()).await.is_ok() { return; }
                        }
                        Err(_) if attempt < BROADCAST_RETRIES => {
                            tokio::time::sleep(Duration::from_millis(delay)).await;
                            delay *= 2;
                        }
                        Err(e) => warn!("Broadcast to {addr} failed: {e}"),
                    }
                }
            });
        }
    }
}
