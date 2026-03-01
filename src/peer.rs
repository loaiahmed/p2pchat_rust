// src/peer.rs

use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, RwLock};
use tracing::{error, info, warn};

use crate::coordinator::DEFAULT_PORT;
use crate::error::PeerError;
use crate::types::{CoordResponse, Message, MessageKind, PeerInfo};

// ---------------------------------------------------------------------------
// PeerEvent
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub enum PeerEvent {
    PublicMessage { from: u32, text: String },
    WhisperReceived { from: u32, text: String },
    Announcement(String),
    RingUpdated(Vec<u32>),
    LeftRing,
    Evicted,
    Error(String),
}

// ---------------------------------------------------------------------------
// PeerState
// ---------------------------------------------------------------------------

#[derive(Debug)]
pub struct PeerState {
    pub info: PeerInfo,
}

// ---------------------------------------------------------------------------
// Peer
// ---------------------------------------------------------------------------

#[derive(Clone)]
pub struct Peer {
    pub state: Arc<RwLock<PeerState>>,
    event_tx: mpsc::UnboundedSender<PeerEvent>,
}

impl Peer {
    pub fn new(info: PeerInfo, event_tx: mpsc::UnboundedSender<PeerEvent>) -> Self {
        Self {
            state: Arc::new(RwLock::new(PeerState { info })),
            event_tx,
        }
    }

    fn send_event(&self, ev: PeerEvent) {
        let _ = self.event_tx.send(ev);
    }

    pub fn start(&self) {
        let peer = self.clone();
        tokio::spawn(async move {
            if let Err(e) = peer.run_listener().await {
                error!("Peer listener error: {e}");
            }
        });
    }

    async fn run_listener(&self) -> Result<(), PeerError> {
        let port = self.state.read().await.info.port;
        let listener = TcpListener::bind(("0.0.0.0", port)).await?;
        info!(
            "Peer {} listening on port {port}",
            self.state.read().await.info.id
        );

        loop {
            let (socket, addr) = listener.accept().await?;
            let peer = self.clone();
            tokio::spawn(async move {
                if let Err(e) = peer.handle_incoming(socket).await {
                    warn!("Error handling connection from {addr}: {e}");
                }
            });
        }
    }

    async fn handle_incoming(&self, stream: TcpStream) -> Result<(), PeerError> {
        let (reader, _) = stream.into_split();
        let mut lines = BufReader::new(reader).lines();
        let line = lines
            .next_line()
            .await?
            .ok_or(PeerError::ConnectionClosed)?;
        let msg: Message = serde_json::from_str(&line)?;
        self.process_message(msg).await;
        Ok(())
    }

    // -----------------------------------------------------------------------
    // Core dispatch
    //
    // Ring termination works via the `travelling` flag on Message:
    //
    //   send_public / send_whisper
    //     └─ build msg with travelling=false
    //     └─ display locally (OwnMessage pushed in peer_ui)
    //     └─ set travelling=true, relay to target
    //
    //   Every intermediate peer:
    //     └─ display / process
    //     └─ relay as-is (travelling stays true)
    //
    //   Message arrives back at originator:
    //     └─ from == my_id AND travelling == true  →  drop, full loop done
    // -----------------------------------------------------------------------

    async fn process_message(&self, msg: Message) {
        let my_id = self.state.read().await.info.id;

        match &msg.kind {
            MessageKind::Announcement { text } => {
                self.send_event(PeerEvent::Announcement(text.clone()));
            }

            MessageKind::RingUpdate { peer_ids } => {
                self.send_event(PeerEvent::RingUpdated(peer_ids.clone()));
            }

            MessageKind::Public { text } => {
                // Full loop back to originator — stop.
                if msg.origin_peer_id == my_id && msg.travelling {
                    info!("Peer {my_id}: public msg completed ring, dropping.");
                    return;
                }

                self.send_event(PeerEvent::PublicMessage {
                    from: msg.origin_peer_id,
                    text: text.clone(),
                });

                // Mark as travelling and relay.
                let mut fwd = msg.clone();
                fwd.travelling = true;
                self.relay(fwd).await;
            }

            MessageKind::Whisper { recipient_id, text } => {
                // Full loop, recipient never found.
                if msg.origin_peer_id == my_id && msg.travelling {
                    warn!("Peer {my_id}: whisper looped back, recipient {recipient_id} not found.");
                    self.send_event(PeerEvent::Error(format!(
                        "Peer {recipient_id} not found — whisper undelivered."
                    )));
                    return;
                }

                if *recipient_id == my_id {
                    // We are the recipient — display and stop.
                    self.send_event(PeerEvent::WhisperReceived {
                        from: msg.origin_peer_id,
                        text: text.clone(),
                    });
                    return;
                }

                // Not for us — relay.
                let mut fwd = msg.clone();
                fwd.travelling = true;
                self.relay(fwd).await;
            }

            // Coordinator rewired the ring — update our next-hop immediately.
            MessageKind::UpdateTarget { new_host, new_port } => {
                let mut state = self.state.write().await;
                state.info.set_target(new_host.clone(), *new_port);
                info!("Peer {my_id}: target updated to {new_host}:{new_port}");
            }

            MessageKind::Evicted => {
                info!("Peer {my_id}: evicted by coordinator.");
                self.send_event(PeerEvent::Evicted);
            }

            MessageKind::Leave => {
                warn!("Peer {my_id}: unexpected Leave on peer port.");
            }
        }
    }

    // -----------------------------------------------------------------------
    // Outbound
    // -----------------------------------------------------------------------

    async fn relay(&self, msg: Message) {
        if let Err(e) = self.send_to_port(msg, None).await {
            self.send_event(PeerEvent::Error(format!("Relay failed: {e}")));
        }
    }

    /// Send msg to an explicit port, or to our target if `port` is None.
    async fn send_to_port(
        &self,
        msg: Message,
        port_override: Option<u16>,
    ) -> Result<(), PeerError> {
        let (host, port) = {
            let state = self.state.read().await;
            let h = state.info.target_host.clone().ok_or(PeerError::NoTarget)?;
            let p = port_override
                .or(state.info.target_port)
                .ok_or(PeerError::NoTarget)?;
            (h, p)
        };
        let addr = format!("{host}:{port}");
        let mut stream = TcpStream::connect(&addr).await?;
        let mut payload = serde_json::to_string(&msg)?;
        payload.push('\n');
        stream.write_all(payload.as_bytes()).await?;
        Ok(())
    }

    /// Inject a public message into the ring.
    /// travelling=false on first send means process_message on every peer
    /// (including non-originators) sets it true before relaying.
    /// When it loops back to us, travelling=true triggers the drop.
    pub async fn send_public(&self, text: String) -> Result<(), PeerError> {
        let id = self.state.read().await.info.id;
        // travelling=false: this is the first hop, don't drop on receipt.
        let msg = Message::public(id, text);
        self.send_to_port(msg, None).await
    }

    pub async fn send_whisper(&self, recipient_id: u32, text: String) -> Result<(), PeerError> {
        let id = self.state.read().await.info.id;
        let msg = Message::whisper(id, recipient_id, text);
        self.send_to_port(msg, None).await
    }

    pub async fn leave(&self) -> Result<(), PeerError> {
        let id = self.state.read().await.info.id;
        let addr = format!("localhost:{DEFAULT_PORT}");
        let mut stream = TcpStream::connect(&addr).await?;
        let mut payload = serde_json::to_string(&Message::leave(id))?;
        payload.push('\n');
        stream.write_all(payload.as_bytes()).await?;

        let (reader, _) = stream.into_split();
        let mut lines = BufReader::new(reader).lines();
        let line = lines
            .next_line()
            .await?
            .ok_or(PeerError::ConnectionClosed)?;
        let response: CoordResponse = serde_json::from_str(&line)?;
        match response {
            CoordResponse::Unregistered => {
                info!("Peer {id} unregistered successfully.");
                self.send_event(PeerEvent::LeftRing);
                Ok(())
            }
            CoordResponse::Error(msg) => Err(PeerError::LeaveRejected(msg)),
        }
    }

    #[allow(dead_code)]
    pub async fn update_target(&self, host: String, port: u16) {
        let mut state = self.state.write().await;
        state.info.set_target(host, port);
    }
}
