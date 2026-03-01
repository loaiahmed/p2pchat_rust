// src/coordinator_ui.rs

use std::net::TcpStream as StdTcpStream;
use std::path::PathBuf;
use std::process::Command;
use std::sync::mpsc::{self, Receiver, Sender};
use std::time::{Duration, Instant};

use eframe::egui::{self, RichText};
use tokio::runtime::Handle;

use crate::coordinator::Coordinator;
use crate::types::PeerInfo;

const PEER_READY_TIMEOUT_MS: u64 = 5_000;
const PEER_READY_POLL_MS:    u64 = 50;

// ---------------------------------------------------------------------------
// Resolve the `peer` binary path relative to the running coordinator binary.
// This works whether you use `cargo run`, `./target/debug/coordinator`, or
// a release build — no PATH dependency.
// ---------------------------------------------------------------------------
fn peer_binary_path() -> PathBuf {
    let mut path = std::env::current_exe()
        .expect("Cannot determine current exe path");
    path.pop();             // remove "coordinator"
    path.push("peer");      // same directory, sibling binary
    path
}

// ---------------------------------------------------------------------------
// Wait (blocking, called from a spawn_blocking task) until the peer's
// TcpListener is accepting connections or we time out.
// ---------------------------------------------------------------------------
fn wait_until_peer_ready(port: u16) -> bool {
    let addr = format!("127.0.0.1:{port}");
    let deadline = Instant::now() + Duration::from_millis(PEER_READY_TIMEOUT_MS);
    while Instant::now() < deadline {
        if StdTcpStream::connect(&addr).is_ok() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(PEER_READY_POLL_MS));
    }
    false
}

// ---------------------------------------------------------------------------
// UiEvent
// ---------------------------------------------------------------------------
enum UiEvent {
    PeerRegistered(PeerInfo),
    PeerUnregistered(u32),
    Error(String),
}

// ---------------------------------------------------------------------------
// CoordinatorApp
// ---------------------------------------------------------------------------
pub struct CoordinatorApp {
    coordinator: Coordinator,
    rt: Handle,

    event_tx: Sender<UiEvent>,
    event_rx: Receiver<UiEvent>,

    log: Vec<String>,
    selected_peer_id: Option<u32>,
    peer_snapshot: Vec<PeerInfo>,
}

impl CoordinatorApp {
    pub fn new(coordinator: Coordinator, rt: Handle) -> Self {
        let (event_tx, event_rx) = mpsc::channel();
        Self {
            coordinator,
            rt,
            event_tx,
            event_rx,
            log: Vec::new(),
            selected_peer_id: None,
            peer_snapshot: Vec::new(),
        }
    }

    fn refresh_snapshot(&mut self) {
        self.peer_snapshot = self
            .rt
            .block_on(async { self.coordinator.state.read().await.peers().to_vec() });
    }

    fn drain_events(&mut self) {
        while let Ok(ev) = self.event_rx.try_recv() {
            match ev {
                UiEvent::PeerRegistered(info) => {
                    self.log.push(format!(
                        "✅  Peer {} registered on port {}.",
                        info.id, info.port
                    ));
                }
                UiEvent::PeerUnregistered(id) => {
                    self.log.push(format!("🗑   Peer {id} unregistered."));
                    if self.selected_peer_id == Some(id) {
                        self.selected_peer_id = None;
                    }
                }
                UiEvent::Error(msg) => {
                    self.log.push(format!("❌  {msg}"));
                }
            }
        }
    }
}

impl eframe::App for CoordinatorApp {
    fn update(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        self.drain_events();
        self.refresh_snapshot();
        ctx.request_repaint();

        egui::CentralPanel::default().show(ctx, |ui| {
            ui.heading("Ring Chat — Coordinator");
            ui.separator();
            ui.label(format!("Peers in ring: {}", self.peer_snapshot.len()));
            ui.separator();

            // ---- Buttons -------------------------------------------------
            ui.horizontal(|ui| {
                if ui.button("Register New Peer").clicked() {
                    let coord   = self.coordinator.clone();
                    let tx      = self.event_tx.clone();
                    let peer_bin = peer_binary_path();

                    self.rt.spawn(async move {
                        // 1. Allocate PeerInfo and get optional predecessor update.
                        let (info, pred_update) = coord.register_peer().await;
                        let port = info.port;
                        let id   = info.id;

                        // 2. Serialize PeerInfo for the child process argument.
                        let json = match serde_json::to_string(&info) {
                            Ok(j) => j,
                            Err(e) => {
                                let _ = tx.send(UiEvent::Error(
                                    format!("Failed to serialize PeerInfo: {e}")
                                ));
                                return;
                            }
                        };

                        // 3. Spawn the peer binary.
                        match Command::new(&peer_bin).arg(&json).spawn() {
                            Err(e) => {
                                let _ = tx.send(UiEvent::Error(format!(
                                    "Failed to spawn peer binary at {}: {e}\n\
                                     Run manually: {} '{json}'",
                                    peer_bin.display(), peer_bin.display()
                                )));
                                return;
                            }
                            Ok(_child) => {
                                // 4. Wait for the new peer's TcpListener to be ready.
                                let ready = tokio::task::spawn_blocking(move || {
                                    wait_until_peer_ready(port)
                                })
                                .await
                                .unwrap_or(false);

                                if !ready {
                                    let _ = tx.send(UiEvent::Error(format!(
                                        "Peer {id} on port {port} did not become ready \
                                         within {PEER_READY_TIMEOUT_MS}ms."
                                    )));
                                    return;
                                }

                                // 5. Tell the predecessor to rewire its target to the new peer.
                                //    This must happen BEFORE the announcement so the ring is
                                //    correctly wired when peers start relaying messages.
                                if let Some((pred_port, new_host, new_port)) = pred_update {
                                    coord.notify_predecessor(pred_port, new_host, new_port).await;
                                }

                                // 6. Broadcast join announcement + ring update to all peers.
                                coord.announce_peer_joined(id).await;
                                let _ = tx.send(UiEvent::PeerRegistered(info));
                            }
                        }
                    });
                }

                let can_unregister = self.selected_peer_id.is_some();
                if ui
                    .add_enabled(can_unregister, egui::Button::new("Unregister Selected"))
                    .clicked()
                {
                    if let Some(id) = self.selected_peer_id {
                        let coord = self.coordinator.clone();
                        let tx    = self.event_tx.clone();
                        self.rt.spawn(async move {
                            match coord.unregister_peer(id).await {
                                Ok(())  => { let _ = tx.send(UiEvent::PeerUnregistered(id)); }
                                Err(e)  => { let _ = tx.send(UiEvent::Error(e.to_string())); }
                            }
                        });
                    }
                }
            });

            ui.separator();

            // ---- Peer table ----------------------------------------------
            egui::ScrollArea::vertical()
                .id_source("peer_table")
                .max_height(280.0)
                .show(ui, |ui| {
                    egui::Grid::new("peers")
                        .num_columns(4)
                        .striped(true)
                        .show(ui, |ui| {
                            for header in ["ID", "Port", "Target Host", "Target Port"] {
                                ui.label(RichText::new(header).strong());
                            }
                            ui.end_row();

                            for peer in self.peer_snapshot.clone() {
                                let selected = self.selected_peer_id == Some(peer.id);
                                if ui.selectable_label(selected, peer.id.to_string()).clicked() {
                                    self.selected_peer_id = Some(peer.id);
                                }
                                ui.label(peer.port.to_string());
                                ui.label(peer.target_host.as_deref().unwrap_or("—"));
                                ui.label(
                                    peer.target_port
                                        .map(|p| p.to_string())
                                        .as_deref()
                                        .unwrap_or("—"),
                                );
                                ui.end_row();
                            }
                        });
                });

            ui.separator();

            // ---- Log -----------------------------------------------------
            ui.label(RichText::new("Event log").strong());
            egui::ScrollArea::vertical()
                .id_source("log")
                .max_height(200.0)
                .stick_to_bottom(true)
                .show(ui, |ui| {
                    for entry in &self.log {
                        ui.label(entry);
                    }
                });
        });
    }
}
