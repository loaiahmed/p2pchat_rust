// src/peer_ui.rs
// egui PeerUI.  One window per peer, created by CoordinatorApp when a peer
// is registered.  Communicates with its Peer via an mpsc event channel and
// dispatches outbound messages through the Tokio runtime handle.

use eframe::egui::{self, Color32, RichText, ScrollArea};
use tokio::runtime::Handle;
use tokio::sync::mpsc;

use crate::peer::{Peer, PeerEvent};

// ---------------------------------------------------------------------------
// ChatLine — a single entry in the chat log
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
enum ChatLine {
    Public { from: u32, text: String },
    Whisper { from: u32, text: String },
    System(String),
    OwnMessage(String),
    Error(String),
}

// ---------------------------------------------------------------------------
// WhisperTarget — what the combobox is currently set to
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq)]
enum WhisperTarget {
    Public,
    Peer(u32),
}

impl std::fmt::Display for WhisperTarget {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            WhisperTarget::Public => write!(f, "public"),
            WhisperTarget::Peer(id) => write!(f, "peer {id}"),
        }
    }
}

// ---------------------------------------------------------------------------
// PeerApp — the eframe Application for a single peer window
// ---------------------------------------------------------------------------

pub struct PeerApp {
    peer: Peer,
    rt: Handle,
    event_rx: mpsc::UnboundedReceiver<PeerEvent>,

    // UI state
    peer_id: u32,
    chat_log: Vec<ChatLine>,
    input_text: String,
    known_peers: Vec<u32>, // populated from RingUpdate
    whisper_target: WhisperTarget,
    has_left: bool, // once set, disables the input area
}

impl PeerApp {
    pub fn new(
        peer: Peer,
        rt: Handle,
        event_rx: mpsc::UnboundedReceiver<PeerEvent>,
        peer_id: u32,
    ) -> Self {
        Self {
            peer,
            rt,
            event_rx,
            peer_id,
            chat_log: Vec::new(),
            input_text: String::new(),
            known_peers: Vec::new(),
            whisper_target: WhisperTarget::Public,
            has_left: false,
        }
    }

    fn drain_events(&mut self) {
        while let Ok(ev) = self.event_rx.try_recv() {
            match ev {
                PeerEvent::PublicMessage { from, text } => {
                    self.chat_log.push(ChatLine::Public { from, text });
                }
                PeerEvent::WhisperReceived { from, text } => {
                    self.chat_log.push(ChatLine::Whisper { from, text });
                }
                PeerEvent::Announcement(text) => {
                    self.chat_log.push(ChatLine::System(text));
                }
                PeerEvent::RingUpdated(ids) => {
                    // Remove ourselves from the whisper target list.
                    self.known_peers = ids.into_iter().filter(|&id| id != self.peer_id).collect();

                    // If current whisper target has left the ring, reset to public.
                    if let WhisperTarget::Peer(id) = self.whisper_target {
                        if !self.known_peers.contains(&id) {
                            self.whisper_target = WhisperTarget::Public;
                        }
                    }

                    self.chat_log.push(ChatLine::System("Ring updated.".into()));
                }
                PeerEvent::LeftRing => {
                    self.has_left = true;
                    self.chat_log
                        .push(ChatLine::System("You have left the ring.".into()));
                }
                PeerEvent::Evicted => {
                    self.has_left = true;
                    self.chat_log.push(ChatLine::System(
                        "You were removed from the ring by the coordinator.".into(),
                    ));
                }
                PeerEvent::Error(e) => {
                    self.chat_log.push(ChatLine::Error(e));
                }
            }
        }
    }

    fn send_message(&mut self) {
        let text = self.input_text.trim().to_string();
        if text.is_empty() || self.has_left {
            return;
        }
        self.input_text.clear();

        // "exit" typed in the chat box = graceful leave, same as the Leave button.
        if text.eq_ignore_ascii_case("exit") {
            self.send_leave();
            return;
        }

        match &self.whisper_target.clone() {
            WhisperTarget::Public => {
                self.chat_log
                    .push(ChatLine::OwnMessage(format!("You: {text}")));
                let peer = self.peer.clone();
                self.rt.spawn(async move {
                    if let Err(e) = peer.send_public(text).await {
                        // We can't easily get this back to the UI from here without
                        // another channel.  For now just log it; wiring it up is
                        // straightforward if needed.
                        tracing::error!("send_public failed: {e}");
                    }
                });
            }
            WhisperTarget::Peer(recipient) => {
                let recipient = *recipient;
                self.chat_log.push(ChatLine::OwnMessage(format!(
                    "You -> peer {recipient} (whisper): {text}"
                )));
                let peer = self.peer.clone();
                self.rt.spawn(async move {
                    if let Err(e) = peer.send_whisper(recipient, text).await {
                        tracing::error!("send_whisper failed: {e}");
                    }
                });
            }
        }
    }

    fn send_leave(&mut self) {
        let peer = self.peer.clone();
        self.rt.spawn(async move {
            if let Err(e) = peer.leave().await {
                tracing::error!("leave failed: {e}");
            }
        });
    }
}

impl eframe::App for PeerApp {
    fn update(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        self.drain_events();
        ctx.request_repaint();

        egui::CentralPanel::default().show(ctx, |ui| {
            ui.heading(format!("Peer {}", self.peer_id));
            ui.separator();

            // ---- Chat log ------------------------------------------------
            let available = ui.available_height() - 80.0; // leave room for input row
            ScrollArea::vertical()
                .id_source("chat")
                .max_height(available)
                .stick_to_bottom(true)
                .show(ui, |ui| {
                    for line in &self.chat_log {
                        match line {
                            ChatLine::Public { from, text } => {
                                ui.label(format!("Peer {from}: {text}"));
                            }
                            ChatLine::Whisper { from, text } => {
                                ui.label(
                                    RichText::new(format!("🔒 Peer {from} (whisper): {text}"))
                                        .color(Color32::from_rgb(150, 200, 255)),
                                );
                            }
                            ChatLine::OwnMessage(text) => {
                                ui.label(RichText::new(text).color(Color32::LIGHT_GREEN));
                            }
                            ChatLine::System(text) => {
                                ui.label(
                                    RichText::new(format!("• {text}"))
                                        .color(Color32::GRAY)
                                        .italics(),
                                );
                            }
                            ChatLine::Error(text) => {
                                ui.label(RichText::new(format!("⚠ {text}")).color(Color32::RED));
                            }
                        }
                    }
                });

            ui.separator();

            // ---- Input row -----------------------------------------------
            ui.add_enabled_ui(!self.has_left, |ui| {
                ui.horizontal(|ui| {
                    // Whisper target selector
                    egui::ComboBox::from_id_source("whisper_target")
                        .selected_text(self.whisper_target.to_string())
                        .show_ui(ui, |ui| {
                            ui.selectable_value(
                                &mut self.whisper_target,
                                WhisperTarget::Public,
                                "public",
                            );
                            for &id in &self.known_peers.clone() {
                                ui.selectable_value(
                                    &mut self.whisper_target,
                                    WhisperTarget::Peer(id),
                                    format!("peer {id}"),
                                );
                            }
                        });

                    // Text input — submit on Enter
                    let response = ui.add(
                        egui::TextEdit::singleline(&mut self.input_text)
                            .hint_text("Type a message…")
                            .desired_width(f32::INFINITY),
                    );
                    if response.lost_focus() && ui.input(|i| i.key_pressed(egui::Key::Enter)) {
                        self.send_message();
                        response.request_focus();
                    }

                    if ui.button("Send").clicked() {
                        self.send_message();
                    }

                    if ui.button("Leave").clicked() {
                        self.send_leave();
                    }
                });
            });

            if self.has_left {
                ui.label(
                    RichText::new("You have left the ring. You may close this window.")
                        .color(Color32::GRAY)
                        .italics(),
                );
            }
        });
    }
}
