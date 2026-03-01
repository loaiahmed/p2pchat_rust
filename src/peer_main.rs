// src/peer_main.rs

mod error;
mod peer;
mod peer_ui;
mod types;

mod coordinator {
    pub const DEFAULT_PORT: u16 = 8080;
}

use peer::Peer;
use peer_ui::PeerApp;
use tokio::sync::mpsc;
use types::PeerInfo;

fn main() -> eframe::Result<()> {
    tracing_subscriber::fmt::init();

    let arg = std::env::args()
        .nth(1)
        .expect("Usage: peer '<PeerInfo JSON>'");

    let info: PeerInfo =
        serde_json::from_str(&arg).expect("Failed to parse PeerInfo from argument");

    let peer_id = info.id;

    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("Failed to build Tokio runtime");

    // Enter the runtime context before calling start() — same fix as coordinator.
    // start() calls tokio::spawn internally which requires an active context.
    let _guard = rt.enter();

    let (event_tx, event_rx) = mpsc::unbounded_channel();
    let peer = Peer::new(info, event_tx);
    peer.start();

    let handle = rt.handle().clone();

    eframe::run_native(
        &format!("Ring Chat — Peer {peer_id}"),
        eframe::NativeOptions {
            viewport: egui::ViewportBuilder::default().with_inner_size([450.0, 600.0]),
            ..Default::default()
        },
        Box::new(move |_cc| Box::new(PeerApp::new(peer, handle, event_rx, peer_id))),
    )
}
