// src/coordinator_main.rs
// Starts the Tokio runtime in the background, then hands the main thread
// to eframe (which requires it).

mod coordinator;
mod coordinator_ui;
mod error;
mod types;

use coordinator::Coordinator;
use coordinator_ui::CoordinatorApp;

fn main() -> eframe::Result<()> {
    tracing_subscriber::fmt::init();

    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("Failed to build Tokio runtime");

    let coordinator = Coordinator::new();

    // Enter the runtime context on the main thread BEFORE calling start().
    // tokio::spawn (called inside start()) requires an active runtime context,
    // and simply building the runtime isn't enough — we must enter it.
    let _guard = rt.enter();
    coordinator.start();

    let handle = rt.handle().clone();

    eframe::run_native(
        "Ring Chat — Coordinator",
        eframe::NativeOptions {
            viewport: egui::ViewportBuilder::default().with_inner_size([620.0, 720.0]),
            ..Default::default()
        },
        Box::new(move |_cc| Box::new(CoordinatorApp::new(coordinator, handle))),
    )
}
