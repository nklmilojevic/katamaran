#[cfg(target_os = "macos")]
mod daemon;
#[cfg(target_os = "macos")]
use daemon::rpc;
#[cfg(target_os = "macos")]
mod app;
#[cfg(target_os = "macos")]
mod client;
#[cfg(target_os = "macos")]
mod terminal;
#[cfg(target_os = "macos")]
mod updater;
#[cfg(target_os = "macos")]
fn main() {
    app::run()
}
#[cfg(not(target_os = "macos"))]
fn main() {
    eprintln!("Katamaran requires macOS");
    std::process::exit(1)
}
