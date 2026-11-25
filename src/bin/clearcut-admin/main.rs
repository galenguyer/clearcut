//! Administrative commands for Clearcut.
//!
//! Each sub-command lives in its own module and exposes a clap `Args` struct
//! plus an async `run` function. To add a command:
//!
//! 1. Add `src/bin/clearcut-admin/<name>.rs` with `pub struct Args` and
//!    `pub async fn run(args: Args)`.
//! 2. Declare the module below.
//! 3. Add a variant to `Command` and a matching arm in `main`.

mod import;
mod prune_calls;

use clap::{Parser, Subcommand};

#[derive(Parser)]
#[command(
    name = "clearcut-admin",
    author,
    version,
    about = "Administrative commands for Clearcut",
    long_about = None
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Import a system and its talkgroups
    Import(import::Args),
    /// Delete calls past their talkgroup's retention period
    PruneCalls(prune_calls::Args),
}

#[tokio::main]
async fn main() {
    dotenvy::dotenv().ok();
    // Sub-commands inherit RUST_LOG; default to the binary's crate target so
    // their module paths (`clearcut_admin::*`) match, unlike `CARGO_BIN_NAME`.
    if std::env::var("RUST_LOG").is_err() {
        std::env::set_var("RUST_LOG", format!("{}=info", env!("CARGO_CRATE_NAME")));
    }

    match Cli::parse().command {
        Command::Import(args) => import::run(args).await,
        Command::PruneCalls(args) => prune_calls::run(args).await,
    }
}
