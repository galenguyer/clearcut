use clap::{command, Parser};
use clearcut::{ApiKey, System, Talkgroup};
use deadpool_postgres::{Manager, ManagerConfig, Pool};
use std::env;
use std::str::FromStr;
use std::sync::Arc;
use tokio_postgres::NoTls;

#[derive(Parser)]
#[command(author, version, about, long_about = None)]
struct Cli {
    id: String,
    #[arg(short, long)]
    name: Option<String>,
    #[arg(short, long)]
    description: Option<String>,
    #[arg(short, long)]
    talkgroup_file: Option<String>,
}

#[tokio::main]
async fn main() {
    dotenvy::dotenv().ok();
    if env::var("RUST_LOG").is_err() {
        env::set_var("RUST_LOG", format!("{}=info", env!("CARGO_BIN_NAME")));
    }
    tracing_subscriber::fmt::init();

    tracing::info!("Starting Clearcut v{}", env!("CARGO_PKG_VERSION"));

    tracing::debug!("Starting PostgreSQL connection pool");
    // Ensure that the POSTGRES_URL environment variable is set
    if env::var("POSTGRES_URL").is_err() {
        tracing::error!("Missing environment variable: POSTGRES_URL");
        std::process::exit(1);
    }
    // Create a new PostgreSQL configuration from the POSTGRES_URL environment variable
    let pg_config =
        tokio_postgres::Config::from_str(&env::var("POSTGRES_URL").expect("POSTGRES_URL not set"))
            .unwrap();
    tracing::debug!(
        "POSTGRES_URL: {}",
        env::var("POSTGRES_URL").expect("POSTGRES_URL not set")
    );
    let mgr_config = ManagerConfig {
        recycling_method: deadpool_postgres::RecyclingMethod::Fast,
    };
    // Create a new PostgreSQL connection pool manager
    let mgr = Manager::from_config(pg_config, NoTls, mgr_config);
    // Create a new PostgreSQL connection pool
    let pg_pool = Arc::new(Pool::builder(mgr).max_size(8).build().unwrap());
    tracing::info!("Connected to PostgreSQL");

    let systems = System::list(&pg_pool).await;
    if let Err(e) = systems {
        tracing::error!("Failed to list systems: {}", e);
        std::process::exit(1);
    }
    let systems = systems.unwrap();

    let cli = Cli::parse();

    if systems.iter().any(|system| system.id == cli.id) {
        tracing::error!("System already exists: {}", cli.id);
    } else {
        let system = System::new(
            &cli.id,
            &cli.name.unwrap_or(cli.id.clone()),
            &cli.description.unwrap_or_default(),
        );
        if let Err(e) = system.save(&pg_pool).await {
            tracing::error!("Failed to save system: {}", e);
            std::process::exit(1);
        }
        let api_key = ApiKey::new(&system.id, Some(&system.name));
        if let Err(e) = api_key.save(&pg_pool).await {
            tracing::error!("Failed to save API key: {}", e);
            std::process::exit(1);
        }
        tracing::info!(system = cli.id, api_key = api_key.api_key, "Created system");
    }

    if cli.talkgroup_file.is_some() {
        let talkgroups = Talkgroup::load_from_file(&cli.talkgroup_file.unwrap(), &cli.id);
        let tg_count = talkgroups.len();
        for talkgroup in talkgroups {
            if let Err(e) = talkgroup.save(&pg_pool).await {
                tracing::error!("Failed to save talkgroup: {}", e);
                std::process::exit(1);
            }
        }
        tracing::info!("Imported {} talkgroups", tg_count);
    }
}
