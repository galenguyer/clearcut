use deadpool_postgres::{Manager, ManagerConfig, Pool};
use std::str::FromStr;
use std::sync::Arc;
use std::{env, thread};
use tokio_postgres::NoTls;

#[tokio::main]
pub async fn main() {
    dotenvy::dotenv().ok();
    env_logger::init();

    log::info!("Starting Clearcut v{}", env!("CARGO_PKG_VERSION"));

    log::debug!("Starting PostgreSQL connection pool");
    // Ensure that the POSTGRES_URL environment variable is set
    if env::var("POSTGRES_URL").is_err() {
        log::error!("Missing environment variable: POSTGRES_URL");
        std::process::exit(1);
    }
    // Create a new PostgreSQL configuration from the POSTGRES_URL environment variable
    let pg_config =
        tokio_postgres::Config::from_str(&env::var("POSTGRES_URL").expect("POSTGRES_URL not set"))
            .unwrap();
    let mgr_config = ManagerConfig {
        recycling_method: deadpool_postgres::RecyclingMethod::Fast,
    };
    // Create a new PostgreSQL connection pool manager
    let mgr = Manager::from_config(pg_config, NoTls, mgr_config);
    // Create a new PostgreSQL connection pool
    let pg_pool = Arc::new(Pool::builder(mgr).max_size(8).build().unwrap());
    log::info!("Connected to PostgreSQL");

    clearcut::System::new("id", "name", "description")
        .save(&pg_pool)
        .await
        .unwrap();

    for tg in clearcut::Talkgroup::load_from_file() {
        tg.save(&pg_pool).await.unwrap();
    }

    thread::sleep(std::time::Duration::from_secs(5));
}
