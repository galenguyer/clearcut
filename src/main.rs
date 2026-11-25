use crate::api::stream::Event;
use axum::Extension;
use snowflake::SnowflakeGenerator;
use clearcut::transcribe::TranscriptionClient;
use deadpool_postgres::{Manager, ManagerConfig, Pool};
use rusoto_core::Region;
use std::env;
use std::net::SocketAddr;
use std::str::FromStr;
use std::sync::{Arc, Mutex};
use tokio::sync::broadcast;
use tokio_postgres::NoTls;
use tower_http::trace::TraceLayer;

mod api;

#[tokio::main]
pub async fn main() {
    dotenvy::dotenv().ok();
    if env::var("RUST_LOG").is_err() {
        env::set_var("RUST_LOG", format!("{}=info", env!("CARGO_BIN_NAME")));
    }

    tracing_subscriber::fmt::init();

    tracing::info!(version = env!("CARGO_PKG_VERSION"), "starting clearcut");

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
    let mgr_config = ManagerConfig {
        recycling_method: deadpool_postgres::RecyclingMethod::Fast,
    };
    // Create a new PostgreSQL connection pool manager
    let mgr = Manager::from_config(pg_config, NoTls, mgr_config);
    // Create a new PostgreSQL connection pool
    let pg_pool = Arc::new(Pool::builder(mgr).max_size(8).build().unwrap());
    tracing::info!("Connected to PostgreSQL");

    // Validate S3 settings
    if env::var("S3_REGION").is_err() {
        tracing::error!("Missing environment variable: S3_REGION");
        std::process::exit(1);
    }
    if env::var("S3_URL").is_err() {
        tracing::error!("Missing environment variable: S3_URL");
        std::process::exit(1);
    }
    let region = Region::Custom {
        name: env::var("S3_REGION").expect("S3_REGION not set"),
        endpoint: env::var("S3_URL").expect("S3_URL not set"),
    };
    let s3_client = Arc::new(rusoto_s3::S3Client::new(region));
    tracing::info!("Created S3 client");

    let snowflake_generator = Arc::new(Mutex::new(SnowflakeGenerator::new(0, 0)));

    let transcription_client = match env::var("OPENAI_API_KEY") {
        Ok(api_key) if !api_key.is_empty() => {
            tracing::info!("Using OpenAI Whisper for transcription");
            Some(Arc::new(TranscriptionClient::new(
                &api_key,
                &env::var("OPENAI_API_URL")
                    .unwrap_or("https://api.openai.com/v1/audio/transcriptions".to_string()),
            )))
        }
        _ => None,
    };

    let (event_tx, mut event_rx) = broadcast::channel::<api::stream::Event>(16);
    let event_tx = Arc::new(event_tx);

    let dedup_config = Arc::new(clearcut::dedup::DedupConfig::from_env());
    let skew_config = Arc::new(clearcut::dedup::SkewConfig::from_env());
    let dedup_locks = Arc::new(api::dedup::DedupLocks::default());
    tracing::info!(config = ?dedup_config, "deduplication config");
    tracing::info!(config = ?skew_config, "upload skew config");

    if env::var("NTFY_URL").is_ok() && env::var("NTFY_TOKEN").is_ok() {
        let ntfy_url = env::var("NTFY_URL").unwrap();
        let ntfy_token = env::var("NTFY_TOKEN").unwrap();
        let client = reqwest::Client::new();

        tracing::info!("ntfy enabled");

        tokio::spawn(async move {
            while let Ok(event) = event_rx.recv().await {
                match &event {
                    Event::Transcript(e) => {
                        if let Err(err) = client
                        .post(format!(
                            "{}/s-{}-t-{}",
                            ntfy_url,
                            e.system_id.replace('.', "-"),
                            e.talkgroup
                        ))
                        .bearer_auth(&ntfy_token)
                        .header("X-Title", &e.talkgroup_name)
                        .header("X-Actions", format!("view, Open Stream, https://clearcutradio.app/systems/{}/talkgroups/{}, clear=true", e.system_id, e.talkgroup))
                        .body(e.parts.iter().map(|p| p.text.clone()).collect::<Vec<String>>().join("\n"))
                        .send().await {
                            tracing::error!("Failed to send notification: {}", err);
                        }
                    },
                    _ => {}
                }
            }
        });
    }

    let app = axum::Router::new()
        .route("/api/v1/upload", axum::routing::post(api::upload))
        .route("/api/v1/upload/call", axum::routing::post(api::upload))
        .route("/api/v1/upload/radio", axum::routing::post(api::radios::post_event))
        .route("/api/v1/stream", axum::routing::get(api::stream))
        .route("/api/v1/systems", axum::routing::get(api::systems::list))
        .route(
            "/api/v1/talkgroups",
            axum::routing::get(api::talkgroups::list),
        )
        .route("/api/v1/calls", axum::routing::get(api::calls::list))
        .route(
            "/api/v1/calls/transcribe",
            axum::routing::post(api::calls::transcribe),
        )
        .route("/api/v1/authorize", axum::routing::post(api::auth::authorize))
        .layer(TraceLayer::new_for_http())
        .layer(Extension(pg_pool))
        .layer(Extension(s3_client))
        .layer(Extension(snowflake_generator))
        .layer(Extension(transcription_client))
        .layer(Extension(event_tx))
        .layer(Extension(dedup_config))
        .layer(Extension(skew_config))
        .layer(Extension(dedup_locks));

    let bind_address: SocketAddr = env::var("BIND_ADDRESS")
        .unwrap_or_else(|_| String::from("0.0.0.0:8080"))
        .parse()
        .unwrap();
    tracing::info!(address = bind_address.to_string(), "starting server");
    let listener = tokio::net::TcpListener::bind(bind_address)
        .await
        .unwrap();
    axum::serve(
        listener,
        app.into_make_service_with_connect_info::<SocketAddr>(),
    )
    .await
    .unwrap();
}
