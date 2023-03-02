use deadpool_postgres::{Manager, ManagerConfig, Pool};
use std::env;
use std::str::FromStr;
use std::sync::Arc;
use tokio_postgres::NoTls;

use axum::extract::Multipart;
use axum::response::IntoResponse;
use axum::Extension;

use rusoto_core::Region;
use rusoto_s3::S3Client;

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

    // Validate S3 settings
    if env::var("S3_REGION").is_err() {
        log::error!("Missing environment variable: S3_REGION");
        std::process::exit(1);
    }
    if env::var("S3_URL").is_err() {
        log::error!("Missing environment variable: S3_URL");
        std::process::exit(1);
    }
    let region = Region::Custom {
        name: env::var("S3_REGION").expect("S3_REGION not set"),
        endpoint: env::var("S3_URL").expect("S3_URL not set"),
    };
    let s3_client = Arc::new(rusoto_s3::S3Client::new(region));
    log::info!("Created S3 client");

    // clearcut::System::new("us.ny.monroe", "Monroe County P25 Trunk", "")
    //     .save(&pg_pool)
    //     .await
    //     .unwrap();

    // for tg in clearcut::Talkgroup::load_from_file() {
    //     tg.save(&pg_pool).await.unwrap();
    // }

    let app = axum::Router::new()
        .route("/api/v1/upload", axum::routing::post(upload))
        .layer(Extension(pg_pool))
        .layer(Extension(s3_client));

    let bind_address = env::var("BIND_ADDRESS")
        .unwrap_or_else(|_| String::from("0.0.0.0:8080"))
        .parse()
        .unwrap();
    log::info!("Binding to {}", bind_address);
    axum::Server::bind(&bind_address)
        .serve(app.into_make_service())
        .await
        .unwrap();
}

async fn upload(
    Extension(pool): Extension<Arc<Pool>>,
    Extension(s3_client): Extension<Arc<S3Client>>,
    mut multipart: Multipart,
) -> impl IntoResponse {
    let mut call = clearcut::Call::default();

    while let Some(field) = multipart.next_field().await.unwrap() {
        let field_name = field.name().unwrap().to_string();
        let field_data = field.bytes().await.unwrap();

        match field_name.as_str() {
            "call" => call.audio_data = field_data,
            "api_key" => {
                let key = String::from_utf8(field_data.to_vec()).unwrap();
                let system = clearcut::System::from_api_key(&key, &pool).await.unwrap();
                call.system_id = system.id;
            }
            "talkgroup_num" => {
                call.talkgroup = String::from_utf8(field_data.to_vec())
                    .unwrap()
                    .parse::<i32>()
                    .unwrap();
            }
            "start_time" => {
                call.start_time = String::from_utf8(field_data.to_vec())
                    .unwrap()
                    .parse::<i64>()
                    .unwrap();
            }
            "stop_time" => {
                call.end_time = String::from_utf8(field_data.to_vec())
                    .unwrap()
                    .parse::<i64>()
                    .unwrap();
            }
            _ => log::warn!("Unknown field: {}", field_name),
        }
    }

    call.audio_file = format!(
        "audio/{0}-{1}-{2}.m4a",
        call.system_id, call.talkgroup, call.start_time
    );

    if let Err(e) = call.save(&pool).await {
        log::error!("Error saving call: {}", e);
    }
    if let Err(e) = call.upload(&s3_client).await {
        log::error!("Error uploading call: {}", e);
    }

    "OK"
}
