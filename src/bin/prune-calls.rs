use std::{env, str::FromStr, sync::Arc};

use bytes::Bytes;
use clearcut::Call;
use deadpool_postgres::{Manager, ManagerConfig, Pool};
use rusoto_core::Region;
use rusoto_s3::{Delete, DeleteObjectsRequest, ObjectIdentifier, S3};
use tokio_postgres::NoTls;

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

    let postgres = pg_pool.get().await.unwrap();

    let stmt = postgres
        .prepare(
            r"
        UPDATE calls
        SET deleted = 't'
        FROM talkgroups
        WHERE talkgroups.retention_days IS NOT NULL
            AND calls.system_id = 'us-ny-monroe'
            AND calls.talkgroup_id > 3000 AND calls.talkgroup_id < 3070
            AND talkgroups.system_id = calls.system_id
            AND talkgroups.id = calls.talkgroup_id
            AND calls.start_time < (EXTRACT(epoch from NOW()) - (talkgroups.retention_days * 86400))
        RETURNING calls.id, calls.audio_file, calls.system_id, calls.talkgroup_id;
    ",
        )
        .await
        .unwrap();

    let rows = postgres
        .query(&stmt, &[])
        .await
        .unwrap()
        .iter()
        .map(|row| Call {
            id: row.get::<usize, String>(0).parse().unwrap(),
            audio_file: row.get(1),
            system_id: row.get(2),
            talkgroup: row.get(3),
            start_time: 0,
            end_time: 0,
            frequency: None,
            emergency: false,
            transcript: None,
            audio_data: Bytes::new(),
            source_list: Vec::new(),
            frequency_list: Vec::new(),
        })
        .collect::<Vec<_>>();

    for chunk in rows.chunks(20) {
        println!("{:#?}", chunk);

        let request = DeleteObjectsRequest {
            bucket: std::env::var("S3_BUCKET").unwrap_or(String::from("clearcut")),
            delete: Delete {
                objects: chunk.iter().map(|call| ObjectIdentifier {
                    key: call.audio_file.clone(),
                    ..Default::default()
                }).collect(),
                // quiet: Some(true),
                ..Default::default()
            },
            ..Default::default()
        };

        let del_res = dbg!(s3_client.delete_objects(request).await);
        if let Err(e) = del_res {
            tracing::error!("error deleting stuff {:?}", e);
            return;
        }
    }
}
