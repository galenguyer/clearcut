use std::{
    env,
    str::FromStr,
    sync::Arc,
    time::{Duration, Instant},
};

use bytes::Bytes;
use clearcut::Call;
use deadpool_postgres::{Client, Manager, ManagerConfig, Pool};
use rusoto_core::Region;
use rusoto_s3::{Delete, DeleteObjectsRequest, ObjectIdentifier, S3};
use tokio_postgres::{NoTls, Statement};

/// Number of calls fetched, deleted from S3, and deleted from PostgreSQL per batch.
const CHUNK_SIZE: i32 = 1000;
/// Pause between batches to avoid saturating the database.
const BATCH_DELAY: Duration = Duration::from_secs(5);
/// Pause between S3 delete attempts when the provider errors.
const S3_RETRY_DELAY: Duration = Duration::from_secs(2);
/// Attempts for each S3 delete_objects call before giving up.
const S3_ATTEMPTS: usize = 3;

#[derive(clap::Args)]
pub struct Args {}

pub async fn run(_args: Args) {
    let started = Instant::now();
    tracing::info!(version = env!("CARGO_PKG_VERSION"), "starting prune-calls");

    // Parse the connection string without ever logging it: it carries the
    // database password.
    let pg_url = required_env("POSTGRES_URL");
    let pg_config = tokio_postgres::Config::from_str(&pg_url).unwrap_or_else(|e| {
        tracing::error!(error = %e, "invalid POSTGRES_URL");
        std::process::exit(1);
    });
    tracing::debug!(
        hosts = ?pg_config.get_hosts(),
        ports = ?pg_config.get_ports(),
        user = pg_config.get_user().unwrap_or("<unset>"),
        dbname = pg_config.get_dbname().unwrap_or("<unset>"),
        "parsed PostgreSQL configuration"
    );

    let mgr_config = ManagerConfig {
        recycling_method: deadpool_postgres::RecyclingMethod::Fast,
    };
    let mgr = Manager::from_config(pg_config, NoTls, mgr_config);
    let pg_pool = Arc::new(Pool::builder(mgr).max_size(8).build().unwrap());

    let postgres = pg_pool.get().await.unwrap_or_else(|e| {
        tracing::error!(error = %e, "failed to acquire PostgreSQL connection");
        std::process::exit(1);
    });
    tracing::info!("connected to PostgreSQL");

    let s3_region = required_env("S3_REGION");
    let s3_url = required_env("S3_URL");
    let s3_bucket = env::var("S3_BUCKET").unwrap_or_else(|_| String::from("clearcut"));
    tracing::debug!(
        region = %s3_region,
        endpoint = %s3_url,
        "creating S3 client"
    );
    let region = Region::Custom {
        name: s3_region,
        endpoint: s3_url,
    };
    let s3_client = Arc::new(rusoto_s3::S3Client::new(region));
    tracing::info!(bucket = %s3_bucket, "created S3 client");

    let update_stmt = postgres
        .prepare(
            r"
        UPDATE calls
        SET deleted = 't'
        FROM talkgroups
        WHERE talkgroups.retention_days IS NOT NULL
            AND talkgroups.system_id = calls.system_id
            AND talkgroups.id = calls.talkgroup_id
            AND calls.start_time < (EXTRACT(epoch from NOW()) - (talkgroups.retention_days * 86400));
    ",
        )
        .await
        .unwrap();

    //postgres.execute(&update_stmt, &[]).await.unwrap();

    let get_batch_stmt = prepare(
        &postgres,
        "get_batch",
        r"
        SELECT calls.id, calls.audio_file, calls.system_id, calls.talkgroup_id
        FROM calls
            WHERE calls.deleted = 't'
        LIMIT $1::INTEGER
    ",
    )
    .await;
    let del_sources = prepare(
        &postgres,
        "delete_sources",
        r"DELETE FROM sources WHERE call_id = ANY($1)",
    )
    .await;
    let del_transcripts = prepare(
        &postgres,
        "delete_transcripts",
        "DELETE FROM transcripts WHERE call_id = ANY($1)",
    )
    .await;
    let delete_stmt = prepare(
        &postgres,
        "delete_calls",
        r"DELETE FROM calls WHERE id = ANY($1)",
    )
    .await;

    tracing::info!(chunk_size = CHUNK_SIZE, bucket = %s3_bucket, "pruning soft-deleted calls");

    let mut batches = 0u64;
    let mut calls_pruned = 0u64;

    loop {
        let rows = match postgres.query(&get_batch_stmt, &[&CHUNK_SIZE]).await {
            Ok(rows) => rows,
            Err(e) => {
                tracing::error!(error = %e, "failed to fetch calls to prune");
                std::process::exit(1);
            }
        };

        if rows.is_empty() {
            tracing::debug!("no soft-deleted calls left to prune");
            break;
        }

        batches += 1;
        let batch = batches;
        let rows = rows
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

        tracing::debug!(batch, calls = rows.len(), "fetched batch of calls to prune");

        let request = DeleteObjectsRequest {
            bucket: s3_bucket.clone(),
            delete: Delete {
                objects: rows
                    .iter()
                    .map(|call| ObjectIdentifier {
                        key: call.audio_file.clone(),
                        ..Default::default()
                    })
                    .collect(),
                ..Default::default()
            },
            ..Default::default()
        };

        let out = {
            let mut attempt = 1;
            loop {
                match s3_client.delete_objects(request.clone()).await {
                    Ok(out) => break out,
                    Err(e) if attempt < S3_ATTEMPTS => {
                        tracing::warn!(
                            batch,
                            attempt,
                            attempts = S3_ATTEMPTS,
                            error = %e,
                            "S3 delete failed; retrying"
                        );
                        attempt += 1;
                        tokio::time::sleep(S3_RETRY_DELAY).await;
                    }
                    Err(e) => {
                        tracing::error!(batch, error = %e, "failed to delete audio files from S3");
                        std::process::exit(1);
                    }
                }
            }
        };

        let deleted = out.deleted.as_ref().map_or(0, Vec::len);
        tracing::debug!(
            batch,
            requested = rows.len(),
            deleted,
            "deleted audio files from S3"
        );

        if let Some(errors) = out.errors.filter(|errors| !errors.is_empty()) {
            let first = errors.first().expect("non-empty errors");
            tracing::error!(
                batch,
                failed = errors.len(),
                key = first.key.as_deref().unwrap_or(""),
                code = first.code.as_deref().unwrap_or(""),
                message = first.message.as_deref().unwrap_or(""),
                "S3 failed to delete some audio files; leaving database rows intact for the next run"
            );
            std::process::exit(1);
        }

        let del_ids: Vec<String> = rows.iter().map(|r| r.id.clone()).collect();
        let sources = postgres
            .execute(&del_sources, &[&del_ids])
            .await
            .unwrap_or_else(|e| {
                tracing::error!(batch, error = %e, "failed to delete sources");
                std::process::exit(1);
            });
        let transcripts = postgres
            .execute(&del_transcripts, &[&del_ids])
            .await
            .unwrap_or_else(|e| {
                tracing::error!(batch, error = %e, "failed to delete transcripts");
                std::process::exit(1);
            });
        let deleted_calls = postgres
            .execute(&delete_stmt, &[&del_ids])
            .await
            .unwrap_or_else(|e| {
                tracing::error!(batch, error = %e, "failed to delete calls");
                std::process::exit(1);
            });
        calls_pruned += deleted_calls;

        tracing::info!(
            batch,
            calls = deleted_calls,
            sources,
            transcripts,
            calls_pruned,
            "pruned batch"
        );

        if rows.len() < CHUNK_SIZE as usize {
            break;
        }

        tracing::debug!(
            batch,
            seconds = BATCH_DELAY.as_secs(),
            "sleeping before next batch"
        );
        tokio::time::sleep(BATCH_DELAY).await;
    }

    tracing::info!(
        batches,
        calls = calls_pruned,
        elapsed_secs = started.elapsed().as_secs_f64(),
        "prune-calls complete"
    );
}

/// Read a required environment variable, logging and exiting when it is absent.
fn required_env(name: &'static str) -> String {
    env::var(name).unwrap_or_else(|_| {
        tracing::error!(variable = name, "missing required environment variable");
        std::process::exit(1);
    })
}

/// Prepare a statement, logging and exiting on failure.
async fn prepare(postgres: &Client, name: &'static str, sql: &str) -> Statement {
    postgres.prepare(sql).await.unwrap_or_else(|e| {
        tracing::error!(statement = name, error = %e, "failed to prepare statement");
        std::process::exit(1);
    })
}

