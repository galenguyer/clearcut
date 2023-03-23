use bytes::Bytes;
use deadpool_postgres::{Pool, PoolError};
use rusoto_s3::GetObjectError;
use rusoto_s3::GetObjectRequest;
use serde::Serialize;
use std::sync::Arc;
use tokio::io::AsyncReadExt;
use tokio_postgres::types::Json;

use rusoto_core::ByteStream;
use rusoto_core::RusotoError;
use rusoto_s3::PutObjectError;
use rusoto_s3::PutObjectRequest;
use rusoto_s3::S3Client;
use rusoto_s3::S3;

use crate::transcribe::Transcript;
use crate::transcribe::TranscriptPart;

#[derive(Debug, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Call {
    pub id: u64,
    pub system_id: String,
    pub talkgroup: i32,
    pub start_time: i64,
    pub end_time: i64,
    pub audio_file: String,
    pub transcript: Option<Transcript>,
    #[serde(skip)]
    pub audio_data: Bytes,
}

impl Call {
    pub async fn save(&self, pool: &Arc<Pool>) -> Result<(), PoolError> {
        let postgres = pool.get().await.unwrap();

        let stmt = postgres
            .prepare(
                r"INSERT INTO calls (id, system_id, talkgroup_id, start_time, end_time, audio_file)
            VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT (system_id, talkgroup_id, start_time) DO
            UPDATE
            SET end_time = $5, audio_file = $6;",
            )
            .await?;
        postgres
            .execute(
                &stmt,
                &[
                    &self.id.to_string(),
                    &self.system_id,
                    &self.talkgroup,
                    &self.start_time,
                    &self.end_time,
                    &self.audio_file,
                ],
            )
            .await?;

        Ok(())
    }

    pub async fn upload(
        &self,
        s3_client: &Arc<S3Client>,
    ) -> Result<(), RusotoError<PutObjectError>> {
        let request = PutObjectRequest {
            bucket: std::env::var("S3_BUCKET").unwrap_or(String::from("clearcut")),
            key: self.audio_file.clone(),
            body: Some(ByteStream::from(self.audio_data.to_vec())),
            content_type: Some(
                new_mime_guess::from_path(&self.audio_file)
                    .first_or_octet_stream()
                    .to_string(),
            ),
            acl: Some(String::from("public-read")),
            expires: None,
            ..Default::default()
        };

        let _obj = s3_client.put_object(request).await?;

        Ok(())
    }

    pub async fn download(
        &self,
        s3_client: &Arc<S3Client>,
    ) -> Result<Bytes, RusotoError<GetObjectError>> {
        let request = GetObjectRequest {
            bucket: std::env::var("S3_BUCKET").unwrap_or(String::from("clearcut")),
            key: self.audio_file.clone(),
            ..Default::default()
        };

        let obj = s3_client.get_object(request).await?;
        let body = obj.body.unwrap();

        let mut buf: Vec<u8> = Vec::new();
        body.into_async_read().read_to_end(&mut buf).await?;
        Ok(Bytes::copy_from_slice(&buf))
    }

    pub async fn list(system_id: &str, talkgroup_id: i32, pool: &Arc<Pool>) -> Vec<Call> {
        let postgres = pool.get().await.unwrap();

        let stmt = postgres
            .prepare(
                r"
                SELECT calls.id, calls.audio_file, calls.start_time, calls.end_time, transcripts.text, transcripts.parts
                    FROM calls
                LEFT OUTER JOIN transcripts
                    ON calls.id = transcripts.call_id
                WHERE system_id = $1 AND talkgroup_id = $2
                ORDER BY calls.start_time DESC
                LIMIT 50",
            )
            .await
            .unwrap();
        let rows = postgres
            .query(&stmt, &[&system_id, &talkgroup_id])
            .await
            .unwrap();

        rows.iter()
            .map(|row| Call {
                id: row.get::<usize, String>(0).parse().unwrap(),
                system_id: system_id.to_string(),
                talkgroup: talkgroup_id,
                audio_file: row.get(1),
                start_time: row.get(2),
                end_time: row.get(3),
                transcript: row.get::<usize, Option<String>>(4).map(|text| Transcript {
                    call_id: row.get::<usize, String>(0).parse().unwrap(),
                    audio_file: row.get(1),
                    text,
                    parts: row.get::<usize, Json<Vec<TranscriptPart>>>(5).0,
                }),
                audio_data: Bytes::new(),
            })
            .collect()
    }

    pub async fn get(call_id: &str, pool: &Arc<Pool>) -> Option<Call> {
        let postgres = pool.get().await.unwrap();

        let stmt = postgres
            .prepare(
                r"
                SELECT calls.id, calls.system_id, calls.talkgroup_id, calls.audio_file, calls.start_time, calls.end_time,
                transcripts.text, transcripts.parts
                    FROM calls
                LEFT OUTER JOIN transcripts
                    ON calls.id = transcripts.call_id
                WHERE calls.id = $1"
            )
            .await
            .unwrap();
        let rows = postgres.query_one(&stmt, &[&call_id]).await;

        match rows {
            Ok(row) => Some(Call {
                id: row.get::<usize, String>(0).parse().unwrap(),
                system_id: row.get(1),
                talkgroup: row.get(2),
                audio_file: row.get(3),
                start_time: row.get(4),
                end_time: row.get(5),
                transcript: row.get::<usize, Option<String>>(6).map(|text| Transcript {
                    call_id: row.get::<usize, String>(0).parse().unwrap(),
                    audio_file: row.get(3),
                    text,
                    parts: row.get::<usize, Json<Vec<TranscriptPart>>>(7).0,
                }),
                audio_data: Bytes::new(),
            }),
            Err(_) => None,
        }
    }
}
