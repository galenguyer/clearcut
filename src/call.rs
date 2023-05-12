use bytes::Bytes;
use deadpool_postgres::{Pool, PoolError};
use rusoto_s3::GetObjectError;
use rusoto_s3::GetObjectRequest;
use serde::{Deserialize, Serialize};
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
    pub id: String,
    pub system_id: String,
    pub talkgroup: i32,
    pub start_time: i64,
    pub end_time: i64,
    pub frequency: Option<i64>,
    pub emergency: bool,
    pub audio_file: String,
    pub transcript: Option<Transcript>,
    #[serde(skip)]
    pub audio_data: Bytes,
    pub source_list: Vec<Source>,
    pub frequency_list: Vec<Frequency>,
}

#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(rename_all(serialize = "camelCase"))]
pub struct Source {
    #[serde(rename(deserialize = "src"))]
    pub source: i32,
    pub time: i64,
    #[serde(rename(deserialize = "pos"))]
    pub position: f64,
    pub emergency: i32,
    pub signal_system: String,
    pub tag: String,
}

#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(rename_all(serialize = "camelCase"))]
pub struct Frequency {
    #[serde(rename(deserialize = "freq"))]
    pub frequency: i64,
    pub time: i64,
    #[serde(rename(deserialize = "pos"))]
    pub position: f64,
    #[serde(rename(deserialize = "len"))]
    pub length: f64,
    pub error_count: i32,
    pub spike_count: i32,
}

impl Call {
    pub async fn save(&self, pool: &Arc<Pool>) -> Result<bool, PoolError> {
        let mut postgres = pool.get().await.unwrap();
        let trans = postgres.transaction().await?;

        let stmt = trans
            .prepare(
                r"
            INSERT INTO calls (id, system_id, talkgroup_id, start_time, end_time, audio_file, frequency, emergency)
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
            ON CONFLICT (system_id, talkgroup_id, start_time) DO UPDATE
                SET end_time = $5, audio_file = $6, frequency = $7, emergency = $8
            RETURNING id;",
            )
            .await?;
        let row = trans
            .query_one(
                &stmt,
                &[
                    &self.id,
                    &self.system_id,
                    &self.talkgroup,
                    &self.start_time,
                    &self.end_time,
                    &self.audio_file,
                    &self.frequency,
                    &self.emergency,
                ],
            )
            .await?;
        let call_id: String = row.get(0);

        let stmt = trans
            .prepare(
                r"
            INSERT INTO sources (call_id, src, time, pos, emergency, signal_system, tag)
                VALUES ($1, $2, $3, $4, $5, $6, $7)
            ON CONFLICT (call_id, src, time) DO UPDATE
                SET pos = $4, emergency = $5, signal_system = $6, tag = $7;
            ",
            )
            .await?;
        for source in &self.source_list {
            trans
                .execute(
                    &stmt,
                    &[
                        &call_id,
                        &source.source,
                        &source.time,
                        &source.position,
                        &source.emergency,
                        &source.signal_system,
                        &source.tag,
                    ],
                )
                .await?;
        }

        let stmt = trans
            .prepare(
                r"
            INSERT INTO frequencies (call_id, frequency, time, pos, len, error_count, spike_count)
                VALUES ($1, $2, $3, $4, $5, $6, $7)
            ON CONFLICT (call_id, frequency, time) DO UPDATE
                SET pos = $4, len = $5, error_count = $6, spike_count = $7;
            ",
            )
            .await?;
        for frequency in &self.frequency_list {
            trans
                .execute(
                    &stmt,
                    &[
                        &call_id,
                        &frequency.frequency,
                        &frequency.time,
                        &frequency.position,
                        &frequency.length,
                        &frequency.error_count,
                        &frequency.spike_count,
                    ],
                )
                .await?;
        }

        trans.commit().await?;
        Ok(self.id == call_id)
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
            // acl: Some(String::from("public-read")),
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

    pub async fn list(
        system_id: &str,
        talkgroups: &[i32],
        before_ts: &Option<i64>,
        after_ts: &Option<i64>,
        pool: &Arc<Pool>,
    ) -> Vec<Call> {
        let postgres = pool.get().await.unwrap();

        let stmt = postgres.prepare(r"
            WITH max AS (
                SELECT MAX(start_time) as time
                    FROM calls
                WHERE system_id = $1
                    AND talkgroup_id = ANY($2)
                    AND ($3::BIGINT IS NULL OR start_time < $3::BIGINT)
            ), min AS (
                SELECT MIN(start_time) as time
                    FROM calls
                WHERE system_id = $1
                    AND talkgroup_id = ANY($2)
                    AND
                    (
                        (
                            $4::BIGINT IS NULL AND start_time > (
                                SELECT time FROM max
                            ) - EXTRACT(EPOCH FROM '1 hour'::INTERVAL)::BIGINT
                        ) OR (
                            $4::BIGINT IS NOT NULL AND start_time >= GREATEST(
                                $4::BIGINT,
                                (SELECT time FROM max) - EXTRACT(EPOCH FROM '1 day'::INTERVAL)::BIGINT
                            )
                        )
                    )
            )
            SELECT calls.id, calls.talkgroup_id, calls.audio_file, calls.start_time, calls.end_time,
                    calls.frequency, calls.emergency, transcripts.text, transcripts.parts
                FROM calls
            LEFT OUTER JOIN transcripts
                ON calls.id = transcripts.call_id
            WHERE system_id = $1
                AND talkgroup_id = ANY($2)
                AND start_time <= (SELECT time FROM max)
                AND start_time >= (SELECT time FROM min)
                AND calls.deleted = 'f'
            ORDER BY calls.start_time DESC
        ").await.unwrap();
        let rows = postgres
            .query(&stmt, &[&system_id, &talkgroups, &before_ts, &after_ts])
            .await
            .unwrap();

        let mut calls: Vec<Call> = rows
            .iter()
            .map(|row| Call {
                id: row.get::<usize, String>(0).parse().unwrap(),
                system_id: system_id.to_string(),
                talkgroup: row.get(1),
                audio_file: row.get(2),
                start_time: row.get(3),
                end_time: row.get(4),
                frequency: row.get(5),
                emergency: row.get(6),
                transcript: row.get::<usize, Option<String>>(7).map(|text| Transcript {
                    call_id: row.get::<usize, String>(0).parse().unwrap(),
                    audio_file: row.get(2),
                    text,
                    parts: row.get::<usize, Json<Vec<TranscriptPart>>>(8).0,
                }),
                audio_data: Bytes::new(),
                source_list: Vec::new(),
                frequency_list: Vec::new(),
            })
            .collect();

        let call_ids = calls.iter().map(|call| call.id.clone()).collect::<Vec<String>>();

        // TODO: sources and frequencies need to be updated to use the above query style
        let stmt = postgres
            .prepare(
                r"
                SELECT calls.id, sources.src, sources.time, sources.pos, sources.emergency, sources.signal_system, sources.tag
                    FROM calls
                LEFT OUTER JOIN sources
                    ON calls.id = sources.call_id
                WHERE calls.id = ANY($1)
                ORDER BY calls.start_time DESC",
            )
            .await
            .unwrap();
        let rows = postgres
            .query(&stmt, &[&call_ids])
            .await
            .unwrap();

        for row in rows {
            let call_id: String = row.get(0);
            let src: Option<i32> = row.get(1);
            if src.is_none() {
                continue;
            }
            if let Some(call) = calls.iter_mut().find(|call| call.id == call_id) {
                call.source_list.push(Source {
                    source: row.get(1),
                    time: row.get(2),
                    position: row.get(3),
                    emergency: row.get(4),
                    signal_system: row.get(5),
                    tag: row.get(6),
                });
            }
        }

        let stmt = postgres
            .prepare(
                r"
                SELECT calls.id, frequencies.frequency, frequencies.time, frequencies.pos, frequencies.len,
                        frequencies.error_count, frequencies.spike_count
                    FROM calls
                LEFT OUTER JOIN frequencies
                    ON calls.id = frequencies.call_id
                WHERE calls.id = ANY($1)
                ORDER BY calls.start_time DESC",
            )
            .await
            .unwrap();
        let rows = postgres
            .query(&stmt, &[&call_ids])
            .await
            .unwrap();

        for row in rows {
            let call_id: String = row.get(0);
            let freq: Option<i64> = row.get(1);
            if freq.is_none() {
                continue;
            }
            if let Some(call) = calls.iter_mut().find(|call| call.id == call_id) {
                call.frequency_list.push(Frequency {
                    frequency: row.get(1),
                    time: row.get(2),
                    position: row.get(3),
                    length: row.get(4),
                    error_count: row.get(5),
                    spike_count: row.get(6),
                });
            }
        }

        calls
    }

    pub async fn get(call_id: &str, pool: &Arc<Pool>) -> Option<Call> {
        let postgres = pool.get().await.unwrap();

        let stmt = postgres
            .prepare(
                r"
                SELECT calls.id, calls.system_id, calls.talkgroup_id, calls.audio_file, calls.start_time, calls.end_time,
                        calls.frequency, calls.emergency, transcripts.text, transcripts.parts
                    FROM calls
                LEFT OUTER JOIN transcripts
                    ON calls.id = transcripts.call_id
                WHERE calls.id = $1
                    AND calls.deleted = 'f'
                "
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
                frequency: row.get(6),
                emergency: row.get(7),
                transcript: row.get::<usize, Option<String>>(8).map(|text| Transcript {
                    call_id: row.get::<usize, String>(0).parse().unwrap(),
                    audio_file: row.get(3),
                    text,
                    parts: row.get::<usize, Json<Vec<TranscriptPart>>>(9).0,
                }),
                audio_data: Bytes::new(),
                source_list: Vec::new(),
                frequency_list: Vec::new(),
            }),
            Err(_) => None,
        }
    }

    pub async fn delete(self: Call, pool: &Arc<Pool>) -> Result<(), PoolError> {
        let mut postgres = pool.get().await.unwrap();
        let trans = postgres.transaction().await.unwrap();

        let stmt = trans.prepare(r"UPDATE calls SET deleted = 't' WHERE id = $1").await.unwrap();
        trans.execute(&stmt, &[&self.id]).await?;

        Ok(())
    }
}

pub async fn find_similiar(
    call: &Call,
    pool: &Arc<Pool>,
) -> Vec<Call> {
    let postgres = pool.get().await.unwrap();

    let stmt = postgres.prepare(r"
        SELECT calls.id, calls.talkgroup_id, calls.audio_file, calls.start_time, calls.end_time,
                calls.frequency, calls.emergency
            FROM calls
        WHERE system_id = $1
            AND talkgroup_id = $2
            AND start_time >= ($3::BIGINT - 120)
            AND end_time <= ($3::BIGINT + 120)
            AND deleted = 'f'
        ORDER BY calls.start_time DESC
    ").await.unwrap();
    let rows = postgres
        .query(&stmt, &[&call.system_id, &call.talkgroup, &call.start_time])
        .await
        .unwrap();

    let calls: Vec<Call> = rows
        .iter()
        .map(|row| Call {
            id: row.get::<usize, String>(0).parse().unwrap(),
            system_id: call.system_id.clone(),
            talkgroup: row.get(1),
            audio_file: row.get(2),
            start_time: row.get(3),
            end_time: row.get(4),
            frequency: row.get(5),
            emergency: row.get(6),
            transcript: None,
            audio_data: Bytes::new(),
            source_list: Vec::new(),
            frequency_list: Vec::new(),
        })
        .collect();
    calls
}

