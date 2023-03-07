use bytes::Bytes;
use deadpool_postgres::{Pool, PoolError};
use std::sync::Arc;

use rusoto_core::ByteStream;
use rusoto_core::RusotoError;
use rusoto_s3::PutObjectError;
use rusoto_s3::PutObjectRequest;
use rusoto_s3::S3Client;
use rusoto_s3::S3;

#[derive(Debug, Default)]
pub struct Call {
    pub id: u64,
    pub system_id: String,
    pub talkgroup: i32,
    pub start_time: i64,
    pub end_time: i64,
    pub audio_file: String,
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
            SET end_time = $5, audio_file = $6;"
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
            acl: Some(String::from("public-read")),
            ..Default::default()
        };

        let _obj = s3_client.put_object(request).await?;

        Ok(())
    }
}
