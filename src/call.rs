use bytes::Bytes;
use deadpool_postgres::{Pool, PoolError};
use rust_decimal::prelude::FromPrimitive;
use rust_decimal::Decimal;
use std::sync::Arc;

use rusoto_core::ByteStream;
use rusoto_core::RusotoError;
use rusoto_s3::PutObjectError;
use rusoto_s3::PutObjectRequest;
use rusoto_s3::S3Client;
use rusoto_s3::S3;

#[derive(Debug, Default)]
pub struct Call {
    pub system_id: String,
    pub talkgroup: i32,
    pub start_time: i64,
    pub end_time: i64,
    pub audio_file: String,
    pub transcript: Option<u64>,
    pub audio_data: Bytes,
}

impl Call {
    pub async fn save(&self, pool: &Arc<Pool>) -> Result<(), PoolError> {
        let postgres = pool.get().await.unwrap();

        let stmt = postgres
            .prepare(
                r"INSERT INTO calls (system_id, talkgroup_id, start_time, end_time, audio_file, transcript)
            VALUES ($1, $2, $3, $4, $5, $6::NUMERIC) ON CONFLICT (system_id, talkgroup_id, start_time) DO
            UPDATE
            SET end_time = $4, audio_file = $5, transcript = $6;"
            )
            .await?;
        let t_id = match self.transcript {
            Some(transcript) => {
                Some(Decimal::from_u64(transcript).unwrap().clone())
            }
            None => None::<Decimal>,
        };
        postgres
            .execute(
                &stmt,
                &[
                    &self.system_id,
                    &self.talkgroup,
                    &self.start_time,
                    &self.end_time,
                    &self.audio_file,
                    &t_id,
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
            bucket: String::from("radio"),
            key: self.audio_file.clone(),
            body: Some(ByteStream::from(self.audio_data.to_vec())),
            acl: Some(String::from("public-read")),
            ..Default::default()
        };

        let _obj = s3_client.put_object(request).await?;

        Ok(())
    }
}
