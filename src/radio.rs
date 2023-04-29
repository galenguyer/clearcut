use std::sync::Arc;

use chrono::{DateTime, Utc};
use deadpool_postgres::{Pool, PoolError};
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize, Debug)]
#[serde(rename_all(serialize = "camelCase"))]
pub struct RadioEvent {
    pub system: String,
    pub radio_id: i32,
    pub event_type: String,
    pub timestamp: DateTime<Utc>,
    pub talkgroup: Option<i32>,
}

impl RadioEvent {
    pub async fn save(&self, pool: &Arc<Pool>) -> Result<(), PoolError> {
        let postgres = pool.get().await.unwrap();

        let stmt = postgres
            .prepare(
                r"
            INSERT INTO radio_events (system_id, radio_id, event_type, talkgroup_id)
                VALUES ($1, $2, $3, $4)
                ",
            )
            .await?;
        let _row = postgres
            .execute(
                &stmt,
                &[
                    &self.system,
                    &self.radio_id,
                    &self.event_type,
                    &self.talkgroup
                ],
            )
            .await?;

        Ok(())
    }
}
