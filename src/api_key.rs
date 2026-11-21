use chrono::{DateTime, Utc};
use deadpool_postgres::{Pool, PoolError};
use rand::prelude::*;
use serde::Serialize;
use std::sync::Arc;

#[derive(Debug, Default, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ApiKey {
    pub system_id: String,
    pub api_key: String,
    /// Set by the database on insert; `None` until the key is loaded.
    pub created_at: Option<DateTime<Utc>>,
    pub last_used_at: Option<DateTime<Utc>>,
    pub last_used_ip: Option<String>,
    pub description: Option<String>,
}

impl ApiKey {
    /// Creates a new API key for the given system.
    ///
    /// # Examples
    /// ```
    /// # use clearcut::api_key::ApiKey;
    /// let api_key = ApiKey::new("system-id", Some("Trunk Recorder"));
    /// ```
    pub fn new(system_id: &str, description: Option<&str>) -> Self {
        ApiKey {
            system_id: system_id.to_string(),
            api_key: {
                let mut rng = rand::thread_rng();
                let mut key = [0u8; 24];
                rng.fill_bytes(&mut key);
                bs58::encode(key).into_string()
            },
            created_at: None,
            last_used_at: None,
            last_used_ip: None,
            description: description.map(str::to_string),
        }
    }

    pub async fn save(&self, pool: &Arc<Pool>) -> Result<(), PoolError> {
        let postgres = pool.get().await.unwrap();
        let stmt = postgres
            .prepare(
                r"INSERT INTO api_keys (system_id, api_key, description)
                VALUES ($1, $2, $3)",
            )
            .await?;
        postgres
            .execute(&stmt, &[&self.system_id, &self.api_key, &self.description])
            .await?;
        Ok(())
    }

    pub async fn list_for_system(
        system_id: &str,
        pool: &Arc<Pool>,
    ) -> Result<Vec<ApiKey>, PoolError> {
        let postgres = pool.get().await.unwrap();
        let stmt = postgres
            .prepare(
                r"SELECT system_id, api_key, created_at, last_used_at, last_used_ip, description
                FROM api_keys
                WHERE system_id = $1
                ORDER BY created_at",
            )
            .await?;
        let rows = postgres.query(&stmt, &[&system_id]).await?;
        Ok(rows
            .into_iter()
            .map(|row| ApiKey {
                system_id: row.get(0),
                api_key: row.get(1),
                created_at: row.get(2),
                last_used_at: row.get(3),
                last_used_ip: row.get(4),
                description: row.get(5),
            })
            .collect())
    }
}
