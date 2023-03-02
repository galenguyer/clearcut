use deadpool_postgres::{Pool, PoolError};
use rand::prelude::*;
use std::sync::Arc;

#[derive(Debug, Default, Clone)]
pub struct System {
    pub id: String,
    pub name: String,
    pub description: String,
    pub api_key: String,
    pub default_prompt: Option<String>,
}

impl System {
    /// Creates a new System with the given ID, name, and description.
    ///
    /// # Examples
    /// ```
    /// # use clearcut::system::System;
    /// let system = System::new("id", "name", "description");
    /// ```
    pub fn new(id: &str, name: &str, description: &str) -> Self {
        System {
            id: id.to_string(),
            name: name.to_string(),
            description: description.to_string(),
            api_key: {
                let mut rng = rand::thread_rng();
                let mut key = [0u8; 24];
                rng.fill_bytes(&mut key);
                bs58::encode(key).into_string()
            },
            default_prompt: None,
        }
    }

    pub async fn from_api_key(api_key: &str, pool: &Arc<Pool>) -> Result<Self, PoolError> {
        let postgres = pool.get().await.unwrap();
        let stmt = postgres
            .prepare("SELECT id, name, description, api_key, default_prompt FROM systems WHERE api_key = $1")
            .await?;
        let row = postgres.query_one(&stmt, &[&api_key]).await?;
        Ok(System {
            id: row.get(0),
            name: row.get(1),
            description: row.get(2),
            api_key: row.get(3),
            default_prompt: row.get(4),
        })
    }

    pub async fn save(&self, pool: &Arc<Pool>) -> Result<(), PoolError> {
        let postgres = pool.get().await.unwrap();
        let stmt = postgres
            .prepare(
                r"INSERT INTO systems (id, name, description, api_key, default_prompt)
                VALUES ($1, $2, $3, $4, $5) ON CONFLICT (id) DO
                UPDATE
                SET name = $2, description = $3, api_key = $4, default_prompt = $5",
            )
            .await?;
        postgres
            .execute(
                &stmt,
                &[
                    &self.id,
                    &self.name,
                    &self.description,
                    &self.api_key,
                    &self.default_prompt,
                ],
            )
            .await?;
        Ok(())
    }
}
