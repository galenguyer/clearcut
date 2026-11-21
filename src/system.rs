use deadpool_postgres::{Pool, PoolError};
use serde::Serialize;
use std::net::IpAddr;
use std::sync::Arc;

#[derive(Debug, Default, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct System {
    pub id: String,
    pub name: String,
    pub description: String,
    pub default_prompt: Option<String>,
    #[serde(skip_serializing)]
    pub hidden: bool,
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
            default_prompt: None,
            hidden: false,
        }
    }

    pub async fn from_api_key(
        api_key: &str,
        client_ip: Option<IpAddr>,
        pool: &Arc<Pool>,
    ) -> Result<Self, PoolError> {
        let postgres = pool.get().await.unwrap();
        let stmt = postgres
            .prepare(
                r"WITH used AS (
                    UPDATE api_keys
                    SET last_used_at = now() AT TIME ZONE 'UTC', last_used_ip = $2
                    WHERE api_key = $1
                    RETURNING system_id
                )
                SELECT s.id, s.name, s.description, s.default_prompt, s.hidden
                FROM systems s JOIN used ON s.id = used.system_id",
            )
            .await?;
        let last_used_ip = client_ip.map(|ip| ip.to_string());
        let row = postgres
            .query_one(&stmt, &[&api_key, &last_used_ip])
            .await?;
        Ok(System {
            id: row.get(0),
            name: row.get(1),
            description: row.get(2),
            default_prompt: row.get(3),
            hidden: row.get(4),
        })
    }

    pub async fn save(&self, pool: &Arc<Pool>) -> Result<(), PoolError> {
        let postgres = pool.get().await.unwrap();
        let stmt = postgres
            .prepare(
                r"INSERT INTO systems (id, name, description, default_prompt)
                VALUES ($1, $2, $3, $4) ON CONFLICT (id) DO
                UPDATE
                SET name = $2, description = $3, default_prompt = $4",
            )
            .await?;
        postgres
            .execute(
                &stmt,
                &[
                    &self.id,
                    &self.name,
                    &self.description,
                    &self.default_prompt,
                ],
            )
            .await?;
        Ok(())
    }

    pub async fn list(pool: &Arc<Pool>) -> Result<Vec<System>, PoolError> {
        let postgres = pool.get().await.unwrap();
        let mut systems = Vec::new();

        let stmt = postgres
            .prepare(r"SELECT id, name, description, hidden FROM systems WHERE hidden = 'f'")
            .await?;
        let rows = postgres.query(&stmt, &[]).await?;

        for row in rows {
            let system = System {
                id: row.get(0),
                name: row.get(1),
                description: row.get(2),
                hidden: row.get(3),
                ..Default::default()
            };
            systems.push(system);
        }
        Ok(systems)
    }

    pub async fn get(id: &str, pool: &Arc<Pool>) -> Result<System, PoolError> {
        let postgres = pool.get().await.unwrap();

        let stmt = postgres
            .prepare(r"SELECT id, name, description, hidden FROM systems WHERE id = $1")
            .await?;
        let row = postgres.query_one(&stmt, &[&id]).await?;

        let system = System {
            id: row.get(0),
            name: row.get(1),
            description: row.get(2),
            hidden: row.get(3),
            ..Default::default()
        };
        Ok(system)
    }
}
