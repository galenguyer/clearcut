use chrono::{DateTime, Utc};
use deadpool_postgres::{Pool, PoolError};
use serde::Serialize;
use std::sync::Arc;

#[derive(Debug, Default, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Talkgroup {
    pub id: i32,
    #[serde(skip_serializing)]
    pub system_id: String,
    pub name: String,
    pub description: String,
    pub tag: String,
    pub category: String,
    pub mode: String,
    pub transcribe: bool,
    pub last_seen: Option<DateTime<Utc>>,
    #[serde(skip_serializing)]
    pub prompt: Option<String>,
    #[serde(skip_serializing)]
    pub hidden: bool,
}

impl Talkgroup {
    pub fn load_from_file(file_name: &str, system_id: &str) -> Vec<Talkgroup> {
        let mut talkgroups = Vec::new();
        let mut rdr = csv::Reader::from_path(file_name).unwrap();

        for record in rdr.records().flatten() {
            let talkgroup = Talkgroup {
                system_id: system_id.to_string(),
                id: record[0].parse::<i32>().unwrap(),
                // Column 1 is the Hex ID
                name: record[2].to_string(),
                mode: record[3].to_string(),
                description: record[4].to_string(),
                tag: record[5].to_string(),
                category: record[6].to_string(),
                transcribe: false,
                last_seen: None,
                prompt: None,
                hidden: false,
            };
            talkgroups.push(talkgroup);
        }

        talkgroups
    }

    pub async fn get(
        system_id: &str,
        talkgroup_id: i32,
        pool: &Arc<Pool>,
    ) -> Result<Talkgroup, PoolError> {
        let postgres = pool.get().await.unwrap();

        let stmt = postgres
            .prepare(
                r"
                SELECT system_id, talkgroups.id, talkgroups.name, talkgroups.description, tag, category, mode,
                transcribe, prompt, systems.default_prompt, last_seen, hidden
                    FROM talkgroups
                    INNER JOIN systems
                        ON talkgroups.system_id = systems.id
                    WHERE system_id = $1 AND talkgroups.id = $2",
            )
            .await?;
        let row = postgres
            .query_one(&stmt, &[&system_id, &talkgroup_id])
            .await?;

        Ok(Talkgroup {
            system_id: row.get(0),
            id: row.get(1),
            name: row.get(2),
            description: row.get(3),
            tag: row.get(4),
            category: row.get(5),
            mode: row.get(6),
            transcribe: row.get(7),
            prompt: row.get::<usize, Option<String>>(8).or(row.get(9)), // If prompt is null, use default_prompt
            last_seen: row.get(10),
            hidden: row.get(11),
        })
    }

    pub async fn save(&self, pool: &Arc<Pool>) -> Result<(), PoolError> {
        let postgres = pool.get().await.unwrap();

        let stmt = postgres
            .prepare(
                r"INSERT INTO talkgroups (system_id, id, name, description, tag, category, mode, transcribe, prompt)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9) ON CONFLICT (system_id, id) DO
            UPDATE
            SET name = $3, description = $4, tag = $5, category = $6, mode = $7, transcribe = $8, prompt = $9"
            )
            .await?;
        postgres
            .execute(
                &stmt,
                &[
                    &self.system_id,
                    &self.id,
                    &self.name,
                    &self.description,
                    &self.tag,
                    &self.category,
                    &self.mode,
                    &self.transcribe,
                    &self.prompt,
                ],
            )
            .await?;

        Ok(())
    }

    pub async fn list(
        system_id: &str,
        active_only: bool,
        pool: &Arc<Pool>,
    ) -> Result<Vec<Talkgroup>, PoolError> {
        let postgres = pool.get().await.unwrap();
        let mut talkgroups = Vec::new();

        let stmt = if active_only {
            postgres
                .prepare(
                    r"
                    SELECT id, name, description, category, transcribe, last_seen
                        FROM talkgroups
                    WHERE system_id = $1
                        AND last_seen > now() - interval '1 day'
                        AND hidden = 'f'
                    ORDER BY name ASC
                    ",
                )
                .await?
        } else {
            postgres
                .prepare(
                    r"
                    SELECT id, name, description, category, transcribe, last_seen
                        FROM talkgroups
                    WHERE system_id = $1
                        AND hidden = 'f'
                    ORDER BY name ASC
                    ",
                )
                .await?
        };

        let rows = postgres.query(&stmt, &[&system_id]).await?;

        for row in rows {
            let talkgroup = Talkgroup {
                system_id: system_id.to_string(),
                id: row.get(0),
                name: row.get(1),
                description: row.get(2),
                category: row.get(3),
                transcribe: row.get(4),
                last_seen: row.get(5),
                ..Default::default()
            };
            talkgroups.push(talkgroup);
        }
        Ok(talkgroups)
    }
}
