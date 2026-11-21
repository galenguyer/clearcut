use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard};

type LockMap = HashMap<(String, i32), Arc<AsyncMutex<()>>>;

/// In-process lock keyed by system and talkgroup.
///
/// Dedup decisions for one talkgroup are serialized so two uploads cannot both
/// observe no candidate and then insert near-duplicate rows. Entries are kept
/// for the process lifetime; the key space is bounded by configured talkgroups.
#[derive(Default)]
pub struct DedupLocks {
    inner: Mutex<LockMap>,
}

impl DedupLocks {
    pub async fn lock(&self, system_id: &str, talkgroup: i32) -> OwnedMutexGuard<()> {
        let keyed = {
            let mut locks = self.inner.lock().unwrap();
            locks
                .entry((system_id.to_string(), talkgroup))
                .or_insert_with(|| Arc::new(AsyncMutex::new(())))
                .clone()
        };

        keyed.lock_owned().await
    }
}
