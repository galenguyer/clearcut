use axum::extract::Query;
use axum::response::IntoResponse;
use axum::response::Json;
use axum::Extension;
use clearcut::extractors::ClientIp;
use deadpool_postgres::Pool;
use serde_json::json;
use std::collections::HashMap;
use std::sync::Arc;

pub async fn list(
    Query(params): Query<HashMap<String, String>>,
    Extension(pool): Extension<Arc<Pool>>,
    ClientIp(client_ip): ClientIp,
) -> impl IntoResponse {
    let system = params.get("system");
    if system.is_none() {
        return Json(json!("No system provided"));
    }
    let talkgroup = params.get("talkgroup").map(|s| s.parse::<i32>().unwrap());
    if talkgroup.is_none() {
        return Json(json!("No talkgroup provided"));
    }
    let system = system.unwrap();
    let talkgroup = talkgroup.unwrap();

    tracing::debug!(
        ip = client_ip.unwrap().to_string(),
        system = system,
        talkgroup = talkgroup,
        "list calls"
    );

    let calls = clearcut::Call::list(system, talkgroup, &pool).await;

    Json(json!(calls))
}
