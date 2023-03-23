use axum::extract::Query;
use axum::response::IntoResponse;
use axum::Extension;
use clearcut::extractors::ClientIp;
use clearcut::Talkgroup;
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
    let active_only = params
        .get("active")
        .map(|s| s.to_lowercase() == "true")
        .unwrap_or(false);

    if let Some(system) = system {
        tracing::debug!(
            ip = client_ip.unwrap().to_string(),
            system = system,
            active = active_only,
            "list talkgroups"
        );
        let systems = Talkgroup::list(system, active_only, &pool).await.unwrap();
        axum::response::Json(json!(systems))
    } else {
        axum::response::Json(json!("No system provided"))
    }
}
