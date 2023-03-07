use axum::extract::Query;
use axum::response::IntoResponse;
use axum::Extension;
use deadpool_postgres::Pool;
use serde_json::json;
use std::collections::HashMap;
use std::sync::Arc;

pub async fn list(
    Query(params): Query<HashMap<String, String>>,
    Extension(pool): Extension<Arc<Pool>>,
) -> impl IntoResponse {
    let system = params.get("system");
    if let Some(system) = system {
        let systems = clearcut::Talkgroup::list(system, &pool).await.unwrap();
        axum::response::Json(json!(systems))
    } else {
        axum::response::Json(json!("No system provided"))
    }
}
