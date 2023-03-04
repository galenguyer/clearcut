use axum::Extension;
use axum::response::IntoResponse;
use std::collections::HashMap;
use axum::extract::Query;
use std::sync::Arc;
use deadpool_postgres::Pool;
use serde_json::json;

pub async fn list(Query(params): Query<HashMap<String, String>>, Extension(pool): Extension<Arc<Pool>>) -> impl IntoResponse {
    let system = params.get("system");
    if let Some(system) = system  {
        let systems = clearcut::Talkgroup::list(system, &pool).await.unwrap();
        axum::response::Json(json!(systems))
    } else {
        axum::response::Json(json!("No system provided"))
    }
}
