use axum::response::{Response, IntoResponse};
use axum::Extension;
use axum::extract::Query;
use clearcut::extractors::ClientIp;
use deadpool_postgres::Pool;
use std::collections::HashMap;
use std::sync::Arc;

pub async fn list(
    Extension(pool): Extension<Arc<Pool>>,
    Query(params): Query<HashMap<String, String>>,
    ClientIp(client_ip): ClientIp,
) -> Response {
    let id = params.get("id");
    if let Some(system_id) = id  {
        tracing::debug!(ip = client_ip.unwrap().to_string(), "get system {}", system_id);

        let system = clearcut::System::get(system_id, &pool).await.unwrap();
        axum::response::Json(system).into_response()
    } else {
        tracing::debug!(ip = client_ip.unwrap().to_string(), "list systems");

        let systems = clearcut::System::list(&pool).await.unwrap();
        axum::response::Json(systems).into_response()
    }
}
