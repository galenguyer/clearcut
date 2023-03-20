use axum::{response::IntoResponse, Extension};
use clearcut::extractors::ClientIp;
use deadpool_postgres::Pool;
use std::sync::Arc;

pub async fn list(
    Extension(pool): Extension<Arc<Pool>>,
    ClientIp(client_ip): ClientIp,
) -> impl IntoResponse {
    log::debug!("list systems: ip={}", client_ip.unwrap());

    let systems = clearcut::System::list(&pool).await.unwrap();
    axum::response::Json(systems)
}
