use crate::api::handlers;
use axum::Router;
use axum::routing::post;

pub fn application_router<T>() -> Router<T>
where
    T: Clone + Send + Sync + 'static,
{
    Router::new().route("/api/v1/ingest", post(handlers::setup_replication))
}
