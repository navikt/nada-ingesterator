use crate::api::{ApiServerState, handlers};
use axum::Router;
use axum::routing::post;

pub fn application_router<T>(state: ApiServerState) -> Router<T>
where
    T: Clone + Send + Sync + 'static,
{
    Router::new()
        .route("/api/v1/ingest", post(handlers::setup_replication))
        .with_state(state)
}
