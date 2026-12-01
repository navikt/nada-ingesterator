pub mod handlers;
pub mod router;

use crate::id::ShortID;
use k8s_openapi::api::core::v1::Secret;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;
use serde::Deserialize;
use std::collections::BTreeMap;

#[derive(Deserialize)]
pub enum Cluster {
    #[serde(rename = "dev-fss")]
    DevFss,
    #[serde(rename = "prod-fss")]
    ProdFss,
    #[serde(rename = "dev-gcp")]
    DevGcp,
    #[serde(rename = "prod-gcp")]
    ProdGcp,
}

#[derive(Deserialize)]
pub struct ReplicationSetupRequest {
    cluster: Cluster,
    namespace: String, // Nais team name
    postgres_name: String,
    postgres_database: String, // usually "app"
    postgres_username: String,
    postgres_password: String,
    // x509_ca_certificate: String,
    // x509_private_key: String,
    // x509_client_certificate: String,
}

/// TODO: this should be the api request handler
fn setup_replication(request: ReplicationSetupRequest) {
    let secret = make_secret(&request);
}

fn make_secret(request: &ReplicationSetupRequest) -> Secret {
    const DESTINATION_NAMESPACE: &str = "kimtore";

    let name = ShortID::new(&request.postgres_name, &request.namespace);

    let mut variables = BTreeMap::new();

    variables.insert(
        "INGEST_DB_USERNAME".into(),
        request.postgres_username.clone(),
    );
    variables.insert(
        "INGEST_DB_PASSWORD".into(),
        request.postgres_password.clone(),
    );

    Secret {
        metadata: ObjectMeta {
            name: Some(name.to_string()),
            namespace: Some(DESTINATION_NAMESPACE.to_string()),
            ..Default::default()
        },
        string_data: Some(variables),
        ..Default::default()
    }
}
