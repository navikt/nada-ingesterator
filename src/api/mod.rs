pub mod handlers;
pub mod router;

use crate::crd::ingesterator::{Ingest, IngestSpec};
use crate::id::ShortID;
use crate::kubernetes::KubernetesClient;
use k8s_openapi::api::core::v1::Secret;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;
use serde::Deserialize;
use std::collections::BTreeMap;
use strum::Display;
use crate::naisapi::NaisApiClient;

#[derive(Clone)]
pub struct ApiServerState {
    pub kubernetes_client: KubernetesClient,
    #[allow(unused)]
    pub nais_api_client: NaisApiClient,
    pub namespace: String,
}

#[derive(Deserialize, Display)]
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

impl ReplicationSetupRequest {
    fn make_ingest(&self, namespace: impl AsRef<str>) -> Ingest {
        let name = ShortID::new(&self.postgres_name, &self.namespace);

        Ingest {
            metadata: ObjectMeta {
                name: Some(name.to_string()),
                namespace: Some(namespace.as_ref().to_string()),
                ..Default::default()
            },
            spec: IngestSpec {
                environment: self.cluster.to_string(),
                team: self.namespace.clone(),
                postgres_name: self.postgres_name.clone(),
                postgres_database: self.postgres_database.clone(),
                secret_ref: name.to_string(),
            },
            status: None,
        }
    }

    fn make_secret(&self, namespace: impl AsRef<str>) -> Secret {
        let name = ShortID::new(&self.postgres_name, &self.namespace);

        let mut variables = BTreeMap::new();

        variables.insert("INGEST_DB_USERNAME".into(), self.postgres_username.clone());
        variables.insert("INGEST_DB_PASSWORD".into(), self.postgres_password.clone());

        Secret {
            metadata: ObjectMeta {
                name: Some(name.to_string()),
                namespace: Some(namespace.as_ref().to_string()),
                ..Default::default()
            },
            string_data: Some(variables),
            ..Default::default()
        }
    }
}
