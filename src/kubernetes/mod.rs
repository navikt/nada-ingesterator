use crate::generator::debezium::GeneratedResources;
use k8s_openapi::NamespaceResourceScope;
use kube::api::{DeleteParams, PostParams};
use kube::runtime::reflector::Lookup;
use kube::{Api, Client, Error, Resource};
use serde::Serialize;
use serde::de::DeserializeOwned;
use std::fmt::Debug;
use std::time::Duration;
use tokio::time::sleep;
use tracing::log::{debug, info, warn};

/// Kubernetes client with some extra snacks on top.
#[derive(Clone)]
pub struct KubernetesClient(Client);

impl KubernetesClient {
    pub async fn new() -> Result<Self, Error> {
        Client::try_default().await.map(Self)
    }

    pub fn client(&self) -> Client {
        self.0.clone()
    }

    pub async fn save_all_to_kubernetes(
        &self,
        resources: &GeneratedResources,
    ) -> Result<(), Error> {
        self.save_to_kubernetes_dyn(&resources.secret).await?;
        self.save_to_kubernetes_dyn(&resources.debezium_server)
            .await?;
        self.save_to_kubernetes_dyn(&resources.kafka_topic).await?;
        Ok(())
    }

    /// Forcefully save a resource to Kubernetes.
    ///
    /// If the object exists, it is deleted and replaced with a new resource.
    pub async fn save_to_kubernetes_dyn<T>(&self, resource: &T) -> Result<(), Error>
    where
        T: Resource<Scope = NamespaceResourceScope> + Serialize + Clone + Debug + DeserializeOwned,
        <T as kube::Resource>::DynamicType: Default,
    {
        let name = resource.name().unwrap_or_default();
        let namespace = resource.namespace().unwrap_or_default();
        let debz: Api<T> = Api::namespaced(self.0.clone(), &namespace);

        debug!("Creating X resource '{}.{}'...", namespace, name);

        if let Some(name) = resource.name() {
            // copy some existing props over to the new object
            // https://cloudnative-pg.io/docs/1.30/replication/#streaming-replication-support
            if let Some(existing_resource) = debz.get_opt(&name).await? {
                warn!(
                    "Deleting existing resource '{}'...",
                    existing_resource.name().unwrap_or_default().to_string(),
                );
                debz.delete(&name, &DeleteParams::foreground()).await?;
                sleep(Duration::from_millis(50)).await; // hack to prevent race condition
            }
        }

        debz.create(&PostParams::default(), resource).await?;

        info!("Created X resource '{}.{}'", namespace, name);

        Ok(())
    }
}
