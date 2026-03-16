use anyhow::Result;
use kube::{Client, ResourceExt};
use kube::api::{Api, ListParams};
use k8s_openapi::api::apps::v1::StatefulSet;
use tracing::{debug, warn};

pub struct ReplicaChecker {
    client: Client,
    namespace: String,
}

impl ReplicaChecker {
    pub async fn new(kubeconfig: Option<&str>, namespace: &str) -> Result<Self> {
        let client = if let Some(path) = kubeconfig {
            let kubeconfig = kube::config::Kubeconfig::read_from(path)?;
            let kube_cfg = kube::Config::from_custom_kubeconfig(kubeconfig, &Default::default()).await?;
            Client::try_from(kube_cfg)?
        } else {
            Client::try_default().await?
        };

        Ok(Self {
            client,
            namespace: namespace.to_string(),
        })
    }

    /// Check that every RustFS StatefulSet has exactly `spec.replicas` ready replicas.
    ///
    /// Returns `true` if all StatefulSets are fully ready.
    pub async fn check(&self) -> Result<bool> {
        let api: Api<StatefulSet> = Api::namespaced(self.client.clone(), &self.namespace);

        let lp = ListParams::default()
            .labels("app.kubernetes.io/name=rustfs");

        let list = api.list(&lp).await?;

        if list.items.is_empty() {
            warn!(namespace = %self.namespace, "no RustFS StatefulSets found — skipping replica check");
            return Ok(true); // not a failure if none found
        }

        let mut all_ready = true;
        for sts in &list.items {
            let name = sts.name_any();
            let desired = sts.spec.as_ref().and_then(|s| s.replicas).unwrap_or(1);
            let ready = sts.status.as_ref().and_then(|s| s.ready_replicas).unwrap_or(0);

            debug!(name, desired, ready, "replica check");

            if ready < desired {
                warn!(
                    sts = name,
                    desired, ready,
                    "StatefulSet not fully recovered after chaos"
                );
                all_ready = false;
            }
        }

        Ok(all_ready)
    }
}
