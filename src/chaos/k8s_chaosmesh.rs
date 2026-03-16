use anyhow::{Context, Result};
use async_trait::async_trait;
use chrono::Utc;
use kube::{
    api::{ApiResource, DeleteParams, DynamicObject, PostParams},
    Api, Client, Config,
};
use serde_json::json;
use tracing::{debug, info, warn};

use super::{AttackStatus, ChaosAdapter};
use crate::common::types::AttackHandle;

/// Maps Chaos Mesh kind names to their CRD plural forms.
fn plural_for_kind(kind: &str) -> &'static str {
    match kind {
        "PodChaos" => "podchaos",
        "NetworkChaos" => "networkchaos",
        "IOChaos" => "iochaos",
        "StressChaos" => "stresschaos",
        "TimeChaos" => "timechaos",
        "KernelChaos" => "kernelchaos",
        "DNSChaos" => "dnschaos",
        "HTTPChaos" => "httpchaos",
        "AWSChaos" => "awschaos",
        "GCPChaos" => "gcpchaos",
        "JVMChaos" => "jvmchaos",
        "PhysicalMachineChaos" => "physicalmachinechaos",
        "Workflow" => "workflows",
        "Schedule" => "schedules",
        _ => {
            warn!(kind, "unknown Chaos Mesh kind — plural fallback may be wrong");
            "unknownchaos"
        }
    }
}

fn api_resource(kind: &str) -> ApiResource {
    ApiResource {
        group: "chaos-mesh.org".to_string(),
        version: "v1alpha1".to_string(),
        api_version: "chaos-mesh.org/v1alpha1".to_string(),
        kind: kind.to_string(),
        plural: plural_for_kind(kind).to_string(),
    }
}

// ─── Adapter ─────────────────────────────────────────────────────────────────

pub struct K8sChaosAdapter {
    client: Client,
}

impl K8sChaosAdapter {
    pub async fn new(kubeconfig: Option<&str>) -> Result<Self> {
        let client = if let Some(path) = kubeconfig {
            let kubeconfig = kube::config::Kubeconfig::read_from(path)?;
            let kube_cfg = Config::from_custom_kubeconfig(kubeconfig, &Default::default()).await?;
            Client::try_from(kube_cfg)?
        } else {
            Client::try_default().await?
        };

        Ok(Self { client })
    }

    fn api(&self, kind: &str, namespace: &str) -> Api<DynamicObject> {
        Api::namespaced_with(self.client.clone(), namespace, &api_resource(kind))
    }
}

#[async_trait]
impl ChaosAdapter for K8sChaosAdapter {
    async fn inject(
        &self,
        step_name: &str,
        kind: &str,
        namespace: &str,
        spec: &serde_json::Value,
        duration_secs: Option<u64>,
    ) -> Result<AttackHandle> {
        let cr_name = format!(
            "chaos-{}-{}",
            step_name.to_lowercase().replace('_', "-"),
            &uuid::Uuid::new_v4().to_string()[..8]
        );

        // Inject optional duration into spec.duration if caller supplied it
        let mut full_spec = spec.clone();
        if let Some(dur) = duration_secs {
            full_spec["duration"] = json!(format!("{}s", dur));
        }

        let manifest = json!({
            "apiVersion": "chaos-mesh.org/v1alpha1",
            "kind": kind,
            "metadata": {
                "name": cr_name,
                "namespace": namespace,
                "labels": {
                    "app.kubernetes.io/managed-by": "test"
                }
            },
            "spec": full_spec
        });

        let obj: DynamicObject =
            serde_json::from_value(manifest).context("serializing chaos manifest")?;

        let api = self.api(kind, namespace);
        let created = api
            .create(&PostParams::default(), &obj)
            .await
            .with_context(|| format!("creating {} '{}'", kind, cr_name))?;

        let handle = AttackHandle {
            id: created.metadata.name.unwrap_or_else(|| cr_name.clone()),
            kind: kind.to_string(),
            namespace: Some(namespace.to_string()),
            injected_at: Utc::now(),
        };

        info!(
            step = step_name,
            kind, cr_name = %handle.id, namespace,
            "chaos injected"
        );

        Ok(handle)
    }

    async fn recover(&self, handle: &AttackHandle) -> Result<()> {
        let ns = handle
            .namespace
            .as_deref()
            .ok_or_else(|| anyhow::anyhow!("AttackHandle has no namespace for K8s recover"))?;

        let api = self.api(&handle.kind, ns);
        match api.delete(&handle.id, &DeleteParams::default()).await {
            Ok(_) => {
                info!(id = %handle.id, kind = %handle.kind, "chaos CR deleted");
                Ok(())
            }
            Err(kube::Error::Api(e)) if e.code == 404 => {
                // Already gone — treat as recovered
                debug!(id = %handle.id, "chaos CR not found during recover (already deleted)");
                Ok(())
            }
            Err(e) => Err(e).context(format!("deleting {} '{}'", handle.kind, handle.id)),
        }
    }

    async fn status(&self, handle: &AttackHandle) -> Result<AttackStatus> {
        let ns = handle
            .namespace
            .as_deref()
            .ok_or_else(|| anyhow::anyhow!("AttackHandle has no namespace for K8s status check"))?;

        let api = self.api(&handle.kind, ns);

        let obj = match api.get(&handle.id).await {
            Ok(o) => o,
            Err(kube::Error::Api(e)) if e.code == 404 => return Ok(AttackStatus::Recovered),
            Err(e) => return Err(e).context(format!("getting {} '{}'", handle.kind, handle.id)),
        };

        // Chaos Mesh sets .status.conditions[{type: AllInjected / AllRecovered}]
        let conditions = obj
            .data
            .get("status")
            .and_then(|s| s.get("conditions"))
            .and_then(|c| c.as_array());

        let find = |type_name: &str| -> bool {
            conditions.iter().flat_map(|c| c.iter()).any(|cond| {
                cond.get("type")
                    .and_then(|t| t.as_str())
                    .map(|t| t.eq_ignore_ascii_case(type_name))
                    .unwrap_or(false)
                    && cond
                        .get("status")
                        .and_then(|s| s.as_str())
                        .map(|s| s.eq_ignore_ascii_case("true"))
                        .unwrap_or(false)
            })
        };

        if find("AllRecovered") {
            Ok(AttackStatus::Recovered)
        } else if find("AllInjected") {
            Ok(AttackStatus::Running)
        } else {
            Ok(AttackStatus::Pending)
        }
    }

    async fn cleanup_all(&self, namespace: &str) -> Result<()> {
        let kinds = [
            "PodChaos",
            "NetworkChaos",
            "IOChaos",
            "StressChaos",
            "TimeChaos",
            "KernelChaos",
            "DNSChaos",
            "HTTPChaos",
        ];

        for kind in kinds {
            let api = self.api(kind, namespace);
            match api
                .delete_collection(&DeleteParams::default(), &Default::default())
                .await
            {
                Ok(_) => debug!(kind, namespace, "deleted all chaos CRs"),
                Err(kube::Error::Api(e)) if e.code == 404 || e.code == 405 => {
                    // CRD not installed or no resources — skip silently
                }
                Err(e) => warn!(kind, %e, "cleanup_all: ignoring error"),
            }
        }
        Ok(())
    }
}

mod test {

    #[tokio::test]
    async fn test_created_k8s_adapter() {
        // rustls requires exactly one crypto provider installed process-wide.
        // In tests there is no main() to do this, so install it explicitly here.
        let _ = rustls::crypto::ring::default_provider().install_default();

        let kubeconfig = kube::config::Kubeconfig::read_from("/Users/damonxue/.kube/config")
            .expect("reading kubeconfig");
        let kube_cfg = kube::config::Config::from_custom_kubeconfig(kubeconfig, &Default::default())
            .await
            .expect("building kube Config");
        let client = kube::Client::try_from(kube_cfg).expect("building kube Client");
        let _adapter = super::K8sChaosAdapter { client };
    }
}
