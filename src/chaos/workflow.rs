use anyhow::{Context, Result};
use chrono::Utc;
use kube::{
    api::{ApiResource, DynamicObject, DeleteParams, PostParams},
    Api, Client,
};
use serde_json::json;
use tracing::info;

use crate::common::types::AttackHandle;

#[allow(dead_code)]
fn workflow_ar() -> ApiResource {
    ApiResource {
        group: "chaos-mesh.org".to_string(),
        version: "v1alpha1".to_string(),
        api_version: "chaos-mesh.org/v1alpha1".to_string(),
        kind: "Workflow".to_string(),
        plural: "workflows".to_string(),
    }
}

// ─── WorkflowHandle ───────────────────────────────────────────────────────────

#[allow(dead_code)]
pub struct WorkflowHandle {
    pub attack_handle: AttackHandle,
}

// ─── Engine ──────────────────────────────────────────────────────────────────

/// Applies a pre-built Chaos Mesh `Workflow` manifest and tracks its lifecycle.
#[allow(dead_code)]
pub struct WorkflowEngine {
    client: Client,
}

#[allow(dead_code)]
impl WorkflowEngine {
    pub async fn new(kubeconfig: Option<&str>) -> Result<Self> {
        let client = if let Some(path) = kubeconfig {
            let kubeconfig = kube::config::Kubeconfig::read_from(path)?;
            let kube_cfg = kube::Config::from_custom_kubeconfig(kubeconfig, &Default::default()).await?;
            Client::try_from(kube_cfg)?
        } else {
            Client::try_default().await?
        };

        Ok(Self { client })
    }

    /// Apply a raw Workflow manifest (as a JSON Value).
    pub async fn apply(&self, manifest: serde_json::Value) -> Result<WorkflowHandle> {
        let namespace = manifest["metadata"]["namespace"]
            .as_str()
            .unwrap_or("default")
            .to_string();

        let wf_name = manifest["metadata"]["name"]
            .as_str()
            .map(|s| s.to_string())
            .unwrap_or_else(|| format!("storm-{}", &uuid::Uuid::new_v4().to_string()[..8]));

        let obj: DynamicObject = serde_json::from_value(manifest)
            .context("serializing Workflow manifest to DynamicObject")?;

        let api: Api<DynamicObject> =
            Api::namespaced_with(self.client.clone(), &namespace, &workflow_ar());

        let result = api
            .create(&PostParams::default(), &obj)
            .await
            .with_context(|| format!("creating Workflow '{}'", wf_name))?;

        let actual_name = result.metadata.name.unwrap_or(wf_name);

        info!(workflow = %actual_name, namespace, "Chaos Mesh Workflow applied");

        Ok(WorkflowHandle {
            attack_handle: AttackHandle {
                id: actual_name,
                kind: "Workflow".to_string(),
                namespace: Some(namespace),
                injected_at: Utc::now(),
            },
        })
    }

    /// Build a parallel storm Workflow from a list of ChaosStep specs.
    pub fn build_parallel_workflow(
        name: &str,
        namespace: &str,
        steps: &[(&str, &str, &serde_json::Value, Option<u64>)], // (step_name, kind, spec, dur_secs)
    ) -> serde_json::Value {
        let mut tasks_json: Vec<serde_json::Value> = Vec::new();
        let mut entry_names: Vec<serde_json::Value> = Vec::new();

        for (step_name, kind, spec, dur_secs) in steps {
            let mut step_spec = (*spec).clone();
            if let Some(d) = dur_secs {
                step_spec["duration"] = json!(format!("{}s", d));
            }

            let mut task = json!({
                "name": step_name,
                "templateType": kind,
            });
            // The chaos-specific template key must be the camelCase kind name
            task[*kind] = step_spec;
            tasks_json.push(task);
            entry_names.push(json!(step_name));
        }

        // Add the entry task that fans out to every step
        tasks_json.push(json!({
            "name": "entry",
            "templateType": "Parallel",
            "children": entry_names
        }));

        json!({
            "apiVersion": "chaos-mesh.org/v1alpha1",
            "kind": "Workflow",
            "metadata": {
                "name": name,
                "namespace": namespace,
                "labels": {
                    "app.kubernetes.io/managed-by": "test"
                }
            },
            "spec": {
                "entry": "entry",
                "templates": tasks_json
            }
        })
    }

    /// Delete a Workflow CR (recover all its children automatically).
    pub async fn delete(&self, handle: &WorkflowHandle) -> Result<()> {
        let ns = handle
            .attack_handle
            .namespace
            .as_deref()
            .unwrap_or("default");

        let api: Api<DynamicObject> =
            Api::namespaced_with(self.client.clone(), ns, &workflow_ar());

        match api
            .delete(&handle.attack_handle.id, &DeleteParams::default())
            .await
        {
            Ok(_) => {
                info!(workflow = %handle.attack_handle.id, "Chaos Mesh Workflow deleted");
                Ok(())
            }
            Err(kube::Error::Api(e)) if e.code == 404 => Ok(()),
            Err(e) => Err(e)
                .with_context(|| format!("deleting Workflow '{}'", handle.attack_handle.id)),
        }
    }
}
