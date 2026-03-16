use anyhow::{Context, Result};
use k8s_openapi::api::batch::v1::{Job, JobSpec};
use k8s_openapi::api::core::v1::{
    Container, EnvVar, PodSpec, PodTemplateSpec, ResourceRequirements,
};
use k8s_openapi::apimachinery::pkg::api::resource::Quantity;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;
use kube::{api::PostParams, Api, Client};
use std::collections::BTreeMap;
use tracing::info;

// ─── Launcher ────────────────────────────────────────────────────────────────

/// Launches an external S3 load-generator as a Kubernetes Job.
///
/// Used when the operator prefers running the workload inside the cluster
/// (e.g., to avoid network overhead from the laptop running this tool).
/// The Job runs a container that performs S3 GET/PUT and streams results via
/// a shared S3 bucket; results are ingested by the orchestrator separately.
#[allow(dead_code)]
pub struct PodWorkloadLauncher {
    client: Client,
}

#[allow(dead_code)]
impl PodWorkloadLauncher {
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

    /// Launch a `warp` (or compatible) S3 workload Job in `namespace`.
    ///
    /// # Parameters
    /// - `job_name`: Kubernetes Job name (must be unique).
    /// - `namespace`: Namespace to create the Job in.
    /// - `image`: Container image that runs the workload (e.g. `minio/warp:latest`).
    /// - `s3_endpoint`, `access_key`, `secret_key`, `bucket`: S3 credentials.
    /// - `duration_secs`: max wall-clock time for the Job.
    /// - `clients`: concurrency level passed to the workload tool.
    pub async fn launch(
        &self,
        job_name: &str,
        namespace: &str,
        image: &str,
        s3_endpoint: &str,
        access_key: &str,
        secret_key: &str,
        bucket: &str,
        duration_secs: u64,
        clients: u32,
    ) -> Result<()> {
        let env_vars = vec![
            EnvVar { name: "S3_ENDPOINT".into(),   value: Some(s3_endpoint.into()),  ..Default::default() },
            EnvVar { name: "S3_ACCESS_KEY".into(),  value: Some(access_key.into()),   ..Default::default() },
            EnvVar { name: "S3_SECRET_KEY".into(),  value: Some(secret_key.into()),   ..Default::default() },
            EnvVar { name: "S3_BUCKET".into(),       value: Some(bucket.into()),        ..Default::default() },
            EnvVar { name: "WORKLOAD_CLIENTS".into(),value: Some(clients.to_string()), ..Default::default() },
            EnvVar {
                name: "WORKLOAD_DURATION".into(),
                value: Some(format!("{}s", duration_secs)),
                ..Default::default()
            },
        ];

        let mut resource_limits = BTreeMap::new();
        resource_limits.insert("cpu".to_string(), Quantity("500m".into()));
        resource_limits.insert("memory".to_string(), Quantity("512Mi".into()));

        let job = Job {
            metadata: ObjectMeta {
                name: Some(job_name.to_string()),
                namespace: Some(namespace.to_string()),
                labels: Some({
                    let mut l = BTreeMap::new();
                    l.insert(
                        "app.kubernetes.io/managed-by".to_string(),
                        "test".to_string(),
                    );
                    l
                }),
                ..Default::default()
            },
            spec: Some(JobSpec {
                backoff_limit: Some(0),
                ttl_seconds_after_finished: Some(600),
                template: PodTemplateSpec {
                    spec: Some(PodSpec {
                        restart_policy: Some("Never".into()),
                        containers: vec![Container {
                            name: "workload".to_string(),
                            image: Some(image.to_string()),
                            env: Some(env_vars),
                            resources: Some(ResourceRequirements {
                                limits: Some(resource_limits.clone()),
                                requests: Some(resource_limits),
                                ..Default::default()
                            }),
                            ..Default::default()
                        }],
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                ..Default::default()
            }),
            ..Default::default()
        };

        let api: Api<Job> = Api::namespaced(self.client.clone(), namespace);
        api.create(&PostParams::default(), &job)
            .await
            .with_context(|| format!("creating workload Job '{}' in '{}'", job_name, namespace))?;

        info!(job_name, namespace, image, "workload Job created");
        Ok(())
    }

    /// Delete the workload Job (and its pods) when the scenario is done.
    pub async fn delete(&self, job_name: &str, namespace: &str) -> Result<()> {
        let api: Api<Job> = Api::namespaced(self.client.clone(), namespace);
        api.delete(
            job_name,
            &kube::api::DeleteParams {
                propagation_policy: Some(kube::api::PropagationPolicy::Background),
                ..Default::default()
            },
        )
        .await
        .with_context(|| format!("deleting Job '{}' in '{}'", job_name, namespace))?;

        info!(job_name, namespace, "workload Job deleted");
        Ok(())
    }
}
