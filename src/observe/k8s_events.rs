use anyhow::Result;
use chrono::{DateTime, Utc};
use k8s_openapi::api::core::v1::Event;
use kube::{api::ListParams, Api, Client};
use serde::{Deserialize, Serialize};
use tracing::debug;

// ─── K8sEvent ─────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
#[allow(dead_code)]
pub struct K8sEvent {
    pub timestamp: DateTime<Utc>,
    pub namespace: String,
    pub kind: String,
    pub name: String,
    pub reason: String,
    pub message: String,
    pub count: i32,
}

// ─── Collector ────────────────────────────────────────────────────────────────

pub struct K8sEventsCollector {
    #[allow(dead_code)]
    client: Client,
    #[allow(dead_code)]
    namespace: String,
}

impl K8sEventsCollector {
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

    /// Return all `Warning` events from the last 5 minutes in the monitored namespace.
    #[allow(dead_code)]
    pub async fn recent_warnings(&self) -> Result<Vec<K8sEvent>> {
        let api: Api<Event> = Api::namespaced(self.client.clone(), &self.namespace);

        // Field selector for Warning events only
        let lp = ListParams::default().fields("type=Warning");

        let list = api.list(&lp).await?;

        let now = Utc::now();
        let cutoff = now - chrono::Duration::minutes(5);

        let events: Vec<K8sEvent> = list
            .items
            .into_iter()
            .filter_map(|ev| {
                // Parse event timestamp
                let ts = ev
                    .last_timestamp
                    .as_ref()
                    .and_then(|t| {
                        DateTime::parse_from_rfc3339(&t.0.to_rfc3339())
                            .ok()
                            .map(|dt| dt.with_timezone(&Utc))
                    })
                    .unwrap_or(now);

                if ts < cutoff {
                    return None;
                }

                let namespace = ev
                    .metadata
                    .namespace
                    .clone()
                    .unwrap_or_else(|| self.namespace.clone());

                let involved = &ev.involved_object;
                let kind = involved.kind.clone().unwrap_or_default();
                let name = involved.name.clone().unwrap_or_default();
                let reason = ev.reason.clone().unwrap_or_default();
                let message = ev.message.clone().unwrap_or_default();
                let count = ev.count.unwrap_or(1);

                Some(K8sEvent {
                    timestamp: ts,
                    namespace,
                    kind,
                    name,
                    reason,
                    message,
                    count,
                })
            })
            .collect();

        debug!(
            count = events.len(),
            namespace = %self.namespace,
            "collected K8s warning events"
        );

        Ok(events)
    }
}
