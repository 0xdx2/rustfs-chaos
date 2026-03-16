use anyhow::{Context, Result};
use aws_credential_types::Credentials;
use aws_sdk_s3::{
    config::{Builder as S3Builder, Region},
    Client as S3Client,
};
use std::collections::HashSet;
use tracing::{debug, warn};

use crate::common::types::LedgerEntry;
use crate::config::schema::S3Config;

pub struct MetadataChecker {
    client: S3Client,
    bucket: String,
}

impl MetadataChecker {
    pub fn new(s3: &S3Config) -> Self {
        let creds = Credentials::new(
            &s3.access_key,
            &s3.secret_key,
            None,
            None,
            "rustfs-chaos-meta-static",
        );

        let cfg = S3Builder::new()
            .credentials_provider(creds)
            .endpoint_url(&s3.endpoint)
            .region(Region::new(s3.region.clone()))
            .force_path_style(true)
            .behavior_version_latest()
            .build();

        Self {
            client: S3Client::from_conf(cfg),
            bucket: s3.bucket.clone(),
        }
    }

    /// List all objects in the bucket and verify every ledger entry is present.
    pub async fn check(&self, ledger: &[LedgerEntry]) -> Result<bool> {
        let expected: HashSet<&str> = ledger.iter().map(|e| e.key.as_str()).collect();
        let mut found: HashSet<String> = HashSet::new();

        // List all objects (paginated)
        let mut continuation: Option<String> = None;
        loop {
            let mut req = self
                .client
                .list_objects_v2()
                .bucket(&self.bucket)
                .max_keys(1000);

            if let Some(ref tok) = continuation {
                req = req.continuation_token(tok);
            }

            let resp = req
                .send()
                .await
                .context("list_objects_v2")?;

            for obj in resp.contents() {
                if let Some(key) = obj.key() {
                    found.insert(key.to_string());
                }
            }

            if resp.is_truncated().unwrap_or(false) {
                continuation = resp.next_continuation_token().map(|s| s.to_string());
            } else {
                break;
            }
        }

        debug!(
            listed = found.len(),
            ledger_entries = expected.len(),
            "metadata check: listed objects vs ledger"
        );

        let mut all_present = true;
        for key in &expected {
            if !found.contains(*key) {
                warn!(key, "ledger entry missing from S3 listing — possible metadata loss");
                all_present = false;
            }
        }

        Ok(all_present)
    }
}
