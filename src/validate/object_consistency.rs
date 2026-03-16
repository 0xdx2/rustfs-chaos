use anyhow::{Context, Result};
use aws_credential_types::Credentials;
use aws_sdk_s3::{
    config::{Builder as S3Builder, Region},
    Client as S3Client,
};
use sha2::{Digest, Sha256};
use tracing::debug;

use crate::common::types::LedgerEntry;
use crate::config::schema::S3Config;

pub struct ObjectConsistencyChecker {
    client: S3Client,
    bucket: String,
}

impl ObjectConsistencyChecker {
    pub fn new(s3: &S3Config) -> Self {
        let creds = Credentials::new(
            &s3.access_key,
            &s3.secret_key,
            None,
            None,
            "rustfs-chaos-validate-static",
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

    /// Re-download `entry.key` and verify the SHA-256 matches `entry.sha256`.
    pub async fn verify(&self, entry: &LedgerEntry) -> Result<bool> {
        let resp = self
            .client
            .get_object()
            .bucket(&self.bucket)
            .key(&entry.key)
            .send()
            .await
            .with_context(|| format!("GET object '{}'", entry.key))?;

        let body = resp
            .body
            .collect()
            .await
            .context("reading object body")?
            .into_bytes();

        let actual = hex::encode(Sha256::digest(&body));

        if actual == entry.sha256 {
            debug!(key = %entry.key, sha = %actual, "object hash OK");
            Ok(true)
        } else {
            Ok(false)
        }
    }
}
