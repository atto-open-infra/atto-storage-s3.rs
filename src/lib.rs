//! Blocking bridge to provider-native conditional object writes.
//! Call on a blocking pool, not an async executor's hot path.
use atto_object_store::{Condition, Error, Object, ObjectStore, Version};
use object_store::{aws::{AmazonS3Builder, S3ConditionalPut}, gcp::GoogleCloudStorageBuilder, path::Path, ObjectStore as Remote, PutMode, UpdateVersion};
use serde::{Deserialize, Serialize};
use std::{sync::{Arc, mpsc}, thread, time::{Duration, Instant}};
use futures_util::StreamExt;
const DEFAULT_LIMIT: usize = 16 * 1024 * 1024;
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Serialize, Deserialize)]
struct Token { scope: String, key: String, e_tag: Option<String>, version: Option<String> }
enum Command {
    Get(String, Instant, mpsc::SyncSender<Result<Option<Object>, Error>>),
    Put(String, Vec<u8>, Condition, Instant, mpsc::SyncSender<Result<Version, Error>>),
}
pub struct Bucket { tx: mpsc::SyncSender<Command>, max_bytes: usize, timeout: Duration }
fn backend(message: &str) -> Error { Error::Backend(message.into()) }
fn path(key: &str) -> Result<Path, Error> {
    if key.is_empty() || key.len() > 1024 || key.starts_with('/') || key.split('/').any(|s| s.is_empty() || s == "." || s == "..") ||
        !key.bytes().all(|b| b.is_ascii_alphanumeric() || b"/-_. ".contains(&b)) {
        return Err(backend("invalid object key"));
    }
    Path::parse(key).map_err(|_| backend("invalid object path"))
}
fn encode(scope: &str, key: &str, e_tag: Option<String>, version: Option<String>) -> Result<Version, Error> {
    if e_tag.is_none() && version.is_none() { return Err(backend("provider did not supply conditional version")); }
    serde_json::to_string(&Token { scope: scope.into(), key: key.into(), e_tag, version })
        .map(Version).map_err(|_| backend("version encoding failed"))
}
fn mode(scope: &str, key: &str, condition: Condition) -> Result<PutMode, Error> {
    match condition {
        Condition::Absent => Ok(PutMode::Create),
        Condition::Match(v) => {
            let token: Token = serde_json::from_str(&v.0).map_err(|_| Error::PreconditionFailed)?;
            if token.scope != scope || token.key != key || (token.e_tag.is_none() && token.version.is_none()) {
                return Err(Error::PreconditionFailed);
            }
            Ok(PutMode::Update(UpdateVersion { e_tag: token.e_tag, version: token.version }))
        }
    }
}
impl Bucket {
    /// Scope identifies the provider endpoint and bucket, not a credential.
    pub fn from_remote(scope: String, remote: Arc<dyn Remote>) -> Result<Self, Error> {
        Self::with_limits(scope, remote, DEFAULT_LIMIT, DEFAULT_TIMEOUT)
    }
    pub fn with_limits(scope: String, remote: Arc<dyn Remote>, max_bytes: usize, timeout: Duration) -> Result<Self, Error> {
        if scope.is_empty() || max_bytes == 0 || max_bytes > DEFAULT_LIMIT || timeout.is_zero() || timeout > Duration::from_secs(300) {
            return Err(backend("invalid bucket limits"));
        }
        let (tx, rx) = mpsc::sync_channel(32);
        let (ready, started) = mpsc::sync_channel(1);
        thread::Builder::new().name("atto-bucket".into()).spawn(move || {
            let rt = match tokio::runtime::Builder::new_current_thread().enable_all().build() {
                Ok(rt) => { let _ = ready.send(true); rt }
                Err(_) => { let _ = ready.send(false); return; }
            };
            while let Ok(command) = rx.recv() {
                match command {
                    Command::Get(key, deadline, reply) => {
                        let remaining = deadline.saturating_duration_since(Instant::now());
                        if remaining.is_zero() { let _ = reply.send(Err(backend("read deadline expired"))); continue; }
                        let result = rt.block_on(async { tokio::time::timeout(remaining, async {
                            match remote.get(&path(&key)?).await {
                                Ok(value) => {
                                    let v = encode(&scope, &key, value.meta.e_tag.clone(), value.meta.version.clone())?;
                                    let expected = usize::try_from(value.meta.size).map_err(|_| backend("object size overflow"))?;
                                    if expected > max_bytes { return Err(backend("object exceeds limit")); }
                                    let mut bytes = Vec::new();
                                    let mut stream = value.into_stream();
                                    while let Some(chunk) = stream.next().await {
                                        let chunk = chunk.map_err(|_| backend("object read failed"))?;
                                        if bytes.len().checked_add(chunk.len()).filter(|n| *n <= max_bytes && *n <= expected).is_none() {
                                            return Err(backend("object exceeds declared size or limit"));
                                        }
                                        bytes.extend_from_slice(&chunk);
                                    }
                                    if bytes.len() != expected { return Err(backend("truncated object")); }
                                    Ok(Some(Object { version: v, bytes }))
                                }
                                Err(object_store::Error::NotFound { .. }) => Ok(None),
                                Err(_) => Err(backend("object read failed")),
                            }
                        }).await.unwrap_or_else(|_| Err(backend("read deadline expired"))) });
                        let _ = reply.send(result);
                    }
                    Command::Put(key, bytes, condition, deadline, reply) => {
                        let remaining = deadline.saturating_duration_since(Instant::now());
                        if remaining.is_zero() { let _ = reply.send(Err(backend("write expired before dispatch"))); continue; }
                        let result = rt.block_on(async { tokio::time::timeout(remaining, async {
                            let mode = mode(&scope, &key, condition)?;
                            match remote.put_opts(&path(&key)?, bytes.into(), mode.into()).await {
                                Ok(result) => encode(&scope, &key, result.e_tag, result.version),
                                Err(object_store::Error::AlreadyExists { .. } | object_store::Error::Precondition { .. }) => Err(Error::PreconditionFailed),
                                Err(_) => Err(backend("conditional write failed or outcome unknown; reconcile by reading head")),
                            }
                        }).await.unwrap_or_else(|_| Err(backend("conditional write deadline; outcome unknown"))) });
                        let _ = reply.send(result);
                    }
                }
            }
        }).map_err(|_| backend("worker creation failed"))?;
        if !started.recv().unwrap_or(false) { return Err(backend("runtime creation failed")); }
        Ok(Self { tx, max_bytes, timeout })
    }
    /// Credentials and region come from the SDK environment. Custom HTTPS endpoints
    /// can target S3 compatible services such as R2. No insecure endpoint fallback.
    pub fn s3(bucket: &str, endpoint: Option<&str>) -> Result<Self, Error> {
        let mut builder = AmazonS3Builder::from_env().with_bucket_name(bucket)
            .with_conditional_put(S3ConditionalPut::ETagMatch)
            .with_allow_http(false)
            .with_retry(object_store::RetryConfig { max_retries: 0, ..Default::default() });
        if let Some(endpoint) = endpoint {
            if !endpoint.starts_with("https://") { return Err(backend("HTTPS endpoint required")); }
            builder = builder.with_endpoint(endpoint);
        }
        let remote = builder.build().map_err(|_| backend("S3 configuration failed"))?;
        Self::from_remote(format!("s3:{}:{bucket}", endpoint.unwrap_or("sdk-env")), Arc::new(remote))
    }
    /// GCS credentials are supplied through the SDK environment/configuration.
    pub fn gcs(bucket: &str) -> Result<Self, Error> {
        let remote = GoogleCloudStorageBuilder::from_env().with_bucket_name(bucket)
            .with_retry(object_store::RetryConfig { max_retries: 0, ..Default::default() }).build()
            .map_err(|_| backend("GCS configuration failed"))?;
        Self::from_remote(format!("gcs:{bucket}"), Arc::new(remote))
    }
}
impl ObjectStore for Bucket {
    fn get(&self, key: &str) -> Result<Option<Object>, Error> {
        let (tx, rx) = mpsc::sync_channel(1);
        path(key)?;
        self.tx.try_send(Command::Get(key.into(), Instant::now() + self.timeout, tx)).map_err(|_| backend("worker busy or stopped"))?;
        rx.recv_timeout(self.timeout).map_err(|_| backend("read deadline or worker stopped"))?
    }
    fn put(&mut self, key: &str, bytes: Vec<u8>, condition: Condition) -> Result<Version, Error> {
        let (tx, rx) = mpsc::sync_channel(1);
        path(key)?;
        if bytes.len() > self.max_bytes { return Err(backend("object exceeds limit")); }
        if matches!(&condition, Condition::Match(v) if v.0.len() > 8192) { return Err(Error::PreconditionFailed); }
        self.tx.try_send(Command::Put(key.into(), bytes, condition, Instant::now() + self.timeout, tx)).map_err(|_| backend("worker busy or stopped before dispatch"))?;
        rx.recv_timeout(self.timeout).map_err(|_| backend("write deadline or worker stopped; outcome unknown"))?
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    fn contract(mut a: Bucket, mut b: Bucket, key: &str) {
        assert!(a.get(key).unwrap().is_none());
        let first = a.put(key, b"v1".to_vec(), Condition::Absent).unwrap();
        assert_eq!(b.put(key, b"duplicate".to_vec(), Condition::Absent), Err(Error::PreconditionFailed));
        let v2 = b.put(key, b"v2".to_vec(), Condition::Match(first.clone())).unwrap();
        assert_eq!(a.put(key, b"stale".to_vec(), Condition::Match(first)), Err(Error::PreconditionFailed));
        assert_eq!(a.get(key).unwrap().unwrap().bytes, b"v2");
        assert_eq!(a.put("other-key", b"x".to_vec(), Condition::Match(v2)), Err(Error::PreconditionFailed));
    }
    #[test]
    fn provider_contract_through_memory() {
        let remote = Arc::new(object_store::memory::InMemory::new());
        contract(Bucket::from_remote("test".into(), remote.clone()).unwrap(), Bucket::from_remote("test".into(), remote).unwrap(), "manifest");
    }
    #[test]
    fn bounds_and_traversal() {
        let remote = Arc::new(object_store::memory::InMemory::new());
        let mut small = Bucket::with_limits("test".into(),remote.clone(),4,Duration::from_secs(1)).unwrap();
        let mut large = Bucket::from_remote("test".into(),remote).unwrap();
        assert!(small.put("key",vec![0;5],Condition::Absent).is_err());
        assert!(small.put("../key",vec![0],Condition::Absent).is_err());
        large.put("key",vec![0;5],Condition::Absent).unwrap();
        assert!(small.get("key").is_err());
        assert_eq!(large.get("key").unwrap().unwrap().bytes.len(),5);
    }
    #[test]
    #[ignore = "requires disposable MinIO on loopback"]
    fn minio_contract() {
        let build = || {
            let remote = AmazonS3Builder::new().with_bucket_name("atto-qualification")
                .with_endpoint("http://127.0.0.1:9000").with_region("us-east-1")
                .with_access_key_id("atto-ci-user").with_secret_access_key("atto-ci-test-password")
                .with_allow_http(true).with_conditional_put(S3ConditionalPut::ETagMatch)
                .with_retry(object_store::RetryConfig { max_retries: 0, ..Default::default() }).build().unwrap();
            Bucket::from_remote("minio-local-test".into(),Arc::new(remote)).unwrap()
        };
        contract(build(),build(),"minio-contract/manifest");
    }
    #[test]
    #[ignore = "requires explicitly configured test bucket; leaves unique test object"]
    fn live_provider_contract() {
        let provider = std::env::var("ATTO_TEST_PROVIDER").unwrap();
        let bucket = std::env::var("ATTO_TEST_BUCKET").unwrap();
        let prefix = std::env::var("ATTO_TEST_UNIQUE_PREFIX").unwrap();
        assert!(prefix.starts_with("atto-qualification-"));
        let endpoint = std::env::var("ATTO_TEST_S3_ENDPOINT").ok();
        let build = || match provider.as_str() {
            "gcs" => Bucket::gcs(&bucket).unwrap(),
            "s3" | "r2" => Bucket::s3(&bucket, endpoint.as_deref()).unwrap(),
            _ => panic!("unknown provider"),
        };
        contract(build(), build(), &format!("{prefix}/manifest"));
    }
}
