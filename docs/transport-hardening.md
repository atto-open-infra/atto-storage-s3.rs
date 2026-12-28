# Transport hardening

The synchronous bridge bounds object payloads, key sizes, queued operations and wall-clock request deadlines. Oversized and truncated reads fail without buffering arbitrary-length objects. Caller timeout does not prove a write failed; reconcile authoritative state before retrying or accepting another transition. Expired queued writes are not dispatched. Provider constructors disable automatic SDK retries because an ambiguous conditional put can have already committed; read/reconcile is required before retry. Production S3 construction explicitly disables HTTP. A test-only loopback MinIO client uses disposable credentials.

The CI job attempts a real local MinIO conditional-create/update/stale-version contract. AWS/R2/GCS live results are not implied. Do not deploy or use real credentials in CI. Queue backpressure is a typed backend failure; no asynchronous runtime cancellation-safe API or production throughput claim is implied.
