//! `CoordinatorAdapter` — the server-layer logic between the rmcp wire
//! contracts and the [`cordn_core::Coordinator`]. Ports
//! `references/cordn/src/server/coordinatorMethods.ts`: rate limiting, key-
//! package quota enforcement, publication-event binding, MLS admission parsing,
//! output mapping, and the backlog-then-live subscription loops.
//!
//! This module is deliberately rmcp-free: the caller supplies the injected
//! caller pubkey, the (transport-resolved) publication Nostr event, and a
//! [`MessageSink`] for streaming tools. The thin rmcp glue that extracts those
//! from `RequestContext` lives in `methods.rs`.

use std::sync::Arc;

use async_trait::async_trait;

use cordn_core::contracts::*;
use cordn_core::mls_parse::parse_key_package;
use cordn_core::ratelimit::{TokenBucketRateLimitConfig, TokenBucketRateLimiter};
use cordn_core::types::FetchGroupMessagesInput as CoreFetchInput;
use cordn_core::{
    Coordinator, PostGroupMessageInput as CorePostInput,
    PublishKeyPackageInput as CorePublishInput, StoreJoinRequestInput as CoreStoreJoinInput,
    StoreWelcomeInput as CoreStoreWelcomeInput,
};

use crate::config::{AbuseProtectionConfig, RateLimitConfig};

/// How often the streaming loops poll the sink's `is_active` flag so a client
/// disconnect (which flips the writer inactive) breaks a blocked `recv`.
///
/// ponytail: poll-based because the rs-sdk `OpenStreamWriter` exposes no
/// signal / `closed()` future — only the `is_active()` `AtomicBool`. The flag
/// flips to false on: (a) an explicit client `abort` control frame (the
/// transport routes it to `writer.abort()`), (b) the SDK's writer keepalive
/// aborting after a probe timeout when the client goes silent (CEP-41
/// silent-disconnect fix — armed automatically from `OpenStreamConfig`'s
/// `idle_timeout_ms`/`probe_timeout_ms`, which `main.rs` leaves at their
/// 30s/20s defaults), or (c) this tool's own close/abort. This poll observes
/// that flip within `idle + probe + SINK_ACTIVE_POLL`.
///
/// `write()` is NOT a liveness signal: Nostr publishes to the relay, which
/// accepts the frame whether or not the client is connected, so without the SDK
/// keepalive a silently-dropped client would leave this loop (and the
/// coordinator subscriber + buffered channel) leaked indefinitely. Full
/// transport teardown cancels the rmcp tool task, dropping the loop without
/// needing to observe the flag. Swap the poll for a signal future if the rs-sdk
/// ever adds one.
const SINK_ACTIVE_POLL: std::time::Duration = std::time::Duration::from_millis(25);
const MAX_PAGE_LIMIT: usize = 500;
const MAX_GROUPS_PER_REQUEST: usize = 500;
const MAX_ACKS_PER_REQUEST: usize = 500;
const MAX_REMOVAL_REFS_PER_REQUEST: usize = 500;
const MAX_SEARCH_PUBKEYS_PER_REQUEST: usize = 500;
const MAX_IDENTIFIER_CHARS: usize = 256;
const MAX_MLS_PAYLOAD_BYTES: usize = 1024 * 1024;
const MAX_KEY_PACKAGE_BYTES: usize = 64 * 1024;
const PAGE_MAX_BYTES: usize = 256 * 1024;
const STORAGE_BATCH_SIZE: usize = 32;
const GLOBAL_INBOUND_BUCKET: &str = "inbound-bytes";
const OPEN_STREAM_RECORD_THRESHOLD_BYTES: usize = 120_000;
const OPEN_STREAM_FRAGMENT_BYTES: usize = 8_000;

/// Milliseconds-since-epoch clock, shared with the coordinator so timestamps
/// stay consistent. Re-exported from the core so both layers share one type.
pub use cordn_core::Now;

/// Sink for streaming subscription tools. `methods.rs` adapts the rmcp
/// `OpenStreamWriter` to this; tests use a collecting sink.
#[allow(clippy::double_must_use)]
#[async_trait]
pub trait MessageSink: Send + Sync {
    /// Publish the lazy stream `start` frame (idempotent).
    async fn start(&self) -> bool;
    /// Write one JSON-serialized group message. Returns false if the stream is
    /// no longer active.
    async fn write(&self, msg: String) -> bool;
    fn is_active(&self) -> bool;
    async fn close(&self);
}

#[derive(Debug, thiserror::Error)]
pub enum AdapterError {
    #[error("Rate limit exceeded")]
    RateLimitExceeded,
    #[error("Inbound byte budget exceeded")]
    InboundByteLimitExceeded,
    #[error("Subscription fell too far behind; reconnect from your last cursor")]
    SubscriptionTooFarBehind,
    #[error("Key package quota exceeded")]
    QuotaExceeded,
    #[error("Missing publication event")]
    MissingPublicationEvent,
    #[error("Publication event signer does not match injected client pubkey")]
    SignerMismatch,
    #[error("Key package credential identity does not match publication event signer")]
    IdentityMismatch,
    #[error("Invalid kp_64")]
    InvalidKeyPackage,
    #[error("Invalid welcome_64")]
    InvalidWelcome,
    #[error("Invalid msg_64")]
    InvalidMessage,
    #[error("Unknown key package ref: {0}")]
    UnknownKeyPackageRef(String),
    #[error("Unauthorized key package ref: {0}")]
    UnauthorizedKeyPackageRef(String),
    #[error("Invalid input: {0}")]
    InvalidInput(String),
    #[error(transparent)]
    Storage(#[from] cordn_core::StorageError),
}

pub struct CoordinatorAdapter {
    coordinator: Arc<Coordinator>,
    rate_limiter: Arc<TokenBucketRateLimiter>,
    inbound_byte_limiter: TokenBucketRateLimiter,
    abuse: AbuseProtectionConfig,
    now: Now,
    sweep_handle: std::sync::Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl Drop for CoordinatorAdapter {
    fn drop(&mut self) {
        if let Some(handle) = self.sweep_handle.lock().unwrap().take() {
            handle.abort();
        }
    }
}

impl CoordinatorAdapter {
    pub fn new(coordinator: Arc<Coordinator>, abuse: AbuseProtectionConfig, now: Now) -> Self {
        let rate_limiter = Arc::new(TokenBucketRateLimiter::new(to_rate_limit_config(
            abuse.rate_limit,
        )));
        let inbound_byte_limiter =
            TokenBucketRateLimiter::new(to_rate_limit_config(abuse.inbound_byte_rate));
        let sweep_handle = if abuse.rate_limit.enabled && abuse.rate_limit.idle_ttl_ms > 0 {
            tokio::runtime::Handle::try_current().ok().map(|_| {
                let limiter = Arc::clone(&rate_limiter);
                let clock = Arc::clone(&now);
                let ttl = abuse.rate_limit.idle_ttl_ms;
                tokio::spawn(async move {
                    let mut interval = tokio::time::interval(std::time::Duration::from_millis(
                        ttl.min(60_000) as u64,
                    ));
                    interval.tick().await;
                    loop {
                        interval.tick().await;
                        limiter.sweep(clock());
                    }
                })
            })
        } else {
            None
        };
        Self {
            coordinator,
            rate_limiter,
            inbound_byte_limiter,
            abuse,
            now,
            sweep_handle: std::sync::Mutex::new(sweep_handle),
        }
    }

    fn charge_inbound_bytes(&self, method: &str, bytes: usize) -> Result<(), AdapterError> {
        if self
            .inbound_byte_limiter
            .check_cost(GLOBAL_INBOUND_BUCKET, (self.now)(), bytes as f64)
        {
            return Ok(());
        }
        if self.abuse.log_rejections {
            tracing::warn!(target: "cordn_server::abuse", kind = "inbound_bytes", method, bytes, "cordn abuse protection rejection");
        }
        Err(AdapterError::InboundByteLimitExceeded)
    }

    pub fn coordinator(&self) -> &Arc<Coordinator> {
        &self.coordinator
    }

    fn assert_within_rate_limit(
        &self,
        client_pubkey: &str,
        method: &str,
    ) -> Result<(), AdapterError> {
        if self.rate_limiter.check(client_pubkey, (self.now)()) {
            Ok(())
        } else {
            self.log_rejection("rate_limit", client_pubkey, method);
            Err(AdapterError::RateLimitExceeded)
        }
    }

    /// Log an abuse-protection rejection when `log_rejections` is enabled.
    /// Mirrors the TS adapter's structured warn (pubkey truncated to 12 chars).
    fn log_rejection(&self, kind: &str, client_pubkey: &str, reason: &str) {
        if !self.abuse.log_rejections {
            return;
        }
        let prefix = &client_pubkey[..client_pubkey.len().min(12)];
        tracing::warn!(
            target: "cordn_server::abuse",
            kind,
            client_pubkey = prefix,
            reason,
            "cordn abuse protection rejection"
        );
    }

    // ── key packages ─────────────────────────────────────────────────

    pub async fn publish_key_package(
        &self,
        input: PublishKeyPackageInput,
        client_pubkey: &str,
        publication_event: Option<NostrEvent>,
    ) -> Result<PublishKeyPackageOutput, AdapterError> {
        self.assert_within_rate_limit(client_pubkey, "publishKeyPackage")?;
        require_identifier(&input.kp_ref, "kp_ref")?;
        require_non_empty(&input.kp_64, "kp_64")?;
        require_base64_len(&input.kp_64, MAX_KEY_PACKAGE_BYTES, "kp_64")?;
        self.charge_inbound_bytes("kp_publish", input.kp_64.len())?;

        let key_package_bytes =
            b64_decode(&input.kp_64).map_err(|_| AdapterError::InvalidKeyPackage)?;
        if key_package_bytes.len() > MAX_KEY_PACKAGE_BYTES {
            return Err(AdapterError::InvalidKeyPackage);
        }
        let parsed =
            parse_key_package(&key_package_bytes).map_err(|_| AdapterError::InvalidKeyPackage)?;

        // TS-style binding: the publication event signer must equal the injected
        // caller pubkey, and the key package's credential identity must equal both.
        // The event (with its client signature) is injected by the transport worker
        // as `InboundEvent`; `sig` is the client's Schnorr signature and cannot be
        // reconstructed server-side, so the real event must be threaded through.
        let publication_event = publication_event.ok_or(AdapterError::MissingPublicationEvent)?;
        if publication_event.pubkey != client_pubkey {
            return Err(AdapterError::SignerMismatch);
        }
        if parsed.credential_identity != publication_event.pubkey {
            return Err(AdapterError::IdentityMismatch);
        }

        if self.coordinator.get_key_package(&input.kp_ref)?.is_some() {
            return Err(AdapterError::InvalidInput(format!(
                "Key package ref already published: {}",
                input.kp_ref
            )));
        }
        let evictions =
            self.plan_key_package_eviction(&parsed.credential_identity, parsed.is_last_resort)?;

        let record = self.coordinator.publish_key_package(CorePublishInput {
            stable_pubkey: parsed.credential_identity,
            key_package_bytes,
            key_package_ref: input.kp_ref,
            is_last_resort: parsed.is_last_resort,
            publication_event: serde_json::to_value(&publication_event)
                .unwrap_or(serde_json::Value::Null),
        })?;
        for key_package_ref in evictions {
            self.coordinator.remove_key_package(&key_package_ref)?;
        }

        Ok(PublishKeyPackageOutput {
            kp_ref: record.key_package_ref,
            last_resort: record.is_last_resort,
            at: record.published_at,
        })
    }

    pub fn consume_key_package(
        &self,
        input: ConsumeKeyPackageInput,
        client_pubkey: &str,
    ) -> Result<ConsumeKeyPackageOutput, AdapterError> {
        self.assert_within_rate_limit(client_pubkey, "consumeKeyPackage")?;
        require_identifier(&input.id, "id")?;
        let record = self.coordinator.consume_key_package(&input.id)?;
        // The stored `publication_event` originated as a validated `NostrEvent`
        // (serialize→JSON text→Value on publish). A round-trip failure here means
        // the stored row is corrupt — surface it as an error rather than
        // silently handing the client a zeroed event.
        let key_package = record
            .map(|r| -> Result<ConsumedKeyPackage, AdapterError> {
                let event: NostrEvent =
                    serde_json::from_value(r.publication_event).map_err(|e| {
                        AdapterError::InvalidInput(format!("corrupt publication event: {e}"))
                    })?;
                Ok(ConsumedKeyPackage {
                    pk: r.stable_pubkey,
                    kp_ref: r.key_package_ref,
                    last_resort: r.is_last_resort,
                    at: r.published_at,
                    event,
                })
            })
            .transpose()?;
        Ok(ConsumeKeyPackageOutput { key_package })
    }

    pub fn list_available_key_packages(
        &self,
        input: ListAvailableKeyPackagesInput,
        client_pubkey: &str,
    ) -> Result<ListAvailableKeyPackagesOutput, AdapterError> {
        self.assert_within_rate_limit(client_pubkey, "listAvailableKeyPackages")?;
        validate_page(input.limit, input.cursor.is_some())?;
        let search = input
            .search
            .as_deref()
            .map(normalize_search_pubkeys)
            .transpose()?;
        if input.limit.is_none() {
            let records = self.coordinator.list_all_key_packages(search.as_deref())?;
            return Ok(ListAvailableKeyPackagesOutput {
                key_packages: records.iter().map(map_available_key_package).collect(),
                next: None,
            });
        }
        let limit = input.limit.unwrap();
        let cursor = decode_storage_cursor(
            input.cursor.as_deref(),
            self.coordinator.get_last_key_package_sequence()? + 1,
        )?;
        // Bounded reads are newest-first: the latest key packages are the ones
        // a person can actually be invited with. The legacy no-limit read
        // above keeps ascending storage order.
        let result = collect_page(
            limit,
            0,
            cursor.before,
            |before, batch| {
                self.coordinator
                    .list_key_packages_page(cursor.after, before, search.as_deref(), batch, true)
                    .map_err(AdapterError::from)
            },
            |record| record.sequence.unwrap_or(0),
            map_available_key_package,
        )?;
        Ok(ListAvailableKeyPackagesOutput {
            key_packages: result.items,
            // Descending continuations move the exclusive upper bound down to
            // the last returned sequence; the lower bound stays at 0.
            next: result.last.filter(|_| result.has_more).map(|last| {
                ListAvailableKeyPackagesNext {
                    search,
                    cursor: encode_storage_cursor(0, last),
                    limit,
                }
            }),
        })
    }

    pub fn remove_key_packages(
        &self,
        input: RemoveKeyPackagesInput,
        client_pubkey: &str,
    ) -> Result<RemoveKeyPackagesOutput, AdapterError> {
        self.assert_within_rate_limit(client_pubkey, "removeKeyPackages")?;
        if input.kp_refs.is_empty() || input.kp_refs.len() > MAX_REMOVAL_REFS_PER_REQUEST {
            return Err(AdapterError::InvalidInput(format!(
                "kp_refs must contain 1-{MAX_REMOVAL_REFS_PER_REQUEST} refs"
            )));
        }
        for kp_ref in &input.kp_refs {
            require_identifier(kp_ref, "kp_refs")?;
        }
        let mut removed = Vec::with_capacity(input.kp_refs.len());
        for kp_ref in &input.kp_refs {
            let record = self
                .coordinator
                .get_key_package(kp_ref)?
                .ok_or_else(|| AdapterError::UnknownKeyPackageRef(kp_ref.clone()))?;
            if record.stable_pubkey != client_pubkey {
                return Err(AdapterError::UnauthorizedKeyPackageRef(kp_ref.clone()));
            }
            let gone = self.coordinator.remove_key_package(kp_ref)?;
            removed.push(
                gone.map(|r| r.key_package_ref)
                    .unwrap_or_else(|| kp_ref.clone()),
            );
        }
        Ok(RemoveKeyPackagesOutput { kp_refs: removed })
    }

    // ── welcomes ─────────────────────────────────────────────────────

    pub fn fetch_pending_welcomes(
        &self,
        input: FetchPendingWelcomesInput,
        client_pubkey: &str,
    ) -> Result<FetchPendingWelcomesOutput, AdapterError> {
        self.assert_within_rate_limit(client_pubkey, "fetchPendingWelcomes")?;
        validate_page(input.limit, input.cursor.is_some())?;
        if input.cursor.is_some() && input.consumed.is_some() {
            return Err(AdapterError::InvalidInput(
                "consumed requires the first page".into(),
            ));
        }
        let consumed: Vec<cordn_core::ConsumedWelcomeRef> = input
            .consumed
            .as_deref()
            .unwrap_or_default()
            .iter()
            .map(|c| cordn_core::ConsumedWelcomeRef {
                key_package_reference: c.kp_ref.clone(),
                created_at: c.at,
            })
            .collect();
        if consumed.len() > MAX_ACKS_PER_REQUEST {
            return Err(AdapterError::InvalidInput("too many consumed refs".into()));
        }
        for ack in input.consumed.as_deref().unwrap_or_default() {
            require_identifier(&ack.kp_ref, "kp_ref")?;
        }
        if input.limit.is_none() {
            let records = self
                .coordinator
                .fetch_pending_welcomes(client_pubkey, &consumed)?;
            return Ok(FetchPendingWelcomesOutput {
                welcomes: records.iter().map(map_pending_welcome).collect(),
                next: None,
            });
        }
        self.coordinator
            .consume_pending_welcomes(client_pubkey, &consumed)?;
        let limit = input.limit.unwrap();
        let cursor = decode_storage_cursor(
            input.cursor.as_deref(),
            self.coordinator.get_last_welcome_sequence(client_pubkey)? + 1,
        )?;
        let result = collect_page(
            limit,
            0,
            cursor.after,
            |after, batch| {
                self.coordinator
                    .list_pending_welcomes_page(client_pubkey, after, cursor.before, batch)
                    .map_err(AdapterError::from)
            },
            |record| record.sequence.unwrap_or(0),
            map_pending_welcome,
        )?;
        Ok(FetchPendingWelcomesOutput {
            welcomes: result.items,
            next: continuation(result.has_more, result.last, cursor.before)
                .map(|cursor| FetchPendingWelcomesNext { cursor, limit }),
        })
    }

    pub fn store_welcome(
        &self,
        input: StoreWelcomeInput,
        client_pubkey: &str,
    ) -> Result<StoreWelcomeOutput, AdapterError> {
        self.assert_within_rate_limit(client_pubkey, "storeWelcome")?;
        require_identifier(&input.target_pk, "target_pk")?;
        require_identifier(&input.kp_ref, "kp_ref")?;
        require_non_empty(&input.welcome_64, "welcome_64")?;
        require_base64_len(&input.welcome_64, MAX_MLS_PAYLOAD_BYTES, "welcome_64")?;
        require_positive_cursor(input.after, "after")?;
        self.charge_inbound_bytes("welcome_store", input.welcome_64.len())?;
        let welcome_bytes =
            b64_decode(&input.welcome_64).map_err(|_| AdapterError::InvalidWelcome)?;
        if welcome_bytes.len() > MAX_MLS_PAYLOAD_BYTES {
            return Err(AdapterError::InvalidWelcome);
        }
        let record = self.coordinator.store_welcome(CoreStoreWelcomeInput {
            target_stable_pubkey: input.target_pk,
            key_package_reference: input.kp_ref,
            welcome_bytes,
            join_after_cursor: input.after,
        })?;
        Ok(StoreWelcomeOutput {
            at: record.created_at,
        })
    }

    // ── join requests ────────────────────────────────────────────────

    pub fn store_join_request(
        &self,
        input: StoreJoinRequestInput,
        client_pubkey: &str,
    ) -> Result<StoreJoinRequestOutput, AdapterError> {
        self.assert_within_rate_limit(client_pubkey, "storeJoinRequest")?;
        require_identifier(&input.gid, "gid")?;
        require_identifier(&input.kp_ref, "kp_ref")?;
        let key_package_record = self
            .coordinator
            .get_key_package(&input.kp_ref)?
            .ok_or_else(|| AdapterError::UnknownKeyPackageRef(input.kp_ref.clone()))?;
        if key_package_record.stable_pubkey != client_pubkey {
            return Err(AdapterError::UnauthorizedKeyPackageRef(
                input.kp_ref.clone(),
            ));
        }
        let record = self.coordinator.store_join_request(CoreStoreJoinInput {
            group_id: input.gid,
            requester_stable_pubkey: client_pubkey.to_owned(),
            key_package_ref: input.kp_ref,
        })?;
        Ok(StoreJoinRequestOutput {
            at: record.created_at,
        })
    }

    pub fn fetch_many_pending_join_requests(
        &self,
        input: FetchManyPendingJoinRequestsInput,
        client_pubkey: &str,
    ) -> Result<FetchManyPendingJoinRequestsOutput, AdapterError> {
        self.assert_within_rate_limit(client_pubkey, "fetchManyPendingJoinRequests")?;
        validate_groups(
            &input
                .groups
                .iter()
                .map(|g| g.gid.as_str())
                .collect::<Vec<_>>(),
        )?;
        if input.groups.iter().any(|g| g.cursor.is_some()) && input.limit.is_none() {
            return Err(AdapterError::InvalidInput("cursor requires limit".into()));
        }
        if input.groups.iter().any(|g| g.cursor.is_some()) && input.consumed.is_some() {
            return Err(AdapterError::InvalidInput(
                "consumed requires the first page".into(),
            ));
        }
        validate_page(input.limit, false)?;
        for group in &input.groups {
            require_identifier(&group.gid, "gid")?;
        }
        let group_ids: Vec<String> = input.groups.iter().map(|g| g.gid.clone()).collect();
        let requested: std::collections::HashSet<_> =
            group_ids.iter().map(String::as_str).collect();
        if input
            .consumed
            .as_deref()
            .unwrap_or_default()
            .iter()
            .any(|ack| !requested.contains(ack.gid.as_str()))
        {
            return Err(AdapterError::InvalidInput(
                "Consumed join request belongs to an unrequested group".into(),
            ));
        }
        let consumed: Vec<cordn_core::ConsumedJoinRequestWithGroupRef> = input
            .consumed
            .as_deref()
            .unwrap_or_default()
            .iter()
            .map(|c| cordn_core::ConsumedJoinRequestWithGroupRef {
                group_id: c.gid.clone(),
                requester_stable_pubkey: c.pk.clone(),
                created_at: c.at,
            })
            .collect();
        if consumed.len() > MAX_ACKS_PER_REQUEST {
            return Err(AdapterError::InvalidInput("too many consumed refs".into()));
        }
        for ack in input.consumed.as_deref().unwrap_or_default() {
            require_identifier(&ack.gid, "gid")?;
            require_identifier(&ack.pk, "pk")?;
        }
        if input.limit.is_none() {
            let records = self
                .coordinator
                .fetch_many_pending_join_requests(&group_ids, &consumed)?;
            return Ok(FetchManyPendingJoinRequestsOutput {
                requests: records.iter().map(map_join_request).collect(),
                next: None,
            });
        }
        for group in &group_ids {
            let refs: Vec<_> = consumed
                .iter()
                .filter(|c| c.group_id == *group)
                .map(|c| cordn_core::ConsumedJoinRequestRef {
                    requester_stable_pubkey: c.requester_stable_pubkey.clone(),
                    created_at: c.created_at,
                })
                .collect();
            self.coordinator
                .consume_pending_join_requests(group, &refs)?;
        }
        let limit = input.limit.unwrap();
        let mut groups = Vec::new();
        for group in &input.groups {
            let before = self
                .coordinator
                .get_last_join_request_sequence(&group.gid)?
                + 1;
            let cursor = decode_storage_cursor(group.cursor.as_deref(), before)?;
            groups.push((group.gid.clone(), cursor));
        }
        let mut requests = Vec::new();
        let mut bytes = 0;
        let mut next_groups = Vec::new();
        let mut stopped = false;
        for (gid, cursor) in groups {
            if stopped || requests.len() >= limit {
                stopped = true;
                next_groups.push(FetchManyPendingJoinRequestsGroupInput {
                    gid,
                    cursor: Some(encode_storage_cursor(cursor.after, cursor.before)),
                });
                continue;
            }
            let result = collect_page(
                limit - requests.len(),
                bytes,
                cursor.after,
                |after, batch| {
                    self.coordinator
                        .list_pending_join_requests_page(&gid, after, cursor.before, batch)
                        .map_err(AdapterError::from)
                },
                |record| record.sequence.unwrap_or(0),
                map_join_request,
            )?;
            requests.extend(result.items);
            bytes += result.bytes;
            if result.has_more {
                stopped = true;
                next_groups.push(FetchManyPendingJoinRequestsGroupInput {
                    gid,
                    cursor: Some(encode_storage_cursor(
                        result.last.unwrap_or(cursor.after),
                        cursor.before,
                    )),
                });
            }
        }
        Ok(FetchManyPendingJoinRequestsOutput {
            requests,
            next: (!next_groups.is_empty()).then_some(FetchManyPendingJoinRequestsNext {
                groups: next_groups,
                limit,
            }),
        })
    }

    // ── group messages ───────────────────────────────────────────────

    pub fn post_group_message(
        &self,
        input: PostGroupMessageInput,
        client_pubkey: &str,
    ) -> Result<PostGroupMessageOutput, AdapterError> {
        self.assert_within_rate_limit(client_pubkey, "postGroupMessage")?;
        require_identifier(&input.gid, "gid")?;
        require_non_empty(&input.msg_64, "msg_64")?;
        require_base64_len(&input.msg_64, MAX_MLS_PAYLOAD_BYTES, "msg_64")?;
        self.charge_inbound_bytes("msg_post", input.msg_64.len())?;
        let opaque = b64_decode(&input.msg_64).map_err(|_| AdapterError::InvalidMessage)?;
        if opaque.len() > MAX_MLS_PAYLOAD_BYTES {
            return Err(AdapterError::InvalidMessage);
        }
        let record = self.coordinator.post_group_message(CorePostInput {
            group_id: input.gid,
            opaque_message: opaque,
        })?;
        Ok(PostGroupMessageOutput {
            cursor: record.cursor,
            gid: record.group_id,
            at: record.created_at,
        })
    }

    pub fn fetch_many_group_messages(
        &self,
        input: FetchManyGroupMessagesInput,
        client_pubkey: &str,
    ) -> Result<FetchManyGroupMessagesOutput, AdapterError> {
        self.assert_within_rate_limit(client_pubkey, "fetchManyGroupMessages")?;
        validate_groups(
            &input
                .groups
                .iter()
                .map(|g| g.gid.as_str())
                .collect::<Vec<_>>(),
        )?;
        validate_page(input.limit, false)?;
        for g in &input.groups {
            require_identifier(&g.gid, "gid")?;
            require_positive_cursor(g.after, "after")?;
            require_positive_cursor(g.before, "before")?;
            if g.before.is_some() && input.limit.is_none() {
                return Err(AdapterError::InvalidInput("before requires limit".into()));
            }
        }
        let groups: Vec<CoreFetchInput> = input
            .groups
            .iter()
            .map(|g| CoreFetchInput {
                group_id: g.gid.clone(),
                after_cursor: g.after,
            })
            .collect();
        if input.limit.is_none() {
            let records = self.coordinator.fetch_many_group_messages(&groups)?;
            return Ok(FetchManyGroupMessagesOutput {
                messages: records.iter().map(wire_message_struct).collect(),
                next: None,
            });
        }
        let limit = input.limit.unwrap();
        let mut groups_with_snapshot = Vec::new();
        for mut group in input.groups {
            let before = match group.before {
                Some(before) => before,
                None => {
                    self.coordinator
                        .get_group_routing(&group.gid)?
                        .map(|r| r.last_message_cursor)
                        .unwrap_or(0)
                        + 1
                }
            };
            group.before = Some(before);
            groups_with_snapshot.push((group, before));
        }
        let mut messages = Vec::new();
        let mut bytes = 0;
        let mut next_groups = Vec::new();
        let mut stopped = false;
        for (group, before) in groups_with_snapshot {
            if stopped || messages.len() >= limit {
                stopped = true;
                next_groups.push(group);
                continue;
            }
            let after = group.after.unwrap_or(0);
            let result = collect_page(
                limit - messages.len(),
                bytes,
                after,
                |after, batch| {
                    self.coordinator
                        .list_group_messages_page(&group.gid, after, before, batch)
                        .map_err(AdapterError::from)
                },
                |record| record.cursor,
                wire_message_struct,
            )?;
            messages.extend(result.items);
            bytes += result.bytes;
            if result.has_more {
                stopped = true;
                next_groups.push(FetchGroupMessagesInput {
                    gid: group.gid,
                    after: result.last.or(group.after),
                    before: Some(before),
                });
            }
        }
        Ok(FetchManyGroupMessagesOutput {
            messages,
            next: (!next_groups.is_empty()).then_some(FetchManyGroupMessagesInput {
                groups: next_groups,
                limit: Some(limit),
            }),
        })
    }

    // ── subscriptions ────────────────────────────────────────────────

    /// Stream backlog+live for multiple groups (the coordinator merges them).
    pub async fn subscribe_many_group_messages(
        &self,
        input: SubscribeManyGroupMessagesInput,
        client_pubkey: &str,
        sink: &dyn MessageSink,
    ) -> Result<SubscribeManyGroupMessagesOutput, AdapterError> {
        self.assert_within_rate_limit(client_pubkey, "subscribeManyGroupMessages")?;
        validate_groups(
            &input
                .groups
                .iter()
                .map(|g| g.gid.as_str())
                .collect::<Vec<_>>(),
        )?;
        for g in &input.groups {
            require_identifier(&g.gid, "gid")?;
            require_positive_cursor(g.after, "after")?;
        }
        let group_ids: Vec<String> = input.groups.iter().map(|g| g.gid.clone()).collect();
        let groups: Vec<CoreFetchInput> = input
            .groups
            .iter()
            .map(|g| CoreFetchInput {
                group_id: g.gid.clone(),
                after_cursor: g.after,
            })
            .collect();

        let mut subscription = self.coordinator.subscribe_many_group_messages(&groups)?;

        sink.start().await;
        loop {
            let recv = subscription.recv();
            tokio::pin!(recv);
            tokio::select! {
                record = &mut recv => {
                    let Some(record) = record else { break };
                    if !write_wire_message(sink, &wire_message(&record)).await {
                        break;
                    }
                }
                _ = tokio::time::sleep(SINK_ACTIVE_POLL) => {
                    if !sink.is_active() {
                        break;
                    }
                }
            }
        }
        if subscription.is_aborted() {
            return Err(AdapterError::SubscriptionTooFarBehind);
        }
        if sink.is_active() {
            sink.close().await;
        }
        Ok(SubscribeManyGroupMessagesOutput {
            subscribed: true,
            groups: group_ids,
        })
    }

    // ── quota ────────────────────────────────────────────────────────

    fn plan_key_package_eviction(
        &self,
        stable_pubkey: &str,
        incoming_is_last_resort: bool,
    ) -> Result<Vec<String>, AdapterError> {
        let records = self
            .coordinator
            .list_key_packages_for_identity(stable_pubkey)?;
        let max_per = self.abuse.key_package_quota.max_per_identity;
        let max_last_resort = self.abuse.key_package_quota.max_last_resort_per_identity;

        if !incoming_is_last_resort {
            if max_per > 0 && records.len() >= max_per {
                self.log_rejection(
                    "key_package_quota",
                    stable_pubkey,
                    "max key packages per identity exceeded",
                );
                return Err(AdapterError::QuotaExceeded);
            }
            return Ok(Vec::new());
        }

        let existing_last_resort: Vec<_> = records.iter().filter(|r| r.is_last_resort).collect();
        let unlimited = max_last_resort == 0;
        let retained = if unlimited {
            existing_last_resort.len()
        } else {
            existing_last_resort.len().min(max_last_resort - 1)
        };
        let non_last_resort = records.len() - existing_last_resort.len();
        if max_per > 0 && non_last_resort + retained + 1 > max_per {
            self.log_rejection(
                "key_package_quota",
                stable_pubkey,
                "max key packages per identity exceeded",
            );
            return Err(AdapterError::QuotaExceeded);
        }
        let excess = if unlimited {
            0
        } else {
            existing_last_resort.len().saturating_sub(max_last_resort) + 1
        };
        Ok(existing_last_resort
            .iter()
            .take(excess)
            .map(|r| r.key_package_ref.clone())
            .collect())
    }
}

fn to_rate_limit_config(c: RateLimitConfig) -> TokenBucketRateLimitConfig {
    TokenBucketRateLimitConfig {
        enabled: c.enabled,
        refill_per_minute: c.refill_per_minute as f64,
        burst: c.burst as f64,
        idle_ttl_ms: c.idle_ttl_ms as f64,
    }
}

#[derive(Clone, Copy)]
struct StorageCursor {
    after: i64,
    before: i64,
}

fn decode_storage_cursor(
    value: Option<&str>,
    initial_before: i64,
) -> Result<StorageCursor, AdapterError> {
    let Some(value) = value else {
        return Ok(StorageCursor {
            after: 0,
            before: initial_before,
        });
    };
    let parts: Vec<_> = value.split(':').collect();
    let valid = parts.len() == 2
        && parts.iter().all(|part| {
            !part.is_empty()
                && part.chars().all(|c| c.is_ascii_digit())
                && (*part == "0" || !part.starts_with('0'))
        });
    if !valid {
        return Err(AdapterError::InvalidInput(
            "Invalid pagination cursor".into(),
        ));
    }
    let after = parts[0].parse::<i64>().ok();
    let before = parts[1].parse::<i64>().ok();
    match (after, before) {
        (Some(after), Some(before)) if after >= 0 && before > 0 => {
            Ok(StorageCursor { after, before })
        }
        _ => Err(AdapterError::InvalidInput(
            "Invalid pagination cursor".into(),
        )),
    }
}

fn encode_storage_cursor(after: i64, before: i64) -> String {
    format!("{after}:{before}")
}

fn continuation(has_more: bool, last: Option<i64>, before: i64) -> Option<String> {
    last.filter(|_| has_more)
        .map(|after| encode_storage_cursor(after, before))
}

struct Collected<R> {
    items: Vec<R>,
    last: Option<i64>,
    has_more: bool,
    bytes: usize,
}

/// `bound` is the moving sequence bound: `after` for ascending reads,
/// `before` for descending ones. `fetch` decides which way it moves.
fn collect_page<T, R, F, K, M>(
    limit: usize,
    initial_bytes: usize,
    mut bound: i64,
    mut fetch: F,
    sequence: K,
    map: M,
) -> Result<Collected<R>, AdapterError>
where
    F: FnMut(i64, usize) -> Result<Vec<T>, AdapterError>,
    K: Fn(&T) -> i64,
    M: Fn(&T) -> R,
    R: serde::Serialize,
{
    let mut items = Vec::new();
    let mut last = None;
    let mut bytes = initial_bytes;
    let mut has_more = false;
    loop {
        let requested = (limit - items.len() + 1).min(STORAGE_BATCH_SIZE);
        let batch = fetch(bound, requested)?;
        let batch_len = batch.len();
        let mut stopped = false;
        for record in batch {
            if items.len() >= limit {
                has_more = true;
                stopped = true;
                break;
            }
            let item = map(&record);
            let size = json_bytes(&item);
            if (initial_bytes > 0 || !items.is_empty()) && bytes + size > PAGE_MAX_BYTES {
                has_more = true;
                stopped = true;
                break;
            }
            let position = sequence(&record);
            if position <= 0 {
                return Err(AdapterError::InvalidInput(
                    "Storage record is missing its pagination sequence".into(),
                ));
            }
            bound = position;
            last = Some(position);
            bytes += size;
            items.push(item);
        }
        if stopped || batch_len < requested {
            break;
        }
    }
    Ok(Collected {
        items,
        last,
        has_more,
        bytes: bytes - initial_bytes,
    })
}

fn json_bytes<T: serde::Serialize>(value: &T) -> usize {
    serde_json::to_vec(value)
        .map(|v| v.len() + 1)
        .unwrap_or(usize::MAX)
}

fn validate_page(limit: Option<usize>, has_cursor: bool) -> Result<(), AdapterError> {
    if has_cursor && limit.is_none() {
        return Err(AdapterError::InvalidInput("cursor requires limit".into()));
    }
    if limit.is_some_and(|limit| limit == 0 || limit > MAX_PAGE_LIMIT) {
        return Err(AdapterError::InvalidInput(format!(
            "limit must be between 1 and {MAX_PAGE_LIMIT}"
        )));
    }
    Ok(())
}

fn validate_groups(groups: &[&str]) -> Result<(), AdapterError> {
    if groups.is_empty() || groups.len() > MAX_GROUPS_PER_REQUEST {
        return Err(AdapterError::InvalidInput(format!(
            "groups must contain 1-{MAX_GROUPS_PER_REQUEST} entries"
        )));
    }
    let unique: std::collections::HashSet<_> = groups.iter().collect();
    if unique.len() != groups.len() {
        return Err(AdapterError::InvalidInput("Duplicate group id".into()));
    }
    Ok(())
}

fn require_identifier(value: &str, field: &str) -> Result<(), AdapterError> {
    if value.is_empty() || value.chars().count() > MAX_IDENTIFIER_CHARS {
        return Err(AdapterError::InvalidInput(format!(
            "{field} must contain 1-{MAX_IDENTIFIER_CHARS} characters"
        )));
    }
    Ok(())
}

fn require_base64_len(value: &str, bytes: usize, field: &str) -> Result<(), AdapterError> {
    let max_chars = bytes.div_ceil(3) * 4;
    if value.len() > max_chars {
        return Err(AdapterError::InvalidInput(format!(
            "{field} exceeds size limit"
        )));
    }
    Ok(())
}

fn normalize_search_pubkeys(values: &[String]) -> Result<Vec<String>, AdapterError> {
    if values.is_empty() || values.len() > MAX_SEARCH_PUBKEYS_PER_REQUEST {
        return Err(AdapterError::InvalidInput(format!(
            "search must contain 1-{MAX_SEARCH_PUBKEYS_PER_REQUEST} identities"
        )));
    }
    values
        .iter()
        .map(|value| normalize_pubkey_reference(value))
        .collect()
}

fn normalize_pubkey_reference(value: &str) -> Result<String, AdapterError> {
    let normalized = value.trim().to_ascii_lowercase();
    if normalized.len() == 64 && normalized.chars().all(|c| c.is_ascii_hexdigit()) {
        return Ok(normalized);
    }
    if normalized.starts_with("npub1") && normalized.len() <= 90 {
        if let Ok((hrp, bytes)) = bech32::decode(&normalized) {
            if hrp.as_str() == "npub" && bytes.len() == 32 {
                return Ok(bytes.iter().map(|b| format!("{b:02x}")).collect());
            }
        }
    }
    Err(AdapterError::InvalidInput(
        "Invalid pubkey reference: expected a 64-char hex pubkey or an npub".into(),
    ))
}

fn map_available_key_package(
    record: &cordn_core::PublishedKeyPackageMetadata,
) -> AvailableKeyPackage {
    AvailableKeyPackage {
        pk: record.stable_pubkey.clone(),
        kp_ref: record.key_package_ref.clone(),
        last_resort: record.is_last_resort,
        at: record.published_at,
    }
}

fn map_pending_welcome(record: &cordn_core::WelcomeQueueRecord) -> PendingWelcome {
    PendingWelcome {
        kp_ref: record.key_package_reference.clone(),
        welcome_64: b64_encode(&record.welcome_bytes),
        at: record.created_at,
        after: record.join_after_cursor,
    }
}

fn map_join_request(record: &cordn_core::JoinRequestRecord) -> JoinRequestWithGroup {
    JoinRequestWithGroup {
        gid: record.group_id.clone(),
        pk: record.requester_stable_pubkey.clone(),
        kp_ref: record.key_package_ref.clone(),
        at: record.created_at,
    }
}

fn require_non_empty(value: &str, field: &str) -> Result<(), AdapterError> {
    if value.is_empty() {
        Err(AdapterError::InvalidInput(format!(
            "{field} must be non-empty"
        )))
    } else {
        Ok(())
    }
}

/// Reject non-positive cursors, matching the TS wire schema
/// `after: z.number().int().positive().optional()`. `None` is allowed (fetch
/// from the start); `Some(0)` and negatives are rejected. The advertised
/// schemars schema is intentionally loose (contracts are pure data shapes);
/// this enforces parity at the adapter boundary, like `require_non_empty`.
fn require_positive_cursor(after: Option<i64>, field: &str) -> Result<(), AdapterError> {
    if after.is_some_and(|c| c <= 0) {
        Err(AdapterError::InvalidInput(format!(
            "{field} must be a positive integer"
        )))
    } else {
        Ok(())
    }
}

fn wire_message_struct(record: &cordn_core::GroupMessageRecord) -> GroupMessage {
    GroupMessage {
        cursor: record.cursor,
        gid: record.group_id.clone(),
        msg_64: b64_encode(&record.opaque_message),
        at: record.created_at,
    }
}

async fn write_wire_message(sink: &dyn MessageSink, wire: &str) -> bool {
    if wire.len() <= OPEN_STREAM_RECORD_THRESHOLD_BYTES {
        return sink.write(wire.to_owned()).await;
    }
    // The pinned rs-sdk does not size open-stream writes against the complete
    // published event. Fragment on UTF-8 boundaries; clients reassemble by LF.
    let mut start = 0;
    while start < wire.len() {
        let mut end = (start + OPEN_STREAM_FRAGMENT_BYTES).min(wire.len());
        while !wire.is_char_boundary(end) {
            end -= 1;
        }
        if !sink.write(wire[start..end].to_owned()).await {
            return false;
        }
        start = end;
    }
    true
}

fn wire_message(record: &cordn_core::GroupMessageRecord) -> String {
    let mut encoded = serde_json::to_string(&wire_message_struct(record)).unwrap_or_default();
    encoded.push('\n');
    encoded
}

fn b64_decode(s: &str) -> Result<Vec<u8>, base64::DecodeError> {
    use base64::{engine::general_purpose::STANDARD, Engine as _};
    STANDARD.decode(s)
}

fn b64_encode(b: &[u8]) -> String {
    use base64::{engine::general_purpose::STANDARD, Engine as _};
    STANDARD.encode(b)
}
