//! The coordinator core: a clock, a storage backend, and a pub/sub fan-out
//! for live group-message delivery. Ported from
//! `references/cordn/src/coordinator/coordinator.ts`.
//!
//! The coordinator is opaque to MLS payload contents. It does NOT parse key
//! packages itself — `publish_key_package` receives `is_last_resort` already
//! computed by the adapter (which uses `mls_parse`). This keeps the core
//! MLS-free; see `AGENTS.md`.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use indexmap::IndexMap;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use crate::storage::{
    AppendGroupMessageParams, CoordinatorStorage, InMemoryCoordinatorStorage, StorageError,
};
use crate::types::{
    ConsumedJoinRequestRef, ConsumedJoinRequestWithGroupRef, ConsumedWelcomeRef,
    FetchGroupMessagesInput, GroupMessageRecord, GroupRoutingRecord, JoinRequestRecord,
    PublishedKeyPackageMetadata, PublishedKeyPackageRecord, WelcomeQueueRecord,
};

/// Default cleanup interval: 6 hours. Set `cleanup_interval_ms` to `0` to
/// disable the background task.
pub const DEFAULT_CLEANUP_INTERVAL_MS: i64 = 21_600_000;
/// Default max age for welcome/join-request records: 30 days. `0` or negative
/// disables age-based cleanup (keep forever).
pub const DEFAULT_MAX_AGE_MS: i64 = 2_592_000_000;
pub const DEFAULT_MAX_BUFFERED_LIVE_BYTES: usize = 32 * 1024 * 1024;
const REPLAY_BATCH_SIZE: usize = 32;
const SUBSCRIPTION_QUEUE_CAPACITY: usize = 256;

/// Clock injected for deterministic timestamps and cursor allocation.
pub type Now = Arc<dyn Fn() -> i64 + Send + Sync>;

#[derive(Default)]
pub struct CoordinatorOptions {
    pub storage: Option<Arc<dyn CoordinatorStorage>>,
    pub now: Option<Now>,
    /// Interval in ms between cleanup runs. `0` disables. Defaults to 6h.
    pub cleanup_interval_ms: Option<i64>,
    /// Maximum unread replay/live bytes per subscription. Defaults to 32 MiB.
    pub max_buffered_live_bytes: Option<usize>,
    /// Max age in ms for welcome and join request records. `0`/negative keeps
    /// forever. Defaults to 30 days.
    pub max_age_ms: Option<i64>,
}

/// Input to [`Coordinator::publish_key_package`].
///
/// `is_last_resort` is supplied by the caller (the adapter, via `mls_parse`),
/// not computed here — the coordinator core stays MLS-free. `key_package_bytes`
/// are stored verbatim.
pub struct PublishKeyPackageInput {
    pub stable_pubkey: String,
    pub key_package_bytes: Vec<u8>,
    pub key_package_ref: String,
    pub is_last_resort: bool,
    pub publication_event: serde_json::Value,
}

pub struct StoreWelcomeInput {
    pub target_stable_pubkey: String,
    pub key_package_reference: String,
    pub welcome_bytes: Vec<u8>,
    pub join_after_cursor: Option<i64>,
}

pub struct StoreJoinRequestInput {
    pub group_id: String,
    pub requester_stable_pubkey: String,
    pub key_package_ref: String,
}

pub struct PostGroupMessageInput {
    pub group_id: String,
    pub opaque_message: Vec<u8>,
}

/// One backlog+live group-message subscription with an unsubscribe guard.
pub struct GroupMessageSubscription {
    receiver: mpsc::Receiver<Arc<GroupMessageRecord>>,
    coordinator: Weak<Coordinator>,
    subscriber_id: u64,
    group_ids: Vec<String>,
    unread_bytes: Arc<AtomicUsize>,
    aborted: Arc<AtomicBool>,
    unsubscribed: bool,
}

impl GroupMessageSubscription {
    /// Receive the next message. Returns `None` after the channel closes.
    pub async fn recv(&mut self) -> Option<Arc<GroupMessageRecord>> {
        let record = self.receiver.recv().await;
        if let Some(record) = &record {
            self.unread_bytes
                .fetch_sub(record.opaque_message.len(), Ordering::AcqRel);
        }
        record
    }

    pub fn is_aborted(&self) -> bool {
        self.aborted.load(Ordering::Acquire)
    }

    pub fn unsubscribe(&mut self) {
        if self.unsubscribed {
            return;
        }
        self.unsubscribed = true;
        self.receiver.close();
        if let Some(coord) = self.coordinator.upgrade() {
            coord.remove_subscriber(self.subscriber_id, &self.group_ids);
        }
    }
}

impl Drop for GroupMessageSubscription {
    fn drop(&mut self) {
        self.unsubscribe();
    }
}

struct Subscriber {
    sender: mpsc::Sender<Arc<GroupMessageRecord>>,
    cursors_by_group: HashMap<String, i64>,
    buffering: bool,
    buffer: Vec<Arc<GroupMessageRecord>>,
    unread_bytes: Arc<AtomicUsize>,
    aborted: Arc<AtomicBool>,
    abort_notify: Arc<tokio::sync::Notify>,
    max_bytes: usize,
}

impl Subscriber {
    fn claim(&mut self, record: &GroupMessageRecord) -> bool {
        let last = self
            .cursors_by_group
            .get(&record.group_id)
            .copied()
            .unwrap_or(0);
        if record.cursor <= last {
            return false;
        }
        self.cursors_by_group
            .insert(record.group_id.clone(), record.cursor);
        true
    }

    fn abort(&mut self) {
        self.aborted.store(true, Ordering::Release);
        let buffered_bytes: usize = self
            .buffer
            .iter()
            .map(|record| record.opaque_message.len())
            .sum();
        self.buffer.clear();
        if buffered_bytes > 0 {
            self.unread_bytes
                .fetch_sub(buffered_bytes, Ordering::AcqRel);
        }
        self.abort_notify.notify_waiters();
    }

    /// Live fan-out is synchronous, so a full bounded queue fails the
    /// subscription rather than blocking message publication.
    fn push(&mut self, record: Arc<GroupMessageRecord>) -> bool {
        if self.aborted.load(Ordering::Acquire) {
            return false;
        }
        if !self.buffering && !self.claim(&record) {
            return true;
        }
        let bytes = record.opaque_message.len();
        let previous = self.unread_bytes.fetch_add(bytes, Ordering::AcqRel);
        if previous + bytes > self.max_bytes {
            self.abort();
            return false;
        }
        if self.buffering {
            self.buffer.push(record);
            return true;
        }
        if self.sender.try_send(record).is_err() {
            self.abort();
            return false;
        }
        true
    }
}

struct SubscriberRegistry {
    group_subscribers: HashMap<String, HashSet<u64>>,
    subscribers: HashMap<u64, Subscriber>,
    /// Refcount = number of distinct group sets this subscriber id is registered
    /// in. `get_active_subscription_count` is the number of distinct ids.
    refcounts: HashMap<u64, usize>,
    next_id: u64,
}

impl SubscriberRegistry {
    fn new() -> Self {
        Self {
            group_subscribers: HashMap::new(),
            subscribers: HashMap::new(),
            refcounts: HashMap::new(),
            next_id: 1,
        }
    }
}

pub struct Coordinator {
    storage: Arc<dyn CoordinatorStorage>,
    now: Now,
    inner: Mutex<SubscriberRegistry>,
    max_buffered_live_bytes: usize,
    replay_handles: Mutex<HashMap<u64, JoinHandle<()>>>,
    cleanup_handle: Mutex<Option<JoinHandle<()>>>,
}

impl Coordinator {
    /// Construct a coordinator. Must be called within a tokio runtime context
    /// when `cleanup_interval_ms > 0` (the default), since it spawns a cleanup
    /// task. Pass `cleanup_interval_ms: Some(0)` to disable the task.
    pub fn new(options: CoordinatorOptions) -> Arc<Self> {
        let storage = options.storage.unwrap_or_else(|| {
            Arc::new(InMemoryCoordinatorStorage::new()) as Arc<dyn CoordinatorStorage>
        });
        let now = options.now.unwrap_or_else(default_now);

        let coordinator = Arc::new(Self {
            storage,
            now,
            inner: Mutex::new(SubscriberRegistry::new()),
            max_buffered_live_bytes: options
                .max_buffered_live_bytes
                .unwrap_or(DEFAULT_MAX_BUFFERED_LIVE_BYTES),
            replay_handles: Mutex::new(HashMap::new()),
            cleanup_handle: Mutex::new(None),
        });

        let interval_ms = options
            .cleanup_interval_ms
            .unwrap_or(DEFAULT_CLEANUP_INTERVAL_MS);
        if interval_ms > 0 {
            let max_age_ms = options.max_age_ms.unwrap_or(DEFAULT_MAX_AGE_MS);
            let weak = Arc::downgrade(&coordinator);
            let handle = tokio::spawn(async move {
                // ponytail: sleep-loop + JoinHandle::abort on close, replacing the
                // TS setInterval(...).unref(). The weak upgrade also lets the task
                // exit gracefully if the coordinator is dropped without close().
                let interval = Duration::from_millis(interval_ms as u64);
                loop {
                    tokio::time::sleep(interval).await;
                    let Some(coord) = weak.upgrade() else {
                        break;
                    };
                    let threshold = if max_age_ms > 0 {
                        (coord.now)() - max_age_ms
                    } else {
                        0
                    };
                    let _ = coord.storage.delete_expired_welcomes(threshold);
                    let _ = coord.storage.delete_expired_join_requests(threshold);
                }
            });
            *coordinator.cleanup_handle.lock().unwrap() = Some(handle);
        }

        coordinator
    }

    pub fn close(&self) {
        if let Some(handle) = self.cleanup_handle.lock().unwrap().take() {
            handle.abort();
        }
        for (_, handle) in self.replay_handles.lock().unwrap().drain() {
            handle.abort();
        }
        let mut reg = self.inner.lock().unwrap();
        for subscriber in reg.subscribers.values() {
            subscriber.abort_notify.notify_waiters();
        }
        reg.subscribers.clear();
        reg.group_subscribers.clear();
        reg.refcounts.clear();
    }

    // ── key packages ────────────────────────────────────────────────

    pub fn publish_key_package(
        &self,
        input: PublishKeyPackageInput,
    ) -> Result<PublishedKeyPackageRecord, StorageError> {
        let record = PublishedKeyPackageRecord {
            sequence: None,
            stable_pubkey: input.stable_pubkey,
            key_package_bytes: input.key_package_bytes,
            key_package_ref: input.key_package_ref,
            is_last_resort: input.is_last_resort,
            published_at: (self.now)(),
            publication_event: input.publication_event,
        };
        self.storage.publish_key_package(record)
    }

    pub fn list_key_packages_for_identity(
        &self,
        stable_pubkey: &str,
    ) -> Result<Vec<PublishedKeyPackageRecord>, StorageError> {
        self.storage.list_key_packages_for_identity(stable_pubkey)
    }

    pub fn list_all_key_packages(
        &self,
        stable_pubkeys: Option<&[String]>,
    ) -> Result<Vec<PublishedKeyPackageMetadata>, StorageError> {
        self.storage.list_all_key_packages(stable_pubkeys)
    }

    pub fn list_key_packages_page(
        &self,
        after_sequence: i64,
        before_sequence: i64,
        stable_pubkeys: Option<&[String]>,
        limit: usize,
        descending: bool,
    ) -> Result<Vec<PublishedKeyPackageMetadata>, StorageError> {
        self.storage.list_key_packages_page(
            after_sequence,
            before_sequence,
            stable_pubkeys,
            limit,
            descending,
        )
    }

    pub fn get_last_key_package_sequence(&self) -> Result<i64, StorageError> {
        self.storage.get_last_key_package_sequence()
    }

    pub fn get_key_package(
        &self,
        key_package_ref: &str,
    ) -> Result<Option<PublishedKeyPackageRecord>, StorageError> {
        self.storage.get_key_package(key_package_ref)
    }

    pub fn remove_key_package(
        &self,
        key_package_ref: &str,
    ) -> Result<Option<PublishedKeyPackageRecord>, StorageError> {
        self.storage.remove_key_package(key_package_ref)
    }

    pub fn consume_key_package(
        &self,
        identifier: &str,
    ) -> Result<Option<PublishedKeyPackageRecord>, StorageError> {
        self.storage.consume_key_package(identifier)
    }

    // ── welcomes ────────────────────────────────────────────────────

    pub fn store_welcome(
        &self,
        input: StoreWelcomeInput,
    ) -> Result<WelcomeQueueRecord, StorageError> {
        let pending = self
            .storage
            .fetch_pending_welcomes(&input.target_stable_pubkey, &[])?;
        if let Some(duplicate) = pending.iter().find(|record| {
            record.key_package_reference == input.key_package_reference
                && record.join_after_cursor == input.join_after_cursor
                && record.welcome_bytes == input.welcome_bytes
        }) {
            return Ok(duplicate.clone());
        }
        let created_at = pending
            .iter()
            .filter(|record| record.key_package_reference == input.key_package_reference)
            .fold((self.now)(), |at, record| at.max(record.created_at + 1));
        let record = WelcomeQueueRecord {
            sequence: None,
            target_stable_pubkey: input.target_stable_pubkey,
            key_package_reference: input.key_package_reference,
            welcome_bytes: input.welcome_bytes,
            created_at,
            join_after_cursor: input.join_after_cursor,
        };
        self.storage.store_welcome(record)
    }

    pub fn fetch_pending_welcomes(
        &self,
        target_stable_pubkey: &str,
        consumed: &[ConsumedWelcomeRef],
    ) -> Result<Vec<WelcomeQueueRecord>, StorageError> {
        self.storage
            .fetch_pending_welcomes(target_stable_pubkey, consumed)
    }

    pub fn consume_pending_welcomes(
        &self,
        target_stable_pubkey: &str,
        consumed: &[ConsumedWelcomeRef],
    ) -> Result<(), StorageError> {
        self.storage
            .consume_pending_welcomes(target_stable_pubkey, consumed)
    }

    pub fn list_pending_welcomes_page(
        &self,
        target_stable_pubkey: &str,
        after_sequence: i64,
        before_sequence: i64,
        limit: usize,
    ) -> Result<Vec<WelcomeQueueRecord>, StorageError> {
        self.storage.list_pending_welcomes_page(
            target_stable_pubkey,
            after_sequence,
            before_sequence,
            limit,
        )
    }

    pub fn get_last_welcome_sequence(
        &self,
        target_stable_pubkey: &str,
    ) -> Result<i64, StorageError> {
        self.storage.get_last_welcome_sequence(target_stable_pubkey)
    }

    pub fn delete_expired_welcomes(&self, max_age_threshold: i64) -> Result<usize, StorageError> {
        self.storage.delete_expired_welcomes(max_age_threshold)
    }

    // ── join requests ───────────────────────────────────────────────

    pub fn store_join_request(
        &self,
        input: StoreJoinRequestInput,
    ) -> Result<JoinRequestRecord, StorageError> {
        let record = JoinRequestRecord {
            sequence: None,
            group_id: input.group_id,
            requester_stable_pubkey: input.requester_stable_pubkey,
            key_package_ref: input.key_package_ref,
            created_at: (self.now)(),
        };
        self.storage.store_join_request(record)
    }

    pub fn fetch_pending_join_requests(
        &self,
        group_id: &str,
        consumed: &[ConsumedJoinRequestRef],
    ) -> Result<Vec<JoinRequestRecord>, StorageError> {
        self.storage.fetch_pending_join_requests(group_id, consumed)
    }

    pub fn consume_pending_join_requests(
        &self,
        group_id: &str,
        consumed: &[ConsumedJoinRequestRef],
    ) -> Result<(), StorageError> {
        self.storage
            .consume_pending_join_requests(group_id, consumed)
    }

    pub fn list_pending_join_requests_page(
        &self,
        group_id: &str,
        after_sequence: i64,
        before_sequence: i64,
        limit: usize,
    ) -> Result<Vec<JoinRequestRecord>, StorageError> {
        self.storage.list_pending_join_requests_page(
            group_id,
            after_sequence,
            before_sequence,
            limit,
        )
    }

    pub fn get_last_join_request_sequence(&self, group_id: &str) -> Result<i64, StorageError> {
        self.storage.get_last_join_request_sequence(group_id)
    }

    pub fn fetch_many_pending_join_requests(
        &self,
        group_ids: &[String],
        consumed: &[ConsumedJoinRequestWithGroupRef],
    ) -> Result<Vec<JoinRequestRecord>, StorageError> {
        self.storage
            .fetch_many_pending_join_requests(group_ids, consumed)
    }

    pub fn delete_expired_join_requests(
        &self,
        max_age_threshold: i64,
    ) -> Result<usize, StorageError> {
        self.storage.delete_expired_join_requests(max_age_threshold)
    }

    // ── group messages ──────────────────────────────────────────────

    pub fn post_group_message(
        &self,
        input: PostGroupMessageInput,
    ) -> Result<GroupMessageRecord, StorageError> {
        let record = self
            .storage
            .append_group_message(AppendGroupMessageParams {
                group_id: input.group_id.clone(),
                opaque_message: input.opaque_message,
                created_at: (self.now)(),
            })?;
        self.publish_live(&record);
        Ok(record)
    }

    pub fn fetch_group_messages(
        &self,
        group_id: &str,
        after_cursor: Option<i64>,
    ) -> Result<Vec<GroupMessageRecord>, StorageError> {
        self.storage.fetch_group_messages(group_id, after_cursor)
    }

    pub fn list_group_messages_page(
        &self,
        group_id: &str,
        after_cursor: i64,
        before_cursor: i64,
        limit: usize,
    ) -> Result<Vec<GroupMessageRecord>, StorageError> {
        self.storage
            .list_group_messages_page(group_id, after_cursor, before_cursor, limit)
    }

    pub fn get_group_routing(
        &self,
        group_id: &str,
    ) -> Result<Option<GroupRoutingRecord>, StorageError> {
        self.storage.get_group_routing(group_id)
    }

    pub fn fetch_many_group_messages(
        &self,
        groups: &[FetchGroupMessagesInput],
    ) -> Result<Vec<GroupMessageRecord>, StorageError> {
        self.storage.fetch_many_group_messages(groups)
    }

    /// Single-group subscriptions use the same backlog+live path as multi-group
    /// subscriptions, matching the current TS coordinator.
    pub fn subscribe_group_messages(self: &Arc<Self>, group_id: &str) -> GroupMessageSubscription {
        self.subscribe_many_group_messages(&[FetchGroupMessagesInput {
            group_id: group_id.to_owned(),
            after_cursor: None,
        }])
        .expect("subscription setup is infallible")
    }

    /// Register live delivery before lazily replaying backlog in small batches.
    /// Live records arriving during replay are buffered and flushed in order.
    pub fn subscribe_many_group_messages(
        self: &Arc<Self>,
        groups: &[FetchGroupMessagesInput],
    ) -> Result<GroupMessageSubscription, StorageError> {
        let mut cursors: IndexMap<String, i64> = IndexMap::new();
        for g in groups {
            cursors.insert(g.group_id.clone(), g.after_cursor.unwrap_or(0));
        }
        let group_ids: Vec<String> = cursors.keys().cloned().collect();
        let initial_cursors: HashMap<_, _> = cursors.into_iter().collect();

        let (tx, rx) = mpsc::channel(SUBSCRIPTION_QUEUE_CAPACITY);
        let unread_bytes = Arc::new(AtomicUsize::new(0));
        let aborted = Arc::new(AtomicBool::new(false));
        let subscriber = Subscriber {
            sender: tx,
            cursors_by_group: initial_cursors.clone(),
            buffering: true,
            buffer: Vec::new(),
            unread_bytes: Arc::clone(&unread_bytes),
            aborted: Arc::clone(&aborted),
            abort_notify: Arc::new(tokio::sync::Notify::new()),
            max_bytes: self.max_buffered_live_bytes,
        };
        let id = self.register_many(&group_ids, subscriber);
        let coordinator = Arc::clone(self);
        let replay_groups = group_ids.clone();
        let handle = tokio::spawn(async move {
            for group_id in replay_groups {
                let mut after = initial_cursors.get(&group_id).copied().unwrap_or(0);
                loop {
                    let records = match coordinator.storage.list_group_messages_page(
                        &group_id,
                        after,
                        i64::MAX,
                        REPLAY_BATCH_SIZE,
                    ) {
                        Ok(records) => records,
                        Err(_) => {
                            coordinator.abort_subscriber(id);
                            return;
                        }
                    };
                    if records.is_empty() {
                        break;
                    }
                    after = records.last().map(|r| r.cursor).unwrap_or(after);
                    for record in records {
                        if !coordinator.replay_send(id, Arc::new(record), false).await {
                            return;
                        }
                    }
                }
            }

            loop {
                let buffered = {
                    let mut reg = coordinator.inner.lock().unwrap();
                    let Some(subscriber) = reg.subscribers.get_mut(&id) else {
                        return;
                    };
                    if subscriber.buffer.is_empty() {
                        subscriber.buffering = false;
                        Vec::new()
                    } else {
                        std::mem::take(&mut subscriber.buffer)
                    }
                };
                if buffered.is_empty() {
                    break;
                }
                for record in buffered {
                    if !coordinator.replay_send(id, record, true).await {
                        return;
                    }
                }
            }
        });
        self.replay_handles.lock().unwrap().insert(id, handle);

        Ok(GroupMessageSubscription {
            receiver: rx,
            coordinator: Arc::downgrade(self),
            subscriber_id: id,
            group_ids,
            unread_bytes,
            aborted,
            unsubscribed: false,
        })
    }

    async fn replay_send(
        self: &Arc<Self>,
        id: u64,
        record: Arc<GroupMessageRecord>,
        already_counted: bool,
    ) -> bool {
        let (sender, unread, aborted, abort_notify, max_bytes) = {
            let mut reg = self.inner.lock().unwrap();
            let Some(subscriber) = reg.subscribers.get_mut(&id) else {
                return false;
            };
            if !subscriber.claim(&record) {
                if already_counted {
                    subscriber
                        .unread_bytes
                        .fetch_sub(record.opaque_message.len(), Ordering::AcqRel);
                }
                return true;
            }
            (
                subscriber.sender.clone(),
                Arc::clone(&subscriber.unread_bytes),
                Arc::clone(&subscriber.aborted),
                Arc::clone(&subscriber.abort_notify),
                subscriber.max_bytes,
            )
        };
        let notified = abort_notify.notified();
        tokio::pin!(notified);
        if aborted.load(Ordering::Acquire) {
            return false;
        }
        let permit = tokio::select! {
            permit = sender.reserve() => {
                let Ok(permit) = permit else { return false; };
                permit
            }
            _ = &mut notified => return false,
        };
        if aborted.load(Ordering::Acquire) {
            return false;
        }
        if !already_counted {
            let bytes = record.opaque_message.len();
            let previous = unread.fetch_add(bytes, Ordering::AcqRel);
            if previous + bytes > max_bytes {
                self.abort_subscriber(id);
                return false;
            }
        }
        permit.send(record);
        true
    }

    fn abort_subscriber(&self, id: u64) {
        let group_ids = {
            let mut reg = self.inner.lock().unwrap();
            if let Some(subscriber) = reg.subscribers.get_mut(&id) {
                subscriber.abort();
            }
            reg.group_subscribers
                .iter()
                .filter_map(|(gid, ids)| ids.contains(&id).then_some(gid.clone()))
                .collect::<Vec<_>>()
        };
        self.remove_subscriber(id, &group_ids);
    }

    pub fn get_active_subscription_count(&self) -> usize {
        self.inner.lock().unwrap().refcounts.len()
    }

    // ── internals ───────────────────────────────────────────────────

    fn register_many(&self, group_ids: &[String], subscriber: Subscriber) -> u64 {
        let mut reg = self.inner.lock().unwrap();
        let id = reg.next_id;
        reg.next_id += 1;
        reg.subscribers.insert(id, subscriber);
        for gid in group_ids {
            reg.group_subscribers
                .entry(gid.clone())
                .or_default()
                .insert(id);
            *reg.refcounts.entry(id).or_insert(0) += 1;
        }
        id
    }

    fn remove_subscriber(&self, id: u64, group_ids: &[String]) {
        let mut reg = self.inner.lock().unwrap();
        for gid in group_ids {
            if let Some(set) = reg.group_subscribers.get_mut(gid) {
                set.remove(&id);
                if set.is_empty() {
                    reg.group_subscribers.remove(gid);
                }
            }
            if let Some(count) = reg.refcounts.get_mut(&id) {
                *count = count.saturating_sub(1);
                if *count == 0 {
                    reg.refcounts.remove(&id);
                }
            }
        }
        // Refcount gone → fully unsubscribed: drop the sender so the receiver's
        // `recv` returns None after draining buffered messages.
        if !reg.refcounts.contains_key(&id) {
            if let Some(subscriber) = reg.subscribers.remove(&id) {
                subscriber.abort_notify.notify_waiters();
            }
        }
        drop(reg);
        self.replay_handles.lock().unwrap().remove(&id);
    }

    fn publish_live(&self, record: &GroupMessageRecord) {
        let mut reg = self.inner.lock().unwrap();
        let Some(ids) = reg.group_subscribers.get(&record.group_id) else {
            return;
        };
        let ids: Vec<u64> = ids.iter().copied().collect();
        if ids.is_empty() {
            return;
        }
        // Share one allocation across all subscribers: one clone into the Arc,
        // then cheap refcount bumps per subscriber — instead of cloning the full
        // record (including the opaque MLS bytes) once per subscriber. Measured
        // ~3-4x cheaper per post at realistic (1-4KB) message sizes.
        let shared = Arc::new(record.clone());
        let mut aborted = Vec::new();
        for id in ids {
            if let Some(sub) = reg.subscribers.get_mut(&id) {
                if !sub.push(shared.clone()) {
                    aborted.push(id);
                }
            }
        }
        drop(reg);
        for id in aborted {
            self.abort_subscriber(id);
        }
    }
}

impl Drop for Coordinator {
    fn drop(&mut self) {
        self.close();
    }
}

/// Wall-clock `now` in milliseconds since the UNIX epoch. Used as the default
/// `CoordinatorOptions::now`, and by `main.rs` so the adapter and coordinator
/// share one clock.
pub fn default_now() -> Now {
    Arc::new(|| {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0)
    })
}
