//! In-memory storage backend. Ported from
//! `references/cordn/src/coordinator/storage/inMemoryStorage.ts`.
//!
//! Uses `IndexMap` so iteration order matches the TS `Map` insertion order the
//! sqlite backend reproduces via `ORDER BY id ASC`. Returns owned clones (not
//! live references like the TS version), so callers always hold snapshots.

use std::sync::Mutex;

use indexmap::IndexMap;

use crate::storage::{
    partition_consumed_join_requests, AppendGroupMessageParams, CoordinatorStorage, StorageError,
    MAX_PENDING_JOIN_REQUESTS_PER_GROUP,
};
use crate::types::{
    ConsumedJoinRequestRef, ConsumedJoinRequestWithGroupRef, ConsumedWelcomeRef,
    FetchGroupMessagesInput, GroupMessageRecord, GroupRoutingRecord, JoinRequestRecord,
    PublishedKeyPackageMetadata, PublishedKeyPackageRecord, WelcomeQueueRecord,
};

struct GroupLog {
    next_cursor: i64,
    messages: Vec<GroupMessageRecord>,
}

impl GroupLog {
    fn new() -> Self {
        Self {
            next_cursor: 1,
            messages: Vec::new(),
        }
    }
}

struct InMemoryInner {
    key_packages_by_identity: IndexMap<String, Vec<PublishedKeyPackageRecord>>,
    welcomes_by_identity: IndexMap<String, Vec<WelcomeQueueRecord>>,
    join_requests_by_group: IndexMap<String, Vec<JoinRequestRecord>>,
    groups: IndexMap<String, GroupLog>,
    next_sequence: i64,
}

impl Default for InMemoryInner {
    fn default() -> Self {
        Self {
            key_packages_by_identity: IndexMap::new(),
            welcomes_by_identity: IndexMap::new(),
            join_requests_by_group: IndexMap::new(),
            groups: IndexMap::new(),
            next_sequence: 1,
        }
    }
}

fn metadata(record: &PublishedKeyPackageRecord) -> PublishedKeyPackageMetadata {
    PublishedKeyPackageMetadata {
        sequence: record.sequence,
        stable_pubkey: record.stable_pubkey.clone(),
        key_package_ref: record.key_package_ref.clone(),
        is_last_resort: record.is_last_resort,
        published_at: record.published_at,
    }
}

pub struct InMemoryCoordinatorStorage {
    inner: Mutex<InMemoryInner>,
}

impl Default for InMemoryCoordinatorStorage {
    fn default() -> Self {
        Self::new()
    }
}

impl InMemoryCoordinatorStorage {
    pub fn new() -> Self {
        Self {
            inner: Mutex::new(InMemoryInner::default()),
        }
    }
}

/// Result of locating a key package by ref: which identity holds it, at which
/// index. The record is cloned out so the lock can be mutated freely afterwards.
struct Located {
    stable_pubkey: String,
    index: usize,
    record: PublishedKeyPackageRecord,
}

fn locate_by_ref(
    key_packages_by_identity: &IndexMap<String, Vec<PublishedKeyPackageRecord>>,
    key_package_ref: &str,
) -> Option<Located> {
    for (stable_pubkey, records) in key_packages_by_identity.iter() {
        if let Some(index) = records
            .iter()
            .position(|r| r.key_package_ref == key_package_ref)
        {
            return Some(Located {
                stable_pubkey: stable_pubkey.clone(),
                index,
                record: records[index].clone(),
            });
        }
    }
    None
}

impl CoordinatorStorage for InMemoryCoordinatorStorage {
    fn publish_key_package(
        &self,
        mut record: PublishedKeyPackageRecord,
    ) -> Result<PublishedKeyPackageRecord, StorageError> {
        let mut inner = self.inner.lock().unwrap();
        record.sequence = Some(inner.next_sequence);
        inner.next_sequence += 1;
        inner
            .key_packages_by_identity
            .entry(record.stable_pubkey.clone())
            .or_default()
            .push(record.clone());
        Ok(record)
    }

    fn list_key_packages_for_identity(
        &self,
        stable_pubkey: &str,
    ) -> Result<Vec<PublishedKeyPackageRecord>, StorageError> {
        let inner = self.inner.lock().unwrap();
        Ok(inner
            .key_packages_by_identity
            .get(stable_pubkey)
            .cloned()
            .unwrap_or_default())
    }

    fn list_all_key_packages(
        &self,
        stable_pubkeys: Option<&[String]>,
    ) -> Result<Vec<PublishedKeyPackageMetadata>, StorageError> {
        let inner = self.inner.lock().unwrap();
        let mut records: Vec<_> = inner
            .key_packages_by_identity
            .values()
            .flatten()
            .filter(|r| stable_pubkeys.is_none_or(|keys| keys.contains(&r.stable_pubkey)))
            .map(metadata)
            .collect();
        records.sort_by_key(|r| r.sequence);
        Ok(records)
    }

    fn list_key_packages_page(
        &self,
        after_sequence: i64,
        before_sequence: i64,
        stable_pubkeys: Option<&[String]>,
        limit: usize,
        descending: bool,
    ) -> Result<Vec<PublishedKeyPackageMetadata>, StorageError> {
        let mut records = self.list_all_key_packages(stable_pubkeys)?;
        if descending {
            records.reverse();
        }
        Ok(records
            .into_iter()
            .filter(|r| {
                r.sequence
                    .is_some_and(|s| s > after_sequence && s < before_sequence)
            })
            .take(limit)
            .collect())
    }

    fn get_last_key_package_sequence(&self) -> Result<i64, StorageError> {
        Ok(self
            .list_all_key_packages(None)?
            .iter()
            .filter_map(|r| r.sequence)
            .max()
            .unwrap_or(0))
    }

    fn get_key_package(
        &self,
        key_package_ref: &str,
    ) -> Result<Option<PublishedKeyPackageRecord>, StorageError> {
        let inner = self.inner.lock().unwrap();
        Ok(locate_by_ref(&inner.key_packages_by_identity, key_package_ref).map(|loc| loc.record))
    }

    fn remove_key_package(
        &self,
        key_package_ref: &str,
    ) -> Result<Option<PublishedKeyPackageRecord>, StorageError> {
        let mut inner = self.inner.lock().unwrap();
        let Some(loc) = locate_by_ref(&inner.key_packages_by_identity, key_package_ref) else {
            return Ok(None);
        };
        let records = inner
            .key_packages_by_identity
            .get_mut(&loc.stable_pubkey)
            // ponytail: expect is safe — locate_by_ref just found the ref under
            // this exact identity key.
            .expect("identity present immediately after locate_by_ref");
        records.remove(loc.index);
        if records.is_empty() {
            inner
                .key_packages_by_identity
                .shift_remove(&loc.stable_pubkey);
        }
        Ok(Some(loc.record))
    }

    fn consume_key_package(
        &self,
        identifier: &str,
    ) -> Result<Option<PublishedKeyPackageRecord>, StorageError> {
        let mut inner = self.inner.lock().unwrap();

        // 1. by exact key-package ref.
        if let Some(loc) = locate_by_ref(&inner.key_packages_by_identity, identifier) {
            if !loc.record.is_last_resort {
                let records = inner
                    .key_packages_by_identity
                    .get_mut(&loc.stable_pubkey)
                    .expect("identity present immediately after locate_by_ref");
                records.remove(loc.index);
                if records.is_empty() {
                    inner
                        .key_packages_by_identity
                        .shift_remove(&loc.stable_pubkey);
                }
            }
            return Ok(Some(loc.record));
        }

        // 2. fall back to treating the identifier as a stable identity.
        let first_regular = inner
            .key_packages_by_identity
            .get(identifier)
            .and_then(|records| records.iter().position(|r| !r.is_last_resort));

        if let Some(index) = first_regular {
            let stable_pubkey = identifier.to_string();
            let records = inner
                .key_packages_by_identity
                .get_mut(&stable_pubkey)
                .expect("identity present after position lookup");
            let record = records.remove(index);
            if records.is_empty() {
                inner.key_packages_by_identity.shift_remove(&stable_pubkey);
            }
            return Ok(Some(record));
        }

        // All remaining for that identity are last-resort (or none): return the
        // newest non-destructively. Matches ts `records.at(-1)`.
        Ok(inner
            .key_packages_by_identity
            .get(identifier)
            .and_then(|records| records.last())
            .cloned())
    }

    fn store_welcome(
        &self,
        mut record: WelcomeQueueRecord,
    ) -> Result<WelcomeQueueRecord, StorageError> {
        let mut inner = self.inner.lock().unwrap();
        record.sequence = Some(inner.next_sequence);
        inner.next_sequence += 1;
        inner
            .welcomes_by_identity
            .entry(record.target_stable_pubkey.clone())
            .or_default()
            .push(record.clone());
        Ok(record)
    }

    fn fetch_pending_welcomes(
        &self,
        target_stable_pubkey: &str,
        consumed: &[ConsumedWelcomeRef],
    ) -> Result<Vec<WelcomeQueueRecord>, StorageError> {
        let mut inner = self.inner.lock().unwrap();
        let mut should_remove = false;
        let out = if let Some(records) = inner.welcomes_by_identity.get_mut(target_stable_pubkey) {
            if !consumed.is_empty() {
                records.retain(|r| {
                    !consumed.iter().any(|c| {
                        c.key_package_reference == r.key_package_reference
                            && c.created_at == r.created_at
                    })
                });
            }
            if records.is_empty() {
                should_remove = true;
            }
            records.clone()
        } else {
            Vec::new()
        };
        if should_remove {
            inner
                .welcomes_by_identity
                .shift_remove(target_stable_pubkey);
        }
        Ok(out)
    }

    fn consume_pending_welcomes(
        &self,
        target_stable_pubkey: &str,
        consumed: &[ConsumedWelcomeRef],
    ) -> Result<(), StorageError> {
        self.fetch_pending_welcomes(target_stable_pubkey, consumed)
            .map(|_| ())
    }

    fn list_pending_welcomes_page(
        &self,
        target_stable_pubkey: &str,
        after_sequence: i64,
        before_sequence: i64,
        limit: usize,
    ) -> Result<Vec<WelcomeQueueRecord>, StorageError> {
        let inner = self.inner.lock().unwrap();
        Ok(inner
            .welcomes_by_identity
            .get(target_stable_pubkey)
            .into_iter()
            .flatten()
            .filter(|r| {
                r.sequence
                    .is_some_and(|s| s > after_sequence && s < before_sequence)
            })
            .take(limit)
            .cloned()
            .collect())
    }

    fn get_last_welcome_sequence(&self, target_stable_pubkey: &str) -> Result<i64, StorageError> {
        Ok(self
            .fetch_pending_welcomes(target_stable_pubkey, &[])?
            .iter()
            .filter_map(|r| r.sequence)
            .max()
            .unwrap_or(0))
    }

    fn delete_expired_welcomes(&self, max_age_threshold: i64) -> Result<usize, StorageError> {
        if max_age_threshold <= 0 {
            return Ok(0);
        }
        let mut inner = self.inner.lock().unwrap();
        let mut deleted = 0usize;
        let mut empty_keys = Vec::new();
        for (target_stable_pubkey, records) in inner.welcomes_by_identity.iter_mut() {
            let before = records.len();
            records.retain(|r| r.created_at >= max_age_threshold);
            deleted += before - records.len();
            if records.is_empty() {
                empty_keys.push(target_stable_pubkey.clone());
            }
        }
        for key in empty_keys {
            inner.welcomes_by_identity.shift_remove(&key);
        }
        Ok(deleted)
    }

    fn store_join_request(
        &self,
        mut record: JoinRequestRecord,
    ) -> Result<JoinRequestRecord, StorageError> {
        let mut inner = self.inner.lock().unwrap();
        let existing = inner
            .join_requests_by_group
            .get_mut(&record.group_id)
            .and_then(|records| {
                records
                    .iter_mut()
                    .find(|r| r.requester_stable_pubkey == record.requester_stable_pubkey)
            });

        if let Some(existing) = existing {
            // Re-request: refresh in place. The consume-ack model retires rows
            // by (group, requester, createdAt), so bumping createdAt evades an
            // admin's already-recorded consume ref and the updated keyPackageRef
            // makes the admin accept with the requester's current key package.
            existing.key_package_ref = record.key_package_ref.clone();
            existing.created_at = record.created_at;
            return Ok(existing.clone());
        }

        if inner
            .join_requests_by_group
            .get(&record.group_id)
            .is_some_and(|records| records.len() >= MAX_PENDING_JOIN_REQUESTS_PER_GROUP)
        {
            return Err(StorageError::TooManyPendingJoinRequests);
        }
        record.sequence = Some(inner.next_sequence);
        inner.next_sequence += 1;
        inner
            .join_requests_by_group
            .entry(record.group_id.clone())
            .or_default()
            .push(record.clone());
        Ok(record)
    }

    fn fetch_pending_join_requests(
        &self,
        group_id: &str,
        consumed: &[ConsumedJoinRequestRef],
    ) -> Result<Vec<JoinRequestRecord>, StorageError> {
        let mut inner = self.inner.lock().unwrap();
        let mut should_remove = false;
        let out = if let Some(records) = inner.join_requests_by_group.get_mut(group_id) {
            if !consumed.is_empty() {
                records.retain(|r| {
                    !consumed.iter().any(|c| {
                        c.requester_stable_pubkey == r.requester_stable_pubkey
                            && c.created_at == r.created_at
                    })
                });
            }
            if records.is_empty() {
                should_remove = true;
            }
            records.clone()
        } else {
            Vec::new()
        };
        if should_remove {
            inner.join_requests_by_group.shift_remove(group_id);
        }
        Ok(out)
    }

    fn consume_pending_join_requests(
        &self,
        group_id: &str,
        consumed: &[ConsumedJoinRequestRef],
    ) -> Result<(), StorageError> {
        self.fetch_pending_join_requests(group_id, consumed)
            .map(|_| ())
    }

    fn list_pending_join_requests_page(
        &self,
        group_id: &str,
        after_sequence: i64,
        before_sequence: i64,
        limit: usize,
    ) -> Result<Vec<JoinRequestRecord>, StorageError> {
        let inner = self.inner.lock().unwrap();
        Ok(inner
            .join_requests_by_group
            .get(group_id)
            .into_iter()
            .flatten()
            .filter(|r| {
                r.sequence
                    .is_some_and(|s| s > after_sequence && s < before_sequence)
            })
            .take(limit)
            .cloned()
            .collect())
    }

    fn get_last_join_request_sequence(&self, group_id: &str) -> Result<i64, StorageError> {
        Ok(self
            .fetch_pending_join_requests(group_id, &[])?
            .iter()
            .filter_map(|r| r.sequence)
            .max()
            .unwrap_or(0))
    }

    fn fetch_many_pending_join_requests(
        &self,
        group_ids: &[String],
        consumed: &[ConsumedJoinRequestWithGroupRef],
    ) -> Result<Vec<JoinRequestRecord>, StorageError> {
        let consumed_by_group = partition_consumed_join_requests(consumed);
        let mut out = Vec::new();
        for group_id in group_ids {
            let per_group = consumed_by_group
                .get(group_id)
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            out.extend(self.fetch_pending_join_requests(group_id, per_group)?);
        }
        Ok(out)
    }

    fn delete_expired_join_requests(&self, max_age_threshold: i64) -> Result<usize, StorageError> {
        if max_age_threshold <= 0 {
            return Ok(0);
        }
        let mut inner = self.inner.lock().unwrap();
        let mut deleted = 0usize;
        let mut empty_keys = Vec::new();
        for (group_id, records) in inner.join_requests_by_group.iter_mut() {
            let before = records.len();
            records.retain(|r| r.created_at >= max_age_threshold);
            deleted += before - records.len();
            if records.is_empty() {
                empty_keys.push(group_id.clone());
            }
        }
        for key in empty_keys {
            inner.join_requests_by_group.shift_remove(&key);
        }
        Ok(deleted)
    }

    fn append_group_message(
        &self,
        params: AppendGroupMessageParams,
    ) -> Result<GroupMessageRecord, StorageError> {
        let mut inner = self.inner.lock().unwrap();
        let AppendGroupMessageParams {
            group_id,
            opaque_message,
            created_at,
        } = params;
        let log = inner
            .groups
            .entry(group_id.clone())
            .or_insert_with(GroupLog::new);
        let cursor = log.next_cursor;
        log.next_cursor += 1;
        let record = GroupMessageRecord {
            cursor,
            group_id,
            opaque_message,
            created_at,
        };
        log.messages.push(record.clone());
        Ok(record)
    }

    fn fetch_group_messages(
        &self,
        group_id: &str,
        after_cursor: Option<i64>,
    ) -> Result<Vec<GroupMessageRecord>, StorageError> {
        let inner = self.inner.lock().unwrap();
        // Cursors start at 1, so `cursor > 0` is equivalent to "no filter".
        let ac = after_cursor.unwrap_or(0);
        let out = inner
            .groups
            .get(group_id)
            .map(|log| {
                log.messages
                    .iter()
                    .filter(|m| m.cursor > ac)
                    .cloned()
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        Ok(out)
    }

    fn list_group_messages_page(
        &self,
        group_id: &str,
        after_cursor: i64,
        before_cursor: i64,
        limit: usize,
    ) -> Result<Vec<GroupMessageRecord>, StorageError> {
        let inner = self.inner.lock().unwrap();
        let Some(log) = inner.groups.get(group_id) else {
            return Ok(Vec::new());
        };
        // In-memory cursors are contiguous from 1, so the vector index is
        // cursor - 1 and the requested cursor window is a direct slice.
        let len = log.messages.len();
        let start = usize::try_from(after_cursor.max(0))
            .unwrap_or(usize::MAX)
            .min(len);
        let end = usize::try_from(before_cursor.saturating_sub(1).max(0))
            .unwrap_or(usize::MAX)
            .min(len);
        Ok(log
            .messages
            .get(start..end)
            .unwrap_or_default()
            .iter()
            .take(limit)
            .cloned()
            .collect())
    }

    fn get_group_routing(
        &self,
        group_id: &str,
    ) -> Result<Option<GroupRoutingRecord>, StorageError> {
        let inner = self.inner.lock().unwrap();
        Ok(inner.groups.get(group_id).map(|log| GroupRoutingRecord {
            group_id: group_id.to_owned(),
            last_message_cursor: log.next_cursor - 1,
        }))
    }

    fn fetch_many_group_messages(
        &self,
        groups: &[FetchGroupMessagesInput],
    ) -> Result<Vec<GroupMessageRecord>, StorageError> {
        let inner = self.inner.lock().unwrap();
        let mut out = Vec::new();
        for g in groups {
            let ac = g.after_cursor.unwrap_or(0);
            let messages = inner
                .groups
                .get(&g.group_id)
                .map(|log| {
                    log.messages
                        .iter()
                        .filter(|m| m.cursor > ac)
                        .cloned()
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default();
            out.extend(messages);
        }
        Ok(out)
    }
}
