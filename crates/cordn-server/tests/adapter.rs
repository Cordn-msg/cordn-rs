//! Adapter logic tests — rmcp-free. Drives [`CoordinatorAdapter`] with an
//! in-memory coordinator, a synthetic publication [`NostrEvent`], a collecting
//! [`MessageSink`], and real `ts-mls` key-package fixtures, so the binding /
//! quota / rate-limit / output-mapping / streaming behavior is exercised
//! exactly as `methods.rs` will drive it in production.

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use cordn_core::contracts::*;
use cordn_core::{Coordinator, CoordinatorOptions, PublishKeyPackageInput as CorePublishInput};
use cordn_server::adapter::{AdapterError, CoordinatorAdapter, MessageSink, Now};
use cordn_server::config::AbuseProtectionConfig;

const ALICE: &str = "1234567890abcdef1234567890abcdef1234567890abcdef1234567890abcdef";
const BOB: &str = "fedcba0987654321fedcba0987654321fedcba0987654321fedcba0987654321";

fn now_fn() -> (Now, Arc<Mutex<i64>>) {
    let tick = Arc::new(Mutex::new(1_700_000_000_000_i64));
    let t = tick.clone();
    let now: Now = Arc::new(move || {
        let mut g = t.lock().unwrap();
        *g += 1;
        *g
    });
    (now, tick)
}

fn abuse_default() -> AbuseProtectionConfig {
    AbuseProtectionConfig {
        rate_limit: cordn_server::config::RateLimitConfig {
            enabled: true,
            refill_per_minute: 1_000_000, // effectively unbounded for logic tests
            burst: 1_000_000,
            idle_ttl_ms: 3_600_000,
        },
        inbound_byte_rate: cordn_server::config::RateLimitConfig {
            enabled: false,
            refill_per_minute: 0,
            burst: 0,
            idle_ttl_ms: 0,
        },
        key_package_quota: cordn_server::config::KeyPackageQuotaConfig {
            max_per_identity: 50,
            max_last_resort_per_identity: 1,
        },
        log_rejections: false,
    }
}

fn adapter() -> (Arc<CoordinatorAdapter>, Arc<Mutex<i64>>) {
    let (now, tick) = now_fn();
    let coord = Coordinator::new(CoordinatorOptions {
        now: Some(now.clone()),
        cleanup_interval_ms: Some(0),
        ..CoordinatorOptions::default()
    });
    let adapter = Arc::new(CoordinatorAdapter::new(coord, abuse_default(), now));
    (adapter, tick)
}

/// Synthetic publication event signed by `pubkey` (the signer the transport
/// would have verified upstream). Mirrors what `methods.rs` builds from the
/// injected `InboundEvent`.
fn event(pubkey: &str) -> NostrEvent {
    NostrEvent {
        id: "evt-1".into(),
        pubkey: pubkey.into(),
        created_at: 1,
        kind: 1111,
        tags: vec![],
        content: String::new(),
        sig: "sig".into(),
    }
}

/// A sink that collects written JSON messages and can be toggled inactive.
struct CollectSink {
    active: Arc<AtomicBool>,
    messages: Mutex<Vec<String>>,
}

use std::sync::atomic::{AtomicBool, Ordering};

impl CollectSink {
    fn new() -> (Self, Arc<AtomicBool>) {
        let active = Arc::new(AtomicBool::new(true));
        let sink = Self {
            active: active.clone(),
            messages: Mutex::new(Vec::new()),
        };
        (sink, active)
    }
    fn take(&self) -> Vec<String> {
        std::mem::take(&mut *self.messages.lock().unwrap())
    }
}

#[async_trait]
impl MessageSink for CollectSink {
    async fn start(&self) -> bool {
        true
    }
    async fn write(&self, msg: String) -> bool {
        if !self.is_active() {
            return false;
        }
        self.messages.lock().unwrap().push(msg);
        true
    }
    fn is_active(&self) -> bool {
        self.active.load(Ordering::SeqCst)
    }
    async fn close(&self) {
        self.active.store(false, Ordering::SeqCst);
    }
}

// ── publish + binding ───────────────────────────────────────────────

#[tokio::test]
async fn publish_accepts_well_formed_binding_event() {
    let (a, _t) = adapter();
    let kp_bytes = hex::decode(include_fixture_hex("regular_alice")).unwrap();
    let kp_64 = base64_encode(&kp_bytes);
    let out = a
        .publish_key_package(
            PublishKeyPackageInput {
                kp_ref: "kp-1".into(),
                kp_64,
            },
            ALICE,
            Some(event(ALICE)),
        )
        .await
        .unwrap();
    assert_eq!(out.kp_ref, "kp-1");
    assert!(!out.last_resort);
    // Stored verbatim.
    let stored = a.coordinator().get_key_package("kp-1").unwrap().unwrap();
    assert_eq!(stored.key_package_bytes, kp_bytes);
}

#[tokio::test]
async fn publish_rejects_signer_mismatch() {
    let (a, _t) = adapter();
    let kp_64 = base64_encode(&hex::decode(include_fixture_hex("regular_alice")).unwrap());
    let err = a
        .publish_key_package(
            PublishKeyPackageInput {
                kp_ref: "kp-1".into(),
                kp_64,
            },
            ALICE,            // injected caller is ALICE
            Some(event(BOB)), // event signed by BOB
        )
        .await
        .unwrap_err();
    assert!(matches!(err, cordn_server::AdapterError::SignerMismatch));
}

#[tokio::test]
async fn publish_rejects_credential_identity_mismatch() {
    // Event signer == injected caller (ALICE), but the key package's credential
    // identity is BOB's (from the last_resort_bob fixture).
    let (a, _t) = adapter();
    let kp_64 = base64_encode(&hex::decode(include_fixture_hex("last_resort_bob")).unwrap());
    let err = a
        .publish_key_package(
            PublishKeyPackageInput {
                kp_ref: "kp-1".into(),
                kp_64,
            },
            ALICE,
            Some(event(ALICE)),
        )
        .await
        .unwrap_err();
    assert!(matches!(err, cordn_server::AdapterError::IdentityMismatch));
}

#[tokio::test]
async fn publish_without_event_returns_missing_publication_event() {
    // The transport always injects `InboundEvent` for real client requests.
    // `None` only occurs for synthetic transport-internal requests, which must
    // not be allowed to publish (no event to bind/store).
    let (a, _t) = adapter();
    let kp_64 = base64_encode(&hex::decode(include_fixture_hex("regular_alice")).unwrap());
    let err = a
        .publish_key_package(
            PublishKeyPackageInput {
                kp_ref: "kp-1".into(),
                kp_64,
            },
            ALICE,
            None,
        )
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        cordn_server::AdapterError::MissingPublicationEvent
    ));
}

#[tokio::test]
async fn publish_detects_last_resort() {
    // Event + caller + credential identity all BOB; last_resort_bob fixture.
    let (a, _t) = adapter();
    let kp_64 = base64_encode(&hex::decode(include_fixture_hex("last_resort_bob")).unwrap());
    let out = a
        .publish_key_package(
            PublishKeyPackageInput {
                kp_ref: "kp-bob".into(),
                kp_64,
            },
            BOB,
            Some(event(BOB)),
        )
        .await
        .unwrap();
    assert!(out.last_resort);
}

#[tokio::test]
async fn publish_rejects_invalid_kp_bytes() {
    let (a, _t) = adapter();
    let err = a
        .publish_key_package(
            PublishKeyPackageInput {
                kp_ref: "kp-1".into(),
                kp_64: "!!!!notbase64!!!!".into(),
            },
            ALICE,
            Some(event(ALICE)),
        )
        .await
        .unwrap_err();
    assert!(matches!(err, cordn_server::AdapterError::InvalidKeyPackage));
}

// ── quota ───────────────────────────────────────────────────────────

#[tokio::test]
async fn quota_rejects_beyond_max_per_identity() {
    // Tight quota: max 2 per identity. Adapter resolves ALICE's publication event.
    let (now, _t) = now_fn();
    let coord = Coordinator::new(CoordinatorOptions {
        now: Some(now.clone()),
        cleanup_interval_ms: Some(0),
        ..CoordinatorOptions::default()
    });
    let abuse = AbuseProtectionConfig {
        rate_limit: abuse_default().rate_limit,
        inbound_byte_rate: abuse_default().inbound_byte_rate,
        key_package_quota: cordn_server::config::KeyPackageQuotaConfig {
            max_per_identity: 2,
            max_last_resort_per_identity: 1,
        },
        log_rejections: false,
    };
    let a = Arc::new(CoordinatorAdapter::new(coord, abuse, now));
    let kp_64 = base64_encode(&hex::decode(include_fixture_hex("regular_alice")).unwrap());
    // Two publishes succeed.
    a.publish_key_package(
        PublishKeyPackageInput {
            kp_ref: "kp-1".into(),
            kp_64: kp_64.clone(),
        },
        ALICE,
        Some(event(ALICE)),
    )
    .await
    .unwrap();
    a.publish_key_package(
        PublishKeyPackageInput {
            kp_ref: "kp-2".into(),
            kp_64: kp_64.clone(),
        },
        ALICE,
        Some(event(ALICE)),
    )
    .await
    .unwrap();
    // Third is rejected by the per-identity quota.
    let err = a
        .publish_key_package(
            PublishKeyPackageInput {
                kp_ref: "kp-3".into(),
                kp_64,
            },
            ALICE,
            Some(event(ALICE)),
        )
        .await
        .unwrap_err();
    assert!(matches!(err, cordn_server::AdapterError::QuotaExceeded));
}

// ── welcomes / join requests / messages round-trip ──────────────────

#[tokio::test]
async fn store_then_fetch_welcome_round_trip() {
    let (a, _t) = adapter();
    a.store_welcome(
        StoreWelcomeInput {
            target_pk: ALICE.into(),
            kp_ref: "kp-1".into(),
            welcome_64: base64_encode(b"welcome-bytes"),
            after: Some(9),
        },
        BOB,
    )
    .unwrap();
    let out = a
        .fetch_pending_welcomes(
            FetchPendingWelcomesInput {
                consumed: None,
                ..Default::default()
            },
            ALICE,
        )
        .unwrap();
    assert_eq!(out.welcomes.len(), 1);
    assert_eq!(out.welcomes[0].kp_ref, "kp-1");
    assert_eq!(out.welcomes[0].welcome_64, base64_encode(b"welcome-bytes"));
    assert_eq!(out.welcomes[0].after, Some(9));
}

#[tokio::test]
async fn post_then_fetch_group_messages_round_trip() {
    let (a, _t) = adapter();
    let posted = a
        .post_group_message(
            PostGroupMessageInput {
                msg_64: base64_encode(b"hello"),
                gid: "g".into(),
            },
            ALICE,
        )
        .unwrap();
    assert_eq!(posted.cursor, 1);
    let fetched = a
        .fetch_many_group_messages(
            FetchManyGroupMessagesInput {
                groups: vec![FetchGroupMessagesInput {
                    gid: "g".into(),
                    after: None,
                    before: None,
                }],
                limit: None,
            },
            ALICE,
        )
        .unwrap();
    assert_eq!(fetched.messages.len(), 1);
    assert_eq!(fetched.messages[0].cursor, 1);
    assert_eq!(fetched.messages[0].gid, "g");
    assert_eq!(fetched.messages[0].msg_64, base64_encode(b"hello"));
}

#[tokio::test]
async fn fetch_many_group_messages_rejects_non_positive_after_cursor() {
    // Parity with the TS wire schema `after: z.number().int().positive().optional()`:
    // 0 and negatives are rejected in any element; absent (None) and positive
    // cursors are accepted. The single-group wire tool was dropped in cordn
    // 0.5, so the many path is the only fetch surface.
    let (a, _t) = adapter();
    a.post_group_message(
        PostGroupMessageInput {
            msg_64: base64_encode(b"hello"),
            gid: "g".into(),
        },
        ALICE,
    )
    .unwrap();

    let req = |after: Option<i64>| {
        a.fetch_many_group_messages(
            FetchManyGroupMessagesInput {
                groups: vec![FetchGroupMessagesInput {
                    gid: "g".into(),
                    after,
                    before: None,
                }],
                limit: None,
            },
            ALICE,
        )
    };

    for bad in [0, -3] {
        let err = req(Some(bad)).unwrap_err();
        assert!(
            matches!(err, cordn_server::AdapterError::InvalidInput(_)),
            "after={bad} should be rejected"
        );
    }

    // Sanity: None and a positive cursor still work.
    req(None).unwrap();
    req(Some(1)).unwrap();
}

#[tokio::test]
async fn remove_key_packages_enforces_ownership() {
    let (a, _t) = adapter();
    a.coordinator()
        .publish_key_package(CorePublishInput {
            stable_pubkey: ALICE.into(),
            key_package_bytes: vec![1],
            key_package_ref: "kp-alice".into(),
            is_last_resort: false,
            publication_event: serde_json::Value::Null,
        })
        .unwrap();
    // BOB cannot remove ALICE's package.
    let err = a
        .remove_key_packages(
            RemoveKeyPackagesInput {
                kp_refs: vec!["kp-alice".into()],
            },
            BOB,
        )
        .unwrap_err();
    assert!(matches!(
        err,
        cordn_server::AdapterError::UnauthorizedKeyPackageRef(_)
    ));
    // ALICE can.
    let out = a
        .remove_key_packages(
            RemoveKeyPackagesInput {
                kp_refs: vec!["kp-alice".into()],
            },
            ALICE,
        )
        .unwrap();
    assert_eq!(out.kp_refs, vec!["kp-alice"]);
}

// ── streaming subscribe ─────────────────────────────────────────────

#[tokio::test]
async fn subscribe_many_streams_backlog_then_live_then_closes() {
    let (a, _t) = adapter();
    // Backlog first.
    a.post_group_message(
        PostGroupMessageInput {
            msg_64: base64_encode(b"backlog"),
            gid: "g".into(),
        },
        ALICE,
    )
    .unwrap();

    let (sink, active) = CollectSink::new();
    let sink_ref: &dyn MessageSink = &sink;

    // Run the streaming subscribe concurrently with a driver that posts a live
    // message then deactivates the sink so the live loop exits. Same task (no
    // spawn) so the local sink borrow is fine. The single-group wire tool was
    // dropped in cordn 0.5; the many path (here with one group) is the only
    // subscribe surface and must still replay backlog before live delivery.
    let a_clone = a.clone();
    let subscribe = a.subscribe_many_group_messages(
        SubscribeManyGroupMessagesInput {
            groups: vec![FetchGroupMessagesInput {
                gid: "g".into(),
                after: None,
                before: None,
            }],
        },
        ALICE,
        sink_ref,
    );
    let driver = async move {
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        a_clone
            .post_group_message(
                PostGroupMessageInput {
                    msg_64: base64_encode(b"live"),
                    gid: "g".into(),
                },
                ALICE,
            )
            .unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        active.store(false, Ordering::SeqCst);
    };
    let (result, ()) = tokio::join!(subscribe, driver);
    result.unwrap();

    let messages = sink.take();
    assert_eq!(messages.len(), 2, "expected backlog + live: {messages:?}");
}

#[tokio::test]
async fn subscribe_many_streams_merged_groups() {
    let (a, _t) = adapter();
    a.post_group_message(
        PostGroupMessageInput {
            msg_64: base64_encode(b"a1"),
            gid: "ga".into(),
        },
        ALICE,
    )
    .unwrap();
    a.post_group_message(
        PostGroupMessageInput {
            msg_64: base64_encode(b"b1"),
            gid: "gb".into(),
        },
        ALICE,
    )
    .unwrap();

    let (sink, active) = CollectSink::new();
    let sink_ref: &dyn MessageSink = &sink;
    let subscribe = a.subscribe_many_group_messages(
        SubscribeManyGroupMessagesInput {
            groups: vec![
                FetchGroupMessagesInput {
                    gid: "ga".into(),
                    after: None,
                    before: None,
                },
                FetchGroupMessagesInput {
                    gid: "gb".into(),
                    after: None,
                    before: None,
                },
            ],
        },
        ALICE,
        sink_ref,
    );
    let driver = async move {
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        active.store(false, Ordering::SeqCst);
    };
    let (result, ()) = tokio::join!(subscribe, driver);
    result.unwrap();

    let messages = sink.take();
    assert_eq!(messages.len(), 2, "both groups' backlog: {messages:?}");
}

// ── rate limiting ───────────────────────────────────────────────────

#[tokio::test]
async fn rate_limit_denies_when_bucket_empty() {
    let (now, _t) = now_fn();
    let coord = Coordinator::new(CoordinatorOptions {
        now: Some(now.clone()),
        cleanup_interval_ms: Some(0),
        ..CoordinatorOptions::default()
    });
    let abuse = AbuseProtectionConfig {
        rate_limit: cordn_server::config::RateLimitConfig {
            enabled: true,
            refill_per_minute: 0, // no refill
            burst: 1,
            idle_ttl_ms: 0,
        },
        inbound_byte_rate: abuse_default().inbound_byte_rate,
        key_package_quota: cordn_server::config::KeyPackageQuotaConfig {
            max_per_identity: 50,
            max_last_resort_per_identity: 1,
        },
        log_rejections: false,
    };
    let a = Arc::new(CoordinatorAdapter::new(coord, abuse, now));
    // First call consumes the single burst token.
    a.list_available_key_packages(ListAvailableKeyPackagesInput::default(), ALICE)
        .unwrap();
    // Second call is denied.
    let err = a
        .list_available_key_packages(ListAvailableKeyPackagesInput::default(), ALICE)
        .unwrap_err();
    assert!(matches!(err, cordn_server::AdapterError::RateLimitExceeded));
}

#[tokio::test]
async fn oversized_stream_record_is_fragmented_without_losing_newline_framing() {
    let (a, _t) = adapter();
    a.post_group_message(
        PostGroupMessageInput {
            gid: "g".into(),
            msg_64: base64_encode(&vec![7; 100_000]),
        },
        ALICE,
    )
    .unwrap();
    let (sink, active) = CollectSink::new();
    let subscribe = a.subscribe_many_group_messages(
        SubscribeManyGroupMessagesInput {
            groups: vec![FetchGroupMessagesInput {
                gid: "g".into(),
                ..Default::default()
            }],
        },
        ALICE,
        &sink,
    );
    let driver = async move {
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        active.store(false, Ordering::SeqCst);
    };
    let (result, ()) = tokio::join!(subscribe, driver);
    result.unwrap();
    let fragments = sink.take();
    assert!(fragments.len() > 1);
    assert!(fragments.iter().all(|fragment| fragment.len() <= 8_000));
    let wire = fragments.concat();
    assert!(wire.ends_with('\n'));
    let record: GroupMessage = serde_json::from_str(wire.trim_end()).unwrap();
    assert_eq!(record.msg_64, base64_encode(&vec![7; 100_000]));
}

// ── pagination, search, and admission bounds ───────────────────────

fn seed_kp(a: &CoordinatorAdapter, identity: &str, kp_ref: &str) {
    a.coordinator()
        .publish_key_package(CorePublishInput {
            stable_pubkey: identity.into(),
            key_package_bytes: vec![1],
            key_package_ref: kp_ref.into(),
            is_last_resort: false,
            publication_event: serde_json::Value::Null,
        })
        .unwrap();
}

#[tokio::test]
async fn key_package_pages_keep_search_and_snapshot() {
    let (a, _t) = adapter();
    seed_kp(&a, ALICE, "a1");
    seed_kp(&a, BOB, "b1");
    seed_kp(&a, ALICE, "a2");
    // The legacy no-limit read keeps ascending insertion order.
    let legacy = a
        .list_available_key_packages(ListAvailableKeyPackagesInput::default(), ALICE)
        .unwrap();
    assert_eq!(
        legacy
            .key_packages
            .iter()
            .map(|kp| kp.kp_ref.as_str())
            .collect::<Vec<_>>(),
        vec!["a1", "b1", "a2"]
    );
    let npub = bech32::encode::<bech32::Bech32>(
        bech32::Hrp::parse("npub").unwrap(),
        &hex::decode(ALICE).unwrap(),
    )
    .unwrap();
    let first = a
        .list_available_key_packages(
            ListAvailableKeyPackagesInput {
                search: Some(vec![npub]),
                cursor: None,
                limit: Some(1),
            },
            ALICE,
        )
        .unwrap();
    // Bounded pages are newest-first, and the continuation pins the lower
    // bound at 0 while the upper bound moves down.
    assert_eq!(first.key_packages[0].kp_ref, "a2");
    let next = first.next.unwrap();
    assert!(next.cursor.starts_with("0:"), "cursor was {}", next.cursor);
    assert_eq!(next.search, Some(vec![ALICE.to_string()]));
    seed_kp(&a, ALICE, "a3");
    let second = a
        .list_available_key_packages(
            ListAvailableKeyPackagesInput {
                search: next.search,
                cursor: Some(next.cursor),
                limit: Some(next.limit),
            },
            ALICE,
        )
        .unwrap();
    assert_eq!(
        second
            .key_packages
            .iter()
            .map(|kp| kp.kp_ref.as_str())
            .collect::<Vec<_>>(),
        vec!["a1"]
    );
    assert!(second.next.is_none());
}

#[tokio::test]
async fn bounded_key_package_pages_walk_downward_without_gaps() {
    let (a, _t) = adapter();
    // More records than one storage batch, so paging must advance the moving
    // upper bound between batches.
    for index in 0..40 {
        seed_kp(&a, ALICE, &format!("kp-{index:02}"));
    }
    let mut seen: Vec<String> = Vec::new();
    let mut cursor = None;
    loop {
        let page = a
            .list_available_key_packages(
                ListAvailableKeyPackagesInput {
                    search: None,
                    cursor: cursor.clone(),
                    limit: Some(10),
                },
                ALICE,
            )
            .unwrap();
        seen.extend(page.key_packages.iter().map(|kp| kp.kp_ref.clone()));
        match page.next {
            Some(next) => cursor = Some(next.cursor),
            None => break,
        }
    }
    let expected: Vec<String> = (0..40)
        .rev()
        .map(|index| format!("kp-{index:02}"))
        .collect();
    assert_eq!(seen, expected);
}

#[tokio::test]
async fn welcome_pages_exclude_writes_after_snapshot() {
    let (a, _t) = adapter();
    for byte in 1..=3 {
        a.store_welcome(
            StoreWelcomeInput {
                target_pk: ALICE.into(),
                kp_ref: "kp".into(),
                welcome_64: base64_encode(&[byte]),
                after: None,
            },
            BOB,
        )
        .unwrap();
    }
    let first = a
        .fetch_pending_welcomes(
            FetchPendingWelcomesInput {
                limit: Some(2),
                ..Default::default()
            },
            ALICE,
        )
        .unwrap();
    assert_eq!(first.welcomes.len(), 2);
    a.store_welcome(
        StoreWelcomeInput {
            target_pk: ALICE.into(),
            kp_ref: "kp".into(),
            welcome_64: base64_encode(&[4]),
            after: None,
        },
        BOB,
    )
    .unwrap();
    let next = first.next.unwrap();
    let second = a
        .fetch_pending_welcomes(
            FetchPendingWelcomesInput {
                cursor: Some(next.cursor),
                limit: Some(next.limit),
                consumed: None,
            },
            ALICE,
        )
        .unwrap();
    assert_eq!(second.welcomes.len(), 1);
    assert_eq!(second.welcomes[0].welcome_64, base64_encode(&[3]));
    assert!(second.next.is_none());
}

#[tokio::test]
async fn message_pages_preserve_unreached_groups_and_snapshot() {
    let (a, _t) = adapter();
    for gid in ["ga", "gb"] {
        for byte in 1..=2 {
            a.post_group_message(
                PostGroupMessageInput {
                    gid: gid.into(),
                    msg_64: base64_encode(&[byte]),
                },
                ALICE,
            )
            .unwrap();
        }
    }
    let first = a
        .fetch_many_group_messages(
            FetchManyGroupMessagesInput {
                groups: ["ga", "gb"]
                    .into_iter()
                    .map(|gid| FetchGroupMessagesInput {
                        gid: gid.into(),
                        ..Default::default()
                    })
                    .collect(),
                limit: Some(3),
            },
            ALICE,
        )
        .unwrap();
    assert_eq!(first.messages.len(), 3);
    let next = first.next.unwrap();
    assert_eq!(next.groups.len(), 1);
    assert_eq!(next.groups[0].gid, "gb");
    assert_eq!(next.groups[0].after, Some(1));
    a.post_group_message(
        PostGroupMessageInput {
            gid: "gb".into(),
            msg_64: base64_encode(&[3]),
        },
        ALICE,
    )
    .unwrap();
    let second = a
        .fetch_many_group_messages(
            FetchManyGroupMessagesInput {
                groups: next.groups,
                limit: next.limit,
            },
            ALICE,
        )
        .unwrap();
    assert_eq!(second.messages.len(), 1);
    assert_eq!(second.messages[0].cursor, 2);
    assert!(second.next.is_none());
}

#[tokio::test]
async fn join_request_pages_ack_only_first_page_and_keep_group_positions() {
    let (a, _t) = adapter();
    for (identity, kp_ref) in [(ALICE, "a"), (BOB, "b")] {
        seed_kp(&a, identity, kp_ref);
        for gid in ["ga", "gb"] {
            a.store_join_request(
                StoreJoinRequestInput {
                    gid: gid.into(),
                    kp_ref: kp_ref.into(),
                },
                identity,
            )
            .unwrap();
        }
    }
    let groups = || {
        ["ga", "gb"]
            .into_iter()
            .map(|gid| FetchManyPendingJoinRequestsGroupInput {
                gid: gid.into(),
                cursor: None,
            })
            .collect::<Vec<_>>()
    };
    let ack_at = a
        .coordinator()
        .fetch_pending_join_requests("ga", &[])
        .unwrap()
        .into_iter()
        .find(|request| request.requester_stable_pubkey == ALICE)
        .unwrap()
        .created_at;
    let first = a
        .fetch_many_pending_join_requests(
            FetchManyPendingJoinRequestsInput {
                groups: groups(),
                consumed: Some(vec![ConsumedJoinRequestWithGroupRef {
                    gid: "ga".into(),
                    pk: ALICE.into(),
                    at: ack_at,
                }]),
                limit: Some(2),
            },
            ALICE,
        )
        .unwrap();
    assert_eq!(first.requests.len(), 2);
    assert_eq!(first.requests[0].pk, BOB);
    let next = first.next.unwrap();
    assert_eq!(next.groups.len(), 1);
    assert_eq!(next.groups[0].gid, "gb");
    let second = a
        .fetch_many_pending_join_requests(
            FetchManyPendingJoinRequestsInput {
                groups: next.groups,
                consumed: None,
                limit: Some(next.limit),
            },
            ALICE,
        )
        .unwrap();
    assert_eq!(second.requests.len(), 1);
    assert_eq!(second.requests[0].pk, BOB);
    assert!(second.next.is_none());
}

#[tokio::test]
async fn message_snapshot_covers_groups_not_reached_by_first_page() {
    let (a, _t) = adapter();
    a.post_group_message(
        PostGroupMessageInput {
            gid: "ga".into(),
            msg_64: base64_encode(&[1]),
        },
        ALICE,
    )
    .unwrap();
    for byte in 1..=2 {
        a.post_group_message(
            PostGroupMessageInput {
                gid: "gb".into(),
                msg_64: base64_encode(&[byte]),
            },
            ALICE,
        )
        .unwrap();
    }
    let groups = || {
        ["ga", "gb"]
            .into_iter()
            .map(|gid| FetchGroupMessagesInput {
                gid: gid.into(),
                ..Default::default()
            })
            .collect::<Vec<_>>()
    };
    let first = a
        .fetch_many_group_messages(
            FetchManyGroupMessagesInput {
                groups: groups(),
                limit: Some(1),
            },
            ALICE,
        )
        .unwrap();
    let next = first.next.unwrap();
    assert_eq!(next.groups.len(), 1);
    assert_eq!(next.groups[0].gid, "gb");
    assert!(next.groups[0].before.is_some());
    a.post_group_message(
        PostGroupMessageInput {
            gid: "gb".into(),
            msg_64: base64_encode(&[3]),
        },
        ALICE,
    )
    .unwrap();
    let second = a
        .fetch_many_group_messages(
            FetchManyGroupMessagesInput {
                groups: next.groups,
                limit: Some(10),
            },
            ALICE,
        )
        .unwrap();
    assert_eq!(second.messages.len(), 2);
    assert!(second.messages.iter().all(|message| message.cursor <= 2));
}

#[tokio::test]
async fn byte_budget_does_not_skip_an_oversized_record() {
    let (a, _t) = adapter();
    a.post_group_message(
        PostGroupMessageInput {
            gid: "small".into(),
            msg_64: base64_encode(&[1]),
        },
        ALICE,
    )
    .unwrap();
    let large = vec![7; 300 * 1024];
    a.post_group_message(
        PostGroupMessageInput {
            gid: "large".into(),
            msg_64: base64_encode(&large),
        },
        ALICE,
    )
    .unwrap();
    let groups = || {
        ["small", "large"]
            .into_iter()
            .map(|gid| FetchGroupMessagesInput {
                gid: gid.into(),
                ..Default::default()
            })
            .collect::<Vec<_>>()
    };
    let first = a
        .fetch_many_group_messages(
            FetchManyGroupMessagesInput {
                groups: groups(),
                limit: Some(10),
            },
            ALICE,
        )
        .unwrap();
    assert_eq!(first.messages.len(), 1);
    assert_eq!(first.messages[0].gid, "small");
    let next = first.next.unwrap();
    assert_eq!(next.groups[0].after, None);
    let second = a
        .fetch_many_group_messages(
            FetchManyGroupMessagesInput {
                groups: next.groups,
                limit: next.limit,
            },
            ALICE,
        )
        .unwrap();
    assert_eq!(second.messages.len(), 1);
    assert_eq!(second.messages[0].gid, "large");
    assert!(second.next.is_none());
}

#[tokio::test]
async fn welcome_retries_are_idempotent_but_distinct_rows_have_unique_times() {
    let (a, _t) = adapter();
    let input = StoreWelcomeInput {
        target_pk: ALICE.into(),
        kp_ref: "kp".into(),
        welcome_64: base64_encode(b"welcome"),
        after: None,
    };
    let first = a.store_welcome(input.clone(), BOB).unwrap();
    let retry = a.store_welcome(input, BOB).unwrap();
    assert_eq!(retry.at, first.at);
    let distinct = a
        .store_welcome(
            StoreWelcomeInput {
                target_pk: ALICE.into(),
                kp_ref: "kp".into(),
                welcome_64: base64_encode(b"different"),
                after: None,
            },
            BOB,
        )
        .unwrap();
    assert!(distinct.at > first.at);
}

#[tokio::test]
async fn duplicate_last_resort_ref_does_not_evict_existing_package() {
    let (a, _t) = adapter();
    let kp_64 = base64_encode(&hex::decode(include_fixture_hex("last_resort_bob")).unwrap());
    let input = PublishKeyPackageInput {
        kp_ref: "same".into(),
        kp_64,
    };
    a.publish_key_package(input.clone(), BOB, Some(event(BOB)))
        .await
        .unwrap();
    assert!(a
        .publish_key_package(input, BOB, Some(event(BOB)))
        .await
        .is_err());
    assert!(a.coordinator().get_key_package("same").unwrap().is_some());
}

#[tokio::test]
async fn duplicate_groups_are_rejected() {
    let (a, _t) = adapter();
    let groups = vec![
        FetchGroupMessagesInput {
            gid: "g".into(),
            ..Default::default()
        },
        FetchGroupMessagesInput {
            gid: "g".into(),
            ..Default::default()
        },
    ];
    assert!(a
        .fetch_many_group_messages(
            FetchManyGroupMessagesInput {
                groups,
                limit: None
            },
            ALICE,
        )
        .is_err());
}

#[tokio::test]
async fn decoded_payload_limits_are_exact() {
    let (a, _t) = adapter();
    let at_limit = base64_encode(&vec![7; 1024 * 1024]);
    let over_limit = base64_encode(&vec![7; 1024 * 1024 + 1]);
    assert!(a
        .post_group_message(
            PostGroupMessageInput {
                gid: "payload-limit".into(),
                msg_64: at_limit,
            },
            ALICE,
        )
        .is_ok());
    assert!(matches!(
        a.post_group_message(
            PostGroupMessageInput {
                gid: "payload-limit".into(),
                msg_64: over_limit,
            },
            ALICE,
        ),
        Err(AdapterError::InvalidMessage)
    ));

    let over_key_package = base64_encode(&vec![7; 64 * 1024 + 1]);
    assert!(matches!(
        a.publish_key_package(
            PublishKeyPackageInput {
                kp_ref: "over".into(),
                kp_64: over_key_package,
            },
            BOB,
            Some(event(BOB)),
        )
        .await,
        Err(AdapterError::InvalidKeyPackage)
    ));
    assert!(matches!(
        a.store_welcome(
            StoreWelcomeInput {
                target_pk: ALICE.into(),
                kp_ref: "over".into(),
                welcome_64: base64_encode(&vec![7; 1024 * 1024 + 1]),
                after: None,
            },
            BOB,
        ),
        Err(AdapterError::InvalidWelcome)
    ));
}

#[test]
fn join_request_acks_outside_requested_groups_are_rejected() {
    let (a, _t) = adapter();
    let result = a.fetch_many_pending_join_requests(
        FetchManyPendingJoinRequestsInput {
            groups: vec![FetchManyPendingJoinRequestsGroupInput {
                gid: "guarded".into(),
                ..Default::default()
            }],
            consumed: Some(vec![ConsumedJoinRequestWithGroupRef {
                gid: "other-group".into(),
                pk: "pk".into(),
                at: 1,
            }]),
            limit: Some(2),
        },
        ALICE,
    );
    assert!(result.is_err());
}

// ── helpers ─────────────────────────────────────────────────────────

fn base64_encode(b: &[u8]) -> String {
    use base64::{engine::general_purpose::STANDARD, Engine as _};
    STANDARD.encode(b)
}

/// Load a key-package fixture's hex from the cordn-core fixture file by name.
fn include_fixture_hex(name: &str) -> String {
    let json: serde_json::Value = serde_json::from_str(include_str!(
        "../../cordn-core/tests/fixtures/key_packages.json"
    ))
    .expect("fixture json");
    json["fixtures"]
        .as_array()
        .unwrap()
        .iter()
        .find(|f| f["name"].as_str() == Some(name))
        .unwrap_or_else(|| panic!("fixture {name} not found"))["bytes_hex"]
        .as_str()
        .unwrap()
        .to_owned()
}
