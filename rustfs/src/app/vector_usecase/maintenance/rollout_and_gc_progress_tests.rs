// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::fault_test::observed_bucket_accounted_usage;
use super::*;
use crate::app::storage_api::object_usecase::{StorageObjectOptions, contract::object::ObjectOperations as _};
use crate::app::storage_api::test::{
    RUSTFS_META_BUCKET,
    bucket::quota::{BucketQuota, checker::QuotaChecker},
    contract::{list::ListOperations as _, object::ObjectIO as _},
    data_usage::{apply_bucket_usage_memory_overlay, seed_bucket_usage_memory_for_test},
    set_disk::{initialize_quota_ledger_for_test, retry_quota_reconciliation_for_test},
};
use crate::app::storage_api::vector_usecase::StorageError;
use crate::app::vector_usecase::DefaultVectorUsecase;
use crate::vector::pagination::ParsedToken;
use crate::vector::protocol::Response;
use rustfs_config::server_config::Config;
use std::collections::{BTreeMap, BTreeSet};
use std::num::{NonZeroU16, NonZeroUsize};
use time::{Duration, OffsetDateTime};
use tokio::time::{Duration as TokioDuration, Instant, timeout};

#[test]
#[serial_test::serial(vector_maintenance)]
fn interleaved_multi_page_gc_scans_preserve_progress_and_reclaim_later_pages() {
    run_large_stack_test("vector-interleaved-multi-page-gc", || async {
        let fixture = Fixture::new().await;
        let bucket_name = format!("interleaved-{}", uuid::Uuid::new_v4().simple());
        fixture
            .execute(Request::CreateVectorBucket(
                serde_json::from_value(json!({"vectorBucketName": bucket_name})).unwrap(),
            ))
            .await
            .unwrap();

        for index_name in ["interleaved.a", "interleaved.b"] {
            fixture
                .execute(Request::CreateIndex(
                    serde_json::from_value(json!({
                        "vectorBucketName": bucket_name,
                        "indexName": index_name,
                        "dataType": "float32",
                        "dimension": 2,
                        "distanceMetric": "euclidean"
                    }))
                    .unwrap(),
                ))
                .await
                .unwrap();
            fixture
                .execute(Request::PutVectors(
                    serde_json::from_value(json!({
                        "vectorBucketName": bucket_name,
                        "indexName": index_name,
                        "vectors": [
                            {"key": "live-0", "data": {"float32": [1.0, 2.0]}},
                            {"key": "live-1", "data": {"float32": [3.0, 4.0]}}
                        ]
                    }))
                    .unwrap(),
                ))
                .await
                .unwrap();
        }

        let bucket_req = Request::GetVectorBucket(serde_json::from_value(json!({"vectorBucketName": bucket_name})).unwrap());
        let admitted = fixture.service.admit(fixture.verified(bucket_req)).await.unwrap();
        let bucket = admitted.bucket.as_ref().unwrap().clone();
        drop(admitted);

        let native = fixture.app.object_store();
        let backend = Backend::new_with_managed_candidate_reader(
            native.clone(),
            Arc::new(crate::app::vector_usecase::dataset::CandidateReader::default()),
        );
        let catalog = Arc::new(Catalog::for_vector_scope(backend.clone(), bucket.clone()).await.unwrap());
        let (sys_id, _) = resolve_identity(&fixture.app, "").await.unwrap();
        let exec_id = VectorMaintenanceExecutionIdentityV1::try_new(sys_id.account().into(), *sys_id.user_generation()).unwrap();
        let config = VectorMaintenanceRuntimeConfig {
            enabled: false,
            resources_per_pass: NonZeroUsize::new(1).unwrap(),
            text_build_requests: Some(Arc::new(VectorTextBuildRequests::default())),
            ..Default::default()
        };
        let source = Arc::new(source::MaintenanceSource {
            app: fixture.app.clone(),
            backend: backend.clone(),
            identity: exec_id.clone(),
            policy: config.job_policy().unwrap(),
            gc_scan: source::GcContinuationState::default(),
        });
        let executor = Arc::new(MaintenanceExecutor::new(
            fixture.app.clone(),
            sys_id,
            fixture.service.limits,
            source.clone(),
        ));

        let ns = Namespace::parse("indexes").unwrap();
        let enroll_index = async |index_name: &str| {
            let parsed_name = CatalogName::parse(index_name).unwrap();
            let (guard, entry) = catalog.begin_vector_operation(&bucket, &ns, &parsed_name).await.unwrap();
            let identity = entry.head().resource_identity().clone();
            drop(guard);
            let head = VectorMaintenanceHeadV1::from_entry(&entry).unwrap();
            executor
                .prepare(
                    catalog.clone(),
                    VectorMaintenancePreparationAction::EnrollCurrent {
                        commit_id: vector_maintenance_enroll_commit_id(&identity, &head).unwrap(),
                        expected: Box::new(entry),
                    },
                    fresh_control(),
                )
                .await
                .unwrap();
            let snapshot = catalog
                .read_vector_maintenance_resource(&identity, &ns, &parsed_name)
                .await
                .unwrap();
            let resource = VectorMaintenanceResourceV1::try_new(&identity, &ns, &parsed_name).unwrap();
            (identity, resource, snapshot.head().unwrap().clone())
        };

        let (id_a, res_a, head_a) = enroll_index("interleaved.a").await;
        let (id_b, res_b, head_b) = enroll_index("interleaved.b").await;
        let storage_bucket = id_a.storage_bucket_id().to_owned();
        assert_eq!(storage_bucket, id_b.storage_bucket_id());

        let put_with_age = async |key: &str, age: Duration| {
            backend
                .put_object(&storage_bucket, key, vec![0x5a; 48], TableCatalogPutPrecondition::Any)
                .await
                .unwrap();
            native
                .put_object_metadata(
                    &storage_bucket,
                    key,
                    &StorageObjectOptions {
                        mod_time: Some(OffsetDateTime::now_utc() - age),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            assert!(
                backend
                    .object_metadata(&storage_bucket, key)
                    .await
                    .unwrap()
                    .unwrap()
                    .body_revision
                    .is_some(),
                "seeded candidate must carry logical body revision"
            );
        };

        // Seed >32 fresh unexpired objects sorting lexicographically FIRST so page 1 (32 objects)
        // contains zero eligible targets, followed by 38 aged eligible objects spanning pages 2 and 3.
        let seed_multi_page_candidates = async |identity: &CatalogResourceIdentity, epoch_tag: u8| {
            let mut fresh_keys = Vec::new();
            let mut aged_keys = Vec::new();
            if epoch_tag == 1 {
                for idx in 0..35_usize {
                    let key = format!("{}data/0000-fresh-{idx:03}.lance", identity.dataset_prefix());
                    put_with_age(&key, Duration::minutes(2)).await;
                    fresh_keys.push(key);
                }
            }
            for idx in 0..32_usize {
                let key = format!("{}data/zzzz-aged-r{epoch_tag}-{idx:03}.lance", identity.dataset_prefix());
                put_with_age(&key, Duration::hours(2)).await;
                aged_keys.push(key);
            }
            for idx in 0..6_usize {
                let session_hex = format!("f{epoch_tag:01x}{idx:062x}");
                assert_eq!(session_hex.len(), 64);
                let key = format!(".rustfs-table/{}/query-results/{session_hex}.session", identity.table_id().as_str());
                put_with_age(&key, Duration::hours(2)).await;
                aged_keys.push(key);
            }
            (fresh_keys, aged_keys)
        };

        let (fresh_a, aged_a_round1) = seed_multi_page_candidates(&id_a, 1).await;
        let (fresh_b, aged_b_round1) = seed_multi_page_candidates(&id_b, 1).await;

        let run_queued_jobs_for = async |identity: &CatalogResourceIdentity, resource: &VectorMaintenanceResourceV1| {
            let budget = VectorMaintenanceDiscoveryBudget::new(
                CancellationToken::new(),
                Instant::now() + TokioDuration::from_secs(30),
                NonZeroUsize::new(128).unwrap(),
            );
            let (jobs, next) = catalog
                .list_vector_maintenance_jobs(identity, None, NonZeroU16::new(64).unwrap(), &budget)
                .await
                .unwrap()
                .into_parts();
            assert!(next.is_none());
            let mut ran = 0_usize;
            for job in jobs
                .into_iter()
                .filter(|job| *job.job().state() == VectorMaintenanceJobState::Queued)
            {
                let outcome = execute_vector_maintenance_job(
                    catalog.as_ref().clone(),
                    resource.clone(),
                    *job.job().job_id(),
                    VectorMaintenanceWorker::try_new("interleaved-gc".into(), uuid::Uuid::new_v4(), source.identity.clone())
                        .unwrap(),
                    VectorMaintenanceExecutionContext {
                        identity: source.identity.clone(),
                        source: source.clone(),
                        executor: executor.clone(),
                    },
                    fresh_control(),
                )
                .await
                .unwrap();
                assert!(matches!(
                    outcome,
                    VectorMaintenanceWorkerResult::Finished(VectorMaintenanceJobState::Succeeded)
                ));
                ran += 1;
            }
            ran
        };

        // Phase 1: Strictly alternate A and B across multi-page OrphanGc scans while heads stay completely stable.
        // Page 1 on both A and B sees only fresh/live objects (0 queued jobs) and MUST preserve BOTH cursors simultaneously.
        executor
            .prepare(
                catalog.clone(),
                VectorMaintenancePreparationAction::PrepareGc {
                    resource: res_a.clone(),
                    kind: VectorMaintenanceKind::OrphanGc,
                    expected_head: Box::new(head_a.clone()),
                },
                fresh_control(),
            )
            .await
            .unwrap();
        assert_eq!(run_queued_jobs_for(&id_a, &res_a).await, 0, "page 1 of A has only fresh/live objects");
        assert!(source.gc_scan.has_continuation(&res_a, VectorMaintenanceKind::OrphanGc));

        executor
            .prepare(
                catalog.clone(),
                VectorMaintenancePreparationAction::PrepareGc {
                    resource: res_b.clone(),
                    kind: VectorMaintenanceKind::OrphanGc,
                    expected_head: Box::new(head_b.clone()),
                },
                fresh_control(),
            )
            .await
            .unwrap();
        assert_eq!(run_queued_jobs_for(&id_b, &res_b).await, 0, "page 1 of B has only fresh/live objects");
        assert_eq!(
            source.gc_scan.len(),
            2,
            "both multi-page GC scans A and B must retain independent cursors without overwriting each other"
        );
        assert!(source.gc_scan.has_continuation(&res_a, VectorMaintenanceKind::OrphanGc));
        assert!(source.gc_scan.has_continuation(&res_b, VectorMaintenanceKind::OrphanGc));

        // Verify `next_targets` with `limit = 1` rotates fairly across saved multi-page GC continuations A and B.
        let mut rotated_resources = Vec::new();
        for _ in 0..2 {
            let rr_budget = VectorMaintenanceDiscoveryBudget::new(
                CancellationToken::new(),
                Instant::now() + TokioDuration::from_secs(10),
                NonZeroUsize::new(32).unwrap(),
            );
            let mut page = source
                .next_targets(
                    Some(&VectorMaintenanceDiscoveryCursor::default()),
                    NonZeroUsize::new(1).unwrap(),
                    &rr_budget,
                )
                .await
                .unwrap();
            assert_eq!(page.targets.len(), 1);
            let VectorMaintenanceTarget::PrepareGc { resource, kind, .. } = page.targets.pop().unwrap() else {
                panic!("expected saved PrepareGc continuation target");
            };
            assert_eq!(kind, VectorMaintenanceKind::OrphanGc);
            rotated_resources.push(resource);
        }
        assert_eq!(
            rotated_resources,
            vec![res_a.clone(), res_b.clone()],
            "discovery with limit=1 must rotate fairly across active multi-page GC continuations"
        );

        // Continue strictly alternating A -> B -> A -> B across pages 2 and 3 until both scans complete.
        // Note: executing page 2's retirement job increments `maintenance.retirement_count` while keeping
        // `head.binding()` (the live dataset manifest) completely unchanged; `prepare_gc` must preserve
        // and resume each scan's `next_key` cursor across pages 2 and 3 rather than restarting at page 1!
        let current_head_of = async |identity: &CatalogResourceIdentity, index_name: &str| {
            catalog
                .read_vector_maintenance_resource(identity, &ns, &CatalogName::parse(index_name).unwrap())
                .await
                .unwrap()
                .head()
                .unwrap()
                .clone()
        };
        for _turn in 0..2 {
            if source.gc_scan.has_continuation(&res_a, VectorMaintenanceKind::OrphanGc) {
                let current_a = current_head_of(&id_a, "interleaved.a").await;
                assert_eq!(current_a.binding(), head_a.binding(), "live dataset head of A must stay stable");
                executor
                    .prepare(
                        catalog.clone(),
                        VectorMaintenancePreparationAction::PrepareGc {
                            resource: res_a.clone(),
                            kind: VectorMaintenanceKind::OrphanGc,
                            expected_head: Box::new(current_a),
                        },
                        fresh_control(),
                    )
                    .await
                    .unwrap();
                run_queued_jobs_for(&id_a, &res_a).await;
            }
            if source.gc_scan.has_continuation(&res_b, VectorMaintenanceKind::OrphanGc) {
                let current_b = current_head_of(&id_b, "interleaved.b").await;
                assert_eq!(current_b.binding(), head_b.binding(), "live dataset head of B must stay stable");
                executor
                    .prepare(
                        catalog.clone(),
                        VectorMaintenancePreparationAction::PrepareGc {
                            resource: res_b.clone(),
                            kind: VectorMaintenanceKind::OrphanGc,
                            expected_head: Box::new(current_b),
                        },
                        fresh_control(),
                    )
                    .await
                    .unwrap();
                run_queued_jobs_for(&id_b, &res_b).await;
            }
        }
        assert!(
            source.gc_scan.is_empty(),
            "interleaved multi-page scans A and B must both finish pages 2 and 3 in exactly 2 remaining turns (not restart at page 1)"
        );

        for reclaimed in aged_a_round1.iter().chain(aged_b_round1.iter()) {
            assert!(
                matches!(
                    native
                        .get_object_info(&storage_bucket, reclaimed, &StorageObjectOptions::default())
                        .await,
                    Err(StorageError::ObjectNotFound(_, _))
                ),
                "eligible aged object beyond page 1 was not reclaimed during interleaved scans: {reclaimed}"
            );
        }

        // Phase 2: Re-seed 38 more aged objects beyond page 1 on BOTH A and B, and drive the full
        // `VectorMaintenanceScheduler` with `resources_per_pass = 1` (`limit = 1`, `enabled = false`)
        // to prove normal discovery + saved GC continuations interleave fairly without starving later pages!
        let (_, aged_a_round2) = seed_multi_page_candidates(&id_a, 2).await;
        let (_, aged_b_round2) = seed_multi_page_candidates(&id_b, 2).await;

        let mut scheduler =
            VectorMaintenanceScheduler::new(config, backend.clone(), source.clone(), executor.clone(), exec_id, None).unwrap();
        let cancel = CancellationToken::new();
        let scheduler_wait = timeout(TokioDuration::from_secs(90), async {
            for _pass in 0..200_usize {
                scheduler
                    .run_pass(&cancel, Instant::now() + TokioDuration::from_secs(30))
                    .await
                    .unwrap();
                while scheduler.has_in_flight() {
                    scheduler.join_next().await;
                    scheduler.start_ready(&cancel).await.unwrap();
                }

                let mut all_reclaimed = source.gc_scan.is_empty();
                if all_reclaimed {
                    for key in aged_a_round2.iter().chain(aged_b_round2.iter()) {
                        if !matches!(
                            native
                                .get_object_info(&storage_bucket, key, &StorageObjectOptions::default())
                                .await,
                            Err(StorageError::ObjectNotFound(_, _))
                        ) {
                            all_reclaimed = false;
                            break;
                        }
                    }
                }
                if all_reclaimed {
                    return;
                }
            }
            panic!("single-target-per-pass scheduler discovery failed to converge across interleaved multi-page GC scans");
        })
        .await;
        scheduler_wait.expect("scheduler must drain both multi-page GC scans without starvation");
        assert!(scheduler.take_failure().is_none());

        // All 35 fresh page-1 candidates and live committed rows on BOTH indexes must remain intact.
        for preserved in fresh_a.iter().chain(fresh_b.iter()) {
            native
                .get_object_info(&storage_bucket, preserved, &StorageObjectOptions::default())
                .await
                .expect("fresh unexpired page-1 objects must remain untouched");
        }
        for index_name in ["interleaved.a", "interleaved.b"] {
            let Response::GetVectors(live) = fixture
                .execute(Request::GetVectors(
                    serde_json::from_value(json!({
                        "vectorBucketName": bucket_name,
                        "indexName": index_name,
                        "keys": ["live-0", "live-1"],
                        "returnData": true
                    }))
                    .unwrap(),
                ))
                .await
                .unwrap()
            else {
                panic!("expected GetVectors on {index_name}");
            };
            assert_eq!(live.vectors.len(), 2);
        }

        // Phase 3: Regression check for competing GC batch prevention and Superseded Page-1 restart:
        // 1) Prepare an OrphanGc batch on the final page (so `next_key` reaches EOF = None while a Queued GC job is pending).
        // 2) Verify `PrepareGc` rejects a competing GC batch with `Conflict("GC job already pending")`.
        // 3) Advance the live head via `PutVectors` so the pending final-page GC job resolves as `Superseded`,
        //    and verify `gc_scan` schedules a Page-1 restart so `OrphanPrepared` rescans from Page 1 and reclaims the target.
        let superseded_session = format!(".rustfs-table/{}/query-results/{}.session", id_a.table_id().as_str(), "e".repeat(64));
        put_with_age(&superseded_session, Duration::hours(2)).await;
        let head_before_write = current_head_of(&id_a, "interleaved.a").await;
        for _page in 0..2 {
            executor
                .prepare(
                    catalog.clone(),
                    VectorMaintenancePreparationAction::PrepareGc {
                        resource: res_a.clone(),
                        kind: VectorMaintenanceKind::OrphanGc,
                        expected_head: Box::new(head_before_write.clone()),
                    },
                    fresh_control(),
                )
                .await
                .unwrap();
        }
        assert!(
            !source.gc_scan.has_continuation(&res_a, VectorMaintenanceKind::OrphanGc),
            "page 2 must reach EOF on the 38-object prefix while the page-2 OrphanGc job is still Queued"
        );
        let competing = executor
            .prepare(
                catalog.clone(),
                VectorMaintenancePreparationAction::PrepareGc {
                    resource: res_a.clone(),
                    kind: VectorMaintenanceKind::HistoryGc,
                    expected_head: Box::new(head_before_write.clone()),
                },
                fresh_control(),
            )
            .await;
        assert!(
            matches!(
                competing,
                Err(VectorMaintenanceExecutionError::Catalog(TableCatalogStoreError::Conflict(ref msg)))
                    if msg == "GC job already pending"
            ),
            "prepare_gc must reject a competing GC batch while an unfinished GC job exists: {competing:?}"
        );

        fixture
            .execute(Request::PutVectors(
                serde_json::from_value(json!({
                    "vectorBucketName": bucket_name,
                    "indexName": "interleaved.a",
                    "vectors": [{"key": "live-superseded", "data": {"float32": [0.5, 0.5]}}]
                }))
                .unwrap(),
            ))
            .await
            .unwrap();
        assert_eq!(run_queued_jobs_for(&id_a, &res_a).await, 1);
        native
            .get_object_info(&storage_bucket, &superseded_session, &StorageObjectOptions::default())
            .await
            .expect("superseded final-page GC job must not retire objects against a changed head");
        assert!(
            source.gc_scan.has_continuation(&res_a, VectorMaintenanceKind::OrphanGc),
            "superseded final-page GC job must rewind gc_scan to schedule a Page-1 restart"
        );
        let restart_budget = VectorMaintenanceDiscoveryBudget::new(
            CancellationToken::new(),
            Instant::now() + TokioDuration::from_secs(10),
            NonZeroUsize::new(64).unwrap(),
        );
        let (restart_target, restart_stage) = source
            .next_resource_target(&res_a, VectorMaintenanceResourceGcStage::OrphanPrepared, &restart_budget)
            .await
            .unwrap()
            .expect("OrphanPrepared must restart OrphanGc from Page 1 after Superseded instead of returning Terminal");
        assert_eq!(restart_stage, VectorMaintenanceResourceGcStage::OrphanPrepared);
        assert!(matches!(
            restart_target,
            VectorMaintenanceTarget::PrepareGc {
                kind: VectorMaintenanceKind::OrphanGc,
                ..
            }
        ));
        let head_after_write = current_head_of(&id_a, "interleaved.a").await;
        for _page in 0..2 {
            executor
                .prepare(
                    catalog.clone(),
                    VectorMaintenancePreparationAction::PrepareGc {
                        resource: res_a.clone(),
                        kind: VectorMaintenanceKind::OrphanGc,
                        expected_head: Box::new(head_after_write.clone()),
                    },
                    fresh_control(),
                )
                .await
                .unwrap();
        }
        assert_eq!(run_queued_jobs_for(&id_a, &res_a).await, 1);
        assert!(matches!(
            native
                .get_object_info(&storage_bucket, &superseded_session, &StorageObjectOptions::default())
                .await,
            Err(StorageError::ObjectNotFound(_, _))
        ));
    });
}

#[test]
#[serial_test::serial(vector_maintenance)]
fn upgrade_transition_with_enable_off_preserves_pagination_pauses_cleanly_and_recovers_interrupted_retirement_once() {
    temp_env::with_vars(
        [
            (rustfs_config::ENV_S3VECTORS_ENABLE, Some("true")),
            (ENV_S3VECTORS_MAINTENANCE_ENABLE, Some("off")),
            (ENV_S3VECTORS_MAINTENANCE_EXECUTION_ACCOUNT, None),
        ],
        || {
            run_large_stack_test("vector-upgrade-transition-rollback-recovery", || async {
                let fixture = Fixture::new().await;

                let bucket_name = format!("transition-{}", uuid::Uuid::new_v4().simple());
                fixture
                    .execute(Request::CreateVectorBucket(
                        serde_json::from_value(json!({"vectorBucketName": bucket_name})).unwrap(),
                    ))
                    .await
                    .unwrap();

                let bucket_req =
                    Request::GetVectorBucket(serde_json::from_value(json!({"vectorBucketName": bucket_name})).unwrap());
                let admitted = fixture.service.admit(fixture.verified(bucket_req)).await.unwrap();
                let bucket = admitted.bucket.as_ref().unwrap().clone();
                drop(admitted);

                let native = fixture.app.object_store();
                let backend = Backend::new_with_managed_candidate_reader(
                    native.clone(),
                    Arc::new(crate::app::vector_usecase::dataset::CandidateReader::default()),
                );
                let catalog = Arc::new(Catalog::for_vector_scope(backend.clone(), bucket.clone()).await.unwrap());
                let storage_bucket = bucket.storage_bucket_id().as_str().to_owned();

                const QUOTA_OVERLAY_BASELINE: u64 = 1_000_000;
                let observed_overlay_usage = |target_bucket: &str| {
                    let target_bucket = target_bucket.to_owned();
                    async move {
                        let mut usage = rustfs_data_usage::DataUsageInfo::default();
                        apply_bucket_usage_memory_overlay(&mut usage).await;
                        usage.buckets_usage.get(&target_bucket).map(|entry| entry.size)
                    }
                };
                seed_bucket_usage_memory_for_test(&storage_bucket, QUOTA_OVERLAY_BASELINE).await;
                let metadata_sys = crate::app::storage_api::test::get_global_bucket_metadata_sys().unwrap();
                let mut quota_checker = QuotaChecker::new(metadata_sys);
                quota_checker
                    .set_quota_config(&storage_bucket, BucketQuota::new(Some(64 * 1024 * 1024)))
                    .await
                    .unwrap();
                initialize_quota_ledger_for_test(native.clone(), &storage_bucket)
                    .await
                    .unwrap();

                // Simulate pre-upgrade node (Node A: serving S3 Vectors with enable=off and NO reclamation worker running)
                // and upgraded node (Node B: serving S3 Vectors with enable=off where required reclamation runs automatically).
                let slot_pre_upgrade = crate::runtime_sources::ServerContextSlot::new();
                assert!(slot_pre_upgrade.install(fixture.app.clone()));
                let slot_upgraded = crate::runtime_sources::ServerContextSlot::new();
                assert!(slot_upgraded.install(fixture.app.clone()));
                let node_pre_upgrade =
                    DefaultVectorUsecase::new(slot_pre_upgrade.clone(), fixture.service.limits, NonZeroUsize::new(2).unwrap())
                        .unwrap();
                let node_upgraded =
                    DefaultVectorUsecase::new(slot_upgraded.clone(), fixture.service.limits, NonZeroUsize::new(2).unwrap())
                        .unwrap();

                let exec_on = async |node: &DefaultVectorUsecase, request: Request| {
                    let authorized = node.admit(fixture.verified(request.clone())).await.unwrap();
                    node.execute_authorized(authorized, request).await
                };

                // 1. On pre-upgrade Node A (before any reclamation runs), create `active.index`, write 150 epoch-0 vectors,
                //    issue ListVectors & QueryVectors continuation tokens, and perform 19 overwrites so epoch-0 moves past 16 versions.
                exec_on(
                    &node_pre_upgrade,
                    Request::CreateIndex(
                        serde_json::from_value(json!({
                            "vectorBucketName": bucket_name,
                            "indexName": "active.index",
                            "dataType": "float32",
                            "dimension": 2,
                            "distanceMetric": "euclidean"
                        }))
                        .unwrap(),
                    ),
                )
                .await
                .unwrap();

                let epoch0_vectors = (0..150_usize)
                    .map(|i| {
                        json!({
                            "key": format!("row-{i:03}"),
                            "data": {"float32": [i as f32, 1.0]},
                            "metadata": {"epoch": 0, "slot": i}
                        })
                    })
                    .collect::<Vec<_>>();
                exec_on(
                    &node_pre_upgrade,
                    Request::PutVectors(
                        serde_json::from_value(json!({
                            "vectorBucketName": bucket_name,
                            "indexName": "active.index",
                            "vectors": epoch0_vectors
                        }))
                        .unwrap(),
                    ),
                )
                .await
                .unwrap();

                let ns = Namespace::parse("indexes").unwrap();
                let active_name = CatalogName::parse("active.index").unwrap();
                let (guard, active_snap_entry) = catalog.begin_vector_operation(&bucket, &ns, &active_name).await.unwrap();
                let active_id = active_snap_entry.head().resource_identity().clone();
                let epoch0_manifest = active_snap_entry.head().metadata().object_key().as_str().to_owned();
                drop(guard);
                let active_data_prefix = format!("{}data/", active_id.dataset_prefix());
                let epoch0_data_list = native
                    .clone()
                    .list_objects_v2(&storage_bucket, &active_data_prefix, None, None, 32, false, None, false)
                    .await
                    .unwrap();
                assert_eq!(epoch0_data_list.objects.len(), 1);
                let epoch0_data_file = epoch0_data_list.objects[0].name.clone();

                let Response::ListVectors(pre_list_p1) = exec_on(
                    &node_pre_upgrade,
                    Request::ListVectors(
                        serde_json::from_value(json!({
                            "vectorBucketName": bucket_name,
                            "indexName": "active.index",
                            "maxResults": 50,
                            "returnMetadata": true
                        }))
                        .unwrap(),
                    ),
                )
                .await
                .unwrap() else {
                    panic!("expected pre-upgrade ListVectors page 1");
                };
                assert_eq!(pre_list_p1.vectors.len(), 50);
                let list_token_1 = pre_list_p1.next_token.expect("pre-upgrade list token 1");
                let list_session_id = ParsedToken::parse(&list_token_1).unwrap().session_id().to_owned();
                let list_session_key =
                    format!(".rustfs-table/{}/query-results/{list_session_id}.session", active_id.table_id().as_str());

                let Response::QueryVectors(pre_query_p1) = exec_on(
                    &node_pre_upgrade,
                    Request::QueryVectors(
                        serde_json::from_value(json!({
                            "vectorBucketName": bucket_name,
                            "indexName": "active.index",
                            "topK": 140,
                            "queryVector": {"float32": [0.0, 1.0]},
                            "returnMetadata": true
                        }))
                        .unwrap(),
                    ),
                )
                .await
                .unwrap() else {
                    panic!("expected pre-upgrade QueryVectors page 1");
                };
                assert_eq!(pre_query_p1.vectors.len(), 100);
                let query_token_1 = pre_query_p1.next_token.expect("pre-upgrade query token 1");

                // Supersede all 150 epoch-0 rows and advance >18 versions while tokens remain within the 1h retention window.
                for round in 0..19_usize {
                    let updates = if round < 3 {
                        let start = round * 50;
                        (start..start + 50)
                            .map(|i| {
                                json!({
                                    "key": format!("row-{i:03}"),
                                    "data": {"float32": [500.0 + i as f32, 2.0]},
                                    "metadata": {"epoch": round + 1, "slot": i}
                                })
                            })
                            .collect::<Vec<_>>()
                    } else {
                        vec![json!({
                            "key": format!("post-{round:02}"),
                            "data": {"float32": [800.0 + round as f32, 3.0]},
                            "metadata": {"epoch": round + 1}
                        })]
                    };
                    exec_on(
                        &node_pre_upgrade,
                        Request::PutVectors(
                            serde_json::from_value(json!({
                                "vectorBucketName": bucket_name,
                                "indexName": "active.index",
                                "vectors": updates
                            }))
                            .unwrap(),
                        ),
                    )
                    .await
                    .unwrap();
                }

                // Seed one already-expired orphan file on `active.index` before upgrading Node B so reclamation executes
                // immediately on Node B under `enable=off` while `list_token_1` & `query_token_1` stay protected by retention!
                let pre_aged_orphan = format!("{}data/zzzz-pre-upgrade-orphan.lance", active_id.dataset_prefix());
                backend
                    .put_object(&storage_bucket, &pre_aged_orphan, vec![0x33; 64], TableCatalogPutPrecondition::Any)
                    .await
                    .unwrap();
                let two_hours_ago = OffsetDateTime::now_utc() - Duration::hours(2);
                native
                    .put_object_metadata(
                        &storage_bucket,
                        &pre_aged_orphan,
                        &StorageObjectOptions {
                            mod_time: Some(two_hours_ago),
                            ..Default::default()
                        },
                    )
                    .await
                    .unwrap();

                // 2. Start upgraded Node B with `enable=off`: required reclamation runs automatically for `pre_aged_orphan`,
                //    while retention-protected `list_token_1` and `query_token_1` resume cleanly across upgraded & pre-upgrade nodes!
                let shutdown_upgraded = CancellationToken::new();
                let runtime_upgraded = spawn(slot_upgraded.clone(), None, &shutdown_upgraded);
                timeout(TokioDuration::from_secs(90), async {
                    loop {
                        if matches!(
                            native
                                .get_object_info(&storage_bucket, &pre_aged_orphan, &StorageObjectOptions::default())
                                .await,
                            Err(StorageError::ObjectNotFound(_, _))
                        ) {
                            let poll_budget = VectorMaintenanceDiscoveryBudget::new(
                                CancellationToken::new(),
                                Instant::now() + TokioDuration::from_secs(10),
                                NonZeroUsize::new(128).unwrap(),
                            );
                            let (poll_jobs, _) = catalog
                                .list_vector_maintenance_jobs(&active_id, None, NonZeroU16::new(64).unwrap(), &poll_budget)
                                .await
                                .unwrap()
                                .into_parts();
                            if !poll_jobs.is_empty()
                                && poll_jobs
                                    .iter()
                                    .all(|j| *j.job().state() == VectorMaintenanceJobState::Succeeded)
                            {
                                break;
                            }
                        }
                        tokio::time::sleep(TokioDuration::from_millis(150)).await;
                    }
                })
                .await
                .expect("upgraded node with enable=off must automatically reclaim aged unreferenced objects");

                // Resume pre-upgrade `list_token_1` on upgraded Node B (page 2) and then back on pre-upgrade Node A (page 3)!
                let Response::ListVectors(list_p2_on_upgraded) = exec_on(
                    &node_upgraded,
                    Request::ListVectors(
                        serde_json::from_value(json!({
                            "vectorBucketName": bucket_name,
                            "indexName": "active.index",
                            "maxResults": 50,
                            "returnMetadata": true,
                            "nextToken": list_token_1
                        }))
                        .unwrap(),
                    ),
                )
                .await
                .unwrap() else {
                    panic!("expected ListVectors page 2 on upgraded node");
                };
                assert_eq!(list_p2_on_upgraded.vectors.len(), 50);
                let list_token_2 = list_p2_on_upgraded.next_token.expect("list token 2");

                let Response::ListVectors(list_p3_on_pre_upgrade) = exec_on(
                    &node_pre_upgrade,
                    Request::ListVectors(
                        serde_json::from_value(json!({
                            "vectorBucketName": bucket_name,
                            "indexName": "active.index",
                            "maxResults": 50,
                            "returnMetadata": true,
                            "nextToken": list_token_2
                        }))
                        .unwrap(),
                    ),
                )
                .await
                .unwrap() else {
                    panic!("expected ListVectors page 3 on pre-upgrade node");
                };
                assert_eq!(list_p3_on_pre_upgrade.vectors.len(), 50);
                assert!(list_p3_on_pre_upgrade.next_token.is_none());

                let mut all_paginated = pre_list_p1.vectors;
                all_paginated.extend(list_p2_on_upgraded.vectors);
                all_paginated.extend(list_p3_on_pre_upgrade.vectors);
                assert_eq!(all_paginated.len(), 150);
                for item in &all_paginated {
                    assert_eq!(item.metadata.as_ref().unwrap()["epoch"], json!(0));
                }

                let Response::QueryVectors(query_p2_on_upgraded) = exec_on(
                    &node_upgraded,
                    Request::QueryVectors(
                        serde_json::from_value(json!({
                            "vectorBucketName": bucket_name,
                            "indexName": "active.index",
                            "topK": 140,
                            "queryVector": {"float32": [0.0, 1.0]},
                            "returnMetadata": true,
                            "nextToken": query_token_1
                        }))
                        .unwrap(),
                    ),
                )
                .await
                .unwrap() else {
                    panic!("expected QueryVectors page 2 on upgraded node");
                };
                assert_eq!(query_p2_on_upgraded.vectors.len(), 40);
                assert!(query_p2_on_upgraded.next_token.is_none());
                for item in &query_p2_on_upgraded.vectors {
                    assert_eq!(item.metadata.as_ref().unwrap()["epoch"], json!(0));
                }

                crate::startup_shutdown::stop_catalog_background_task(Some(runtime_upgraded))
                    .await
                    .unwrap();

                // 3. Expire retention on superseded epoch-0 commit logs, manifests, data fragment, and old sessions,
                //    run reclamation under `enable=off`, and verify fresh reads (`GetVectors`, `ListVectors`, `QueryVectors`) afterwards!
                let (sys_id, _) = resolve_identity(&fixture.app, "").await.unwrap();
                let exec_id =
                    VectorMaintenanceExecutionIdentityV1::try_new(sys_id.account().into(), *sys_id.user_generation()).unwrap();
                let policy = VectorMaintenancePolicyV1::try_new(900, 60, 3, 1, 1).unwrap();
                let helper_source = Arc::new(source::MaintenanceSource {
                    app: fixture.app.clone(),
                    backend: backend.clone(),
                    identity: exec_id.clone(),
                    policy,
                    gc_scan: source::GcContinuationState::default(),
                });
                let helper_executor =
                    MaintenanceExecutor::new(fixture.app.clone(), sys_id, fixture.service.limits, helper_source.clone());
                let helper_control = fresh_control();

                let (live_guard, live_active_entry) = catalog.begin_vector_operation(&bucket, &ns, &active_name).await.unwrap();
                let live_commit_suffix = format!("{}.json", live_active_entry.head().version_token().as_str());
                let (_, adapter) = helper_executor
                    .preparation_adapter(
                        catalog.clone(),
                        Arc::new(live_guard),
                        uuid::Uuid::new_v4(),
                        crate::app::object::ManagedMaintenancePreparationPurpose::GarbageCollectionPlanning,
                        helper_control.clone(),
                    )
                    .await
                    .unwrap();
                let live_refs: BTreeSet<String> = adapter
                    .collect_candidate_references(
                        live_active_entry.head().metadata(),
                        live_active_entry.head().format_descriptor(),
                    )
                    .await
                    .unwrap()
                    .into_iter()
                    .map(|r| r.object_key().as_str().to_owned())
                    .collect();
                drop(adapter);

                let backdate = async |target_bucket: &str, key: &str| {
                    native
                        .put_object_metadata(
                            target_bucket,
                            key,
                            &StorageObjectOptions {
                                mod_time: Some(two_hours_ago),
                                ..Default::default()
                            },
                        )
                        .await
                        .unwrap();
                };
                let paths = crate::table_catalog::test_support::vector_catalog_paths();
                let commit_prefix = paths.commit_log_entries_prefix(&storage_bucket, active_id.table_id().as_str());
                let commit_objs = native
                    .clone()
                    .list_objects_v2(RUSTFS_META_BUCKET, &commit_prefix, None, None, 1000, false, None, false)
                    .await
                    .unwrap();
                for obj in &commit_objs.objects {
                    if !obj.name.ends_with(&live_commit_suffix) {
                        backdate(RUSTFS_META_BUCKET, &obj.name).await;
                    }
                }
                let active_prefix = format!(".rustfs-table/{}/", active_id.table_id().as_str());
                let active_objs = native
                    .clone()
                    .list_objects_v2(&storage_bucket, &active_prefix, None, None, 1000, false, None, false)
                    .await
                    .unwrap();
                for obj in &active_objs.objects {
                    if !live_refs.contains(&obj.name) {
                        backdate(&storage_bucket, &obj.name).await;
                    }
                }

                let shutdown_reclaim = CancellationToken::new();
                let runtime_reclaim = spawn(slot_upgraded.clone(), None, &shutdown_reclaim);
                let reclaim_wait = timeout(TokioDuration::from_secs(60), async {
                    loop {
                        let mut reclaimed_all = true;
                        for key in [&epoch0_manifest, &epoch0_data_file, &list_session_key] {
                            if !matches!(
                                native
                                    .get_object_info(&storage_bucket, key, &StorageObjectOptions::default())
                                    .await,
                                Err(StorageError::ObjectNotFound(_, _))
                            ) {
                                reclaimed_all = false;
                                break;
                            }
                        }
                        if reclaimed_all {
                            let poll_budget = VectorMaintenanceDiscoveryBudget::new(
                                CancellationToken::new(),
                                Instant::now() + TokioDuration::from_secs(10),
                                NonZeroUsize::new(128).unwrap(),
                            );
                            let (poll_jobs, _) = catalog
                                .list_vector_maintenance_jobs(&active_id, None, NonZeroU16::new(64).unwrap(), &poll_budget)
                                .await
                                .unwrap()
                                .into_parts();
                            if !poll_jobs.is_empty()
                                && poll_jobs
                                    .iter()
                                    .all(|j| *j.job().state() == VectorMaintenanceJobState::Succeeded)
                            {
                                break;
                            }
                        }
                        tokio::time::sleep(TokioDuration::from_millis(150)).await;
                    }
                })
                .await;
                let stop_reclaim = crate::startup_shutdown::stop_catalog_background_task(Some(runtime_reclaim)).await;
                if reclaim_wait.is_err() {
                    let mut remaining_keys = Vec::new();
                    for (label, key) in [
                        ("epoch0_manifest", &epoch0_manifest),
                        ("epoch0_data_file", &epoch0_data_file),
                        ("list_session_key", &list_session_key),
                    ] {
                        if native
                            .get_object_info(&storage_bucket, key, &StorageObjectOptions::default())
                            .await
                            .is_ok()
                        {
                            remaining_keys.push(format!("{label}:{key}"));
                        }
                    }
                    let poll_budget = VectorMaintenanceDiscoveryBudget::new(
                        CancellationToken::new(),
                        Instant::now() + TokioDuration::from_secs(10),
                        NonZeroUsize::new(128).unwrap(),
                    );
                    let (poll_jobs, _) = catalog
                        .list_vector_maintenance_jobs(&active_id, None, NonZeroU16::new(64).unwrap(), &poll_budget)
                        .await
                        .unwrap()
                        .into_parts();
                    let job_summaries: Vec<String> = poll_jobs
                        .iter()
                        .map(|j| format!("{:?}:{:?}:attempt={}", j.job().kind(), j.job().state(), j.job().attempt()))
                        .collect();
                    panic!(
                        "expired epoch-0 reclamation timed out: stop={stop_reclaim:?}, remaining={remaining_keys:?}, jobs={job_summaries:?}"
                    );
                }
                stop_reclaim.unwrap();

                // Verify fresh reads after reclamation (`GetVectors`, `ListVectors`, `QueryVectors`)!
                let Response::GetVectors(post_get) = exec_on(
                    &node_upgraded,
                    Request::GetVectors(
                        serde_json::from_value(json!({
                            "vectorBucketName": bucket_name,
                            "indexName": "active.index",
                            "keys": ["row-000", "row-149", "post-18"],
                            "returnMetadata": true
                        }))
                        .unwrap(),
                    ),
                )
                .await
                .unwrap() else {
                    panic!("expected GetVectors after reclamation");
                };
                assert_eq!(post_get.vectors.len(), 3);
                let row0_after = post_get.vectors.iter().find(|v| v.key == "row-000").unwrap();
                assert_eq!(row0_after.metadata, Some(json!({"epoch": 1, "slot": 0})));

                let Response::ListVectors(post_list) = exec_on(
                    &node_upgraded,
                    Request::ListVectors(
                        serde_json::from_value(json!({
                            "vectorBucketName": bucket_name,
                            "indexName": "active.index",
                            "maxResults": 500
                        }))
                        .unwrap(),
                    ),
                )
                .await
                .unwrap() else {
                    panic!("expected fresh ListVectors after reclamation");
                };
                assert_eq!(post_list.vectors.len(), 166); // 150 overwritten + 16 post-03..post-18 rows

                let Response::QueryVectors(post_query) = exec_on(
                    &node_upgraded,
                    Request::QueryVectors(
                        serde_json::from_value(json!({
                            "vectorBucketName": bucket_name,
                            "indexName": "active.index",
                            "topK": 10,
                            "queryVector": {"float32": [500.0, 2.0]},
                            "returnMetadata": true
                        }))
                        .unwrap(),
                    ),
                )
                .await
                .unwrap() else {
                    panic!("expected fresh QueryVectors after reclamation");
                };
                assert_eq!(post_query.vectors.len(), 10);

                // 4. Mid-retirement interruption -> stop/rollback (reclamation paused) -> subsequent upgrade recovery
                //    with ZERO second quota release!
                retry_quota_reconciliation_for_test(native.clone(), &storage_bucket)
                    .await
                    .unwrap();
                let baseline_before_retire_index = observed_bucket_accounted_usage(&fixture.app, &bucket).await;
                let overlay_before_retire_index = observed_overlay_usage(&storage_bucket).await.unwrap();

                exec_on(
                    &node_upgraded,
                    Request::CreateIndex(
                        serde_json::from_value(json!({
                            "vectorBucketName": bucket_name,
                            "indexName": "retire.rollback",
                            "dataType": "float32",
                            "dimension": 2,
                            "distanceMetric": "euclidean"
                        }))
                        .unwrap(),
                    ),
                )
                .await
                .unwrap();
                for batch in 0..3_usize {
                    let vectors = (0..120_usize)
                        .map(|offset| {
                            let id = batch * 120 + offset;
                            json!({
                                "key": format!("ret-{id:04}"),
                                "data": {"float32": [id as f32, batch as f32]},
                                "metadata": {"batch": batch}
                            })
                        })
                        .collect::<Vec<_>>();
                    exec_on(
                        &node_upgraded,
                        Request::PutVectors(
                            serde_json::from_value(json!({
                                "vectorBucketName": bucket_name,
                                "indexName": "retire.rollback",
                                "vectors": vectors
                            }))
                            .unwrap(),
                        ),
                    )
                    .await
                    .unwrap();
                }

                let retire_name = CatalogName::parse("retire.rollback").unwrap();
                let (guard, retire_entry) = catalog.begin_vector_operation(&bucket, &ns, &retire_name).await.unwrap();
                let retire_id = retire_entry.head().resource_identity().clone();
                drop(guard);
                let retire_prefix = format!(".rustfs-table/{}/", retire_id.table_id().as_str());
                let retire_objs = native
                    .clone()
                    .list_objects_v2(&storage_bucket, &retire_prefix, None, None, 1000, false, None, false)
                    .await
                    .unwrap();
                assert!(retire_objs.objects.len() >= 6);
                for obj in &retire_objs.objects {
                    backdate(&storage_bucket, &obj.name).await;
                }

                retry_quota_reconciliation_for_test(native.clone(), &storage_bucket)
                    .await
                    .unwrap();
                let usage_with_retire_index = observed_bucket_accounted_usage(&fixture.app, &bucket).await;
                let retire_index_bytes = usage_with_retire_index
                    .checked_sub(baseline_before_retire_index)
                    .expect("populated retire.rollback must increase accounted quota");
                assert!(retire_index_bytes > 0);
                let overlay_with_retire_index = observed_overlay_usage(&storage_bucket).await.unwrap();
                assert_eq!(
                    overlay_with_retire_index - overlay_before_retire_index,
                    retire_index_bytes,
                    "memory quota overlay delta must equal durable ledger delta for retire.rollback"
                );

                exec_on(
                    &node_upgraded,
                    Request::DeleteIndex(
                        serde_json::from_value(json!({
                            "vectorBucketName": bucket_name,
                            "indexName": "retire.rollback"
                        }))
                        .unwrap(),
                    ),
                )
                .await
                .unwrap();

                let retire_res = VectorMaintenanceResourceV1::try_new(&retire_id, &ns, &retire_name).unwrap();
                let snap0 = catalog
                    .read_vector_maintenance_resource(&retire_id, &ns, &retire_name)
                    .await
                    .unwrap();
                let intent_ref = snap0.observed_object().clone();
                helper_executor
                    .prepare(
                        catalog.clone(),
                        VectorMaintenancePreparationAction::EnrollDeleted {
                            resource: retire_id.clone(),
                            expected_intent: intent_ref.clone(),
                            update_id: vector_maintenance_enroll_deleted_update_id(&retire_id, &intent_ref).unwrap(),
                        },
                        helper_control.clone(),
                    )
                    .await
                    .unwrap();
                let snap1 = catalog
                    .read_vector_maintenance_resource(&retire_id, &ns, &retire_name)
                    .await
                    .unwrap();
                helper_executor
                    .prepare(
                        catalog.clone(),
                        VectorMaintenancePreparationAction::PrepareRecovery {
                            resource: retire_res.clone(),
                            kind: VectorMaintenanceKind::DeleteRecovery,
                            expected_source: VectorMaintenanceSourceV1::try_new(
                                VectorMaintenanceSourceKind::DeleteIntent,
                                snap1.source_intent().unwrap().into(),
                            )
                            .unwrap(),
                        },
                        helper_control.clone(),
                    )
                    .await
                    .unwrap();
                helper_executor
                    .prepare(
                        catalog.clone(),
                        VectorMaintenancePreparationAction::PrepareGc {
                            resource: retire_res.clone(),
                            kind: VectorMaintenanceKind::HistoryGc,
                            expected_head: Box::new(snap1.head().unwrap().clone()),
                        },
                        helper_control.clone(),
                    )
                    .await
                    .unwrap();

                // Execute partial retirement on upgraded Node B (deleting ordinal 0 and releasing partial quota once),
                // then interrupt/stop with an expired lease before rolling back / pausing reclamation!
                let budget = VectorMaintenanceDiscoveryBudget::new(
                    CancellationToken::new(),
                    Instant::now() + TokioDuration::from_secs(30),
                    NonZeroUsize::new(64).unwrap(),
                );
                let (seeded_jobs, _) = catalog
                    .list_vector_maintenance_jobs(&retire_id, None, NonZeroU16::new(16).unwrap(), &budget)
                    .await
                    .unwrap()
                    .into_parts();
                let gc_seeded = seeded_jobs
                    .into_iter()
                    .find(|j| *j.job().kind() == VectorMaintenanceKind::HistoryGc)
                    .expect("seeded HistoryGc job");
                let gc_job_id = *gc_seeded.job().job_id();
                let current_res = catalog
                    .read_vector_maintenance_resource(&retire_id, &ns, &retire_name)
                    .await
                    .unwrap();
                let worker_upgraded_1 =
                    VectorMaintenanceWorker::try_new("upgraded-before-rollback".into(), uuid::Uuid::new_v4(), exec_id.clone())
                        .unwrap();
                let VectorMaintenanceClaimOutcome::Acquired(work) = catalog
                    .claim_vector_maintenance_job(
                        &retire_id,
                        gc_job_id,
                        VectorMaintenanceClaimCondition::from_snapshot(&gc_seeded, current_res),
                        worker_upgraded_1,
                        uuid::Uuid::new_v4(),
                    )
                    .await
                    .unwrap()
                else {
                    panic!("claim HistoryGc before rollback");
                };
                let dispatch = Arc::new(catalog.begin_vector_maintenance_dispatch(work.lease()).await.unwrap());
                let partial_progress = helper_executor
                    .execute_gc_single_target_for_test(catalog.clone(), &work, helper_control.clone().with_dispatch(dispatch))
                    .await
                    .unwrap();
                assert_ne!(*partial_progress.state(), VectorRetirementProgressState::Completed);
                assert!(partial_progress.targets().len() >= 2);
                assert_eq!(*partial_progress.targets()[0].state(), VectorRetirementTargetState::DeleteCommitted);
                assert!(
                    partial_progress.targets()[1..]
                        .iter()
                        .all(|t| *t.state() == VectorRetirementTargetState::Pending)
                );

                let overlay_after_partial = observed_overlay_usage(&storage_bucket).await.unwrap();
                assert!(
                    overlay_after_partial < overlay_with_retire_index && overlay_after_partial > overlay_before_retire_index,
                    "partial retirement must release quota for ordinal 0 only before rollback"
                );

                // Expire the interrupted lease on disk across the stop/rollback window.
                let latest_job = catalog
                    .read_vector_maintenance_job(&retire_id, gc_job_id)
                    .await
                    .unwrap()
                    .unwrap();
                let mut json_job = serde_json::to_value(latest_job.job()).unwrap();
                let past_exp = OffsetDateTime::now_utc() - Duration::seconds(5);
                let past_hb = past_exp - Duration::seconds(*latest_job.job().policy().lease_timeout_seconds() as i64);
                let fmt_ts = |ts: OffsetDateTime| {
                    format!(
                        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}.{:09}Z",
                        ts.year(),
                        u8::from(ts.month()),
                        ts.day(),
                        ts.hour(),
                        ts.minute(),
                        ts.second(),
                        ts.nanosecond()
                    )
                };
                let hb_str = fmt_ts(past_hb);
                let exp_str = fmt_ts(past_exp);
                json_job["created_at"] = json!(hb_str);
                json_job["updated_at"] = json!(hb_str);
                json_job["lease"]["claimed_at"] = json!(hb_str);
                json_job["lease"]["heartbeat_at"] = json!(hb_str);
                json_job["lease"]["expires_at"] = json!(exp_str);
                let expired_job =
                    decode_vector_maintenance_record::<VectorMaintenanceJobV1>(&serde_json::to_vec(&json_job).unwrap()).unwrap();
                backend
                    .put_object(
                        RUSTFS_META_BUCKET,
                        latest_job.observed_object().object_key().as_str(),
                        encode_vector_maintenance_record(&expired_job).unwrap(),
                        TableCatalogPutPrecondition::IfMatch(latest_job.observed_object().etag().unwrap().into()),
                    )
                    .await
                    .unwrap();

                // Simulate rollback / reclamation-paused window: no worker runs while stopped, so quota and remaining
                // Pending objects stay completely unchanged across the stop/rollback window!
                assert_eq!(observed_overlay_usage(&storage_bucket).await, Some(overlay_after_partial));

                // 5. Subsequent upgrade restart (`RUSTFS_S3VECTORS_ENABLE=true`, `enable=off`): fresh ServerContextSlot
                //    discovers the interrupted retirement from `.rustfs.sys`, finishes remaining deletes, and NEVER
                //    releases quota a second time for ordinal 0!
                let slot_reupgraded = crate::runtime_sources::ServerContextSlot::new();
                assert!(slot_reupgraded.install(fixture.app.clone()));
                let shutdown_reupgraded = CancellationToken::new();
                let runtime_reupgraded = spawn(slot_reupgraded.clone(), None, &shutdown_reupgraded);

                let recovery_wait = timeout(TokioDuration::from_secs(90), async {
                    loop {
                        let rem = native
                            .clone()
                            .list_objects_v2(&storage_bucket, &retire_prefix, None, None, 32, false, None, false)
                            .await
                            .unwrap();
                        if rem.objects.is_empty() {
                            let poll_budget = VectorMaintenanceDiscoveryBudget::new(
                                CancellationToken::new(),
                                Instant::now() + TokioDuration::from_secs(10),
                                NonZeroUsize::new(128).unwrap(),
                            );
                            let (poll_jobs, _) = catalog
                                .list_vector_maintenance_jobs(&retire_id, None, NonZeroU16::new(64).unwrap(), &poll_budget)
                                .await
                                .unwrap()
                                .into_parts();
                            if !poll_jobs.is_empty()
                                && poll_jobs
                                    .iter()
                                    .all(|j| *j.job().state() == VectorMaintenanceJobState::Succeeded)
                            {
                                break;
                            }
                        }
                        tokio::time::sleep(TokioDuration::from_millis(150)).await;
                    }
                })
                .await;
                crate::startup_shutdown::stop_catalog_background_task(Some(runtime_reupgraded))
                    .await
                    .unwrap();
                recovery_wait.expect("subsequent upgrade must recover interrupted retirement to completion");

                assert_eq!(
                    observed_overlay_usage(&storage_bucket).await,
                    Some(overlay_before_retire_index),
                    "memory quota overlay must return to exact pre-index level without double-releasing ordinal 0"
                );
                retry_quota_reconciliation_for_test(native.clone(), &storage_bucket)
                    .await
                    .unwrap();
                assert_eq!(
                    observed_bucket_accounted_usage(&fixture.app, &bucket).await,
                    baseline_before_retire_index,
                    "durable quota ledger must return to exact pre-index usage without any second quota release"
                );

                // Inspect persisted retirement progress & authorization records for `retire.rollback` to verify
                // every retired object key released quota at most once and summed to `retire_index_bytes`.
                let final_budget = VectorMaintenanceDiscoveryBudget::new(
                    CancellationToken::new(),
                    Instant::now() + TokioDuration::from_secs(30),
                    NonZeroUsize::new(128).unwrap(),
                );
                let (final_jobs, next) = catalog
                    .list_vector_maintenance_jobs(&retire_id, None, NonZeroU16::new(64).unwrap(), &final_budget)
                    .await
                    .unwrap()
                    .into_parts();
                assert!(next.is_none() && !final_jobs.is_empty());
                for job in &final_jobs {
                    assert!(job.job().kind().is_necessary_maintenance());
                    assert_eq!(*job.job().state(), VectorMaintenanceJobState::Succeeded);
                }
                let maintenance_root = final_jobs[0]
                    .observed_object()
                    .object_key()
                    .as_str()
                    .split_once("/jobs/")
                    .unwrap()
                    .0;
                let progress_prefix = format!("{maintenance_root}/progress/");
                let progress_files = native
                    .clone()
                    .list_objects_v2(RUSTFS_META_BUCKET, &progress_prefix, None, None, 100, false, None, false)
                    .await
                    .unwrap();
                assert!(!progress_files.objects.is_empty());
                let mut accounted_deletes = BTreeMap::<String, usize>::new();
                let mut total_released_bytes = 0_u64;
                for item in progress_files.objects {
                    let mut reader = native
                        .get_object_reader(
                            RUSTFS_META_BUCKET,
                            &item.name,
                            None,
                            http::HeaderMap::new(),
                            &StorageObjectOptions::default(),
                        )
                        .await
                        .unwrap();
                    let mut bytes = Vec::new();
                    tokio::io::AsyncReadExt::read_to_end(&mut reader, &mut bytes).await.unwrap();
                    let progress = decode_vector_maintenance_record::<VectorRetirementProgressV1>(&bytes).unwrap();
                    assert_eq!(*progress.state(), VectorRetirementProgressState::Completed);
                    let progress_json = serde_json::to_value(&progress).unwrap();
                    let auth_key = progress_json["authorization_ref"]["object_key"].as_str().unwrap();
                    let mut auth_reader = native
                        .get_object_reader(
                            RUSTFS_META_BUCKET,
                            auth_key,
                            None,
                            http::HeaderMap::new(),
                            &StorageObjectOptions::default(),
                        )
                        .await
                        .unwrap();
                    let mut auth_bytes = Vec::new();
                    tokio::io::AsyncReadExt::read_to_end(&mut auth_reader, &mut auth_bytes)
                        .await
                        .unwrap();
                    let auth_json: serde_json::Value = serde_json::from_slice(&auth_bytes).unwrap();
                    let auth_targets = auth_json["targets"].as_array().unwrap();
                    for target in progress.targets() {
                        let receipt = target.receipt().as_ref().unwrap();
                        if let Some(accounting) = receipt.accounting() {
                            let object_key = auth_targets[*target.ordinal() as usize]["object_key"]
                                .as_str()
                                .unwrap()
                                .to_owned();
                            *accounted_deletes.entry(object_key).or_default() += 1;
                            let acc_json = serde_json::to_value(accounting).unwrap();
                            total_released_bytes += acc_json["size"].as_u64().unwrap();
                        }
                    }
                }
                assert!(
                    accounted_deletes.values().all(|count| *count == 1),
                    "interrupted retirement recovery after rollback must never release quota twice: {accounted_deletes:?}"
                );
                assert_eq!(
                    total_released_bytes, retire_index_bytes,
                    "sum of retirement delete receipts must equal exact populated usage of retire.rollback"
                );

                quota_checker
                    .set_quota_config(&storage_bucket, BucketQuota::new(None))
                    .await
                    .unwrap();
            })
        },
    );

    // Also verify the documented transition pause switch (`RUSTFS_S3VECTORS_ENABLE=false` with `enable=off`)
    // in a separate top-level `temp_env::with_vars` scope (avoiding nested `temp_env` mutex locking across threads).
    temp_env::with_vars(
        [
            (rustfs_config::ENV_S3VECTORS_ENABLE, Some("false")),
            (ENV_S3VECTORS_MAINTENANCE_ENABLE, Some("off")),
            (ENV_S3VECTORS_MAINTENANCE_EXECUTION_ACCOUNT, None),
        ],
        || {
            run_large_stack_test("vector-upgrade-transition-pause-switch", || async {
                let fixture = Fixture::new().await;
                let explicit_off = Config::unmarshal(br#"{"s3vectors_maintenance":{"_":[{"key":"enable","value":"off"}]}}"#)
                    .expect("parse explicit enable=off config");
                let cancel = CancellationToken::new();
                let paused =
                    runtime::admitted_runtime(fixture.app.clone(), fixture.service.server.clone(), explicit_off, None, &cancel)
                        .await
                        .expect("evaluate paused runtime admission");
                assert!(
                    paused.is_none(),
                    "RUSTFS_S3VECTORS_ENABLE=false with enable=off must pause physical reclamation"
                );
            })
        },
    );
}
