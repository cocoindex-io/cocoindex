//! Integration tests for the pipeline: App::update, memo::cached, sync API.

use cocoindex::resources::id::{IdGenerator, UuidGenerator, generate_id, generate_uuid};
use cocoindex::{App, ContextKey, Environment};
use tokio::time::{Duration, sleep};

/// Helper: create an App with a temp LMDB directory (async tests).
async fn temp_app(name: &str) -> (App, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let app = App::builder(name)
        .db_path(dir.path().join("lmdb"))
        .build()
        .await
        .unwrap();
    (app, dir)
}

/// Helper: create an App with a max-inflight component cap.
async fn temp_app_with_max_inflight(name: &str, max_inflight: usize) -> (App, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let app = App::builder(name)
        .db_path(dir.path().join("lmdb"))
        .max_inflight_components(max_inflight)
        .build()
        .await
        .unwrap();
    (app, dir)
}

/// Helper: create an App with a temp LMDB directory (sync tests). Uses
/// the `_blocking` variant so it can be called from `#[test]` functions.
fn temp_app_blocking(name: &str) -> (App, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let app = App::builder(name)
        .db_path(dir.path().join("lmdb"))
        .build_blocking()
        .unwrap();
    (app, dir)
}

// ---------------------------------------------------------------------------
// Sync API: update_blocking
// ---------------------------------------------------------------------------

#[test]
fn update_blocking_runs_closure() {
    let (app, _dir) = temp_app_blocking("sync_basic");
    let result = app.update_blocking(|_ctx| async move { Ok(()) });
    assert!(result.is_ok());
}

#[test]
fn update_blocking_provides_pipeline_context() {
    let (app, _dir) = temp_app_blocking("sync_ctx");
    app.update_blocking(|ctx| async move {
        assert!(ctx.has_pipeline_context());
        Ok(())
    })
    .unwrap();
}

#[test]
fn update_blocking_provide_and_get() {
    #[derive(Debug, Clone, PartialEq)]
    struct Config {
        value: i32,
    }

    let dir = tempfile::tempdir().unwrap();
    let app = Environment::builder()
        .db_path(dir.path().join("lmdb"))
        .provide(Config { value: 42 })
        .build_blocking()
        .unwrap()
        .app_blocking("sync_provide")
        .unwrap();

    app.update_blocking(|ctx| async move {
        let config = ctx.get_or_err::<Config>().unwrap();
        assert_eq!(config.value, 42);
        Ok(())
    })
    .unwrap();
}

#[test]
fn update_blocking_missing_context_returns_typed_error() {
    #[derive(Debug)]
    struct MissingConfig;

    let (app, _dir) = temp_app_blocking("sync_missing_context");
    app.update_blocking(|ctx| async move {
        let err = ctx.get_or_err::<MissingConfig>().unwrap_err();
        assert!(
            err.to_string()
                .contains("`it::pipeline::update_blocking_missing_context_returns_typed_error::MissingConfig` not provided")
        );
        Ok(())
    })
    .unwrap();
}

#[test]
fn update_blocking_returns_main_result() {
    let (app, _dir) = temp_app_blocking("sync_return_value");
    let result = app
        .update_blocking(|_ctx| async move { Ok::<_, cocoindex::Error>("done".to_string()) })
        .unwrap();
    assert_eq!(result, "done");
}

// ---------------------------------------------------------------------------
// Async API: update
// ---------------------------------------------------------------------------

#[tokio::test]
async fn update_async_runs_closure() {
    let (app, _dir) = temp_app("async_basic").await;
    app.update(|_ctx| async move { Ok(()) }).await.unwrap();
}

#[tokio::test]
async fn update_async_provides_pipeline_context() {
    let (app, _dir) = temp_app("async_ctx").await;
    app.update(|ctx| async move {
        assert!(ctx.has_pipeline_context());
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn update_async_returns_main_result() {
    let (app, _dir) = temp_app("async_return_value").await;
    let result = app
        .update(|_ctx| async move { Ok::<_, cocoindex::Error>(42i32) })
        .await
        .unwrap();
    assert_eq!(result, 42);
}

#[tokio::test]
async fn start_update_handle_returns_main_result() {
    let (app, _dir) = temp_app("async_handle_return_value").await;
    let mut handle = app
        .start_update(|_ctx| async move { Ok::<_, cocoindex::Error>(7i32) })
        .unwrap();

    loop {
        if handle.changed().await.unwrap().is_done() {
            break;
        }
    }

    assert_eq!(handle.result().await.unwrap(), 7);
}

#[tokio::test]
async fn start_update_handle_stats_snapshot_after_completion() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let (app, _dir) = temp_app("async_handle_stats_snapshot").await;
    let call_count = Arc::new(AtomicUsize::new(0));

    let count = call_count.clone();
    app.update(|ctx| async move {
        let _: i32 = ctx
            .memo(&"stable", move |_ctx| {
                let count = count.clone();
                async move {
                    count.fetch_add(1, Ordering::SeqCst);
                    Ok(1)
                }
            })
            .await?;
        Ok(())
    })
    .await
    .unwrap();

    let count = call_count.clone();
    let mut handle = app
        .start_update(|ctx| async move {
            let value: i32 = ctx
                .memo(&"stable", move |_ctx| {
                    let count = count.clone();
                    async move {
                        count.fetch_add(1, Ordering::SeqCst);
                        Ok(2)
                    }
                })
                .await?;
            Ok::<_, cocoindex::Error>(value)
        })
        .unwrap();

    loop {
        if handle.changed().await.unwrap().is_done() {
            break;
        }
    }

    let stats = handle.stats_snapshot();
    assert!(
        stats.processed + stats.skipped + stats.written + stats.deleted > 0,
        "expected completed handle to expose non-empty stats, got {stats:?}"
    );
    assert_eq!(call_count.load(Ordering::SeqCst), 1);
    assert_eq!(handle.result().await.unwrap(), 1);
}

#[tokio::test]
async fn start_update_handle_result_propagates_errors() {
    let (app, _dir) = temp_app("async_handle_error").await;
    let handle = app
        .start_update(|_ctx| async move { Err::<(), _>(cocoindex::Error::engine("handle boom")) })
        .unwrap();

    let err = handle.result().await.unwrap_err().to_string();
    assert!(err.contains("handle boom"), "unexpected error: {err}");
}

#[tokio::test]
async fn start_drop_state_handle_reports_termination() {
    let (app, _dir) = temp_app("drop_handle_termination").await;
    let mut handle = app.start_drop_state().unwrap();

    loop {
        if handle.changed().await.unwrap().is_done() {
            break;
        }
    }

    handle.result().await.unwrap();
}

#[tokio::test]
async fn generate_id_returns_same_id_for_same_dep_across_runs() {
    let (app, _dir) = temp_app("generate_id_stable").await;

    async fn generate(app: &App) -> Vec<u64> {
        app.update(|ctx| async move {
            Ok::<_, cocoindex::Error>(vec![
                generate_id(&ctx, &"A").await?,
                generate_id(&ctx, &"B").await?,
                generate_id(&ctx, &"A").await?,
            ])
        })
        .await
        .unwrap()
    }

    let first = generate(&app).await;
    let second = generate(&app).await;
    assert_eq!(first, second);
    assert_eq!(first[0], first[2]);
    assert_ne!(first[0], first[1]);
}

#[tokio::test]
async fn generate_uuid_returns_same_uuid_for_same_dep_across_runs() {
    let (app, _dir) = temp_app("generate_uuid_stable").await;

    async fn generate(app: &App) -> Vec<uuid::Uuid> {
        app.update(|ctx| async move {
            Ok::<_, cocoindex::Error>(vec![
                generate_uuid(&ctx, &"A").await?,
                generate_uuid(&ctx, &"B").await?,
                generate_uuid(&ctx, &"A").await?,
            ])
        })
        .await
        .unwrap()
    }

    let first = generate(&app).await;
    let second = generate(&app).await;
    assert_eq!(first, second);
    assert_eq!(first[0], first[2]);
    assert_ne!(first[0], first[1]);
}

#[tokio::test]
async fn id_generator_returns_distinct_ids_for_repeated_dep() {
    let (app, _dir) = temp_app("id_generator_distinct_repeated_dep").await;

    let ids = app
        .update(|ctx| async move {
            let id_gen = IdGenerator::new();
            let mut ids = Vec::new();
            for _ in 0..5 {
                ids.push(id_gen.next_id(&ctx, &"same").await?);
            }
            Ok::<_, cocoindex::Error>(ids)
        })
        .await
        .unwrap();

    assert_eq!(ids.len(), 5);
    assert_eq!(
        ids.iter().collect::<std::collections::HashSet<_>>().len(),
        5
    );
}

#[tokio::test]
async fn id_generator_is_stable_across_runs() {
    let (app, _dir) = temp_app("id_generator_stable").await;

    async fn generate(app: &App) -> Vec<(String, Vec<u64>)> {
        app.update(|ctx| async move {
            let mut results = Vec::new();
            for dep in ["A", "B"] {
                let id_gen = IdGenerator::new();
                let mut ids = Vec::new();
                for _ in 0..3 {
                    ids.push(id_gen.next_id(&ctx, &dep).await?);
                }
                results.push((dep.to_string(), ids));
            }
            Ok::<_, cocoindex::Error>(results)
        })
        .await
        .unwrap()
    }

    let first = generate(&app).await;
    let second = generate(&app).await;
    assert_eq!(first, second);
    assert_eq!(first[0].1.len(), 3);
    assert_eq!(first[1].1.len(), 3);
    assert!(first[0].1.iter().all(|id| !first[1].1.contains(id)));
}

#[tokio::test]
async fn id_generator_constructor_deps_split_sequences() {
    let (app, _dir) = temp_app("id_generator_constructor_deps").await;

    async fn generate(app: &App) -> Vec<(String, Vec<u64>)> {
        app.update(|ctx| async move {
            let mut results = Vec::new();
            for dep in ["A", "B"] {
                let id_gen = IdGenerator::with_deps(&dep)?;
                let mut ids = Vec::new();
                for _ in 0..3 {
                    ids.push(id_gen.next_id_default(&ctx).await?);
                }
                results.push((dep.to_string(), ids));
            }
            Ok::<_, cocoindex::Error>(results)
        })
        .await
        .unwrap()
    }

    let first = generate(&app).await;
    let second = generate(&app).await;
    assert_eq!(first, second);
    assert!(first[0].1.iter().all(|id| !first[1].1.contains(id)));
}

#[tokio::test]
async fn uuid_generator_returns_distinct_uuids_for_repeated_dep() {
    let (app, _dir) = temp_app("uuid_generator_distinct_repeated_dep").await;

    let uuids = app
        .update(|ctx| async move {
            let uuid_gen = UuidGenerator::new();
            let mut uuids = Vec::new();
            for _ in 0..5 {
                uuids.push(uuid_gen.next_uuid(&ctx, &"same").await?);
            }
            Ok::<_, cocoindex::Error>(uuids)
        })
        .await
        .unwrap();

    assert_eq!(uuids.len(), 5);
    assert_eq!(
        uuids.iter().collect::<std::collections::HashSet<_>>().len(),
        5
    );
}

#[tokio::test]
async fn uuid_generator_is_stable_across_runs() {
    let (app, _dir) = temp_app("uuid_generator_stable").await;

    async fn generate(app: &App) -> Vec<(String, Vec<uuid::Uuid>)> {
        app.update(|ctx| async move {
            let mut results = Vec::new();
            for dep in ["A", "B"] {
                let uuid_gen = UuidGenerator::new();
                let mut uuids = Vec::new();
                for _ in 0..3 {
                    uuids.push(uuid_gen.next_uuid(&ctx, &dep).await?);
                }
                results.push((dep.to_string(), uuids));
            }
            Ok::<_, cocoindex::Error>(results)
        })
        .await
        .unwrap()
    }

    let first = generate(&app).await;
    let second = generate(&app).await;
    assert_eq!(first, second);
    assert!(first[0].1.iter().all(|uuid| !first[1].1.contains(uuid)));
}

#[tokio::test]
async fn uuid_generator_constructor_deps_split_sequences() {
    let (app, _dir) = temp_app("uuid_generator_constructor_deps").await;

    async fn generate(app: &App) -> Vec<(String, Vec<uuid::Uuid>)> {
        app.update(|ctx| async move {
            let mut results = Vec::new();
            for dep in ["A", "B"] {
                let uuid_gen = UuidGenerator::with_deps(&dep)?;
                let mut uuids = Vec::new();
                for _ in 0..3 {
                    uuids.push(uuid_gen.next_uuid_default(&ctx).await?);
                }
                results.push((dep.to_string(), uuids));
            }
            Ok::<_, cocoindex::Error>(results)
        })
        .await
        .unwrap()
    }

    let first = generate(&app).await;
    let second = generate(&app).await;
    assert_eq!(first, second);
    assert!(first[0].1.iter().all(|uuid| !first[1].1.contains(uuid)));
}

#[tokio::test]
async fn named_context_key_accepts_non_serializable_resource() {
    struct Resource {
        value: i32,
    }

    let key = ContextKey::<Resource>::new("pipeline/non_serializable_resource");
    let dir = tempfile::tempdir().unwrap();
    let app = Environment::builder()
        .db_path(dir.path().join("lmdb"))
        .provide_key(&key, Resource { value: 123 })
        .build()
        .await
        .unwrap()
        .app("named_context_resource")
        .await
        .unwrap();

    app.update(move |ctx| async move {
        assert_eq!(ctx.get_key(&key)?.value, 123);
        Ok(())
    })
    .await
    .unwrap();
}

#[test]
fn duplicate_named_context_key_panics() {
    let _first = ContextKey::<i32>::new("pipeline/duplicate_context_key");
    let duplicate = std::panic::catch_unwind(|| {
        let _second = ContextKey::<i32>::new("pipeline/duplicate_context_key");
    });
    assert!(duplicate.is_err());
}

#[test]
fn context_key_exposes_stable_memo_identity_metadata() {
    let key = ContextKey::<i32>::new("pipeline/context_key_identity");
    let detect_change_key =
        ContextKey::<String>::new_detect_change("pipeline/context_key_identity_detect_change");

    assert_eq!(key.name(), "pipeline/context_key_identity");
    assert!(!key.detect_change());
    assert_eq!(
        detect_change_key.name(),
        "pipeline/context_key_identity_detect_change"
    );
    assert!(detect_change_key.detect_change());
}

#[tokio::test]
async fn detect_change_context_key_invalidates_memo() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let key = ContextKey::<String>::new_detect_change("pipeline/detect_change_context");
    let dir = tempfile::tempdir().unwrap();
    let call_count = Arc::new(AtomicUsize::new(0));

    let app = Environment::builder()
        .db_path(dir.path().join("lmdb"))
        .provide_key(&key, "v1".to_string())
        .build()
        .await
        .unwrap()
        .app("context_change_invalidates_memo")
        .await
        .unwrap();
    let count = call_count.clone();
    let key_for_first = key.clone();
    app.update(move |ctx| async move {
        let result: String = ctx
            .memo(&"stable", move |ctx| {
                let count = count.clone();
                async move {
                    count.fetch_add(1, Ordering::SeqCst);
                    Ok(ctx.get_key(&key_for_first)?.clone())
                }
            })
            .await?;
        assert_eq!(result, "v1");
        Ok(())
    })
    .await
    .unwrap();
    drop(app);

    let app = Environment::builder()
        .db_path(dir.path().join("lmdb"))
        .provide_key(&key, "v2".to_string())
        .build()
        .await
        .unwrap()
        .app("context_change_invalidates_memo")
        .await
        .unwrap();
    let count = call_count.clone();
    let key_for_second = key.clone();
    app.update(move |ctx| async move {
        let result: String = ctx
            .memo(&"stable", move |ctx| {
                let count = count.clone();
                async move {
                    count.fetch_add(1, Ordering::SeqCst);
                    Ok(ctx.get_key(&key_for_second)?.clone())
                }
            })
            .await?;
        assert_eq!(result, "v2");
        Ok(())
    })
    .await
    .unwrap();

    assert_eq!(call_count.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn detect_change_context_key_read_outside_memo_invalidates_component() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let key = ContextKey::<String>::new_detect_change("pipeline/detect_change_component");
    let dir = tempfile::tempdir().unwrap();
    let call_count = Arc::new(AtomicUsize::new(0));

    let app = Environment::builder()
        .db_path(dir.path().join("lmdb"))
        .provide_key(&key, "v1".to_string())
        .build()
        .await
        .unwrap()
        .app("context_change_component")
        .await
        .unwrap();
    let count = call_count.clone();
    let key_for_first = key.clone();
    app.update(move |ctx| async move {
        let value = ctx.get_key(&key_for_first)?.clone();
        count.fetch_add(1, Ordering::SeqCst);
        assert_eq!(value, "v1");
        Ok(())
    })
    .await
    .unwrap();
    drop(app);

    let app = Environment::builder()
        .db_path(dir.path().join("lmdb"))
        .provide_key(&key, "v2".to_string())
        .build()
        .await
        .unwrap()
        .app("context_change_component")
        .await
        .unwrap();
    let count = call_count.clone();
    let key_for_second = key.clone();
    app.update(move |ctx| async move {
        let value = ctx.get_key(&key_for_second)?.clone();
        count.fetch_add(1, Ordering::SeqCst);
        assert_eq!(value, "v2");
        Ok(())
    })
    .await
    .unwrap();

    assert_eq!(call_count.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn no_detect_change_context_key_does_not_invalidate_memo() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let key = ContextKey::<String>::new("pipeline/no_detect_change_context");
    let dir = tempfile::tempdir().unwrap();
    let call_count = Arc::new(AtomicUsize::new(0));

    let app = Environment::builder()
        .db_path(dir.path().join("lmdb"))
        .provide_key(&key, "v1".to_string())
        .build()
        .await
        .unwrap()
        .app("context_no_change_does_not_invalidate_memo")
        .await
        .unwrap();
    let count = call_count.clone();
    let key_for_first = key.clone();
    app.update(move |ctx| async move {
        let result: String = ctx
            .memo(&"stable", move |ctx| {
                let count = count.clone();
                async move {
                    count.fetch_add(1, Ordering::SeqCst);
                    Ok(ctx.get_key(&key_for_first)?.clone())
                }
            })
            .await?;
        assert_eq!(result, "v1");
        Ok(())
    })
    .await
    .unwrap();
    drop(app);

    let app = Environment::builder()
        .db_path(dir.path().join("lmdb"))
        .provide_key(&key, "v2".to_string())
        .build()
        .await
        .unwrap()
        .app("context_no_change_does_not_invalidate_memo")
        .await
        .unwrap();
    let count = call_count.clone();
    let key_for_second = key.clone();
    app.update(move |ctx| async move {
        let result: String = ctx
            .memo(&"stable", move |ctx| {
                let count = count.clone();
                async move {
                    count.fetch_add(1, Ordering::SeqCst);
                    Ok(ctx.get_key(&key_for_second)?.clone())
                }
            })
            .await?;
        assert_eq!(result, "v1");
        Ok(())
    })
    .await
    .unwrap();

    assert_eq!(call_count.load(Ordering::SeqCst), 1);
}

/// A tracked context uses the value type's `MemoInput` implementation for both
/// stable identity and external-state validation.
#[tokio::test]
async fn type_owned_context_memo_state_invalidates_cached_function() {
    use std::sync::OnceLock;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct Resource {
        id: &'static str,
        version: u64,
    }

    #[cocoindex::async_trait]
    impl cocoindex::MemoInput for Resource {
        fn write_memo_key(
            &self,
            writer: &mut cocoindex::memo::MemoKeyWriter<'_>,
        ) -> cocoindex::Result<()> {
            writer.write(&self.id)
        }

        async fn memo_state(
            &self,
            previous: Option<&cocoindex::memo::MemoStateValue>,
        ) -> cocoindex::Result<Option<cocoindex::memo::MemoStateDecision>> {
            let previous_version = previous.and_then(|state| state.deserialize::<u64>().ok());
            Ok(Some(cocoindex::memo::MemoStateDecision::new(
                &self.version,
                previous_version == Some(self.version),
            )?))
        }
    }

    static KEY: OnceLock<ContextKey<Resource>> = OnceLock::new();
    let key = KEY.get_or_init(|| ContextKey::new_detect_change("pipeline/type_owned_state"));
    let dir = tempfile::tempdir().unwrap();
    let function_calls = std::sync::Arc::new(AtomicUsize::new(0));
    let component_calls = std::sync::Arc::new(AtomicUsize::new(0));

    async fn run(
        path: std::path::PathBuf,
        key: ContextKey<Resource>,
        version: u64,
        function_calls: std::sync::Arc<AtomicUsize>,
        component_calls: std::sync::Arc<AtomicUsize>,
    ) {
        let app = Environment::builder()
            .db_path(path)
            .provide_key(
                &key,
                Resource {
                    id: "resource",
                    version,
                },
            )
            .build()
            .await
            .unwrap()
            .app("type_owned_context_state")
            .await
            .unwrap();
        app.update(move |ctx| async move {
            let function_key = key.clone();
            ctx.memo(&"stable", move |ctx| {
                let function_calls = function_calls.clone();
                async move {
                    function_calls.fetch_add(1, Ordering::SeqCst);
                    Ok(ctx.get_key(&function_key)?.version)
                }
            })
            .await?;

            let memo = cocoindex::mount::component_memo(
                module_path!(),
                "type_owned_context_state_component",
                0,
                Vec::new(),
            )?;
            ctx.__use_mount_fp(
                cocoindex::IntoStableKey::into_stable_key("stateful_child"),
                Some(memo),
                move |child_ctx| async move {
                    component_calls.fetch_add(1, Ordering::SeqCst);
                    Ok(child_ctx.get_key(&key)?.version)
                },
            )
            .await?;
            Ok(())
        })
        .await
        .unwrap();
    }

    run(
        dir.path().join("lmdb"),
        key.clone(),
        1,
        function_calls.clone(),
        component_calls.clone(),
    )
    .await;
    run(
        dir.path().join("lmdb"),
        key.clone(),
        1,
        function_calls.clone(),
        component_calls.clone(),
    )
    .await;
    assert_eq!(function_calls.load(Ordering::SeqCst), 1);
    assert_eq!(component_calls.load(Ordering::SeqCst), 1);

    run(
        dir.path().join("lmdb"),
        key.clone(),
        2,
        function_calls.clone(),
        component_calls.clone(),
    )
    .await;
    assert_eq!(function_calls.load(Ordering::SeqCst), 2);
    assert_eq!(component_calls.load(Ordering::SeqCst), 2);
}

/// Regression test: two memo bodies running concurrently, each reading a
/// *different* `detect_change` key, must each record their dependency against
/// their own memo entry. A previous implementation tracked the "current"
/// function-call context in a single shared slot, which races under
/// concurrency and misattributes dependencies — so changing one key would
/// fail to invalidate its memo (stale results). Here we change only key A and
/// assert memo A re-runs while memo B stays cached.
#[tokio::test(flavor = "current_thread")]
async fn concurrent_detect_change_keys_invalidate_independently() {
    use std::sync::Arc;
    use std::sync::OnceLock;
    use std::sync::atomic::{AtomicUsize, Ordering};

    static KEY_A: OnceLock<ContextKey<String>> = OnceLock::new();
    static KEY_B: OnceLock<ContextKey<String>> = OnceLock::new();
    let key_a = KEY_A.get_or_init(|| ContextKey::new_detect_change("pipeline/concurrent_A"));
    let key_b = KEY_B.get_or_init(|| ContextKey::new_detect_change("pipeline/concurrent_B"));

    let dir = tempfile::tempdir().unwrap();
    let a_calls = Arc::new(AtomicUsize::new(0));
    let b_calls = Arc::new(AtomicUsize::new(0));

    // Drive one full update with the given key values; returns memo A's result.
    async fn drive(
        path: std::path::PathBuf,
        key_a: ContextKey<String>,
        key_b: ContextKey<String>,
        a_val: &'static str,
        b_val: &'static str,
        a_calls: Arc<AtomicUsize>,
        b_calls: Arc<AtomicUsize>,
    ) -> String {
        let app = Environment::builder()
            .db_path(path)
            .provide_key(&key_a, a_val.to_string())
            .provide_key(&key_b, b_val.to_string())
            .build()
            .await
            .unwrap()
            .app("concurrent_detect_change")
            .await
            .unwrap();
        app.update(move |ctx| async move {
            let ka = key_a.clone();
            let kb = key_b.clone();
            // memo A yields BEFORE reading key A, so a shared "current" slot
            // would have been overwritten by memo B by the time A reads it.
            let fut_a = ctx.memo(&"memoA", move |ctx| async move {
                tokio::task::yield_now().await;
                a_calls.fetch_add(1, Ordering::SeqCst);
                Ok::<_, cocoindex::Error>(ctx.get_key(&ka)?.clone())
            });
            let fut_b = ctx.memo(&"memoB", move |ctx| async move {
                b_calls.fetch_add(1, Ordering::SeqCst);
                let v = ctx.get_key(&kb)?.clone();
                tokio::task::yield_now().await;
                Ok::<_, cocoindex::Error>(v)
            });
            let (ra, _rb): (String, String) = futures::future::try_join(fut_a, fut_b).await?;
            Ok(ra)
        })
        .await
        .unwrap()
    }

    let path = dir.path().join("lmdb");
    let r1 = drive(
        path.clone(),
        key_a.clone(),
        key_b.clone(),
        "a1",
        "b1",
        a_calls.clone(),
        b_calls.clone(),
    )
    .await;
    assert_eq!(r1, "a1");
    assert_eq!(a_calls.load(Ordering::SeqCst), 1);
    assert_eq!(b_calls.load(Ordering::SeqCst), 1);

    // Change ONLY key A. Memo A must re-run (dependency correctly attributed),
    // memo B must stay cached.
    let r2 = drive(
        path,
        key_a.clone(),
        key_b.clone(),
        "a2",
        "b1",
        a_calls.clone(),
        b_calls.clone(),
    )
    .await;
    assert_eq!(
        r2, "a2",
        "memo A served a stale value — dependency misattributed"
    );
    assert_eq!(a_calls.load(Ordering::SeqCst), 2, "memo A should re-run");
    assert_eq!(
        b_calls.load(Ordering::SeqCst),
        1,
        "memo B should stay cached"
    );
}

// ---------------------------------------------------------------------------
// Memoization: cache hit / miss
// ---------------------------------------------------------------------------

#[tokio::test]
async fn memo_cached_executes_on_first_call() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let (app, _dir) = temp_app("memo_first").await;
    let call_count = Arc::new(AtomicUsize::new(0));

    let count = call_count.clone();
    app.update(|ctx| async move {
        let _result: i32 = cocoindex::memo::cached(&ctx, &"key1", move |_ctx| {
            let count = count.clone();
            async move {
                count.fetch_add(1, Ordering::SeqCst);
                Ok(42)
            }
        })
        .await?;
        Ok(())
    })
    .await
    .unwrap();

    assert_eq!(call_count.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn memo_cached_returns_cached_on_second_run() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let (app, _dir) = temp_app("memo_cache_hit").await;
    let call_count = Arc::new(AtomicUsize::new(0));

    // First run: should execute the closure.
    let count = call_count.clone();
    app.update(|ctx| async move {
        let result: i32 = cocoindex::memo::cached(&ctx, &"stable_key", move |_ctx| {
            let count = count.clone();
            async move {
                count.fetch_add(1, Ordering::SeqCst);
                Ok(100)
            }
        })
        .await?;
        assert_eq!(result, 100);
        Ok(())
    })
    .await
    .unwrap();
    assert_eq!(call_count.load(Ordering::SeqCst), 1);

    // Second run with same key: should return cached result.
    let count = call_count.clone();
    app.update(|ctx| async move {
        let result: i32 = cocoindex::memo::cached(&ctx, &"stable_key", move |_ctx| {
            let count = count.clone();
            async move {
                count.fetch_add(1, Ordering::SeqCst);
                Ok(999) // Different value — should NOT be returned.
            }
        })
        .await?;
        assert_eq!(result, 100); // Cached value from first run.
        Ok(())
    })
    .await
    .unwrap();
    assert_eq!(call_count.load(Ordering::SeqCst), 1); // Closure was NOT called.
}

#[tokio::test]
async fn update_with_options_full_reprocess_forces_memo_execution() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let (app, _dir) = temp_app("full_reprocess_forces_memo").await;
    let call_count = Arc::new(AtomicUsize::new(0));

    let count = call_count.clone();
    app.update(|ctx| async move {
        let _: i32 = ctx
            .memo(&"stable_key", move |_ctx| {
                let count = count.clone();
                async move {
                    count.fetch_add(1, Ordering::SeqCst);
                    Ok(1)
                }
            })
            .await?;
        Ok(())
    })
    .await
    .unwrap();

    let count = call_count.clone();
    app.update_with_options(
        cocoindex::UpdateOptions {
            full_reprocess: true,
            live: false,
            ..cocoindex::UpdateOptions::default()
        },
        |ctx| async move {
            let result: i32 = ctx
                .memo(&"stable_key", move |_ctx| {
                    let count = count.clone();
                    async move {
                        count.fetch_add(1, Ordering::SeqCst);
                        Ok(2)
                    }
                })
                .await?;
            assert_eq!(result, 2);
            Ok(())
        },
    )
    .await
    .unwrap();

    assert_eq!(call_count.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn full_reprocess_forces_child_scope_memo_execution() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let (app, _dir) = temp_app("full_reprocess_child_scope_memo").await;
    let call_count = Arc::new(AtomicUsize::new(0));

    let count = call_count.clone();
    app.update(|ctx| async move {
        ctx.scope(&"child", move |child| {
            let count = count.clone();
            async move {
                let result: i32 = child
                    .memo(&"stable_child_key", move |_ctx| {
                        let count = count.clone();
                        async move {
                            count.fetch_add(1, Ordering::SeqCst);
                            Ok(10)
                        }
                    })
                    .await?;
                assert_eq!(result, 10);
                Ok(())
            }
        })
        .await
    })
    .await
    .unwrap();

    let count = call_count.clone();
    app.update(|ctx| async move {
        ctx.scope(&"child", move |child| {
            let count = count.clone();
            async move {
                let result: i32 = child
                    .memo(&"stable_child_key", move |_ctx| {
                        let count = count.clone();
                        async move {
                            count.fetch_add(1, Ordering::SeqCst);
                            Ok(999)
                        }
                    })
                    .await?;
                assert_eq!(result, 10);
                Ok(())
            }
        })
        .await
    })
    .await
    .unwrap();
    assert_eq!(call_count.load(Ordering::SeqCst), 1);

    let count = call_count.clone();
    app.update_with_options(
        cocoindex::UpdateOptions {
            full_reprocess: true,
            live: false,
            ..cocoindex::UpdateOptions::default()
        },
        |ctx| async move {
            ctx.scope(&"child", move |child| {
                let count = count.clone();
                async move {
                    let result: i32 = child
                        .memo(&"stable_child_key", move |_ctx| {
                            let count = count.clone();
                            async move {
                                count.fetch_add(1, Ordering::SeqCst);
                                Ok(20)
                            }
                        })
                        .await?;
                    assert_eq!(result, 20);
                    Ok(())
                }
            })
            .await
        },
    )
    .await
    .unwrap();

    assert_eq!(call_count.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn memo_cached_reexecutes_on_key_change() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let (app, _dir) = temp_app("memo_cache_miss").await;
    let call_count = Arc::new(AtomicUsize::new(0));

    // First run with key "v1".
    let count = call_count.clone();
    app.update(|ctx| async move {
        let result: i32 = cocoindex::memo::cached(&ctx, &"v1", move |_ctx| {
            let count = count.clone();
            async move {
                count.fetch_add(1, Ordering::SeqCst);
                Ok(10)
            }
        })
        .await?;
        assert_eq!(result, 10);
        Ok(())
    })
    .await
    .unwrap();
    assert_eq!(call_count.load(Ordering::SeqCst), 1);

    // Second run with key "v2": different key means cache miss.
    let count = call_count.clone();
    app.update(|ctx| async move {
        let result: i32 = cocoindex::memo::cached(&ctx, &"v2", move |_ctx| {
            let count = count.clone();
            async move {
                count.fetch_add(1, Ordering::SeqCst);
                Ok(20)
            }
        })
        .await?;
        assert_eq!(result, 20); // New value from second execution.
        Ok(())
    })
    .await
    .unwrap();
    assert_eq!(call_count.load(Ordering::SeqCst), 2); // Closure was called again.
}

#[test]
fn memo_cached_blocking() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let (app, _dir) = temp_app_blocking("memo_blocking");
    let call_count = Arc::new(AtomicUsize::new(0));

    // First run.
    let count = call_count.clone();
    app.update_blocking(|ctx| async move {
        let result: String = cocoindex::memo::cached(&ctx, &("file.rs", 42u64), move |_ctx| {
            let count = count.clone();
            async move {
                count.fetch_add(1, Ordering::SeqCst);
                Ok("extracted entities".to_string())
            }
        })
        .await?;
        assert_eq!(result, "extracted entities");
        Ok(())
    })
    .unwrap();
    assert_eq!(call_count.load(Ordering::SeqCst), 1);

    // Second run with same key — should be cached.
    let count = call_count.clone();
    app.update_blocking(|ctx| async move {
        let result: String = cocoindex::memo::cached(&ctx, &("file.rs", 42u64), move |_ctx| {
            let count = count.clone();
            async move {
                count.fetch_add(1, Ordering::SeqCst);
                Ok("should not run".to_string())
            }
        })
        .await?;
        assert_eq!(result, "extracted entities"); // Cached.
        Ok(())
    })
    .unwrap();
    assert_eq!(call_count.load(Ordering::SeqCst), 1); // Not called.
}

// ---------------------------------------------------------------------------
// Drop state
// ---------------------------------------------------------------------------

#[test]
fn drop_state_blocking_clears_memoization() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let (app, _dir) = temp_app_blocking("drop_state");
    let call_count = Arc::new(AtomicUsize::new(0));

    // First run: populate cache.
    let count = call_count.clone();
    app.update_blocking(|ctx| async move {
        let _: i32 = cocoindex::memo::cached(&ctx, &"key", move |_ctx| {
            let count = count.clone();
            async move {
                count.fetch_add(1, Ordering::SeqCst);
                Ok(1)
            }
        })
        .await?;
        Ok(())
    })
    .unwrap();
    assert_eq!(call_count.load(Ordering::SeqCst), 1);

    // Drop state.
    app.drop_state_blocking().unwrap();

    // Third run: cache should be empty, closure re-executes.
    let count = call_count.clone();
    app.update_blocking(|ctx| async move {
        let result: i32 = cocoindex::memo::cached(&ctx, &"key", move |_ctx| {
            let count = count.clone();
            async move {
                count.fetch_add(1, Ordering::SeqCst);
                Ok(2)
            }
        })
        .await?;
        assert_eq!(result, 2); // Fresh execution.
        Ok(())
    })
    .unwrap();
    assert_eq!(call_count.load(Ordering::SeqCst), 2);
}

// ---------------------------------------------------------------------------
// Error propagation
// ---------------------------------------------------------------------------

#[tokio::test]
async fn memo_cached_propagates_closure_error() {
    let (app, _dir) = temp_app("memo_error").await;
    let result = app
        .update(|ctx| async move {
            let _: i32 = cocoindex::memo::cached(&ctx, &"key", |_ctx| async {
                Err(cocoindex::Error::engine("test error"))
            })
            .await?;
            Ok(())
        })
        .await;
    assert!(result.is_err());
}

#[test]
fn update_blocking_propagates_closure_error() {
    let (app, _dir) = temp_app_blocking("sync_error");
    let result = app.update_blocking(|_ctx| async move {
        Err::<(), _>(cocoindex::Error::engine("sync test error"))
    });
    assert!(result.is_err());
}

// ---------------------------------------------------------------------------
// Serialization roundtrip via memoization
// ---------------------------------------------------------------------------

#[tokio::test]
async fn memo_cached_complex_types() {
    use serde::{Deserialize, Serialize};

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    struct Entity {
        name: String,
        line: usize,
    }

    let (app, _dir) = temp_app("memo_complex").await;

    // Run 1: store complex type.
    app.update(|ctx| async move {
        let entities: Vec<Entity> = cocoindex::memo::cached(&ctx, &"complex_key", |_ctx| async {
            Ok(vec![
                Entity {
                    name: "foo".into(),
                    line: 10,
                },
                Entity {
                    name: "bar".into(),
                    line: 20,
                },
            ])
        })
        .await?;
        assert_eq!(entities.len(), 2);
        assert_eq!(entities[0].name, "foo");
        Ok(())
    })
    .await
    .unwrap();

    // Run 2: retrieve from cache.
    app.update(|ctx| async move {
        let entities: Vec<Entity> = cocoindex::memo::cached(&ctx, &"complex_key", |_ctx| async {
            panic!("should not be called — cache hit");
        })
        .await?;
        assert_eq!(entities.len(), 2);
        assert_eq!(entities[1].name, "bar");
        assert_eq!(entities[1].line, 20);
        Ok(())
    })
    .await
    .unwrap();
}

// ---------------------------------------------------------------------------
// App::open convenience
// ---------------------------------------------------------------------------

#[test]
fn app_open_convenience() {
    let dir = tempfile::tempdir().unwrap();
    let app = App::open_blocking("open_test", dir.path().join("lmdb")).unwrap();
    app.update_blocking(|ctx| async move {
        assert!(ctx.has_pipeline_context());
        Ok(())
    })
    .unwrap();
}

// ---------------------------------------------------------------------------
// App::run returns RunStats
// ---------------------------------------------------------------------------

#[tokio::test]
async fn app_run_returns_stats() {
    let dir = tempfile::tempdir().unwrap();
    let app = App::open("run_stats", dir.path().join("lmdb"))
        .await
        .unwrap();
    let stats = app.run(|_ctx| async move { Ok(()) }).await.unwrap();
    // Stats should have a non-zero elapsed time
    assert!(stats.elapsed.as_nanos() > 0);
    // Display impl works
    let display = format!("{stats}");
    assert!(display.contains("processed"));
}

// ---------------------------------------------------------------------------
// ctx.memo() method (convenience wrapper)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn ctx_memo_method() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let (app, _dir) = temp_app("ctx_memo").await;
    let call_count = Arc::new(AtomicUsize::new(0));

    // First run
    let count = call_count.clone();
    app.update(|ctx| async move {
        let result: i32 = ctx
            .memo(&"memo_key", move |_ctx| {
                let count = count.clone();
                async move {
                    count.fetch_add(1, Ordering::SeqCst);
                    Ok(77)
                }
            })
            .await?;
        assert_eq!(result, 77);
        Ok(())
    })
    .await
    .unwrap();
    assert_eq!(call_count.load(Ordering::SeqCst), 1);

    // Second run — cached
    let count = call_count.clone();
    app.update(|ctx| async move {
        let result: i32 = ctx
            .memo(&"memo_key", move |_ctx| {
                let count = count.clone();
                async move {
                    count.fetch_add(1, Ordering::SeqCst);
                    Ok(999)
                }
            })
            .await?;
        assert_eq!(result, 77); // Cached
        Ok(())
    })
    .await
    .unwrap();
    assert_eq!(call_count.load(Ordering::SeqCst), 1); // Not called
}

// ---------------------------------------------------------------------------
// ctx.scope() method
// ---------------------------------------------------------------------------

#[tokio::test]
async fn ctx_scope_runs_child() {
    use serde::{Deserialize, Serialize};

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    struct Output {
        value: i32,
    }

    let (app, _dir) = temp_app("ctx_scope").await;
    app.update(|ctx| async move {
        let result: Output = ctx
            .scope(
                &"child1",
                |_child_ctx| async move { Ok(Output { value: 42 }) },
            )
            .await?;
        assert_eq!(result.value, 42);
        Ok(())
    })
    .await
    .unwrap();
}

// ---------------------------------------------------------------------------
// #[cocoindex::function] macro — bare (L0, no memo)
// ---------------------------------------------------------------------------

#[cocoindex::function]
async fn bare_fn(ctx: &cocoindex::Ctx, _val: &str) -> cocoindex::Result<i32> {
    let _ = ctx;
    Ok(1)
}

#[cocoindex::function]
async fn bare_logic_v1(_ctx: &cocoindex::Ctx) -> cocoindex::Result<i32> {
    Ok(1)
}

#[cocoindex::function]
async fn bare_logic_v2(_ctx: &cocoindex::Ctx) -> cocoindex::Result<i32> {
    Ok(2)
}

#[cocoindex::function]
async fn bare_read_context_key(
    ctx: &cocoindex::Ctx,
    key: &ContextKey<String>,
) -> cocoindex::Result<String> {
    Ok(ctx.get_key(key)?.clone())
}

#[tokio::test]
async fn function_macro_bare() {
    // The macro should emit a code hash constant.
    let hash = __COCO_FN_HASH_BARE_FN;
    assert_ne!(hash, 0);

    // The function itself should still work normally.
    let (app, _dir) = temp_app("fn_bare").await;
    app.update(|ctx| async move {
        let result = bare_fn(&ctx, "hello").await?;
        assert_eq!(result, 1);
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn bare_function_context_key_invalidates_manual_memo_callers() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let key = ContextKey::<String>::new_detect_change("pipeline/bare_context_transitive");
    let dir = tempfile::tempdir().unwrap();
    let call_count = Arc::new(AtomicUsize::new(0));

    let app = Environment::builder()
        .db_path(dir.path().join("lmdb"))
        .provide_key(&key, "v1".to_string())
        .build()
        .await
        .unwrap()
        .app("bare_context_key_invalidates_manual_memo")
        .await
        .unwrap();
    let count = call_count.clone();
    let key_for_first = key.clone();
    app.update(move |ctx| async move {
        let result: String = ctx
            .memo(&"stable", move |ctx| {
                let count = count.clone();
                async move {
                    count.fetch_add(1, Ordering::SeqCst);
                    bare_read_context_key(&ctx, &key_for_first).await
                }
            })
            .await?;
        assert_eq!(result, "v1");
        Ok(())
    })
    .await
    .unwrap();
    drop(app);

    let app = Environment::builder()
        .db_path(dir.path().join("lmdb"))
        .provide_key(&key, "v2".to_string())
        .build()
        .await
        .unwrap()
        .app("bare_context_key_invalidates_manual_memo")
        .await
        .unwrap();
    let count = call_count.clone();
    let key_for_second = key.clone();
    app.update(move |ctx| async move {
        let result: String = ctx
            .memo(&"stable", move |ctx| {
                let count = count.clone();
                async move {
                    count.fetch_add(1, Ordering::SeqCst);
                    bare_read_context_key(&ctx, &key_for_second).await
                }
            })
            .await?;
        assert_eq!(result, "v2");
        Ok(())
    })
    .await
    .unwrap();

    assert_eq!(call_count.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn manual_memo_closure_body_is_not_logic_tracked() {
    // The closure passed to `ctx.memo` is NOT logic-tracked — only the memo key
    // and the `#[coco::function]`s it *calls* are. Calling a different helper the
    // second time (same key "stable") therefore re-uses the cached result: the
    // first run recorded `bare_logic_v1`'s fingerprint as a dep, that fingerprint
    // is still registered (its code is unchanged), so the entry stays valid and
    // the body (which now calls `bare_logic_v2`) does not run. To invalidate on
    // such a change, include `__COCO_FN_HASH_*` in the memo key.
    let (app, _dir) = temp_app("manual_memo_untracked_closure").await;

    app.update(|ctx| async move {
        let result: i32 = ctx
            .memo(&"stable", |ctx| async move { bare_logic_v1(&ctx).await })
            .await?;
        assert_eq!(result, 1);
        Ok(())
    })
    .await
    .unwrap();

    app.update(|ctx| async move {
        let result: i32 = ctx
            .memo(&"stable", |ctx| async move { bare_logic_v2(&ctx).await })
            .await?;
        assert_eq!(
            result, 1,
            "manual ctx.memo should cache: the closure body is not logic-tracked, \
             and bare_logic_v1's unchanged logic keeps the entry valid"
        );
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn memo_with_function_dep_caches_when_unchanged() {
    // A memoized caller whose body calls a bare `#[function]` should CACHE on an
    // unchanged rerun — the called function's logic fingerprint, accumulated into
    // the memo entry's logic_deps, must validate against the registered logic set.
    // (Regression: without startup fingerprint registration, the stored dep is
    // never "contained", so the memo is perpetually invalid and re-runs.)
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let (app, _dir) = temp_app("memo_fn_dep_caches").await;
    let call_count = Arc::new(AtomicUsize::new(0));

    for _ in 0..2 {
        let count = call_count.clone();
        app.update(move |ctx| async move {
            let result: i32 = ctx
                .memo(&"stable", move |ctx| {
                    let count = count.clone();
                    async move {
                        count.fetch_add(1, Ordering::SeqCst);
                        bare_logic_v1(&ctx).await
                    }
                })
                .await?;
            assert_eq!(result, 1);
            Ok(())
        })
        .await
        .unwrap();
    }

    assert_eq!(
        call_count.load(Ordering::SeqCst),
        1,
        "memo body calling a #[function] should cache on unchanged rerun (ran twice)"
    );
}

// ---------------------------------------------------------------------------
// coco::Batched — single-value calls with per-item memoization + core batcher
// ---------------------------------------------------------------------------

mod batched_test {
    use super::*;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, LazyLock};
    use tokio::sync::Notify;

    static ITEMS_PROCESSED: AtomicUsize = AtomicUsize::new(0);

    // A ctx-free `#[cocoindex::function]` batch impl: gets a logic-hash const and
    // stays directly callable, but takes no `&Ctx`.
    #[cocoindex::function]
    async fn double_batch(items: Vec<i64>) -> cocoindex::Result<Vec<i64>> {
        ITEMS_PROCESSED.fetch_add(items.len(), Ordering::SeqCst);
        Ok(items.into_iter().map(|x| x * 2).collect())
    }

    // A second ctx-free batch impl, used only to assert ctx-free callability
    // without touching `double_batch`'s shared counter (tests run concurrently).
    #[cocoindex::function]
    async fn triple_batch(items: Vec<i64>) -> cocoindex::Result<Vec<i64>> {
        Ok(items.into_iter().map(|x| x * 3).collect())
    }

    #[tokio::test]
    async fn batched_is_ctx_free_and_callable() {
        assert_ne!(__COCO_FN_HASH_TRIPLE_BATCH, 0);
        assert_eq!(triple_batch(vec![5]).await.unwrap(), vec![15]);
    }

    #[tokio::test]
    async fn batched_memoizes_per_item() {
        ITEMS_PROCESSED.store(0, Ordering::SeqCst);
        let (app, _dir) = temp_app("batched_memoizes").await;
        let batched = Arc::new(cocoindex::Batched::new(
            double_batch,
            __COCO_FN_HASH_DOUBLE_BATCH,
        ));

        // Run 1: items 1,2,3 are misses → processed by the batch impl.
        let b = batched.clone();
        app.update(move |ctx| async move {
            for x in [1i64, 2, 3] {
                assert_eq!(b.call(&ctx, x).await?, x * 2);
            }
            Ok(())
        })
        .await
        .unwrap();
        assert_eq!(ITEMS_PROCESSED.load(Ordering::SeqCst), 3);

        // Run 2: same items → all memo hits, the batch impl must not reprocess.
        let b = batched.clone();
        app.update(move |ctx| async move {
            for x in [1i64, 2, 3] {
                assert_eq!(b.call(&ctx, x).await?, x * 2);
            }
            Ok(())
        })
        .await
        .unwrap();
        assert_eq!(
            ITEMS_PROCESSED.load(Ordering::SeqCst),
            3,
            "run 2 should be all cache hits; batch impl must not reprocess items"
        );
    }

    type RecordedBatch = (i64, Vec<i64>);
    static UNMEMOIZED_BATCHES: LazyLock<Mutex<Vec<RecordedBatch>>> =
        LazyLock::new(|| Mutex::new(Vec::new()));

    #[cocoindex::function(batching, max_batch_size = 2)]
    async fn macro_unmemoized_batch(
        _ctx: &cocoindex::Ctx,
        items: Vec<i64>,
        factor: i64,
    ) -> cocoindex::Result<Vec<i64>> {
        UNMEMOIZED_BATCHES
            .lock()
            .unwrap()
            .push((factor, items.clone()));
        if items == [0] {
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
        Ok(items.into_iter().map(|item| item * factor).collect())
    }

    #[tokio::test]
    async fn function_batching_is_item_shaped_unmemoized_and_capped() {
        UNMEMOIZED_BATCHES.lock().unwrap().clear();
        let (app, _dir) = temp_app("function_batching_unmemoized").await;

        for _ in 0..2 {
            app.update(|ctx| async move {
                let calls = (0..6).map(|item| macro_unmemoized_batch(&ctx, item, 3));
                let outputs = futures::future::join_all(calls).await;
                let outputs = outputs.into_iter().collect::<cocoindex::Result<Vec<_>>>()?;
                assert_eq!(outputs, vec![0, 3, 6, 9, 12, 15]);
                Ok(())
            })
            .await
            .unwrap();
        }

        let batches = UNMEMOIZED_BATCHES.lock().unwrap();
        assert_eq!(
            batches.iter().map(|(_, items)| items.len()).sum::<usize>(),
            12
        );
        assert!(batches.iter().any(|(_, items)| items.len() > 1));
        assert!(batches.iter().all(|(_, items)| items.len() <= 2));
    }

    static DEADLINE_BLOCKER_STARTED: Notify = Notify::const_new();
    static DEADLINE_BLOCKER_RELEASE: Notify = Notify::const_new();

    #[cocoindex::function(batching, max_batch_size = 2)]
    async fn deadline_isolated_batch(
        ctx: &cocoindex::Ctx,
        items: Vec<i64>,
    ) -> cocoindex::Result<Vec<i64>> {
        if items == [0] {
            DEADLINE_BLOCKER_STARTED.notify_one();
            DEADLINE_BLOCKER_RELEASE.notified().await;
        } else {
            ctx.check_cancellation()?;
            assert!(
                !ctx.has_deadline(),
                "a shared batch body must not inherit one caller's deadline"
            );
        }
        Ok(items)
    }

    #[tokio::test]
    async fn scheduled_batch_body_does_not_inherit_first_callers_deadline() {
        let (app, _dir) = temp_app("batching_deadline_isolation").await;

        app.update(|ctx| async move {
            let blocker_ctx = ctx.clone();
            let blocker =
                tokio::spawn(async move { deadline_isolated_batch(&blocker_ctx, 0).await });
            DEADLINE_BLOCKER_STARTED.notified().await;

            // Queue a call whose deadline expires while the first physical
            // batch is blocked, then fill the pending batch with an ordinary
            // caller. The shared body must use neither caller's deadline.
            let expiring_ctx = ctx.with_timeout(Duration::from_millis(10));
            let expiring =
                tokio::spawn(async move { deadline_isolated_batch(&expiring_ctx, 1).await });
            sleep(Duration::from_millis(30)).await;
            let ordinary = deadline_isolated_batch(&ctx, 2).await;
            let expired = expiring.await.unwrap();

            DEADLINE_BLOCKER_RELEASE.notify_one();
            let blocked = blocker.await.unwrap();

            // The body ran without the expired caller's deadline, but that
            // caller checks its own once the result is back, like Python's
            // batched runner.
            assert!(expired.unwrap_err().is_deadline_exceeded());
            assert_eq!(ordinary?, 2);
            assert_eq!(blocked?, 0);
            Ok(())
        })
        .await
        .unwrap();
    }

    static MEMOIZED_ITEMS_PROCESSED: AtomicUsize = AtomicUsize::new(0);

    #[cocoindex::function(memo, batching, max_batch_size = 8)]
    async fn macro_memoized_batch(
        _ctx: &cocoindex::Ctx,
        items: Vec<i64>,
        factor: i64,
    ) -> cocoindex::Result<Vec<i64>> {
        MEMOIZED_ITEMS_PROCESSED.fetch_add(items.len(), Ordering::SeqCst);
        if items == [1] {
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
        Ok(items.into_iter().map(|item| item * factor).collect())
    }

    async fn run_memoized_batch(app: &App, factor: i64) {
        app.update(move |ctx| async move {
            let calls = [1, 2, 3]
                .into_iter()
                .map(|item| macro_memoized_batch(&ctx, item, factor));
            let outputs = futures::future::join_all(calls).await;
            let outputs = outputs.into_iter().collect::<cocoindex::Result<Vec<_>>>()?;
            assert_eq!(outputs, vec![factor, factor * 2, factor * 3]);
            Ok(())
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn function_memo_batching_caches_items_and_keys_extra_params() {
        MEMOIZED_ITEMS_PROCESSED.store(0, Ordering::SeqCst);
        let (app, _dir) = temp_app("function_memo_batching").await;

        run_memoized_batch(&app, 2).await;
        assert_eq!(MEMOIZED_ITEMS_PROCESSED.load(Ordering::SeqCst), 3);

        run_memoized_batch(&app, 2).await;
        assert_eq!(
            MEMOIZED_ITEMS_PROCESSED.load(Ordering::SeqCst),
            3,
            "unchanged items should all hit their per-item memo entries"
        );

        run_memoized_batch(&app, 3).await;
        assert_eq!(
            MEMOIZED_ITEMS_PROCESSED.load(Ordering::SeqCst),
            6,
            "changing an extra parameter must invalidate every item's memo key"
        );
    }

    static CONTEXT_ITEMS_PROCESSED: AtomicUsize = AtomicUsize::new(0);

    cocoindex::context_key!(
        static BATCH_FACTOR: i64, key = "pipeline/function_batching_context_factor",
        detect_change
    );

    #[cocoindex::function(memo, batching)]
    async fn macro_context_batch(
        ctx: &cocoindex::Ctx,
        items: Vec<i64>,
    ) -> cocoindex::Result<Vec<i64>> {
        let factor = *ctx.get_key(&BATCH_FACTOR)?;
        CONTEXT_ITEMS_PROCESSED.fetch_add(items.len(), Ordering::SeqCst);
        if items == [1] {
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
        Ok(items.into_iter().map(|item| item * factor).collect())
    }

    async fn run_context_batch(db_path: &std::path::Path, factor: i64) {
        let app = Environment::builder()
            .db_path(db_path)
            .provide_key(&BATCH_FACTOR, factor)
            .build()
            .await
            .unwrap()
            .app("function_context_batch")
            .await
            .unwrap();
        app.update(move |ctx| async move {
            let calls = [1, 2, 3]
                .into_iter()
                .map(|item| macro_context_batch(&ctx, item));
            let outputs = futures::future::join_all(calls).await;
            let outputs = outputs.into_iter().collect::<cocoindex::Result<Vec<_>>>()?;
            assert_eq!(outputs, vec![factor, factor * 2, factor * 3]);
            Ok(())
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn function_memo_batching_shares_context_dependencies_with_every_item() {
        CONTEXT_ITEMS_PROCESSED.store(0, Ordering::SeqCst);
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("lmdb");

        run_context_batch(&db_path, 2).await;
        assert_eq!(CONTEXT_ITEMS_PROCESSED.load(Ordering::SeqCst), 3);

        run_context_batch(&db_path, 3).await;
        assert_eq!(
            CONTEXT_ITEMS_PROCESSED.load(Ordering::SeqCst),
            6,
            "every cached item must inherit the batch body's context-key dependency"
        );
    }
}

// ---------------------------------------------------------------------------
// #[cocoindex::function(memo)] macro
// ---------------------------------------------------------------------------

mod memo_test_basic {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    static CALLS: AtomicUsize = AtomicUsize::new(0);

    #[cocoindex::function(memo)]
    async fn the_fn(_ctx: &cocoindex::Ctx, key: &String) -> cocoindex::Result<i32> {
        CALLS.fetch_add(1, Ordering::SeqCst);
        let _ = &key;
        Ok(42)
    }

    #[tokio::test]
    async fn function_macro_memo() {
        // Code hash constant should exist.
        let hash = __COCO_FN_HASH_THE_FN;
        assert_ne!(hash, 0);

        CALLS.store(0, Ordering::SeqCst);
        let (app, _dir) = temp_app("fn_memo").await;

        app.update(|ctx| async move {
            let result = the_fn(&ctx, &"k1".to_string()).await?;
            assert_eq!(result, 42);
            Ok(())
        })
        .await
        .unwrap();

        assert_eq!(CALLS.load(Ordering::SeqCst), 1);
    }
}

mod memo_test_cache_hit {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    static CALLS: AtomicUsize = AtomicUsize::new(0);

    #[cocoindex::function(memo)]
    async fn the_fn(_ctx: &cocoindex::Ctx, key: &String) -> cocoindex::Result<i32> {
        CALLS.fetch_add(1, Ordering::SeqCst);
        let _ = &key;
        Ok(42)
    }

    #[tokio::test]
    async fn function_macro_memo_cache_hit() {
        CALLS.store(0, Ordering::SeqCst);
        let (app, _dir) = temp_app("fn_memo_hit").await;

        // First run — executes.
        app.update(|ctx| async move {
            let result = the_fn(&ctx, &"same_key".to_string()).await?;
            assert_eq!(result, 42);
            Ok(())
        })
        .await
        .unwrap();
        assert_eq!(CALLS.load(Ordering::SeqCst), 1);

        // Second run with same key — cached.
        app.update(|ctx| async move {
            let result = the_fn(&ctx, &"same_key".to_string()).await?;
            assert_eq!(result, 42);
            Ok(())
        })
        .await
        .unwrap();
        assert_eq!(CALLS.load(Ordering::SeqCst), 1); // Not called again.
    }
}

mod memo_test_borrowed_str {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    static CALLS: AtomicUsize = AtomicUsize::new(0);

    #[cocoindex::function(memo)]
    async fn len(_ctx: &cocoindex::Ctx, _input: &str) -> cocoindex::Result<usize> {
        CALLS.fetch_add(1, Ordering::SeqCst);
        Ok(_input.len())
    }

    #[tokio::test]
    async fn function_macro_memo_accepts_borrowed_str() {
        CALLS.store(0, Ordering::SeqCst);
        let (app, _dir) = temp_app("fn_memo_borrowed_str").await;

        app.update(|ctx| async move {
            assert_eq!(len(&ctx, "same").await?, 4);
            Ok(())
        })
        .await
        .unwrap();
        app.update(|ctx| async move {
            assert_eq!(len(&ctx, "same").await?, 4);
            Ok(())
        })
        .await
        .unwrap();

        assert_eq!(CALLS.load(Ordering::SeqCst), 1);
    }
}

mod memo_test_borrowed_slice {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    static CALLS: AtomicUsize = AtomicUsize::new(0);

    #[cocoindex::function]
    async fn total(_ctx: &cocoindex::Ctx, values: &[i64]) -> cocoindex::Result<i64> {
        Ok(values.iter().sum())
    }

    // The memo body sees `ctx` as `&Ctx`, as in the signature, and can pass
    // it straight to another function.
    #[cocoindex::function(memo)]
    async fn memo_total(ctx: &cocoindex::Ctx, values: &[i64]) -> cocoindex::Result<i64> {
        CALLS.fetch_add(1, Ordering::SeqCst);
        total(ctx, values).await
    }

    #[tokio::test]
    async fn function_macro_memo_accepts_borrowed_slice() {
        CALLS.store(0, Ordering::SeqCst);
        let (app, _dir) = temp_app("fn_memo_borrowed_slice").await;
        for expected_calls in [1, 1] {
            app.update(|ctx| async move {
                assert_eq!(memo_total(&ctx, &[1, 2, 3]).await?, 6);
                Ok(())
            })
            .await
            .unwrap();
            assert_eq!(CALLS.load(Ordering::SeqCst), expected_calls);
        }
        app.update(|ctx| async move {
            assert_eq!(memo_total(&ctx, &[4]).await?, 4);
            Ok(())
        })
        .await
        .unwrap();
        assert_eq!(CALLS.load(Ordering::SeqCst), 2);
    }
}

mod memo_test_nested_inputs {
    use super::*;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, OnceLock};

    #[derive(Clone)]
    struct TrackedResource {
        id: &'static str,
        version: u64,
    }

    #[cocoindex::async_trait]
    impl cocoindex::MemoInput for TrackedResource {
        fn write_memo_key(
            &self,
            writer: &mut cocoindex::memo::MemoKeyWriter<'_>,
        ) -> cocoindex::Result<()> {
            writer.write(&self.id)
        }

        async fn memo_state(
            &self,
            previous: Option<&cocoindex::memo::MemoStateValue>,
        ) -> cocoindex::Result<Option<cocoindex::memo::MemoStateDecision>> {
            let previous_version = previous.and_then(|state| state.deserialize::<u64>().ok());
            Ok(Some(cocoindex::memo::MemoStateDecision::new(
                &self.version,
                previous_version == Some(self.version),
            )?))
        }
    }

    #[derive(Clone, cocoindex::MemoInput)]
    struct NestedInput {
        resources: Vec<Arc<TrackedResource>>,
    }

    static ARG_CALLS: AtomicUsize = AtomicUsize::new(0);
    static CONTEXT_CALLS: AtomicUsize = AtomicUsize::new(0);

    #[cocoindex::function(memo)]
    async fn read_argument(_ctx: &cocoindex::Ctx, input: &NestedInput) -> cocoindex::Result<u64> {
        ARG_CALLS.fetch_add(1, Ordering::SeqCst);
        Ok(input.resources.iter().map(|item| item.version).sum())
    }

    fn resources_key() -> &'static ContextKey<Vec<Arc<TrackedResource>>> {
        static KEY: OnceLock<ContextKey<Vec<Arc<TrackedResource>>>> = OnceLock::new();
        KEY.get_or_init(|| ContextKey::new_detect_change("pipeline/nested_memo_input_context"))
    }

    #[cocoindex::function(memo)]
    async fn read_context(ctx: &cocoindex::Ctx) -> cocoindex::Result<u64> {
        CONTEXT_CALLS.fetch_add(1, Ordering::SeqCst);
        read_context_helper(ctx).await
    }

    #[cocoindex::function]
    async fn read_context_helper(ctx: &cocoindex::Ctx) -> cocoindex::Result<u64> {
        Ok(ctx
            .get_key(resources_key())?
            .iter()
            .map(|item| item.version)
            .sum())
    }

    fn nested(version: u64) -> NestedInput {
        NestedInput {
            resources: vec![Arc::new(TrackedResource {
                id: "resource",
                version,
            })],
        }
    }

    #[tokio::test]
    async fn nested_argument_state_controls_real_function_memo_reuse() {
        ARG_CALLS.store(0, Ordering::SeqCst);
        let (app, _dir) = temp_app("nested_argument_memo_state").await;

        for (version, expected_calls) in [(1, 1), (1, 1), (2, 2)] {
            app.update(move |ctx| async move {
                assert_eq!(read_argument(&ctx, &nested(version)).await?, version);
                Ok(())
            })
            .await
            .unwrap();
            assert_eq!(ARG_CALLS.load(Ordering::SeqCst), expected_calls);
        }
    }

    #[tokio::test]
    async fn nested_context_state_controls_real_function_memo_reuse() {
        CONTEXT_CALLS.store(0, Ordering::SeqCst);
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("lmdb");

        async fn run(path: PathBuf, version: u64) -> u64 {
            let app = Environment::builder()
                .db_path(path)
                .provide_key(resources_key(), nested(version).resources)
                .build()
                .await
                .unwrap()
                .app("nested_context_memo_state")
                .await
                .unwrap();
            app.update(|ctx| async move { read_context(&ctx).await })
                .await
                .unwrap()
        }

        assert_eq!(run(db_path.clone(), 1).await, 1);
        assert_eq!(CONTEXT_CALLS.load(Ordering::SeqCst), 1);
        assert_eq!(run(db_path.clone(), 1).await, 1);
        assert_eq!(CONTEXT_CALLS.load(Ordering::SeqCst), 1);
        assert_eq!(run(db_path, 2).await, 2);
        assert_eq!(CONTEXT_CALLS.load(Ordering::SeqCst), 2);
    }
}

mod memo_test_file_state {
    use super::*;
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, OnceLock};
    use std::time::{Duration, SystemTime};

    use cocoindex::resources::file::FileLike;
    use cocoindex::resources::fs::{FileEntry, FilePath, walk_dir};
    use cocoindex::{ContextKey, Ctx, Result};

    fn calls_key() -> &'static ContextKey<Arc<AtomicUsize>> {
        static KEY: OnceLock<ContextKey<Arc<AtomicUsize>>> = OnceLock::new();
        KEY.get_or_init(|| ContextKey::new("pipeline/file_memo_state_calls"))
    }

    fn read_source_file(root: &Path) -> FileEntry {
        walk_dir(FilePath::with_base_dir(
            "docs",
            root.to_path_buf(),
            PathBuf::new(),
        ))
        .recursive(true)
        .walk()
        .unwrap()
        .into_iter()
        .find(|file| file.key() == "note.txt")
        .unwrap()
    }

    fn read_source_files(root: &Path) -> Vec<FileEntry> {
        let mut files = walk_dir(FilePath::with_base_dir(
            "docs",
            root.to_path_buf(),
            PathBuf::new(),
        ))
        .recursive(true)
        .walk()
        .unwrap();
        files.sort_by_key(FileEntry::key);
        files
    }

    #[cocoindex::function(memo)]
    async fn read_file(ctx: &Ctx, file: &FileEntry) -> Result<String> {
        ctx.get_key(calls_key())?.fetch_add(1, Ordering::SeqCst);
        file.read_text().await
    }

    #[cocoindex::function(memo)]
    async fn read_files(ctx: &Ctx, files: &Vec<FileEntry>) -> Result<Vec<String>> {
        ctx.get_key(calls_key())?.fetch_add(1, Ordering::SeqCst);
        let mut result = Vec::with_capacity(files.len());
        for file in files {
            result.push(format!("{}={}", file.key(), file.read_text().await?));
        }
        Ok(result)
    }

    async fn assert_file_list(app: &cocoindex::App, root: &Path, reverse: bool, expected: &[&str]) {
        let root = root.to_path_buf();
        let actual = app
            .update(move |ctx| async move {
                let mut files = read_source_files(&root);
                if reverse {
                    files.reverse();
                }
                read_files(&ctx, &files).await
            })
            .await
            .unwrap();
        assert_eq!(actual, expected);
    }

    #[tokio::test]
    async fn file_memo_state_reuses_cache_when_mtime_changes_but_content_is_same() {
        let source = tempfile::tempdir().unwrap();
        let source_path = source.path().to_path_buf();
        let file_path = source_path.join("note.txt");
        std::fs::write(&file_path, "same").unwrap();

        let calls = Arc::new(AtomicUsize::new(0));
        let dir = tempfile::tempdir().unwrap();
        let app = Environment::builder()
            .db_path(dir.path().join("lmdb"))
            .provide_key(calls_key(), calls.clone())
            .build()
            .await
            .unwrap()
            .app("file_memo_state_reuses_same_content")
            .await
            .unwrap();

        app.update({
            let source_path = source_path.clone();
            |ctx| async move {
                let file = read_source_file(&source_path);
                assert_eq!(read_file(&ctx, &file).await?, "same");
                Ok(())
            }
        })
        .await
        .unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        tokio::time::sleep(Duration::from_millis(20)).await;
        std::fs::write(&file_path, "same").unwrap();
        app.update({
            let source_path = source_path.clone();
            |ctx| async move {
                let file = read_source_file(&source_path);
                assert_eq!(read_file(&ctx, &file).await?, "same");
                Ok(())
            }
        })
        .await
        .unwrap();
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "same content with a new mtime should reuse cached work"
        );

        tokio::time::sleep(Duration::from_millis(20)).await;
        std::fs::write(&file_path, "changed").unwrap();
        app.update({
            let source_path = source_path.clone();
            |ctx| async move {
                let file = read_source_file(&source_path);
                assert_eq!(read_file(&ctx, &file).await?, "changed");
                Ok(())
            }
        })
        .await
        .unwrap();
        assert_eq!(
            calls.load(Ordering::SeqCst),
            2,
            "changed content must invalidate the memoized result"
        );
    }

    fn set_modified(path: &Path, modified: SystemTime) {
        std::fs::File::options()
            .write(true)
            .open(path)
            .unwrap()
            .set_modified(modified)
            .unwrap();
    }

    #[tokio::test]
    async fn file_memo_state_detects_a_rewrite_in_the_same_mtime_tick() {
        let source = tempfile::tempdir().unwrap();
        let source_path = source.path().to_path_buf();
        let file_path = source_path.join("note.txt");
        std::fs::write(&file_path, "version-1").unwrap();
        // Dated ahead of the clock, so the first read sees an unsettled mtime however
        // slow the runner is.
        set_modified(&file_path, SystemTime::now() + Duration::from_secs(60));

        let calls = Arc::new(AtomicUsize::new(0));
        let dir = tempfile::tempdir().unwrap();
        let app = Environment::builder()
            .db_path(dir.path().join("lmdb"))
            .provide_key(calls_key(), calls.clone())
            .build()
            .await
            .unwrap()
            .app("file_memo_state_same_mtime_tick")
            .await
            .unwrap();

        app.update({
            let source_path = source_path.clone();
            |ctx| async move {
                let file = read_source_file(&source_path);
                assert_eq!(read_file(&ctx, &file).await?, "version-1");
                Ok(())
            }
        })
        .await
        .unwrap();

        // A rewrite in the same timestamp tick keeps the mtime: put it back by hand.
        let modified = std::fs::metadata(&file_path).unwrap().modified().unwrap();
        std::fs::write(&file_path, "version-2").unwrap();
        set_modified(&file_path, modified);
        app.update({
            let source_path = source_path.clone();
            |ctx| async move {
                let file = read_source_file(&source_path);
                assert_eq!(read_file(&ctx, &file).await?, "version-2");
                Ok(())
            }
        })
        .await
        .unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn file_container_tracks_unchanged_content_add_remove_and_reorder() {
        let source = tempfile::tempdir().unwrap();
        let root = source.path();
        std::fs::write(root.join("a.txt"), "A").unwrap();
        std::fs::write(root.join("b.txt"), "B").unwrap();

        let calls = Arc::new(AtomicUsize::new(0));
        let dir = tempfile::tempdir().unwrap();
        let app = Environment::builder()
            .db_path(dir.path().join("lmdb"))
            .provide_key(calls_key(), calls.clone())
            .build()
            .await
            .unwrap()
            .app("file_container_memo_state")
            .await
            .unwrap();

        assert_file_list(&app, root, false, &["a.txt=A", "b.txt=B"]).await;
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        assert_file_list(&app, root, false, &["a.txt=A", "b.txt=B"]).await;
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "unchanged input should hit"
        );

        tokio::time::sleep(Duration::from_millis(20)).await;
        std::fs::write(root.join("b.txt"), "B2").unwrap();
        assert_file_list(&app, root, false, &["a.txt=A", "b.txt=B2"]).await;
        assert_eq!(
            calls.load(Ordering::SeqCst),
            2,
            "changed content should miss"
        );

        std::fs::write(root.join("c.txt"), "C").unwrap();
        assert_file_list(&app, root, false, &["a.txt=A", "b.txt=B2", "c.txt=C"]).await;
        assert_eq!(calls.load(Ordering::SeqCst), 3, "added file should miss");

        assert_file_list(&app, root, true, &["c.txt=C", "b.txt=B2", "a.txt=A"]).await;
        assert_eq!(
            calls.load(Ordering::SeqCst),
            4,
            "reordered files should miss"
        );

        std::fs::remove_file(root.join("c.txt")).unwrap();
        assert_file_list(&app, root, false, &["a.txt=A", "b.txt=B2"]).await;
        assert_eq!(calls.load(Ordering::SeqCst), 5, "removed file should miss");
    }
}

// Two functions with same signature but different bodies produce different code hashes.
#[cocoindex::function(memo)]
async fn hash_fn_a(_ctx: &cocoindex::Ctx, _key: &String) -> cocoindex::Result<i32> {
    Ok(111)
}

#[cocoindex::function(memo)]
async fn hash_fn_b(_ctx: &cocoindex::Ctx, _key: &String) -> cocoindex::Result<i32> {
    Ok(222)
}

#[test]
fn function_macro_memo_code_hash_invalidation() {
    // Different function bodies must produce different code hashes.
    assert_ne!(__COCO_FN_HASH_HASH_FN_A, __COCO_FN_HASH_HASH_FN_B);
}

mod function_macro_identity_tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, OnceLock};

    use cocoindex::{ContextKey, Ctx, Result};

    fn calls_key() -> &'static ContextKey<Arc<AtomicUsize>> {
        static KEY: OnceLock<ContextKey<Arc<AtomicUsize>>> = OnceLock::new();
        KEY.get_or_init(|| ContextKey::new("pipeline/function_macro_identity_calls"))
    }

    #[cocoindex::function(memo)]
    async fn first(ctx: &Ctx, input: &String) -> Result<String> {
        ctx.get_key(calls_key())?.fetch_add(1, Ordering::SeqCst);
        Ok(input.clone())
    }

    #[cocoindex::function(memo)]
    async fn second(ctx: &Ctx, input: &String) -> Result<String> {
        ctx.get_key(calls_key())?.fetch_add(1, Ordering::SeqCst);
        Ok(input.clone())
    }

    #[tokio::test]
    async fn identical_body_functions_do_not_share_memo_entries() {
        let dir = tempfile::tempdir().unwrap();
        let calls = Arc::new(AtomicUsize::new(0));
        let app = cocoindex::Environment::builder()
            .db_path(dir.path().join("lmdb"))
            .provide_key(calls_key(), calls.clone())
            .build()
            .await
            .unwrap()
            .app("function_identity_memo")
            .await
            .unwrap();

        app.update(|ctx| async move {
            let input = "same-key".to_string();
            assert_eq!(first(&ctx, &input).await?, "same-key");
            assert_eq!(second(&ctx, &input).await?, "same-key");
            Ok(())
        })
        .await
        .unwrap();

        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }
}

mod function_macro_memo_key_tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, OnceLock};

    use cocoindex::{ContextKey, Ctx, Result};
    use serde::Serialize;

    #[derive(Clone, Serialize)]
    struct Entry {
        name: String,
        version: u32,
        content: String,
    }

    fn calls_key() -> &'static ContextKey<Arc<AtomicUsize>> {
        static KEY: OnceLock<ContextKey<Arc<AtomicUsize>>> = OnceLock::new();
        KEY.get_or_init(|| ContextKey::new("pipeline/function_macro_memo_key_calls"))
    }

    fn entry_name_version(entry: &Entry) -> (String, u32) {
        (entry.name.clone(), entry.version)
    }

    #[cocoindex::function(memo, memo_key(entry = entry_name_version, extra = skip))]
    async fn transform_entry(ctx: &Ctx, entry: &Entry, extra: &String) -> Result<String> {
        ctx.get_key(calls_key())?.fetch_add(1, Ordering::SeqCst);
        Ok(format!("{}:{extra}", entry.content))
    }
    #[tokio::test]
    async fn memo_key_transform_and_skip_for_function_macro() {
        let dir = tempfile::tempdir().unwrap();
        let calls = Arc::new(AtomicUsize::new(0));
        let app = cocoindex::Environment::builder()
            .db_path(dir.path().join("lmdb"))
            .provide_key(calls_key(), calls.clone())
            .build()
            .await
            .unwrap()
            .app("function_macro_memo_key")
            .await
            .unwrap();

        app.update(|ctx| async move {
            let first = Entry {
                name: "A".into(),
                version: 1,
                content: "content-v1".into(),
            };
            let changed_unkeyed = Entry {
                name: "A".into(),
                version: 1,
                content: "content-v1-changed".into(),
            };
            let changed_keyed = Entry {
                name: "A".into(),
                version: 2,
                content: "content-v2".into(),
            };

            assert_eq!(
                transform_entry(&ctx, &first, &"debug-a".to_string()).await?,
                "content-v1:debug-a"
            );
            assert_eq!(
                transform_entry(&ctx, &changed_unkeyed, &"debug-b".to_string()).await?,
                "content-v1:debug-a"
            );
            assert_eq!(
                transform_entry(&ctx, &changed_keyed, &"debug-c".to_string()).await?,
                "content-v2:debug-c"
            );
            Ok(())
        })
        .await
        .unwrap();

        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }
}

// ---------------------------------------------------------------------------
// ctx.mount_each()
// ---------------------------------------------------------------------------

#[tokio::test]
async fn ctx_mount_each() {
    use serde::{Deserialize, Serialize};

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    struct Output {
        name: String,
        value: i32,
    }

    let (app, _dir) = temp_app("mount_each").await;
    app.update(|ctx| async move {
        let items = vec![("alpha", 1), ("beta", 2), ("gamma", 3)];
        let results: Vec<Output> = ctx
            .use_mount_each(
                items,
                |&(name, _)| name.to_string(),
                |_child_ctx, (name, value)| async move {
                    Ok(Output {
                        name: name.to_string(),
                        value: value * 10,
                    })
                },
            )
            .await?;

        assert_eq!(results.len(), 3);
        assert_eq!(results[0].name, "alpha");
        assert_eq!(results[0].value, 10);
        assert_eq!(results[1].name, "beta");
        assert_eq!(results[1].value, 20);
        assert_eq!(results[2].name, "gamma");
        assert_eq!(results[2].value, 30);
        Ok(())
    })
    .await
    .unwrap();
}

/// The Rust SDK takes the same selector as Python: an unselected background
/// mount (`ctx.mount`, for the first key here, or `ctx.mount_each`) does not run
/// and is not treated as gone.
#[tokio::test]
async fn component_selector_runs_only_the_selected_background_mounts() {
    use cocoindex::{ComponentSelector, StableKey, StablePath, UpdateOptions};
    use std::sync::{Arc, Mutex};

    async fn run(
        app: &App,
        mounted: &'static [&'static str],
        selector: Option<ComponentSelector>,
    ) -> Vec<String> {
        let ran = Arc::new(Mutex::new(Vec::new()));
        let recorded = ran.clone();
        app.update_with_options(
            UpdateOptions {
                component_selector: selector,
                ..UpdateOptions::default()
            },
            move |ctx| async move {
                let (singles, each) = mounted.split_at(1);
                for key in singles {
                    let ran = recorded.clone();
                    ctx.mount(key, move |_ctx| async move {
                        ran.lock().unwrap().push(key.to_string());
                        Ok(())
                    })
                    .await?;
                }
                let each: Vec<String> = each.iter().map(|key| key.to_string()).collect();
                ctx.mount_each(
                    each,
                    |key: &String| key.clone(),
                    move |_ctx, key: String| {
                        let ran = recorded.clone();
                        async move {
                            ran.lock().unwrap().push(key);
                            Ok(())
                        }
                    },
                )
                .await?;
                Ok(())
            },
        )
        .await
        .unwrap();
        let mut names = ran.lock().unwrap().clone();
        names.sort();
        names
    }

    let (app, _dir) = temp_app("component_selector").await;
    assert_eq!(run(&app, &["a", "b"], None).await, ["a", "b"]);

    let select_a =
        || ComponentSelector::new([StablePath::root().concat_part(StableKey::Str(Arc::from("a")))]);
    assert_eq!(run(&app, &["a", "b"], Some(select_a())).await, ["a"]);
    let select_b =
        || ComponentSelector::new([StablePath::root().concat_part(StableKey::Str(Arc::from("b")))]);
    assert_eq!(run(&app, &["a", "b"], Some(select_b())).await, ["b"]);
    // "b" is no longer mounted, and the selector leaves it alone.
    assert_eq!(run(&app, &["a"], Some(select_a())).await, ["a"]);
    assert_eq!(
        run(&app, &["a", "b"], Some(ComponentSelector::new([]))).await,
        Vec::<String>::new()
    );
}

#[tokio::test]
async fn ctx_mount_each_independent_memo() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let (app, _dir) = temp_app("mount_each_memo").await;
    let call_count = Arc::new(AtomicUsize::new(0));

    // First run: two children, each memos.
    let count = call_count.clone();
    app.update(|ctx| async move {
        let items = vec!["child_a", "child_b"];
        let results: Vec<i32> = ctx
            .use_mount_each(items, |name| name.to_string(), {
                let count = count.clone();
                move |child_ctx, name| {
                    let count = count.clone();
                    async move {
                        child_ctx
                            .memo(&name, {
                                let count = count.clone();
                                move |_ctx| async move {
                                    count.fetch_add(1, Ordering::SeqCst);
                                    Ok(1i32)
                                }
                            })
                            .await
                    }
                }
            })
            .await?;

        assert_eq!(results, vec![1, 1]);
        Ok(())
    })
    .await
    .unwrap();
    assert_eq!(call_count.load(Ordering::SeqCst), 2); // Both executed.

    // Second run with same keys — both cached.
    let count = call_count.clone();
    app.update(|ctx| async move {
        let items = vec!["child_a", "child_b"];
        let results: Vec<i32> = ctx
            .use_mount_each(items, |name| name.to_string(), {
                let count = count.clone();
                move |child_ctx, name| {
                    let count = count.clone();
                    async move {
                        child_ctx
                            .memo(&name, {
                                let count = count.clone();
                                move |_ctx| async move {
                                    count.fetch_add(1, Ordering::SeqCst);
                                    Ok(999i32)
                                }
                            })
                            .await
                    }
                }
            })
            .await?;

        assert_eq!(results, vec![1, 1]); // Cached values.
        Ok(())
    })
    .await
    .unwrap();
    assert_eq!(call_count.load(Ordering::SeqCst), 2); // Not called again.
}

#[tokio::test]
async fn ctx_mount_each_preserves_input_order_under_concurrency() {
    let (app, _dir) = temp_app("mount_each_order").await;
    app.update(|ctx| async move {
        let items = vec![("slow", 30_u64), ("fast", 0_u64), ("mid", 10_u64)];
        let results: Vec<String> = ctx
            .use_mount_each(
                items.clone(),
                |&(name, _)| name.to_string(),
                |_child_ctx, (name, delay)| async move {
                    sleep(Duration::from_millis(delay)).await;
                    Ok(name.to_string())
                },
            )
            .await?;

        assert_eq!(results, vec!["slow", "fast", "mid"]);
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn max_inflight_components_limits_mount_each_concurrency() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn record_peak(current: &AtomicUsize, peak: &AtomicUsize) {
        let now = current.fetch_add(1, Ordering::SeqCst) + 1;
        let mut observed = peak.load(Ordering::SeqCst);
        while now > observed {
            match peak.compare_exchange(observed, now, Ordering::SeqCst, Ordering::SeqCst) {
                Ok(_) => break,
                Err(next) => observed = next,
            }
        }
    }

    let (app, _dir) = temp_app_with_max_inflight("mount_each_max_inflight", 2).await;
    let current = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));
    let total = Arc::new(AtomicUsize::new(0));

    app.update({
        let current = current.clone();
        let peak = peak.clone();
        let total = total.clone();
        move |ctx| async move {
            let items: Vec<usize> = (0..6).collect();
            ctx.mount_each(items, |i| i.to_string(), {
                let current = current.clone();
                let peak = peak.clone();
                let total = total.clone();
                move |_child_ctx, _i| {
                    let current = current.clone();
                    let peak = peak.clone();
                    let total = total.clone();
                    async move {
                        total.fetch_add(1, Ordering::SeqCst);
                        record_peak(&current, &peak);
                        sleep(Duration::from_millis(50)).await;
                        current.fetch_sub(1, Ordering::SeqCst);
                        Ok(())
                    }
                }
            })
            .await?;
            Ok(())
        }
    })
    .await
    .unwrap();

    assert_eq!(total.load(Ordering::SeqCst), 6);
    assert!(
        peak.load(Ordering::SeqCst) <= 2,
        "peak concurrency exceeded max_inflight_components"
    );
}

#[tokio::test]
async fn max_inflight_components_allows_nested_scope_with_single_permit() {
    let (app, _dir) = temp_app_with_max_inflight("nested_scope_max_inflight_one", 1).await;

    // This is a liveness check: with a single permit, nested scopes must not
    // deadlock (the parent releases its permit before a child acquires one).
    // The timeout only exists to turn a genuine deadlock-hang into a failure
    // instead of hanging the whole test binary — a real deadlock never makes
    // progress, so a generous bound still catches it. Keep it generous: the 8
    // nested components each commit LMDB write txns with fsync, which is slow on
    // Windows CI under load and was flaking a tighter 3s bound (issue: Elapsed).
    tokio::time::timeout(Duration::from_secs(60), async {
        app.update(|ctx| async move {
            for i in 0..4 {
                let key = format!("child-{i}");
                ctx.scope(&key, |child| async move {
                    child
                        .scope(&"grandchild", |_grandchild| async move { Ok(()) })
                        .await?;
                    Ok(())
                })
                .await?;
            }
            Ok(())
        })
        .await
    })
    .await
    .expect("nested scopes should not deadlock with max_inflight_components=1")
    .unwrap();
}

#[tokio::test]
async fn public_target_state_api_reconciles_typed_actions_and_tracking_records() {
    use cocoindex::{
        StableKey, TargetAction, TargetActionSink, TargetHandler, TargetReconcileOutput,
        declare_target_state, register_root_target_states_provider,
    };
    use serde::{Deserialize, Serialize};
    use std::sync::{Arc, Mutex};

    #[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
    struct WriteAction {
        key: String,
        value: String,
    }

    #[derive(Clone)]
    struct MemoryHandler {
        sink: TargetActionSink<WriteAction>,
    }

    impl TargetHandler<String> for MemoryHandler {
        type TrackingRecord = String;
        type Action = WriteAction;

        fn reconcile(
            &self,
            key: StableKey,
            desired_target_state: Option<String>,
            prev_possible_records: Vec<Self::TrackingRecord>,
            _prev_may_be_missing: bool,
        ) -> cocoindex::Result<Option<TargetReconcileOutput<Self::Action, Self::TrackingRecord>>>
        {
            let Some(value) = desired_target_state else {
                return Ok(None);
            };
            if prev_possible_records.iter().any(|prev| prev == &value) {
                return Ok(None);
            }
            Ok(Some(TargetReconcileOutput {
                action: TargetAction::Update(WriteAction {
                    key: key.to_string(),
                    value: value.clone(),
                }),
                sink: self.sink.clone(),
                tracking_record: Some(value),
                child_invalidation: None,
            }))
        }
    }

    let (app, _dir) = temp_app("public_target_state_api").await;
    let applied = Arc::new(Mutex::new(Vec::<WriteAction>::new()));

    async fn run(
        app: &App,
        applied: Arc<Mutex<Vec<WriteAction>>>,
        value: &'static str,
    ) -> cocoindex::Result<()> {
        app.update(move |ctx| {
            let applied = applied.clone();
            async move {
                let sink = TargetActionSink::from_async_fn(move |actions| {
                    let applied = applied.clone();
                    async move {
                        let mut applied = applied.lock().unwrap();
                        for action in actions {
                            if let TargetAction::Update(action) = action {
                                applied.push(action);
                            }
                        }
                        Ok(())
                    }
                });
                let provider = register_root_target_states_provider(
                    &ctx,
                    "test/public_target_state_api",
                    MemoryHandler { sink },
                )?;
                declare_target_state(&ctx, provider.target_state("row-1", value.to_string()))?;
                Ok(())
            }
        })
        .await
    }

    run(&app, applied.clone(), "v1").await.unwrap();
    run(&app, applied.clone(), "v1").await.unwrap();
    run(&app, applied.clone(), "v2").await.unwrap();

    let applied = applied.lock().unwrap();
    assert_eq!(
        applied.as_slice(),
        &[
            WriteAction {
                key: "\"row-1\"".to_string(),
                value: "v1".to_string(),
            },
            WriteAction {
                key: "\"row-1\"".to_string(),
                value: "v2".to_string(),
            },
        ]
    );
}

#[tokio::test]
async fn ctx_stats_group_reports_scoped_child_stats() {
    use std::sync::{Arc, Mutex};

    let (app, _dir) = temp_app("stats_group_scoped_child_stats").await;
    let group_handle_slot = Arc::new(Mutex::new(None));
    let slot_for_update = group_handle_slot.clone();

    app.update(move |ctx| async move {
        let (sum, handle) = ctx
            .stats_group("Indexing docs", |group_ctx, _handle| async move {
                let values = group_ctx
                    .use_mount_each(
                        vec![1, 2],
                        |item| *item,
                        |child, item| async move {
                            child
                                .memo(&item, move |_ctx| async move { Ok(item * 10) })
                                .await
                        },
                    )
                    .await?;
                Ok::<_, cocoindex::Error>(values.into_iter().sum::<i32>())
            })
            .await?;
        assert_eq!(sum, 30);
        *slot_for_update.lock().unwrap() = Some(handle);
        Ok::<_, cocoindex::Error>(())
    })
    .await
    .unwrap();

    let mut group_handle = group_handle_slot.lock().unwrap().take().unwrap();
    loop {
        if group_handle.changed().await.unwrap().is_done() {
            break;
        }
    }
    let stats = group_handle.stats_snapshot();
    assert!(
        stats.processed > 0,
        "expected scoped group to report processed work, got {stats:?}"
    );
}

#[tokio::test]
async fn ctx_stats_group_with_options_reports_scoped_child_stats() {
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    let (app, _dir) = temp_app("stats_group_with_options").await;
    let group_handle_slot = Arc::new(Mutex::new(None));
    let slot_for_update = group_handle_slot.clone();

    app.update(move |ctx| async move {
        let options = cocoindex::StatsGroupOptions {
            report_to_stdout: true,
            refresh_interval: Some(Duration::from_millis(50)),
        };
        let (sum, handle) = ctx
            .stats_group_with_options(
                "Indexing docs (reported)",
                options,
                |group_ctx, _h| async move {
                    let values = group_ctx
                        .use_mount_each(
                            vec![1, 2, 3],
                            |item| *item,
                            |child, item| async move {
                                child
                                    .memo(&item, move |_ctx| async move { Ok(item * 10) })
                                    .await
                            },
                        )
                        .await?;
                    Ok::<_, cocoindex::Error>(values.into_iter().sum::<i32>())
                },
            )
            .await?;
        assert_eq!(sum, 60);
        *slot_for_update.lock().unwrap() = Some(handle);
        Ok::<_, cocoindex::Error>(())
    })
    .await
    .unwrap();

    let mut group_handle = group_handle_slot.lock().unwrap().take().unwrap();
    loop {
        if group_handle.changed().await.unwrap().is_done() {
            break;
        }
    }
    let stats = group_handle.stats_snapshot();
    assert!(
        stats.processed > 0,
        "expected reported group to process work, got {stats:?}"
    );
}

#[tokio::test]
async fn ctx_stats_group_terminates_when_body_errors() {
    use std::sync::{Arc, Mutex};

    let (app, _dir) = temp_app("stats_group_error_terminates").await;
    let group_handle_slot = Arc::new(Mutex::new(None));
    let slot_for_update = group_handle_slot.clone();

    let result = app
        .update(move |ctx| async move {
            let _: ((), cocoindex::StatsGroupHandle) = ctx
                .stats_group("Failing group", move |_group_ctx, handle| {
                    let slot = slot_for_update.clone();
                    async move {
                        *slot.lock().unwrap() = Some(handle);
                        Err::<(), _>(cocoindex::Error::engine("group failed"))
                    }
                })
                .await?;
            Ok::<_, cocoindex::Error>(())
        })
        .await;

    assert!(result.unwrap_err().to_string().contains("group failed"));

    let mut group_handle = group_handle_slot.lock().unwrap().take().unwrap();
    loop {
        if group_handle.changed().await.unwrap().is_done() {
            break;
        }
    }
}

#[tokio::test]
async fn ctx_auto_refresh_runs_once_in_catchup_mode() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let (app, _dir) = temp_app("auto_refresh_catchup").await;
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_for_update = calls.clone();

    app.update(move |ctx| async move {
        ctx.auto_refresh(&"poller", Duration::from_millis(1), move |_ctx| {
            let calls = calls_for_update.clone();
            async move {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
        })
        .await
    })
    .await
    .unwrap();

    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn ctx_auto_refresh_live_continues_after_post_ready_cycle_error() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::Notify;

    let (app, _dir) = temp_app("auto_refresh_live_error_continue").await;
    let calls = Arc::new(AtomicUsize::new(0));
    let third_call = Arc::new(Notify::new());
    let calls_for_update = calls.clone();
    let notify_for_update = third_call.clone();

    let handle = app
        .start_update_with_options(
            cocoindex::UpdateOptions {
                full_reprocess: false,
                live: true,
                ..cocoindex::UpdateOptions::default()
            },
            move |ctx| async move {
                ctx.auto_refresh(&"poller", Duration::from_millis(5), move |_ctx| {
                    let calls = calls_for_update.clone();
                    let notify = notify_for_update.clone();
                    async move {
                        let call = calls.fetch_add(1, Ordering::SeqCst) + 1;
                        if call == 2 {
                            return Err(cocoindex::Error::engine("cycle failed"));
                        }
                        if call >= 3 {
                            // Keeps a permit if the test is not waiting yet.
                            notify.notify_one();
                        }
                        Ok(())
                    }
                })
                .await
            },
        )
        .unwrap();

    tokio::time::timeout(Duration::from_secs(5), third_call.notified())
        .await
        .unwrap();
    assert!(calls.load(Ordering::SeqCst) >= 3);

    let _ = app.drop_state().await;
    let _ = tokio::time::timeout(Duration::from_secs(5), handle.result()).await;
}

// ---------------------------------------------------------------------------
// ctx.map()
// ---------------------------------------------------------------------------

#[tokio::test]
async fn ctx_map() {
    let (app, _dir) = temp_app("ctx_map").await;
    app.update(|ctx| async move {
        let items = vec![1, 2, 3, 4, 5];
        let results: Vec<i32> = ctx.map(items, |x| async move { Ok(x * x) }).await?;
        assert_eq!(results, vec![1, 4, 9, 16, 25]);
        Ok(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn ctx_map_error_propagation() {
    let (app, _dir) = temp_app("ctx_map_err").await;
    let result = app
        .update(|ctx| async move {
            let items = vec![1, 2, 3];
            let _: Vec<i32> = ctx
                .map(items, |x| async move {
                    if x == 2 {
                        Err(cocoindex::Error::engine("boom"))
                    } else {
                        Ok(x)
                    }
                })
                .await?;
            Ok(())
        })
        .await;
    assert!(result.is_err());
}

// ---------------------------------------------------------------------------
// Mock-API integration tests: one per macro mode
// ---------------------------------------------------------------------------

/// Mock API client: counts calls, transforms input → output.
#[derive(Clone)]
struct MockApi {
    calls: std::sync::Arc<std::sync::atomic::AtomicUsize>,
}

impl MockApi {
    fn new() -> Self {
        Self {
            calls: std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        }
    }
    fn call_count(&self) -> usize {
        self.calls.load(std::sync::atomic::Ordering::SeqCst)
    }
    /// Simulate an API call: increment counter, return "api:<input>".
    async fn call(&self, input: &str) -> cocoindex::Result<String> {
        self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        // Simulate latency
        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        Ok(format!("api:{input}"))
    }
}

// -- Mode 1: #[cocoindex::function] (bare — change tracking only) -----------

mod mock_bare {
    use super::*;

    /// Bare function: no memo, no batching. Body runs every time.
    #[cocoindex::function]
    async fn analyze(ctx: &cocoindex::Ctx, input: &str) -> cocoindex::Result<String> {
        let api = ctx.get_or_err::<MockApi>().unwrap().clone();
        api.call(input).await
    }

    #[tokio::test]
    async fn bare_calls_api_every_time() {
        let api = MockApi::new();
        let dir = tempfile::tempdir().unwrap();
        let app = cocoindex::Environment::builder()
            .db_path(dir.path().join("lmdb"))
            .provide(api.clone())
            .build()
            .await
            .unwrap()
            .app("mock_bare")
            .await
            .unwrap();

        // First run.
        app.update(|ctx| async move {
            let result = analyze(&ctx, "hello").await?;
            assert_eq!(result, "api:hello");
            Ok(())
        })
        .await
        .unwrap();
        assert_eq!(api.call_count(), 1);

        // Second run — same input, body runs again (no caching).
        app.update(|ctx| async move {
            let result = analyze(&ctx, "hello").await?;
            assert_eq!(result, "api:hello");
            Ok(())
        })
        .await
        .unwrap();
        assert_eq!(
            api.call_count(),
            2,
            "bare function should call API every time"
        );
    }
}

// -- Mode 2: #[cocoindex::function(memo)] -----------------------------------

mod mock_memo {
    use super::*;

    /// Whole-function memoization should use the attribute. Its body receives
    /// the memo-scoped `Ctx`, so non-serializable resources remain
    /// available through normal context lookup. A skipped argument needs only
    /// `Clone`; `MockApi` intentionally does not implement `Serialize`.
    #[cocoindex::function(memo, memo_key(_client = skip))]
    async fn analyze(
        ctx: &cocoindex::Ctx,
        input: String,
        _client: &MockApi,
    ) -> cocoindex::Result<String> {
        ctx.get_or_err::<MockApi>()?.call(&input).await
    }

    #[tokio::test]
    async fn memo_caches_on_second_run() {
        let api = MockApi::new();
        let dir = tempfile::tempdir().unwrap();
        let app = cocoindex::Environment::builder()
            .db_path(dir.path().join("lmdb"))
            .provide(api.clone())
            .build()
            .await
            .unwrap()
            .app("mock_memo")
            .await
            .unwrap();

        // First run — cache miss, API called.
        let client = api.clone();
        app.update(move |ctx| async move {
            let result = analyze(&ctx, "hello".to_string(), &client).await?;
            assert_eq!(result, "api:hello");
            Ok(())
        })
        .await
        .unwrap();
        assert_eq!(api.call_count(), 1);

        // Second run — same input, cache hit, API NOT called.
        let client = api.clone();
        app.update(move |ctx| async move {
            let result = analyze(&ctx, "hello".to_string(), &client).await?;
            assert_eq!(result, "api:hello");
            Ok(())
        })
        .await
        .unwrap();
        assert_eq!(api.call_count(), 1, "memo should return cached result");

        // A distinct non-serializable skipped client does not alter the key.
        let skipped_client = MockApi::new();
        let client = skipped_client.clone();
        app.update(move |ctx| async move {
            let result = analyze(&ctx, "hello".to_string(), &client).await?;
            assert_eq!(result, "api:hello");
            Ok(())
        })
        .await
        .unwrap();
        assert_eq!(api.call_count(), 1, "skipped client should not invalidate");
        assert_eq!(skipped_client.call_count(), 0);

        // A keyed argument change still misses the cache.
        let client = api.clone();
        app.update(move |ctx| async move {
            let result = analyze(&ctx, "world".to_string(), &client).await?;
            assert_eq!(result, "api:world");
            Ok(())
        })
        .await
        .unwrap();
        assert_eq!(api.call_count(), 2, "different key should miss cache");
    }
}

// ---------------------------------------------------------------------------
// fs::walk + FileEntry
// ---------------------------------------------------------------------------

#[test]
fn fs_walk_integration() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("main.rs"), "fn main() {}").unwrap();
    std::fs::write(dir.path().join("lib.rs"), "pub mod foo;").unwrap();
    std::fs::write(dir.path().join("readme.md"), "# Hello").unwrap();

    let files = cocoindex::resources::fs::walk(dir.path(), &["**/*.rs"]).unwrap();
    assert_eq!(files.len(), 2);

    let file = &files[0]; // lib.rs (sorted)
    assert_eq!(file.stem(), "lib");
    assert_eq!(file.content_str().unwrap(), "pub mod foo;");
}

// ---------------------------------------------------------------------------
// Error Handling and API Constraints
// ---------------------------------------------------------------------------

#[tokio::test]
async fn ctx_mount_each_rejects_duplicate_keys() {
    let (app, _dir) = temp_app("mount_each_dupes").await;
    let result = app
        .update(|ctx| async move {
            // "alpha" is duplicated
            let items = vec![("alpha", 1), ("beta", 2), ("alpha", 3)];
            let _: Vec<i32> = ctx
                .use_mount_each(
                    items,
                    |&(name, _)| name.to_string(), // duplicate 'alpha' keys
                    |_child_ctx, (_, value)| async move { Ok(value) },
                )
                .await?;
            Ok(())
        })
        .await;

    assert!(result.is_err());
    assert!(
        result
            .unwrap_err()
            .to_string()
            .contains("duplicate key `alpha`")
    );
}

// ---------------------------------------------------------------------------
// DirTarget — declarative directory target (write / skip / orphan-delete)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn dir_target_writes_skips_unchanged_and_reconciles_orphans() {
    use cocoindex::resources::fs::DirTarget;
    use std::fs;
    use std::time::Duration;

    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("lmdb");
    let out = dir.path().join("out");

    // Run 1: declare a.txt and a nested sub/b.txt.
    let app = App::builder("dir_target_test")
        .db_path(&db)
        .build()
        .await
        .unwrap();
    let out1 = out.clone();
    app.update(move |ctx| async move {
        let t = DirTarget::mount(&ctx, &out1)?;
        t.declare_file(&ctx, "a.txt", b"AAA")?;
        t.declare_file_with_options(
            &ctx,
            "sub/b.txt",
            b"BBB",
            cocoindex::resources::fs::FileOptions {
                create_parent_dirs: true,
            },
        )?;
        Ok(())
    })
    .await
    .unwrap();
    assert_eq!(fs::read(out.join("a.txt")).unwrap(), b"AAA");
    assert_eq!(fs::read(out.join("sub/b.txt")).unwrap(), b"BBB");
    let a_mtime = fs::metadata(out.join("a.txt")).unwrap().modified().unwrap();
    drop(app);

    // Run 2: declare only a.txt (unchanged). b.txt is now orphaned → deleted;
    // a.txt is unchanged → must NOT be rewritten (mtime preserved).
    tokio::time::sleep(Duration::from_millis(40)).await;
    let app = App::builder("dir_target_test")
        .db_path(&db)
        .build()
        .await
        .unwrap();
    let out2 = out.clone();
    app.update(move |ctx| async move {
        let t = DirTarget::mount(&ctx, &out2)?;
        t.declare_file(&ctx, "a.txt", b"AAA")?;
        Ok(())
    })
    .await
    .unwrap();
    assert!(out.join("a.txt").exists(), "kept file should remain");
    assert!(
        !out.join("sub/b.txt").exists(),
        "orphaned file (no longer declared) must be deleted"
    );
    let a_mtime2 = fs::metadata(out.join("a.txt")).unwrap().modified().unwrap();
    assert_eq!(
        a_mtime, a_mtime2,
        "unchanged file must be skipped (not rewritten)"
    );
    drop(app);

    // Run 3: change a.txt content → rewritten.
    let app = App::builder("dir_target_test")
        .db_path(&db)
        .build()
        .await
        .unwrap();
    let out3 = out.clone();
    app.update(move |ctx| async move {
        let t = DirTarget::mount(&ctx, &out3)?;
        t.declare_file(&ctx, "a.txt", b"ZZZ")?;
        Ok(())
    })
    .await
    .unwrap();
    assert_eq!(fs::read(out.join("a.txt")).unwrap(), b"ZZZ");
}

#[tokio::test]
async fn dir_target_deletes_file_when_source_disappears_via_mount_each() {
    use cocoindex::resources::fs::DirTarget;

    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("lmdb");
    let out = dir.path().join("out");

    // Helper run: mount the target at the root and declare one output file per
    // input from child components.
    async fn run(db: &std::path::Path, out: &std::path::Path, names: Vec<&'static str>) {
        let app = App::builder("dir_target_mount_each")
            .db_path(db)
            .build()
            .await
            .unwrap();
        let out = out.to_path_buf();
        app.update(move |ctx| async move {
            let t = DirTarget::mount(&ctx, &out)?;
            ctx.mount_each(
                names,
                |n| n.to_string(),
                move |child, n| {
                    let t = t.clone();
                    async move {
                        t.declare_file(&child, &format!("{n}.out"), n.as_bytes())?;
                        Ok(())
                    }
                },
            )
            .await?;
            Ok(())
        })
        .await
        .unwrap();
    }

    run(&db, &out, vec!["alpha", "beta"]).await;
    assert!(out.join("alpha.out").exists());
    assert!(out.join("beta.out").exists());

    // Drop "beta" from the input set → beta.out must be reconciled away.
    run(&db, &out, vec!["alpha"]).await;
    assert!(out.join("alpha.out").exists());
    assert!(
        !out.join("beta.out").exists(),
        "output for a removed source must be deleted"
    );
}

// ---------------------------------------------------------------------------
// Grouped-call mount macros: `mount_each!` / `use_mount!` component-memo
// fast-path (design.md §7.2). Each test uses its own entry fn + static counter
// so concurrently-running tests don't share state.
// ---------------------------------------------------------------------------

mod mount_macros {
    use super::temp_app;
    use cocoindex::prelude::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    static EACH_CALLS: AtomicUsize = AtomicUsize::new(0);

    #[cocoindex::function]
    async fn each_double(_ctx: &Ctx, n: u32) -> Result<u32> {
        EACH_CALLS.fetch_add(1, Ordering::SeqCst);
        Ok(n * 2)
    }

    async fn run_each(app: &cocoindex::App, items: Vec<(String, u32)>) -> Vec<u32> {
        app.update(move |ctx| async move {
            let out = cocoindex::use_mount_each!(items, |n| each_double(ctx, n)).await?;
            Ok(out)
        })
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn mount_each_skips_unchanged_components_across_runs() {
        let (app, _dir) = temp_app("mount_each_skip").await;
        let items = vec![("a".to_string(), 1u32), ("b".to_string(), 2u32)];

        let first = run_each(&app, items.clone()).await;
        assert_eq!(first, vec![2, 4]);
        assert_eq!(EACH_CALLS.load(Ordering::SeqCst), 2);

        // Same items: both components hit the component-memo fast-path and are
        // skipped — the cached values are replayed and the fn is not re-run.
        let second = run_each(&app, items).await;
        assert_eq!(second, vec![2, 4]);
        assert_eq!(EACH_CALLS.load(Ordering::SeqCst), 2);
    }

    static SEL_CALLS: AtomicUsize = AtomicUsize::new(0);

    #[cocoindex::function]
    async fn sel_double(_ctx: &Ctx, n: u32) -> Result<u32> {
        SEL_CALLS.fetch_add(1, Ordering::SeqCst);
        Ok(n * 2)
    }

    #[tokio::test]
    async fn mount_each_reprocesses_only_changed_item() {
        let (app, _dir) = temp_app("mount_each_changed").await;

        async fn run(app: &cocoindex::App, items: Vec<(String, u32)>) {
            app.update(move |ctx| async move {
                cocoindex::use_mount_each!(items, |n| sel_double(ctx, n)).await?;
                Ok(())
            })
            .await
            .unwrap();
        }

        run(&app, vec![("a".to_string(), 1), ("b".to_string(), 2)]).await;
        assert_eq!(SEL_CALLS.load(Ordering::SeqCst), 2);

        // `b`'s value changes (1→3 for key b), `a` is identical: only `b` re-runs.
        run(&app, vec![("a".to_string(), 1), ("b".to_string(), 3)]).await;
        assert_eq!(SEL_CALLS.load(Ordering::SeqCst), 3);
    }

    static ONCE_CALLS: AtomicUsize = AtomicUsize::new(0);

    #[cocoindex::function]
    async fn once_triple(_ctx: &Ctx, n: u32) -> Result<u32> {
        ONCE_CALLS.fetch_add(1, Ordering::SeqCst);
        Ok(n * 3)
    }

    #[tokio::test]
    async fn use_mount_skips_unchanged_component_across_runs() {
        let (app, _dir) = temp_app("use_mount_skip").await;

        async fn run(app: &cocoindex::App) -> u32 {
            app.update(|ctx| async move {
                let out = cocoindex::use_mount!(once_triple(ctx, 7u32)).await?;
                Ok(out)
            })
            .await
            .unwrap()
        }

        assert_eq!(run(&app).await, 21);
        assert_eq!(ONCE_CALLS.load(Ordering::SeqCst), 1);

        // Same argument: component-memo hit, fn not re-run, cached value replayed.
        assert_eq!(run(&app).await, 21);
        assert_eq!(ONCE_CALLS.load(Ordering::SeqCst), 1);
    }

    #[cocoindex::function]
    async fn block_id(_ctx: &Ctx, n: u32) -> Result<u32> {
        Ok(n)
    }

    #[tokio::test]
    async fn mount_each_accepts_block_form_closure() {
        // rustfmt may rewrite `|n| block_id(ctx, n)` into block form
        // `|n| { block_id(ctx, n) }`; the macro must parse both identically.
        let (app, _dir) = temp_app("mount_each_block").await;
        let items = vec![("a".to_string(), 5u32), ("b".to_string(), 6u32)];
        let out: Vec<u32> = app
            .update(move |ctx| async move {
                // `#[rustfmt::skip]` keeps the block braces so this test keeps
                // exercising the block-form closure body the macro must accept.
                #[rustfmt::skip]
                let out = cocoindex::use_mount_each!(items, |n| { block_id(ctx, n) }).await?;
                Ok(out)
            })
            .await
            .unwrap();
        assert_eq!(out, vec![5, 6]);
    }
}

// ---------------------------------------------------------------------------
// Nested memoized calls: a memoized callee's frame joins its memoized caller,
// so the caller inherits the callee's context deps, target states and memo
// entry, whether the callee hit or ran (Python's `parent.join_child`).
// ---------------------------------------------------------------------------

mod memo_test_nested_calls {
    use std::path::PathBuf;
    use std::sync::OnceLock;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use cocoindex::{ContextKey, Ctx, DirTarget, Environment, Result};

    fn version_key() -> &'static ContextKey<String> {
        static KEY: OnceLock<ContextKey<String>> = OnceLock::new();
        KEY.get_or_init(|| ContextKey::new_detect_change("pipeline/nested_memo_calls_version"))
    }

    async fn app_with_version(db_path: PathBuf, name: &str, version: &str) -> cocoindex::App {
        Environment::builder()
            .db_path(db_path)
            .provide_key(version_key(), version.to_string())
            .build()
            .await
            .unwrap()
            .app(name)
            .await
            .unwrap()
    }

    static OUTER_CALLS: AtomicUsize = AtomicUsize::new(0);
    static INNER_CALLS: AtomicUsize = AtomicUsize::new(0);

    #[cocoindex::function(memo)]
    async fn read_version(ctx: &Ctx) -> Result<String> {
        INNER_CALLS.fetch_add(1, Ordering::SeqCst);
        Ok(ctx.get_key(version_key())?.clone())
    }

    #[cocoindex::function(memo)]
    async fn outer_read_version(ctx: &Ctx) -> Result<String> {
        OUTER_CALLS.fetch_add(1, Ordering::SeqCst);
        read_version(ctx).await
    }

    #[tokio::test]
    async fn outer_memo_is_invalidated_by_inner_memo_context_dependency() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("lmdb");
        let run = |version: &'static str| {
            let db = db.clone();
            async move {
                app_with_version(db, "nested_memo_context_dep", version)
                    .await
                    .update(|ctx| async move { outer_read_version(&ctx).await })
                    .await
                    .unwrap()
            }
        };

        assert_eq!(run("v1").await, "v1");
        assert_eq!(run("v1").await, "v1");
        assert_eq!(
            OUTER_CALLS.load(Ordering::SeqCst),
            1,
            "unchanged rerun hits"
        );
        assert_eq!(run("v2").await, "v2", "outer memo must not return stale v1");
        assert_eq!(OUTER_CALLS.load(Ordering::SeqCst), 2);
        assert_eq!(INNER_CALLS.load(Ordering::SeqCst), 2);
    }

    static BATCH_OUTER_CALLS: AtomicUsize = AtomicUsize::new(0);

    #[cocoindex::function(memo, batching)]
    async fn tag_with_version(ctx: &Ctx, items: Vec<String>) -> Result<Vec<String>> {
        let version = ctx.get_key(version_key())?.clone();
        Ok(items
            .into_iter()
            .map(|item| format!("{item}@{version}"))
            .collect())
    }

    #[cocoindex::function(memo)]
    async fn outer_tag(ctx: &Ctx, item: String) -> Result<String> {
        BATCH_OUTER_CALLS.fetch_add(1, Ordering::SeqCst);
        tag_with_version(ctx, item).await
    }

    #[tokio::test]
    async fn outer_memo_is_invalidated_by_inner_batched_memo_context_dependency() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("lmdb");
        let run = |version: &'static str| {
            let db = db.clone();
            async move {
                app_with_version(db, "nested_batched_memo_context_dep", version)
                    .await
                    .update(|ctx| async move { outer_tag(&ctx, "a".to_string()).await })
                    .await
                    .unwrap()
            }
        };

        assert_eq!(run("v1").await, "a@v1");
        assert_eq!(run("v1").await, "a@v1");
        assert_eq!(BATCH_OUTER_CALLS.load(Ordering::SeqCst), 1);
        assert_eq!(run("v2").await, "a@v2");
        assert_eq!(BATCH_OUTER_CALLS.load(Ordering::SeqCst), 2);
    }

    static DECLARE_OUTER_CALLS: AtomicUsize = AtomicUsize::new(0);

    #[cocoindex::function(memo, memo_key(target = skip))]
    async fn declare_nested(ctx: &Ctx, target: DirTarget, content: String) -> Result<()> {
        target.declare_file(ctx, "nested.txt", content.as_bytes())
    }

    #[cocoindex::function(memo, memo_key(target = skip))]
    async fn outer_declare(ctx: &Ctx, target: DirTarget, content: String) -> Result<()> {
        DECLARE_OUTER_CALLS.fetch_add(1, Ordering::SeqCst);
        declare_nested(ctx, target, content).await
    }

    #[tokio::test]
    async fn target_state_of_nested_memo_survives_outer_memo_hit() {
        let dir = tempfile::tempdir().unwrap();
        let out = dir.path().join("out");
        let app = cocoindex::App::open("nested_memo_target_state", dir.path().join("lmdb"))
            .await
            .unwrap();
        for _ in 0..2 {
            let out = out.clone();
            app.update(move |ctx| async move {
                let target = DirTarget::mount(&ctx, &out)?;
                outer_declare(&ctx, target, "hello".to_string()).await
            })
            .await
            .unwrap();
        }
        assert_eq!(
            DECLARE_OUTER_CALLS.load(Ordering::SeqCst),
            1,
            "second run hits"
        );
        assert_eq!(std::fs::read(out.join("nested.txt")).unwrap(), b"hello");
    }

    #[cocoindex::function(memo, memo_key(target = skip))]
    async fn memo_that_mounts(ctx: &Ctx, target: DirTarget) -> Result<()> {
        ctx.scope(&"child", move |child| async move {
            target.declare_file(&child, "child.txt", b"hello")
        })
        .await
    }

    #[tokio::test]
    async fn memoized_function_mounting_a_child_component_is_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let out = dir.path().join("out");
        let app = cocoindex::App::open("memo_mounting_child", dir.path().join("lmdb"))
            .await
            .unwrap();
        let err = app
            .update(move |ctx| async move {
                let target = DirTarget::mount(&ctx, &out)?;
                memo_that_mounts(&ctx, target).await
            })
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("mounted child components"),
            "unexpected error: {err}"
        );
    }
}

// ---------------------------------------------------------------------------
// Mount macros key file arguments by their memo identity and revalidate them
// by state (mtime, then content), like `#[function(memo)]` arguments and the
// Python SDK's `mount`/`mount_each`.
// ---------------------------------------------------------------------------

mod mount_macros_file_state {
    use std::path::Path;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::{Duration, SystemTime};

    use cocoindex::resources::fs::{FilePath, walk_dir};
    use cocoindex::{Ctx, DirTarget, FileEntry, Result, mount_each};

    static CALLS: AtomicUsize = AtomicUsize::new(0);

    #[cocoindex::function]
    async fn copy_file(ctx: &Ctx, file: FileEntry, target: DirTarget) -> Result<()> {
        CALLS.fetch_add(1, Ordering::SeqCst);
        target.declare_file(ctx, &file.key(), &file.content()?)
    }

    async fn run(app: &cocoindex::App, src: &Path, out: &Path) {
        let src = src.to_path_buf();
        let out = out.to_path_buf();
        app.update(move |ctx| async move {
            let target = DirTarget::mount(&ctx, &out)?;
            // A stable base key keeps file identities independent of where
            // the source directory lives.
            let files = walk_dir(FilePath::with_base_dir("src", &src, ""))
                .recursive(true)
                .items()?;
            mount_each!(files, |file| copy_file(ctx, file, target)).await?;
            Ok(())
        })
        .await
        .unwrap();
    }

    fn touch(path: &Path, offset: Duration) {
        let file = std::fs::OpenOptions::new().write(true).open(path).unwrap();
        file.set_modified(SystemTime::now() + offset).unwrap();
    }

    #[tokio::test]
    async fn mount_each_revalidates_file_arguments_by_state() {
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("src");
        let out = dir.path().join("out");
        std::fs::create_dir_all(&src).unwrap();
        std::fs::write(src.join("a.txt"), b"one").unwrap();
        let app = cocoindex::App::open("mount_each_file_state", dir.path().join("lmdb"))
            .await
            .unwrap();

        run(&app, &src, &out).await;
        assert_eq!(CALLS.load(Ordering::SeqCst), 1);

        // New mtime, same content: the component is reused.
        touch(&src.join("a.txt"), Duration::from_secs(10));
        run(&app, &src, &out).await;
        assert_eq!(CALLS.load(Ordering::SeqCst), 1, "touched file re-ran");

        // Same base key, new location, same content: the component is reused.
        let moved = dir.path().join("moved");
        std::fs::rename(&src, &moved).unwrap();
        run(&app, &moved, &out).await;
        assert_eq!(CALLS.load(Ordering::SeqCst), 1, "moved source re-ran");

        // Changed content: the component runs again.
        std::fs::write(moved.join("a.txt"), b"two").unwrap();
        touch(&moved.join("a.txt"), Duration::from_secs(20));
        run(&app, &moved, &out).await;
        assert_eq!(CALLS.load(Ordering::SeqCst), 2);
        assert_eq!(std::fs::read(out.join("a.txt")).unwrap(), b"two");
    }
}

/// Ids from `generate_id` and a shared `IdGenerator` stay unique when many
/// components allocate them concurrently, and each `(component, dep)` keeps
/// its id on the next run.
#[tokio::test]
async fn ids_are_unique_under_concurrency_and_stable_across_runs() {
    let (app, _dir) = temp_app("ids_concurrent").await;

    async fn allocate(app: &App) -> Vec<(u32, u32, u64, u64, uuid::Uuid)> {
        app.update(|ctx| async move {
            let per_component = (0..40u32).map(|component| {
                let ctx = ctx.clone();
                async move {
                    ctx.scope(&format!("c{component}"), move |ctx| async move {
                        let id_gen = IdGenerator::new();
                        let id_gen = &id_gen;
                        ctx.map(0..25u32, |dep| {
                            let ctx = &ctx;
                            async move {
                                let id = generate_id(ctx, &dep).await?;
                                // A per-dep dependency keeps the ordinal of
                                // each call independent of arrival order.
                                let from_gen = id_gen.next_id(ctx, &dep).await?;
                                let uuid = generate_uuid(ctx, &dep).await?;
                                Ok((component, dep, id, from_gen, uuid))
                            }
                        })
                        .await
                    })
                    .await
                }
            });
            let nested = futures::future::try_join_all(per_component).await?;
            Ok(nested.into_iter().flatten().collect::<Vec<_>>())
        })
        .await
        .unwrap()
    }

    let first = allocate(&app).await;
    assert_eq!(first.len(), 40 * 25);
    let ids: std::collections::HashSet<u64> = first
        .iter()
        .flat_map(|(_, _, id, from_gen, _)| [*id, *from_gen])
        .collect();
    assert_eq!(ids.len(), 2 * 40 * 25, "every id is distinct");
    let uuids: std::collections::HashSet<uuid::Uuid> =
        first.iter().map(|(_, _, _, _, uuid)| *uuid).collect();
    assert_eq!(uuids.len(), 40 * 25, "every uuid is distinct");

    let mut second = allocate(&app).await;
    let mut first = first;
    first.sort();
    second.sort();
    assert_eq!(first, second, "ids are stable across runs");
}
