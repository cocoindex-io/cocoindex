mod app;
mod batching;
mod code;
mod component;
mod context;
mod deadline;
mod environment;
mod fingerprint;
mod function;
mod gpu_pool;
mod inspect;
pub mod live_component;
mod logic_registry;
mod memo_fingerprint;
mod ops;
mod prelude;
mod profile;
mod ratelimit;
mod runtime;
mod rwlock;
mod stable_path;
mod target_state;
mod target_state_codec;
mod turboquant;
mod value;

#[pyo3::pymodule]
#[pyo3(name = "core", gil_used = false)]
fn core_module(m: &pyo3::Bound<'_, pyo3::types::PyModule>) -> pyo3::PyResult<()> {
    use pyo3::prelude::*;

    m.add("__version__", env!("CARGO_PKG_VERSION"))?;
    cocoindex_py_utils::add_error_classes(m)?;

    m.add_function(wrap_pyfunction!(runtime::init_runtime, m)?)?;
    m.add_function(wrap_pyfunction!(runtime::shutdown_tokio_runtime, m)?)?;
    m.add_function(wrap_pyfunction!(runtime::py_cancel_all, m)?)?;
    m.add_function(wrap_pyfunction!(runtime::py_reset_global_cancellation, m)?)?;

    m.add_class::<app::PyApp>()?;
    m.add_class::<app::PyUpdateHandle>()?;
    m.add_class::<app::PyDropHandle>()?;
    m.add_class::<app::PyStatsGroupHandle>()?;
    m.add_function(wrap_pyfunction!(app::show_progress, m)?)?;

    m.add_class::<component::PyComponentProcessorInfo>()?;
    m.add_class::<component::PyComponentProcessor>()?;
    m.add_class::<component::PyComponentMountHandle>()?;
    m.add_class::<component::PyComponentMountRunHandle>()?;
    m.add_function(wrap_pyfunction!(component::mount_async, m)?)?;
    m.add_function(wrap_pyfunction!(component::skips_mount, m)?)?;
    m.add_function(wrap_pyfunction!(component::mount_each_keys, m)?)?;
    m.add_function(wrap_pyfunction!(component::use_mount_async, m)?)?;

    m.add_class::<context::PyComponentProcessorContext>()?;
    m.add_class::<context::PyFnCallContext>()?;
    m.add_class::<function::PyDataDepVerdict>()?;
    m.add_class::<function::PyDataDepVerdicts>()?;

    m.add_class::<deadline::PyDeadlineContext>()?;
    m.add_function(wrap_pyfunction!(deadline::deadline_none, m)?)?;
    m.add_function(wrap_pyfunction!(deadline::testing_reset_deadline_clock, m)?)?;
    m.add_function(wrap_pyfunction!(
        deadline::testing_disable_deadline_clock,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        deadline::testing_advance_deadline_clock,
        m
    )?)?;

    m.add_class::<live_component::PyLiveComponentController>()?;
    m.add_function(wrap_pyfunction!(live_component::mount_live_async, m)?)?;

    m.add_class::<target_state::PyTargetActionSink>()?;
    m.add_class::<target_state::PyChildTargetSlot>()?;
    m.add_class::<target_state::PyTargetHandler>()?;
    m.add_class::<target_state::PyTargetStateProvider>()?;
    m.add_function(wrap_pyfunction!(target_state::declare_target_state, m)?)?;
    m.add_function(wrap_pyfunction!(
        target_state::declare_target_state_with_child,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        target_state::register_root_target_states_provider,
        m
    )?)?;

    m.add_class::<environment::PyEnvironment>()?;

    m.add_function(wrap_pyfunction!(inspect::iter_stable_paths, m)?)?;
    m.add_function(wrap_pyfunction!(inspect::iter_stable_paths_by_name, m)?)?;
    m.add_function(wrap_pyfunction!(inspect::iter_stable_path_details, m)?)?;
    m.add_function(wrap_pyfunction!(
        inspect::iter_stable_path_details_by_name,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(inspect::list_app_names, m)?)?;
    m.add_function(wrap_pyfunction!(inspect::get_stable_path_detail, m)?)?;
    m.add_function(wrap_pyfunction!(
        inspect::get_stable_path_detail_by_name,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(inspect::query_stable_path_details, m)?)?;
    m.add_function(wrap_pyfunction!(
        inspect::query_stable_path_details_by_name,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(inspect::iter_target_states, m)?)?;
    m.add_function(wrap_pyfunction!(inspect::iter_target_states_by_name, m)?)?;

    m.add_class::<inspect::PyStablePathNodeType>()?;
    m.add_class::<inspect::PyStablePathInfo>()?;
    m.add_class::<inspect::PyStablePathInfoAsyncIterator>()?;
    m.add_class::<inspect::PyTargetStateEntryAsyncIterator>()?;
    m.add_class::<inspect::PyTargetStateVersion>()?;
    m.add_class::<inspect::PyProviderGeneration>()?;
    m.add_class::<inspect::PyTargetStateInfoItemSummary>()?;
    m.add_class::<inspect::PyStablePathDetail>()?;
    m.add_class::<inspect::PyTargetStateEntry>()?;

    m.add_class::<runtime::PyAsyncContext>()?;

    m.add_class::<stable_path::PyStablePath>()?;
    m.add_class::<stable_path::PySymbol>()?;

    // Fingerprints (stable 16-byte digest wrapper)
    m.add_class::<fingerprint::PyFingerprint>()?;

    // Function memoization
    m.add_class::<function::PyFnCallMemoGuard>()?;
    m.add_function(wrap_pyfunction!(function::reserve_memoization, m)?)?;
    m.add_function(wrap_pyfunction!(function::reserve_memoization_async, m)?)?;

    // Memoization fingerprinting (deterministic)
    m.add_function(wrap_pyfunction!(
        memo_fingerprint::fingerprint_simple_object,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        memo_fingerprint::fingerprint_plain_object,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        memo_fingerprint::set_plain_canonical_form_overridden,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(memo_fingerprint::fingerprint_bytes, m)?)?;
    m.add_function(wrap_pyfunction!(memo_fingerprint::fingerprint_str, m)?)?;

    // Logic change detection
    m.add_function(wrap_pyfunction!(
        logic_registry::register_logic_fingerprint,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        logic_registry::unregister_logic_fingerprint,
        m
    )?)?;

    // Text processing operations
    m.add_class::<ops::PyChunk>()?;
    m.add_class::<ops::PySeparatorSplitter>()?;
    m.add_class::<ops::PyCustomLanguageConfig>()?;
    m.add_class::<ops::PyRecursiveSplitter>()?;
    m.add_class::<ops::PyViewSegment>()?;
    m.add_class::<ops::PySourceView>()?;
    m.add_function(wrap_pyfunction!(ops::render_ranges, m)?)?;
    m.add_function(wrap_pyfunction!(ops::detect_code_language, m)?)?;
    m.add_class::<ops::PyPatternMatcher>()?;

    // Code parsing + structural matching over a reusable parsed AST
    m.add_class::<code::PyCodeSource>()?;
    m.add_class::<code::PyCodeMatch>()?;
    m.add_class::<code::PyCodePattern>()?;
    m.add_class::<code::PyFileMatch>()?;
    m.add_function(wrap_pyfunction!(code::match_code, m)?)?;
    m.add_function(wrap_pyfunction!(code::index_terms, m)?)?;

    // Synchronization primitives
    m.add_class::<rwlock::RWLock>()?;
    m.add_class::<rwlock::RWLockReadGuard>()?;
    m.add_class::<rwlock::RWLockWriteGuard>()?;

    // PyStoredValue (self-caching deserialization wrapper)
    m.add_class::<value::PyStoredValue>()?;

    m.add_class::<turboquant::PyTurboQuantIdMapIndex>()?;

    // Batching infrastructure
    m.add_class::<batching::PyBatchingOptions>()?;
    m.add_class::<batching::PyBatchQueue>()?;
    m.add_class::<batching::PyBatcher>()?;

    // Rate limiting
    m.add_class::<ratelimit::PyRateLimiter>()?;

    // GPU Pool
    m.add_class::<gpu_pool::PyGPUPool>()?;

    Ok(())
}
