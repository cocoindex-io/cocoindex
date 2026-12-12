use crate::engine::component::ComponentProcessor;
use crate::engine::context::UpdateRefusal;
use crate::prelude::*;
use crate::state::component_selector::ComponentSelector;

use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque, btree_map};

use crate::engine::context::{
    ComponentProcessingAction, ComponentProcessingMode, ComponentProcessorContext, DataDepRecord,
    DeclaredTargetState, MemoStatesPayload, TARGET_ID_KEY, decode_data_deps, encode_data_deps,
};
use crate::engine::context::{
    FnCallContext, FnCallMemoEntry, FnMemoCache, UserStateCache, decode_stored_entry,
};
use crate::engine::live_component::stop_deleted_live_component;
use crate::engine::logic_registry;
use crate::engine::profile::{EngineProfile, Persist};
use crate::engine::target_state::{
    ChildHandling, ChildInvalidation, ChildTargetSlot, TargetActionSinkKeeper,
    TargetActionWithChildSlot, TargetHandler, TargetStateProvider, TargetStateProviderRegistry,
};
use crate::state::stable_path::{StableKey, StablePath};
use crate::state::stable_path_set::ChildStablePathSet;
use crate::state::target_state_path::{
    TargetProviderDeps, TargetStatePath, TargetStatePathWithProviderId,
    TargetStateProviderGeneration,
};
use crate::state_store::{
    AppStore, CommitPlan, ExistenceReconciler, OwnerStateForPreempt, PrecommitClaimTargetsPlan,
    PrecommitReadPlan, PrecommitWritePlan, TrackingInfoWrite, WriteScope, WriteTxn,
    reconcile_child_existence,
};
use cocoindex_utils::deser::from_msgpack_slice;
use cocoindex_utils::fingerprint::Fingerprint;

/// Deserialize a `Vec<MemoizedValue>` into a `Vec<Prof::FunctionData>`.
pub(crate) fn deserialize_memo_values<Prof: EngineProfile>(
    values: &[db_schema::MemoizedValue<'_>],
) -> Result<Vec<Prof::FunctionData>> {
    values
        .iter()
        .map(|s| {
            let db_schema::MemoizedValue::Inlined(bytes) = s;
            Prof::FunctionData::from_bytes(bytes.as_ref())
        })
        .collect()
}

/// Serialize a `&[Prof::FunctionData]` into a `Vec<MemoizedValue<'static>>`.
/// The returned values own their bytes (`Cow::Owned`), so they're independent of
/// the input lifetime.
pub(crate) fn serialize_memo_values<Prof: EngineProfile>(
    values: &[Prof::FunctionData],
) -> Result<Vec<db_schema::MemoizedValue<'static>>> {
    values
        .iter()
        .map(|s| {
            let bytes = s.to_bytes()?;
            Ok(db_schema::MemoizedValue::Inlined(Cow::Owned(bytes.into())))
        })
        .collect()
}

/// Deserialize the context-borne memo states (fp-tagged list of value blobs).
pub(crate) fn deserialize_context_memo_states<Prof: EngineProfile>(
    entries: &[(Fingerprint, Vec<db_schema::MemoizedValue<'_>>)],
) -> Result<Vec<(Fingerprint, Vec<Prof::FunctionData>)>> {
    entries
        .iter()
        .map(|(fp, values)| Ok((*fp, deserialize_memo_values::<Prof>(values)?)))
        .collect()
}

/// Serialize the context-borne memo states into the on-disk representation.
pub(crate) fn serialize_context_memo_states<Prof: EngineProfile>(
    entries: &[(Fingerprint, Vec<Prof::FunctionData>)],
) -> Result<Vec<(Fingerprint, Vec<db_schema::MemoizedValue<'static>>)>> {
    entries
        .iter()
        .map(|(fp, values)| Ok((*fp, serialize_memo_values::<Prof>(values)?)))
        .collect()
}

/// Read the component's stored memo and return it when it was stored under
/// `processor_fp` and its logic and target-provider dependencies still hold;
/// otherwise delete it. In a preview the delete stays in the run's handle (a
/// preview of a lossy schema change would otherwise invalidate memos the next
/// real run still needs). Whether a stored memo may be consulted at all under
/// `full_reprocess` is the caller's decision (see `Component::execute_once`).
/// A stored component memo that passed key, logic-dep and provider validation.
pub(crate) struct RestoredComponentMemo<Prof: EngineProfile> {
    pub ret: Prof::FunctionData,
    pub memo_states: MemoStatesPayload<Prof>,
    pub logic_deps: Vec<Fingerprint>,
    pub target_provider_deps: TargetProviderDeps,
    /// Fingerprint of the row bytes this memo was decoded from. A later
    /// refresh of its memo states applies only while the row still has it
    /// (see `update_component_memo_states`). `None` when the memo stores no
    /// states, so there is nothing to refresh: the row is then not hashed.
    pub row_fp: Option<Fingerprint>,
    /// See `db_schema::ComponentMemoizationInfo::has_open_descendants`.
    pub has_open_descendants: bool,
    /// See `db_schema::ComponentMemoizationInfo::open_children`.
    pub open_children: Vec<StablePath>,
}

pub(crate) async fn use_or_invalidate_component_memoization<Prof: EngineProfile>(
    comp_ctx: &ComponentProcessorContext<Prof>,
    processor_fp: Option<Fingerprint>,
) -> Result<Option<RestoredComponentMemo<Prof>>> {
    let app_store = comp_ctx.app_store();
    let path = comp_ctx.stable_path();
    {
        let Some(memo_bytes) = app_store.read_component_memo(path).await? else {
            return Ok(None);
        };
        let memo_info: db_schema::ComponentMemoizationInfo<'_> = from_msgpack_slice(&memo_bytes)?;
        if let Some(processor_fp) = processor_fp
            && memo_info.processor_fp == processor_fp
            && logic_registry::all_contained_with_env(
                &memo_info.logic_deps,
                comp_ctx.app_ctx().env(),
            )
            && target_provider_deps_still_valid(
                memo_info.target_provider_deps.iter().map(|(p, g)| (p, g)),
                &comp_ctx.target_states_providers()?,
            )
        {
            let db_schema::MemoizedValue::Inlined(bytes) = memo_info.return_value;
            let ret = Prof::FunctionData::from_bytes(bytes.as_ref());
            match ret {
                Ok(ret) => {
                    let has_states = !memo_info.memo_states.is_empty()
                        || !memo_info.context_memo_states.is_empty()
                        || !memo_info.data_deps.is_empty();
                    let row_fp = has_states.then(|| Fingerprint::from_bytes(&memo_bytes));
                    let memo_states = deserialize_memo_values::<Prof>(&memo_info.memo_states)?;
                    let context_memo_states =
                        deserialize_context_memo_states::<Prof>(&memo_info.context_memo_states)?;
                    // Carry the stored logic deps out so the cache-hit path
                    // can still report this subtree's dependency set to the
                    // parent — otherwise a parent that mounts this component
                    // would not depend on it (or its descendants) and would
                    // wrongly stay a memo hit when their code changes. The
                    // target-provider deps ride along for the same reason.
                    return Ok(Some(RestoredComponentMemo {
                        ret,
                        memo_states: MemoStatesPayload {
                            positional: memo_states,
                            by_context_fp: context_memo_states,
                            data_deps: decode_data_deps(memo_info.data_deps),
                        },
                        logic_deps: memo_info.logic_deps.to_vec(),
                        target_provider_deps: memo_info.target_provider_deps.into_iter().collect(),
                        row_fp,
                        has_open_descendants: memo_info.has_open_descendants,
                        open_children: memo_info.open_children,
                    }));
                }
                Err(e) => {
                    warn!(
                        "Skip memoized return value because it failed in deserialization: {:?}",
                        e
                    );
                }
            }
        }
    }

    // Invalidate the memoization.
    delete_component_memo(comp_ctx).await?;

    Ok(None)
}

/// Delete the component's stored memo, if any. Used when a stored memo failed
/// validation, and after a run that observed a data dependency in two states
/// (which stores no memo of its own, and must not leave an older one behind
/// now that submit has replaced the target states).
pub(crate) async fn delete_component_memo<Prof: EngineProfile>(
    comp_ctx: &ComponentProcessorContext<Prof>,
) -> Result<()> {
    let app_store = comp_ctx.app_store();
    let path = comp_ctx.stable_path().clone();
    let app_store_in_txn = app_store.clone();
    app_store
        .run_txn(move |wtxn| {
            let app_store = app_store_in_txn.clone();
            let path = path.clone();
            Box::pin(async move { app_store.delete_component_memo_in_txn(wtxn, &path).await })
        })
        .await
}

/// Update only the memo states of an existing component memoization entry.
///
/// Used when memo state validation indicates `can_reuse=true` but states have changed
/// (e.g. mtime changed but content fingerprint is unchanged). Reads the existing entry,
/// replaces the `memo_states` / `context_memo_states` / `data_deps` fields, and writes
/// it back — preserving `processor_fp`, `return_value`, `logic_deps`,
/// `target_provider_deps` and the open-descendant fields. In a preview the write
/// stays in the run's handle. `path` is the component the entry belongs to: its
/// own probe's, or an open descendant's reached through an ancestor's probe
/// (`validate_open_descendants`).
///
/// The states were validated against the row whose bytes fingerprint to
/// `validated_row_fp`. The probe runs before the build permit, so another run
/// of the same component can replace the row in the meantime (a different key,
/// or the same key re-executed); the new states describe the row that was
/// validated, not the replacement, so the refresh is dropped when the row has
/// changed. The replacing run stored a complete entry of its own.
pub(crate) async fn update_component_memo_states<Prof: EngineProfile>(
    app_store: &AppStore,
    path: &StablePath,
    new_states: &MemoStatesPayload<Prof>,
    validated_row_fp: Fingerprint,
) -> Result<()> {
    let app_store = app_store.clone();
    let path = path.clone();

    // Serialize new states once outside the (potentially retried) txn.
    // `MemoizedValue<'static>` holds `Cow::Owned(Vec<u8>)`, so deep-
    // cloning per attempt would copy every byte. `Arc`-wrap the
    // owned vectors; inside each attempt construct a borrowed view
    // (`Vec<MemoizedValue<'_>>` with `Cow::Borrowed` wrappers) that
    // shares the underlying bytes.
    let memo_states_serialized = Arc::new(serialize_memo_values::<Prof>(&new_states.positional)?);
    let context_memo_states_serialized = Arc::new(serialize_context_memo_states::<Prof>(
        &new_states.by_context_fp,
    )?);
    let data_deps = Arc::new(new_states.data_deps.clone());

    let app_store_in_txn = app_store.clone();
    app_store
        .run_txn(move |wtxn| {
            let app_store = app_store_in_txn.clone();
            let path = path.clone();
            let memo_states_serialized = Arc::clone(&memo_states_serialized);
            let context_memo_states_serialized = Arc::clone(&context_memo_states_serialized);
            let data_deps = Arc::clone(&data_deps);
            Box::pin(async move {
                let encoded = {
                    let Some(existing_bytes) =
                        app_store.read_component_memo_in_txn(wtxn, &path).await?
                    else {
                        return Ok(());
                    };
                    if Fingerprint::from_bytes(&existing_bytes) != validated_row_fp {
                        debug!(
                            "skip memo state refresh for {path}: the memo was replaced after validation"
                        );
                        return Ok(());
                    }
                    let existing: db_schema::ComponentMemoizationInfo<'_> =
                        from_msgpack_slice(&existing_bytes)?;
                    let memo_states_borrowed = borrow_memo_values(&memo_states_serialized);
                    let context_memo_states_borrowed =
                        borrow_context_memo_states(&context_memo_states_serialized);
                    let new_info = db_schema::ComponentMemoizationInfo {
                        processor_fp: existing.processor_fp,
                        return_value: existing.return_value,
                        logic_deps: existing.logic_deps,
                        target_provider_deps: existing.target_provider_deps,
                        memo_states: memo_states_borrowed,
                        context_memo_states: context_memo_states_borrowed,
                        data_deps: encode_data_deps(&data_deps),
                        has_open_descendants: existing.has_open_descendants,
                        open_children: existing.open_children,
                    };
                    rmp_serde::to_vec_named(&new_info)?
                };
                app_store
                    .write_component_memo_raw(wtxn, &path, &encoded)
                    .await
            })
        })
        .await?;
    Ok(())
}

/// Validate the open descendants of a flagged component memo from their stored
/// rows, so the memo can be reused without mounting them.
///
/// `open_children` is the flagged memo's list (relative to `comp_ctx`'s
/// component). Each listed row is read through the run's store handle (a
/// preview reads its own overlay), its data-dependency records are validated
/// through the host with no processor (`EngineProfile::validate_data_deps`), a
/// changed-but-valid record set is refreshed in place against the row
/// fingerprint it was validated from, and the row's own list is followed in
/// turn. The walk visits open descendants only: closed children are carried
/// over by the reuse unvalidated, as they always were.
///
/// `Valid` when every record validates. `NotReusable` names why the memo must
/// not be reused; the body then re-runs and probes its children itself. That
/// is the verdict for a listed child with no row (a non-memoized open child,
/// whose records were dropped, or one whose last run observed a key in two
/// states and stored nothing), a row that fails to decode, a record the host
/// could not decode or whose kind is no longer registered, a validator
/// answering invalid, and a flagged row with no list (written before the list
/// existed). A validator's own error propagates, as it does from a probe.
pub(crate) async fn validate_open_descendants<Prof: EngineProfile>(
    comp_ctx: &ComponentProcessorContext<Prof>,
    open_children: &[StablePath],
) -> Result<OpenDescendantsVerdict> {
    let app_store = comp_ctx.app_store();
    let host_runtime_ctx = comp_ctx.app_ctx().env().host_runtime_ctx();
    let mut pending: Vec<StablePath> = Vec::new();
    if let Err(reason) = follow_open_children(comp_ctx.stable_path(), open_children, &mut pending) {
        return Ok(OpenDescendantsVerdict::NotReusable(reason));
    }
    while let Some(path) = pending.pop() {
        let Some(memo_bytes) = app_store.read_component_memo(&path).await? else {
            return Ok(OpenDescendantsVerdict::NotReusable(format!(
                "open descendant {path} has no memo (not memoized, or its last run observed a data dependency in two states)"
            )));
        };
        let row_fp = Fingerprint::from_bytes(&memo_bytes);
        let memo_info: db_schema::ComponentMemoizationInfo<'_> =
            match from_msgpack_slice(&memo_bytes) {
                Ok(info) => info,
                Err(err) => {
                    return Ok(OpenDescendantsVerdict::NotReusable(format!(
                        "memo of open descendant {path} failed to decode: {err:?}"
                    )));
                }
            };
        if !memo_info.data_deps.is_empty() {
            let records = decode_data_deps(memo_info.data_deps);
            let validation = Prof::validate_data_deps(
                host_runtime_ctx,
                comp_ctx.data_dep_verdicts().clone(),
                &path,
                records,
            )?
            .await?;
            if !validation.can_reuse {
                return Ok(OpenDescendantsVerdict::NotReusable(format!(
                    "a data dependency of open descendant {path} no longer validates"
                )));
            }
            if validation.states_changed {
                let refreshed = MemoStatesPayload::<Prof> {
                    positional: deserialize_memo_values::<Prof>(&memo_info.memo_states)?,
                    by_context_fp: deserialize_context_memo_states::<Prof>(
                        &memo_info.context_memo_states,
                    )?,
                    data_deps: validation.records,
                };
                update_component_memo_states(app_store, &path, &refreshed, row_fp).await?;
            }
        }
        if memo_info.has_open_descendants
            && let Err(reason) = follow_open_children(&path, &memo_info.open_children, &mut pending)
        {
            return Ok(OpenDescendantsVerdict::NotReusable(reason));
        }
    }
    Ok(OpenDescendantsVerdict::Valid)
}

/// What `validate_open_descendants` found.
pub(crate) enum OpenDescendantsVerdict {
    /// Every open descendant's records validate; the flagged memo is reusable.
    Valid,
    /// The memo must not be reused, and why (for the probe's debug log).
    NotReusable(String),
}

/// Queue a flagged row's open children for `validate_open_descendants`. A
/// flagged row that lists none was written before the list existed and
/// cannot be validated: the `Err` is the reason it is not reusable.
fn follow_open_children(
    parent: &StablePath,
    open_children: &[StablePath],
    pending: &mut Vec<StablePath>,
) -> std::result::Result<(), String> {
    if open_children.is_empty() {
        return Err(format!(
            "{parent} was flagged as having open descendants without listing them (a memo stored before the list existed)"
        ));
    }
    pending.extend(
        open_children
            .iter()
            .map(|relative| parent.concat(relative.as_ref())),
    );
    Ok(())
}

/// Create a borrowed view of `Vec<MemoizedValue<'static>>` — each element
/// re-wrapped as `MemoizedValue::Inlined(Cow::Borrowed(...))` referencing
/// the original's bytes. Cheap (no byte copying); used to feed retry-safe
/// txn closures whose `ComponentMemoizationInfo` lifetime is local to the
/// attempt.
fn borrow_memo_values<'a>(
    values: &'a [db_schema::MemoizedValue<'static>],
) -> Vec<db_schema::MemoizedValue<'a>> {
    values
        .iter()
        .map(|v| {
            let db_schema::MemoizedValue::Inlined(bytes) = v;
            db_schema::MemoizedValue::Inlined(Cow::Borrowed(bytes.as_ref()))
        })
        .collect()
}

/// Same as [`borrow_memo_values`] but for the context-borne nested shape
/// (`Vec<(Fingerprint, Vec<MemoizedValue>)>`).
fn borrow_context_memo_states<'a>(
    values: &'a [(Fingerprint, Vec<db_schema::MemoizedValue<'static>>)],
) -> Vec<(Fingerprint, Vec<db_schema::MemoizedValue<'a>>)> {
    values
        .iter()
        .map(|(fp, vals)| (*fp, borrow_memo_values(vals)))
        .collect()
}

pub fn declare_target_state<Prof: EngineProfile>(
    comp_ctx: &ComponentProcessorContext<Prof>,
    fn_ctx: &FnCallContext,
    provider: TargetStateProvider<Prof>,
    key: StableKey,
    value: Prof::TargetStateValue,
) -> Result<()> {
    let target_state_path = provider.target_state_path().concat(&key);
    let provider_dep = target_provider_dep(&provider);
    let declared_target_state = DeclaredTargetState {
        provider,
        item_key_bytes: encode_item_key(&key)?,
        value,
        child_provider: None,
    };
    comp_ctx.update_building_state(|building_state| {
        match building_state
            .target_states
            .declared_target_states
            .entry(target_state_path.clone())
        {
            btree_map::Entry::Occupied(_) => {
                already_declared_bail!("Target state already declared with key: {key:?}");
            }
            btree_map::Entry::Vacant(entry) => {
                entry.insert(declared_target_state);
            }
        }
        Ok(())
    })?;
    fn_ctx.update(|inner| {
        inner.target_state_paths.push(target_state_path);
        if let Some((path, generation)) = provider_dep {
            inner.target_provider_deps.insert(path, generation);
        }
    });
    Ok(())
}

fn encode_item_key(key: &StableKey) -> Result<Box<[u8]>> {
    Ok(storekey::encode_vec(key)
        .map_err(|e| internal_error!("Failed to encode StableKey: {e}"))?
        .into_boxed_slice())
}

/// Whether every recorded target-provider dependency still matches the live
/// provider generation, i.e. whether a memo entry carrying `deps` may be reused.
///
/// A provider missing from `providers` is deliberately *not* a mismatch. Either
/// it is built inside the memoized subtree itself — in which case reusing the
/// memo means nothing in there ran, so nothing bumped its generation — or the
/// target is gone entirely, and its leftover target states are the delete pass's
/// business, not a reason to re-run this code. Treating "absent" as a mismatch
/// would instead make every component that mounts its own target permanently
/// unmemoizable.
pub(crate) fn target_provider_deps_still_valid<'a, Prof: EngineProfile>(
    deps: impl IntoIterator<Item = (&'a TargetStatePath, &'a TargetStateProviderGeneration)>,
    providers: &rpds::HashTrieMapSync<TargetStatePath, TargetStateProvider<Prof>>,
) -> bool {
    deps.into_iter().all(|(path, recorded)| {
        match providers.get(path).and_then(|p| p.provider_generation()) {
            Some(current) => current == recorded,
            None => true,
        }
    })
}

/// The `(provider path, generation)` pair to record as a memo dependency for a
/// declaration made against `provider`, or `None` when the provider has no
/// generation yet (it only gets one once it has been through a pre-commit, and
/// a provider that never had one cannot have been invalidated).
fn target_provider_dep<Prof: EngineProfile>(
    provider: &TargetStateProvider<Prof>,
) -> Option<(TargetStatePath, TargetStateProviderGeneration)> {
    provider
        .provider_generation()
        .map(|generation| (provider.target_state_path().clone(), generation.clone()))
}

pub fn register_root_target_state_provider<Prof: EngineProfile>(
    comp_ctx: &ComponentProcessorContext<Prof>,
    name: String,
    handler: Prof::TargetHdl,
) -> Result<TargetStateProvider<Prof>> {
    let (provider, added) = comp_ctx.update_building_state(|building_state| {
        let registry = &mut building_state.target_states.provider_registry;
        let before = registry.providers.clone();
        let provider = registry.register_root(name, handler)?;
        // The root provider and the attachment providers it registered.
        let added: Vec<_> = registry
            .providers
            .iter()
            .filter(|(path, _)| !before.contains_key(*path))
            .map(|(path, provider)| (path.clone(), provider.clone()))
            .collect();
        Ok((provider, added))
    })?;
    // A provider registered by a run lives in that run's build state only;
    // the app remembers it so `App::drop_app` can revert its target states.
    comp_ctx.app_ctx().remember_run_root_providers(added);
    Ok(provider)
}

pub fn declare_target_state_with_child<Prof: EngineProfile>(
    comp_ctx: &ComponentProcessorContext<Prof>,
    fn_ctx: &FnCallContext,
    provider: TargetStateProvider<Prof>,
    key: StableKey,
    value: Prof::TargetStateValue,
) -> Result<TargetStateProvider<Prof>> {
    let provider_dep = target_provider_dep(&provider);
    let item_key_bytes = encode_item_key(&key)?;
    let child_provider = comp_ctx.update_building_state(|building_state| {
        let child_provider = building_state
            .target_states
            .provider_registry
            .register_lazy(&provider, key.clone())?;
        let declared_target_state = DeclaredTargetState {
            provider,
            item_key_bytes,
            value,
            child_provider: Some(child_provider.clone()),
        };
        match building_state
            .target_states
            .declared_target_states
            .entry(child_provider.target_state_path().clone())
        {
            btree_map::Entry::Occupied(_) => {
                already_declared_bail!("Target state already declared with key: {key:?}");
            }
            btree_map::Entry::Vacant(entry) => {
                entry.insert(declared_target_state);
            }
        }
        Ok(child_provider)
    })?;
    fn_ctx.update(|inner| {
        inner
            .target_state_paths
            .push(child_provider.target_state_path().clone());
        if let Some((path, generation)) = provider_dep {
            inner.target_provider_deps.insert(path, generation);
        }
    });
    Ok(child_provider)
}

/// What a commit does to the child-existence (`__cex`) subtree under the
/// component. Decided once in [`submit`], after the processing action and
/// the delete-mode preflight are both known.
enum ChildExistenceAction {
    /// Build: diff the children this build declared against the on-disk
    /// rows, tombstoning the Component leaves that disappeared.
    Reconcile(ChildStablePathSet),
    /// Whole-component delete: nothing is declared, so every on-disk child
    /// is removed and tombstoned — the cascade `launch_child_component_gc`
    /// relies on.
    RemoveAll,
    /// Demote-only delete: the path stays in the tree as a Directory node
    /// whose children were declared — and already reconciled — by the
    /// parent's current build. They are live, so the subtree is left as
    /// is: walking it against an empty set would tombstone them, and the
    /// GC sweep would then delete target states they wrote in this same
    /// update.
    Keep,
}

/// The commit-time form of a tracking record whose precommit, at
/// `curr_version`, succeeded: drop the states the lifecycle superseded (older
/// versions, and a current `Deleted`), prune the items left with none, clear
/// the pending token, take the providers' current schema versions, and, once
/// every state is at `curr_version`, converge the versions back to 1. Returns
/// the target-state paths no surviving item uses any more, whose `__target`
/// owner rows go too.
///
/// One function for [`Committer::build_commit_writes`] and for `pre_commit`,
/// which runs it to see whether a build changes the stored record at all.
fn finalize_tracking_info<Prof: EngineProfile>(
    tracking_info: &mut db_schema::StablePathEntryTrackingInfo<'_>,
    curr_version: u64,
    target_states_providers: &rpds::HashTrieMapSync<TargetStatePath, TargetStateProvider<Prof>>,
) -> HashSet<TargetStatePath> {
    for item in tracking_info.target_state_items.values_mut() {
        item.states.retain(|(version, state)| {
            *version > curr_version || *version == curr_version && !state.is_deleted()
        });
    }
    // Prune entries with empty states and collect their paths for
    // inverted-tracking cleanup. Component-level
    // `pending_process_token` is cleared here — pre_commit →
    // sink_apply → commit is succeeding, so any token written by
    // pre_commit is no longer "pending".
    let mut pruned_paths: HashSet<TargetStatePath> = HashSet::new();
    tracking_info
        .target_state_items
        .retain(|path_with_pid, item| {
            if item.states.is_empty() {
                pruned_paths.insert(path_with_pid.target_state_path.clone());
                false
            } else {
                true
            }
        });
    tracking_info.pending_process_token = None;
    // Don't delete inverted tracking if a surviving entry shares the
    // same target_state_path (provider_id change — old entry pruned,
    // new entry survives under different provider_id).
    if !pruned_paths.is_empty() {
        for path_with_pid in tracking_info.target_state_items.keys() {
            pruned_paths.remove(&path_with_pid.target_state_path);
        }
    }
    for (path_with_pid, item) in tracking_info.target_state_items.iter_mut() {
        if let Some(parent_provider) =
            target_states_providers.get(path_with_pid.target_state_path.provider_path())
            && let Some(pg) = parent_provider.provider_generation()
        {
            item.provider_schema_version = pg.provider_schema_version;
        }
    }

    let is_version_converged = tracking_info.target_state_items.iter().all(|(_, item)| {
        item.states
            .iter()
            .all(|(version, _)| *version == curr_version)
    });
    if is_version_converged {
        tracking_info.version = 1;
        for item in tracking_info.target_state_items.values_mut() {
            for (version, _) in item.states.iter_mut() {
                *version = 1;
            }
        }
    }
    pruned_paths
}

struct Committer<Prof: EngineProfile> {
    component_ctx: ComponentProcessorContext<Prof>,
    app_store: AppStore,
    target_states_providers: rpds::HashTrieMapSync<TargetStatePath, TargetStateProvider<Prof>>,

    component_path: StablePath,
}

impl<Prof: EngineProfile> Committer<Prof> {
    fn new(
        component_ctx: &ComponentProcessorContext<Prof>,
        target_states_providers: &rpds::HashTrieMapSync<TargetStatePath, TargetStateProvider<Prof>>,
    ) -> Result<Self> {
        let component_path = component_ctx.stable_path().clone();
        Ok(Self {
            component_ctx: component_ctx.clone(),
            app_store: component_ctx.app_store().clone(),
            target_states_providers: target_states_providers.clone(),
            component_path,
        })
    }

    /// Phase 4 commit ([`Self::commit_writes`]), then Phase 5 GC: the
    /// deletes of the child components this run no longer declares.
    async fn commit(
        self,
        child_existence: ChildExistenceAction,
        fn_memos: FnMemoCache<Prof>,
        user_states: UserStateCache<Prof::FunctionData>,
        tracking: PrecommittedTracking,
    ) -> Result<ChildDeletes> {
        self.commit_writes(child_existence, fn_memos, user_states, tracking)
            .await?;
        self.launch_child_component_gc().await
    }

    /// Build the engine-side decisions for Phase 4 commit and run
    /// them through [`AppStore::commit`](crate::state_store::AppStore::commit).
    /// The AppStore opens its own write txn, applies the plan's writes
    /// (tracking-info, fn-memo flush, user-state flush, target-owner cleanup),
    /// and — unless `child_existence` is [`ChildExistenceAction::Keep`] —
    /// invokes the `ExistenceReconciler` callback to walk the
    /// child-existence tree atomically inside the same txn.
    async fn commit_writes(
        &self,
        child_existence: ChildExistenceAction,
        fn_memos: FnMemoCache<Prof>,
        user_states: UserStateCache<Prof::FunctionData>,
        tracking: PrecommittedTracking,
    ) -> Result<()> {
        // Consume FnMemoCache once (drains each entry's RwLock to Pending).
        let fn_memo_plan = fn_memos.into_flush_plan()?;
        // Likewise consume UserStateCache by value, serializing each surviving
        // Declared value to bytes once for the commit (see into_flush_plan).
        let user_state_plan = user_states.into_flush_plan()?;

        // Engine-side decisions: read existing tracking_info, prune by
        // version retention, clear pending_process_token, version-
        // converge — produce final bytes the AppStore will write. Per-
        // component exclusivity means no concurrent writer can change
        // `__track` between this standalone read and `app_store.commit`.
        let (tracking_info, target_owners_to_delete) = self.build_commit_writes(tracking).await?;

        // On whole-component deletion, also clear the `Live` user-state
        // keyspace. The regular flush (clear_all_first / writes / deletes)
        // only touches `Regular`, so without this the live-machinery
        // committed state (read via `read_committed_state`) would leak when
        // its owning component disappears. For a Delete action `user_states`
        // is `UserStateCache::new()`, so `clear_all_first` is already true —
        // this flag is the parallel signal for the `Live` half.
        let user_state_clear_live = self.component_ctx.mode() == ComponentProcessingMode::Delete;

        let plan = CommitPlan {
            tracking_info,
            target_owners_to_upsert: Vec::new(),
            target_owners_to_delete,
            fn_memo_clear_all_first: fn_memo_plan.clear_all_first,
            fn_memo_writes: fn_memo_plan.writes,
            fn_memo_deletes: fn_memo_plan.deletes,
            user_state_clear_all_first: user_state_plan.clear_all_first,
            user_state_writes: user_state_plan.writes,
            user_state_deletes: user_state_plan.deletes,
            user_state_clear_live,
        };

        // The reconciler runs inside the AppStore's commit txn so the
        // `__cex` diff is atomic with the rest of the plan.
        let existence_reconciler = match child_existence {
            ChildExistenceAction::Reconcile(declared) => {
                Some(self.existence_reconciler(Some(Arc::new(declared))))
            }
            ChildExistenceAction::RemoveAll => Some(self.existence_reconciler(None)),
            ChildExistenceAction::Keep => None,
        };

        self.app_store
            .commit(&self.component_path, plan, existence_reconciler)
            .await
    }

    /// Closure that walks `declared_children` (`None`: nothing declared)
    /// against the on-disk `__cex` rows under this component — see
    /// [`reconcile_child_existence`]. `Fn` (not `FnOnce`) because LMDB's
    /// batcher re-invokes it when it re-runs the commit's body, after
    /// growing the map on `MDB_MAP_FULL` or after another body in its write
    /// batch fails: the cheap (`Arc`/owned) captures are cloned per call
    /// rather than moved into the future.
    fn existence_reconciler(
        &self,
        declared_children: Option<Arc<ChildStablePathSet>>,
    ) -> ExistenceReconciler {
        let app_store = self.app_store.clone();
        let component_path = self.component_path.clone();
        let selector = self.component_ctx.component_selector().cloned();
        let left_out_children = self.component_ctx.left_out_children_flag();
        Box::new(move |wtxn| {
            let app_store = app_store.clone();
            let component_path = component_path.clone();
            let declared_children = declared_children.clone();
            let selector = selector.clone();
            let left_out_children = left_out_children.clone();
            Box::pin(async move {
                let kept_unselected = reconcile_child_existence(
                    wtxn,
                    &app_store,
                    &component_path,
                    declared_children.as_deref(),
                    selector.as_ref(),
                )
                .await?;
                // Only ever set: a re-run of this body finds the same children.
                if kept_unselected {
                    left_out_children.store(true, std::sync::atomic::Ordering::SeqCst);
                }
                Ok(())
            })
        })
    }

    /// Engine-side reconcile that produces the `(tracking_info,
    /// target_owners_to_delete)` portion of [`CommitPlan`]. Delete
    /// mode short-circuits to `(Delete, owned_target_paths)`, signalling
    /// the session to delete the `__track` row and every `__target`
    /// owner row this component still holds. A build whose precommit found
    /// nothing to change ([`PrecommittedTracking::Unchanged`]) keeps the row
    /// as stored.
    async fn build_commit_writes(
        &self,
        tracking: PrecommittedTracking,
    ) -> Result<(TrackingInfoWrite, Vec<TargetStatePath>)> {
        if self.component_ctx.mode() == ComponentProcessingMode::Delete {
            // Whole-component deletion also drops the inverted `__target`
            // owner index for every path this component still owns. Without
            // this the `__track` row is removed but the owner rows leak,
            // growing LMDB unboundedly for permanently-abandoned paths.
            let owners_to_delete = match self
                .app_store
                .read_tracking_info(&self.component_path)
                .await?
            {
                Some(bytes) => {
                    let tracking_info: db_schema::StablePathEntryTrackingInfo<'_> =
                        from_msgpack_slice(&bytes)?;
                    tracking_info
                        .target_state_items
                        .keys()
                        .map(|path_with_pid| path_with_pid.target_state_path.clone())
                        .collect::<HashSet<_>>()
                        .into_iter()
                        .collect()
                }
                None => Vec::new(),
            };
            return Ok((TrackingInfoWrite::Delete, owners_to_delete));
        }
        let curr_version = match tracking {
            PrecommittedTracking::Written(version) => version,
            PrecommittedTracking::Final {
                bytes,
                owners_to_delete,
            } => return Ok((TrackingInfoWrite::Write(bytes), owners_to_delete)),
            PrecommittedTracking::Unchanged => return Ok((TrackingInfoWrite::Keep, Vec::new())),
            PrecommittedTracking::None => {
                internal_bail!("a build commit needs the tracking record its precommit wrote")
            }
        };
        let tracking_info_bytes = self
            .app_store
            .read_tracking_info(&self.component_path)
            .await?
            .ok_or_else(|| internal_error!("tracking info not found for commit"))?;
        let mut tracking_info: db_schema::StablePathEntryTrackingInfo<'_> =
            from_msgpack_slice(&tracking_info_bytes)?;
        let pruned_paths = finalize_tracking_info(
            &mut tracking_info,
            curr_version,
            &self.target_states_providers,
        );
        let data_bytes = rmp_serde::to_vec_named(&tracking_info)?;
        let owners_to_delete: Vec<TargetStatePath> = pruned_paths.into_iter().collect();
        Ok((TrackingInfoWrite::Write(data_bytes), owners_to_delete))
    }

    /// Phase 5 GC: snapshot-read tombstones and spawn child delete
    /// operations. Outside the commit txn — tombstones are durable and the
    /// GC sweep is idempotent. Returns whether every tombstone is gone once
    /// the deletes finish (see [`ChildDeletes`]).
    async fn launch_child_component_gc(&self) -> Result<ChildDeletes> {
        // Cascade the parent's on_error to descendant orphan deletes.
        //
        // - Delete-mode parent (recursive cascade from `App.drop()`'s
        //   root delete): the raising on_error propagates so any
        //   descendant failure surfaces back through `handle.ready()`.
        // - Build-mode parent (orphan deletes during a normal update,
        //   triggered by the parent's `process()` no longer declaring a
        //   previously-existing child): the on_error installed on the
        //   parent's build context — same handler `Component::mount`
        //   wires for the child's own task failure — sees orphan-delete
        //   failures too.
        // - No installed handler (root `App.update`, `use_mount`,
        //   `operator.delete` without a chain): `None` preserves the
        //   "log + swallow" default.
        //
        // The `Arc` makes cloning cheap regardless of how many
        // descendants we spawn.
        let cascaded_on_error = self.component_ctx.processing_action_on_error();
        // Standalone snapshot read — `list_tombstones` opens its own
        // fresh `RoTxn` internally.
        let tombstones = self.app_store.list_tombstones(&self.component_path).await?;
        if tombstones.is_empty() {
            return Ok(ChildDeletes::Done);
        }
        let mut handles = Vec::with_capacity(tombstones.len());
        // A tombstone left by an earlier run for a component this run's selector
        // does not cover stays for a run that covers it: the deletion would
        // touch that component's target states.
        let selector = self.component_ctx.component_selector();
        for relative_path in tombstones {
            let stable_path = self.component_path.concat(relative_path.as_ref());
            if selector.is_some_and(|selector| !selector.covers(&stable_path)) {
                self.component_ctx.mark_left_out_children();
                continue;
            }
            let component = self.component_ctx.component().get_child(stable_path);
            let delete_ctx = component.new_processor_context_for_delete(
                self.target_states_providers.clone(),
                Some(&self.component_ctx),
                self.component_ctx.processing_stats().clone(),
                self.component_ctx.host_ctx().clone(),
                cascaded_on_error.clone(),
            );
            handles.push(component.delete(delete_ctx)?);
        }
        // Await each handle so descendant failures (when on_error
        // propagates) reach our own task_result, which the parent
        // delete's spawned task surfaces via `handle.ready()` —
        // eventually back to `app.drop()`. Short-circuits on first Err;
        // remaining children continue running (orphan tasks), but their
        // tombstones survive for the next reconcile to retry. With
        // `on_error = None`, every handle resolves Ok regardless of
        // child failures, so this is a no-op cost in that case.
        for handle in handles {
            handle.ready().await?;
        }
        // A child delete that failed keeps its tombstone, and with no handler
        // (or one that swallows) its handle still resolves `Ok`; the store is
        // what tells. Each child delete cleans its tombstone before its
        // handle resolves, so one still listed that this sweep was to delete
        // is a delete still owed. One the selector kept is not this run's
        // to delete: the run reports leaving it out, not a failure.
        let owed = self
            .app_store
            .list_tombstones(&self.component_path)
            .await?
            .into_iter()
            .any(|relative_path| {
                let stable_path = self.component_path.concat(relative_path.as_ref());
                selector.is_none_or(|selector| selector.covers(&stable_path))
            });
        Ok(if owed {
            ChildDeletes::Pending
        } else {
            ChildDeletes::Done
        })
    }
}

/// What a commit's Phase 5 GC sweep left owed, for the run that committed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ChildDeletes {
    /// The run leaves no child delete owed: the sweep deleted every child it
    /// found (in a preview: planned every child's delete), or found none. A
    /// run that sweeps nothing reports it too: the delete of a component that
    /// was mounted again, whose own builds sweep its tombstones.
    Done,
    /// A child delete failed, and its tombstone stays under the component.
    /// Only a later commit of this same component sweeps it again, so the
    /// run must make sure one happens: see `Component::execute_once`.
    Pending,
}

struct SinkInput<Prof: EngineProfile> {
    actions: Vec<TargetActionWithChildSlot<Prof>>,
    /// For a [`ChildHandling::Factory`] sink: child providers awaiting a
    /// handler, each paired with the index of its declaring action in
    /// `actions`. See [`build_factory_children`].
    factory_children: Vec<(TargetStateProvider<Prof>, usize)>,
    /// For a [`ChildHandling::LegacySlots`] sink: child providers awaiting a
    /// handler, each paired with the engine's clone of the slot handed to the
    /// sink for the declaring action. Read back after the sink call; a slot the
    /// sink left unfulfilled is an error.
    pending_children: Vec<(TargetStateProvider<Prof>, ChildTargetSlot<Prof>)>,
    /// The distinct providers of the target states that sent actions to this
    /// sink (usually one: a table's rows), to name them when the sink fails
    /// and to order the sink among the others (see [`sinks_in_apply_order`]).
    providers: Vec<TargetStateProvider<Prof>>,
    /// The providers in `providers`, by identity, for the dedup: a sink
    /// shared by many providers gets many actions.
    provider_ids: HashSet<usize>,
}

impl<Prof: EngineProfile> Default for SinkInput<Prof> {
    fn default() -> Self {
        Self {
            actions: Vec::new(),
            factory_children: Vec::new(),
            pending_children: Vec::new(),
            providers: Vec::new(),
            provider_ids: HashSet::new(),
        }
    }
}

impl<Prof: EngineProfile> SinkInput<Prof> {
    /// `provider`: the provider of the action's target state. `child`: the
    /// child provider of the action's target state, with how its sink
    /// provides child handlers.
    fn add_action(
        &mut self,
        provider: &TargetStateProvider<Prof>,
        action: Prof::TargetAction,
        child: Option<(TargetStateProvider<Prof>, ChildHandling)>,
    ) -> Result<()> {
        if self
            .provider_ids
            .insert(Arc::as_ptr(&provider.inner) as usize)
        {
            self.providers.push(provider.clone());
        }
        let child_slot = match child {
            None => None,
            Some((child_provider, ChildHandling::Factory)) => {
                self.factory_children
                    .push((child_provider, self.actions.len()));
                None
            }
            Some((child_provider, ChildHandling::LegacySlots)) => {
                let slot = ChildTargetSlot::new();
                self.pending_children.push((child_provider, slot.clone()));
                Some(slot)
            }
            Some((child_provider, ChildHandling::Leaf)) => {
                client_bail!(
                    "target state {} is declared with child target states, but its target \
                     action sink builds no child handlers: build the sink with a child handler \
                     factory (`child_handler=` in Python, `from_async_fn_with_child_handler` in \
                     Rust)",
                    child_provider.display_name()
                );
            }
        };
        self.actions.push((action, child_slot));
        Ok(())
    }
}

/// The names of `providers` for an error message, a few of them when there
/// are many: a sink shared by many providers gets the actions of all.
fn provider_names<'a, Prof: EngineProfile>(
    providers: impl ExactSizeIterator<Item = &'a TargetStateProvider<Prof>>,
) -> String {
    const NAMED: usize = 5;
    let total = providers.len();
    let mut names: Vec<String> = providers
        .take(NAMED)
        .map(|provider| provider.display_name())
        .collect();
    if total > NAMED {
        names.push(format!("and {} more", total - NAMED));
    }
    names.join(", ")
}

/// A component's sinks in the order they apply: those of shallower providers
/// first, so a container's sink (a table) applies before the sink of the
/// target states inside it (its rows), and those before the sinks of their
/// provider's attachments (an index over the rows, which may need the rows
/// to build). Sinks at one depth apply in the order of their providers'
/// stable keys from the root provider down (e.g. table `a` before table `b`),
/// so the order between providers is the same on every run. Two sinks fed by
/// one provider (a handler that routes some of its target states to each)
/// share a key and keep no particular order between them, which can differ
/// from run to run and between a preview and the update after it. A sink fed
/// by providers at several depths is placed by the shallowest of them, so
/// such a sink must not depend on another provider's sink at a deeper level.
#[allow(
    clippy::mutable_key_type,
    reason = "`TargetActionSinkKeeper` hashes and compares by `Arc` identity"
)]
fn sinks_in_apply_order<Prof: EngineProfile>(
    actions_by_sinks: HashMap<TargetActionSinkKeeper<Prof>, SinkInput<Prof>>,
) -> Vec<(TargetActionSinkKeeper<Prof>, SinkInput<Prof>)> {
    let mut sinks: Vec<_> = actions_by_sinks.into_iter().collect();
    // Where a sink applies: by the depth of a provider that sent it actions,
    // then by that provider's stable keys from the root provider down; a sink
    // fed by several providers takes the first of them. A sink with no action
    // is never queued; `None` would sort first.
    sinks.sort_by_cached_key(|(_, input)| {
        input
            .providers
            .iter()
            .map(|p| (p.depth(), p.stable_key_chain()))
            .min()
    });
    sinks
}

/// The child handlers of the [`ChildHandling::Factory`] sinks' child-bearing
/// actions, each with the child provider it is for. A real update builds them
/// right before applying the actions, a preview in place of applying them, so
/// both get them through this one call from the same input.
#[allow(
    clippy::mutable_key_type,
    reason = "`TargetActionSinkKeeper` hashes and compares by `Arc` identity"
)]
async fn build_factory_children<Prof: EngineProfile>(
    comp_ctx: &ComponentProcessorContext<Prof>,
    actions_by_sinks: &HashMap<TargetActionSinkKeeper<Prof>, SinkInput<Prof>>,
) -> Result<Vec<(TargetStateProvider<Prof>, Prof::TargetHdl)>> {
    let host_runtime_ctx = comp_ctx.app_ctx().env().host_runtime_ctx();
    let mut children = Vec::new();
    for (sink, input) in actions_by_sinks {
        if input.factory_children.is_empty() {
            continue;
        }
        let actions: Vec<&Prof::TargetAction> = input
            .factory_children
            .iter()
            .map(|(_, idx)| &input.actions[*idx].0)
            .collect();
        let handlers = sink
            .child_handlers(host_runtime_ctx, Arc::clone(comp_ctx.host_ctx()), &actions)
            .await
            .with_context(|| {
                format!(
                    "failed to build the child handlers for target states {}",
                    provider_names(
                        input
                            .factory_children
                            .iter()
                            .map(|(child_provider, _)| child_provider)
                    )
                )
            })?;
        if handlers.len() != actions.len() {
            internal_bail!(
                "target action sink built {} child handlers for {} actions",
                handlers.len(),
                actions.len()
            );
        }
        children.extend(
            input
                .factory_children
                .iter()
                .map(|(child_provider, _)| child_provider.clone())
                .zip(handlers),
        );
    }
    Ok(children)
}

/// The tracking record a precommit left for its commit.
///
/// The precommit writes the record, with its stage marker, only when the
/// build queued sink actions (or claimed or preempted a target-state path,
/// or set a provider generation): the marker is what recovers actions in
/// flight should the process die before the commit. A build with none of
/// these finalizes the record in the precommit instead and leaves the row
/// to the commit alone, so it costs one durable write txn rather than two —
/// and none when the record is unchanged.
enum PrecommittedTracking {
    /// No record: a component with nothing to track, or a deletion.
    None,
    /// The precommit wrote the record at this version; the commit finalizes
    /// it (see [`finalize_tracking_info`]).
    Written(u64),
    /// The precommit wrote nothing; the commit writes these finalized bytes
    /// and deletes the `__target` owner rows of the pruned paths.
    Final {
        bytes: Vec<u8>,
        owners_to_delete: Vec<TargetStatePath>,
    },
    /// The finalized record equals the stored bytes: neither txn writes the
    /// row. A warm run of an unchanged component, whose other writes are
    /// empty too, so commits with no page to sync.
    Unchanged,
}

struct PreCommitOutput<Prof: EngineProfile> {
    tracking: PrecommittedTracking,
    previously_exists: bool,
    actions_by_sinks: HashMap<TargetActionSinkKeeper<Prof>, SinkInput<Prof>>,
    /// Name of the processor to be deleted; caller passes it to `collect_processor_name_name_for_del`.
    processor_name_for_del: Option<String>,
    /// Provider generations to apply (via
    /// `TargetStateProvider::set_provider_generation`) after the
    /// precommit txn has committed. Buffered so a retry of the
    /// precommit doesn't trip the `OnceLock` "already set" guard.
    deferred_provider_generations: Vec<(TargetStateProvider<Prof>, TargetStateProviderGeneration)>,
}

/// Either a completed pre_commit (with optional output for skip-cases) or a
/// "back off and retry" signal triggered by detecting a concurrent
/// pre_commit's live `pending_process_token` on disk. See
/// `specs/target_state_ownership_transfer/concurrent_preempt_race_fix.md`.
///
/// `pre_commit` borrows `declared_target_states` (via a
/// `tokio::sync::MutexGuard` held by the caller for the duration of one
/// attempt). On `PendingRetry` the outer loop just re-locks and calls
/// again — no clones, no consumed state to restore. `TargetStateValue`s
/// are borrowed directly into `TargetHandler::reconcile` from within
/// the lock scope; reconcile impls decide whether (and how) to clone.
#[allow(
    clippy::large_enum_variant,
    reason = "one per pre-commit attempt, matched once; boxing would only add an allocation"
)]
enum PreCommitOutcome<Prof: EngineProfile> {
    Done {
        output: PreCommitOutput<Prof>,
        write_plan: PrecommitWritePlan,
    },
    PendingRetry,
}

/// A change to a container target state takes the target states of all its
/// children with it, and the selector leaves some of them unrun: nothing would
/// declare theirs again. Refused before anything is applied, so that a selective
/// update can't delete the data of the components it leaves alone. A preview
/// with the same selector refuses it alike: it shows what the update would do.
fn bail_container_change_under_selector(
    update_refusal: &UpdateRefusal,
    container: &str,
    stable_path: &StablePath,
    change: &str,
) -> Result<()> {
    let message = format!(
        "container target state {container}, declared by the component at {stable_path}, \
         needs a {change}, which can affect child components that component_selector leaves \
         out. A full update is needed: run it without component_selector"
    );
    update_refusal.record(&message);
    Err(Error::client(message))
}

/// Whether a target state below `container` belongs to a component the
/// update does not run. A change to the container that drops or converts its
/// children's data must then wait for a full update; when every owner runs,
/// the update declares the children again, as a plain one does.
async fn container_has_left_out_children(
    app_store: &AppStore,
    wtxn: &mut WriteTxn<'_>,
    container: &TargetStatePath,
    selector: Option<&ComponentSelector>,
    stable_path: &StablePath,
) -> Result<bool> {
    let Some(selector) = selector else {
        return Ok(false);
    };
    app_store
        .any_owner_below_in_txn(wtxn, container, |owner| {
            owner != stable_path && !selector.update_runs(owner)
        })
        .await
}

/// Captures bundle shared into the precommit callback closure. Every
/// field is `O(1)` to clone (Arc-internal or persistent data structure)
/// so the body's per-call `Arc::clone(&captures)` is cheap. The callback
/// must stay `Fn` and only read the bundle: LMDB's batcher re-runs a body
/// after growing the map on `MDB_MAP_FULL`, or after another body in its
/// write batch fails, so one `AppStore::precommit` call can run it — and
/// with it `pre_commit` and every `TargetHandler::reconcile` — more than
/// once.
struct PreCommitCaptures<Prof: EngineProfile> {
    app_store: AppStore,
    stable_path: StablePath,
    processor_name: Option<Arc<str>>,
    contained_target_state_paths: Arc<HashSet<TargetStatePath>>,
    update_refusal: UpdateRefusal,
    selector: Option<ComponentSelector>,
    target_states_providers: rpds::HashTrieMapSync<TargetStatePath, TargetStateProvider<Prof>>,
    declared_target_states:
        Arc<tokio::sync::Mutex<BTreeMap<TargetStatePath, DeclaredTargetState<Prof>>>>,
}

/// Tracking record of a component that `pre_commit` takes target states
/// from. It is decoded once per `pre_commit` call, edited in place as
/// targets move away, and encoded once if modified. Doing that work per
/// moved target made moving N targets from one owner quadratic in N.
struct PreemptedOwner<'a> {
    tracking: db_schema::StablePathEntryTrackingInfo<'a>,
    /// Whether `take_item` removed anything: only modified records are
    /// written back.
    modified: bool,
}

impl PreemptedOwner<'_> {
    /// Removes and returns the item stored under `key`, and drops any other
    /// provider generations of the same target state path.
    fn take_item(
        &mut self,
        key: &TargetStatePathWithProviderId,
    ) -> Option<db_schema::TargetStateInfoItem<'static>> {
        let items = &mut self.tracking.target_state_items;
        let item = items.remove(key).map(|item| {
            let mut item = item.into_owned();
            // Reset version numbers so the new component's commit retention
            // prunes them. The old owner's versions are from a different
            // version space and may collide with curr_version.
            for (version, _) in &mut item.states {
                *version = 0;
            }
            item
        });
        // Stale entries under other provider ids would clobber inverted
        // tracking when the old owner prunes them. Keys order by path, then
        // provider id with `None` first, so this range holds exactly the
        // generations of this path.
        let generations = TargetStatePathWithProviderId {
            target_state_path: key.target_state_path.clone(),
            provider_id: None,
        }..=TargetStatePathWithProviderId {
            target_state_path: key.target_state_path.clone(),
            provider_id: Some(u64::MAX),
        };
        let stale_removed = items.extract_if(generations, |_, _| true).count();
        self.modified |= item.is_some() || stale_removed > 0;
        item
    }
}

/// Engine-side reconcile body. Takes precomputed reads from
/// [`PrecommitSession::precommit_read`] and
/// [`PrecommitSession::precommit_claim_targets`] (existing tracking_info,
/// declared-target owners, preempted-owner tracking blobs) and returns
/// the [`PrecommitWritePlan`] that the caller returns from the
/// [`AppStore::precommit`](crate::state_store::AppStore::precommit)
/// callback for the AppStore to apply + commit.
///
/// Delete-mode preflight (`delete_component_memo` + node-type check)
/// runs outside, in [`submit`], before the precommit txn is opened —
/// the demote-only ([`ChildExistenceAction::Keep`]) decision lives
/// there too.
#[allow(clippy::too_many_arguments)]
async fn pre_commit<'tracking, Prof: EngineProfile>(
    app_store: &AppStore,
    wtxn: &mut WriteTxn<'_>,
    process_token: u128,
    stable_path: &StablePath,
    full_reprocess: bool,
    limited_by_selector: bool,
    update_refusal: &UpdateRefusal,
    selector: Option<&ComponentSelector>,
    processor_name: Option<&str>,
    contained_target_state_paths: &HashSet<TargetStatePath>,
    target_states_providers: &rpds::HashTrieMapSync<TargetStatePath, TargetStateProvider<Prof>>,
    declared_target_states: Arc<
        tokio::sync::Mutex<BTreeMap<TargetStatePath, DeclaredTargetState<Prof>>>,
    >,
    declared_paths_all: Vec<TargetStatePath>,
    mut tracking_info: Option<db_schema::StablePathEntryTrackingInfo<'tracking>>,
    existing_tracking_info_bytes: Option<&[u8]>,
    claims_new_paths: bool,
    prior_owners: BTreeMap<TargetStatePath, Option<StablePath>>,
    preempted_owner_states: BTreeMap<StablePath, OwnerStateForPreempt>,
) -> Result<PreCommitOutcome<Prof>> {
    #[allow(
        clippy::mutable_key_type,
        reason = "`TargetActionSinkKeeper` hashes and compares by `Arc` identity"
    )]
    let mut actions_by_sinks = HashMap::<TargetActionSinkKeeper<Prof>, SinkInput<Prof>>::new();
    let mut processor_name_for_del: Option<String> = None;

    // Flatten `prior_owners` to drop `None` entries (paths with no
    // existing owner row). The detection sub-pass + Phase 1 preempt
    // branch only look at non-self owners; storing `Option` would
    // force every lookup to double-deref. Note: `prior_owners` only
    // contains entries for `paths_to_claim` (the subset of declared
    // paths the engine just decided to claim); paths self already owns
    // per `tracking_info` are absent from the map and treated as
    // "owner == self" by construction.
    let bulk_target_owners: HashMap<TargetStatePath, StablePath> = prior_owners
        .into_iter()
        .filter_map(|(k, v)| v.map(|owner| (k, owner)))
        .collect();

    // Old-owner tracking_info bytes were prefetched by the session. The
    // detection sub-pass and Phase 1 reconcile share one decoded record per
    // owner; modified records become `preempted_owner_updates` in the write
    // plan, which the session applies inside the precommit txn.
    let mut preempted_owners: HashMap<&StablePath, PreemptedOwner<'_>> = preempted_owner_states
        .iter()
        .filter_map(|(path, state)| state.tracking_info.as_deref().map(|bytes| (path, bytes)))
        .map(|(path, bytes)| {
            let owner = PreemptedOwner {
                tracking: from_msgpack_slice(bytes)?,
                modified: false,
            };
            Ok((path, owner))
        })
        .collect::<Result<_>>()?;

    // Detection sub-pass — runs before any `TargetStateValue` is consumed by
    // reconcile, so a `PendingRetry` return leaves the input `declared_target_states`
    // intact and the surrounding txn write-free for the retry.
    //
    // We're only looking for one thing: a *live* in-flight pre_commit from
    // this process on an old owner whose item we want to preempt. The signal
    // is `old.tracking.pending_process_token == self AND item.is_pending()`
    // — the component-level token says the lifecycle is in flight, the
    // per-item multi-state signal filters to just the items that lifecycle
    // actually touched. Without the per-item filter, C2 would back off
    // preempting item I from C1 even when C1's pre_commit only modified
    // item J — over-conservative.
    //
    // Crashed-prior-process and rolled-back states are *not* detected here.
    // Both leave multi-state items on disk (a token from a dead process, or
    // no token after `clear_staged_tracking` ran), and the main pass picks
    // them up uniformly via `prev_item.is_pending()` → force
    // `prev_may_be_missing = true` on reconcile.
    let mut pending_retry = false;
    for target_state_path in &declared_paths_all {
        let parent_provider_gen = target_states_providers
            .get(target_state_path.provider_path())
            .and_then(|p| p.provider_generation());
        let lookup_key = TargetStatePathWithProviderId {
            target_state_path: target_state_path.clone(),
            provider_id: parent_provider_gen.map(|g| g.provider_id),
        };
        if tracking_info
            .as_ref()
            .is_some_and(|t| t.target_state_items.contains_key(&lookup_key))
        {
            continue;
        }
        let Some(owner_path) = bulk_target_owners.get(target_state_path) else {
            continue;
        };
        if owner_path == stable_path {
            continue;
        }
        let Some(old) = preempted_owners.get(owner_path) else {
            continue;
        };
        if old.tracking.pending_process_token == Some(process_token)
            && let Some(item) = old.tracking.target_state_items.get(&lookup_key)
            && item.is_pending()
        {
            pending_retry = true;
            break;
        }
    }
    if pending_retry {
        return Ok(PreCommitOutcome::PendingRetry);
    }

    // Readable names for the provider-only segments (root providers,
    // attachments) reachable from every declared target-state path. Such
    // segments have no owner-index/tracking record, so these write-once name
    // entries are the only persisted source inspection can resolve them from
    // (see `DbEntryKey::TargetSegmentName`). Each chain walk stops at the
    // first target-state-backed ancestor — its declaring component covers
    // itself and everything above — so N sibling declarations under the same
    // backed provider contribute no entries here (and no existence-check
    // reads at apply time). Deduped by fingerprint; the apply step skips
    // already-persisted entries.
    let segment_names: HashMap<Fingerprint, StableKey> = {
        let guard = declared_target_states.lock().await;
        let mut names = HashMap::new();
        for decl in guard.values() {
            decl.provider
                .collect_provider_only_segment_names(&mut names);
        }
        names
    };

    let previously_exists = tracking_info.is_some();
    if let Some(tracking_info) = &mut tracking_info {
        if let Some(processor_name) = processor_name {
            tracking_info.processor_name = Cow::Borrowed(processor_name);
        } else {
            processor_name_for_del = Some(tracking_info.processor_name.as_ref().to_owned());
        }
    } else if let Some(processor_name) = processor_name {
        tracking_info = Some(db_schema::StablePathEntryTrackingInfo::new(Cow::Borrowed(
            processor_name,
        )));
    }
    // Provider generation updates deferred to after the precommit txn commits
    // — `TargetStateProvider::set_provider_generation` is OnceLock-backed and
    // would error on a retry. Passing the detection sub-pass (the only
    // PendingRetry exit) doesn't make this attempt final: LMDB's batcher
    // re-runs the whole precommit callback, this function included, after
    // growing the map on `MDB_MAP_FULL` or after another body in its write
    // batch fails. Collecting here and letting `submit()` apply them after
    // the commit keeps the invariant "set at most once per successful
    // lifecycle".
    let mut deferred_provider_generations: Vec<(
        TargetStateProvider<Prof>,
        TargetStateProviderGeneration,
    )> = Vec::new();
    let curr_version = if let Some(mut tracking_info) = tracking_info {
        let curr_version = tracking_info.version + 1;
        tracking_info.version = curr_version;

        // Entries to insert/re-insert into target_state_items after both phases.
        // Collected separately so Phase 2 doesn't see items added by Phase 1.
        let mut items_to_insert: Vec<(
            TargetStatePathWithProviderId,
            db_schema::TargetStateInfoItem,
        )> = Vec::new();

        // Phase 1: Insert + Update — iterate declared target states.
        // For each declared target state, find and remove any existing tracked entry,
        // then reconcile. This unifies the insert and update code paths.
        //
        // Materialize keys first so the lock isn't held across awaits inside
        // the loop body. Per-entry extracts re-lock briefly; the reconcile
        // call itself runs inside that lock and borrows `&decl.value`
        // directly (no engine-level clone — host-specific reconcile impl
        // decides whether and how to clone).
        // Reuse the `declared_paths_all` materialized at the top for
        // the bulk-read step — same set, no need to re-lock + re-clone.
        for target_state_path in &declared_paths_all {
            // Look up existing tracked entry using exact key (provider_id from current providers).
            let parent_provider_gen = target_states_providers
                .get(target_state_path.provider_path())
                .and_then(|p| p.provider_generation());
            let parent_provider_id = parent_provider_gen.map(|g| g.provider_id);
            let lookup_key = TargetStatePathWithProviderId {
                target_state_path: target_state_path.clone(),
                provider_id: parent_provider_id,
            };
            let existing_item = tracking_info.target_state_items.remove(&lookup_key);

            // Whether this target state path is new to this component's forward tracking
            // (either fresh insert or preempted from another component).
            // When provider_id changed, the old entry (under old_pid) stays for Phase 2
            // to skip (stale) and commit to prune.

            // Obtain prev_item: either from this component's existing entry or via preempt.
            // Owner info comes from the pre-fetched `bulk_target_owners` map (no
            // plain SELECT in this loop — same SIReadLock avoidance reason as
            // the detection sub-pass above).
            let mut prev_item = if let Some(existing_item) = existing_item {
                Some(existing_item)
            } else {
                match bulk_target_owners.get(target_state_path) {
                    Some(owner_path) if owner_path != stable_path => preempted_owners
                        .get_mut(owner_path)
                        .and_then(|old| old.take_item(&lookup_key)),
                    _ => None,
                }
            };

            // Compute prev_may_be_missing uniformly from prev_item.
            // A `Deleted` entry among the states means the sink may be absent —
            // e.g. a prior delete whose sink_apply succeeded but whose commit
            // didn't finish (crash, or a `rollback_pending_tokens` after a later
            // failure). Multi-state on its own does NOT imply missing: every
            // value the sink could hold is already among the previous records, so
            // the `all(prev == desired)` check decides whether to act.
            let prev_may_be_missing = match &prev_item {
                Some(prev_item) => {
                    let schema_version_mismatch = match parent_provider_gen {
                        Some(pg) => prev_item.provider_schema_version != pg.provider_schema_version,
                        None => false,
                    };
                    full_reprocess
                        || schema_version_mismatch
                        || prev_item.states.iter().any(|(_, s)| s.is_deleted())
                }
                None => true,
            };

            // Lock the shared map to run `reconcile` against `&decl.value`,
            // then extract the post-reconcile data we'll need below
            // (`target_state_key_bytes`, `recon_output`, `child_provider`).
            // The guard drops at the end of this scope so subsequent awaits
            // in this iteration aren't carrying a `!Send` borrow.
            let (target_state_key_bytes, recon_output, child_provider, provider) = {
                let guard = declared_target_states.lock().await;
                let decl = guard.get(target_state_path).ok_or_else(|| {
                    internal_error!("declared entry vanished mid-pre_commit: {target_state_path}")
                })?;
                let decode_item_key =
                    || -> Result<StableKey> { Ok(storekey::decode(decl.item_key_bytes.as_ref())?) };
                let Some(handler) = decl.provider.handler() else {
                    internal_bail!(
                        "provider not ready for target state with key {:?}",
                        decode_item_key()?
                    );
                };
                let prev_states = prev_item.as_ref().map_or(&[][..], |item| &item.states);
                // A handler that tracks the fingerprint of the declared value
                // has nothing to do for a state that is surely present with
                // every previous record equal to that fingerprint, so
                // `reconcile` is not called for it. A container's `reconcile`
                // always runs: its action is what the child handler is built
                // from.
                let unchanged = decl.child_provider.is_none()
                    && !prev_may_be_missing
                    && !prev_states.is_empty()
                    && match handler.value_fingerprint_record(&decl.value)? {
                        Some(record) => prev_states
                            .iter()
                            .all(|(_, s)| s.as_ref() == Some(record.as_ref())),
                        None => false,
                    };
                let recon_output = if unchanged {
                    None
                } else {
                    let prev_records = prev_states
                        .iter()
                        .filter_map(|(_, s)| s.as_ref())
                        .map(Prof::TargetStateTrackingRecord::from_bytes)
                        .collect::<Result<Vec<_>>>()?;
                    handler.reconcile(
                        decode_item_key()?,
                        Some(&decl.value),
                        &prev_records,
                        prev_may_be_missing,
                    )?
                };
                (
                    decl.item_key_bytes.to_vec(),
                    recon_output,
                    decl.child_provider.clone(),
                    decl.provider.clone(),
                )
            };

            if let Some(recon_output) = recon_output {
                let mut provider_generation = prev_item
                    .as_ref()
                    .and_then(|item| item.provider_generation.clone());

                // A rebuild drops the container's data, so it is always refused.
                // A lossy change is refused only if the container's record
                // changed: a reconcile that could not trust the previous state
                // (`full_reprocess`, a pending state) reports one for a
                // container that is just as it was, and that converts nothing.
                let refused = limited_by_selector
                    && child_provider.is_some()
                    && prev_item.is_some()
                    && match recon_output.child_invalidation {
                        Some(ChildInvalidation::Destructive) => true,
                        Some(ChildInvalidation::Lossy) => {
                            match (&prev_item, &recon_output.tracking_record) {
                                (Some(item), Some(record)) => {
                                    let record = record.to_bytes()?;
                                    item.states.is_empty()
                                        || !item
                                            .states
                                            .iter()
                                            .all(|(_, s)| s.as_ref() == Some(record.as_ref()))
                                }
                                _ => true,
                            }
                        }
                        None => false,
                    };
                if refused
                    && let Some(container) = &child_provider
                    && container_has_left_out_children(
                        app_store,
                        wtxn,
                        target_state_path,
                        selector,
                        stable_path,
                    )
                    .await?
                {
                    bail_container_change_under_selector(
                        update_refusal,
                        &container.display_name(),
                        stable_path,
                        "rebuild",
                    )?;
                }

                if let Some(child_provider) = &child_provider {
                    // A state created this pass mints a fresh generation for
                    // its children, not the shared default: tracking left
                    // behind at the same path by a destructively-replaced
                    // predecessor sits under that default (e.g. rows of a
                    // partition recreated after its parent table's replace),
                    // and inheriting it would replay those stale entries as
                    // deletes against the recreated target — with keys from
                    // the pre-replace schema.
                    let needs_fresh_generation = prev_item.is_none()
                        || matches!(
                            recon_output.child_invalidation,
                            Some(ChildInvalidation::Destructive)
                        );
                    let new_gen = if needs_fresh_generation {
                        // Inside the open precommit WTxn — use the
                        // in-txn variant to avoid nesting another
                        // batched WTxn on LMDB (would deadlock). A preview
                        // reserves in its run's own handle: the id is in no
                        // tracking record, as a fresh one must be, distinct
                        // from the preview's other fresh generations, and
                        // persisted by nothing.
                        let new_id = app_store
                            .reserve_id_range_in_txn(wtxn, &TARGET_ID_KEY, 1)
                            .await?;
                        TargetStateProviderGeneration {
                            provider_id: new_id,
                            provider_schema_version: 0,
                        }
                    } else {
                        let existing_gen = provider_generation.clone().unwrap_or_default();
                        match recon_output.child_invalidation {
                            Some(ChildInvalidation::Lossy) => TargetStateProviderGeneration {
                                provider_id: existing_gen.provider_id,
                                provider_schema_version: existing_gen.provider_schema_version + 1,
                            },
                            _ => existing_gen,
                        }
                    };
                    provider_generation = Some(new_gen.clone());
                    deferred_provider_generations.push((child_provider.clone(), new_gen));
                }

                let new_state_bytes = recon_output
                    .tracking_record
                    .map(|s| s.to_bytes())
                    .transpose()?;
                let child = child_provider
                    .map(|child_provider| (child_provider, recon_output.sink.child_handling()));
                let sink_input = actions_by_sinks.entry(recon_output.sink).or_default();
                sink_input.add_action(&provider, recon_output.action, child)?;

                if let Some(item) = &mut prev_item {
                    // Update existing item.
                    item.provider_generation = provider_generation;
                    item.states.push((
                        curr_version,
                        match new_state_bytes {
                            Some(s) => {
                                db_schema::TargetStateInfoItemState::Existing(Cow::Owned(s.into()))
                            }
                            None => db_schema::TargetStateInfoItemState::Deleted,
                        },
                    ));
                } else if let Some(new_state) = new_state_bytes {
                    // Insert new item.
                    prev_item = Some(db_schema::TargetStateInfoItem {
                        key: Cow::Owned(target_state_key_bytes),
                        states: vec![
                            (0, db_schema::TargetStateInfoItemState::Deleted),
                            (
                                curr_version,
                                db_schema::TargetStateInfoItemState::Existing(Cow::Owned(
                                    new_state.into(),
                                )),
                            ),
                        ],
                        provider_schema_version: 0,
                        provider_generation,
                    });
                }
            } else if let Some(item) = &mut prev_item {
                // No change — bump version on existing item.
                for (version, _) in item.states.iter_mut() {
                    *version = curr_version;
                }
            }

            // Collect item for re-insertion after Phase 2. The
            // `__target` claim for `is_new_to_component` paths was
            // already handed off to `precommit_claim_targets` via the
            // pre-flight `paths_to_claim` filter in `submit()`.
            if let Some(item) = prev_item {
                items_to_insert.push((lookup_key, item));
            }
        }

        // Phase 2: Delete + Contained — iterate remaining tracked entries not matched above.
        for (target_state_path_with_pid, item) in tracking_info.target_state_items.iter_mut() {
            // Skip stale entries — commit() will prune them via version retention.
            // This is also what prunes, rather than reconciles, the children of a
            // container that is no longer declared: its deletion action subsumes them.
            let parent_provider_gen = target_states_providers
                .get(target_state_path_with_pid.target_state_path.provider_path())
                .and_then(|p| p.provider_generation());
            if target_state_path_with_pid.provider_id.unwrap_or(0)
                != parent_provider_gen.map(|pg| pg.provider_id).unwrap_or(0)
            {
                continue;
            }

            // Contained entries: still referenced by a parent, just bump version.
            if contained_target_state_paths.contains(&target_state_path_with_pid.target_state_path)
            {
                for (version, _) in item.states.iter_mut() {
                    *version = curr_version;
                }
                continue;
            }

            // Delete: target state is no longer declared.
            let Some(target_states_provider) = target_states_providers
                .get(target_state_path_with_pid.target_state_path.provider_path())
            else {
                trace!(
                    "skip deleting target states with path {target_state_path_with_pid} in {} because target states provider not found",
                    stable_path
                );
                continue;
            };
            let target_state_key: StableKey = storekey::decode(item.key.as_ref())?;
            let schema_version_mismatch = match parent_provider_gen {
                Some(pg) => item.provider_schema_version != pg.provider_schema_version,
                None => false,
            };
            let prev_may_be_missing = if full_reprocess || schema_version_mismatch {
                true
            } else {
                item.states.iter().any(|(_, s)| s.is_deleted())
            };
            let prev_states = item
                .states
                .iter()
                .filter_map(|(_, s)| s.as_ref())
                .map(Prof::TargetStateTrackingRecord::from_bytes)
                .collect::<Result<Vec<_>>>()?;
            // Named before `reconcile` takes the key; only a container needs it.
            let container_name =
                (limited_by_selector && item.provider_generation.is_some()).then(|| {
                    format!(
                        "{}/{target_state_key}",
                        target_states_provider.display_name()
                    )
                });

            let recon_output = target_states_provider
                .handler()
                .ok_or_else(|| {
                    internal_error!(
                        "provider not ready for target state with key {target_state_key:?}"
                    )
                })?
                .reconcile(target_state_key, None, &prev_states, prev_may_be_missing)?;
            if let Some(recon_output) = recon_output {
                if let Some(container_name) = &container_name
                    && container_has_left_out_children(
                        app_store,
                        wtxn,
                        &target_state_path_with_pid.target_state_path,
                        selector,
                        stable_path,
                    )
                    .await?
                {
                    bail_container_change_under_selector(
                        update_refusal,
                        container_name,
                        stable_path,
                        "removal",
                    )?;
                }
                actions_by_sinks
                    .entry(recon_output.sink)
                    .or_default()
                    .add_action(target_states_provider, recon_output.action, None)?;
                item.states.push((
                    curr_version,
                    match recon_output
                        .tracking_record
                        .map(|s| s.to_bytes())
                        .transpose()?
                    {
                        Some(s) => {
                            db_schema::TargetStateInfoItemState::Existing(Cow::Owned(s.into()))
                        }
                        None => db_schema::TargetStateInfoItemState::Deleted,
                    },
                ));
            } else {
                for (version, _) in item.states.iter_mut() {
                    *version = curr_version;
                }
            }
        }

        // Insert/re-insert items collected during Phase 1.
        for (path_with_pid, item) in items_to_insert {
            tracking_info.target_state_items.insert(path_with_pid, item);
        }

        // Mark the component as in-flight if we queued any sink action; else
        // clear the slot (no-op if it was already None, but also wipes a stale
        // token from a prior crashed lifecycle now that the current pre_commit
        // has rewritten the items). On success this is cleared by
        // `commit_in_txn`; on sink/commit failure, `rollback_pending_tokens`.
        tracking_info.pending_process_token = if actions_by_sinks.is_empty() {
            None
        } else {
            Some(process_token)
        };

        // A build that queued no action, claims no new target-state path,
        // preempts none and sets no provider generation changes nothing
        // outside this record, and has no action for a stage marker to
        // protect: finalize the record here, as its commit would, and leave
        // the row to the commit (see `PrecommittedTracking`). Build mode only
        // (`processor_name`): a deletion's commit removes the row.
        let finalize_now = processor_name.is_some()
            && actions_by_sinks.is_empty()
            && !claims_new_paths
            && deferred_provider_generations.is_empty()
            && preempted_owners.values().all(|owner| !owner.modified);
        let tracking = if finalize_now {
            let pruned_paths =
                finalize_tracking_info(&mut tracking_info, curr_version, target_states_providers);
            let bytes = rmp_serde::to_vec_named(&tracking_info)?;
            if existing_tracking_info_bytes == Some(bytes.as_slice()) {
                (PrecommittedTracking::Unchanged, None)
            } else {
                (
                    PrecommittedTracking::Final {
                        bytes,
                        owners_to_delete: pruned_paths.into_iter().collect(),
                    },
                    None,
                )
            }
        } else {
            let data_bytes = rmp_serde::to_vec_named(&tracking_info)?;
            (
                PrecommittedTracking::Written(curr_version),
                Some(data_bytes),
            )
        };
        drop(tracking_info); // Release borrow before further mutation.
        tracking
    } else {
        (PrecommittedTracking::None, None)
    };
    let (tracking, new_tracking_info_bytes) = curr_version;

    // Encode each modified preempted owner once into the write plan. The
    // backend writes them alongside the self tracking_info in the same
    // precommit txn (the apply step inside `precommit(callback)`),
    // collapsing N preempts of one owner into one upsert.
    let preempted_owner_updates: BTreeMap<StablePath, Vec<u8>> = preempted_owners
        .into_iter()
        .filter(|(_, owner)| owner.modified)
        .map(|(path, owner)| Ok((path.clone(), rmp_serde::to_vec_named(&owner.tracking)?)))
        .collect::<Result<_>>()?;
    // An old owner this update does not run keeps a memo that says it declares
    // the target state: a later update would reuse it, declare nothing, and
    // leave the state to whoever took it. Its memo, and each ancestor's, must
    // go. Under a selector, being covered does not mean being run: a selected
    // owner below an ancestor component that is no longer mounted stays whole,
    // unrun, and this commit cannot tell. So every preempted owner loses its
    // memo; one that does run writes a new one when it commits, and a plain
    // update runs every owner, which settles it as usual.
    let preempted_owner_memos_to_drop: Vec<StablePath> = match selector {
        Some(selector) if !selector.selects_everything() => {
            preempted_owner_updates.keys().cloned().collect()
        }
        _ => Vec::new(),
    };

    // Provider-generation updates: buffered into the output, applied
    // by `submit()` after the precommit txn commits — so a re-run of this
    // function (by the batcher, see `PreCommitCaptures`) doesn't trip the
    // `OnceLock::set` "already set" guard.
    Ok(PreCommitOutcome::Done {
        output: PreCommitOutput {
            tracking,
            previously_exists,
            actions_by_sinks,
            processor_name_for_del,
            deferred_provider_generations,
        },
        write_plan: PrecommitWritePlan {
            self_path: stable_path.clone(),
            new_tracking_info: new_tracking_info_bytes,
            preempted_owner_updates,
            preempted_owner_memos_to_drop,
            segment_names,
        },
    })
}

pub(crate) struct SubmitOutput<Prof: EngineProfile> {
    pub built_target_states_providers: Option<TargetStateProviderRegistry<Prof>>,
    pub touched_previous_states: bool,
    pub child_deletes: ChildDeletes,
}

#[instrument(name = "submit", skip_all)]
pub(crate) async fn submit<Prof: EngineProfile>(
    comp_ctx: &ComponentProcessorContext<Prof>,
    processor: Option<&Prof::ComponentProc>,
    collect_processor_name_name_for_del: impl FnOnce(&str),
) -> Result<SubmitOutput<Prof>> {
    let processor_name = processor.map(|p| p.processor_info().name.as_str());

    let mut built_target_states_providers: Option<TargetStateProviderRegistry<Prof>> = None;
    let (
        target_states_providers,
        declared_target_states,
        child_path_set,
        fn_memos,
        user_states,
        contained_target_state_paths,
    ) = match comp_ctx.processing_state() {
        ComponentProcessingAction::Build(build_ctx) => {
            // Extract from MutexGuard in a block so the guard is dropped before `.await`.
            let building_state = {
                let mut guard = build_ctx.state.lock().unwrap();
                let Some(state) = guard.take() else {
                    internal_bail!(
                        "Processing for the component at {} is already finished",
                        comp_ctx.stable_path()
                    );
                };
                state
            };

            let child_path_set = building_state.child_path_set;
            let fn_memos = building_state.fn_memos;
            let user_states = building_state.user_states;
            let contained_target_state_paths = finalize_fn_call_memoization(comp_ctx, &fn_memos)?;
            (
                &built_target_states_providers
                    .get_or_insert(building_state.target_states.provider_registry)
                    .providers,
                building_state.target_states.declared_target_states,
                Some(child_path_set),
                fn_memos,
                user_states,
                contained_target_state_paths,
            )
        }
        ComponentProcessingAction::Delete(delete_context) => (
            &delete_context.providers,
            Default::default(),
            None,
            FnMemoCache::default(),
            UserStateCache::new(),
            HashSet::new(),
        ),
    };

    let comp_mode = comp_ctx.mode();
    let full_reprocess = comp_ctx.full_reprocess();
    let limited_by_selector = comp_ctx.update_leaves_out_components();
    let update_refusal = comp_ctx.update_refusal().clone();
    let selector = comp_ctx.component_selector().cloned();
    let process_token = comp_ctx.app_ctx().env().process_token();

    let mut pending_fulfillments: Vec<(TargetStateProvider<Prof>, Prof::TargetHdl)> = Vec::new();

    // Reconcile and pre-commit target states.
    //
    // Retry loop: on `PendingRetry` (concurrent pre_commit elsewhere in
    // this process holds a live token on a preempt-target path) we
    // back off and re-run pre_commit. `pre_commit` borrows the map and
    // only borrows individual `TargetStateValue`s into `reconcile` —
    // abortive paths pay zero clones; the host-specific reconcile impl
    // decides whether to clone into its action.
    //
    // `contained_target_state_paths` is wrapped in `Arc` to avoid full
    // HashSet rehash per retry (its size is unbounded — one entry per
    // fn-memo target). The other captures are O(1) clones (Arc-internal
    // or persistent data structures).
    let app_store = comp_ctx.app_store().clone();
    let stable_path = comp_ctx.stable_path().clone();
    let processor_name_owned: Option<Arc<str>> = processor_name.map(Arc::from);

    // Delete-mode preflight (was in `pre_commit` body pre-Session).
    // The early-return / demote-only decision needs to happen before
    // opening the submit session so the early-return case doesn't
    // write a stage marker.
    let mut demote_component_only = false;
    if comp_mode == ComponentProcessingMode::Delete {
        // Taken before the existence check: an incarnation that a re-mount
        // installs after the check is not the deleted component's. No mount
        // that is ordered with this delete (a parent's build or commit, or
        // `mount_inner_live` under the parent's `update_full_lock`) installs
        // one there; the check in `stop_deleted_live_component` is for one
        // already past its own cancellation check when this delete starts.
        let live_state = comp_ctx.component().live_state();
        app_store.delete_component_memo(&stable_path).await?;
        if let Some((parent_path, key)) = stable_path.as_ref().split_parent() {
            match app_store.read_path_node_type(parent_path, key).await? {
                Some(db_schema::StablePathNodeType::Component) => {
                    return Ok(SubmitOutput {
                        built_target_states_providers: None,
                        touched_previous_states: false,
                        child_deletes: ChildDeletes::Done,
                    });
                }
                Some(db_schema::StablePathNodeType::Directory) => {
                    demote_component_only = true;
                }
                None => {}
            }
        }
        // A deleted live component stops: its `process_live` would otherwise
        // keep running cycles that declare the target states deleted here.
        // Its subpath ops that hold an in-flight token finish before this
        // delete's child sweep, and the others, queued or waiting for a token,
        // are dropped, unless the drain times out. A preview's
        // delete, which persists nothing, leaves it running: the component is
        // the one the app's live update runs.
        if let Some(live_state) = live_state
            && app_store.write_scope() == WriteScope::Persisted
        {
            stop_deleted_live_component(comp_ctx.component(), &live_state).await;
        }
    }
    let child_existence = if demote_component_only {
        ChildExistenceAction::Keep
    } else {
        match child_path_set {
            Some(declared) => ChildExistenceAction::Reconcile(declared),
            None => ChildExistenceAction::RemoveAll,
        }
    };

    let contained_target_state_paths = Arc::new(contained_target_state_paths);
    // `declared_target_states` is shared across retries via
    // `Arc<tokio::sync::Mutex<…>>`. The mutex is necessary (not just an
    // `Arc<BTreeMap<…>>`) because `TargetStateValue` is only required to be
    // `Send`; `tokio::sync::Mutex<T>: Sync` holds whenever `T: Send`. There's
    // no contention — only the outer submit task ever locks — so the mutex is
    // purely a `Sync` marker.
    let declared_target_states = Arc::new(tokio::sync::Mutex::new(declared_target_states));

    // Open the precommit txn via `AppStore::precommit` and drive
    // Phase 2 inside the callback: precommit_read + engine reconcile +
    // precommit_claim_targets, returning either `Some((plan, output))`
    // (AppStore applies + commits) or `None` (PendingRetry → AppStore
    // contributes no writes).
    //
    // Retry condition: `PendingRetry` — application-layer signal that
    // another in-process pre_commit holds a live token on a contested
    // target path. Bounded by `MAX_PENDING_RETRIES` (the other side
    // either commits or aborts in finite time).
    //
    // Each retry re-enters `precommit` from scratch; LMDB's
    // read-snapshot precommit_read has nothing to roll back on retry.
    let pre_commit_out: PreCommitOutput<Prof> = {
        let mut pending_backoff = std::time::Duration::from_millis(5);
        const MAX_PENDING_RETRIES: u32 = 8;
        let mut pending_attempt: u32 = 0;
        loop {
            // Per-attempt captures bundle. Every field is `O(1)` to
            // clone (Arc-internal or persistent data structure), so
            // the body's per-call `Arc::clone(&captures)` is cheap.
            let captures: Arc<PreCommitCaptures<Prof>> = Arc::new(PreCommitCaptures {
                app_store: app_store.clone(),
                stable_path: stable_path.clone(),
                processor_name: processor_name_owned.clone(),
                contained_target_state_paths: Arc::clone(&contained_target_state_paths),
                update_refusal: update_refusal.clone(),
                selector: selector.clone(),
                target_states_providers: target_states_providers.clone(),
                declared_target_states: Arc::clone(&declared_target_states),
            });

            // The eager `__cex` upsert (Phase 1) ran earlier from
            // `component.rs` via `eager_existence_upsert`, so this
            // drops straight into Phase 2.
            let output: Option<PreCommitOutput<Prof>> = app_store
                .precommit(&stable_path, move |wtxn, session| {
                    let c = Arc::clone(&captures);
                    Box::pin(async move {
                        let declared_paths_all: Vec<TargetStatePath> = {
                            let guard = c.declared_target_states.lock().await;
                            guard.keys().cloned().collect()
                        };
                        let reads = session
                            .precommit_read(
                                wtxn,
                                PrecommitReadPlan {
                                    self_path: c.stable_path.clone(),
                                },
                            )
                            .await?;

                        // Deserialize the existing tracking record once; the
                        // bytes stay alive in `existing_tracking_info_bytes`
                        // for the remainder of this attempt. Engine-side
                        // filter: only paths not already in self's tracking
                        // need a `__target` touch (per spec §4.1
                        // per-component exclusivity), so warm reprocess
                        // collapses to zero `__target` round-trips.
                        let existing_tracking_info_bytes = reads.existing_tracking_info;
                        let tracking_info: Option<db_schema::StablePathEntryTrackingInfo<'_>> =
                            existing_tracking_info_bytes
                                .as_deref()
                                .map(from_msgpack_slice)
                                .transpose()?;
                        let existing_paths: std::collections::HashSet<TargetStatePath> =
                            tracking_info
                                .as_ref()
                                .map(|info| {
                                    info.target_state_items
                                        .keys()
                                        .map(|k| k.target_state_path.clone())
                                        .collect()
                                })
                                .unwrap_or_default();
                        let paths_to_claim: Vec<TargetStatePath> = declared_paths_all
                            .iter()
                            .filter(|p| !existing_paths.contains(*p))
                            .cloned()
                            .collect();
                        let claims_new_paths = !paths_to_claim.is_empty();

                        let claim = session
                            .precommit_claim_targets(
                                wtxn,
                                PrecommitClaimTargetsPlan {
                                    self_path: c.stable_path.clone(),
                                    paths_to_claim,
                                },
                            )
                            .await?;

                        let outcome = pre_commit(
                            &c.app_store,
                            wtxn,
                            process_token,
                            &c.stable_path,
                            full_reprocess,
                            limited_by_selector,
                            &c.update_refusal,
                            c.selector.as_ref(),
                            c.processor_name.as_deref(),
                            &c.contained_target_state_paths,
                            &c.target_states_providers,
                            Arc::clone(&c.declared_target_states),
                            declared_paths_all,
                            tracking_info,
                            existing_tracking_info_bytes.as_deref(),
                            claims_new_paths,
                            claim.prior_owners,
                            claim.preempted_owner_states,
                        )
                        .await?;

                        Ok(match outcome {
                            PreCommitOutcome::Done { output, write_plan } => {
                                Some((write_plan, output))
                            }
                            PreCommitOutcome::PendingRetry => None,
                        })
                    })
                })
                .await?;

            match output {
                Some(output) => break output,
                None => {
                    // PendingRetry: AppStore contributed no writes. Back
                    // off, retry.
                    pending_attempt += 1;
                    if pending_attempt >= MAX_PENDING_RETRIES {
                        client_bail!(
                            "pre_commit gave up after {} retries waiting for concurrent ownership transfer at {}",
                            MAX_PENDING_RETRIES,
                            comp_ctx.stable_path(),
                        );
                    }
                    tokio::time::sleep(pending_backoff).await;
                    pending_backoff =
                        std::cmp::min(pending_backoff * 2, std::time::Duration::from_millis(200));
                }
            }
        }
    };

    // Pre-commit was the last reader of the declared target states: the
    // actions carry what the sinks need. Release them now instead of holding
    // every declared value through sink apply and commit, so each sink's
    // actions are the only copy left and go once it has applied them.
    drop(declared_target_states);

    if let Some(ref name) = pre_commit_out.processor_name_for_del {
        collect_processor_name_name_for_del(name);
    }
    let tracking = pre_commit_out.tracking;
    let touched_previous_states = pre_commit_out.previously_exists;
    #[allow(
        clippy::mutable_key_type,
        reason = "`TargetActionSinkKeeper` hashes and compares by `Arc` identity"
    )]
    let actions_by_sinks = pre_commit_out.actions_by_sinks;

    // Apply deferred provider-generation updates now that precommit
    // has committed — past this point no retry can roll back.
    // `set_provider_generation` is `OnceLock::set`, so calling it at
    // most once per successful submit is the invariant we preserve.
    for (child_provider, new_gen) in pre_commit_out.deferred_provider_generations {
        child_provider.set_provider_generation(new_gen)?;
    }

    // A preview plans its actions like a real submit and applies none of
    // them. It still readies the child providers from each sink's child
    // handler factory, so the components declaring child target states can
    // preview theirs, and commits into its run's handle, where the run's
    // later reads find the component committed as an update would leave it,
    // and nothing persists. The commit's Phase 5 GC runs as in an update: the
    // deletes of the child components this run no longer declares inherit
    // the preview's collector and store handle, so they plan their actions
    // into the preview too.
    // Whether the run applies its actions follows its store handle, as
    // whether it persists does: a run whose writes do not persist must not
    // apply its actions either, or LMDB would record states the targets no
    // longer have.
    if comp_ctx.app_store().write_scope() != WriteScope::Persisted {
        let Some(collector) = comp_ctx.preview_collector() else {
            cleanup_pending_token(comp_ctx, process_token).await;
            return Err(internal_error!(
                "a run that persists nothing reached submit without a preview collector"
            ));
        };
        let planned: Result<(Vec<_>, ChildDeletes)> = async {
            if let Some((child_provider, _)) = actions_by_sinks
                .values()
                .find_map(|input| input.pending_children.first())
            {
                client_bail!(
                    "the target action sink for {} does not support preview of child target \
                     states: build it with a child handler factory (`child_handler=` in Python, \
                     `from_async_fn_with_child_handler` in Rust)",
                    child_provider.display_name()
                );
            }
            // In an update's order: a factory that fails leaves the component
            // uncommitted, as it does an update, and a sibling claiming one of
            // these target states waits on the staged token as it would there
            // (where the window also spans the sinks' apply).
            let children = build_factory_children(comp_ctx, &actions_by_sinks).await?;
            let child_deletes = Committer::new(comp_ctx, target_states_providers)?
                .commit(child_existence, fn_memos, user_states, tracking)
                .await?;
            Ok((children, child_deletes))
        }
        .await;
        let (children, child_deletes) = match planned {
            Ok(planned) => planned,
            Err(e) => {
                cleanup_pending_token(comp_ctx, process_token).await;
                return Err(e);
            }
        };
        if let Some(ref mut registry) = built_target_states_providers {
            for (child_provider, handler) in children {
                child_provider.fulfill_handler(handler, registry)?;
            }
        }
        // The plan lists a component's actions in the order an update applies
        // them (up to the order among sinks that share a key; see
        // `sinks_in_apply_order`).
        collector.lock().unwrap().extend(
            sinks_in_apply_order(actions_by_sinks)
                .into_iter()
                .flat_map(|(_, input)| input.actions.into_iter().map(|(action, _)| action)),
        );
        return Ok(SubmitOutput {
            built_target_states_providers,
            touched_previous_states,
            child_deletes,
        });
    }

    // Sink apply. On failure we clear the stage marker so a
    // subsequent precommit doesn't see a stale token from this
    // attempt.
    let sink_result: Result<()> = async {
        // Before any action is applied, so a factory error fails the component
        // with nothing applied.
        pending_fulfillments.extend(build_factory_children(comp_ctx, &actions_by_sinks).await?);
        let host_runtime_ctx = comp_ctx.app_ctx().env().host_runtime_ctx();
        for (sink, input) in sinks_in_apply_order(actions_by_sinks) {
            // Connectors report what failed (`postgres: ...`), not which
            // target: name the target states here, once for every connector.
            sink.apply(
                host_runtime_ctx,
                Arc::clone(comp_ctx.host_ctx()),
                input.actions,
            )
            .await
            .with_context(|| {
                format!(
                    "failed to apply changes to target states under {}",
                    provider_names(input.providers.iter())
                )
            })?;
            for (child_provider, slot) in input.pending_children {
                let Some(handler) = slot.take()? else {
                    client_bail!(
                        "target action sink did not fulfill the child target slot for {}",
                        child_provider.display_name()
                    );
                };
                pending_fulfillments.push((child_provider, handler));
            }
        }
        Ok(())
    }
    .await;

    if let Err(e) = sink_result {
        cleanup_pending_token(comp_ctx, process_token).await;
        return Err(e);
    }

    // Commit. `AppStore::commit` is a normal trait method — no
    // session handoff needed.
    let committer = Committer::new(comp_ctx, target_states_providers)?;
    let child_deletes = match committer
        .commit(child_existence, fn_memos, user_states, tracking)
        .await
    {
        Ok(child_deletes) => child_deletes,
        Err(e) => {
            // The commit txn either committed or rolled back before
            // returning Err — either way the stage marker may still be
            // live, so clear it via the retry helper.
            cleanup_pending_token(comp_ctx, process_token).await;
            return Err(e);
        }
    };

    // Fulfill child handlers and register their attachment providers.
    // Done after commit so the immutable borrow on providers is released.
    if let Some(ref mut registry) = built_target_states_providers {
        for (child_provider, handler) in pending_fulfillments {
            child_provider.fulfill_handler(handler, registry)?;
        }
    }

    Ok(SubmitOutput {
        built_target_states_providers,
        touched_previous_states,
        child_deletes,
    })
}

/// Clear this component's `pending_process_token` field in the
/// tracking-info blob. Called when sink_apply or commit failed
/// between the successful precommit txn and a successful
/// `app_store.commit`.
///
/// Without this, the token the precommit wrote would deadlock any
/// future pre_commit in this process that touches an overlapping
/// path (live-token branch in the detection sub-pass).
///
/// Items the failed pre_commit modified retain their multi-state
/// shape on disk; the next pre_commit's main pass picks them up via
/// `prev_item.is_pending()` → force `prev_may_be_missing = true`, so
/// the sink-tracking divergence the failure may have caused gets
/// re-reconciled.
///
/// Each iteration calls
/// [`AppStoreTrait::clear_stage_marker`](crate::state_store::AppStoreTrait::clear_stage_marker).
/// Retried indefinitely with exponential backoff — every failure is
/// logged but the function does not return until the cleanup
/// succeeds. If the process exits while this is still retrying, the
/// next process picks up the leftover state via the same
/// `is_pending()` check.
async fn cleanup_pending_token<Prof: EngineProfile>(
    comp_ctx: &ComponentProcessorContext<Prof>,
    process_token: u128,
) {
    let app_store = comp_ctx.app_store().clone();
    let path = comp_ctx.stable_path().clone();
    let mut backoff = std::time::Duration::from_millis(10);
    loop {
        match app_store.clear_stage_marker(&path, process_token).await {
            Ok(()) => return,
            Err(e) => {
                error!(
                    "Failed to clean up pending stage token for {}: {:?}; will retry",
                    comp_ctx.stable_path(),
                    e
                );
                tokio::time::sleep(backoff).await;
                backoff = std::cmp::min(backoff * 2, std::time::Duration::from_secs(5));
            }
        }
    }
}

/// Store the component's memo, if it is memoized. A preview stores it in its
/// run's handle, where the run's later lookups find it and no later real
/// update does.
#[instrument(name = "post_submit_after_ready", skip_all)]
pub(crate) async fn post_submit_for_build<Prof: EngineProfile>(
    comp_ctx: &ComponentProcessorContext<Prof>,
    comp_memo: Option<(
        Fingerprint,
        &'_ Prof::FunctionData,
        &'_ MemoStatesPayload<Prof>,
    )>,
    logic_deps: &HashSet<Fingerprint>,
    target_provider_deps: &TargetProviderDeps,
    data_deps: &[DataDepRecord],
    open_children: &[StablePath],
) -> Result<()> {
    let Some((fp, ret, memo_states)) = comp_memo else {
        return Ok(());
    };

    let ret_bytes = ret.to_bytes()?;
    let memo_states_serialized = serialize_memo_values::<Prof>(&memo_states.positional)?;
    let context_memo_states_serialized =
        serialize_context_memo_states::<Prof>(&memo_states.by_context_fp)?;
    // Sorted for deterministic storage. Only reached when actually memoizing
    // (after the early return above), so non-memoized builds pay no sort.
    let mut logic_deps_sorted: Vec<Fingerprint> = logic_deps.iter().copied().collect();
    logic_deps_sorted.sort();
    let memo_info = db_schema::ComponentMemoizationInfo {
        processor_fp: fp,
        return_value: db_schema::MemoizedValue::Inlined(Cow::Borrowed(ret_bytes.as_ref())),
        logic_deps: logic_deps_sorted,
        // Already sorted — `TargetProviderDeps` is a `BTreeMap`.
        target_provider_deps: target_provider_deps
            .iter()
            .map(|(path, generation)| (path.clone(), generation.clone()))
            .collect(),
        memo_states: memo_states_serialized,
        context_memo_states: context_memo_states_serialized,
        data_deps: encode_data_deps(data_deps),
        has_open_descendants: !open_children.is_empty(),
        open_children: open_children.to_vec(),
    };
    let encoded = rmp_serde::to_vec_named(&memo_info)?;

    // Routes through the single-writer batcher so concurrent callers
    // coalesce into one underlying write txn.
    comp_ctx
        .app_store()
        .finalize_memoization(comp_ctx.stable_path(), &encoded)
        .await
}

pub(crate) async fn cleanup_tombstone<Prof: EngineProfile>(
    comp_ctx: &ComponentProcessorContext<Prof>,
) -> Result<()> {
    let Some(parent) = comp_ctx.component().parent() else {
        return Ok(());
    };
    let owner_path: StablePath = parent.stable_path().clone();
    let relative_path: StablePath = comp_ctx
        .stable_path()
        .as_ref()
        .strip_parent(owner_path.as_ref())?
        .into();
    // Routes through the single-writer batcher. Per-component
    // exclusivity rules out races on the same tombstone; GC's
    // eventual-consistency tolerates a missed sweep.
    comp_ctx
        .app_store()
        .cleanup_tombstone(&owner_path, &relative_path)
        .await
}

/// Eager existence upsert at the start of Build. Writes the component's own
/// `ChildExistence(self)` row into its parent and recursively ensures every
/// ancestor existence bit up to its parent component, in its own write transaction
/// (separate from submit/commit). Called once per Build invocation before
/// the user processor runs.
///
/// Maintains the invariant: a component's existence bit (and the full
/// ancestor chain) must exist in DB before any of its (or its descendants')
/// tracked state. See `internal_states.md` §3.1 / §3.3.
///
/// Routes through the single-writer batcher so concurrent
/// eager-upserts coalesce — opening our own `env.write_txn()` would
/// bypass the batcher and serialize every eager-upsert through heed's
/// writer mutex.
pub(crate) async fn eager_existence_upsert<Prof: EngineProfile>(
    comp_ctx: &ComponentProcessorContext<Prof>,
) -> Result<()> {
    let path = comp_ctx.stable_path();
    if path.is_empty() {
        return Ok(());
    }
    // The in-process parent has already had its own `ensure_existence_chain`
    // called before this child was mounted (per-component mount ordering),
    // so its `__cex` chain is in place and the walk stops there. Stopping
    // there also matters: if a delete has just removed the parent's row, a
    // child mounted by a cycle already past its check must not write the
    // parent back. The root app component has no parent — treat its empty
    // stable_path as the known parent.
    let known_parent_path = comp_ctx
        .component()
        .parent()
        .map(|p| p.stable_path().clone())
        .unwrap_or_else(StablePath::root);
    comp_ctx
        .app_store()
        .ensure_existence_chain(path, &known_parent_path)
        .await
}

/// Whether a live component's cycle may run, checked in place of
/// [`eager_existence_upsert`]: its existence entry, written when it was
/// mounted, still marks a component. A delete removes the entry (or keeps it as
/// a directory) before its own run, which waits for the cycle's permit, so a
/// cycle that finds it gone stops instead of writing it back, and one that
/// still finds it commits before the delete runs.
pub(crate) async fn live_cycle_component_is_mounted<Prof: EngineProfile>(
    comp_ctx: &ComponentProcessorContext<Prof>,
) -> Result<bool> {
    let Some((parent_path, key)) = comp_ctx.stable_path().as_ref().split_parent() else {
        return Ok(true);
    };
    Ok(matches!(
        comp_ctx
            .app_store()
            .read_path_node_type(parent_path, key)
            .await?,
        Some(db_schema::StablePathNodeType::Component)
    ))
}

/// Walk every entry in the function-memo cache and produce the set of
/// target-state paths protected from GC because they are referenced
/// (directly or transitively) by an already-stored memo.
///
/// All reads are in-memory; the cache was eagerly prefetched at the start
/// of build mode. Untouched entries remain in `Stored(_)` state and get
/// deleted at flush time; entries that are reachable as transitive deps
/// of an already-stored memo are decoded in place so flush keeps them.
fn finalize_fn_call_memoization<Prof: EngineProfile>(
    comp_ctx: &ComponentProcessorContext<Prof>,
    cache: &FnMemoCache<Prof>,
) -> Result<HashSet<TargetStatePath>> {
    let env = comp_ctx.app_ctx().env();
    let mut contained_target_state_paths: HashSet<TargetStatePath> = HashSet::new();
    let mut visited: HashSet<Fingerprint> = HashSet::new();
    let mut deps_to_walk: VecDeque<Fingerprint> = VecDeque::new();

    // First pass: every Ready(Some) entry with `reused=true` (a cache hit,
    // whether or not its memo states were refreshed) contributes its target
    // states and seeds the dep walk. `reused=false` entries were just executed
    // this run; their target states are in the regular declared_target_states
    // pipeline, not "contained".
    for (fp, lock) in cache.iter() {
        let guard = lock
            .try_read()
            .map_err(|_| internal_error!("fn call memo entry is locked during finalize"))?;
        if let FnCallMemoEntry::Ready(Some(memo)) = &*guard
            && memo.reused
        {
            visited.insert(*fp);
            contained_target_state_paths.extend(memo.target_state_paths.iter().cloned());
            for dep_fp in memo.dependency_memo_entries.iter() {
                if visited.insert(*dep_fp) {
                    deps_to_walk.push_back(*dep_fp);
                }
            }
        }
    }

    // Transitive dep walk: decode-on-access `Stored` entries so flush keeps
    // them, and collect their target states. Entries already `Ready` skip
    // straight to the field read.
    while let Some(fp) = deps_to_walk.pop_front() {
        let Some(lock) = cache.get(fp) else {
            continue;
        };
        let mut guard = lock
            .try_write()
            .map_err(|_| internal_error!("fn call memo entry is locked during finalize"))?;
        if matches!(&*guard, FnCallMemoEntry::Stored(_)) {
            decode_stored_entry::<Prof>(&mut guard, env)?;
        }
        if let FnCallMemoEntry::Ready(Some(memo)) = &*guard {
            contained_target_state_paths.extend(memo.target_state_paths.iter().cloned());
            for dep_fp in memo.dependency_memo_entries.iter() {
                if visited.insert(*dep_fp) {
                    deps_to_walk.push_back(*dep_fp);
                }
            }
        }
    }
    Ok(contained_target_state_paths)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn path(name: &str, parent: Option<&TargetStatePath>) -> TargetStatePath {
        TargetStatePath::new(Fingerprint::from(name).unwrap(), parent)
    }

    fn key(path: &TargetStatePath, provider_id: Option<u64>) -> TargetStatePathWithProviderId {
        TargetStatePathWithProviderId {
            target_state_path: path.clone(),
            provider_id,
        }
    }

    fn owner(keys: &[TargetStatePathWithProviderId]) -> PreemptedOwner<'static> {
        let mut tracking = db_schema::StablePathEntryTrackingInfo::new(Cow::Borrowed("owner"));
        tracking.version = 93;
        tracking.pending_process_token = Some(123);
        for key in keys {
            let item = db_schema::TargetStateInfoItem {
                key: Cow::Borrowed(b"key"),
                states: vec![(
                    91,
                    db_schema::TargetStateInfoItemState::Existing(Cow::Borrowed(b"value")),
                )],
                provider_schema_version: 7,
                provider_generation: None,
            };
            tracking.target_state_items.insert(key.clone(), item);
        }
        PreemptedOwner {
            tracking,
            modified: false,
        }
    }

    #[test]
    fn take_item_drops_the_other_generations_of_its_path_only() {
        let moved = path("moved", None);
        let child = path("child", Some(&moved));
        let kept = path("kept", None);
        let mut owner = owner(&[
            key(&moved, None),
            key(&moved, Some(4)),
            key(&moved, Some(u64::MAX)),
            key(&child, None),
            key(&kept, Some(4)),
        ]);

        let taken = owner.take_item(&key(&moved, Some(4))).unwrap();

        assert_eq!(taken.states.len(), 1);
        assert_eq!(taken.states[0].0, 0);
        assert_eq!(taken.states[0].1.as_ref(), Some(b"value".as_slice()));
        assert_eq!(taken.provider_schema_version, 7);
        assert!(owner.modified);
        let items = &owner.tracking.target_state_items;
        assert_eq!(items.len(), 2);
        assert!(items.contains_key(&key(&child, None)));
        assert!(items.contains_key(&key(&kept, Some(4))));
        assert_eq!(owner.tracking.version, 93);
        assert_eq!(owner.tracking.pending_process_token, Some(123));
    }

    #[test]
    fn take_item_drops_stale_generations_when_the_current_one_is_absent() {
        let moved = path("moved", None);
        let mut owner = owner(&[key(&moved, Some(9))]);

        assert!(owner.take_item(&key(&moved, Some(10))).is_none());

        assert!(owner.modified);
        assert!(owner.tracking.target_state_items.is_empty());
    }

    #[test]
    fn take_item_of_an_untracked_path_leaves_the_owner_unmodified() {
        let kept = path("kept", None);
        let mut owner = owner(&[key(&kept, Some(4))]);

        assert!(
            owner
                .take_item(&key(&path("missing", None), None))
                .is_none()
        );

        assert!(!owner.modified);
        assert_eq!(owner.tracking.target_state_items.len(), 1);
    }
}
