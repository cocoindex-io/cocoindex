//! Per-app handle within a [`Storage`](super::Storage).
//!
//! An `AppStore` is a cheap-clone token that carries the per-app heed
//! `Database` plus a clone of the parent `Env` so standalone read
//! methods can open their own `RoTxn` (with `MDB_READERS_FULL` retry)
//! without the caller having to manage the transaction.
//!
//! Read methods come in two flavors:
//!
//! * **`*_in_txn(wtxn, ...)`** — reads inside a write transaction; see
//!   uncommitted writes in the same txn. Used by `pre_commit` and
//!   friends inside `run_txn` bodies.
//! * **Standalone `read_*(...)` / `list_*(...)`** — open their own snapshot
//!   internally. Used by callers that aren't inside a write txn (memo
//!   lookups, GC sweeps, inspection).
//!
//! Only operations actually invoked from both contexts in production
//! expose both shapes (today: just `read_component_memo`). Methods
//! invoked from one context only get only the corresponding flavor.
//!
//! All I/O methods are `async fn`. LMDB is synchronous internally — the
//! returned futures never yield except where the standalone reader's
//! `MDB_READERS_FULL` retry pauses — but the async signature
//! future-proofs the API.

use futures::future::BoxFuture;

use cocoindex_utils::deser::from_msgpack_slice;
use cocoindex_utils::fingerprint::Fingerprint;

use crate::prelude::*;
use crate::state::db_schema::{
    ChildExistenceInfo, DbEntryKey, FunctionMemoizationEntry, IdSequencerInfo, StablePathEntryKey,
    StablePathNodeType, StateKind, TargetStateOwnerInfo,
};
use crate::state::stable_path::{StableKey, StablePath, StablePathRef};
use crate::state::target_state_path::TargetStatePath;
use crate::state_store::txn::{Db, Overlay, ReadTxn, WriteTxn};

/// Per-app handle within a `Storage`. Carries the app's [`Db`] and a clone
/// of the parent `Storage`, which owns the env (so standalone read methods
/// can open their own `RoTxn` without the caller having to do so) and
/// whose single-writer batcher the session backend routes writes through
/// (bypassing it would serialize every per-session write through heed's
/// writer mutex with no amortization).
///
/// A handle may carry an [`Overlay`]: the writes of a run that persists
/// nothing. [`Self::discarding_writes`] derives such a handle; the engine
/// hands one to a preview run, so no write path has to check for a preview
/// itself, and the run still reads its own writes back.
#[derive(Clone)]
pub struct AppStore {
    pub(crate) db: Db,
    pub(crate) storage: super::storage::Storage,
    overlay: Option<Arc<Overlay>>,
}

/// Where a handle's writes land, as later handles see them: in LMDB, which
/// every handle reads, or in one run's overlay (by its id), which only that
/// run's handles read.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum WriteScope {
    Persisted,
    Run(u64),
}

/// The first id a run that persists nothing reserves. Persisting runs count
/// up from 1 and never come near it, so an id such a run hands out (a fresh
/// child-provider generation, say) is in no tracking record, now or later.
pub(crate) const FIRST_ID_OF_A_RUN_THAT_PERSISTS_NOTHING: u64 = 1 << 63;

impl AppStore {
    pub(crate) fn new(db: Db, storage: super::storage::Storage) -> Self {
        Self {
            db,
            storage,
            overlay: None,
        }
    }

    /// A handle to the same store for a run that persists nothing. Every
    /// body and read through the handle, or through a clone of it, sees the
    /// store under the run's own writes, kept in an in-memory overlay that
    /// goes with the handle; LMDB never sees them, and nothing waits for the
    /// single-writer batcher. The handle is what makes a preview write
    /// nothing while planning as a real update would. On a handle that
    /// already persists nothing, a clone: the run keeps its writes.
    pub(crate) fn discarding_writes(&self) -> Self {
        Self {
            db: self.db.clone(),
            storage: self.storage.clone(),
            overlay: Some(
                self.overlay
                    .clone()
                    .unwrap_or_else(|| Arc::new(Overlay::new(&self.db))),
            ),
        }
    }

    /// Where this handle's writes land.
    pub(crate) fn write_scope(&self) -> WriteScope {
        match &self.overlay {
            None => WriteScope::Persisted,
            Some(overlay) => WriteScope::Run(overlay.id()),
        }
    }

    /// A clone of the parent env, for tests that open LMDB transactions
    /// directly. Panics if the storage is closed or a resize is pending.
    #[cfg(test)]
    pub(crate) fn env(&self) -> super::txn::Env {
        let slot = self.storage.txn_coordinator();
        let guard = slot.try_read().expect("coordinator is free");
        super::txn::opened_env(&guard).unwrap().clone()
    }

    /// The app's database, for reads and writes inside a txn and, through
    /// [`Db::raw`], for cursor-iteration code that walks the committed store.
    pub(crate) fn db(&self) -> &Db {
        &self.db
    }

    /// Run `body` inside a write txn. On a persisting handle the body joins
    /// the single-writer batcher (see [`super::Storage::run_txn`] for the
    /// contract: concurrent callers coalesce into one underlying
    /// `heed::RwTxn`, bodies within a batch are awaited sequentially, and a
    /// body may run more than once); on a discarding handle it runs once
    /// against a read snapshot under the run's overlay (see
    /// [`super::Storage::run_discarding`]). Every write to this app's data
    /// goes through here so it lands where the handle says and, when it
    /// persists, participates in `MDB_MAP_FULL` auto-resize; bypassing the
    /// batcher would serialize each call through heed's writer mutex with no
    /// amortization.
    pub async fn run_txn<T, F>(&self, body: F) -> Result<T>
    where
        T: Send + 'static,
        F: for<'a, 'env> Fn(&'a mut WriteTxn<'env>) -> BoxFuture<'a, Result<T>>
            + Send
            + Sync
            + 'static,
    {
        match &self.overlay {
            None => self.storage.run_txn(body).await,
            Some(overlay) => self.storage.run_discarding(overlay.clone(), body).await,
        }
    }

    /// Open a fresh read snapshot, seeing the run's writes as of now if this
    /// handle has an overlay. Used by the standalone read methods and by the
    /// streaming inspection iter. See [`super::Storage::read_txn`].
    pub async fn read_txn(&self) -> Result<ReadTxn> {
        self.storage.read_txn(self.overlay.as_deref()).await
    }
}

// --- Key encoding helpers (internal) -------------------------------------

fn key_tracking_info(path: &StablePath) -> Result<Vec<u8>> {
    DbEntryKey::StablePath(path.clone(), StablePathEntryKey::TrackingInfo).encode()
}

fn key_component_memo(path: &StablePath) -> Result<Vec<u8>> {
    DbEntryKey::StablePath(path.clone(), StablePathEntryKey::ComponentMemoization).encode()
}

fn key_fn_memo(path: &StablePath, fp: Fingerprint) -> Result<Vec<u8>> {
    DbEntryKey::StablePath(path.clone(), StablePathEntryKey::FunctionMemoization(fp)).encode()
}

fn key_fn_memo_prefix(path: &StablePath) -> Result<Vec<u8>> {
    DbEntryKey::StablePath(path.clone(), StablePathEntryKey::FunctionMemoizationPrefix).encode()
}

fn key_child_existence(parent: &StablePath, child_key: &StableKey) -> Result<Vec<u8>> {
    DbEntryKey::StablePath(
        parent.clone(),
        StablePathEntryKey::ChildExistence(child_key.clone()),
    )
    .encode()
}

fn key_child_existence_prefix(parent: &StablePath) -> Result<Vec<u8>> {
    DbEntryKey::StablePath(parent.clone(), StablePathEntryKey::ChildExistencePrefix).encode()
}

fn key_tombstone(parent: &StablePath, relative_path: &StablePath) -> Result<Vec<u8>> {
    DbEntryKey::StablePath(
        parent.clone(),
        StablePathEntryKey::ChildComponentTombstone(relative_path.clone()),
    )
    .encode()
}

fn key_tombstone_prefix(parent: &StablePath) -> Result<Vec<u8>> {
    DbEntryKey::StablePath(
        parent.clone(),
        StablePathEntryKey::ChildComponentTombstonePrefix,
    )
    .encode()
}

fn key_target_state_owner(path: &TargetStatePath) -> Result<Vec<u8>> {
    DbEntryKey::TargetState(path.clone()).encode()
}

fn key_target_segment_name(fp: Fingerprint) -> Result<Vec<u8>> {
    DbEntryKey::TargetSegmentName(fp).encode()
}

fn key_id_sequencer(key: &StableKey) -> Result<Vec<u8>> {
    DbEntryKey::IdSequencer(key.clone()).encode()
}

fn key_user_state(path: &StablePath, kind: StateKind, user_key: &StableKey) -> Result<Vec<u8>> {
    DbEntryKey::StablePath(
        path.clone(),
        StablePathEntryKey::UserState(kind, user_key.clone()),
    )
    .encode()
}

fn key_user_state_prefix(path: &StablePath, kind: StateKind) -> Result<Vec<u8>> {
    DbEntryKey::StablePath(path.clone(), StablePathEntryKey::UserStatePrefix(kind)).encode()
}

// --- Tracking info -------------------------------------------------------

impl AppStore {
    /// Read raw tracking-info bytes inside an open write txn. Returns
    /// owned bytes (`Vec<u8>`) so the caller can deserialize from a
    /// local buffer and avoid keeping the txn borrowed for the
    /// deserialized struct's lifetime. Callers typically then do
    /// `from_msgpack_slice::<StablePathEntryTrackingInfo>(&bytes)`.
    pub async fn read_tracking_info_in_txn(
        &self,
        txn: &mut WriteTxn<'_>,
        path: &StablePath,
    ) -> Result<Option<Vec<u8>>> {
        let key = key_tracking_info(path)?;
        Ok(txn.get(self.db(), &key)?.map(<[u8]>::to_vec))
    }

    /// Standalone snapshot read of raw tracking-info bytes — no
    /// caller-managed txn. Engine `Committer` uses this to fetch the
    /// post-pre_commit tracking_info for prune+converge, then hands
    /// the new bytes to [`AppStoreTrait::commit`](super::AppStoreTrait::commit)
    /// via the plan.
    pub async fn read_tracking_info(&self, path: &StablePath) -> Result<Option<Vec<u8>>> {
        let rtxn = self.read_txn().await?;
        let key = key_tracking_info(path)?;
        Ok(rtxn.get(self.db(), &key)?.map(<[u8]>::to_vec))
    }

    /// Write pre-serialized tracking info. Callers serialize externally so
    /// the txn can be re-borrowed mutably after the read-modify-write
    /// pattern used in `pre_commit` (the deserialized `tracking_info`
    /// borrows from the write txn and must be released before writing back).
    pub async fn write_tracking_info_raw(
        &self,
        txn: &mut WriteTxn<'_>,
        path: &StablePath,
        encoded: &[u8],
    ) -> Result<()> {
        let key = key_tracking_info(path)?;
        txn.put(self.db(), &key, encoded)?;
        Ok(())
    }

    pub async fn delete_tracking_info(
        &self,
        txn: &mut WriteTxn<'_>,
        path: &StablePath,
    ) -> Result<()> {
        let key = key_tracking_info(path)?;
        txn.delete(self.db(), &key)?;
        Ok(())
    }

    /// Cleanup primitive: read the blob, clear `pending_process_token`
    /// iff it equals `self_token`, write back. Routed through the
    /// single-writer batcher so the write participates in `MDB_MAP_FULL`
    /// auto-resize and whole-transaction retry. Idempotent.
    pub async fn clear_staged_tracking(&self, path: &StablePath, self_token: u128) -> Result<()> {
        let app_store = self.clone();
        let path = path.clone();
        self.run_txn(move |wtxn| {
            let app_store = app_store.clone();
            let path = path.clone();
            Box::pin(async move {
                let key = key_tracking_info(&path)?;
                let Some(bytes) = wtxn.get(app_store.db(), &key)? else {
                    return Ok(());
                };
                let mut info: crate::state::db_schema::StablePathEntryTrackingInfo<'_> =
                    cocoindex_utils::deser::from_msgpack_slice(bytes)?;
                if info.pending_process_token != Some(self_token) {
                    return Ok(());
                }
                info.pending_process_token = None;
                let new_bytes = rmp_serde::to_vec_named(&info)?;
                wtxn.put(app_store.db(), &key, &new_bytes)?;
                Ok(())
            })
        })
        .await
    }

    /// Standalone Phase 5 sweep: delete one tombstone. Routed through
    /// the single-writer batcher so concurrent callers coalesce into
    /// one underlying write txn (opening `env.write_txn()` here would
    /// serialize every per-component sweep through heed's writer mutex
    /// with no amortization). Idempotent — `delete` on a missing key
    /// is a no-op for heed.
    pub async fn cleanup_tombstone_standalone(
        &self,
        parent: &StablePath,
        relative: &StablePath,
    ) -> Result<()> {
        let app_store = self.clone();
        let parent = parent.clone();
        let relative = relative.clone();
        self.run_txn(move |wtxn| {
            let app_store = app_store.clone();
            let parent = parent.clone();
            let relative = relative.clone();
            Box::pin(async move { app_store.delete_tombstone(wtxn, &parent, &relative).await })
        })
        .await
    }

    /// Standalone existence-chain upsert. Writes the leaf
    /// `__cex(parent_of_leaf, leaf_key, Component)` row; missing
    /// ancestor `Directory` rows are filled in by
    /// [`Self::ensure_path_node_type`]'s recursion, which stops at the
    /// first existing row or at `known_parent_path`.
    ///
    /// Routed through the single-writer batcher (see
    /// [`Self::cleanup_tombstone_standalone`] for the rationale).
    pub async fn ensure_existence_chain(
        &self,
        path: &StablePath,
        known_parent_path: &StablePath,
    ) -> Result<()> {
        let Some((_, _)) = path.as_ref().split_parent() else {
            return Ok(());
        };
        let app_store = self.clone();
        let path = path.clone();
        let known_parent_path = known_parent_path.clone();
        self.run_txn(move |wtxn| {
            let app_store = app_store.clone();
            let path = path.clone();
            let known_parent_path = known_parent_path.clone();
            Box::pin(async move {
                let Some((parent, key)) = path.as_ref().split_parent() else {
                    return Ok(());
                };
                let parent_owned: StablePath = parent.into();
                app_store
                    .ensure_path_node_type(
                        wtxn,
                        parent_owned.as_ref(),
                        key,
                        StablePathNodeType::Component,
                        &known_parent_path,
                    )
                    .await
            })
        })
        .await
    }

    /// Standalone Phase 6: upsert the component memo. Routed through
    /// the single-writer batcher (see [`Self::cleanup_tombstone_standalone`]
    /// for the rationale).
    pub async fn finalize_memoization_standalone(
        &self,
        component_path: &StablePath,
        encoded: &[u8],
    ) -> Result<()> {
        let app_store = self.clone();
        let path = component_path.clone();
        let encoded = encoded.to_vec();
        self.run_txn(move |wtxn| {
            let app_store = app_store.clone();
            let path = path.clone();
            let encoded = encoded.clone();
            Box::pin(async move {
                app_store
                    .write_component_memo_raw(wtxn, &path, &encoded)
                    .await
            })
        })
        .await
    }

    /// Delete the component-memo row outside a caller-supplied txn.
    /// Routed through the single-writer batcher so concurrent
    /// callers coalesce into one underlying write txn (the same
    /// invariant the LMDB precommit/commit phases rely on; opening
    /// `env.write_txn()` here would serialize every Delete-mode
    /// preflight through heed's writer mutex with no amortization).
    pub async fn delete_component_memo(&self, path: &StablePath) -> Result<()> {
        let app_store = self.clone();
        let path = path.clone();
        self.run_txn(move |wtxn| {
            let app_store = app_store.clone();
            let path = path.clone();
            Box::pin(async move { app_store.delete_component_memo_in_txn(wtxn, &path).await })
        })
        .await
    }

    /// Standalone snapshot read of the `(parent_path, key)` node type.
    pub async fn read_path_node_type(
        &self,
        parent_path: StablePathRef<'_>,
        key: &StableKey,
    ) -> Result<Option<StablePathNodeType>> {
        let rtxn = self.read_txn().await?;
        let parent_owned: StablePath = parent_path.into();
        let cex_key = key_child_existence(&parent_owned, key)?;
        let Some(bytes) = rtxn.get(self.db(), &cex_key)? else {
            return Ok(None);
        };
        let info: ChildExistenceInfo = from_msgpack_slice(bytes)?;
        Ok(Some(info.node_type))
    }
}

// --- Component memoization -----------------------------------------------

impl AppStore {
    /// Read raw component-memo bytes inside an open write txn. Sees
    /// uncommitted writes in the same txn. Used by the engine's memo
    /// invalidation path.
    pub async fn read_component_memo_in_txn(
        &self,
        txn: &mut WriteTxn<'_>,
        path: &StablePath,
    ) -> Result<Option<Vec<u8>>> {
        let key = key_component_memo(path)?;
        Ok(txn.get(self.db(), &key)?.map(<[u8]>::to_vec))
    }

    /// Read raw component-memo bytes from a fresh snapshot. Used by the
    /// memoization-check fast path outside `run_txn`.
    pub async fn read_component_memo(&self, path: &StablePath) -> Result<Option<Vec<u8>>> {
        let rtxn = self.read_txn().await?;
        let key = key_component_memo(path)?;
        Ok(rtxn.get(self.db(), &key)?.map(<[u8]>::to_vec))
    }

    /// Write a pre-serialized component memo. Callers serialize externally
    /// for the read-modify-write pattern (see `update_component_memo_states`
    /// in engine code).
    pub async fn write_component_memo_raw(
        &self,
        txn: &mut WriteTxn<'_>,
        path: &StablePath,
        encoded: &[u8],
    ) -> Result<()> {
        let key = key_component_memo(path)?;
        txn.put(self.db(), &key, encoded)?;
        Ok(())
    }

    pub async fn delete_component_memo_in_txn(
        &self,
        txn: &mut WriteTxn<'_>,
        path: &StablePath,
    ) -> Result<()> {
        let key = key_component_memo(path)?;
        txn.delete(self.db(), &key)?;
        Ok(())
    }
}

// --- Function memoization ------------------------------------------------

impl AppStore {
    pub async fn write_fn_memo(
        &self,
        txn: &mut WriteTxn<'_>,
        path: &StablePath,
        fp: Fingerprint,
        entry: &FunctionMemoizationEntry<'_>,
    ) -> Result<()> {
        let value = rmp_serde::to_vec_named(entry)?;
        self.write_fn_memo_raw(txn, path, fp, &value).await
    }

    /// Store a pre-serialized function memo. A run that persists nothing
    /// keeps none of its own (see [`WriteTxn::put_or_forget`]): memo values
    /// can be large (embeddings, model outputs). A later run of the same
    /// component in that run reads the memo the store holds, if any, and
    /// validates it as an update would; it recomputes only what it misses.
    pub async fn write_fn_memo_raw(
        &self,
        txn: &mut WriteTxn<'_>,
        path: &StablePath,
        fp: Fingerprint,
        encoded: &[u8],
    ) -> Result<()> {
        let key = key_fn_memo(path, fp)?;
        txn.put_or_forget(self.db(), &key, encoded)?;
        Ok(())
    }

    pub async fn delete_fn_memo(
        &self,
        txn: &mut WriteTxn<'_>,
        path: &StablePath,
        fp: Fingerprint,
    ) -> Result<()> {
        let key = key_fn_memo(path, fp)?;
        txn.delete(self.db(), &key)?;
        Ok(())
    }

    /// Prefix-delete every function memo under `path`. Used when the cache
    /// was not populated (full_reprocess, delete mode) — see
    /// `FnMemoCache::into_flush_plan`.
    pub async fn delete_all_fn_memos(
        &self,
        txn: &mut WriteTxn<'_>,
        path: &StablePath,
    ) -> Result<()> {
        let prefix = key_fn_memo_prefix(path)?;
        txn.delete_prefix(self.db(), &prefix)?;
        Ok(())
    }
}

// --- Child existence -----------------------------------------------------

impl AppStore {
    pub async fn read_child_existence_in_txn(
        &self,
        txn: &mut WriteTxn<'_>,
        parent: &StablePath,
        child_key: &StableKey,
    ) -> Result<Option<ChildExistenceInfo>> {
        let key = key_child_existence(parent, child_key)?;
        let data = txn.get(self.db(), &key)?;
        data.map(from_msgpack_slice).transpose().map_err(Into::into)
    }

    pub async fn write_child_existence(
        &self,
        txn: &mut WriteTxn<'_>,
        parent: &StablePath,
        child_key: &StableKey,
        info: &ChildExistenceInfo,
    ) -> Result<()> {
        let key = key_child_existence(parent, child_key)?;
        let value = rmp_serde::to_vec_named(info)?;
        txn.put(self.db(), &key, &value)?;
        Ok(())
    }

    pub async fn delete_child_existence(
        &self,
        txn: &mut WriteTxn<'_>,
        parent: &StablePath,
        child_key: &StableKey,
    ) -> Result<()> {
        let key = key_child_existence(parent, child_key)?;
        txn.delete(self.db(), &key)?;
        Ok(())
    }

    /// All child-existence entries for `parent`, in sorted-key order (which
    /// matches `BTreeMap<StableKey, _>` iteration order because the on-disk
    /// encoding via `storekey` is order-preserving). Used by
    /// `Committer::update_existence` for the sorted-merge against the
    /// in-memory declared children.
    pub async fn list_child_existence_in_txn(
        &self,
        txn: &mut WriteTxn<'_>,
        parent: &StablePath,
    ) -> Result<Vec<(StableKey, ChildExistenceInfo)>> {
        let prefix = key_child_existence_prefix(parent)?;
        let mut out = Vec::new();
        txn.for_each_prefix(self.db(), &prefix, |raw_key, raw_value| {
            let stable_key: StableKey = storekey::decode(raw_key[prefix.len()..].as_ref())?;
            let info: ChildExistenceInfo = from_msgpack_slice(raw_value)?;
            out.push((stable_key, info));
            Ok(())
        })?;
        Ok(out)
    }
}

// --- Tombstones ----------------------------------------------------------

impl AppStore {
    pub async fn write_tombstone(
        &self,
        txn: &mut WriteTxn<'_>,
        parent: &StablePath,
        relative_path: &StablePath,
    ) -> Result<()> {
        let key = key_tombstone(parent, relative_path)?;
        txn.put(self.db(), &key, &[])?;
        Ok(())
    }

    pub async fn delete_tombstone(
        &self,
        txn: &mut WriteTxn<'_>,
        parent: &StablePath,
        relative_path: &StablePath,
    ) -> Result<()> {
        let key = key_tombstone(parent, relative_path)?;
        txn.delete(self.db(), &key)?;
        Ok(())
    }

    /// Relative paths of all tombstones for `parent`, from a fresh
    /// snapshot. Used by `Committer::launch_child_component_gc` to find
    /// which children need GC.
    pub async fn list_tombstones(&self, parent: &StablePath) -> Result<Vec<StablePath>> {
        let rtxn = self.read_txn().await?;
        let prefix = key_tombstone_prefix(parent)?;
        let mut out = Vec::new();
        rtxn.for_each_prefix(self.db(), &prefix, |raw_key, _| {
            let relative: StablePath = storekey::decode(raw_key[prefix.len()..].as_ref())?;
            out.push(relative);
            Ok(())
        })?;
        Ok(out)
    }

    /// Atomic existence-removal + tombstone-write, matching the contract of
    /// `LiveComponentController::delete`'s synchronous step.
    pub async fn remove_child_with_tombstone(
        &self,
        txn: &mut WriteTxn<'_>,
        parent: &StablePath,
        child_key: &StableKey,
        owner_path: &StablePath,
        relative_child: &StablePath,
    ) -> Result<()> {
        self.delete_child_existence(txn, parent, child_key).await?;
        self.write_tombstone(txn, owner_path, relative_child)
            .await?;
        Ok(())
    }
}

// --- Inverted target-state owner index -----------------------------------

impl AppStore {
    pub async fn read_target_state_owner_in_txn(
        &self,
        txn: &mut WriteTxn<'_>,
        path: &TargetStatePath,
    ) -> Result<Option<TargetStateOwnerInfo>> {
        let key = key_target_state_owner(path)?;
        let data = txn.get(self.db(), &key)?;
        data.map(from_msgpack_slice).transpose().map_err(Into::into)
    }

    pub async fn upsert_target_state_owner(
        &self,
        txn: &mut WriteTxn<'_>,
        path: &TargetStatePath,
        owner: &StablePath,
    ) -> Result<()> {
        let key = key_target_state_owner(path)?;
        let value = rmp_serde::to_vec_named(&TargetStateOwnerInfo {
            component_path: owner.clone(),
        })?;
        txn.put(self.db(), &key, &value)?;
        Ok(())
    }

    /// Whether a target state strictly below `container` has an owner for
    /// which `pred` holds. Owner rows of a container's descendants are
    /// adjacent: their keys extend the container's own key, short of the
    /// final terminator byte of its path.
    pub async fn any_owner_below_in_txn(
        &self,
        txn: &mut WriteTxn<'_>,
        container: &TargetStatePath,
        mut pred: impl FnMut(&StablePath) -> bool,
    ) -> Result<bool> {
        let own_key = key_target_state_owner(container)?;
        let prefix = &own_key[..own_key.len() - 1];
        let mut found = false;
        txn.for_each_prefix(self.db(), prefix, |raw_key, raw_value| {
            if !found && raw_key != own_key.as_slice() {
                let info: TargetStateOwnerInfo = from_msgpack_slice(raw_value)?;
                found = pred(&info.component_path);
            }
            Ok(())
        })?;
        Ok(found)
    }

    pub async fn delete_target_state_owner(
        &self,
        txn: &mut WriteTxn<'_>,
        path: &TargetStatePath,
    ) -> Result<()> {
        let key = key_target_state_owner(path)?;
        txn.delete(self.db(), &key)?;
        Ok(())
    }

    /// Persist the readable name for one target-state path segment, keyed by
    /// the lone segment fingerprint. Write-once: an existing entry is left
    /// untouched (the fingerprint is a pure function of the key, so any
    /// existing value is already correct).
    pub async fn write_target_segment_name_if_missing(
        &self,
        txn: &mut WriteTxn<'_>,
        fp: Fingerprint,
        segment_key: &StableKey,
    ) -> Result<()> {
        let key = key_target_segment_name(fp)?;
        if txn.get(self.db(), &key)?.is_some() {
            return Ok(());
        }
        let value = rmp_serde::to_vec_named(segment_key)?;
        txn.put(self.db(), &key, &value)?;
        Ok(())
    }

    /// Delete every persisted target-segment-name entry. Benchmark support
    /// only: lets the read-path benches measure resolution against stores
    /// written before segment names existed (the fallback-miss shape).
    #[cfg(feature = "bench-support")]
    pub async fn delete_all_target_segment_names(&self, txn: &mut WriteTxn<'_>) -> Result<()> {
        let prefix = DbEntryKey::TargetSegmentNamePrefix.encode()?;
        txn.delete_prefix(self.db(), &prefix)?;
        Ok(())
    }
}

// --- ID sequencer --------------------------------------------------------

impl AppStore {
    // `&mut` although it only reads: a `&WriteTxn` held across the await
    // would need `RwTxn: Sync`, which heed does not provide.
    async fn peek_id_sequence_in_txn(
        &self,
        txn: &mut WriteTxn<'_>,
        key: &StableKey,
    ) -> Result<Option<u64>> {
        let db_key = key_id_sequencer(key)?;
        txn.get(self.db(), &db_key)?
            .map(|bytes| Ok(from_msgpack_slice::<IdSequencerInfo>(bytes)?.next_id))
            .transpose()
    }

    async fn write_id_sequence(
        &self,
        txn: &mut WriteTxn<'_>,
        key: &StableKey,
        next_id: u64,
    ) -> Result<()> {
        let db_key = key_id_sequencer(key)?;
        let info = IdSequencerInfo { next_id };
        let value = rmp_serde::to_vec_named(&info)?;
        txn.put(self.db(), &db_key, &value)?;
        Ok(())
    }

    /// Atomically reserve `count` consecutive IDs starting from the next
    /// available ID. Returns the first reserved ID. IDs start at 1
    /// (0 is reserved). A run that persists nothing reserves in its own
    /// range, from [`FIRST_ID_OF_A_RUN_THAT_PERSISTS_NOTHING`]: its counter
    /// lives in its overlay, past any counter LMDB holds, so its ids are
    /// distinct across the run and never an id a persisting run reserves.
    pub async fn reserve_id_range_in_txn(
        &self,
        txn: &mut WriteTxn<'_>,
        key: &StableKey,
        count: u64,
    ) -> Result<u64> {
        // A run that persists nothing reserves past every id a persisting
        // run will reach, so the two never hand out the same id.
        let first_id = if txn.persists() {
            1
        } else {
            FIRST_ID_OF_A_RUN_THAT_PERSISTS_NOTHING
        };
        let current_next_id = self
            .peek_id_sequence_in_txn(&mut *txn, key)
            .await?
            .unwrap_or(1)
            .max(first_id);
        self.write_id_sequence(txn, key, current_next_id + count)
            .await?;
        Ok(current_next_id)
    }
}

// --- Path node type ------------------------------------------------------

impl AppStore {
    /// Looks up the node type of `parent_path/key` by reading the parent's
    /// child-existence entry. Used by `pre_commit` path-existence checks.
    pub async fn read_path_node_type_in_txn(
        &self,
        txn: &mut WriteTxn<'_>,
        parent_path: StablePathRef<'_>,
        key: &StableKey,
    ) -> Result<Option<StablePathNodeType>> {
        let parent_owned: StablePath = parent_path.into();
        let info = self
            .read_child_existence_in_txn(txn, &parent_owned, key)
            .await?;
        Ok(info.map(|i| i.node_type))
    }

    /// Ensures `parent_path/key` is recorded with `target_node_type`.
    /// Recurses up the ancestor chain creating directory entries as needed,
    /// up to `known_parent_path`: the caller's parent component, whose own
    /// entry is already in place. Its entry is never written here, so a
    /// child mounted while the parent is being deleted can't write the
    /// parent back as a directory.
    ///
    /// Promotion rule:
    /// - missing → write `target_node_type`
    /// - `Directory` + target=`Component` → upgrade to Component
    /// - anything else → no-op
    pub async fn ensure_path_node_type(
        &self,
        txn: &mut WriteTxn<'_>,
        parent_path: StablePathRef<'_>,
        key: &StableKey,
        target_node_type: StablePathNodeType,
        known_parent_path: &StablePath,
    ) -> Result<()> {
        let parent_owned: StablePath = parent_path.into();
        let existing = self
            .read_child_existence_in_txn(txn, &parent_owned, key)
            .await?;
        let existing_node_type = existing.as_ref().map(|i| i.node_type);
        match (existing_node_type, target_node_type) {
            (None, _) | (Some(StablePathNodeType::Directory), StablePathNodeType::Component) => {
                self.write_child_existence(
                    txn,
                    &parent_owned,
                    key,
                    &ChildExistenceInfo {
                        node_type: target_node_type,
                    },
                )
                .await?;
            }
            _ => {
                // No-op for all other cases
            }
        }
        if existing_node_type.is_none()
            && parent_owned != *known_parent_path
            && let Some((parent, key)) = parent_path.split_parent()
        {
            return Box::pin(self.ensure_path_node_type(
                txn,
                parent,
                key,
                StablePathNodeType::Directory,
                known_parent_path,
            ))
            .await;
        }
        Ok(())
    }
}

// --- User state ----------------------------------------------------------

impl AppStore {
    /// Point-read the single `kind` entry under `(path, user_key)` from a
    /// fresh snapshot, or `None` if absent. Used by `read_committed_state`
    /// to fetch one [`StateKind::Live`] key without scanning the prefix.
    pub async fn read_user_state(
        &self,
        path: &StablePath,
        kind: StateKind,
        user_key: &StableKey,
    ) -> Result<Option<Vec<u8>>> {
        let rtxn = self.read_txn().await?;
        let key = key_user_state(path, kind, user_key)?;
        Ok(rtxn.get(self.db(), &key)?.map(<[u8]>::to_vec))
    }

    pub async fn write_user_state(
        &self,
        txn: &mut WriteTxn<'_>,
        path: &StablePath,
        kind: StateKind,
        user_key: &StableKey,
        value: &[u8],
    ) -> Result<()> {
        let key = key_user_state(path, kind, user_key)?;
        txn.put(self.db(), &key, value)?;
        Ok(())
    }

    /// Write a single `kind` user-state entry outside a caller-supplied txn.
    /// Routed through the single-writer batcher so concurrent writers
    /// coalesce (same invariant as the other standalone writers). Used by
    /// the live machinery's `write_committed_state`, which commits a
    /// [`StateKind::Live`] key independently of any component build's flush.
    pub async fn write_user_state_standalone(
        &self,
        path: &StablePath,
        kind: StateKind,
        user_key: &StableKey,
        value: &[u8],
    ) -> Result<()> {
        let app_store = self.clone();
        let path = path.clone();
        let user_key = user_key.clone();
        let value = value.to_vec();
        self.run_txn(move |wtxn| {
            let app_store = app_store.clone();
            let path = path.clone();
            let user_key = user_key.clone();
            let value = value.clone();
            Box::pin(async move {
                app_store
                    .write_user_state(wtxn, &path, kind, &user_key, &value)
                    .await
            })
        })
        .await
    }

    pub async fn delete_user_state(
        &self,
        txn: &mut WriteTxn<'_>,
        path: &StablePath,
        kind: StateKind,
        user_key: &StableKey,
    ) -> Result<()> {
        let key = key_user_state(path, kind, user_key)?;
        txn.delete(self.db(), &key)?;
        Ok(())
    }

    /// Delete every user-state entry of `kind` under `path`. Used by the
    /// regular flush's clear-all (with [`StateKind::Regular`]) and by
    /// whole-component deletion (which clears both kinds).
    pub async fn delete_user_states_of_kind(
        &self,
        txn: &mut WriteTxn<'_>,
        path: &StablePath,
        kind: StateKind,
    ) -> Result<()> {
        let prefix = key_user_state_prefix(path, kind)?;
        txn.delete_prefix(self.db(), &prefix)?;
        Ok(())
    }
}

// --- Combined prefetch read ----------------------------------------------

impl AppStore {
    /// List every function-memo and user-state entry under `path` from a
    /// single read snapshot. Used by the per-component prefetch
    /// ([`crate::engine::context::ComponentProcessorContext::prefetch_states`]).
    ///
    /// Both ranges are read under one `RoTxn` rather than two. Under
    /// `MDB_NOTLS` each read-txn begin takes the reader-table mutex, so a
    /// single snapshot halves that cost — most visibly when many child
    /// components prefetch concurrently during `mount_each` fan-out — and
    /// halves concurrent reader-slot occupancy against the
    /// `MDB_READERS_FULL` limit.
    pub async fn prefetch_fn_processing_states(
        &self,
        path: &StablePath,
    ) -> Result<(Vec<(Fingerprint, Vec<u8>)>, Vec<(StableKey, Vec<u8>)>)> {
        let rtxn = self.read_txn().await?;
        let db = self.db();

        // Function memos, keyed by fingerprint.
        let fp_prefix = key_fn_memo_prefix(path)?;
        let mut memos = Vec::new();
        rtxn.for_each_prefix(db, &fp_prefix, |raw_key, raw_val| {
            let fp: Fingerprint = storekey::decode(raw_key[fp_prefix.len()..].as_ref())?;
            memos.push((fp, raw_val.to_vec()));
            Ok(())
        })?;

        // User states, keyed by stable key.
        let us_prefix = key_user_state_prefix(path, StateKind::Regular)?;
        let mut states = Vec::new();
        rtxn.for_each_prefix(db, &us_prefix, |raw_key, raw_val| {
            let user_key: StableKey = storekey::decode(raw_key[us_prefix.len()..].as_ref())?;
            states.push((user_key, raw_val.to_vec()));
            Ok(())
        })?;

        Ok((memos, states))
    }
}

// --- Submit lifecycle (engine-facing shapes) ----------------------------
//
// Convenience aliases for the `*_standalone` helpers above, named to
// match how engine code refers to these operations.

impl AppStore {
    /// Standalone Phase 5 tombstone sweep. See
    /// [`Self::cleanup_tombstone_standalone`].
    pub async fn cleanup_tombstone(
        &self,
        parent_path: &StablePath,
        relative_path: &StablePath,
    ) -> Result<()> {
        self.cleanup_tombstone_standalone(parent_path, relative_path)
            .await
    }

    /// Standalone Phase 6 component-memo persist. See
    /// [`Self::finalize_memoization_standalone`].
    pub async fn finalize_memoization(
        &self,
        component_path: &StablePath,
        encoded: &[u8],
    ) -> Result<()> {
        self.finalize_memoization_standalone(component_path, encoded)
            .await
    }

    /// Spawn a background task that streams every `(StablePath,
    /// StablePathNodeType)` pair in this app's store, in stable-path
    /// order. Iteration runs on a dedicated `spawn_blocking` thread
    /// because the LMDB cursor is `!Send`. Forwards to
    /// [`crate::state_store::Storage::spawn_stable_path_iter`].
    pub async fn spawn_stable_path_iter(
        &self,
    ) -> tokio::sync::mpsc::Receiver<Result<(StablePath, StablePathNodeType)>> {
        self.storage.spawn_stable_path_iter(self.clone()).await
    }
}

#[cfg(test)]
mod tests {
    use super::{AppStore, FIRST_ID_OF_A_RUN_THAT_PERSISTS_NOTHING, key_fn_memo};
    use crate::state::db_schema::StateKind;
    use crate::state::stable_path::{StableKey, StablePath};
    use crate::state_store::test_support::make_test_store;
    use crate::state_store::txn::WriteTxn;
    use cocoindex_utils::fingerprint::Fingerprint;
    use std::collections::HashMap;
    use std::sync::Arc;

    /// Reserves one id under `key` in a body of `store`.
    async fn reserve_one(store: &AppStore, key: &StableKey) -> u64 {
        let (store_in_txn, key) = (store.clone(), key.clone());
        store
            .run_txn(move |wtxn| {
                let (store, key) = (store_in_txn.clone(), key.clone());
                Box::pin(async move { store.reserve_id_range_in_txn(wtxn, &key, 1).await })
            })
            .await
            .unwrap()
    }

    /// A discarding run reserves in its own range, so neither it nor a
    /// persisting run reserving meanwhile ever hands out an id the other did.
    #[tokio::test]
    async fn discarding_reservations_never_meet_persisting_ones() {
        const FIRST: u64 = FIRST_ID_OF_A_RUN_THAT_PERSISTS_NOTHING;
        let (store, _dir) = make_test_store().await;
        let key = StableKey::Str(Arc::from("provider"));
        let discarding = store.discarding_writes();
        assert_eq!(reserve_one(&discarding, &key).await, FIRST);
        assert_eq!(reserve_one(&store, &key).await, 1);
        assert_eq!(reserve_one(&store, &key).await, 2);
        assert_eq!(reserve_one(&discarding, &key).await, FIRST + 1);
        assert_eq!(reserve_one(&store, &key).await, 3);
    }

    /// A discarding run keeps no function memo value it writes, but a later
    /// read in the run still finds the memo the store holds, as an update's
    /// would; with none stored, it finds nothing and recomputes.
    #[tokio::test]
    async fn discarding_run_keeps_no_function_memo_but_reads_the_stored_one() {
        let (store, _dir) = make_test_store().await;
        let path = comp_path("component");
        let fp = Fingerprint::from(&"memo").unwrap();
        let write_then_read = |store: AppStore, value: &'static [u8]| {
            let path = path.clone();
            async move {
                let store_in_txn = store.clone();
                store
                    .run_txn(move |wtxn| {
                        let (store, path) = (store_in_txn.clone(), path.clone());
                        Box::pin(async move {
                            store.write_fn_memo_raw(wtxn, &path, fp, value).await?;
                            let key = key_fn_memo(&path, fp)?;
                            Ok(wtxn.get(store.db(), &key)?.map(<[u8]>::to_vec))
                        })
                    })
                    .await
                    .unwrap()
            }
        };
        // Nothing stored yet: the preview's own value is not kept.
        assert_eq!(
            write_then_read(store.discarding_writes(), b"previewed").await,
            None
        );
        assert_eq!(
            write_then_read(store.clone(), b"stored").await.as_deref(),
            Some(&b"stored"[..])
        );
        // A stored memo stays visible to the preview after it rewrites it.
        assert_eq!(
            write_then_read(store.discarding_writes(), b"previewed")
                .await
                .as_deref(),
            Some(&b"stored"[..])
        );
        // But not once the preview has cleared it: a rewrite after a delete
        // leaves it cleared, so a later run recomputes.
        let preview = store.discarding_writes();
        let (preview_in_txn, path_in_txn) = (preview.clone(), path.clone());
        preview
            .run_txn(move |wtxn| {
                let (store, path) = (preview_in_txn.clone(), path_in_txn.clone());
                Box::pin(async move { store.delete_all_fn_memos(wtxn, &path).await })
            })
            .await
            .unwrap();
        assert_eq!(write_then_read(preview, b"previewed").await, None);
        // The store still holds its own memo.
        let read = store.read_txn().await.unwrap();
        let key = key_fn_memo(&path, fp).unwrap();
        assert_eq!(read.get(store.db(), &key).unwrap(), Some(&b"stored"[..]));
    }

    /// A discarding run gets distinct ids from successive reservations, in
    /// one body or across bodies, and leaves the persisted counter untouched.
    #[tokio::test]
    async fn discarding_body_reserves_distinct_ids_without_persisting() {
        let (store, _dir) = make_test_store().await;
        let key = StableKey::Str(Arc::from("provider"));

        let reserve_twice = |store: AppStore| {
            let key = key.clone();
            async move {
                let store_in_txn = store.clone();
                store
                    .run_txn(move |wtxn| {
                        let (store, key) = (store_in_txn.clone(), key.clone());
                        Box::pin(async move {
                            let first = store.reserve_id_range_in_txn(wtxn, &key, 1).await?;
                            let second = store.reserve_id_range_in_txn(wtxn, &key, 2).await?;
                            Ok((first, second))
                        })
                    })
                    .await
            }
        };
        let discarding = store.discarding_writes();
        const FIRST: u64 = FIRST_ID_OF_A_RUN_THAT_PERSISTS_NOTHING;
        assert_eq!(
            reserve_twice(discarding.clone()).await.unwrap(),
            (FIRST, FIRST + 1)
        );
        // The run's later bodies continue where it left off; the store did
        // not move.
        assert_eq!(
            reserve_twice(discarding).await.unwrap(),
            (FIRST + 3, FIRST + 4)
        );
        assert_eq!(reserve_twice(store.clone()).await.unwrap(), (1, 2));
        assert_eq!(
            reserve_twice(store.discarding_writes()).await.unwrap(),
            (FIRST, FIRST + 1)
        );
        assert_eq!(reserve_twice(store).await.unwrap(), (4, 5));
    }

    fn comp_path(name: &str) -> StablePath {
        StablePath(Arc::from(vec![StableKey::Str(Arc::from(name))]))
    }

    fn sym(s: &str) -> StableKey {
        StableKey::Symbol(Arc::from(s))
    }

    fn to_map(pairs: Vec<(StableKey, Vec<u8>)>) -> HashMap<StableKey, Vec<u8>> {
        pairs.into_iter().collect()
    }

    /// Read back a component's Regular user states through the production
    /// prefetch path (`prefetch_fn_processing_states`), so these tests assert
    /// against the same read code the engine runs. The fn-memo half of the
    /// result is unused here (these tests write no memos).
    async fn read_regular_states(store: &AppStore, p: &StablePath) -> HashMap<StableKey, Vec<u8>> {
        to_map(store.prefetch_fn_processing_states(p).await.unwrap().1)
    }

    async fn write_tracking_with_token(store: &AppStore, path: &StablePath, token: Option<u128>) {
        use crate::state::db_schema::StablePathEntryTrackingInfo;
        use std::borrow::Cow;

        let mut info = StablePathEntryTrackingInfo::new(Cow::Borrowed("test"));
        info.pending_process_token = token;
        let bytes = rmp_serde::to_vec_named(&info).unwrap();
        let env = store.env();
        let mut wtxn = WriteTxn::applying(env.write_txn().unwrap());
        store
            .write_tracking_info_raw(&mut wtxn, path, &bytes)
            .await
            .unwrap();
        wtxn.commit().unwrap();
    }

    async fn read_pending_process_token(store: &AppStore, path: &StablePath) -> Option<u128> {
        use crate::state::db_schema::StablePathEntryTrackingInfo;

        let bytes = store.read_tracking_info(path).await.unwrap()?;
        let info: StablePathEntryTrackingInfo<'_> =
            cocoindex_utils::deser::from_msgpack_slice(&bytes).unwrap();
        info.pending_process_token
    }

    // --- clear_staged_tracking ---------------------------------------------

    #[tokio::test]
    async fn clear_staged_tracking_clears_matching_token() {
        let (store, _dir) = make_test_store().await;
        let path = comp_path("comp");
        let token = 42u128;

        write_tracking_with_token(&store, &path, Some(token)).await;
        store.clear_staged_tracking(&path, token).await.unwrap();

        assert_eq!(read_pending_process_token(&store, &path).await, None);
    }

    #[tokio::test]
    async fn clear_staged_tracking_leaves_non_matching_token() {
        let (store, _dir) = make_test_store().await;
        let path = comp_path("comp");
        let token = 42u128;

        write_tracking_with_token(&store, &path, Some(token)).await;
        store.clear_staged_tracking(&path, token + 1).await.unwrap();

        assert_eq!(read_pending_process_token(&store, &path).await, Some(token));
    }

    #[tokio::test]
    async fn clear_staged_tracking_missing_entry_is_noop() {
        let (store, _dir) = make_test_store().await;
        let path = comp_path("missing");

        store.clear_staged_tracking(&path, 99).await.unwrap();

        assert_eq!(read_pending_process_token(&store, &path).await, None);
    }

    // --- user state read-back (via prefetch) -------------------------------

    #[tokio::test]
    async fn user_states_empty_on_fresh_path() {
        let (store, _dir) = make_test_store().await;
        let result = read_regular_states(&store, &comp_path("comp")).await;
        assert!(result.is_empty());
    }

    // --- write_user_state + list -------------------------------------------

    #[tokio::test]
    async fn write_then_list_returns_all_entries() {
        let (store, _dir) = make_test_store().await;
        let p = comp_path("comp");

        let env = store.env();
        let mut wtxn = WriteTxn::applying(env.write_txn().unwrap());
        store
            .write_user_state(&mut wtxn, &p, StateKind::Regular, &sym("count"), b"42")
            .await
            .unwrap();
        store
            .write_user_state(&mut wtxn, &p, StateKind::Regular, &sym("name"), b"hello")
            .await
            .unwrap();
        store
            .write_user_state(&mut wtxn, &p, StateKind::Regular, &sym("flag"), b"true")
            .await
            .unwrap();
        wtxn.commit().unwrap();

        let entries = read_regular_states(&store, &p).await;
        assert_eq!(entries.len(), 3);
        assert_eq!(entries[&sym("count")], b"42");
        assert_eq!(entries[&sym("name")], b"hello");
        assert_eq!(entries[&sym("flag")], b"true");
    }

    #[tokio::test]
    async fn write_overwrites_existing_entry() {
        let (store, _dir) = make_test_store().await;
        let p = comp_path("comp");

        let env = store.env();
        let mut wtxn = WriteTxn::applying(env.write_txn().unwrap());
        store
            .write_user_state(&mut wtxn, &p, StateKind::Regular, &sym("k"), b"v1")
            .await
            .unwrap();
        wtxn.commit().unwrap();

        let mut wtxn = WriteTxn::applying(env.write_txn().unwrap());
        store
            .write_user_state(&mut wtxn, &p, StateKind::Regular, &sym("k"), b"v2")
            .await
            .unwrap();
        wtxn.commit().unwrap();

        let entries = read_regular_states(&store, &p).await;
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[&sym("k")], b"v2");
    }

    // --- delete_user_state -------------------------------------------------

    #[tokio::test]
    async fn delete_selective_within_flush_txn() {
        // A, B, C are written; a second txn updates A and deletes B in one
        // atomic operation; C is untouched.
        let (store, _dir) = make_test_store().await;
        let p = comp_path("comp");

        let env = store.env();
        let mut wtxn = WriteTxn::applying(env.write_txn().unwrap());
        store
            .write_user_state(&mut wtxn, &p, StateKind::Regular, &sym("a"), b"old_a")
            .await
            .unwrap();
        store
            .write_user_state(&mut wtxn, &p, StateKind::Regular, &sym("b"), b"b_val")
            .await
            .unwrap();
        store
            .write_user_state(&mut wtxn, &p, StateKind::Regular, &sym("c"), b"c_val")
            .await
            .unwrap();
        wtxn.commit().unwrap();

        // write and delete are atomic within the same txn.
        let mut wtxn = WriteTxn::applying(env.write_txn().unwrap());
        store
            .write_user_state(&mut wtxn, &p, StateKind::Regular, &sym("a"), b"new_a")
            .await
            .unwrap();
        store
            .delete_user_state(&mut wtxn, &p, StateKind::Regular, &sym("b"))
            .await
            .unwrap();
        wtxn.commit().unwrap();

        let entries = read_regular_states(&store, &p).await;
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[&sym("a")], b"new_a");
        assert!(!entries.contains_key(&sym("b")));
        assert_eq!(entries[&sym("c")], b"c_val");
    }

    // --- delete_user_states_of_kind ----------------------------------------

    #[tokio::test]
    async fn delete_all_then_write_within_flush_txn() {
        // A, B, C are written; a second txn calls delete_all then writes
        // A (new value) and D (new key) — all atomically. B and C must be gone.
        let (store, _dir) = make_test_store().await;
        let p = comp_path("comp");

        let env = store.env();
        let mut wtxn = WriteTxn::applying(env.write_txn().unwrap());
        store
            .write_user_state(&mut wtxn, &p, StateKind::Regular, &sym("a"), b"old_a")
            .await
            .unwrap();
        store
            .write_user_state(&mut wtxn, &p, StateKind::Regular, &sym("b"), b"b_val")
            .await
            .unwrap();
        store
            .write_user_state(&mut wtxn, &p, StateKind::Regular, &sym("c"), b"c_val")
            .await
            .unwrap();
        wtxn.commit().unwrap();

        // delete_all and subsequent writes are atomic within the same txn.
        let mut wtxn = WriteTxn::applying(env.write_txn().unwrap());
        store
            .delete_user_states_of_kind(&mut wtxn, &p, StateKind::Regular)
            .await
            .unwrap();
        store
            .write_user_state(&mut wtxn, &p, StateKind::Regular, &sym("a"), b"new_a")
            .await
            .unwrap();
        store
            .write_user_state(&mut wtxn, &p, StateKind::Regular, &sym("d"), b"d_val")
            .await
            .unwrap();
        wtxn.commit().unwrap();

        let entries = read_regular_states(&store, &p).await;
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[&sym("a")], b"new_a");
        assert!(!entries.contains_key(&sym("b")));
        assert!(!entries.contains_key(&sym("c")));
        assert_eq!(entries[&sym("d")], b"d_val");
    }

    // --- isolation ---------------------------------------------------------

    #[tokio::test]
    async fn user_states_isolated_by_path() {
        let (store, _dir) = make_test_store().await;
        let p1 = comp_path("comp_a");
        let p2 = comp_path("comp_b");

        let env = store.env();
        let mut wtxn = WriteTxn::applying(env.write_txn().unwrap());
        store
            .write_user_state(&mut wtxn, &p1, StateKind::Regular, &sym("k"), b"from_a")
            .await
            .unwrap();
        store
            .write_user_state(&mut wtxn, &p2, StateKind::Regular, &sym("k"), b"from_b")
            .await
            .unwrap();
        wtxn.commit().unwrap();

        let r1 = read_regular_states(&store, &p1).await;
        let r2 = read_regular_states(&store, &p2).await;
        assert_eq!(r1.len(), 1);
        assert_eq!(r2.len(), 1);
        assert_eq!(r1[&sym("k")], b"from_a");
        assert_eq!(r2[&sym("k")], b"from_b");
    }

    // --- kind isolation ----------------------------------------------------

    #[tokio::test]
    async fn user_states_isolated_by_kind() {
        // Regular and Live share the component path and even the same user
        // key, but never collide: the Regular bulk read excludes Live, point
        // reads resolve per kind, and a Regular bulk-delete leaves Live intact.
        // (Live has no bulk reader by design — production point-reads it.)
        let (store, _dir) = make_test_store().await;
        let p = comp_path("comp");

        let env = store.env();
        let mut wtxn = WriteTxn::applying(env.write_txn().unwrap());
        store
            .write_user_state(&mut wtxn, &p, StateKind::Regular, &sym("k"), b"reg")
            .await
            .unwrap();
        store
            .write_user_state(&mut wtxn, &p, StateKind::Live, &sym("k"), b"live")
            .await
            .unwrap();
        wtxn.commit().unwrap();

        // The Regular bulk read sees only the Regular entry, never the Live
        // one written under the same key.
        let reg = read_regular_states(&store, &p).await;
        assert_eq!(reg.len(), 1);
        assert_eq!(reg[&sym("k")], b"reg");

        // Point-read resolves per kind for the shared key, and misses absent.
        assert_eq!(
            store
                .read_user_state(&p, StateKind::Regular, &sym("k"))
                .await
                .unwrap()
                .as_deref(),
            Some(&b"reg"[..])
        );
        assert_eq!(
            store
                .read_user_state(&p, StateKind::Live, &sym("k"))
                .await
                .unwrap()
                .as_deref(),
            Some(&b"live"[..])
        );
        assert_eq!(
            store
                .read_user_state(&p, StateKind::Live, &sym("absent"))
                .await
                .unwrap(),
            None
        );

        // Clearing the Regular keyspace must not touch Live (the live
        // bootstrap state survives a component's regular flush).
        let mut wtxn = WriteTxn::applying(env.write_txn().unwrap());
        store
            .delete_user_states_of_kind(&mut wtxn, &p, StateKind::Regular)
            .await
            .unwrap();
        wtxn.commit().unwrap();

        assert!(read_regular_states(&store, &p).await.is_empty());
        assert_eq!(
            store
                .read_user_state(&p, StateKind::Live, &sym("k"))
                .await
                .unwrap()
                .as_deref(),
            Some(&b"live"[..])
        );

        // Clearing Live too leaves the component with no user state.
        let mut wtxn = WriteTxn::applying(env.write_txn().unwrap());
        store
            .delete_user_states_of_kind(&mut wtxn, &p, StateKind::Live)
            .await
            .unwrap();
        wtxn.commit().unwrap();
        assert!(
            store
                .read_user_state(&p, StateKind::Live, &sym("k"))
                .await
                .unwrap()
                .is_none()
        );
    }
}
