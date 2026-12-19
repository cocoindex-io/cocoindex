"""
Type stubs for the cocoindex._internal.core Rust extension module (PyO3).
"""

from __future__ import annotations

from typing import (
    Any,
    Awaitable,
    Callable,
    Coroutine,
    Generic,
    TypeVar,
)
import asyncio
from types import ModuleType

from cocoindex._internal.typing import Fingerprintable as Fingerprintable
from cocoindex._internal.typing import StableKey as StableKey

########################################################
# Core
########################################################

class DeadlineExceededError(TimeoutError): ...
class AlreadyDeclaredError(ValueError): ...

class DeadlineContext:
    def with_timeout(self, seconds: float) -> DeadlineContext: ...
    def check(self) -> None: ...
    def remaining_secs(self) -> float | None: ...
    def has_deadline(self) -> bool: ...

def deadline_none() -> DeadlineContext: ...
def testing_reset_deadline_clock() -> None: ...
def testing_disable_deadline_clock() -> None: ...
def testing_advance_deadline_clock(ms: int) -> None: ...

# --- Symbol ---
class Symbol:
    def __new__(cls, name: str) -> Symbol: ...
    @property
    def name(self) -> str: ...
    def __repr__(self) -> str: ...
    def __eq__(self, other: object) -> bool: ...
    def __hash__(self) -> int: ...

__version__: str

T = TypeVar("T")
T_co = TypeVar("T_co", covariant=True)
R_co = TypeVar("R_co", covariant=True)

# --- StablePath ---
class StablePath:
    def __new__(cls) -> StablePath: ...
    def concat(self, part: StableKey) -> StablePath: ...
    @staticmethod
    def parse(text: str) -> StablePath: ...
    def to_string(self) -> str: ...
    def parts(self) -> list[StableKey]: ...
    def __eq__(self, other: object) -> bool: ...
    def __hash__(self) -> int: ...
    def __coco_memo_key__(self) -> str: ...

# --- Fingerprint ---
class Fingerprint:
    def as_bytes(self) -> bytes: ...
    def to_base64(self) -> str: ...
    def __bytes__(self) -> bytes: ...
    def __str__(self) -> str: ...
    def __repr__(self) -> str: ...
    def __eq__(self, other: object) -> bool: ...
    def __hash__(self) -> int: ...

class TurboQuantIdMapIndex:
    def __new__(
        cls, dim: int | None = None, bit_width: int = 4
    ) -> TurboQuantIdMapIndex: ...
    def add_with_ids(self, vectors: Any, ids: Any) -> None: ...
    def remove(self, id: int) -> bool: ...
    def search(
        self, queries: Any, k: int, *, allowlist: Any | None = None
    ) -> tuple[Any, Any]: ...
    def contains(self, id: int) -> bool: ...
    def prepare(self) -> None: ...
    def write(self, path: str) -> None: ...
    @classmethod
    def load(cls, path: str) -> TurboQuantIdMapIndex: ...
    def __len__(self) -> int: ...
    def __contains__(self, id: int) -> bool: ...
    @property
    def dim(self) -> int | None: ...
    @property
    def bit_width(self) -> int: ...

# --- ComponentProcessorInfo ---
class ComponentProcessorInfo:
    def __new__(cls, name: str) -> ComponentProcessorInfo: ...
    @property
    def name(self) -> str: ...

# --- ComponentProcessor ---
class ComponentProcessor(Generic[T_co]):
    @staticmethod
    def new_sync(
        processor_fn: Callable[[ComponentProcessorContext], T_co],
        processor_info: ComponentProcessorInfo,
        memo_key_fingerprint: Fingerprint | None = None,
        state_handler: Callable[..., Coroutine[Any, Any, Any]] | None = None,
        collects_initial_states: bool = True,
    ) -> ComponentProcessor[T_co]: ...
    @staticmethod
    def new_async(
        processor_fn: Callable[[ComponentProcessorContext], Coroutine[Any, Any, T_co]],
        processor_info: ComponentProcessorInfo,
        memo_key_fingerprint: Fingerprint | None = None,
        state_handler: Callable[..., Coroutine[Any, Any, Any]] | None = None,
        collects_initial_states: bool = True,
    ) -> ComponentProcessor[T_co]: ...

# --- ComponentProcessorContext ---
class ComponentProcessorContext:
    @property
    def environment(self) -> "Environment": ...
    @property
    def stable_path(self) -> StablePath: ...
    @property
    def live(self) -> bool: ...
    @property
    def data_dep_verdicts(self) -> DataDepVerdicts: ...
    def join_fn_call(self, child_fn_ctx: FnCallContext) -> None: ...
    def initial_context_memo_states(
        self,
    ) -> dict[Fingerprint, list[Any]]: ...
    async def next_id(
        self, key: StableKey | None = None, *, deadline: DeadlineContext
    ) -> int: ...
    def begin_stats_group(
        self,
        title: str,
        report_to_stdout: bool,
        refresh_interval_secs: float | None = None,
    ) -> tuple[ComponentProcessorContext, StatsGroupHandle]: ...
    def end_stats_group(self) -> None: ...
    def record_unhandled_failure(self) -> None: ...
    def use_state(self, key: StableKey, initial_value: Any) -> StoredValue: ...
    def update_user_state(self, key: StableKey, value: Any) -> StoredValue: ...

# --- FnCallContext ---
class FnCallContext:
    def __new__(cls, *, propagate_children_fn_logic: bool = True) -> FnCallContext: ...
    def join_child(self, child_fn_ctx: FnCallContext) -> None: ...
    def join_tunneled_child(
        self, child_fn_ctx: FnCallContext, owner: FnCallContext
    ) -> None: ...
    def join_child_memo(self, memo_fp: Fingerprint) -> None: ...
    @property
    def closed(self) -> bool: ...
    def add_fn_logic_dep(self, fp: Fingerprint) -> None: ...
    def add_context_change_dep(self, fp: Fingerprint) -> None: ...
    def add_data_dep(self, kind_fp: Fingerprint, key: Any, state: Any) -> None: ...
    def initial_context_memo_states(
        self, env: "Environment"
    ) -> dict[Fingerprint, list[StoredValue]]: ...

# --- StoredValue ---
class StoredValue:
    def get(self, deserialize_fn: Callable[[bytes], T], /) -> T: ...

class DataDepVerdict:
    """What a validator answered for one record identity."""

    @property
    def memo_valid(self) -> bool: ...
    @property
    def new_state(self) -> StoredValue | None:
        """The validator's changed state; `None` when it equals the stored one."""
        ...

class DataDepVerdicts:
    """The data-dependency verdicts of one operation, by record identity."""

    def get(
        self, kind_fp: Fingerprint, key_fp: Fingerprint, state_fp: Fingerprint, /
    ) -> DataDepVerdict | None: ...
    def record(
        self,
        kind_fp: Fingerprint,
        key_fp: Fingerprint,
        state_fp: Fingerprint,
        memo_valid: bool,
        state_changed: bool,
        state: Any,
        /,
    ) -> DataDepVerdict: ...

# --- FnCallMemoGuard ---
class FnCallMemoGuard:
    @property
    def is_cached(self) -> bool: ...
    @property
    def cached_value(self) -> StoredValue | None: ...
    @property
    def cached_memo_states(self) -> list[StoredValue] | None: ...
    @property
    def cached_context_memo_states(
        self,
    ) -> dict[Fingerprint, list[StoredValue]] | None: ...
    @property
    def cached_data_deps(
        self,
    ) -> (
        list[tuple[Fingerprint, Fingerprint, Fingerprint, StoredValue, StoredValue]]
        | None
    ): ...
    def update_memo_states(
        self,
        memo_states: list[Any] | None = None,
        context_memo_states: dict[Fingerprint, list[Any]] | None = None,
        data_deps: list[tuple[Fingerprint, Fingerprint, Any, Any]] | None = None,
    ) -> None: ...
    def join_cached_data_deps(self, fn_ctx: FnCallContext) -> None: ...
    def join_cached_target_provider_deps(
        self, parent_fn_ctx: FnCallContext
    ) -> None: ...
    def join_cached_logic_deps(self, fn_ctx: FnCallContext) -> None: ...
    def resolve(
        self,
        fn_ctx: FnCallContext,
        ret: Any,
        memo_states: list[Any] | None = None,
        context_memo_states: dict[Fingerprint, list[Any]] | None = None,
    ) -> bool: ...
    def close(self) -> None: ...

# --- ComponentMountHandle ---
class ComponentMountHandle:
    def wait_until_ready(self) -> None: ...
    async def ready_async(self) -> None: ...

# --- ComponentMountRunHandle ---
class ComponentMountRunHandle:
    def result(self, comp_ctx: ComponentProcessorContext) -> StoredValue: ...
    async def result_async(
        self, comp_ctx: ComponentProcessorContext
    ) -> StoredValue: ...

# --- AsyncContext ---
class AsyncContext:
    def __new__(cls, event_loop: asyncio.AbstractEventLoop) -> "AsyncContext": ...

# --- Environment ---
class Environment:
    def __new__(cls, settings: Any, async_context: AsyncContext) -> "Environment": ...
    def close(self) -> None: ...
    def register_logic(self, fp: Fingerprint) -> None: ...
    def unregister_logic(self, fp: Fingerprint) -> None: ...
    def register_context_initial_states(
        self, fp: Fingerprint, states: list[Any]
    ) -> None: ...
    def unregister_context_initial_states(self, fp: Fingerprint) -> None: ...

# --- Inspect helpers ---
def list_app_names(env: Environment) -> list[str]: ...
def iter_stable_paths(app: App) -> StablePathInfoAsyncIterator: ...
def iter_stable_paths_by_name(
    env: Environment, app_name: str
) -> StablePathInfoAsyncIterator: ...

class StablePathNodeType:
    @staticmethod
    def directory() -> StablePathNodeType: ...
    @staticmethod
    def component() -> StablePathNodeType: ...

class StablePathInfo:
    path: StablePath
    node_type: StablePathNodeType

class StablePathInfoAsyncIterator:
    """Async iterator of StablePathInfo; use with async for."""

    def __aiter__(self) -> StablePathInfoAsyncIterator: ...
    def __anext__(self) -> Awaitable[StablePathInfo]: ...

class TargetStateVersion:
    version: int
    state: str

class ProviderGeneration:
    provider_id: int
    provider_schema_version: int

class TargetStateInfoItemSummary:
    target_state_path: str
    fingerprint_path: str
    key: StableKey
    states: list[TargetStateVersion]
    provider_schema_version: int
    provider_generation: ProviderGeneration | None

class StablePathDetail:
    """Detailed information about a stable path from LMDB."""

    path: StablePath
    node_type: StablePathNodeType
    version: int
    processor_name: str
    target_state_count: int
    has_memoization: bool
    target_state_items: list[TargetStateInfoItemSummary]

class StablePathDetailAsyncIterator:
    """Async iterator of StablePathDetail; use with async for."""

    def __aiter__(self) -> StablePathDetailAsyncIterator: ...
    def __anext__(self) -> Awaitable[StablePathDetail]: ...

def iter_stable_path_details(app: App) -> StablePathDetailAsyncIterator: ...
def iter_stable_path_details_by_name(
    env: Environment, app_name: str
) -> StablePathDetailAsyncIterator: ...
def get_stable_path_detail(app: App, path: StablePath) -> StablePathDetail | None: ...
def get_stable_path_detail_by_name(
    env: Any, app_name: str, path: StablePath
) -> StablePathDetail | None: ...
def query_stable_path_details(
    app: App,
    path: StablePath,
    include_children: bool,
    recursive: bool,
    include_parents: bool,
) -> list[StablePathDetail]: ...
def query_stable_path_details_by_name(
    env: Any,
    app_name: str,
    path: StablePath,
    include_children: bool,
    recursive: bool,
    include_parents: bool,
) -> list[StablePathDetail]: ...

class TargetStateEntry:
    """A tracked target state entry from the inverted owner index."""

    fingerprint_path: str
    readable_path: str
    readable_segments: list[str]
    owner_component_path: StablePath
    dangling: bool

class TargetStateEntryAsyncIterator:
    """Async iterator of TargetStateEntry; use with async for."""

    def __aiter__(self) -> TargetStateEntryAsyncIterator: ...
    def __anext__(self) -> Awaitable[TargetStateEntry]: ...

def iter_target_states(app: App) -> TargetStateEntryAsyncIterator: ...
def iter_target_states_by_name(
    env: Any, app_name: str
) -> TargetStateEntryAsyncIterator: ...

# --- UpdateHandle ---
class UpdateHandle:
    def stats_snapshot(self) -> tuple[int, bool, dict[str, dict[str, int]]]: ...
    def unhandled_failures(self) -> int: ...
    def changed(self) -> Coroutine[Any, Any, int]: ...
    def result(self) -> Coroutine[Any, Any, StoredValue]: ...
    def take_preview_actions(self) -> list[Any]: ...

# --- DropHandle ---
class DropHandle:
    def stats_snapshot(self) -> tuple[int, bool, dict[str, dict[str, int]]]: ...
    def changed(self) -> Coroutine[Any, Any, int]: ...
    def result(self) -> Coroutine[Any, Any, None]: ...

# --- StatsGroupHandle ---
class StatsGroupHandle:
    def stats_snapshot(self) -> tuple[int, bool, dict[str, dict[str, int]]]: ...
    def changed(self) -> Coroutine[Any, Any, int]: ...

def show_progress(
    handle: UpdateHandle, refresh_interval_secs: float | None = None
) -> Coroutine[Any, Any, StoredValue]: ...

# --- App ---
class App:
    def __new__(
        cls, name: str, env: Environment, max_inflight_components: int | None = None
    ) -> App: ...
    def update(
        self,
        root_processor: ComponentProcessor[T_co],
        full_reprocess: bool = False,
        host_ctx: Any = None,
        report_to_stdout: bool = False,
        refresh_interval_secs: float | None = None,
        live: bool = False,
        preview: bool = False,
        *,
        deadline: DeadlineContext,
        component_selector: list[StablePath] | None = None,
    ) -> StoredValue | list[Any]: ...
    def update_async(
        self,
        root_processor: ComponentProcessor[T_co],
        full_reprocess: bool = False,
        live: bool = False,
        preview: bool = False,
        host_ctx: Any = None,
        *,
        deadline: DeadlineContext,
        component_selector: list[StablePath] | None = None,
    ) -> UpdateHandle: ...
    def drop(
        self,
        host_ctx: Any = None,
        report_to_stdout: bool = False,
        refresh_interval_secs: float | None = None,
    ) -> None: ...
    def drop_async(self, host_ctx: Any = None) -> DropHandle: ...

# --- LiveComponentController ---
class LiveComponentController:
    def update_full_async(
        self,
        processor: ComponentProcessor[Any],
        handler_callback: Callable[[BaseException], Awaitable[None]] | None = None,
    ) -> Coroutine[Any, Any, bool]: ...
    def update_async(
        self,
        stable_path: StablePath,
        processor: ComponentProcessor[Any],
        handler_callback: Callable[[BaseException], Awaitable[None]] | None = None,
    ) -> Coroutine[Any, Any, ComponentMountHandle]: ...
    def delete_async(
        self,
        stable_path: StablePath,
        handler_callback: Callable[[BaseException], Awaitable[None]] | None = None,
    ) -> Coroutine[Any, Any, ComponentMountHandle]: ...
    def mark_ready_async(self) -> Coroutine[Any, Any, None]: ...
    def read_committed_state_async(
        self, key: StableKey
    ) -> Coroutine[Any, Any, bytes | None]: ...
    def write_committed_state_async(
        self, key: StableKey, value: bytes
    ) -> Coroutine[Any, Any, None]: ...
    def start(self, process_live_fut: Any) -> None: ...
    def skips_subpath(self, stable_path: StablePath) -> bool: ...
    def mount_inner_live_async(
        self, stable_path: StablePath
    ) -> Coroutine[
        Any, Any, tuple[LiveComponentController, ComponentMountHandle] | None
    ]: ...
    @property
    def is_live(self) -> bool: ...

def skips_mount(
    stable_path: StablePath,
    comp_ctx: ComponentProcessorContext,
    fn_ctx: FnCallContext,
) -> bool: ...
def mount_each_keys(
    stable_path: StablePath,
    comp_ctx: ComponentProcessorContext,
    fn_ctx: FnCallContext,
) -> list[StableKey] | None: ...
def mount_live_async(
    stable_path: StablePath,
    comp_ctx: ComponentProcessorContext,
    fn_ctx: FnCallContext,
    live: bool,
) -> Coroutine[
    Any, Any, tuple[LiveComponentController, ComponentMountHandle] | None
]: ...

# --- TargetActionSink ---
class TargetActionSink:
    @staticmethod
    def new_sync(
        callback: Callable[..., Any],
        with_children: bool,
        child_handler: Callable[[Any, Any], Any] | None = None,
    ) -> TargetActionSink: ...
    @staticmethod
    def new_async(
        callback: Callable[..., Coroutine[Any, Any, Any]],
        with_children: bool,
        child_handler: Callable[[Any, Any], Any] | None = None,
    ) -> TargetActionSink: ...
    def __eq__(self, other: object) -> bool: ...
    def __hash__(self) -> int: ...

# --- ChildTargetSlot ---
class ChildTargetSlot:
    def fulfill(self, handler: Any, /) -> None: ...

# --- TargetHandler (marker class, used for typing) ---
class TargetHandler: ...

# --- TargetStateProvider ---
class TargetStateProvider:
    def coco_memo_key(self) -> str: ...
    def stable_key_chain(self) -> tuple[StableKey, ...]: ...
    def register_attachment_provider(
        self, comp_ctx: ComponentProcessorContext, att_type: str
    ) -> TargetStateProvider: ...

# --- Module-level functions ---

def init_runtime(
    *,
    package_id: str,
    lang: str,
    serialize_fn: Callable[[Any], bytes],
    child_slot_wrapper_fn: Callable[[ChildTargetSlot], Any],
    typed_target_handler_wrapper_fn: Callable[[Any], Any],
    non_existence: Any,
    target_state_codec: ModuleType,
    validate_data_deps_fn: Callable[
        [
            DataDepVerdicts,
            str,
            list[
                tuple[Fingerprint, Fingerprint, Fingerprint, StoredValue, StoredValue]
            ],
        ],
        Awaitable[tuple[list[tuple[Fingerprint, Fingerprint, Any, Any]], bool, bool]],
    ],
) -> None: ...
def shutdown_tokio_runtime() -> None: ...
def cancel_all() -> None: ...
def reset_global_cancellation() -> None: ...
async def mount_async(
    processor: ComponentProcessor[T_co],
    stable_path: StablePath,
    comp_ctx: ComponentProcessorContext,
    fn_ctx: FnCallContext,
    handler_callback: Callable[[BaseException], Awaitable[None]] | None = None,
) -> ComponentMountHandle: ...
async def use_mount_async(
    processor: ComponentProcessor[T_co],
    stable_path: StablePath,
    comp_ctx: ComponentProcessorContext,
    fn_ctx: FnCallContext,
    deadline: DeadlineContext,
) -> ComponentMountRunHandle: ...
def declare_target_state(
    comp_ctx: ComponentProcessorContext,
    fn_ctx: FnCallContext,
    provider: TargetStateProvider,
    key: Any,
    value: Any,
) -> None: ...
def declare_target_state_with_child(
    comp_ctx: ComponentProcessorContext,
    fn_ctx: FnCallContext,
    provider: TargetStateProvider,
    key: Any,
    value: Any,
) -> TargetStateProvider: ...
def register_root_target_states_provider(
    name: str, handler: Any
) -> TargetStateProvider: ...
def fingerprint_simple_object(obj: Fingerprintable) -> Fingerprint: ...
def fingerprint_plain_object(obj: object) -> Fingerprint | None: ...
def set_plain_canonical_form_overridden(overridden: bool) -> None: ...
def fingerprint_bytes(data: bytes) -> Fingerprint: ...
def fingerprint_str(s: str) -> Fingerprint: ...
def register_logic_fingerprint(fp: Fingerprint) -> None: ...
def unregister_logic_fingerprint(fp: Fingerprint) -> None: ...
def reserve_memoization(
    comp_ctx: ComponentProcessorContext,
    memo_fp: Fingerprint,
) -> FnCallMemoGuard: ...
async def reserve_memoization_async(
    comp_ctx: ComponentProcessorContext,
    memo_fp: Fingerprint,
) -> FnCallMemoGuard: ...

########################################################
# Ops (Text Processing Operations)
########################################################

# --- Chunk (from ops) ---
class Chunk:
    @property
    def text(self) -> str: ...
    @property
    def start_byte(self) -> int: ...
    @property
    def end_byte(self) -> int: ...
    @property
    def start_char_offset(self) -> int: ...
    @property
    def start_line(self) -> int: ...
    @property
    def start_column(self) -> int: ...
    @property
    def end_char_offset(self) -> int: ...
    @property
    def end_line(self) -> int: ...
    @property
    def end_column(self) -> int: ...

# --- SeparatorSplitter (from ops) ---
class SeparatorSplitter:
    def __new__(
        cls,
        separators_regex: list[str],
        keep_separator: str | None = None,
        include_empty: bool = False,
        trim: bool = True,
    ) -> "SeparatorSplitter": ...
    def split(self, text: str) -> list[Chunk]: ...

# --- CustomLanguageConfig (from ops) ---
class CustomLanguageConfig:
    language_name: str
    aliases: list[str]
    separators_regex: list[str]

    def __new__(
        cls,
        language_name: str,
        separators_regex: list[str],
        aliases: list[str] | None = None,
    ) -> "CustomLanguageConfig": ...

# --- RecursiveSplitter (from ops) ---
class RecursiveSplitter:
    def __new__(
        cls,
        *,
        custom_languages: list[CustomLanguageConfig] | None = None,
    ) -> "RecursiveSplitter": ...
    def split(
        self,
        text: "str | CodeSource",
        chunk_size: int,
        min_chunk_size: int | None = None,
        chunk_overlap: int | None = None,
        language: str | None = None,
    ) -> list[Chunk]: ...

# --- Source view (rendered, source-grounded view) ---
class ViewSegment:
    @property
    def start_byte(self) -> int: ...
    @property
    def end_byte(self) -> int: ...
    @property
    def start_char_offset(self) -> int: ...
    @property
    def start_line(self) -> int: ...
    @property
    def start_column(self) -> int: ...
    @property
    def end_char_offset(self) -> int: ...
    @property
    def end_line(self) -> int: ...
    @property
    def end_column(self) -> int: ...
    @property
    def kind(self) -> str: ...
    @property
    def summary(self) -> str | None: ...
    @property
    def rendered_start(self) -> int: ...
    @property
    def rendered_end(self) -> int: ...

class SourceView:
    @property
    def text(self) -> str: ...
    @property
    def segments(self) -> list[ViewSegment]: ...

def render_ranges(source: CodeSource, ranges: list[tuple[int, int]]) -> SourceView: ...
def detect_code_language(*, filename: str) -> str | None: ...

# --- CodeSource (source text + lazily-parsed, shared AST) ---
class CodeSource:
    def __new__(cls, text: str, language: str | None = None) -> "CodeSource": ...
    @property
    def text(self) -> str: ...
    @property
    def language(self) -> str | None: ...

# --- PatternMatcher (from ops) ---
class PatternMatcher:
    def __new__(
        cls,
        included_patterns: list[str] | None = None,
        excluded_patterns: list[str] | None = None,
    ) -> "PatternMatcher": ...
    def is_dir_included(self, path: str) -> bool: ...
    def is_file_included(self, path: str) -> bool: ...

# --- Structural matching over a reusable parsed AST ---
class CodeMatch:
    @property
    def kind(self) -> str: ...
    @property
    def chunks(self) -> list[Chunk]: ...
    @property
    def captures(self) -> dict[str, list[Chunk]]: ...

class CodePattern:
    def __new__(
        cls, pattern: str, language: str, min_len: int = 3
    ) -> "CodePattern": ...
    @property
    def language(self) -> str: ...
    def might_match(self, source: str) -> bool: ...
    def match_source(self, source: "str | CodeSource") -> list[CodeMatch]: ...
    def match_file(self, path: str) -> "FileMatch | None": ...

class FileMatch:
    @property
    def path(self) -> str: ...
    @property
    def source(self) -> "CodeSource": ...
    @property
    def matches(self) -> list[CodeMatch]: ...

def match_code(
    pattern: str,
    source: "str | CodeSource",
    language: str | None = None,
) -> list[CodeMatch]: ...
def index_terms(
    source: "str | CodeSource",
    language: str | None = None,
    min_len: int = 3,
) -> list[str]: ...

########################################################
# Synchronization Primitives
########################################################

# --- RWLock (fair read-write lock) ---
class RWLock:
    def __new__(cls) -> "RWLock": ...
    def read(self) -> "RWLockReadGuard": ...
    def write(self) -> "RWLockWriteGuard": ...

class RWLockReadGuard:
    def release(self) -> None: ...
    def __enter__(self) -> "RWLockReadGuard": ...
    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: Any,
    ) -> None: ...
    def __aenter__(self) -> Coroutine[Any, Any, "RWLockReadGuard"]: ...
    def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: Any,
    ) -> Coroutine[Any, Any, None]: ...

class RWLockWriteGuard:
    def release(self) -> None: ...
    def __enter__(self) -> "RWLockWriteGuard": ...
    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: Any,
    ) -> None: ...
    def __aenter__(self) -> Coroutine[Any, Any, "RWLockWriteGuard"]: ...
    def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: Any,
    ) -> Coroutine[Any, Any, None]: ...

########################################################
# Batching Infrastructure
########################################################

# --- BatchingOptions ---
class BatchingOptions:
    """Options for batching behavior."""

    max_batch_size: int | None
    max_in_flight: int | None
    """Upper bound on batches of the shared queue running at once (the inline
    first call counts); positive when set. None keeps the idle-queue rule: a
    full batch starts when it fills, the next partial batch once every running
    batch has finished. Batchers sharing a queue should agree on it."""

    def __new__(
        cls,
        max_batch_size: int | None = None,
        max_in_flight: int | None = None,
        rate_limiter: "RateLimiter | None" = None,
    ) -> "BatchingOptions":
        """``rate_limiter`` gates every batch: no call runs inline, and a pump
        runs the oldest pending batch once a ``max_in_flight`` slot and one
        token are available, so calls arriving during the wait ride the next
        token. Batchers sharing a queue should agree on it."""

# --- BatchQueue ---
class BatchQueue:
    """A shared queue that processes batches in FIFO order.

    Multiple batchers can share the same queue. Each batcher provides its own
    runner function, and batches are processed using the runner from the batcher
    that created them.
    """

    def __new__(cls) -> "BatchQueue": ...

# --- Batcher ---
class Batcher(Generic[T, R_co]):
    """A batcher that collects inputs and submits them to a shared queue.

    Each batcher maintains at most one non-full, non-sealed batch in the queue.
    When inputs are submitted, they are added to the current batch or a new batch is created.

    Multiple batchers can share the same queue with different runner functions.
    Each batch uses the runner function from the batcher that created it.
    """

    @staticmethod
    def new_sync(
        queue: BatchQueue,
        options: BatchingOptions,
        runner_fn: Callable[[list[T]], list[R_co]],
        async_ctx: AsyncContext,
    ) -> "Batcher[T, R_co]": ...
    @staticmethod
    def new_async(
        queue: BatchQueue,
        options: BatchingOptions,
        runner_fn: Callable[[list[T]], Coroutine[Any, Any, list[R_co]]],
        async_ctx: AsyncContext,
    ) -> "Batcher[T, R_co]": ...
    def run(self, input: T) -> Coroutine[Any, Any, R_co]: ...

########################################################
# Rate limiting
########################################################

# --- RateLimiter ---
class RateLimiter:
    """Token-bucket rate limiter (governor-based).

    ``acquire(n)`` waits until ``n`` tokens are available; concurrent
    callers are served in FIFO order. ``burst_window_secs`` sets how many
    seconds' worth of tokens (``max_rows_per_second * burst_window_secs``)
    may accumulate while idle.
    """

    def __new__(
        cls, max_rows_per_second: float, burst_window_secs: float = 1.0
    ) -> "RateLimiter": ...
    def acquire(self, n: int = 1) -> Coroutine[Any, Any, None]: ...

########################################################
# GPU pool
########################################################

class GPUPool:
    def __init__(self, num_gpus: int) -> None: ...
    @property
    def num_gpus(self) -> int: ...
    async def acquire(self, fraction: float) -> int:
        """
        Acquires a fraction of a GPU and returns the GPU ID.
        """
        ...

    async def acquire_full(self, gpu_count: int) -> list[int]:
        """
        Acquires a given integer number of fully available GPUs (capacity == 1.0) from the GPU pool.

        The gpu_count should be greater or equal to 1 and less than or equal to the number of GPUs in the pool.
        """
        ...

    def release(self, gpu_id: int, fraction: float) -> None:
        """
        Releases a fraction of capacity back to the specified GPU ID.
        """
        ...

    @staticmethod
    def default() -> "GPUPool": ...
