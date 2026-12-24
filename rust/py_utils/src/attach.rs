//! Attaching the engine runtime's threads to the Python interpreter.
//!
//! A runtime thread is not created by Python, so it has no Python thread
//! state of its own: `Python::attach` creates one and destroys it again when
//! it detaches. A worker attaches several times per target state, and each of
//! those would pay for a whole thread state. On a free-threaded build that is
//! hundreds of microseconds, as destroying a thread state collects the
//! thread's memory heaps; on every build it also empties the thread's
//! `threading.local` storage between two calls.
//!
//! [`py_attach`] makes a runtime thread keep the thread state of its first
//! attach until the thread stops, as a thread started by Python does. It
//! takes the thread state on that first attach, not when the thread starts,
//! so a runtime thread that never calls Python (one committing to the state
//! store, for one) never waits for the GIL.
//!
//! One cost, on free-threaded CPython before 3.14.8 only: an object that a
//! runtime thread created and another thread was the last to release is freed
//! when its creator next runs Python code, or at the next garbage collection.
//! An idle runtime thread can so hold the last few objects it made. From
//! 3.14.8 the releasing thread frees the object itself (CPython gh-157838).

use std::cell::Cell;

use pyo3::ffi;
use pyo3::prelude::*;

#[derive(Clone, Copy, PartialEq, Eq)]
enum ThreadStateKeeping {
    /// Not a runtime thread (Python's own threads, mostly): whoever started
    /// the thread owns its Python thread state.
    NotARuntimeThread,
    /// A runtime thread that has not attached yet.
    NotAttachedYet,
    /// A runtime thread holding the extra `PyGILState_Ensure` that keeps its
    /// thread state alive, to be released as the thread stops.
    Kept,
}

thread_local! {
    static THREAD_STATE_KEEPING: Cell<ThreadStateKeeping> =
        const { Cell::new(ThreadStateKeeping::NotARuntimeThread) };
}

/// `Python::attach`, for every attach in the Python bindings: on a thread of
/// the engine runtime, the thread's first call creates the Python thread
/// state that all its later attaches reuse (see the module docs). On any
/// other thread it is `Python::attach`.
#[inline]
#[track_caller]
pub fn py_attach<F, R>(f: F) -> R
where
    F: for<'py> FnOnce(Python<'py>) -> R,
{
    #[allow(clippy::disallowed_methods)]
    Python::attach(|py| {
        keep_runtime_thread_state(py);
        f(py)
    })
}

fn keep_runtime_thread_state(_py: Python<'_>) {
    THREAD_STATE_KEEPING.with(|keeping| {
        if keeping.get() == ThreadStateKeeping::NotAttachedYet {
            // SAFETY: the thread is attached, so this nests inside the attach
            // that `_py` stands for, and only counts one more use of the
            // thread state. `Python::attach` then finds a use left when it
            // releases its own, and detaches without destroying the thread
            // state. `on_runtime_thread_stop` releases this one.
            unsafe { ffi::PyGILState_Ensure() };
            keeping.set(ThreadStateKeeping::Kept);
        }
    });
}

/// Thread-start hook of the engine runtime: marks the thread as one whose
/// Python thread state [`py_attach`] keeps.
pub fn on_runtime_thread_start() {
    THREAD_STATE_KEEPING.set(ThreadStateKeeping::NotAttachedYet);
}

/// Thread-stop hook of the engine runtime: destroys the Python thread state
/// that [`py_attach`] kept for the thread.
pub fn on_runtime_thread_stop() {
    if THREAD_STATE_KEEPING.replace(ThreadStateKeeping::NotARuntimeThread)
        != ThreadStateKeeping::Kept
    {
        return;
    }
    // Once the interpreter is finalizing, this does not attach, and the
    // thread state is left for the interpreter to free.
    Python::try_attach(|_py| {
        // SAFETY: releases the `PyGILState_Ensure` of
        // `keep_runtime_thread_state`, which returned `PyGILState_LOCKED` as
        // the thread was attached. This attach's own release is then the
        // thread state's last, and destroys it.
        unsafe { ffi::PyGILState_Release(ffi::PyGILState_STATE::PyGILState_LOCKED) };
    });
}
