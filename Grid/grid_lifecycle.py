"""
Grid/grid_lifecycle.py — GRID MASTER OS: Grid Lifecycle Manager

Purpose
-------
Orchestrates the existing, independent grid/wake_manager.py to implement
the "activate-then-submit" model: the grid must be explicitly activated,
ALL currently-registered worker nodes are woken, and the grid only
becomes READY when every one of them is reachable. Task submission is
a SEPARATE, pre-existing path (grid_master.submit_task / dispatch /
Grid/task_center.py) that this module does not touch and does not
duplicate — it only gates *when* a caller should consider the grid fit
to receive work.

This module does NOT:
  - duplicate wake_manager.py's health-check/retry logic (it calls that
    module's public API only: refresh_worker_list(), wake_worker());
  - make "wake worker on task arrival" the primary model. That remains
    a narrow, secondary fallback living in master_entry.py's
    handle_poll(), for a worker that goes offline *after* activation
    and before its next dispatch. The primary, required path is:
    activate_grid() -> wake ALL workers -> READY/DEGRADED -> then
    tasks are submitted.
  - hardcode any worker id or URL. Every worker is discovered dynamically
    through node_registry.py (via wake_manager.refresh_worker_list()),
    so this scales from 3 to 60+ nodes with zero code changes.
  - build or assume any UI/dashboard. This is a backend/API module only;
    a dashboard is expected to poll get_grid_state() over HTTP via the
    endpoints added to master_entry.py.

States
------
INACTIVE       — grid has never been activated, or was deactivated.
WAKING         — activate_grid() is currently waking workers.
READY          — last activation woke ALL registered workers; strictly
                 "all", never "enough". A grid with zero registered
                 workers is NOT ready (see DEGRADED below) — there is
                 nothing to dispatch to, so it would be meaningless to
                 call that state ready.
DEGRADED       — last activation attempt left at least one registered
                 worker unreachable, OR there were zero registered
                 workers to wake at all (vacuous activation).
SHUTTING_DOWN  — deactivate_grid() is in progress (transient; the
                 module moves straight on to INACTIVE since deactivation
                 here is a logical state change only, not a network
                 operation — see deactivate_grid()).

Concurrency / idempotency
--------------------------
A single in-progress activation is tracked via `_activation_in_progress`
(a threading.Event combined with the result dict written by the
in-flight call). If activate_grid() is called while one is already
running, the new caller does NOT start a second wake sweep — it blocks
on the same Event and returns the result the in-flight call produced.
This is the "idempotent/concurrency-safe" requirement: with ~60 workers
and several callers (e.g. retries from a flaky dashboard), only one
wake sweep ever runs at a time.

Bounded concurrency
--------------------
wake_manager.py is deliberately sequential and documents that callers
needing concurrency should parallelize externally via a thread pool.
This module does exactly that: it wakes workers through a
concurrent.futures.ThreadPoolExecutor bounded by
GRIDMASTER_WAKE_CONCURRENCY (default 10) rather than one thread per
worker, so a 60-worker grid does not open 60 simultaneous sockets.
"""
from __future__ import annotations

import logging
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from enum import Enum
from typing import Any

try:
    from Grid import wake_manager as _wm  # when imported as Grid.grid_lifecycle
except ImportError:
    import wake_manager as _wm  # when imported as a top-level module (tests)

import node_registry as _nr

log = logging.getLogger("gridmaster.grid.grid_lifecycle")

# ── CONFIGURATION ────────────────────────────────────────────────

WAKE_CONCURRENCY = int(os.environ.get("GRIDMASTER_WAKE_CONCURRENCY", "10"))
GRID_READY_TIMEOUT = int(os.environ.get("GRIDMASTER_GRID_READY_TIMEOUT", "120"))


class GridState(str, Enum):
    INACTIVE = "inactive"
    WAKING = "waking"
    READY = "ready"
    DEGRADED = "degraded"
    SHUTTING_DOWN = "shutting_down"


# ── MODULE STATE ─────────────────────────────────────────────────

_lock = threading.RLock()
_state: GridState = GridState.INACTIVE
_last_activation_result: dict[str, Any] | None = None
_activation_in_progress = threading.Event()  # set while a sweep is running
_activation_result_ready = threading.Event()  # set when the in-flight result is written
_ready_wait_cv = threading.Condition()


def _now_iso() -> str:
    return datetime.now(timezone.utc).replace(tzinfo=None).isoformat()


def _empty_result(reason: str = "") -> dict[str, Any]:
    return {
        "total_workers": 0,
        "woke_count": 0,
        "already_online_count": 0,
        "failed_workers": [],
        "worker_results": [],
        "started_at": _now_iso(),
        "finished_at": _now_iso(),
        "reason": reason,
    }


# ══════════════════════════════════════════════════════════════
# PUBLIC API
# ══════════════════════════════════════════════════════════════

def activate_grid(concurrency: int | None = None) -> dict[str, Any]:
    """
    Activate the grid: wake every currently-registered worker and set
    the grid state based on the outcome.

    If an activation is already in progress when this is called, this
    call does NOT start a second wake sweep — it waits for the
    in-progress sweep to finish and returns that sweep's result. This
    makes repeated/concurrent activate_grid() calls safe.

    Returns
    -------
    {
      "state": "ready" | "degraded",
      "total_workers": int,
      "woke_count": int,
      "already_online_count": int,
      "failed_workers": [node_id, ...],
      "worker_results": [wake_worker() result dict, ...],
      "started_at": iso str,
      "finished_at": iso str,
      "joined_in_progress": bool,  # True if this call did not itself
                                    # start the sweep, only waited on it
    }
    """
    global _state, _last_activation_result
    with _lock:
        already_running = _activation_in_progress.is_set()
        if not already_running:
            _activation_in_progress.set()
            _activation_result_ready.clear()
            _state = GridState.WAKING

    if already_running:
        _activation_result_ready.wait(timeout=GRID_READY_TIMEOUT + 30)
        with _lock:
            result = dict(_last_activation_result or _empty_result("timed_out_waiting"))
        result["joined_in_progress"] = True
        return result

    return _run_claimed_sweep(concurrency)


def _run_claimed_sweep(concurrency: int | None) -> dict[str, Any]:
    """Run the sweep. Caller must already hold the in-progress claim."""
    global _state, _last_activation_result
    # This call owns the sweep.
    started_at = _now_iso()
    try:
        sweep = _wake_all_registered_workers(concurrency or WAKE_CONCURRENCY)
    except Exception as exc:
        log.error("activate_grid(): wake sweep raised: %s", exc)
        sweep = _empty_result(reason=f"wake sweep error: {exc}")

    finished_at = _now_iso()
    total = sweep["total_workers"]
    failed = sweep["failed_workers"]

    with _lock:
        if total == 0:
            _state = GridState.DEGRADED
        elif failed:
            _state = GridState.DEGRADED
        else:
            _state = GridState.READY

        result = {
            "state": _state.value,
            "total_workers": total,
            "woke_count": sweep["woke_count"],
            "already_online_count": sweep["already_online_count"],
            "failed_workers": failed,
            "worker_results": sweep["worker_results"],
            "started_at": started_at,
            "finished_at": finished_at,
            "joined_in_progress": False,
        }
        _last_activation_result = result
        _activation_result_ready.set()
        _activation_in_progress.clear()

    with _ready_wait_cv:
        _ready_wait_cv.notify_all()

    log.info("activate_grid(): state=%s total_workers=%d failed=%d",
              _state.value, total, len(failed))
    return result


_activation_seq = 0
_current_activation_id: str | None = None


def start_activation(concurrency: int | None = None) -> dict[str, Any]:
    """
    Non-blocking activation for HTTP callers. Starts activate_grid() on a
    background thread and returns immediately with an activation_id; the
    caller polls get_grid_state() while state is WAKING. If a sweep is
    already running, no new one starts and the existing id is returned
    with accepted=False.
    """
    global _activation_seq, _current_activation_id
    with _lock:
        if _activation_in_progress.is_set():
            return {"accepted": False, "state": GridState.WAKING.value,
                    "activation_id": _current_activation_id}
        _activation_seq += 1
        _current_activation_id = f"activation-{_activation_seq:03d}"
        activation_id = _current_activation_id
        # Claim the sweep synchronously so a racing second call sees it.
        _activation_in_progress.set()
        _activation_result_ready.clear()
        global _state
        _state = GridState.WAKING

    def _run() -> None:
        try:
            _run_claimed_sweep(concurrency)
        except Exception as exc:  # pragma: no cover - defensive
            log.error("background activation failed: %s", exc)

    threading.Thread(target=_run, name=f"grid-{activation_id}", daemon=True).start()
    return {"accepted": True, "state": GridState.WAKING.value,
            "activation_id": activation_id}


def wake_all_workers(concurrency: int | None = None) -> dict[str, Any]:
    """
    Standalone primitive: wake every registered worker and report the
    outcome, WITHOUT touching the grid's activation state. Useful for a
    caller that wants a wake sweep (e.g. a periodic health nudge)
    without re-running the full activate_grid() state machine.
    """
    return _wake_all_registered_workers(concurrency or WAKE_CONCURRENCY)


def _live_worker_health() -> dict[str, Any]:
    """
    Present-time worker health, derived from node_registry (heartbeat
    freshness) — NOT from the last activation result. A worker counts as
    online only if it is registered and its heartbeat is fresh.
    """
    try:
        registered = [n["node_id"] for n in _nr.list_all_nodes()
                      if n.get("role") == _nr.ROLE_WORKER]
        fresh = {n["node_id"] for n in _nr.get_available_nodes(role=_nr.ROLE_WORKER)}
    except Exception as exc:
        log.warning("live health lookup failed: %s", exc)
        return {"status": "unknown", "total_workers": 0, "online_workers": 0,
                "offline_workers": [], "error": str(exc)}
    offline = sorted(n for n in registered if n not in fresh)
    total = len(registered)
    if total == 0:
        status = "no_workers"
    elif not offline:
        status = "healthy"
    else:
        status = "degraded"
    return {"status": status, "total_workers": total,
            "online_workers": total - len(offline), "offline_workers": offline}


def get_grid_state() -> dict[str, Any]:
    """
    Non-blocking status read.

    - activation_state : outcome of the activation operation itself
                         (inactive / waking / ready / degraded / ...).
    - current_grid_health : live, present-time worker health.
    - state : the EFFECTIVE state. Equal to activation_state, except a
              grid whose activation said READY is reported DEGRADED the
              moment any registered worker is no longer online, so a
              dashboard never shows a stale READY.
    """
    with _lock:
        activation_state = _state
        last = dict(_last_activation_result) if _last_activation_result else None
        activation_id = _current_activation_id

    health = _live_worker_health()
    effective = activation_state
    if activation_state == GridState.READY and health["status"] != "healthy":
        effective = GridState.DEGRADED

    return {
        "state": effective.value,
        "activation_state": activation_state.value,
        "activation_id": activation_id,
        "total_workers": health["total_workers"],
        "online_workers": health["online_workers"],
        "current_grid_health": health,
        "last_activation_result": last,
    }


def wait_for_grid_ready(timeout_seconds: int | None = None) -> bool:
    """
    Block the calling thread until the grid state is READY, or until
    timeout_seconds elapses (default GRIDMASTER_GRID_READY_TIMEOUT).

    Returns True if the grid reached READY within the timeout, False
    otherwise (including if it settled into DEGRADED or INACTIVE).
    Does not itself trigger activation — callers must have already
    called activate_grid() (typically in another thread, or before
    calling this).
    """
    timeout = timeout_seconds if timeout_seconds is not None else GRID_READY_TIMEOUT
    deadline = time.monotonic() + timeout

    with _ready_wait_cv:
        while True:
            with _lock:
                if _state == GridState.READY and _live_worker_health()["status"] == "healthy":
                    return True
                # DEGRADED is a settled outcome: return immediately.
                # INACTIVE keeps waiting — an activation may be about to
                # start (e.g. triggered by another caller) until timeout.
                if _state == GridState.DEGRADED and \
                        not _activation_in_progress.is_set():
                    return False
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return False
            _ready_wait_cv.wait(timeout=min(remaining, 1.0))


def deactivate_grid() -> dict[str, Any]:
    """
    Deactivate the grid: logical state change only. This does NOT stop
    or unregister any worker in node_registry, and does NOT call out to
    Render or any other hosting provider to actually suspend a worker
    service — there is no such operation available to this module. It
    exists so a caller (e.g. an operator via the dashboard's API calls)
    can explicitly mark the grid as not-ready-for-work, e.g. before a
    maintenance window, after which a fresh activate_grid() is required
    before task submission should resume.
    """
    global _state
    with _lock:
        _state = GridState.SHUTTING_DOWN

    with _lock:
        _state = GridState.INACTIVE
        result = {
            "state": _state.value,
            "deactivated_at": _now_iso(),
            "workers_powered_off": False,
            "note": "Logical only: the grid no longer accepts work, but "
                    "worker services are NOT stopped or suspended.",
        }

    with _ready_wait_cv:
        _ready_wait_cv.notify_all()

    log.info("deactivate_grid(): grid marked INACTIVE")
    return result


# ══════════════════════════════════════════════════════════════
# PRIVATE HELPERS
# ══════════════════════════════════════════════════════════════

def _wake_all_registered_workers(pool_size: int) -> dict[str, Any]:
    """
    Discover every currently-registered worker (via wake_manager, which
    itself discovers them through node_registry — no hardcoded ids/URLs
    anywhere here), then wake them all using a bounded thread pool,
    since wake_manager.wake_worker() is deliberately sequential/blocking
    per call and explicitly invites a pooled caller.
    """
    started_at = _now_iso()
    node_ids = _wm.refresh_worker_list()

    if not node_ids:
        return {
            "total_workers": 0,
            "woke_count": 0,
            "already_online_count": 0,
            "failed_workers": [],
            "worker_results": [],
            "started_at": started_at,
            "finished_at": _now_iso(),
        }

    results: list[dict[str, Any]] = []
    pool_size = max(1, min(pool_size, len(node_ids)))

    with ThreadPoolExecutor(max_workers=pool_size, thread_name_prefix="grid-wake") as pool:
        futures = {pool.submit(_wm.wake_worker, nid): nid for nid in node_ids}
        for fut in as_completed(futures):
            nid = futures[fut]
            try:
                results.append(fut.result())
            except Exception as exc:
                log.error("wake_worker(%s) raised: %s", nid, exc)
                results.append({
                    "node_id": nid, "result": "error", "attempts": 0,
                    "elapsed_s": 0.0, "health": None, "error": str(exc),
                })

    woke_count = sum(1 for r in results if r["result"] == "woke_up")
    already_online_count = sum(1 for r in results if r["result"] == "already_online")
    failed_workers = [
        r["node_id"] for r in results
        if r["result"] not in ("woke_up", "already_online")
    ]

    return {
        "total_workers": len(node_ids),
        "woke_count": woke_count,
        "already_online_count": already_online_count,
        "failed_workers": failed_workers,
        "worker_results": results,
        "started_at": started_at,
        "finished_at": _now_iso(),
    }


def _reset_for_tests() -> None:
    """TESTING ONLY — reset module state between test cases."""
    global _state, _last_activation_result
    with _lock:
        _state = GridState.INACTIVE
        _last_activation_result = None
        _activation_in_progress.clear()
        _activation_result_ready.clear()
