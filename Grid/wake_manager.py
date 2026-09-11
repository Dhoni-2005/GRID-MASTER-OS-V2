"""
grid/wake_manager.py — GRID MASTER OS
Artifact: wake_manager.py
Package:  grid
Path:     grid/wake_manager.py
Status:   [NEW] Independent module — not yet integrated into master_entry.py,
          worker_runtime.py, or worker_server.py. Built for standalone use
          and review, per explicit instruction.

Purpose
-------
Track the availability of worker nodes and manage waking them from
Render's free-tier idle sleep. This module is deliberately independent:
it does not call into grid_master.py's dispatch logic, does not touch
Grid/dispatcher.py, and is not wired into any existing HTTP handler.

Architecture findings this module is built on (confirmed by direct
inspection, not assumed)
----------------------------------------------------------------------
• node_registry.py already stores each node's `url` field at
  registration time (see node_registry.register(..., url=...)), and
  exposes list_all_nodes() / get_node(node_id) to read it back. This
  module reuses that as its source of worker URLs — it does NOT
  introduce a second, parallel worker registry. If a node's URL is
  empty (not supplied at registration), that node simply cannot be
  health-checked or woken by this module; that is surfaced as a
  distinct state (URL_MISSING), not silently skipped.

• Grid/worker_server.py exposes GET /worker/health as the confirmed
  liveness endpoint (grep-verified: `@app.route("/worker/health",
  methods=["GET"])`). This module targets that path — not a guessed
  "/health" — because that is what is actually deployed on worker
  nodes.

• Grid/client.py already contains an HTTP client, but it speaks the
  Phase 7 wire protocol (register/poll/heartbeat/result) and is not
  appropriate for a simple GET health probe. This module uses only the
  Python standard library (urllib) for its own HTTP calls, keeping it
  fully independent of Grid/client.py and avoiding any dependency on
  which task-dispatch architecture is eventually chosen.

Worker states
-------------
ONLINE       — health check succeeded
OFFLINE      — health check failed after all retries (likely asleep
               and did not wake in time, or genuinely down)
WAKING       — a wake attempt is currently in progress for this node
UNREACHABLE  — DNS/connection-level failure (distinct from a clean
               HTTP error response, which is treated as OFFLINE)
UNKNOWN      — no health check has been attempted yet for this node
URL_MISSING  — node is registered but has no url on record; cannot be
               probed by this module

Configuration (environment variables — repository-consistent pattern,
matching GRIDMASTER_* naming used throughout grid/config.py)
------------------------------------------------------------
GRIDMASTER_WAKE_TIMEOUT_SECONDS   — per-request HTTP timeout (default 10)
GRIDMASTER_WAKE_MAX_RETRIES       — retry attempts per wake (default 5)
GRIDMASTER_WAKE_RETRY_DELAY       — seconds between retries (default 6)

Thread safety
-------------
A single module-level lock guards the in-memory state dict. No
background threads are started by this module — all operations are
synchronous, matching the "avoid unnecessary background threads unless
the existing architecture strongly supports them" instruction. Render
free-tier cold starts typically take 30-50 seconds; callers needing to
wake many workers concurrently should call wake_worker() from their own
thread pool rather than this module spawning one internally.
"""
from __future__ import annotations

import logging
import os
import threading
import time
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Any

import node_registry as _nr

log = logging.getLogger("gridmaster.grid.wake_manager")

# ── CONFIGURATION ─────────────────────────────────────────────

TIMEOUT_SECONDS = int(os.environ.get("GRIDMASTER_WAKE_TIMEOUT_SECONDS", "10"))
MAX_RETRIES     = int(os.environ.get("GRIDMASTER_WAKE_MAX_RETRIES", "5"))
RETRY_DELAY     = int(os.environ.get("GRIDMASTER_WAKE_RETRY_DELAY", "6"))

HEALTH_PATH = "/worker/health"  # confirmed via Grid/worker_server.py, not guessed


# ── STATES ────────────────────────────────────────────────────

class WorkerState(str, Enum):
    ONLINE      = "online"
    OFFLINE     = "offline"
    WAKING      = "waking"
    UNREACHABLE = "unreachable"
    UNKNOWN     = "unknown"
    URL_MISSING = "url_missing"


@dataclass
class WorkerHealth:
    """In-memory health record for one worker node."""
    node_id:            str
    url:                str
    state:              WorkerState = WorkerState.UNKNOWN
    last_check_at:      str | None  = None
    last_success_at:    str | None  = None
    last_error:         str | None  = None
    consecutive_failures: int       = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "node_id":              self.node_id,
            "url":                  self.url,
            "state":                self.state.value,
            "last_check_at":        self.last_check_at,
            "last_success_at":      self.last_success_at,
            "last_error":           self.last_error,
            "consecutive_failures": self.consecutive_failures,
        }


# ── MODULE STATE ──────────────────────────────────────────────

_lock: threading.Lock = threading.Lock()
_health: dict[str, WorkerHealth] = {}


# ══════════════════════════════════════════════════════════════
# PUBLIC API
# ══════════════════════════════════════════════════════════════

def refresh_worker_list() -> list[str]:
    """
    Sync the in-memory health table with node_registry's actual worker
    nodes. Does not perform any health checks — just ensures every
    currently-registered worker has a tracking entry, and removes
    entries for nodes no longer in node_registry.

    Returns
    -------
    List of node_ids now being tracked.
    """
    nodes = _nr.get_available_nodes(role=_nr.ROLE_WORKER) or _nr.list_all_nodes()
    worker_nodes = [n for n in nodes if n.get("role") == _nr.ROLE_WORKER] if nodes else []

    with _lock:
        current_ids = {n["node_id"] for n in worker_nodes}

        # Add new nodes
        for n in worker_nodes:
            node_id = n["node_id"]
            url     = n.get("url", "") or ""
            if node_id not in _health:
                state = WorkerState.UNKNOWN if url else WorkerState.URL_MISSING
                _health[node_id] = WorkerHealth(node_id=node_id, url=url, state=state)
            else:
                # URL may have changed on re-registration
                _health[node_id].url = url
                if not url and _health[node_id].state != WorkerState.URL_MISSING:
                    _health[node_id].state = WorkerState.URL_MISSING

        # Remove nodes no longer registered
        stale = [nid for nid in _health if nid not in current_ids]
        for nid in stale:
            del _health[nid]

        return list(_health.keys())


def get_worker_health(node_id: str) -> dict[str, Any] | None:
    """
    Return the current health record for one worker, or None if the
    node is not being tracked (not registered, or refresh_worker_list()
    has not been called since it registered).
    """
    with _lock:
        record = _health.get(node_id)
        return record.to_dict() if record else None


def get_all_worker_health() -> list[dict[str, Any]]:
    """Return health records for every currently tracked worker."""
    with _lock:
        return [r.to_dict() for r in _health.values()]


def check_worker(node_id: str, timeout_seconds: int | None = None) -> dict[str, Any]:
    """
    Perform a single health check against one worker's /worker/health
    endpoint. Does not retry — see wake_worker() for retry behaviour.

    Parameters
    ----------
    node_id         : the worker to check
    timeout_seconds : override GRIDMASTER_WAKE_TIMEOUT_SECONDS for this
                      call only

    Returns
    -------
    Updated WorkerHealth dict for this node.

    Raises
    ------
    ValueError if node_id is not tracked (call refresh_worker_list() first,
    or the node was never registered).
    """
    with _lock:
        record = _health.get(node_id)
    if record is None:
        raise ValueError(f"Unknown worker node_id: {node_id}")

    if not record.url:
        with _lock:
            record.state = WorkerState.URL_MISSING
            record.last_check_at = _now_iso()
        log.warning("Worker health check skipped: node=%s has no URL on record", node_id)
        return record.to_dict()

    effective_timeout = timeout_seconds if timeout_seconds is not None else TIMEOUT_SECONDS
    log.info("Worker health check started: node=%s", node_id)
    ok, error = _probe(record.url, effective_timeout)

    with _lock:
        record.last_check_at = _now_iso()
        if ok:
            record.state             = WorkerState.ONLINE
            record.last_success_at   = record.last_check_at
            record.last_error        = None
            record.consecutive_failures = 0
            log.info("Worker already online: node=%s", node_id)
        else:
            record.consecutive_failures += 1
            record.last_error = error
            if "unreachable" in (error or "").lower():
                record.state = WorkerState.UNREACHABLE
            else:
                record.state = WorkerState.OFFLINE
            log.info("Worker appears unavailable: node=%s error=%s", node_id, error)
        return record.to_dict()


def wake_worker(node_id: str,
                timeout_seconds: int | None = None,
                max_retries:     int | None = None,
                retry_delay:     int | None = None) -> dict[str, Any]:
    """
    Attempt to wake one worker node, retrying with a delay between
    attempts to allow a Render free-tier cold start to complete.

    Parameters
    ----------
    node_id         : the worker to wake
    timeout_seconds : override GRIDMASTER_WAKE_TIMEOUT_SECONDS
    max_retries      : override GRIDMASTER_WAKE_MAX_RETRIES
    retry_delay      : override GRIDMASTER_WAKE_RETRY_DELAY

    Returns
    -------
    {
      "node_id":     str,
      "result":      "already_online" | "woke_up" | "timed_out" |
                     "unreachable" | "url_missing",
      "attempts":    int,
      "elapsed_s":   float,
      "health":      <WorkerHealth dict>,
    }

    Never raises for a genuinely unreachable or non-waking node — those
    are reported as structured results, not exceptions. Raises ValueError
    only for a node_id that was never registered at all.
    """
    with _lock:
        if node_id not in _health:
            raise ValueError(f"Unknown worker node_id: {node_id}")

    timeout = timeout_seconds if timeout_seconds is not None else TIMEOUT_SECONDS
    retries = max_retries      if max_retries      is not None else MAX_RETRIES
    delay   = retry_delay      if retry_delay      is not None else RETRY_DELAY

    start = time.monotonic()

    # First check: is it already online? No need to "wake" it.
    first = check_worker(node_id, timeout_seconds=timeout)
    if first["state"] == WorkerState.ONLINE.value:
        return {
            "node_id":   node_id,
            "result":    "already_online",
            "attempts":  1,
            "elapsed_s": round(time.monotonic() - start, 2),
            "health":    first,
        }

    if first["state"] == WorkerState.URL_MISSING.value:
        # The node IS registered and known — it simply has no URL on
        # record, which is a distinct condition from "node not found"
        # (that case raises ValueError above, before reaching here).
        return {
            "node_id":   node_id,
            "result":    "url_missing",
            "attempts":  1,
            "elapsed_s": round(time.monotonic() - start, 2),
            "health":    first,
        }

    with _lock:
        _health[node_id].state = WorkerState.WAKING
    log.info("Worker wake attempt started: node=%s max_retries=%d", node_id, retries)

    attempts = 1
    for attempt in range(1, retries + 1):
        attempts = attempt + 1
        log.info("Retry attempt %d/%d: node=%s", attempt, retries, node_id)
        time.sleep(delay)
        result = check_worker(node_id, timeout_seconds=timeout)
        if result["state"] == WorkerState.ONLINE.value:
            log.info("Worker successfully available: node=%s after %d attempt(s)",
                     node_id, attempts)
            return {
                "node_id":   node_id,
                "result":    "woke_up",
                "attempts":  attempts,
                "elapsed_s": round(time.monotonic() - start, 2),
                "health":    result,
            }

    final = get_worker_health(node_id)
    outcome = "unreachable" if final and final["state"] == WorkerState.UNREACHABLE.value \
              else "timed_out"
    log.info("Worker wake timed out: node=%s attempts=%d", node_id, attempts)
    return {
        "node_id":   node_id,
        "result":    outcome,
        "attempts":  attempts,
        "elapsed_s": round(time.monotonic() - start, 2),
        "health":    final,
    }


def check_all_workers() -> list[dict[str, Any]]:
    """
    Run a single health check pass (no retries) across every tracked
    worker. Scales to arbitrary worker counts — each check is
    independent and sequential; callers wanting concurrency should
    parallelize externally (e.g. a thread pool calling check_worker()
    per node), which this module deliberately does not do itself.

    Returns
    -------
    List of WorkerHealth dicts, one per tracked worker.
    """
    refresh_worker_list()
    with _lock:
        node_ids = list(_health.keys())

    results = []
    for node_id in node_ids:
        try:
            results.append(check_worker(node_id))
        except ValueError:
            continue
    return results


def wake_all_workers(timeout_seconds: int | None = None,
                     max_retries:     int | None = None,
                     retry_delay:     int | None = None) -> list[dict[str, Any]]:
    """
    Attempt to wake every currently tracked worker, sequentially.

    This is intentionally simple and sequential — with ~56 target
    workers, a naive sequential wake at up to (retries * delay) seconds
    each could take a long time in the worst case. That tradeoff is
    accepted here rather than introducing background threading, per
    the instruction to keep the first version simple and reviewable;
    concurrent waking is a natural, separate enhancement once this
    module is integrated and its behaviour has been validated.

    Returns
    -------
    List of wake_worker() result dicts, one per tracked worker.
    """
    refresh_worker_list()
    with _lock:
        node_ids = list(_health.keys())

    results = []
    for node_id in node_ids:
        try:
            results.append(wake_worker(node_id, timeout_seconds, max_retries, retry_delay))
        except ValueError:
            continue
    return results


# ══════════════════════════════════════════════════════════════
# PRIVATE HELPERS
# ══════════════════════════════════════════════════════════════

def _probe(url: str, timeout_seconds: int | None = None) -> tuple[bool, str | None]:
    """
    Perform one GET request to {url}/worker/health.
    Returns (success, error_message). Never raises.
    """
    effective_timeout = timeout_seconds if timeout_seconds is not None else TIMEOUT_SECONDS
    target = url.rstrip("/") + HEALTH_PATH
    try:
        req = urllib.request.Request(target, method="GET")
        with urllib.request.urlopen(req, timeout=effective_timeout) as resp:
            return (200 <= resp.status < 300), None
    except urllib.error.HTTPError as exc:
        return False, f"HTTP {exc.code}: {exc.reason}"
    except urllib.error.URLError as exc:
        return False, f"unreachable: {exc.reason}"
    except Exception as exc:
        return False, f"unexpected error: {exc}"


def _now_iso() -> str:
    return datetime.now(timezone.utc).replace(tzinfo=None).isoformat()


def _reset_for_tests() -> None:
    """TESTING ONLY — clear all in-memory tracking state."""
    with _lock:
        _health.clear()
