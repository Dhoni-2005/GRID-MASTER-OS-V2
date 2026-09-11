"""
grid/task_center.py — GRID MASTER OS
Artifact: task_center.py
Package:  grid
Path:     grid/task_center.py
Status:   [NEW] Independent module — not yet integrated into master_entry.py,
          Grid/dispatcher.py, or any HTTP handler. Built for standalone use
          and review, per explicit instruction.

Purpose
-------
Provide a clean, user-facing interface for creating, listing, inspecting,
and cancelling tasks — backed entirely by the existing database and
coordinator functions. This module introduces no new storage: it is a
thin wrapper around grid_master.py and database.py, reusing their exact
terminology and status values rather than inventing a parallel system.

Architecture findings this module is built on (confirmed by direct
inspection, not assumed)
----------------------------------------------------------------------
• Task storage already exists in database.py's `tasks` table, created
  via create_task() and read via get_task() / list_tasks(). This module
  does NOT create a second table or a second task model — every task
  this module returns IS a row from that same table, via the same
  functions grid_master.py itself uses.

• grid_master.py already exposes submit_task(), list_tasks(), and
  task_status() — this module calls those directly rather than
  reimplementing task creation or querying.

• Task status values already in use (grep-confirmed against
  database.py and grid_master.py): "pending" (the schema default),
  "dispatched", "completed", and status values written by
  record_success()/record_failure() at the fail/complete boundary.
  This module adds exactly one new status value not previously used
  anywhere in the schema: "cancelled" — required for the cancellation
  feature requested, and chosen to be unambiguous and non-colliding
  with any existing value. No other new status values are introduced.

• grid_master.dispatch() and Grid/dispatcher.py are NOT called anywhere
  in this module. Per explicit instruction, this module's scope ends at
  create/store/list/get/cancel — it does not decide which of the
  repository's multiple partially-connected dispatch paths (Phase 1
  grid_master.dispatch(), or the dormant Phase 7 Grid/dispatcher.py) is
  correct to invoke. That decision is out of scope here.

Task lifecycle as actually implemented in this repository (not the
idealized CREATED→PENDING→DISPATCHED→RUNNING→COMPLETED chain from the
request — matching what the schema and grid_master.py actually do):

  pending  --[grid_master.dispatch(), external to this module]-->  dispatched
  pending / dispatched  --[grid_master.record_success()]-->  completed
  pending / dispatched  --[grid_master.record_failure()]-->  failed (or
       "abandoned" after repeated failures — set by grid_master.py's own
       failure-handling logic, not duplicated here)
  pending  --[cancel_task(), this module]-->  cancelled  (only permitted
       from "pending" — a task already dispatched or further along is
       not safely cancellable via this module; see cancel_task() docstring)

There is no separate "CREATED" or "RUNNING" status anywhere in the
existing schema — this module does not introduce them, to avoid a
second, conflicting status vocabulary.
"""
from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Any

import database as _db
import grid_master as _gm

log = logging.getLogger("gridmaster.grid.task_center")

# ── STATUS VALUES ─────────────────────────────────────────────
# Reuses exactly what the existing schema/coordinator already use,
# plus one new addition ("cancelled") documented above.

STATUS_PENDING    = "pending"     # schema default (database.py)
STATUS_DISPATCHED = "dispatched"  # set by grid_master.dispatch()
STATUS_COMPLETED  = "completed"   # set by grid_master.record_success()
STATUS_FAILED     = "failed"      # set by grid_master.record_failure()
STATUS_ABANDONED  = "abandoned"   # set by grid_master.py after repeated failures
STATUS_CANCELLED  = "cancelled"   # new — this module only

VALID_STATUSES = {
    STATUS_PENDING, STATUS_DISPATCHED, STATUS_COMPLETED,
    STATUS_FAILED, STATUS_ABANDONED, STATUS_CANCELLED,
}

# Only these statuses are safe to cancel from — a task that is
# dispatched or further along may already be executing remotely, and
# this repository has no confirmed-safe remote cancellation mechanism.
CANCELLABLE_STATUSES = {STATUS_PENDING}

MAX_TITLE_LENGTH = 500
MAX_PRIORITY     = 10
MIN_PRIORITY     = 1


# ══════════════════════════════════════════════════════════════
# PUBLIC API
# ══════════════════════════════════════════════════════════════

def create_task(title:       str,
                input_data:  str            = "",
                project_id:  int | None     = None,
                priority:    int            = 5,
                task_type:   str | None     = None) -> dict[str, Any]:
    """
    Create a new task. Thin wrapper around grid_master.submit_task() —
    does not write to the database directly.

    Parameters
    ----------
    title       : required, non-empty, max 500 characters
    input_data  : task payload/instructions (may be empty)
    project_id  : existing project to attach to; auto-creates/reuses
                  a default project if omitted (matches
                  grid_master.submit_task()'s existing behaviour)
    priority    : 1-10, default 5
    task_type   : optional free-text label. Not a schema column —
                  the existing `tasks` table has no task_type field
                  (confirmed by inspection); if provided, it is
                  recorded as a prefix in the stored title rather
                  than silently dropped or invented as a new column,
                  since altering the schema is out of scope here.

    Returns
    -------
    {"created": bool, "task": <task dict>} on success, or
    {"created": False, "error": <reason>} on validation failure.

    Raises
    ------
    Nothing — all failures are returned as structured results.
    """
    error = _validate_task_fields(title, priority)
    if error:
        return {"created": False, "error": error}

    effective_title = f"[{task_type}] {title}" if task_type else title

    try:
        task = _gm.submit_task(
            title      = effective_title,
            input_data = input_data,
            project_id = project_id,
            priority   = priority,
        )
    except Exception as exc:
        log.error("create_task: submit_task() raised: %s", exc)
        return {"created": False, "error": str(exc)}

    log.info("Task created: id=%s title=%s", task.get("id"), title)
    return {"created": True, "task": task}


def get_task(task_id: int) -> dict[str, Any]:
    """
    Retrieve full details for one task, including notes.
    Thin wrapper around grid_master.task_status().

    Returns
    -------
    {"found": True, "task": {...}, "notes": [...]} or
    {"found": False, "error": "..."}
    """
    result = _gm.task_status(task_id)
    if "error" in result:
        return {"found": False, "error": result["error"]}
    return {"found": True, "task": result["task"], "notes": result.get("notes", [])}


def list_tasks(project_id: int | None = None,
              status:      str | None = None) -> dict[str, Any]:
    """
    List tasks, optionally filtered by project and/or status.
    Thin wrapper around grid_master.list_tasks().

    Parameters
    ----------
    project_id : restrict to one project (None = all)
    status     : restrict to one status (None = all). Must be one of
                 VALID_STATUSES if provided.

    Returns
    -------
    {"tasks": [...], "count": int} on success, or
    {"tasks": [], "count": 0, "error": "..."} if status is invalid.
    """
    if status is not None and status not in VALID_STATUSES:
        return {
            "tasks": [], "count": 0,
            "error": f"Invalid status '{status}'. Valid values: {sorted(VALID_STATUSES)}",
        }

    tasks = _gm.list_tasks(project_id=project_id, status=status)
    return {"tasks": tasks, "count": len(tasks)}


def cancel_task(task_id: int, reason: str = "") -> dict[str, Any]:
    """
    Cancel a task, if it is still in a cancellable state.

    Only tasks in "pending" status can be cancelled by this module —
    a task that has already been dispatched may be executing on a
    remote worker, and this repository has no confirmed mechanism to
    safely interrupt that (see module docstring). Attempting to cancel
    a non-pending task returns a structured failure, not an exception.

    Parameters
    ----------
    task_id : the task to cancel
    reason  : optional free-text reason, recorded as a task note via
              the existing database.write_note() function

    Returns
    -------
    {"cancelled": bool, "task_id": int, "reason": str | None} on
    success, or {"cancelled": False, "error": "..."} on failure.
    """
    task = _db.get_task(task_id)
    if task is None:
        return {"cancelled": False, "error": f"Task {task_id} not found"}

    current_status = task.get("status")
    if current_status not in CANCELLABLE_STATUSES:
        return {
            "cancelled": False,
            "error": (
                f"Task {task_id} is in status '{current_status}' and cannot be "
                f"cancelled — only tasks in {sorted(CANCELLABLE_STATUSES)} are "
                f"cancellable via this module."
            ),
        }

    _db.update_task_status(task_id, STATUS_CANCELLED)
    if reason:
        try:
            _db.write_note(task_id, "task_center", f"Cancelled: {reason}")
        except Exception as exc:
            log.warning("cancel_task: write_note() failed (non-fatal): %s", exc)

    log.info("Task cancelled: id=%s reason=%s", task_id, reason or "(none given)")
    return {"cancelled": True, "task_id": task_id, "reason": reason or None}


def get_task_counts(project_id: int | None = None) -> dict[str, int]:
    """
    Return a count of tasks per status, for the given project (or all
    projects if omitted). Convenience aggregation over list_tasks() —
    performs no new queries beyond what list_tasks() already does.

    Returns
    -------
    {status_name: count, ...} for every status that has at least one
    task; statuses with zero tasks are omitted, not zero-filled.
    """
    all_tasks = _gm.list_tasks(project_id=project_id, status=None)
    counts: dict[str, int] = {}
    for t in all_tasks:
        status = t.get("status", "unknown")
        counts[status] = counts.get(status, 0) + 1
    return counts


def validate_task_input(title: str, priority: int) -> dict[str, Any]:
    """
    Run the same validation create_task() applies, without creating
    anything. Useful for a caller (e.g. a future API layer) that wants
    to validate before committing to task creation.

    Returns
    -------
    {"valid": True} or {"valid": False, "error": "..."}
    """
    error = _validate_task_fields(title, priority)
    if error:
        return {"valid": False, "error": error}
    return {"valid": True}


# ══════════════════════════════════════════════════════════════
# PRIVATE HELPERS
# ══════════════════════════════════════════════════════════════

def _validate_task_fields(title: str, priority: int) -> str | None:
    """
    Validate task creation fields. Returns an error string, or None
    if the fields are valid.
    """
    if not title or not title.strip():
        return "title is required and cannot be empty"
    if len(title) > MAX_TITLE_LENGTH:
        return f"title exceeds maximum length of {MAX_TITLE_LENGTH} characters"
    try:
        priority = int(priority)
    except (TypeError, ValueError):
        return "priority must be an integer"
    if not (MIN_PRIORITY <= priority <= MAX_PRIORITY):
        return f"priority must be between {MIN_PRIORITY} and {MAX_PRIORITY}"
    return None


def _now_iso() -> str:
    return datetime.now(timezone.utc).replace(tzinfo=None).isoformat()
