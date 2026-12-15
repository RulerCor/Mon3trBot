"""Bound MemoryCompanion's optional recall without bypassing its injection policy."""
import asyncio
import re
import sqlite3
import threading
import time
from contextlib import contextmanager
from contextvars import ContextVar
from functools import wraps


_PING = re.compile(r"(?:在吗|在不在|有人吗|你好|hello|hi)[\s?!？！。~～]*", re.IGNORECASE)
_NORMAL_RECALL = 2.5
_DEEP_RECALL = 4.5
_FINALIZE_RESERVE = 1.25


def _fts_rows(store, conn, terms, limit, include_pending):
    if not store._fts_enabled or not (query := store._fts_match_query(terms)):
        return []
    pending_filter = "" if include_pending else "AND m.review_status != 'pending'"
    # Keep full records out of the FTS sort. Preserve the original score, tie
    # breakers and limit, then read the chosen rows in that exact order.
    conn.execute("SAVEPOINT akasha_fts_candidates")
    try:
        rowids = [row[0] for row in conn.execute(
            f"""
            SELECT m.rowid
            FROM memory_fts JOIN memories m ON m.id = memory_fts.memory_id
            WHERE memory_fts MATCH ? AND m.lifecycle != 'archived' {pending_filter}
            ORDER BY bm25(memory_fts), m.importance DESC,
                     COALESCE(NULLIF(m.occurred_at, ''), m.created_at) DESC
            LIMIT ?
            """,
            (query, max(1, int(limit or 1))),
        )]
        # The read transaction keeps ranked IDs and their payloads on one
        # snapshot even when a parallel writer updates lifecycle or visibility.
        rows = {}
        for start in range(0, len(rowids), 500):
            chunk = rowids[start:start + 500]
            placeholders = ",".join("?" for _ in chunk)
            for row in conn.execute(
                f"SELECT rowid AS _akasha_rowid, * FROM memories WHERE rowid IN ({placeholders})",
                chunk,
            ):
                rows[row[0]] = row
        return [rows[rowid] for rowid in rowids]
    finally:
        conn.execute("RELEASE akasha_fts_candidates")


def install_memory_latency(service):
    """Patch a loaded MemoryCompanion service. Return a restore function."""
    store = getattr(service, "store", None)
    handle = getattr(service, "handle_llm_request", None)
    search = getattr(service, "search_context_slots", None)
    fts = getattr(store, "_fts_candidate_rows", None)
    bundle = getattr(store, "_list_retrieval_candidate_bundle_sync", None)
    read_connection = getattr(store, "_read_connection_for_bundle", None)
    pooled_read = getattr(store, "_read_conn_sync", None)
    memory_request = getattr(service, "_message_requests_memory_context", None)
    personalized_request = getattr(service, "_message_requests_personalized_context", None)
    shared_routine = getattr(service, "_message_is_shared_routine_invocation", None)
    if not all(callable(method) for method in (
        handle, search, memory_request, personalized_request, shared_routine,
    )):
        return None
    if not callable(pooled_read) and not all(callable(method) for method in (fts, bundle, read_connection)):
        return None
    if getattr(handle, "_akasha_memory_latency_restore", None):
        return handle._akasha_memory_latency_restore

    request = ContextVar("memory_request_budget", default=None)
    sql_stop = ContextVar("memory_candidate_stop", default=None)

    @wraps(handle)
    async def bounded_request(event, req):
        # Memory 2.x already enforces its nested hook budget at the host entry.
        # Keep the existing reserve for explicit legacy overrides only.
        total = service.config.float("hook_request_budget_seconds", 0.0)
        deadline = time.monotonic() + total if total > 0 else float("inf")
        token = request.set((asyncio.current_task(), deadline))
        try:
            return await handle(event, req)
        finally:
            request.reset(token)

    @wraps(search)
    async def bounded_search(query, ctx, top_k=6, *, admin_read_all=False, time_intent=None):
        args = dict(admin_read_all=admin_read_all, time_intent=time_intent)
        active = request.get()
        if not active or active[0] is not asyncio.current_task() or admin_read_all:
            return await search(query, ctx, top_k, **args)

        def fallback(reason):
            service._last_retrieval_path_info = {"path": "skipped", "reason": reason}
            return [], [{"id": "", "reason": reason, "content": ""}], {}

        message = ctx.message_text or ""
        timed = bool(time_intent and time_intent.active)
        if not timed and _PING.fullmatch(message.strip()):
            return fallback("mon3tr_short_ping")
        deep = (
            timed
            or memory_request(message)
            or personalized_request(message)
            or shared_routine(message)
        )
        budget = min(_DEEP_RECALL if deep else _NORMAL_RECALL,
                     active[1] - time.monotonic() - _FINALIZE_RESERVE)
        if budget <= 0:
            return fallback("mon3tr_recall_budget")
        stopped = threading.Event()
        token = sql_stop.set(stopped)
        try:
            async with asyncio.timeout(budget):
                return await search(query, ctx, top_k, **args)
        except TimeoutError:
            return fallback("mon3tr_recall_budget")
        except (OSError, sqlite3.Error):
            return fallback("mon3tr_recall_unavailable")
        finally:
            stopped.set()
            sql_stop.reset(token)

    @wraps(fts)
    def narrow_fts(conn, terms, limit, include_pending):
        try:
            return _fts_rows(store, conn, terms, limit, include_pending)
        except sqlite3.Error:
            # Retain the store's fallback for alternate schema or corrupt FTS.
            stopped = sql_stop.get()
            return [] if stopped is not None and stopped.is_set() else fts(conn, terms, limit, include_pending)

    @wraps(bundle)
    def cancellable_bundle(*args, **kwargs):
        stopped = sql_stop.get()
        if stopped is None:
            return bundle(*args, **kwargs)
        conn, lock = read_connection()
        # Upstream holds this same RLock for the bundled reader. Clear the
        # handler before releasing it so unrelated searches/shutdown are safe.
        with lock:
            with cancellable_read(conn, stopped):
                return bundle(*args, **kwargs)

    @contextmanager
    def cancellable_read(conn, stopped):
        if stopped.is_set():
            raise sqlite3.OperationalError("memory candidate read cancelled")
        conn.set_progress_handler(stopped.is_set, 1000)
        try:
            yield conn
        finally:
            conn.set_progress_handler(None, 0)

    @contextmanager
    def pooled_read_with_cancellation():
        stopped = sql_stop.get()
        with pooled_read() as conn:
            if stopped is None:
                yield conn
            else:
                with cancellable_read(conn, stopped):
                    yield conn

    patches = [
        (service, "handle_llm_request", bounded_request),
        (service, "search_context_slots", bounded_search),
    ]
    if callable(pooled_read):
        # Memory 2.x owns the FTS schema and ranking, including visibility
        # filters and the rowid join. Attach cancellation to the active reader.
        patches.append((store, "_read_conn_sync", pooled_read_with_cancellation))
    else:
        patches.extend([
            (store, "_fts_candidate_rows", narrow_fts),
            (store, "_list_retrieval_candidate_bundle_sync", cancellable_bundle),
        ])
    missing = object()
    previous = [(obj, name, replacement, vars(obj).get(name, missing))
                for obj, name, replacement in patches]

    def restore():
        for obj, name, replacement, original in previous:
            if vars(obj).get(name) is replacement:
                if original is missing:
                    delattr(obj, name)
                else:
                    setattr(obj, name, original)

    bounded_request._akasha_memory_latency_restore = restore
    for obj, name, replacement in patches:
        setattr(obj, name, replacement)
    return restore
