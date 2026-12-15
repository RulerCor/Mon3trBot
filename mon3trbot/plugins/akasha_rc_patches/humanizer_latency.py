"""Bound the optional example lookup inside Humanizer's request hook."""

import asyncio
import logging
from contextvars import ContextVar
from functools import wraps
from math import isfinite
from time import perf_counter

EXAMPLE_LOOKUP_BUDGET = 2.0
SLOW_STAGE_MS = 500
_INHERITED = object()


def install_humanizer_latency(plugin, *, logger=None, budget=EXAMPLE_LOOKUP_BUDGET):
    """Wrap one Humanizer instance and return its restore callback, if supported."""
    lookup = getattr(plugin, "_retrieve_examples", None)
    if not callable(lookup):
        return None
    installed = getattr(lookup, "_mon3tr_latency_restore", None)
    if installed is not None:
        return installed
    if not isfinite(budget) or budget <= 0:
        raise ValueError("Humanizer example lookup budget must be finite and positive")

    logger = logger or logging.getLogger(__name__)
    in_lookup = ContextVar("mon3tr_humanizer_lookup", default=False)
    active_tasks = set()
    patches = []

    def report(stage, started, outcome):
        elapsed_ms = round((perf_counter() - started) * 1000)
        log = logger.info if elapsed_ms >= SLOW_STAGE_MS or outcome == "budget" else logger.debug
        log("[Mon3trBot][Humanizer] example_stage=%s outcome=%s elapsed_ms=%d",
            stage, outcome, elapsed_ms)

    def timed(original, stage):
        @wraps(original)
        async def measured(*args, **kwargs):
            if not in_lookup.get():
                return await original(*args, **kwargs)
            started = perf_counter()
            outcome = "ok"
            try:
                return await original(*args, **kwargs)
            except asyncio.CancelledError:
                outcome = "cancelled"
                raise
            except TimeoutError:
                outcome = "timeout"
                raise
            except Exception:
                outcome = "error"
                raise
            finally:
                report(stage, started, outcome)

        return measured

    def replace(target, name, replacement):
        previous = vars(target).get(name, _INHERITED)
        setattr(target, name, replacement)
        patches.append((target, name, previous, replacement))

    def restore():
        for target, name, previous, replacement in reversed(patches):
            if getattr(target, name, None) is replacement:
                if previous is _INHERITED:
                    delattr(target, name)
                else:
                    setattr(target, name, previous)

    def lookup_finished(task):
        active_tasks.discard(task)
        if not task.cancelled():
            task.exception()

    async def run_lookup(*args, **kwargs):
        token = in_lookup.set(True)
        try:
            return await lookup(*args, **kwargs)
        finally:
            in_lookup.reset(token)

    @wraps(lookup)
    async def bounded_lookup(*args, **kwargs):
        started = perf_counter()
        task = asyncio.create_task(run_lookup(*args, **kwargs))
        active_tasks.add(task)
        task.add_done_callback(lookup_finished)
        outcome = "error"
        try:
            done, _ = await asyncio.wait((task,), timeout=budget)
            if not done:
                outcome = "budget"
                return ""
            section = task.result()
            outcome = "ok" if section else "empty"
            return section
        except asyncio.CancelledError:
            outcome = "cancelled"
            raise
        except Exception:
            return ""
        finally:
            if not task.done():
                # Cancellation cleanup can outlast this request. The upstream cache
                # shields its producer, leaving it under the existing provider timeout.
                task.cancel()
            report("total", started, outcome)

    bounded_lookup._mon3tr_latency_restore = restore
    for target, name, stage in (
        (plugin, "_get_last_messages", "cron_history"),
        (plugin, "_ensure_kb", "kb_ready"),
        (plugin, "_rerank_drift", "rerank_ready"),
        (plugin, "_kb_retrieve_section", "provider_lookup"),
        (getattr(plugin, "_retrieve_cache", None), "get_or_create", "cache_wait"),
    ):
        original = getattr(target, name, None)
        if callable(original):
            replace(target, name, timed(original, stage))
    replace(plugin, "_retrieve_examples", bounded_lookup)
    return restore
