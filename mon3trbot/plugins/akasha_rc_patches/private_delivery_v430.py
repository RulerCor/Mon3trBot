"""Persist confirmed private replies after AstrBot 4.30 commits its history."""

import sys
from functools import wraps


def install_private_delivery_v430():
    from astrbot import __version__

    if __version__ != "4.30.3":
        return None
    module = sys.modules.get(
        "data.plugins.astrbot_plugin_private_companion.final_response_persistence"
    )
    mixin = getattr(module, "FinalResponsePersistenceMixin", None)
    original = getattr(mixin, "_stage_delivered_assistant_for_official_history", None)
    if not callable(original) or getattr(original, "_mon3tr_private_delivery_v430", False):
        return None

    @wraps(original)
    def stage(companion, *, event, assistant_response):
        # Native non-streaming history has already been committed by respond.
        # Use Companion's existing confirmed-delivery database append path.
        if (getattr(event, "_mon3tr_private_responding", False)
                and not companion._event_uses_streaming_result(event)):
            return False
        return original(companion, event=event, assistant_response=assistant_response)

    stage._mon3tr_private_delivery_v430 = True
    mixin._stage_delivered_assistant_for_official_history = stage

    def restore():
        if mixin._stage_delivered_assistant_for_official_history is stage:
            mixin._stage_delivered_assistant_for_official_history = original

    return restore
