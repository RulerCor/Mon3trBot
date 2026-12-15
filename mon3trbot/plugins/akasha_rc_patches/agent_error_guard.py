"""Compatibility for text-only agent requests and WeChat group error replies."""

from contextlib import aclosing
from functools import wraps
from inspect import signature

from .group_dialogue import wechat_group
from .group_proactive import INTERJECTION


GROUP_ERROR_REPLY = "刚才没能回上来，等会儿再问我一下吧。"
_INTERJECTION_ERROR = "_mon3tr_interjection_error_reply"


def _failed_interjection(event, message):
    error_reply = event.get_extra(_INTERJECTION_ERROR)
    return bool(error_reply and message and message.get_plain_text() == error_reply)


def _safe_error_text(original):
    @wraps(original)
    def get_error_text(event):
        custom = original(event)
        if event is None or not wechat_group(event):
            return custom
        reply = custom or GROUP_ERROR_REPLY
        if event.get_extra(INTERJECTION) is not None:
            event.set_extra(_INTERJECTION_ERROR, reply)
        return reply

    return get_error_text


def _guard_stage_process(original_process, *, clear_error_marker):
    @wraps(original_process)
    async def process(self, event, *args, **kwargs):
        if not wechat_group(event) or event.get_extra(INTERJECTION) is None:
            async with aclosing(original_process(self, event, *args, **kwargs)) as responses:
                async for item in responses:
                    yield item
            return
        previous_send = event.send

        @wraps(previous_send)
        async def send(message, *args, **kwargs):
            # Stage exceptions can send directly, bypassing the result pipeline.
            if not _failed_interjection(event, message):
                return await previous_send(message, *args, **kwargs)
            if clear_error_marker:
                event.set_extra(_INTERJECTION_ERROR, None)

        event.send = send
        try:
            async with aclosing(original_process(self, event, *args, **kwargs)) as responses:
                async for item in responses:
                    yield item
        finally:
            if event.send is send:
                event.send = previous_send

    return process


def _runtime_patches(internal):
    from astrbot.core import agent_output

    original_present = agent_output.present_turn

    @wraps(original_present)
    async def present_turn(turn, *args, **kwargs):
        event = turn.input.event
        async with aclosing(original_present(turn, *args, **kwargs)) as responses:
            async for chain in responses:
                # Only the terminal failure branch calls the error text helper.
                if _failed_interjection(event, chain):
                    event.set_extra(_INTERJECTION_ERROR, None)
                else:
                    yield chain

    return [
        (agent_output, "present_turn", original_present, present_turn),
        (internal, "present_turn", internal.present_turn, present_turn),
    ], (agent_output, internal)


def _legacy_patches(internal):
    from astrbot.core import astr_agent_run_util as run_util
    from astrbot.core.agent.runners import tool_loop_agent_runner as runner

    runner_cls = runner.ToolLoopAgentRunner
    stage_cls = internal.InternalAgentSubStage
    original_reset = runner_cls.reset
    reset_signature = signature(original_reset)
    original_run = run_util.run_agent
    original_send_error = stage_cls._send_llm_error_message

    @wraps(original_reset)
    async def reset(self, *args, **kwargs):
        bound = reset_signature.bind(self, *args, **kwargs)
        if (bound.arguments.get("tool_schema_mode") == "skills_like"
                and not bound.arguments["request"].func_tool):
            # AstrBot 4.29.4 returns before assembling the prompt and stats
            # in skills_like mode when there are no tools to compress.
            bound.arguments["tool_schema_mode"] = "full"
        return await original_reset(*bound.args, **bound.kwargs)

    @wraps(original_run)
    async def run_agent(agent_runner, *args, **kwargs):
        event = agent_runner.run_context.context.event
        async with aclosing(original_run(agent_runner, *args, **kwargs)) as responses:
            async for chain in responses:
                if not _failed_interjection(event, chain):
                    yield chain
        # The non-streaming exception path sets a result without yielding it.
        if _failed_interjection(event, event.get_result()):
            event.clear_result()

    @wraps(original_send_error)
    async def send_error(self, event, message):
        if wechat_group(event):
            if event.get_extra(INTERJECTION) is not None:
                return
            message = internal.extract_persona_custom_error_message_from_event(event)
        await original_send_error(self, event, message)

    return [
        (runner_cls, "reset", original_reset, reset),
        (stage_cls, "_send_llm_error_message", original_send_error, send_error),
        (run_util, "run_agent", original_run, run_agent),
        (internal, "run_agent", internal.run_agent, run_agent),
    ], (runner, run_util, internal)


def install_agent_error_guard():
    from astrbot.core.pipeline.process_stage.method.agent_sub_stages import internal

    stage_cls = internal.InternalAgentSubStage
    original_process = stage_cls.process
    installed = getattr(original_process, "_mon3tr_restore_agent_error_guard", None)
    if installed is not None:
        return installed

    uses_agent_runtime = hasattr(internal, "present_turn")
    if uses_agent_runtime:
        patches, error_modules = _runtime_patches(internal)
    else:
        patches, error_modules = _legacy_patches(internal)
    process = _guard_stage_process(original_process, clear_error_marker=uses_agent_runtime)
    patches.append((stage_cls, "process", original_process, process))
    for module in error_modules:
        name = "extract_persona_custom_error_message_from_event"
        original = getattr(module, name)
        patches.append((module, name, original, _safe_error_text(original)))

    def restore():
        for owner, name, original, wrapper in reversed(patches):
            if getattr(owner, name) is wrapper:
                setattr(owner, name, original)

    process._mon3tr_restore_agent_error_guard = restore
    for owner, name, _, wrapper in patches:
        setattr(owner, name, wrapper)
    return restore
