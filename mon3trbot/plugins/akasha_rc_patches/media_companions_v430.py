"""Adapt Image Companion 0.4.5 and Live Stream Companion 6.0.3 to AstrBot 4.30.3."""

import builtins
from contextlib import aclosing, nullcontext
from copy import copy, deepcopy
from dataclasses import replace
from functools import partial, wraps
from types import MethodType, SimpleNamespace

from private_companion_v430 import (
    _CAPTURE,
    _generation_only,
    _proactive_persona_scope,
    _wrap_capture,
)


_IMAGE = "astrbot_plugin_image_companion.image_runtime"
_LIVE = "astrbot_plugin_live_stream_companion.main"


def is_media_companion_module(fullname):
    """Identify the two modules that need their imports adapted."""
    return fullname.removeprefix("data.plugins.") in (_IMAGE, _LIVE)


def wrap_media_companion_loader(fullname, loader):
    """Wrap a loader selected by the startup finder, including an overlay loader."""
    if loader is None or not is_media_companion_module(fullname):
        return loader

    from astrbot import __version__

    if __version__ != "4.30.3":
        return loader
    return _MediaCompanionLoader(loader, image=fullname.removeprefix("data.plugins.") == _IMAGE)


class _MediaCompanionLoader:
    def __init__(self, loader, *, image):
        self._loader = loader
        self._image = image

    def __getattr__(self, name):
        return getattr(self._loader, name)

    def exec_module(self, module):
        module.__dict__["__builtins__"] = {
            **vars(builtins),
            "__import__": partial(_media_import, image=self._image),
        }
        self._loader.exec_module(module)
        if self._image:
            mixin = module.ProactiveMessageMixin
            mixin._capture_framework_send_message_calls = _wrap_capture(
                mixin._capture_framework_send_message_calls
            )


def _media_import(name, globals=None, locals=None, fromlist=(), level=0, *, image):
    if level == 0:
        if name == "astrbot.core.astr_main_agent" and fromlist:
            from astrbot.core.astr_agent_runtime.main_agent import MainAgentBuildConfig

            return SimpleNamespace(
                MainAgentBuildConfig=MainAgentBuildConfig,
                build_main_agent=partial(_build_main_agent, image=image),
            )
        if (
            image
            and name == "astrbot.core.tools.message_tools"
            and fromlist == ("SendMessageToUserTool",)
            and (capture := _CAPTURE.get()) is not None
        ):
            return SimpleNamespace(SendMessageToUserTool=capture.tool)
    return builtins.__import__(name, globals, locals, fromlist, level)


def _image_persona_scope(event, context, req, capture):
    if capture is not None and not hasattr(capture.companion, "_effective_plugin_persona_id"):
        # Image Companion also accepts an owner with only the legacy attribute.
        persona_id = str(getattr(capture.companion, "plugin_specific_persona_id", "") or "").strip()
        capture = SimpleNamespace(
            companion=SimpleNamespace(_effective_plugin_persona_id=lambda: persona_id),
        )
    return _proactive_persona_scope(event, context, req, capture)


def _detach_history(result):
    # 4.30 flushes during generation, including context compression. Image
    # Companion archives after confirmed delivery. Live's direct run is transient.
    if result.conversation_events is None:
        return
    runner = result.agent_runner
    runner._conversation_event_sink = None
    compressor = runner.request_context_manager.compressor
    if hasattr(compressor, "request_event_emitter"):
        compressor.request_event_emitter = None
    runner.request_context_manager_config.request_event_emitter = None
    runner.agent_hooks._context_observer = None
    result.conversation_events = None


def _prepare_image_runner(runner, request, event, capture):
    from astrbot.core.astr_agent_runtime.tools.message_tools import SendMessageToUserTool

    runner.run_context.context.send_to_user = False
    tools = request.func_tool
    if tools is not None and (tool := tools.get_tool("send_message_to_user")) is not None:
        if capture is not None and isinstance(tool, SendMessageToUserTool):
            # Upstream sets and restores call on the scoped object returned by
            # _media_import. Bind that interceptor to a copy of this run's tool.
            tool = copy(tool)
            tool.call = MethodType(capture.tool.call, tool)
            tools.add_tool(tool)
        else:
            tools.remove_tool("send_message_to_user")

    step_until_done = runner.step_until_done

    @wraps(step_until_done)
    async def step_without_delivery(max_step):
        with _generation_only(event):
            async with aclosing(step_until_done(max_step)) as steps:
                async for step in steps:
                    yield step

    runner.step_until_done = step_without_delivery


async def _build_main_agent(*, event, plugin_context, config, req, image):
    from astrbot.core.agent.runtime import AgentInput, AgentPermissions
    from astrbot.core.agent_input import admit_agent_input
    from astrbot.core.astr_agent_runtime.main_agent import MainAgentBuildConfig, build_main_agent

    agent_input = AgentInput(event, AgentPermissions.from_event(event))
    if not await admit_agent_input(plugin_context, agent_input):
        return None

    session = MainAgentBuildConfig.from_config(
        deepcopy(dict(plugin_context.get_config(umo=event.unified_msg_origin)))
    )
    timeout = config.tool_call_timeout
    if timeout == 120 and not session.provider_settings.get("tool_call_timeout"):
        timeout = session.tool_call_timeout
    config = replace(
        config,
        tool_call_timeout=timeout,
        provider_settings={**session.provider_settings, **config.provider_settings},
        fallback_provider_ids=config.fallback_provider_ids or session.fallback_provider_ids,
        timezone=config.timezone or session.timezone,
        group_message_history_enabled=session.group_message_history_enabled,
        # Both legacy direct calls skip request hooks. Live injects Soullink itself.
        call_request_hook=False,
        enable_message_delivery=False,
    )
    # Both callers supply the intended input explicitly. Keep the history
    # window they chose, especially the danmaku/ordinary-chat boundary.
    capture = _CAPTURE.get() if image else None
    persona_scope = (
        _image_persona_scope(event, plugin_context, req, capture) if image else nullcontext()
    )
    with persona_scope:
        result = await build_main_agent(
            event=event,
            plugin_context=plugin_context,
            config=config,
            req=req,
            plugin_tools=agent_input.plugin_tools,
            plugin_skills=agent_input.plugin_skills,
        )
    if result is None:
        return None
    _detach_history(result)
    if image:
        _prepare_image_runner(result.agent_runner, result.provider_request, event, capture)
    return result
