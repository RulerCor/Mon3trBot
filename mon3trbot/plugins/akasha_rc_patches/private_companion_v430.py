"""Adapt the Private Companion 6.5.6 and 6.7.4 agent calls to AstrBot 4.30.3."""

import builtins
import json
import sys
from contextlib import aclosing, contextmanager
from contextvars import ContextVar
from copy import copy, deepcopy
from dataclasses import replace
from functools import wraps
from types import MethodType, SimpleNamespace


_PACKAGE = "astrbot_plugin_private_companion"
_FINDER_ID = "akasha_rc_patches.private_companion_v430"
_CAPTURE = ContextVar("mon3tr_private_companion_capture", default=None)


async def _reject_direct_tool_send(tool, context, **kwargs):
    return "This run prepares a reply for Private Companion to deliver to the current session."


def _wrap_capture(original):
    @wraps(original)
    async def capture(companion, **kwargs):
        # Upstream temporarily replaces SendMessageToUserTool.call. Give each
        # capture its own attribute so overlapping runs cannot replace it.
        tool = SimpleNamespace(call=_reject_direct_tool_send)
        token = _CAPTURE.set(SimpleNamespace(tool=tool, companion=companion))
        try:
            return await original(companion, **kwargs)
        finally:
            _CAPTURE.reset(token)

    return capture


def _companion_import(name, globals=None, locals=None, fromlist=(), level=0):
    if level == 0 and fromlist:
        if name == "astrbot.core.astr_main_agent":
            from astrbot.core.astr_agent_runtime.main_agent import MainAgentBuildConfig

            return SimpleNamespace(
                MainAgentBuildConfig=MainAgentBuildConfig,
                build_main_agent=_build_main_agent,
            )
        if name == "astrbot.core.tools" and fromlist == ("web_search_tools",):
            from astrbot.core.astr_agent_runtime.tools import web_search_tools

            return SimpleNamespace(web_search_tools=web_search_tools)
        if (
            name == "astrbot.core.tools.message_tools"
            and globals
            and globals["__name__"].endswith(".proactive_message")
            and (capture := _CAPTURE.get())
        ):
            return SimpleNamespace(SendMessageToUserTool=capture.tool)
    return builtins.__import__(name, globals, locals, fromlist, level)


class _CompanionLoader:
    def __init__(self, loader):
        self._loader = loader

    def __getattr__(self, name):
        return getattr(self._loader, name)

    def exec_module(self, module):
        module.__dict__["__builtins__"] = {**vars(builtins), "__import__": _companion_import}
        self._loader.exec_module(module)
        if module.__name__.endswith(".proactive_message"):
            mixin = module.ProactiveMessageMixin
            original = mixin._capture_framework_send_message_calls
            mixin._capture_framework_send_message_calls = _wrap_capture(original)
class _CompanionFinder:
    mon3tr_companion_finder = _FINDER_ID

    def find_spec(self, fullname, path=None, target=None):
        package = fullname.removeprefix("data.plugins.").partition(".")[0]
        if package == _PACKAGE:
            media = False
        elif package in ("astrbot_plugin_image_companion", "astrbot_plugin_live_stream_companion"):
            from media_companions_v430 import is_media_companion_module, wrap_media_companion_loader

            media = is_media_companion_module(fullname)
            if not media:
                return None
        else:
            return None
        # Delegate to the existing lookup so the source overlays still apply.
        for finder in sys.meta_path:
            if finder is self or not hasattr(finder, "find_spec"):
                continue
            spec = finder.find_spec(fullname, path, target)
            if spec is not None:
                if media:
                    spec.loader = wrap_media_companion_loader(fullname, spec.loader)
                elif spec.loader is not None:
                    spec.loader = _CompanionLoader(spec.loader)
                return spec
        return None


def install_private_companion_v430():
    """Install before AstrBot loads plugins. Return whether the shim is active."""
    from astrbot import __version__

    if __version__ != "4.30.3":
        return False
    if not any(
        getattr(finder, "mon3tr_companion_finder", None) == _FINDER_ID
        for finder in sys.meta_path
    ):
        sys.meta_path.insert(0, _CompanionFinder())
    return True


@contextmanager
def _generation_only(event):
    async def defer_send(message):
        # The plugin delivers the chosen reply after consuming the runner.
        return None

    previous = vars(event)
    had_send = "send" in previous
    original = previous.get("send")
    event.send = defer_send
    try:
        yield
    finally:
        if had_send:
            event.send = original
        else:
            del event.send


@contextmanager
def _proactive_persona_scope(event, context, req, capture):
    # 4.30 resolves the persona from session config. Private Companion puts its
    # optional proactive override on a detached copy of the conversation.
    if not (
        capture
        and req.conversation
        and getattr(event, "private_companion_proactive_framework", False)
    ):
        yield
        return
    persona_id = capture.companion._effective_plugin_persona_id()
    if not persona_id:
        yield
        return

    from astrbot.core.config.runtime import MessageConfig, current_message_config
    from astrbot.core.config.snapshot import AstrBotConfigSnapshot
    from astrbot.core.pipeline.context import PipelineContext

    umo = event.unified_msg_origin
    base = context.get_config(umo=umo)
    path = "agent.config.persona.persona_id"
    if base.get("agent", {}).get("runtime") != "astrbot":
        path = "agent.config.persona_id"
    snapshot = AstrBotConfigSnapshot(base, {path: persona_id})
    pipeline = PipelineContext(base, context._star_manager, "")
    scope = MessageConfig(umo, snapshot, pipeline, frozenset({path}))
    token = current_message_config.set(scope)
    try:
        yield
    finally:
        scope.active = False
        current_message_config.reset(token)


async def _build_main_agent(*, event, plugin_context, config, req):
    from astrbot.core.agent.runtime import AgentInput, AgentPermissions
    from astrbot.core.agent_input import admit_agent_input
    from astrbot.core.astr_agent_runtime.main_agent import MainAgentBuildConfig, build_main_agent
    from astrbot.core.astr_agent_runtime.tools.message_tools import SendMessageToUserTool

    agent_input = AgentInput(event, AgentPermissions.from_event(event))
    if not await admit_agent_input(plugin_context, agent_input):
        return None
    session = MainAgentBuildConfig.from_config(
        deepcopy(dict(plugin_context.get_config(umo=event.unified_msg_origin)))
    )
    config = replace(
        config,
        provider_settings={**session.provider_settings, **config.provider_settings},
        fallback_provider_ids=config.fallback_provider_ids or session.fallback_provider_ids,
        timezone=config.timezone or session.timezone,
        call_request_hook=True,
        enable_message_delivery=False,
    )
    # Image-only requests need the latest user constraints from the conversation.
    # Proactive requests already carry their own bounded history in the prompt.
    if (
        getattr(event, "private_companion_deferred_private_image_only_ready", False)
        and req.conversation
        and not req.contexts
    ):
        req.contexts = json.loads(req.conversation.history or "[]")

    capture = _CAPTURE.get()
    with _generation_only(event), _proactive_persona_scope(event, plugin_context, req, capture):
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

    runner = result.agent_runner
    # The native builder already reset the runner. Drop its persistence sinks
    # before stepping, including the one used by context compression.
    if result.conversation_events is not None:
        runner._conversation_event_sink = None
        compressor = runner.request_context_manager.compressor
        if hasattr(compressor, "request_event_emitter"):
            compressor.request_event_emitter = None
        runner.request_context_manager_config.request_event_emitter = None
        runner.agent_hooks._context_observer = None
        result.conversation_events = None

    runner.run_context.context.send_to_user = False
    tools = result.provider_request.func_tool
    if tools is not None and (tool := tools.get_tool("send_message_to_user")) is not None:
        if capture is not None and isinstance(tool, SendMessageToUserTool):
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
    return result
