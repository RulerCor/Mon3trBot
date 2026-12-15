"""Restore Humanizer's proactive agent branch on AstrBot 4.30.3."""

import asyncio
import logging
import re
from contextlib import aclosing
from copy import deepcopy
from functools import wraps
from types import FunctionType

logger = logging.getLogger(__name__)
_MISSING = object()


_OPENING = """
【主动私聊】对方没有发新消息，也没有问你在干嘛。你想到了什么，值得特意跟这个人说？
只发一句可以直接接话的短消息。可以惦记对方提过的具体小事、分享一个有意思的想法，
或邀对方一起做件事。不必每次都问问题。旧对话不是待答问题，别翻已经结束的话题。
日程和当前状态只用于把握语气，不汇报行程，不编造经历，不用“你呢”给流水账收尾。
没有共同背景也可以抛一个具体、有趣的小选择，不要假装对方说过什么。
如果没有值得发的内容，只输出 <SKIP>。"""
_FOLLOWUP = """
对方还没回。只有对上一次主动消息有实质新想法才补一句；不要换话题、催回复、
重复提问或解释迟到。没有补充就只输出 <SKIP>。"""
_STATUS = re.compile(
    r"^(?:我)?(?:刚(?:才|刚)?(?:热|吃|喝|洗|醒|忙|把|到|刷|看|卡|睡|做|收拾)|"
    r"(?:早饭|午饭|晚饭|早餐|午餐|晚餐)刚|正(?:在|瘫|坐|躺|给|刷|吃|喝)|"
    r"(?:现在|这会儿|今早|今天|刚才).{0,12}(?:在|正|把|刷|吃|喝|躺|坐|瘫|忙))"
)


def _worth_sending(text):
    if "<SKIP>" in text.upper():
        return False
    # Don't reject a first-person opening merely because it isn't a question.
    body = re.sub(r"[，,。！!？?\s]*(?:那?你呢|你在干嘛)[？?。！!\s]*$", "", text.strip())
    return not _STATUS.match(body) or bool(re.search(
        r"你|咱|我们|一起|要不要|想起|突然想到|发现|建议|不如|[？?]", body
    ))


def _private_branch(proactive, followup):
    # Keep these globals local to the cloned method, including its lightweight fallback.
    scope = proactive.__globals__.copy()
    assemble = scope["assemble_prompt"]
    plausible = scope["is_plausible_greeting"]

    def opening(prompt, **parts):
        if "像顺手分享自己在干嘛" in parts.get("topic_block", ""):
            parts["topic_block"] = ""
        return assemble(prompt, **parts) + _OPENING + (_FOLLOWUP if followup else "")

    scope["assemble_prompt"] = opening
    scope["is_plausible_greeting"] = lambda text: plausible(text) and _worth_sending(text)
    branch = FunctionType(proactive.__code__, scope, proactive.__name__,
                          proactive.__defaults__, proactive.__closure__)
    branch.__kwdefaults__ = proactive.__kwdefaults__
    return branch


def install_humanizer_v430(instance):
    """Install on a loaded Humanizer instance and return an undo callback.

    Bind before wrapping the instance's _proactive_chat (e.g. the group gate).
    """
    original = getattr(instance, "_proactive_chat", None)
    if restore := getattr(original, "_mon3tr_v430_restore", None):
        return restore
    function = getattr(original, "__func__", None)
    if (
        not isinstance(function, FunctionType)
        or "HAS_AGENT_PIPELINE" not in function.__code__.co_names
        or function.__globals__.get("HAS_AGENT_PIPELINE") is not False
        or not callable(getattr(instance, "_generate_proactive_reply", None))
        or not callable(getattr(instance, "_send_via_stages", None))
    ):
        return None

    try:
        from astrbot import __version__

        if __version__ != "4.30.3":
            return None

        from astrbot.core.agent.runtime import AgentInput, AgentPermissions
        from astrbot.core.agent_input import admit_agent_input
        from astrbot.core.astr_agent_runtime.main_agent import (
            MainAgentBuildConfig,
            build_main_agent,
        )
        from astrbot.core.message.message_event_result import ResultContentType
        from astrbot.core.pipeline.context import PipelineContext
        from astrbot.core.pipeline.respond.stage import RespondStage
        from astrbot.core.pipeline.result_decorate.stage import ResultDecorateStage
        from astrbot.core.platform.agent_wakeup_event import AgentWakeupEvent
        from astrbot.core.platform.message_session import MessageSession
        from astrbot.core.platform.platform_metadata import PlatformMetadata
    except ImportError:
        logger.warning("Humanizer's AstrBot 4.30.3 agent API is unavailable", exc_info=True)
        return None

    context = instance.context
    # Keep scheduling, prompt construction, the interruption checks, and fallback
    # in the upstream method. Only this instance sees the branch enabled.
    proactive = FunctionType(
        function.__code__,
        {**function.__globals__, "HAS_AGENT_PIPELINE": True},
        function.__name__,
        function.__defaults__,
        function.__closure__,
    )
    proactive.__kwdefaults__ = function.__kwdefaults__
    private = _private_branch(proactive, False)
    followup = _private_branch(proactive, True)
    timeout = function.__globals__.get("_PROACTIVE_AGENT_TIMEOUT", 120)
    installed = True
    active_calls = 0

    class ProactiveEvent(AgentWakeupEvent):
        # Generation hooks see a cron-style event, including Humanizer's style
        # retrieval which uses the last real message for cron prompts.
        delivery_enabled = False
        _mon3tr_delivery_managed = True

        async def send(self, message):
            if self.delivery_enabled:
                await super().send(message)

    async def generate(umo, prompt):
        session = MessageSession.from_str(umo)
        event = ProactiveEvent(
            context=context,
            session=session,
            platform_meta=PlatformMetadata(
                name="cron",
                description="Humanizer proactive message",
                id=session.platform_id,
                support_proactive_message=False,
            ),
            prompt=prompt,
            source="plugin",
            source_id="astrbot_plugin_wanna_be_human",
        )
        event.message_obj.sender.nickname = "系统日程"
        event.set_extra("humanizer_proactive", True)

        agent_input = AgentInput(event, AgentPermissions.from_event(event))
        if not await admit_agent_input(context, agent_input):
            event._humanizer_terminated = True
            return None, event, None

        config = MainAgentBuildConfig.from_config(
            deepcopy(dict(context.get_config(umo=umo)))
        )
        config.streaming_response = False
        config.call_request_hook = True
        config.enable_message_delivery = False
        config.add_cron_tools = False

        async def run():
            result = await build_main_agent(
                event=event,
                plugin_context=context,
                config=config,
                plugin_tools=agent_input.plugin_tools,
                plugin_skills=agent_input.plugin_skills,
            )
            if result is None:
                event._humanizer_terminated = event.is_stopped()
                return None, event, None

            request = result.provider_request
            if request.func_tool is not None:
                request.func_tool.remove_tool("send_message_to_user")
            runner = result.agent_runner
            runner.run_context.context.send_to_user = False
            # In 4.30.3 the native writer flushes during generation, including
            # on compression. Humanizer writes its marker and reply after send.
            runner._conversation_event_sink = None
            compressor = runner.request_context_manager.compressor
            if hasattr(compressor, "request_event_emitter"):
                compressor.request_event_emitter = None
            async with aclosing(runner.step_until_done(min(config.max_steps, 30))) as steps:
                async for _ in steps:
                    pass

            if event.is_stopped() or runner.was_aborted():
                event._humanizer_terminated = True
                return None, event, None
            reply = runner.get_final_llm_resp()
            if reply is not None and reply.role == "err":
                event._humanizer_pipeline_failed = True
                return None, event, None
            text = (reply.completion_text or "").strip() if reply else ""
            return text or None, event, request.conversation if text else None

        try:
            async with asyncio.timeout(timeout):
                return await run()
        except TimeoutError:
            event._humanizer_pipeline_failed = True
            logger.warning("Humanizer's proactive agent timed out")
            return None, event, None

    async def send(event, text):
        old_meta = event.platform_meta
        try:
            platform = context.get_platform_inst(event.get_platform_id())
            if platform is None:
                return False
            event.platform_meta = platform.meta()
            result = event.plain_result(text)
            result.set_result_content_type(ResultContentType.LLM_RESULT)
            event.set_result(result)
            setattr(event, "__is_llm_reply", True)
            event.delivery_enabled = True

            manager = getattr(context, "_star_manager", None)
            if manager is None:
                await event.send(result)
            else:
                umo = event.unified_msg_origin
                pipe_ctx = PipelineContext(
                    context.get_config(umo=umo),
                    manager,
                    context.astrbot_config_mgr.get_conf_info(umo)["id"],
                )
                decorate = ResultDecorateStage()
                await decorate.initialize(pipe_ctx)
                async with aclosing(decorate.process(event)) as decorated:
                    async for _ in decorated:
                        pass
                if not event.is_stopped():
                    respond = RespondStage()
                    await respond.initialize(pipe_ctx)
                    await respond.process(event)
        except Exception:
            logger.warning("Humanizer's proactive delivery stage failed", exc_info=True)
        finally:
            event.delivery_enabled = False
            event.platform_meta = old_meta
            event.clear_result()
        # AgentWakeupEvent only marks this when the platform accepted a send.
        return event._has_send_oper

    @wraps(original)
    async def proactive_chat(umo, due_ts=None, followup_stage=0):
        nonlocal active_calls
        if not installed:
            return await original(umo, due_ts, followup_stage)
        active_calls += 1
        try:
            branch = proactive
            if umo.split(":", 2)[1:2] == ["FriendMessage"]:
                unanswered = instance._proactive_unanswered.get(umo, 0)
                branch = followup if followup_stage or unanswered else private
            return await branch(instance, umo, due_ts, followup_stage)
        finally:
            active_calls -= 1
            if not installed and not active_calls:
                restore_methods()

    replacements = {
        "_generate_proactive_reply": generate,
        "_send_via_stages": send,
        "_proactive_chat": proactive_chat,
    }
    previous = {name: vars(instance).get(name, _MISSING) for name in replacements}

    def restore_methods():
        for name, replacement in replacements.items():
            if vars(instance).get(name) is replacement:
                if previous[name] is _MISSING:
                    delattr(instance, name)
                else:
                    setattr(instance, name, previous[name])

    def restore():
        nonlocal installed
        installed = False
        if not active_calls:
            restore_methods()

    proactive_chat._mon3tr_v430_restore = restore
    for name, replacement in replacements.items():
        setattr(instance, name, replacement)
    return restore
