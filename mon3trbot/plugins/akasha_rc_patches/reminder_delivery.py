"""Validate reminder destinations and retain structured submission outcomes."""

import asyncio
from contextvars import ContextVar
from dataclasses import dataclass, field
from datetime import datetime, timezone
from functools import wraps
import inspect
import json
import re
from textwrap import dedent

from aiocqhttp import CQHttp
from aiocqhttp.exceptions import ActionFailed, ApiNotAvailable
from astrbot.api import logger
from astrbot.api.message_components import At, Plain
from astrbot.core.cron.manager import CronJobManager, CronJobSchedulingError
from astrbot.core.message.message_event_result import MessageChain
from astrbot.core.platform.message_session import MessageSession
from astrbot.core.platform.message_type import MessageType
from astrbot.core.star.context import Context
try:
    from astrbot.core.platform.agent_wakeup_event import AgentWakeupEvent
except ModuleNotFoundError as exc:
    if exc.name != "astrbot.core.platform.agent_wakeup_event":
        raise
    AgentWakeupEvent = None
    from astrbot.core.tools.message_tools import SendMessageToUserTool
else:
    from astrbot.core.astr_agent_runtime.tools.message_tools import SendMessageToUserTool
    from astrbot.core.pipeline.scheduler import PipelineScheduler


SKLAND_PLUGIN_NAME = "astrbot_plugin_skland_remind"
_WECHAT = "wechat_bridge"
_SUBMITTED = {"confirmed", "accepted", "submitted"}
_QUEUED = {"queued", "submitting", "awaiting_approval"}
_REJECTED = {"rejected", "canceled", "expired"}
_SEND_ACTIONS = {"send_msg", "send_private_msg", "send_group_msg",
                 "send_private_forward_msg", "send_group_forward_msg"}
_TOKEN = re.compile(r"[A-Za-z0-9_-]{1,128}")
_CRON_SCOPE = "_mon3tr_cron_delivery_scope"
_CRON_OUTCOME = "_mon3tr_cron_delivery_outcome"
_CRON_STATUS_FIELDS = {"status", "last_run_at", "last_error", "next_run_time", "updated_at"}
_OUTCOME_LABEL = {
    "blocked": "未提交",
    "rejected": "明确拒绝",
    "unknown": "提交结果待核对",
    "pending": "已排队，等待回执",
    "partial": "部分内容已提交",
    "submitted": "平台发送调用已返回，尚无收件回执",
    "accepted": "微信服务器已受理，尚无收件回执",
    "confirmed": "已有收件回执",
}


@dataclass(frozen=True)
class DeliveryOutcome:
    state: str
    detail: str = ""
    task_ids: tuple[str, ...] = ()

    def describe(self):
        text = _OUTCOME_LABEL[self.state]
        if self.detail:
            text += f"。{self.detail}"
        if self.task_ids:
            text += f"。WeRC 任务 {', '.join(self.task_ids)}"
        return text


class TargetError(ValueError):
    """The stored destination cannot be routed by AstrBot."""


def validate_reminder_target(context, value, *, kind=None):
    """Resolve an explicit UMO to a loaded adapter without querying a roster."""
    if isinstance(value, MessageSession):
        value = str(value)
    if not isinstance(value, str) or not value.strip():
        raise TargetError("没有绑定推送会话。请在管理面板核对提醒目标。")
    try:
        target = MessageSession.from_str(value.strip())
    except ValueError as exc:
        raise TargetError("提醒目标须使用完整的 AstrBot 会话 ID。") from exc
    if (not target.platform_id or not target.session_id.strip()
            or target.platform_id == "cron" or target.session_id.startswith("webui_")):
        raise TargetError("提醒目标没有可推送的会话。请绑定实际会话。")
    if kind is not None and target.message_type != kind:
        raise TargetError("提醒目标的会话类型与所选私聊或群聊不一致。")

    platform = context.get_platform_inst(target.platform_id)
    if platform is None or not platform.meta().support_proactive_message:
        raise TargetError("提醒目标所属平台未加载或不支持主动推送。")
    if platform.meta().name == "aiocqhttp" or target.platform_id == _WECHAT:
        group = target.message_type == MessageType.GROUP_MESSAGE
        address = target.session_id.rsplit("_", 1)[-1] if group else target.session_id
        if (target.message_type not in (MessageType.FRIEND_MESSAGE, MessageType.GROUP_MESSAGE)
                or not address.isascii() or not address.isdecimal() or not address.lstrip("0")):
            raise TargetError("OneBot 提醒目标需要有效的数字好友或群聊 ID。")
    return target, platform


def _bridge_outcome(data, *, failed=False):
    data = data if isinstance(data, dict) else {}
    receipts = data.get("receipts")
    receipts = receipts if isinstance(receipts, list) else []
    states, ids = set(), []
    for receipt in receipts:
        receipt = receipt if isinstance(receipt, dict) else {}
        state, task = receipt.get("state"), receipt.get("task")
        states.add(state if isinstance(state, str) else "unknown")
        if isinstance(task, str) and _TOKEN.fullmatch(task):
            ids.append(task)
    error = data.get("error")
    error = error if isinstance(error, dict) else {}
    phase, code = error.get("phase"), error.get("code")
    if phase == "resolve" and code == "session_unconfirmed" and not receipts:
        return DeliveryOutcome("rejected", "session_unconfirmed：桥接未确认微信会话映射，请核对任务绑定。")

    positive = _QUEUED | {"server_accepted", "recipient_confirmed"}
    known_rejection = (
        (phase == "prepare" and code == "invalid_request")
        or (phase == "outbox" and code == "outbox_not_sent")
    )
    if (states - positive - _REJECTED or code in ("send_unconfirmed", "outbox_unknown")
            or (failed and not known_rejection and not (states & _REJECTED))):
        state = "unknown"
    elif known_rejection or states & _REJECTED:
        state = "partial" if states & positive else "rejected"
    elif states & _QUEUED:
        state = "pending"
    elif states == {"recipient_confirmed"}:
        state = "confirmed"
    elif states:
        state = "accepted"
    else:
        state = "unknown"
    return DeliveryOutcome(state, task_ids=tuple(ids))


def _combined_outcome(outcomes):
    if len(outcomes) == 1:
        return outcomes[0]
    states = {item.state for item in outcomes}
    ids = tuple(dict.fromkeys(task for item in outcomes for task in item.task_ids))
    if not states or "unknown" in states:
        state = "unknown"
    elif "partial" in states or (states & {"blocked", "rejected"} and states & (_SUBMITTED | {"pending"})):
        state = "partial"
    elif "rejected" in states:
        state = "rejected"
    elif "pending" in states:
        state = "pending"
    elif "accepted" in states:
        state = "accepted"
    elif "submitted" in states:
        state = "submitted"
    else:
        state = outcomes[0].state
    details = "；".join(dict.fromkeys(item.detail for item in outcomes if item.detail))
    return DeliveryOutcome(state, details, ids)


@dataclass
class _Observation:
    bot: object
    outcomes: list[DeliveryOutcome] = field(default_factory=list)
    error: Exception | None = None


_observation = ContextVar("mon3tr_reminder_onebot", default=None)


async def _submit(send, target, platform, chain):
    bridge = target.platform_id == _WECHAT
    observation = _Observation(platform.bot) if bridge else None
    token = _observation.set(observation)
    try:
        sent = await send(target, chain)
    except Exception as exc:
        outcomes = observation.outcomes if observation else []
        if observation is None or observation.error is not exc:
            outcomes.append(_send_failure(exc, bridge=bridge))
        return _combined_outcome(outcomes)
    finally:
        _observation.reset(token)
    if not sent:
        return DeliveryOutcome("blocked", "AstrBot 未找到该目标平台。")
    return _combined_outcome(observation.outcomes) if bridge else DeliveryOutcome("submitted")


def _send_failure(exc, *, bridge):
    if bridge and isinstance(exc, ActionFailed):
        return _bridge_outcome(exc.result.get("data"), failed=True)
    if isinstance(exc, ApiNotAvailable):
        return DeliveryOutcome("blocked", "没有可用的 OneBot 客户端。")
    return DeliveryOutcome("unknown", f"发送调用中断（{type(exc).__name__}）。")


@dataclass
class _CronRun:
    manager: CronJobManager
    job_id: str
    task: asyncio.Task
    target: MessageSession | None = None
    platform: object = None
    called_tool: bool = False
    sending: bool = False
    submitted_payloads: set[str] = field(default_factory=set)
    outcomes: list[DeliveryOutcome] = field(default_factory=list)
    retain: bool = False
    start_time: datetime | None = None
    job_definition: dict | None = None
    dispatch_done: asyncio.Event | None = None
    queued: bool = False
    cleanup_on_success: bool = False
    processing: bool = False
    closed: bool = False

    def permits(self, payload):
        return (not self.closed and not self.sending and payload not in self.submitted_payloads
                and (not self.outcomes or self.outcomes[-1].state in _SUBMITTED))

    async def still_current(self):
        job = await self.manager.db.get_cron_job(self.job_id)
        return (job is not None and self.job_id not in self.manager._deleting_jobs
                and job.status == "dispatched" and job.last_run_at is not None
                and _as_utc(job.last_run_at) == self.start_time
                and job.model_dump(exclude=_CRON_STATUS_FIELDS) == self.job_definition)


@dataclass
class _CronSubmission:
    run: _CronRun
    payload: str
    outcome: DeliveryOutcome | None = None


_cron_run = ContextVar("mon3tr_reminder_cron", default=None)
_cron_tool = ContextVar("mon3tr_reminder_tool", default=None)


class _CronDeliveryError(RuntimeError):
    pass


def _as_utc(value):
    # AstrBot's SQLite stores UTC without tzinfo.
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value


def _run_outcome(scope):
    if scope.outcomes:
        return _combined_outcome(scope.outcomes)
    if scope.called_tool:
        return DeliveryOutcome("blocked", "发送工具未提交有效的提醒正文。")
    return DeliveryOutcome("blocked", "唤醒流程结束，发送工具未提交提醒。")


def install_reminder_delivery(plugin_context):
    """Install after runtime overlays are loaded. Return the unload callback."""
    instance = plugin_context.cron_manager
    manager = type(instance)
    add, update = manager.add_active_job, manager.update_job
    run_job, run_active = manager._run_job, manager._run_active_agent_job
    delete, schedule = manager.delete_job, manager._schedule_job
    call_tool = SendMessageToUserTool.call
    send_message, call_action = Context.send_message, CQHttp.call_action

    def validate_binding(payload):
        session = (payload or {}).get("session")
        # Only the legacy inline runner supports sessionless active jobs.
        if AgentWakeupEvent is not None or (session is not None and session != ""):
            return validate_reminder_target(plugin_context, session)
        return None, None

    def validate_save(payload):
        try:
            validate_binding(payload)
        except TargetError as exc:
            raise CronJobSchedulingError(str(exc)) from exc

    @wraps(add)
    async def add_active_job(self, *, payload, **kwargs):
        validate_save(payload)
        return await add(self, payload=payload, **kwargs)

    @wraps(update)
    async def update_job(self, job_id, **kwargs):
        if "payload" in kwargs or kwargs.get("enabled") is True:
            current = await self.db.get_cron_job(job_id)
            if current and current.job_type == "active_agent":
                payload = kwargs.get("payload", current.payload)
                changed = (payload or {}).get("session") != (current.payload or {}).get("session")
                enabling = kwargs.get("enabled") is True and not current.enabled
                if changed or enabling:
                    validate_save(payload)
        return await update(self, job_id, **kwargs)

    @wraps(run_job)
    async def run(self, job_id, **kwargs):
        if self is not instance:
            return await run_job(self, job_id, **kwargs)
        scope = _CronRun(self, job_id, asyncio.current_task())
        token = _cron_run.set(scope)
        try:
            return await run_job(self, job_id, **kwargs)
        finally:
            if scope.dispatch_done is not None:
                scope.dispatch_done.set()
            _cron_run.reset(token)

    @wraps(run_active)
    async def active(self, job, start_time):
        scope = _cron_run.get()
        if scope is None or scope.manager is not self or scope.job_id != job.job_id:
            return await run_active(self, job, start_time)

        def failure(outcome):
            scope.retain = True
            return _CronDeliveryError(f"定时提醒{outcome.describe()}")

        try:
            scope.target, scope.platform = validate_binding(job.payload)
        except TargetError as exc:
            raise failure(DeliveryOutcome("blocked", str(exc))) from exc
        if AgentWakeupEvent is not None:
            scope.start_time = _as_utc(start_time)
            scope.job_definition = job.model_dump(exclude=_CRON_STATUS_FIELDS)
            scope.dispatch_done = asyncio.Event()
            try:
                result = await run_active(self, job, start_time)
            except Exception:
                scope.retain = True
                raise
            if not scope.queued:
                raise failure(DeliveryOutcome("blocked", "唤醒事件未关联到定时提醒。"))
            return result
        try:
            result = await run_active(self, job, start_time)
        except Exception as exc:
            if scope.outcomes and scope.outcomes[-1].state not in _SUBMITTED:
                raise failure(_combined_outcome(scope.outcomes)) from exc
            raise
        if scope.outcomes or scope.called_tool:
            outcome = _run_outcome(scope)
            if outcome.state not in _SUBMITTED:
                raise failure(outcome)
            logger.info(f"[Mon3trBot定时提醒] {job.job_id} {outcome.describe()}")
        return result

    @wraps(delete)
    async def delete_job(self, job_id):
        scope = _cron_run.get()
        # Core calls delete_job from the same task after updating the run status.
        if (scope is not None and (scope.retain or scope.queued) and scope.manager is self
                and scope.job_id == job_id and scope.task is asyncio.current_task()):
            scope.cleanup_on_success = scope.queued and not scope.retain
            return
        return await delete(self, job_id)

    @wraps(schedule)
    def schedule_job(self, job):
        if (self is instance and job.job_type == "active_agent" and job.run_once
                and job.last_run_at and (AgentWakeupEvent is not None or (job.payload or {}).get("session"))):
            if self._build_trigger(job).run_date <= _as_utc(job.last_run_at):
                # A preserved one-shot can be run explicitly or given a new time.
                return
        return schedule(self, job)

    @wraps(send_message)
    async def capture_send(self, session, message_chain):
        submission = _cron_tool.get()
        if submission is None or self is not plugin_context:
            return await send_message(self, session, message_chain)
        scope = submission.run
        if not scope.permits(submission.payload) or str(session) != str(scope.target):
            return False
        scope.sending = True
        try:
            if scope.queued:
                if not await scope.still_current():
                    submission.outcome = DeliveryOutcome("blocked", "任务已删除、修改或有更新的运行。")
                else:
                    try:
                        _, scope.platform = validate_reminder_target(self, scope.target)
                    except TargetError as exc:
                        submission.outcome = DeliveryOutcome("blocked", str(exc))
            if submission.outcome is None:
                scope.submitted_payloads.add(submission.payload)
                submission.outcome = await _submit(
                    send_message.__get__(self), scope.target, scope.platform, message_chain,
                )
            scope.outcomes.append(submission.outcome)
        except asyncio.CancelledError:
            scope.outcomes.append(DeliveryOutcome("unknown", "发送等待被取消。"))
            raise
        finally:
            scope.sending = False
        return submission.outcome.state in _SUBMITTED

    @wraps(call_tool)
    async def tool(self, context, **kwargs):
        event = context.context.event
        if is_queued_cron(event):
            scope = event.get_extra(_CRON_SCOPE)
            if scope is None:
                return "error: 唤醒事件没有关联的定时任务，未提交提醒。"
        else:
            scope = _cron_run.get()
            if (scope is None or event.get_platform_name() != "cron"
                    or (event.get_extra("cron_job", {}) or {}).get("id") != scope.job_id):
                return await call_tool(self, context, **kwargs)
        scope.called_tool = True
        bound = event.unified_msg_origin
        if (scope.target is None or str(scope.target) != bound
                or (kwargs.get("session") or bound) != bound):
            return "error: 定时提醒只能发往任务明确绑定的会话。"
        messages = kwargs.get("messages")
        if not isinstance(messages, list):
            return "error: messages parameter must be an array."
        payload = json.dumps(messages, sort_keys=True, ensure_ascii=False)
        if not scope.permits(payload):
            return "已有同内容的提交尝试或上一条回执待处理，请勿重复提交。"
        submission = _CronSubmission(scope, payload)
        token = _cron_tool.set(submission)
        try:
            result = await call_tool(self, context, **kwargs)
        finally:
            _cron_tool.reset(token)
            # The existing overlay's generic outcome check predates receipt capture.
            if not scope.queued:
                event.set_extra("_mon3tr_cron_attempted", False)
        if scope.queued and submission.outcome is not None:
            event.set_extra(_CRON_OUTCOME, _run_outcome(scope))
        return submission.outcome.describe() if submission.outcome else result

    def is_queued_cron(event):
        return (AgentWakeupEvent is not None and isinstance(event, AgentWakeupEvent)
                and event.context_obj is plugin_context and event.source == "cron")

    @wraps(call_action)
    async def observe_action(self, action, **params):
        state = _observation.get()
        if not state or state.bot is not self or action not in _SEND_ACTIONS:
            return await call_action(self, action, **params)
        try:
            data = await call_action(self, action, **params)
        except Exception as exc:
            state.error = exc
            state.outcomes.append(_send_failure(exc, bridge=True))
            raise
        state.outcomes.append(_bridge_outcome(data))
        return data

    patches = [
        (manager, "add_active_job", add, add_active_job),
        (manager, "update_job", update, update_job),
        (manager, "_run_job", run_job, run),
        (manager, "_run_active_agent_job", run_active, active),
        (manager, "delete_job", delete, delete_job),
        (manager, "_schedule_job", schedule, schedule_job),
        (Context, "send_message", send_message, capture_send),
        (SendMessageToUserTool, "call", call_tool, tool),
        (CQHttp, "call_action", call_action, observe_action),
    ]
    if AgentWakeupEvent is not None:
        init_wakeup, send_wakeup = AgentWakeupEvent.__init__, AgentWakeupEvent.send
        execute = PipelineScheduler.execute

        @wraps(init_wakeup)
        def init(self, **kwargs):
            init_wakeup(self, **kwargs)
            scope = _cron_run.get()
            if (is_queued_cron(self) and scope is not None and scope.dispatch_done is not None
                    and scope.task is asyncio.current_task() and not scope.queued
                    and self.source_id == scope.job_id and self.unified_msg_origin == str(scope.target)):
                self.set_extra(_CRON_SCOPE, scope)
                scope.queued = True

        @wraps(send_wakeup)
        async def send(self, message):
            # Only the explicit tool may send recipient-facing cron output.
            # The normal wakeup send path also receives agent status and error text.
            if not is_queued_cron(self):
                await send_wakeup(self, message)

        @wraps(execute)
        async def execute_pipeline(self, event):
            if not is_queued_cron(event):
                return await execute(self, event)
            scope = event.get_extra(_CRON_SCOPE)
            if scope is None or scope.processing or scope.closed:
                return
            scope.processing = True
            outcome = None
            try:
                # The bus can start this task before the dispatch status is committed.
                await scope.dispatch_done.wait()
                if not await scope.still_current():
                    return
                return await execute(self, event)
            except asyncio.CancelledError:
                outcome = DeliveryOutcome("unknown", "唤醒流程被取消。")
                raise
            except Exception as exc:
                outcome = DeliveryOutcome("unknown", f"唤醒流程中断（{type(exc).__name__}）。")
                raise
            finally:
                scope.closed = True
                if outcome is not None:
                    outcome = _combined_outcome([*scope.outcomes, outcome])
                else:
                    outcome = _run_outcome(scope)
                event.set_extra(_CRON_OUTCOME, outcome)
                if scope.dispatch_done.is_set() and await scope.still_current():
                    accepted = outcome.state in _SUBMITTED
                    updated = await instance.db.update_cron_job(
                        scope.job_id, status="completed" if accepted else "failed",
                        last_error=None if accepted else f"定时提醒{outcome.describe()}",
                    )
                    if accepted and updated is not None and scope.cleanup_on_success:
                        await delete(instance, scope.job_id)
                    log = logger.info if accepted else logger.warning
                    log(f"[Mon3trBot定时提醒] {scope.job_id} {outcome.describe()}")

        patches.extend([
            (AgentWakeupEvent, "__init__", init_wakeup, init),
            (AgentWakeupEvent, "send", send_wakeup, send),
            (PipelineScheduler, "execute", execute, execute_pipeline),
        ])
    restore_methods = _install(patches)
    original_callback = run_job.__get__(instance)
    replacement_callback = run.__get__(instance)
    _replace_scheduler_callback(instance.scheduler, original_callback, replacement_callback)

    def restore():
        _replace_scheduler_callback(instance.scheduler, replacement_callback, original_callback)
        restore_methods()

    return restore


def _replace_scheduler_callback(scheduler, before, after):
    if before == after:
        return
    for job in scheduler.get_jobs():
        if job.func == before:
            # Keep the original trigger, next_run_time and APScheduler job id.
            job.modify(func=after)


def _install(patches):
    for owner, name, _, replacement in patches:
        setattr(owner, name, replacement)

    def restore():
        for owner, name, original, replacement in reversed(patches):
            if getattr(owner, name) is replacement:
                setattr(owner, name, original)

    return restore


def _skland_target(plugin, user_id, user_data):
    umo = user_data.get("umo")
    if not umo and user_id.startswith("webui_"):
        raise TargetError("网页生成的账号记录没有绑定私聊会话。")
    return validate_reminder_target(plugin.context, umo, kind=MessageType.FRIEND_MESSAGE)


async def _deliver_skland(self, user_id, user_data, message):
    notify = user_data.get("notify") or {}
    target = None
    if notify.get("type") == "group":
        group_id = str(notify.get("group_id") or "")
        groups = await self.get_kv_data("notify_groups", {})
        try:
            target, platform = validate_reminder_target(
                self.context, groups.get(group_id), kind=MessageType.GROUP_MESSAGE,
            )
            if platform.meta().name == "aiocqhttp" and target.session_id.rsplit("_", 1)[-1] != group_id:
                raise TargetError("群聊记录与所选群号不一致。")
        except TargetError:
            # Preserve the existing fallback only before any send was attempted.
            target = None
            logger.warning(f"[Mon3trBot森空岛] {user_id} 群目标不可用，检查已绑定的私聊目标")

    chain = MessageChain().message(message)
    try:
        if target is None:
            target, platform = _skland_target(self, user_id, user_data)
        elif user_id.isdecimal():
            private_umo = str(user_data.get("umo") or "")
            if private_umo == f"{target.platform_id}:FriendMessage:{user_id}":
                chain = MessageChain([At(qq=user_id), Plain(" " + message)])
    except TargetError as exc:
        outcome = DeliveryOutcome("blocked", str(exc))
    else:
        outcome = await _submit(self.context.send_message, target, platform, chain)

    log = logger.info if outcome.state in _SUBMITTED else logger.warning
    log(f"[Mon3trBot森空岛] {user_id} {outcome.describe()}")
    return outcome


def _skland_ap_callback(original):
    # Keep the upstream polling, full-AP flags and cache writes. The patched
    # delivery method reports the outcome, so remove only the old success log.
    expected = 'logger.info(f"用户 {user_id} 理智已满（{len(newly_full)} 个游戏），已发送提醒")'
    try:
        lines, first_line = inspect.getsourcelines(original)
    except (OSError, TypeError):
        lines = []
    matches = [i for i, line in enumerate(lines) if line.strip() == expected]
    if (len(matches) != 1 or original.__closure__ is not None
            or not lines[0].lstrip().startswith("async def _check_ap_all_users(")):
        logger.warning("[Mon3trBot森空岛] 理智回调源码已变化，保留原回调，请检查其发送日志")
        return original
    lines[matches[0]] = "\n"
    source = "\n" * (first_line - 1) + dedent("".join(lines))
    namespace = {}
    exec(compile(source, original.__code__.co_filename, "exec"), original.__globals__, namespace)
    return wraps(original)(namespace[original.__name__])


def install_skland_reminder_delivery(plugin):
    """Patch Skland after loading, including an already registered AP callback."""
    methods = {name: plugin.__dict__[name] for name in ("_deliver_message", "_check_ap_all_users")
               if name in plugin.__dict__}
    original_ap = plugin._check_ap_all_users
    replacement_ap = _skland_ap_callback(original_ap.__func__).__get__(plugin)
    replacement_deliver = _deliver_skland.__get__(plugin)
    plugin._deliver_message = replacement_deliver
    plugin._check_ap_all_users = replacement_ap
    _replace_scheduler_callback(plugin.scheduler, original_ap, replacement_ap)

    def restore():
        _replace_scheduler_callback(plugin.scheduler, replacement_ap, original_ap)
        for name, replacement in (("_deliver_message", replacement_deliver), ("_check_ap_all_users", replacement_ap)):
            if getattr(plugin, name) is replacement:
                if name in methods:
                    setattr(plugin, name, methods[name])
                else:
                    delattr(plugin, name)

    return restore
