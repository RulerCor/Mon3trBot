"""Admit WeChat private messages immediately and process related bursts in order."""

import asyncio
import re
from collections import deque
from contextvars import ContextVar
from dataclasses import dataclass, field
from functools import wraps
from itertools import islice
from time import monotonic

from aiocqhttp.exceptions import ActionFailed, NetworkError
from astrbot.api import logger
from astrbot.api.message_components import Json, Plain, Reply
from astrbot.core.star.filter.command import CommandFilter
from astrbot.core.star.filter.command_group import CommandGroupFilter
from astrbot.core.star.filter.regex import RegexFilter
from astrbot.core.utils.session_waiter import FILTERS, USER_SESSIONS, SessionWaiter

from .dialogue_policy import BATCH_SIZE
from .group_dialogue import PLATFORM


_MAX_BATCH = 6
_MAX_SHORT_TEXT = 160
_MAX_GAP = 25
_UNBUFFERED_WINDOW = 0.3
_SHARE_PAIR_WINDOW = 4.5
_SHARE_EXTRA = 'mon3tr_private_share'
_SHARE_COMMENTS = 'mon3tr_private_share_comments'
_LINK_OR_CARD = re.compile(r'https?://|www\.|\b(?:b23\.tv|bilibili\.com)\b|\bBV[0-9a-z]{10}\b|\[[^\]]+\]', re.I)


def wechat_private(event):
    return (event.get_platform_id() == PLATFORM and event.get_platform_name() == 'aiocqhttp'
            and event.is_private_chat() and getattr(event, 'event_kind', None) != 'agent_wakeup')


def _interactive_waiter(event):
    for session_filter in tuple(FILTERS):
        waiter = USER_SESSIONS.get(session_filter.filter(event))
        if waiter and not waiter.session_controller.future.done():
            return waiter
    return None


def has_interactive_waiter(event):
    return _interactive_waiter(event) is not None


def _raw(event):
    raw = getattr(event.message_obj, 'raw_message', None)
    return raw if isinstance(raw, dict) else {}


def _stopped(event):
    return event.is_stopped() or event.get_extra('agent_stop_requested') is True


def _short_text(event):
    raw = _raw(event)
    if (raw.get('rcbridge_quote_preview')
            or raw.get('rcbridge_format') not in (None, 'text')
            or any(not isinstance(part, Plain) for part in event.get_messages())):
        return ''
    # Handler filters already ran on each original input. A regex/command
    # match has its own behavior and must still receive the original event.
    handlers = event.get_extra('activated_handlers') or ()
    if any(isinstance(f, (CommandFilter, CommandGroupFilter, RegexFilter))
           for handler in handlers for f in handler.event_filters):
        return ''
    text = event.get_message_str().strip()
    return text if len(text) <= _MAX_SHORT_TEXT and not _LINK_OR_CARD.search(text) else ''


def _direct_share(event):
    """A single direct link/card can be combined with nearby authored text."""
    raw = _raw(event)
    if (raw.get('rcbridge_quote_preview')
            or any(not isinstance(part, (Plain, Json)) for part in event.get_messages())):
        return None
    handlers = event.get_extra('activated_handlers') or ()
    if any(isinstance(f, (CommandFilter, CommandGroupFilter, RegexFilter))
           for handler in handlers for f in handler.event_filters):
        return None
    from .link_preview import share_for_request
    ref, card, source = share_for_request(event)
    return (ref, card, source) if (ref or card) and source == '本条消息' else None


def _skip_second_debounce(event):
    handlers = event.get_extra('activated_handlers')
    if handlers:
        event.set_extra('activated_handlers', [
            handler for handler in handlers
            if not (handler.handler_name == '_debounce_handler'
                    and 'astrbot_plugin_wanna_be_human' in handler.handler_module_path.split('.'))
        ])


@dataclass(eq=False)
class _Turn:
    event: object
    epoch: int
    controls: tuple
    arrived: float = field(default_factory=monotonic)
    ready: asyncio.Event = field(default_factory=asyncio.Event)
    short_text: str = ''
    share: tuple | None = None
    admitted: float | None = None
    started: float | None = None
    merged: bool = False
    first_segment: bool = False
    waiter: object | None = None


@dataclass
class _Session:
    pending: deque = field(default_factory=deque)
    controls: set = field(default_factory=set)
    epoch: int = 0
    changed: asyncio.Event = field(default_factory=asyncio.Event)


def _merge_pending(turn, pending, *, allowed=None):
    if not turn.short_text and not turn.share:
        return
    turns = [turn]
    share = turn.share
    previous = turn
    for candidate in list(islice(pending, 1, _MAX_BATCH)):
        if ((allowed is not None and candidate not in allowed)
                or not (candidate.short_text or candidate.share) or candidate.epoch != turn.epoch
                or candidate.waiter is not None or candidate.started is not None
                or _stopped(candidate.event)
                or candidate.arrived - previous.arrived > _MAX_GAP
                or (share and candidate.share)
                or ((share or candidate.share)
                    and candidate.arrived - turn.arrived > _SHARE_PAIR_WINDOW)):
            break
        turns.append(candidate)
        share = share or candidate.share
        candidate.merged = True
        pending.remove(candidate)
        candidate.ready.set()
        previous = candidate
    if len(turns) > 1:
        # OneBot time is native message time. Use it only when every item
        # supplies a comparable timestamp; otherwise retain ingress order.
        stamps = [_raw(item.event).get('time') for item in turns]
        if all(type(stamp) in (int, float) and stamp > 0 for stamp in stamps):
            if max(stamps) - min(stamps) <= _MAX_GAP:
                turns.sort(key=lambda item: _raw(item.event)['time'])
        text = '\n'.join(item.event.get_message_str().strip() for item in turns
                         if item.event.get_message_str().strip())
        parts = [part for item in turns for part in item.event.get_messages()]
        comments = [item.short_text for item in turns if item.short_text]
        # Keep the first message's native object/ID as the quote anchor.
        turn.event.message_str = text
        turn.event.message_obj.message_str = text
        turn.event.message_obj.message = parts if share else [Plain(text)]
        turn.event.set_extra(BATCH_SIZE, len(turns))
        if share:
            turn.event.set_extra(_SHARE_EXTRA, share)
            turn.event.set_extra(_SHARE_COMMENTS, comments)


async def _wait_for_share_pair(turn, session):
    """Give a nearby card/text pair time to arrive, without delaying commands."""
    deadline = turn.arrived + _SHARE_PAIR_WINDOW
    while not _stopped(turn.event) and session.epoch == turn.epoch:
        if has_interactive_waiter(turn.event):
            return False
        candidates = list(islice(session.pending, 1, _MAX_BATCH))
        for candidate in candidates:
            if (candidate.epoch != turn.epoch or candidate.waiter is not None
                    or candidate.started is not None or _stopped(candidate.event)):
                return False
            if candidate.admitted is None:
                break
            if not (candidate.short_text or candidate.share):
                return False
            if (turn.share and candidate.short_text) or (turn.short_text and candidate.share):
                return candidate.arrived - turn.arrived <= _SHARE_PAIR_WINDOW
            if turn.share and candidate.share:
                return False
        remaining = deadline - monotonic()
        if remaining <= 0:
            return False
        session.changed.clear()
        try:
            await asyncio.wait_for(session.changed.wait(), remaining)
        except TimeoutError:
            return False
    return False


def _possibly_submitted(exc):
    if isinstance(exc, (NetworkError, TimeoutError)):
        return True
    if isinstance(exc, ActionFailed):
        data = exc.result.get('data')
        if isinstance(data, dict):
            error = data.get('error')
            code = error.get('code') if isinstance(error, dict) else None
            return code in ('outbox_unknown', 'send_unconfirmed') or any(
                isinstance(item, dict) and item.get('state') in (
                    'queued', 'submitting', 'unknown', 'server_accepted', 'recipient_confirmed',
                )
                for item in data.get('receipts') or ()
            )
    return False


def install_private_turn_order(on_admitted=None):
    from astrbot.core.pipeline.preprocess_stage.stage import PreProcessStage
    from astrbot.core.pipeline.respond.stage import RespondStage
    from astrbot.core.pipeline.scheduler import PipelineScheduler

    original_execute = PipelineScheduler.execute
    original_preprocess = PreProcessStage.process
    original_respond = RespondStage.process
    original_interval = RespondStage._calc_comp_interval
    original_wait = SessionWaiter.register_wait
    sessions = {}
    waiter_controls = {}
    waiter_inputs = {}
    current = ContextVar('mon3tr_private_turn', default=None)
    current_control = ContextVar('mon3tr_private_control', default=None)

    def drop_empty(origin, session):
        if not session.pending and not session.controls:
            sessions.pop(origin, None)

    def wake_waiter(waiter):
        if (USER_SESSIONS.get(waiter.session_id) is not waiter
                or waiter.session_controller.future.done() or waiter in waiter_inputs):
            return
        owner = waiter_controls.get(waiter)
        ready = (
            turn for session in sessions.values() for turn in session.pending
            if turn.admitted is not None and turn.started is None
            and all(control is owner or control.is_set() for control in turn.controls)
            and turn.event.get_result() is None and not _stopped(turn.event)
            and _interactive_waiter(turn.event) is waiter
        )
        if turn := min(ready, key=lambda item: item.arrived, default=None):
            waiter_inputs[waiter] = turn
            turn.waiter = waiter
            turn.ready.set()

    @wraps(original_wait)
    async def register_wait(self, *args, **kwargs):
        # The framework registers the waiter before its first suspension.
        waiter_controls[self] = current_control.get()
        asyncio.get_running_loop().call_soon(wake_waiter, self)
        try:
            return await original_wait(self, *args, **kwargs)
        finally:
            waiter_controls.pop(self, None)

    @wraps(original_execute)
    async def execute(self, event):
        if not wechat_private(event):
            return await original_execute(self, event)
        if _raw(event).get('post_type', 'message') != 'message':
            return await original_execute(self, event)
        prefixes = tuple(p for p in self.ctx.astrbot_config.get('wake_prefix', ()) if p)
        origin = event.unified_msg_origin
        session = sessions.setdefault(origin, _Session())
        if (event.get_message_str().lstrip().startswith(('/', *prefixes))
                or event.get_extra('provider_request') is not None):
            # Control commands can reach the active turn. A later burst must
            # wait for the command and cannot merge across it.
            control = asyncio.Event()
            session.epoch += 1
            session.controls.add(control)
            session.changed.set()
            token = current_control.set(control)
            try:
                return await original_execute(self, event)
            finally:
                current_control.reset(token)
                control.set()
                session.controls.remove(control)
                session.changed.set()
                for turn in session.pending:
                    waiter = _interactive_waiter(turn.event) if turn.admitted is not None else None
                    if waiter is not None:
                        wake_waiter(waiter)
                if session.pending:
                    session.pending[0].ready.set()
                drop_empty(origin, session)
        # Reserve ingress order before the first asynchronous framework check.
        pending = session.pending
        turn = _Turn(event, session.epoch, tuple(session.controls))
        pending.append(turn)
        if len(pending) == 1:
            turn.ready.set()
        token = current.set((turn, pending))
        try:
            return await original_execute(self, event)
        finally:
            current.reset(token)
            if not turn.merged:
                pending.remove(turn)
                session.changed.set()
                if pending:
                    pending[0].ready.set()
                if turn.waiter is not None:
                    waiter_inputs.pop(turn.waiter, None)
                    wake_waiter(turn.waiter)
                drop_empty(origin, session)
            if turn.started is not None:
                logger.debug('[Mon3trBot私聊] turn_ms=%.0f', (monotonic() - turn.started) * 1000)

    @wraps(original_preprocess)
    async def preprocess(self, event):
        entry = current.get()
        if entry is None or entry[0].event is not event:
            return await original_preprocess(self, event)
        turn, pending = entry
        turn.admitted = monotonic()
        # This point is after wake, access, rate and content checks. A denial
        # result or interactive follow-up is never folded into ordinary chat.
        ordinary = event.is_at_or_wake_command and event.get_result() is None
        if ordinary and not _stopped(event):
            turn.short_text = _short_text(event)
            if not turn.short_text:
                turn.share = _direct_share(event)
            if on_admitted and not has_interactive_waiter(event):
                try:
                    on_admitted(event)
                except Exception as exc:
                    logger.warning('[Mon3trBot私聊] 入站准备失败：%s', type(exc).__name__)
        session = sessions[event.unified_msg_origin]
        session.changed.set()
        if waiter := _interactive_waiter(event):
            wake_waiter(waiter)
        processed = False
        while True:
            await turn.ready.wait()
            turn.ready.clear()
            if turn.merged or _stopped(event):
                event.stop_event()
                return
            if turn.waiter is not None and _interactive_waiter(event) is turn.waiter:
                turn.short_text = ''
                turn.started = monotonic()
                await original_preprocess(self, event)
                processed = True
                if not _stopped(event) and _interactive_waiter(event) is turn.waiter:
                    await SessionWaiter.trigger(turn.waiter.session_id, event)
                    event.stop_event()
                    return
            if turn.waiter is not None:
                waiter_inputs.pop(turn.waiter, None)
            turn.waiter = None
            waiter = _interactive_waiter(event)
            if (pending[0] is turn and all(control.is_set() for control in turn.controls)
                    and (waiter is None or waiter not in waiter_inputs)):
                break
        turn.started = monotonic()
        if ordinary:
            existing_pending = set(pending)
            paired = False
            if (turn.short_text or turn.share) and not has_interactive_waiter(event):
                paired = await _wait_for_share_pair(turn, session)
                if _stopped(event):
                    event.stop_event()
                    return
            if (turn.short_text and _raw(event).get('rcbridge_private_unbuffered') is True
                    and (remaining := turn.arrived + _UNBUFFERED_WINDOW - monotonic()) > 0):
                await asyncio.sleep(remaining)
                if _stopped(event):
                    event.stop_event()
                    return
            if not has_interactive_waiter(event):
                _merge_pending(turn, pending, allowed=None if paired else existing_pending)
            _skip_second_debounce(event)
        batch = event.get_extra(BATCH_SIZE) or 1
        queue_ms = (turn.started - turn.admitted) * 1000
        if batch > 1 or queue_ms >= 500:
            logger.info('[Mon3trBot私聊] queue_ms=%.0f batch=%d', queue_ms, batch)
        if not processed:
            return await original_preprocess(self, event)

    @wraps(original_respond)
    async def respond(self, event):
        entry = current.get()
        if entry is None or entry[0].event is not event or event.get_result() is None:
            return await original_respond(self, event)
        turn = entry[0]
        turn.first_segment = True
        started = monotonic()
        original_send = getattr(event, 'send', None)
        quote_used = False

        async def send(chain):
            nonlocal quote_used
            if _stopped(event):
                return
            parts = getattr(chain, 'chain', ())
            has_quote = any(isinstance(part, Reply) for part in parts)
            if has_quote and quote_used:
                chain = chain.derive([part for part in parts if not isinstance(part, Reply)])
            try:
                result = await original_send(chain)
            except Exception as exc:
                if has_quote and _possibly_submitted(exc):
                    quote_used = True
                raise
            if has_quote:
                quote_used = True
            return result

        if callable(original_send):
            event.send = send
        event._mon3tr_private_responding = True
        try:
            return await original_respond(self, event)
        finally:
            event._mon3tr_private_responding = False
            if callable(original_send) and event.send is send:
                event.send = original_send
            turn.first_segment = False
            elapsed = (monotonic() - started) * 1000
            if elapsed >= 500:
                logger.info('[Mon3trBot私聊] respond_ms=%.0f', elapsed)

    @wraps(original_interval)
    async def interval(self, component):
        entry = current.get()
        if entry is not None and _stopped(entry[0].event):
            return 0
        if entry is not None and entry[0].first_segment:
            entry[0].first_segment = False
            return 0
        return await original_interval(self, component)

    PipelineScheduler.execute = execute
    PreProcessStage.process = preprocess
    RespondStage.process = respond
    RespondStage._calc_comp_interval = interval
    SessionWaiter.register_wait = register_wait

    def restore():
        if PipelineScheduler.execute is execute:
            PipelineScheduler.execute = original_execute
        if PreProcessStage.process is preprocess:
            PreProcessStage.process = original_preprocess
        if RespondStage.process is respond:
            RespondStage.process = original_respond
        if RespondStage._calc_comp_interval is interval:
            RespondStage._calc_comp_interval = original_interval
        if SessionWaiter.register_wait is register_wait:
            SessionWaiter.register_wait = original_wait

    return restore
