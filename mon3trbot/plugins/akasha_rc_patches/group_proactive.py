"""Per-group permission to speak without a user request (not access control)."""
import hashlib
import json
import re
import time
from pathlib import Path

from astrbot.api import logger
from astrbot.api.message_components import Plain, Reply

from .group_dialogue import PLATFORM
from .group_reply import group_body, normalize


INTERJECTION = '_mon3tr_group_interjection'
INTERJECTION_WINDOW = 25
INTERJECTION_LIMIT = 80
INTERJECTION_SILENCE = '[SILENT]'
INTERJECTION_GUIDANCE = (
    '你是一位正在看群消息的群友，这一轮没有人在向你提问。只针对最新发言接一句：'
    '直接说自己的观点、态度或一个具体补充。用口语，尽量一句，最多两句，总共不超过 80 字。'
    '不复述刚才谁说了什么，不概括群话题，不打招呼，不做助理式解释，不用追问硬接。'
    '上下文只用于理解指代；话题切换后跟最新一句。看不懂或没有值得补充的内容时只输出 [SILENT]。'
)
_SENTENCE = re.compile(r'[^。！？!?\n]+[。！？!?]*')
_RECAP = re.compile(
    r'^(?:(?:简单|先|总的来说|总结)(?:总结|回顾|复述)?(?:一下|来说)?[：:，,]|'
    r'(?:刚才|前面|刚刚)?(?:大家|你们)(?:刚才|刚刚|前面|都|在|正|刚)*(?:聊|说|提到|讨论)|'
    r'(?:关于|说到)(?:刚才|前面|刚刚)(?:的话题|聊的|说的))'
)


def can_interject(event):
    text, ambiguous = group_body(event)
    return bool(text and not ambiguous and not text.startswith(('/', '@')))


def interjection_text(text, source):
    text = text.strip()
    if not text or INTERJECTION_SILENCE in text.upper():
        return ''
    source_key = normalize(source).strip('。！？!?,，. ')
    selected = []
    for match in _SENTENCE.finditer(text):
        sentence = match[0].strip()
        if not sentence or _RECAP.match(sentence) or normalize(sentence).strip('。！？!?,，. ') == source_key:
            continue
        if len(''.join(selected)) + len(sentence) > INTERJECTION_LIMIT:
            break
        selected.append(sentence)
        if len(selected) == 2:
            break
    return ''.join(selected)


async def prepare_interjection(context, event):
    result = event.get_result()
    if not result or not result.is_llm_result():
        return
    text, _ = group_body(event)
    output = interjection_text(result.get_plain_text(), text)
    stale = time.monotonic() - event.get_extra(INTERJECTION) > INTERJECTION_WINDOW
    current_id = event.get_extra('_current_platform_message_history_id')
    if output and not stale and isinstance(current_id, int):
        try:
            rows = await context.message_history_manager.get(PLATFORM, event.unified_msg_origin, page_size=4)
            stale = any(row.id is not None and row.id > current_id and row.content.get('type') == 'user'
                        for row in rows if isinstance(row.content, dict))
        except Exception as exc:
            logger.debug(f'[Mon3trBot插话] 无法检查是否有更新发言（{type(exc).__name__}）')
    if stale or not output:
        result.chain.clear()
        event.stop_event()
        logger.info('[Mon3trBot插话] %s，跳过发送', '群聊已继续' if stale else '没有可补充内容')
        return
    result.chain = [part for part in result.chain if isinstance(part, Reply)] + [Plain(output)]


def keep_interjection_together(event):
    if event.get_extra(INTERJECTION) is None or not (result := event.get_result()):
        return
    text = ''.join(part.text for part in result.chain if isinstance(part, Plain))
    if text and all(isinstance(part, (Reply, Plain)) for part in result.chain):
        result.chain = [part for part in result.chain if isinstance(part, Reply)] + [Plain(text)]


def group_key(value):
    if not isinstance(value, str):
        return None
    parts = value.split(':')
    if len(parts) == 3 and parts[0] and parts[1] == 'GroupMessage' and parts[2].isascii() and parts[2].isdigit():
        return value
    return None


def is_blocked(key, entries):
    return key in entries or key.rsplit(':', 1)[-1] in entries


def revision(entries):
    return hashlib.sha256(json.dumps(sorted(entries)).encode()).hexdigest()


class GroupProactivePolicy:
    def __init__(self, path, legacy_reader, writer):
        self.path = Path(path)
        self.legacy_reader = legacy_reader
        self.writer = writer

    def entries(self):
        try:
            value = json.loads(self.path.read_text(encoding='utf-8-sig'))
        except FileNotFoundError:
            value = self.legacy_reader()
        if isinstance(value, dict):
            value = value.get('entries')
        if not isinstance(value, list) or any(type(x) not in (str, int) for x in value):
            raise ValueError('主动插话配置格式无效，未覆盖原文件。')
        return {str(x).strip() for x in value if str(x).strip()}

    def blocked(self, key, *, extra_key=None):
        try:
            entries = self.entries()
        except (OSError, ValueError):
            # Only unsolicited group traffic is affected by an unreadable policy.
            return True
        return is_blocked(key, entries) or extra_key in entries

    def edit(self, allow, block, known, *, expected, platforms):
        previous = self.entries()
        if expected != revision(previous):
            raise ValueError('主动插话设置已变化，请刷新后重试。')
        for batch in (allow, block):
            if not isinstance(batch, list) or any(not group_key(k) or k not in known for k in batch):
                raise ValueError('只能修改名册中的群聊，请刷新后重试。')
        if set(allow) & set(block):
            raise ValueError('同一群聊不能同时开启和关闭插话。')
        updated = set(previous)
        enabled, disabled = [], []
        for key in dict.fromkeys(allow):
            if not is_blocked(key, previous):
                continue
            platform, _, gid = key.split(':')
            if gid in previous and platforms != {platform}:
                raise ValueError('该群沿用跨平台的旧群号规则，请先在本机拆分为按平台设置。')
            updated.discard(key)
            updated.discard(gid)
            enabled.append(key)
        for key in dict.fromkeys(block):
            if not is_blocked(key, previous):
                updated.add(key)
                disabled.append(key)
        if updated != previous:
            self.writer(str(self.path), {'entries': sorted(updated)})
        return {'added': enabled, 'removed': disabled}


def install_humanizer_gate(plugin, blocked):
    """Keep silence-triggered chat outside WeRC groups, which have live interjections."""
    start = getattr(plugin, '_proactive_chat', None)
    abort = getattr(plugin, '_proactive_send_aborted', None)
    if not callable(start) or not callable(abort):
        return False
    if getattr(start, '_mon3tr_proactive_gate', False) is True:
        return start._mon3tr_proactive_gate_restore

    def prohibited(umo):
        # AstrBot's isolated session can still carry a sender_id_group_id session ID on OneBot.
        parts = umo.split(':', 2)
        if len(parts) != 3 or parts[1] != 'GroupMessage':
            return False
        if parts[0] == PLATFORM:
            return True
        key = f'{parts[0]}:GroupMessage:{parts[2].rsplit("_", 1)[-1]}'
        return blocked(key, extra_key=umo)

    async def gated_start(umo, *args, **kwargs):
        if prohibited(umo):
            return False
        return await start(umo, *args, **kwargs)

    def gated_abort(umo, *args, **kwargs):
        return prohibited(umo) or abort(umo, *args, **kwargs)

    def restore():
        if plugin._proactive_chat is gated_start:
            plugin._proactive_chat = start
        if plugin._proactive_send_aborted is gated_abort:
            plugin._proactive_send_aborted = abort

    gated_start._mon3tr_proactive_gate = True
    gated_start._mon3tr_proactive_gate_restore = restore
    plugin._proactive_chat = gated_start
    plugin._proactive_send_aborted = gated_abort
    return restore
