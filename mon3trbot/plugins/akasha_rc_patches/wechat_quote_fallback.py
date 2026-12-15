"""Deliver private WeChat text when RCBridge rejects its reply header before sending."""

from functools import wraps

from aiocqhttp.exceptions import ActionFailed
from astrbot.api import logger
from astrbot.core.platform.sources.aiocqhttp.aiocqhttp_message_event import AiocqhttpMessageEvent


def install_private_quote_fallback():
    original = AiocqhttpMessageEvent.__dict__['_dispatch_send']

    @classmethod
    @wraps(original.__func__)
    async def dispatch(cls, bot, event, is_group, session_id, messages):
        send = original.__get__(None, cls)
        try:
            return await send(bot, event, is_group, session_id, messages)
        except ActionFailed as exc:
            if (is_group or not isinstance(event, dict) or event.get('message_type') != 'private'
                    or event.get('rcbridge_single_message') is not True or not event.get('message_id')
                    or len(messages) < 2):
                raise
            reply, *body = messages
            if (reply.get('type') != 'reply' or str(reply['data'].get('id')) != str(event['message_id'])
                    or any(part.get('type') != 'text' for part in body)
                    or not any(part['data'].get('text', '').strip() for part in body)):
                raise
            result = exc.result
            data = result.get('data')
            if (result.get('status') != 'failed' or result.get('retcode') != 100
                    or not isinstance(data, dict) or data.get('receipts') != []
                    or data.get('error') != {'phase': 'prepare', 'code': 'invalid_request'}
                    or not str(result.get('wording', '')).startswith(
                        '原生引用不可用：没有当前账号和会话中唯一可核验的原消息')):
                raise
        logger.info('[Mon3trBot微信私聊] 桥接在发送前拒绝引用，改发同一条正文')
        return await send(bot, event, is_group, session_id, body)

    AiocqhttpMessageEvent._dispatch_send = dispatch

    def restore():
        if AiocqhttpMessageEvent.__dict__['_dispatch_send'] is dispatch:
            AiocqhttpMessageEvent._dispatch_send = original

    return restore
