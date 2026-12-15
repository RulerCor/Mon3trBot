"""Turn selected finished WeChat replies into one native voice message."""

import asyncio
import base64
import hashlib
import io
import json
import random
import re
import wave
from pathlib import Path

from astrbot.api import logger
from astrbot.api.message_components import Plain, Record, Reply
from astrbot.api.platform import MessageType
from astrbot.api.web import json_response, request
from astrbot.core import DEMO_MODE
from astrbot.core.workspace import API_KEY_USERNAME_PREFIX

from .group_dialogue import PLATFORM
from .local_voice_service import LocalVoiceService

ROUTE = '/akasha_rc_patches/voice-reply'
VOICE_TEXT = '_mon3tr_sent_voice_text'
PRESETS = {'少量': (5, 2), '适中': (15, 5), '较多': (35, 15)}
DEFAULTS = {'enabled': False, 'private': 15, 'group': 5, 'provider': ''}
RATE = 16_000
FRAME_SAMPLES = 320
MAX_SAMPLES = 60 * RATE
SYNTHESIS_TIMEOUT = 15
MAX_TEXT = 180
NON_SPEECH = re.compile(r'https?://|www\.|`|\]\(|<[^>]+>', re.IGNORECASE)
DEFERRED_REPLY = (
    '_private_companion_tts_reply_remainder',
    '_private_companion_reaction_expression_segmented_remainder',
)


def normalize_wav(path: str) -> bytes:
    """Convert provider output to 16 kHz mono PCM16 and pad its last 20 ms frame."""
    import av

    audio = bytearray()
    resampler = av.AudioResampler(format='s16', layout='mono', rate=RATE)

    def append(frames):
        for frame in frames:
            audio.extend(frame.to_ndarray().astype('<i2', copy=False).tobytes())
            if len(audio) > MAX_SAMPLES * 2:
                raise ValueError('语音超过 60 秒')

    if not path or not Path(path).is_file():
        raise ValueError('语音提供商没有返回本地音频文件')
    with av.open(path) as source:
        for frame in source.decode(audio=0):
            append(resampler.resample(frame))
        append(resampler.resample(None))
    if not audio:
        raise ValueError('语音提供商没有返回音频采样')
    audio.extend(bytes(-len(audio) % (FRAME_SAMPLES * 2)))
    output = io.BytesIO()
    with wave.open(output, 'wb') as file:
        file.setparams((1, 2, RATE, 0, 'NONE', 'not compressed'))
        file.writeframes(audio)
    return output.getvalue()


def parse_settings(value):
    if not isinstance(value, dict) or type(value.get('enabled')) is not bool:
        raise ValueError('请选择是否启用语音回复。')
    for key in ('private', 'group'):
        chance = value.get(key)
        if type(chance) is not int or not 0 <= chance <= 100:
            raise ValueError('发送概率必须为 0 至 100 的整数。')
    if not isinstance(value.get('provider'), str):
        raise ValueError('请选择语音提供商。')
    return {key: value[key] for key in DEFAULTS}


class VoiceReply:
    def __init__(self, context, path, writer):
        self.context = context
        self.path = Path(path)
        self.writer = writer
        self.local_service = LocalVoiceService.load(self.path)
        self.settings = DEFAULTS.copy()
        try:
            self.settings = parse_settings(json.loads(self.path.read_text(encoding='utf-8-sig')))
        except FileNotFoundError:
            pass
        except (OSError, ValueError) as exc:
            logger.warning(f'[Mon3trBot语音] 无法读取设置，语音已关闭（{type(exc).__name__}）')

    def register(self):
        self.context.register_web_api(ROUTE, self.read, ['GET'], '语音回复')
        self.context.register_web_api(ROUTE, self.write, ['POST'], '语音回复')
        if self.local_service:
            logger.info(f'[Mon3trBot语音] 本机语音按需启动，空闲 {self.local_service.idle_seconds:g} 秒后退出')

    def unregister(self):
        routes = self.context.registered_web_apis
        routes[:] = [r for r in routes if getattr(r[1], '__self__', None) is not self]

    def providers(self):
        return {p.meta().id: p for p in self.context.get_all_tts_providers()}

    def snapshot(self):
        revision = hashlib.sha256(json.dumps(self.settings, sort_keys=True).encode()).hexdigest()
        return {'settings': self.settings, 'revision': revision, 'presets': PRESETS,
                'providers': sorted(self.providers())}

    @staticmethod
    def panel_user():
        return request.username and not request.username.startswith(API_KEY_USERNAME_PREFIX)

    async def read(self):
        if not self.panel_user():
            return json_response({'message': '请使用面板账号登录。'}, status_code=403)
        return json_response(self.snapshot())

    async def write(self):
        if not self.panel_user() or DEMO_MODE:
            return json_response({'message': '当前账号或模式不能修改配置。'}, status_code=403)
        try:
            body = await request.json()
            if not isinstance(body, dict) or body.get('revision') != self.snapshot()['revision']:
                raise ValueError('语音设置已变化，请重新读取。')
            settings = parse_settings(body.get('settings'))
            provider = settings['provider']
            if provider and provider != self.settings['provider'] and provider not in self.providers():
                raise ValueError('语音提供商已不可用，请重新读取。')
            if settings != self.settings:
                self.writer(str(self.path), settings)
                self.settings = settings
            return json_response(self.snapshot())
        except ValueError as exc:
            return json_response({'status': 'error', 'message': str(exc)})
        except OSError:
            return json_response({'status': 'error', 'message': '设置写入失败，请重试。'})

    async def decorate(self, event):
        settings = self.settings
        if (not settings['enabled'] or event.get_platform_id() != PLATFORM
                or event.get_platform_name() != 'aiocqhttp' or event.is_stopped()):
            return
        kind = event.get_message_type()
        if kind not in (MessageType.FRIEND_MESSAGE, MessageType.GROUP_MESSAGE):
            return
        chance = settings['group' if kind == MessageType.GROUP_MESSAGE else 'private']
        if not chance or event.get_extra('_streaming_finished', False):
            return
        result = event.get_result()
        if not result or not result.is_llm_result() or not result.chain:
            return
        if (not all(isinstance(part, (Plain, Reply)) for part in result.chain)
                or any(getattr(event, key, None) for key in DEFERRED_REPLY)):
            return
        text = ' '.join(part.text.strip() for part in result.chain if isinstance(part, Plain)).strip()
        if not 1 < len(text) <= MAX_TEXT or NON_SPEECH.search(text):
            return
        sent = event.get_extra('_send_message_to_user_current_session_plain_texts', [])
        if isinstance(sent, list) and result.get_plain_text().strip() in sent:
            return
        if random.random() * 100 >= chance:
            return
        try:
            async with asyncio.timeout(SYNTHESIS_TIMEOUT):
                provider_id = settings['provider']
                if provider_id:
                    provider = self.providers().get(provider_id)
                else:
                    provider = await self.context.get_using_tts_provider_async(event.unified_msg_origin)
                if provider is None:
                    return

                async def synthesize():
                    return await asyncio.to_thread(normalize_wav, await provider.get_audio(text))

                if self.local_service and self.local_service.matches(provider):
                    warm_timeout = 8 if kind == MessageType.FRIEND_MESSAGE else SYNTHESIS_TIMEOUT
                    wav = await self.local_service.run(synthesize, warm_timeout)
                    if wav is None:
                        return
                else:
                    wav = await synthesize()
            record = Record.fromBase64(base64.b64encode(wav).decode('ascii'), text=text)
        except Exception as exc:
            logger.warning(f'[Mon3trBot语音] 本轮保留文字（{type(exc).__name__}）')
            return
        if self.settings is settings and not event.is_stopped() and event.get_result() is result:
            result.chain = [record]
            event.set_extra(VOICE_TEXT, text)

    async def close(self):
        self.unregister()
        if self.local_service:
            await self.local_service.close()
