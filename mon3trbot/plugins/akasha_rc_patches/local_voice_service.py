"""Start an optional local TTS worker on demand and stop it when idle."""

import asyncio
import json
import os
import subprocess
from pathlib import Path

from astrbot.api import logger


class LocalVoiceService:
    def __init__(self, config_path):
        config = json.loads(config_path.read_text(encoding='utf-8-sig'))
        self.provider = config['provider']
        self.port = int(config['port'])
        self.idle_seconds = float(config.get('idle_seconds', 180))
        self.executable = (config_path.parent / config['python']).resolve(strict=True)
        self.script = (config_path.parent / config['script']).resolve(strict=True)
        if not 1 <= self.port <= 65535 or not 0 < self.idle_seconds < float('inf'):
            raise ValueError('无效的本机语音端口或空闲时长')
        self.lock = asyncio.Lock()
        self.process = None
        self.idle_task = None
        self.warm_task = None
        self.closed = False

    @classmethod
    def load(cls, settings_path):
        config_path = Path(settings_path).with_name('voice-reply-local-service.json')
        try:
            if config_path.is_file():
                return cls(config_path)
        except (KeyError, OSError, TypeError, ValueError):
            logger.warning('[Mon3trBot语音] 无法加载本机语音进程配置')
        return None

    def matches(self, provider):
        return (provider.meta().id == self.provider
                and getattr(provider, 'api_base', '') == f'http://127.0.0.1:{self.port}')

    async def listening(self):
        try:
            _, writer = await asyncio.open_connection('127.0.0.1', self.port)
        except OSError:
            return False
        writer.close()
        await writer.wait_closed()
        return True

    async def run(self, synthesize, warm_timeout):
        if self.closed or self.lock.locked():
            return None
        async with self.lock:
            if not await self.listening():
                if self.warm_task is None or self.warm_task.done():
                    self.warm_task = asyncio.create_task(self.warm_up())
                return None
            if self.idle_task:
                self.idle_task.cancel()
            try:
                async with asyncio.timeout(warm_timeout):
                    return await synthesize()
            finally:
                if self.process and not self.closed:
                    self.idle_task = asyncio.create_task(self.release_when_idle())

    async def warm_up(self):
        async with self.lock:
            if self.closed:
                return
            if self.idle_task:
                self.idle_task.cancel()
            try:
                async with asyncio.timeout(65):
                    await self.start()
            except (TimeoutError, OSError, RuntimeError) as exc:
                logger.warning('[Mon3trBot语音] 后台启动未就绪（%s）', type(exc).__name__)
            finally:
                if self.process and not self.closed:
                    self.idle_task = asyncio.create_task(self.release_when_idle())

    async def start(self):
        if self.process is None or self.process.returncode is not None:
            kwargs = {'creationflags': subprocess.CREATE_NO_WINDOW} if hasattr(subprocess, 'CREATE_NO_WINDOW') else {}
            log_path = self.script.parent / 'mon3tr-on-demand.log'
            with log_path.open('wb') as log:
                self.process = await asyncio.create_subprocess_exec(
                    str(self.executable), '-u', '-B', '-X', 'utf8', str(self.script), '--port', str(self.port),
                    '--parent-pid', str(os.getpid()), cwd=self.script.parent,
                    stdout=log, stderr=log, **kwargs,
                )
            logger.info('[Mon3trBot语音] 正在启动本机语音服务')
        while not await self.listening():
            if self.process.returncode is not None:
                raise RuntimeError('本机语音服务启动失败')
            await asyncio.sleep(0.25)

    async def release_when_idle(self):
        await asyncio.sleep(self.idle_seconds)
        async with self.lock:
            await self.stop()

    async def stop(self):
        process = self.process
        if process and process.returncode is None:
            try:
                process.terminate()
            except ProcessLookupError:
                pass
            await process.wait()
            logger.info('[Mon3trBot语音] 本机语音进程已退出')
        self.process = None

    async def close(self):
        self.closed = True
        if self.warm_task:
            self.warm_task.cancel()
            await asyncio.gather(self.warm_task, return_exceptions=True)
        async with self.lock:
            if self.idle_task:
                self.idle_task.cancel()
            await self.stop()
