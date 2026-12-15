"""Keep unsupported input-status actions off the WeChat OneBot bridge."""

import sys
from contextvars import ContextVar
from functools import wraps
from weakref import WeakSet


_WECHAT_BRIDGE = "wechat_bridge"
_TARGET_MODULES = (
    "astrbot_plugin_private_companion.proactive_message",
    "astrbot_plugin_image_companion.image_runtime",
)
_typing_platform: ContextVar[str] = ContextVar("companion_typing_platform", default="")


def _platform_id(umo) -> str:
    return str(umo or "").partition(":")[0]


def _wrap_proactive_typing(original):
    @wraps(original)
    async def maybe_send_input_status(self, umo, text=""):
        platform_id = _platform_id(umo)
        if platform_id == _WECHAT_BRIDGE:
            return
        token = _typing_platform.set(platform_id)
        try:
            return await original(self, umo, text)
        finally:
            _typing_platform.reset(token)

    return maybe_send_input_status


def _wrap_passive_typing(original):
    @wraps(original)
    def start_passive_input_status_loop(self, event, user_id=""):
        platform_id = _platform_id(getattr(event, "unified_msg_origin", ""))
        if platform_id == _WECHAT_BRIDGE:
            return
        # create_task inherits the platform of the event starting the loop.
        token = _typing_platform.set(platform_id)
        try:
            return original(self, event, user_id)
        finally:
            _typing_platform.reset(token)

    return start_passive_input_status_loop


def _wrap_stop_passive_typing(original):
    @wraps(original)
    def stop_passive_input_status_loop(self, event_or_user):
        if (_platform_id(getattr(event_or_user, "unified_msg_origin", "")) == _WECHAT_BRIDGE
                and not getattr(event_or_user, "private_companion_input_status_user_id", "")):
            # An event with no task must not cancel a QQ task via the raw numeric ID.
            return
        return original(self, event_or_user)

    return stop_passive_input_status_loop


def _wrap_typing_action(original):
    @wraps(original)
    async def send_input_status_once(self, user_id, *, client=None):
        lookup = getattr(getattr(self, "context", None), "get_platform_inst", None)
        bridge = lookup(_WECHAT_BRIDGE) if callable(lookup) else None
        bridge_client = getattr(bridge, "bot", None)
        if bridge_client is not None:
            if client is None:
                client = self._resolve_aiocqhttp_client()
                if client is None:
                    return False
            if client is bridge_client:
                # Upstream picks the first OneBot client. If that is RCBridge,
                # use the session's own QQ client. A pre-existing refresh loop
                # has no session scope and must never guess another recipient.
                platform_id = _typing_platform.get()
                target = lookup(platform_id) if platform_id and platform_id != _WECHAT_BRIDGE else None
                if target is None or target.meta().name != "aiocqhttp":
                    return False
                client = getattr(target, "bot", None)
                if client is None or client is bridge_client:
                    return False
        return await original(self, user_id, client=client)

    return send_input_status_once


_WRAPPERS = {
    "_maybe_send_input_status": _wrap_proactive_typing,
    "_start_passive_input_status_loop": _wrap_passive_typing,
    "_stop_passive_input_status_loop": _wrap_stop_passive_typing,
    "_send_input_status_once": _wrap_typing_action,
}


class WeChatInputStatusPatch:
    """Bind on initialize and plugin-load events. Restore on patch-plugin unload."""

    def __init__(self):
        self._classes = WeakSet()
        self._wrappers = WeakSet()

    def bind_loaded(self) -> tuple[str, ...]:
        """Patch live classes without importing companions. Return bound module names."""
        bound = []
        for name in _TARGET_MODULES:
            for module_name in (f"data.plugins.{name}", name):
                module = sys.modules.get(module_name)
                target = getattr(module, "ProactiveMessageMixin", None)
                if not isinstance(target, type):
                    continue
                if target not in self._classes:
                    originals = {method: vars(target).get(method) for method in _WRAPPERS}
                    if not all(map(callable, originals.values())):
                        continue
                    for method, wrap in _WRAPPERS.items():
                        replacement = wrap(originals[method])
                        setattr(target, method, replacement)
                        self._wrappers.add(replacement)
                    self._classes.add(target)
                bound.append(module_name)
        return tuple(bound)

    def restore(self) -> None:
        for target in self._classes:
            for method in _WRAPPERS:
                current = vars(target).get(method)
                if current in self._wrappers:
                    setattr(target, method, current.__wrapped__)
        self._classes.clear()
        self._wrappers.clear()
