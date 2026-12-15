"""Keep Favour Ultra's proactive chat history working on AstrBot 4.30.3."""

from __future__ import annotations

import builtins
import sys
from importlib.machinery import PathFinder
from types import SimpleNamespace
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from astrbot.core.agent.message import Message


_FAVOUR_MAIN = "data.plugins.astrbot_plugin_favour_ultra.main"
_MESSAGE_MODULE = "astrbot.core.agent.message"
_FINDER_ID = "akasha_rc_patches.favour_v430"


def _is_checkpoint_message(message: object) -> bool:
    return isinstance(message, dict) and message.get("role") == "_checkpoint"


def _bind_checkpoint_messages(history: list[dict]) -> list[Message]:
    from astrbot.core.agent.message import load_messages

    # The plugin already excludes checkpoints before choosing its history window.
    # The 4.30.3 Message model has no checkpoint role or binding field.
    return load_messages([item for item in history if not _is_checkpoint_message(item)])


_LEGACY_HELPERS = {
    "bind_checkpoint_messages": _bind_checkpoint_messages,
    "is_checkpoint_message": _is_checkpoint_message,
}


def _favour_import(name, globals=None, locals=None, fromlist=(), level=0):
    module = builtins.__import__(name, globals, locals, fromlist, level)
    if level != 0 or name != _MESSAGE_MODULE or not fromlist:
        return module

    missing = {
        helper: _LEGACY_HELPERS[helper]
        for helper in _LEGACY_HELPERS.keys() & fromlist
        if not hasattr(module, helper)
    }
    if missing:
        return SimpleNamespace(**(vars(module) | missing))
    return module


class _FavourLoader:
    def __init__(self, loader):
        self._loader = loader

    def __getattr__(self, name):
        return getattr(self._loader, name)

    def exec_module(self, module):
        # Only this module sees the substitutes. Its imports keep the native
        # Message and TextPart classes, and AstrBot's module is left intact.
        module.__dict__["__builtins__"] = {**vars(builtins), "__import__": _favour_import}
        self._loader.exec_module(module)


class _FavourFinder:
    mon3tr_favour_finder = _FINDER_ID

    def find_spec(self, fullname, path=None, target=None):
        if fullname != _FAVOUR_MAIN:
            return None
        spec = PathFinder.find_spec(fullname, path, target)
        if spec is not None and spec.loader is not None:
            spec.loader = _FavourLoader(spec.loader)
        return spec


def install_favour_v430() -> bool:
    """Install before AstrBot scans plugins, and report whether the hook is active."""
    from astrbot import __version__

    if __version__ != "4.30.3":
        return False
    if not any(
        getattr(finder, "mon3tr_favour_finder", None) == _FINDER_ID
        for finder in sys.meta_path
    ):
        sys.meta_path.insert(sys.meta_path.index(PathFinder), _FavourFinder())
    return True
