"""Keep Humanizer 4.0.5's regex echo behavior on the 4.2.0 overlay."""

import logging
import random
import re
from time import monotonic

logger = logging.getLogger(__name__)

_PENDING = "_mon3tr_humanizer_parrot_pending"
_LAUGH = re.compile(r"(哈{3,}|嘿{3,}|呵{3,}|嘻{3,}|吼{3,}|嗷{2,}|呜呜{2,}|嘎{3,})")
_NUM_MEME = re.compile(r"(233+|666+|888+|hhhh+|嗷嗷+)", re.I)
_STRETCH = re.compile(r"([—–~～]{2,}|。{3,})")
_PUNCT_MEME = re.compile(r"([？?]{2,}|[！!]{3,}|[？?！!]{2,})")
_KAOMOJI = re.compile(r"[(（](?![^)）]*[\u4e00-\u9fff])[^)）]{0,12}[^\w)）][^)）]{0,12}[)）]")
_EMOJI = re.compile("[\U0001F300-\U0001FAFF\U00002600-\U000027BF\U0001F000-\U0001F2FF]")
_MEME_WORDS = (
    "笑死", "笑不活", "笑死我了", "绷不住", "蚌埠", "难绷",
    "破防", "乐了", "乐死", "裂开", "离谱", "逆天",
    "麻了", "栓q", "典中典", "孝死", "急眼", "我服了", "绝了", "寄了",
)
_MEME_STANDALONE = ("草", "艹", "淦", "典", "孝", "寄", "6")
_REAL_QUESTION = re.compile(r"(吗|呢|怎么|为什么|为啥|如何|哪里|哪个|几点|多少|是不是|能不能|可不可以)")
_REQUEST = re.compile(r"(帮我|请问|求求|求你|求助|怎么办|帮我查|教教|能不能帮|麻烦你|帮忙)")


def _playful(text, extra_words):
    return (
        any(pattern.search(text) for pattern in (_LAUGH, _NUM_MEME, _STRETCH, _PUNCT_MEME, _KAOMOJI))
        or len(_EMOJI.findall(text)) >= 2
        or text in _MEME_STANDALONE
        or any(word in text for word in _MEME_WORDS)
        or any(word in text for word in extra_words)
    )


class _Parrot:
    def __init__(self, plugin):
        from humanizer_core.state_store import read_json, write_json
        from humanizer_core.time_flow import now_cn

        self.plugin = plugin
        self.now_cn = now_cn
        self.write_json = write_json
        self.token = object()
        stores = plugin._state_stores
        self.path = stores.data_dir / "parrot_state.json" if stores is not None else None
        raw = read_json(self.path, {}) if self.path is not None else {}
        self.turns, self.counts, self.last = {}, {}, {}
        try:
            self.turns = {umo: int(n) for umo, n in raw.get("turns", {}).items()}
            self.last = {umo: int(n) for umo, n in raw.get("last", {}).items()}
            self.counts = {
                umo: [str(pair[0]), int(pair[1])]
                for umo, pair in raw.get("counts", {}).items()
                if isinstance(pair, list) and len(pair) == 2
            }
        except (AttributeError, TypeError, ValueError, OverflowError):
            logger.warning("[Humanizer·复读] 部分旧状态无效")

    def _get(self, key, default):
        return self.plugin._group("parrot", key, default)

    def _num(self, key, default, cast=float):
        return self.plugin._group_num("parrot", key, default, cast)

    def _session(self, event):
        umo = event.unified_msg_origin
        mode = str(self._get("judge_mode", "regex") or "regex").strip().lower()
        if not umo or not self._get("enabled", False) or mode != "regex":
            return None
        if event.get_platform_name() == "cron":
            return None
        if self.plugin._is_group_event(event, umo) and not self._get("allow_groups", False):
            return None
        return umo

    def _allowed(self, umo, today):
        turn = self.turns.get(umo)
        if turn is None:
            return False
        if umo in self.last:
            cooldown = max(0, self._num("cooldown_turns", 8, int))
            if cooldown and turn - self.last[umo] < cooldown:
                return False
        return self._used(umo, today) < self._num("max_per_day", 4, int)

    def _used(self, umo, today):
        day, used = self.counts.get(umo, (None, 0))
        return used if day == today else 0

    def _save(self, umo):
        if self.path is None:
            return
        if len(self.turns) > 512:
            # Keep the session whose echo is being recorded, even if it is new.
            ranked = sorted(self.turns, key=self.turns.get, reverse=True)[:512]
            if umo not in ranked:
                ranked[-1] = umo
            keep = set(ranked)
            self.turns = {key: self.turns[key] for key in keep}
            self.counts = {key: val for key, val in self.counts.items() if key in keep}
            self.last = {key: val for key, val in self.last.items() if key in keep}
        try:
            self.write_json(self.path, {
                "version": 1, "turns": self.turns, "counts": self.counts, "last": self.last,
            })
        except OSError as exc:
            logger.warning("[Humanizer·复读] 状态写入失败 (%s)", type(exc).__name__)

    def consider(self, event):
        """Sample the last debounced segment before the normal model request."""
        event.__dict__.pop(_PENDING, None)
        try:
            umo = self._session(event)
            raw = event.message_str or ""
            if not umo or not raw.strip():
                return
            self.turns[umo] = self.turns.get(umo, 0) + 1
            separator = self.plugin._debounce_separator or "\n"
            text = next((part.strip() for part in reversed(raw.split(separator)) if part.strip()), raw.strip())
            min_len = max(1, self._num("min_len", 1, int))
            max_len = max(1, self._num("max_len", 24, int))
            if not min_len <= len(text) <= max_len or _REAL_QUESTION.search(text) or _REQUEST.search(text):
                return
            if not self._allowed(umo, self.now_cn().date().isoformat()):
                return
            words = str(self._get("extra_words", "") or "").replace("，", ",").split(",")
            words = [word for entry in words if (word := entry.strip())]
            if _playful(text, words):
                prob = self._num("prob", 0.08)
            else:
                prob = self._num("prob_normal", 0.0)
            prob = min(max(prob, 0.0), 1.0)
            if prob > 0 and random.random() < prob:
                setattr(event, _PENDING, (self.token, umo, text, monotonic()))
        except Exception as exc:
            if self._get("debug", False):
                logger.debug("[Humanizer·复读] 抽签跳过 (%s)", type(exc).__name__)

    def takeover(self, event, response):
        """Consume this event's candidate and settle cooldown and quota together."""
        pending = event.__dict__.pop(_PENDING, None)
        if pending is None:
            return False
        token, umo, text, sampled_at = pending
        if token is not self.token or monotonic() - sampled_at > 120:
            return False
        try:
            if self._session(event) != umo:
                return False
            today = self.now_cn().date().isoformat()
            # Request and response hooks share the event loop. Keep this check
            # and the update synchronous so parallel responses share one quota.
            if not self._allowed(umo, today):
                return False
            response.completion_text = text
            event.set_extra("_llm_reasoning_content", None)
            event.set_extra("_humanizer_llm_replied", True)
            self.counts[umo] = [today, self._used(umo, today) + 1]
            self.last[umo] = self.turns[umo]
            self._save(umo)
            return True
        except Exception as exc:
            if self._get("debug", False):
                logger.debug("[Humanizer·复读] 接管跳过 (%s)", type(exc).__name__)
            return False


def install_humanizer_parrot(instance):
    """Bind the regex engine to the 4.2.0 overlay and return a restore callback."""
    if not hasattr(instance, "_mon3tr_humanizer_parrot"):
        return None
    if previous := instance._mon3tr_humanizer_parrot:
        return previous.restore

    parrot = _Parrot(instance)

    def restore():
        if instance._mon3tr_humanizer_parrot is parrot:
            del instance._mon3tr_humanizer_parrot

    parrot.restore = restore
    instance._mon3tr_humanizer_parrot = parrot
    return restore
