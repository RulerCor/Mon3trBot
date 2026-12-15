"""Compatibility used by the reviewed Arknights and GanttKnights overlays."""

import csv
import hashlib
import io
import json
from itertools import groupby


ARKNIGHTS_CARD_LIMIT = 8 * 1024 * 1024
_DELIVERIES = "mon3tr_announcement_deliveries"
_ACKNOWLEDGED = {"accepted", "confirmed"}
_RETRYABLE = {None, "blocked", "rejected"}
GANTT_LEGACY_FIELDS = ("名称", "开始时间", "结束时间", "类型", "来源")


def arknights_card_fits(path):
    """Keep the local size limit even when a Chromium capture passed upstream checks."""
    try:
        return path.is_file() and 0 < path.stat().st_size <= ARKNIGHTS_CARD_LIMIT
    except OSError:
        return False


class _AnnouncementDeliveries:
    """Record results alongside the upstream cursor using the same store lock."""

    def __init__(self, store):
        self.store = store
        self.targets = {}

    async def load(self):
        async with self.store._lock:
            self.targets = self.store._read().get(_DELIVERIES, {})

    async def record(self, umo, keys, state, *, retryable_only=False):
        async with self.store._lock:
            data = self.store._read()
            targets = data.setdefault(_DELIVERIES, {})
            announcements = targets.setdefault(umo, {})
            self.targets = targets
            if retryable_only:
                saved = int(data["announce"].get("watermark") or 0)
                if any(json.loads(key)[2] <= saved or announcements.get(key) not in _RETRYABLE
                       for key in keys):
                    return False
            if any(announcements.get(key) != state for key in keys):
                announcements.update(dict.fromkeys(keys, state))
                self.store._write(data)
            return True

    async def finish(self, watermark, cutoff):
        async with self.store._lock:
            data = self.store._read()
            announce = data["announce"]
            saved = int(announce.get("watermark") or 0)
            targets = data.get(_DELIVERIES, {})
            lower_bound = max(saved, watermark)
            retained = {
                umo: {
                    key: state for key, state in entries.items()
                    if json.loads(key)[2] > lower_bound and json.loads(key)[2] >= cutoff
                }
                for umo, entries in targets.items()
            }
            retained = {umo: entries for umo, entries in retained.items() if entries}
            if lower_bound != saved or retained != targets:
                announce["watermark"] = lower_bound
                data[_DELIVERIES] = retained
                self.store._write(data)


async def deliver_arknights_announcements(
    plugin, fresh, subscribers, watermark, cutoff, build_card
):
    """Send each eligible item at most once while its disposition is uncertain."""
    from astrbot.api import logger
    from astrbot.api.event import MessageChain
    from astrbot.api.message_components import Plain

    from .reminder_delivery import TargetError, _submit, validate_reminder_target

    umos = tuple(dict.fromkeys(
        str(sub.get("umo") or "").strip() for sub in subscribers
    ))
    umos = tuple(umo for umo in umos if umo)
    if not umos:
        return
    source = str(plugin.config.get("feed_source") or "selfhosted")
    entries = {
        json.dumps([source, str(item["id"]), int(item["ts"])]): item for item in fresh
    }
    deliveries = _AnnouncementDeliveries(plugin.store)
    await deliveries.load()
    card_count = max(0, int(plugin.config.get("announce_push_cards", 3) or 0))
    card_keys = tuple(entries)[:card_count]
    summary_keys = tuple(entries)[card_count:]
    cards = {}

    async def submit(umo, target, platform, keys, chain):
        # Persist before sending. A crash between the call and its result must
        # leave an uncertain attempt, never an automatic duplicate.
        if not await deliveries.record(umo, keys, "unknown", retryable_only=True):
            return
        outcome = await _submit(plugin.context.send_message, target, platform, chain)
        if outcome.state != "unknown":
            await deliveries.record(umo, keys, outcome.state)
        if outcome.state not in _ACKNOWLEDGED:
            logger.warning(f"[罗德岛公告] {outcome.describe()}")

    for umo in umos:
        previous = deliveries.targets.get(umo, {})
        pending_cards = [key for key in card_keys if previous.get(key) in _RETRYABLE]
        pending_summary = [key for key in summary_keys if previous.get(key) in _RETRYABLE]
        if not pending_cards and not pending_summary:
            continue
        try:
            target, platform = validate_reminder_target(plugin.context, umo)
        except TargetError as exc:
            await deliveries.record(
                umo, pending_cards + pending_summary, "blocked", retryable_only=True,
            )
            logger.warning(f"[罗德岛公告] {exc}")
            continue
        for key in pending_cards:
            if key not in cards:
                cards[key] = await build_card(entries[key])
            await submit(umo, target, platform, (key,), cards[key])
        if pending_summary:
            text = "\n\n".join(
                f"[{entries[key]['group_cn']}] {entries[key]['title']}\n{entries[key]['date_text']}"
                for key in pending_summary
            )
            chain = MessageChain([Plain(f"官方新公告\n\n{text}")])
            await submit(umo, target, platform, pending_summary, chain)

    def timestamp(key):
        return int(entries[key]["ts"])

    missing_unconfirmed = []
    for umo in umos:
        for key, state in deliveries.targets.get(umo, {}).items():
            if key not in entries and state not in _ACKNOWLEDGED:
                feed, _, stamp = json.loads(key)
                if feed == source and stamp > watermark and stamp >= cutoff:
                    missing_unconfirmed.append(stamp)
    barrier = min(missing_unconfirmed, default=float("inf"))
    # Advance across whole timestamp groups only. A failed or uncertain
    # destination must not take another destination's receipt as its own.
    for stamp, group in groupby(sorted(entries, key=timestamp), key=timestamp):
        if stamp >= barrier or not all(
            deliveries.targets.get(umo, {}).get(key) in _ACKNOWLEDGED
            for key in group for umo in umos
        ):
            break
        watermark = stamp
    await deliveries.finish(watermark, cutoff)


def archive_gantt_legacy_csv(path, original, write_csv):
    """Archive the exact five-column bytes before the official rebuild writes."""
    if original is None:
        return None
    reader = csv.reader(io.StringIO(original.decode("utf-8-sig"), newline=""))
    if tuple(next(reader, ())) != GANTT_LEGACY_FIELDS:
        return None
    key = hashlib.sha256(original).hexdigest()
    archive = path.parent / "legacy-history" / f"{path.stem}.{key}.csv"
    archive.parent.mkdir(exist_ok=True)
    if archive.exists():
        if archive.read_bytes() != original:
            raise OSError("甘特图历史归档内容不一致，原 CSV 已保留")
    else:
        write_csv(archive, original, None)
    return archive
