"""Chinese date and promise matching adapted from Humanizer 4.0.5 (AGPL-3.0)."""

import json
import re
from datetime import date, timedelta


_DAYS = dict(zip("一二三四五六日", range(1, 8))) | {"两": 2, "天": 7}
_RELATIVE = (
    (r"今天|今晚|今夜|今儿", 0), (r"明晚|明早|明儿|明天|明日", 1),
    (r"大后天", 3), (r"后天", 2),
)
_WEEK = re.compile(r"(?:(下下|下)个?)?(?:周|星期|礼拜)([一二三四五六日天1-7]?)")
_AFTER = re.compile(r"(?:过|再过)([一二三四五六两日]|[2-9]|[12][0-9]|30)个?[天日]")
_MONTH_DAY = re.compile(r"(\d{1,2})月(\d{1,2})[日号]|(\d{1,2})/(\d{1,2})")
_ACTION = r"查|问|看|弄|写|做|带|试|记|提醒|搞定|解决|发|准备|安排|办"
_PROMISE = re.compile(
    rf"(?:帮你|替你|给你)(?:好好)?(?:{_ACTION})"
    r"|(?:我|咱们?|俺)(?:来|去|会|一定|肯定|保证|尽量|争取|说啥都|帮你|给你|替你)"
    r"|(?:到时|到时候|回头|明天|后天|改天)提醒你|包在(?:我|俺)身上"
)
_CHATTER = re.compile(r"见面|拜拜|晚安|早安|睡了|起床|下次再|回头再说|开玩笑|你说得|你觉得|你以为")


def _due(sentence, today):
    for anchor, offset in _RELATIVE:
        if re.search(anchor, sentence):
            return today + timedelta(days=offset)
    for match in _WEEK.finditer(sentence):
        week, weekday = match.groups()
        if not week and not weekday:
            continue
        day = _DAYS.get(weekday) or int(weekday or "1")
        if week:
            return today + timedelta(days=(14 if week == "下下" else 7) + day - 1 - today.weekday())
        return today + timedelta(days=(day - 1 - today.weekday()) % 7 or 7)
    if "周末" in sentence:
        return today + timedelta(days=(5 - today.weekday()) % 7)
    match = _AFTER.search(sentence)
    if match:
        return today + timedelta(days=_DAYS.get(match[1]) or int(match[1]))
    match = _MONTH_DAY.search(sentence)
    if match:
        month, day = (int(value) for value in match.groups() if value is not None)
        try:
            due = today.replace(month=month, day=day)
            return due if due >= today else due.replace(year=today.year + 1)
        except ValueError:
            return None
    return None


def extract(text, today):
    found = {}
    for sentence in re.split(r"[。；;！\n]+", text):
        sentence = sentence.strip()
        if not 6 <= len(sentence) <= 60 or sentence.endswith(("?", "？")):
            continue
        if _CHATTER.search(sentence) or not _PROMISE.search(sentence):
            continue
        due = _due(sentence, today)
        if due:
            found.setdefault((due, sentence[:12]), (sentence, due.isoformat(), "regex"))
        if len(found) >= 2:
            break
    return list(found.values())


def confirmed(text, today):
    """An explicit empty array rejects all candidates. Invalid JSON permits fallback."""
    if not isinstance(text, str):
        return None
    decoder = json.JSONDecoder()
    for bracket in re.finditer(r"\[", text):
        try:
            entries, _ = decoder.raw_decode(text, bracket.start())
        except ValueError:
            continue
        result = []
        for entry in entries:
            if not isinstance(entry, dict):
                continue
            summary = " ".join(str(entry.get("text") or "").split())
            try:
                due = date.fromisoformat(entry.get("due_date", ""))
            except (ValueError, TypeError):
                continue
            if 0 < len(summary) <= 100 and due >= today:
                result.append((summary, due.isoformat(), "llm"))
        return result[:3]
    return None
