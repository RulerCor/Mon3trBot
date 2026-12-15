"""Humanizer commitments.json v1, using explicit AstrBot hook entry points."""

import asyncio
import json
import logging
import math
import os
import tempfile
import uuid
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from .humanizer_commitments_extract import confirmed, extract


logger = logging.getLogger(__name__)
_CHINA_TIME = timezone(timedelta(hours=8))
_EXPIRE_DAYS = 7


def _now():
    return datetime.now(_CHINA_TIME)


def _number(value, cast, fallback):
    try:
        return cast(value)
    except (ValueError, TypeError, OverflowError):
        return fallback


def _session(event):
    # An AstrBot scheduled job's internal report is not a Humanizer reply.
    if getattr(event, "event_kind", None) == "agent_wakeup" and getattr(event, "source", None) == "cron":
        return ""
    session = str(getattr(event, "unified_msg_origin", "") or "")
    platform, kind, target = (session.split(":", 2) + ["", ""])[:3]
    return session if platform and target and kind in ("FriendMessage", "GroupMessage") else ""


def _pending(book, session, today):
    floor = (today - timedelta(days=_EXPIRE_DAYS)).isoformat()
    rows = [
        row for row in book["commitments"]
        if row.get("umo") == session and row.get("status") == "pending"
        and isinstance(row.get("due_date"), str) and row["due_date"] >= floor
    ]
    return sorted(rows, key=lambda row: row["due_date"])


class HumanizerCommitments:
    def __init__(self, path, proactive_config, context, *, clock=_now):
        self.path = Path(path)
        self.config = proactive_config
        self.context = context
        self.clock = clock
        self._reviews = {}

    def _read(self):
        try:
            book = json.loads(self.path.read_text(encoding="utf-8-sig"))
        except FileNotFoundError:
            return {"version": 1, "commitments": []}
        if (
            not isinstance(book, dict) or book.get("version") != 1
            or not isinstance(book.get("commitments"), list)
            or not all(isinstance(row, dict) for row in book["commitments"])
        ):
            raise ValueError("Unsupported commitments file")
        return book

    def _save(self, book, session, now):
        floor = (now.date() - timedelta(days=_EXPIRE_DAYS)).isoformat()
        for row in book["commitments"]:
            if row.get("umo") != session:
                continue
            due = row.get("due_date")
            if row.get("status") == "pending" and isinstance(due, str) and due < floor:
                try:
                    date.fromisoformat(due)
                except ValueError:
                    continue
                row.update(status="expired", resolved_ts=now.timestamp())
        self.path.parent.mkdir(parents=True, exist_ok=True)
        stream = tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8", dir=self.path.parent, delete=False
        )
        staged = Path(stream.name)
        try:
            with stream:
                json.dump(book, stream, ensure_ascii=False, indent=2)
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(staged, self.path)
        finally:
            staged.unlink(missing_ok=True)

    def capture(self, event, response):
        cfg = self.config()
        session = _session(event)
        if not session or not cfg.get("commitments_enable", False):
            return
        if session.split(":", 2)[1] == "GroupMessage" and not cfg.get("commitments_track_groups", False):
            return
        text = getattr(response, "completion_text", None)
        if not isinstance(text, str) or getattr(response, "tools_call_name", None):
            return
        now = self.clock()
        candidates = extract(text, now.date())
        if cfg.get("commitments_debug", False):
            logger.debug("Humanizer commitment candidates: %d", len(candidates))
        if not candidates:
            return
        if not cfg.get("llm_confirm", True) or session in self._reviews:
            self._add(session, candidates, now)
            return
        task = asyncio.create_task(self._review(session, text, candidates, now, cfg))
        self._reviews[session] = task
        task.add_done_callback(lambda _: self._reviews.pop(session, None))

    async def _review(self, session, text, candidates, now, cfg):
        target = str(cfg.get("commitments_extract_model") or "").strip()
        timeout = _number(cfg.get("commitments_extract_timeout"), float, 30.0)
        if not math.isfinite(timeout):
            timeout = 30.0
        try:
            async with asyncio.timeout(min(timeout, 120)):
                provider = self.context.get_provider_by_id(target) if "/" in target else None
                provider_id = target if provider else await self.context.get_current_chat_provider_id(session)
                model = provider.get_model() if provider else target.split("/", 1)[-1]
                result = await self.context.llm_generate(
                    chat_provider_id=provider_id,
                    prompt=f"今天是 {now.date()}。只提取助手明确承诺的未来行动。"
                           f"输出 JSON 数组，字段 text 和 due_date (YYYY-MM-DD)，无承诺返回 []。\n{text[:400]}",
                    **({"model": model} if model else {}),
                )
                reviewed = confirmed(getattr(result, "completion_text", None), now.date())
                if reviewed is not None:
                    candidates = reviewed
        except Exception:
            logger.debug("Humanizer commitment review unavailable; using regex match")
        if self.config().get("commitments_enable", False):
            self._add(session, candidates, now)

    def _add(self, session, candidates, now):
        if not candidates:
            return
        try:
            book = self._read()
            pending = len(_pending(book, session, now.date()))
            rows = book["commitments"]
            known = {(str(row.get("due_date")), str(row.get("text", ""))[:12])
                     for row in rows if row.get("umo") == session}
            added = 0
            for text, due, source in candidates:
                key = (due, text[:12])
                if pending + added >= 6 or key in known:
                    continue
                rows.append({
                    "id": f"c-{uuid.uuid4().hex}", "umo": session, "text": text,
                    "due_date": due, "source": source, "status": "pending",
                    "created_ts": now.timestamp(), "resolved_ts": None,
                })
                added += 1
                known.add(key)
            if added:
                self._save(book, session, now)
        except (OSError, ValueError):
            logger.warning("Humanizer could not read or save the commitment book")

    def inject(self, event, request):
        cfg = self.config()
        session = _session(event)
        if not session or not (cfg.get("commitments_enable") and cfg.get("inject_in_chat", True)):
            return
        today = self.clock().date()
        grace = max(0, _number(cfg.get("remind_grace_days"), int, 2))
        floor = (today - timedelta(days=min(grace, _EXPIRE_DAYS))).isoformat()
        try:
            rows = _pending(self._read(), session, today)
        except (OSError, ValueError):
            return
        due = [f"「{str(row.get('text', ''))[:60]}」（{row['due_date']}）"
               for row in rows if floor <= row["due_date"] <= today.isoformat()][:3]
        parts = getattr(request, "extra_user_content_parts", None)
        if due and parts is not None:
            from astrbot.core.agent.message import TextPart

            note = "你答应过对方的事到期了：" + "、".join(due) + "。做到了就自然汇报，否则轻量说明或改期。"
            if not any(getattr(part, "text", None) == note for part in parts):
                parts.append(TextPart(text=note).mark_as_temp())

    def command(self, event, action, arg=""):
        session = _session(event)
        if not session or not self.config().get("commitments_enable", False):
            return "承诺簿未启用或会话不可用。"
        now = self.clock()
        try:
            book = self._read()
            rows = _pending(book, session, now.date())
            if action == "list":
                if not rows:
                    return "当前会话没有待办承诺。"
                lines = [f"待办承诺（{len(rows)}）："]
                for index, row in enumerate(rows, 1):
                    due = row["due_date"]
                    overdue = " 〔逾期〕" if due < now.date().isoformat() else ""
                    lines.append(f"{index}. [{due}]{overdue} {str(row.get('text', ''))[:30]}")
                return "\n".join([*lines, "核销 /commitment_done <序号>，作废 /commitment_drop <序号>"])
            if action not in ("done", "drop"):
                raise ValueError("Unsupported commitment command")
            index = _number(arg, int, 0)
            if not 1 <= index <= len(rows):
                return f"请给有效序号（当前 {len(rows)} 条待办），先用 /commitment_list 查看。"
            rows[index - 1].update(status="done" if action == "done" else "expired",
                                   resolved_ts=now.timestamp())
            self._save(book, session, now)
            return "已核销。" if action == "done" else "已作废。"
        except (OSError, ValueError):
            return "承诺簿读写失败，历史文件已保留。"

    async def close(self):
        tasks = tuple(self._reviews.values())
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
