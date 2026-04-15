"""Telegram sender with error classification and resumable delivery log.

Status taxonomy:
    sent       — message accepted by Telegram
    forbidden  — user blocked the bot, deactivated account, chat not found
    skipped    — already attempted in this broadcast (re-runs are no-op)
    failed     — transient error after one retry; safe to re-run later
"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass
from typing import AsyncIterator, Iterable

from aiogram import Bot
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode
from aiogram.exceptions import (
    TelegramAPIError,
    TelegramBadRequest,
    TelegramForbiddenError,
    TelegramRetryAfter,
)

from .delivery_log import DeliveryLog
from .rate_limit import TokenBucket

log = logging.getLogger(__name__)


@dataclass
class SendResult:
    user_id: int
    status: str
    detail: str = ""


class Broadcaster:
    """Reusable broadcast sender. Use as `async with Broadcaster(...) as b: ...`"""

    def __init__(
        self,
        *,
        bot_token: str,
        broadcast_id: str,
        delivery_db_path: str = "delivery_log.sqlite",
        max_msg_per_sec: float = 25.0,
    ) -> None:
        self._bot_token = bot_token
        self._broadcast_id = broadcast_id
        self._log = DeliveryLog(delivery_db_path)
        self._bucket = TokenBucket(max_msg_per_sec, burst=int(max_msg_per_sec))
        self._bot: Bot | None = None

    async def __aenter__(self) -> "Broadcaster":
        self._bot = Bot(
            token=self._bot_token,
            default=DefaultBotProperties(parse_mode=ParseMode.HTML),
        )
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        if self._bot is not None:
            await self._bot.session.close()

    @property
    def stats(self) -> dict[str, int]:
        return self._log.stats(self._broadcast_id)

    async def send_to(
        self,
        recipients: Iterable[tuple[int, dict[str, str]]] | Iterable[tuple[int, str]],
        *,
        message_template: str,
    ) -> AsyncIterator[SendResult]:
        """Yield one SendResult per recipient. Skips users already in the log.

        recipients can be:
          - iterable of (user_id, {"name": "...", ...})
          - iterable of (user_id, name)  — shortcut for {"name": name}
        """
        if self._bot is None:
            raise RuntimeError("Broadcaster must be used as async context manager")

        for user_id, payload in recipients:
            if isinstance(payload, str):
                personalisation = {"name": payload}
            else:
                personalisation = dict(payload)

            if self._log.already_attempted(self._broadcast_id, user_id):
                yield SendResult(user_id=user_id, status="skipped",
                                 detail="already in delivery log")
                continue

            try:
                rendered = message_template.format(**personalisation)
            except KeyError as exc:
                yield SendResult(user_id=user_id, status="failed",
                                 detail=f"template placeholder {exc} missing")
                continue

            result = await self._send_one(user_id, rendered)
            self._log.record(self._broadcast_id, user_id, result.status)
            yield result

    async def _send_one(self, user_id: int, text: str) -> SendResult:
        assert self._bot is not None
        await self._bucket.acquire()
        for attempt in (1, 2):
            try:
                await self._bot.send_message(chat_id=user_id, text=text)
                return SendResult(user_id=user_id, status="sent")
            except TelegramRetryAfter as exc:
                wait = exc.retry_after + 1
                log.warning("RetryAfter %ds for user %d (attempt %d)", wait, user_id, attempt)
                await asyncio.sleep(wait)
                continue
            except TelegramForbiddenError:
                return SendResult(user_id=user_id, status="forbidden",
                                  detail="bot blocked or user deactivated")
            except TelegramBadRequest as exc:
                detail = str(exc).lower()
                if "chat not found" in detail or "user is deactivated" in detail:
                    return SendResult(user_id=user_id, status="forbidden", detail=detail)
                log.warning("BadRequest for user %d: %s", user_id, exc)
                return SendResult(user_id=user_id, status="failed", detail=str(exc))
            except TelegramAPIError as exc:
                log.warning("Telegram API error for user %d (attempt %d): %s",
                            user_id, attempt, exc)
                if attempt == 2:
                    return SendResult(user_id=user_id, status="failed", detail=str(exc))
                await asyncio.sleep(1.0)
            except Exception as exc:
                log.exception("Unexpected error for user %d", user_id)
                return SendResult(user_id=user_id, status="failed", detail=repr(exc))
        return SendResult(user_id=user_id, status="failed", detail="max retries reached")
