# telegram-broadcast-rate-limited

Send a message to thousands of Telegram users without:

- getting your bot **rate-limited by Telegram** (30 msg/sec to different chats — hard limit)
- losing track of who already received it (so you can **resume after a crash**)
- crashing on `TelegramForbiddenError: bot was blocked by the user` (the #1 reason naive broadcasts die at message ~50)

Built from a real flow: I had to ship "the bot now has /text command — try it!" to ~3000 paying customers in production, and the standard "for user_id in users: bot.send_message(...)" approach would have done exactly none of the above safely.

## Features

- **Token-bucket rate limiter**: 30 msg/sec by default, per-chat fairness optional
- **SQLite delivery log**: each `(broadcast_id, user_id)` is recorded once; resuming skips already-delivered users automatically
- **Forbidden-tolerant**: `TelegramForbiddenError`, `TelegramBadRequest` (chat not found), and unknown bots blocked are recorded as terminal failures, never retried
- **Backoff on RetryAfter**: respects `retry_after` from Telegram, sleeps and retries once
- **Dry run mode**: prints the recipient list without sending — always test first
- **CSV input**: pipe in a list of telegram_ids and an optional column for personalisation

## Quickstart

```bash
git clone https://github.com/Ralphcode-collab/telegram-broadcast-rate-limited
cd telegram-broadcast-rate-limited
pip install -r requirements.txt
export BOT_TOKEN=123456:your_real_token

# Dry run first — always
python -m broadcast.main --recipients examples/users.csv --message "Hello {name}!" --dry-run

# Real send
python -m broadcast.main --recipients examples/users.csv --message "Hello {name}!"

# Resume an interrupted broadcast (uses same broadcast_id)
python -m broadcast.main --recipients examples/users.csv --message "Hello {name}!" --broadcast-id 2026-04-22-text-feature
```

## How resume works

Every send writes one row to `delivery_log.sqlite`:

```
broadcast_id        user_id   status     attempted_at
2026-04-22-text     12345     sent       2026-04-22T05:53:21
2026-04-22-text     12346     forbidden  2026-04-22T05:53:21
2026-04-22-text     12347     sent       2026-04-22T05:53:22
```

When you re-run with the same `--broadcast-id`, users with a recorded status (any: sent OR forbidden) are skipped. So a crashed broadcast resumes exactly where it left off, no duplicates.

## Project layout

```
broadcast/
├── __init__.py
├── main.py            CLI entry point
├── rate_limit.py      Token bucket (asyncio-safe)
├── delivery_log.py    SQLite idempotency tracker
└── sender.py          aiogram wrapper with error classification
examples/
└── users.csv          Sample input (telegram_id,name)
tests/
├── test_rate_limit.py    Rate limiter timing
└── test_delivery_log.py  SQLite roundtrip
```

## Telegram limits, briefly

- **Group/channel**: 20 messages/min per chat
- **User DMs (this tool)**: ~30 different chats/sec, soft-rate-limited above
- **Burst > 30**: Telegram returns `RetryAfter(seconds=N)`; this tool sleeps and retries once

If you go above ~25 msg/sec sustained, expect occasional `RetryAfter`. The bucket here is set to 25 by default for safety.

## Use as a library

```python
import asyncio
from broadcast.sender import Broadcaster

async def main():
    async with Broadcaster(bot_token="...", broadcast_id="2026-04-22-text") as b:
        async for result in b.send_to([
            (12345, "Anna"),
            (12346, "Borys"),
        ], message_template="Hi {name}, the /text command is live!"):
            print(result)

asyncio.run(main())
```

## License

MIT.
