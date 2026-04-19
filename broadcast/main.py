"""CLI entrypoint: read recipients CSV, broadcast a templated message."""

from __future__ import annotations

import argparse
import asyncio
import csv
import logging
import os
import sys
from pathlib import Path

from .sender import Broadcaster

log = logging.getLogger("broadcast")


def _read_csv(path: Path) -> list[tuple[int, dict[str, str]]]:
    """CSV must have a 'telegram_id' column. All other columns are template vars."""
    out: list[tuple[int, dict[str, str]]] = []
    with path.open("r", encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        if reader.fieldnames is None or "telegram_id" not in reader.fieldnames:
            raise ValueError("CSV must have a 'telegram_id' column")
        for row in reader:
            try:
                uid = int(row.pop("telegram_id"))
            except (TypeError, ValueError):
                log.warning("Skipping row with invalid telegram_id: %r", row)
                continue
            out.append((uid, row))
    return out


async def _run(args: argparse.Namespace) -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    bot_token = os.environ.get("BOT_TOKEN", "")
    if not bot_token and not args.dry_run:
        print("error: BOT_TOKEN env var is required (or use --dry-run)", file=sys.stderr)
        return 2

    recipients = _read_csv(args.recipients)
    if not recipients:
        print("error: no recipients in CSV", file=sys.stderr)
        return 2

    log.info("Loaded %d recipients from %s", len(recipients), args.recipients)

    if args.dry_run:
        for uid, vars_ in recipients[:10]:
            try:
                rendered = args.message.format(**vars_)
            except KeyError as exc:
                rendered = f"<missing placeholder {exc}>"
            print(f"  → {uid}: {rendered}")
        more = len(recipients) - 10
        if more > 0:
            print(f"  (and {more} more — run without --dry-run to actually send)")
        return 0

    counts = {"sent": 0, "forbidden": 0, "skipped": 0, "failed": 0}
    async with Broadcaster(
        bot_token=bot_token,
        broadcast_id=args.broadcast_id,
        delivery_db_path=os.environ.get("DELIVERY_DB_PATH", "delivery_log.sqlite"),
        max_msg_per_sec=float(os.environ.get("MAX_MSG_PER_SEC", "25")),
    ) as b:
        async for result in b.send_to(recipients, message_template=args.message):
            counts[result.status] = counts.get(result.status, 0) + 1
            if result.status == "failed":
                log.warning("Failed for %d: %s", result.user_id, result.detail)
            if (sum(counts.values()) % 100) == 0:
                log.info("Progress: %s", counts)

    log.info("Done. Final counts: %s", counts)
    log.info("Persistent stats for broadcast_id=%s: %s", args.broadcast_id, b.stats)
    return 0


def main() -> int:
    p = argparse.ArgumentParser(prog="broadcast", description="Resumable Telegram broadcast")
    p.add_argument("--recipients", type=Path, required=True, help="Path to CSV with telegram_id column")
    p.add_argument("--message", type=str, required=True, help="Message template with {name}-style placeholders")
    p.add_argument("--broadcast-id", type=str, default="default",
                   help="Identifier for this broadcast (use same id to resume after crash)")
    p.add_argument("--dry-run", action="store_true",
                   help="Print first 10 rendered messages, don't send")
    return asyncio.run(_run(p.parse_args()))


if __name__ == "__main__":
    raise SystemExit(main())
