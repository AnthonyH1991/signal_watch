"""
main.py — Entry point for the Hyperliquid Elite Trader Monitor.

Usage:
    python main.py                 # live mode, full dashboard
    python main.py --mock          # offline mode with synthetic data
    python main.py --mock --no-ui  # headless mock (useful for testing)
    python main.py --db /path/to/custom.db
    python main.py --debug         # verbose logging to monitor.log
"""

import argparse
import asyncio
import json
import logging
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

from config import Config, mock_config
from dashboard import Dashboard
from poller import Poller
from storage import Database

log = logging.getLogger(__name__)


# ── CLI ───────────────────────────────────────────────────────────────────────


def _parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description="Hyperliquid Elite Trader Monitor — real-time position signals",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    p.add_argument(
        "--mock",
        action="store_true",
        help="Use synthetic data instead of the live API (no network required)",
    )
    p.add_argument(
        "--db",
        metavar="PATH",
        type=Path,
        default=None,
        help="SQLite database path (default: hyperliquid.db)",
    )
    p.add_argument(
        "--no-ui",
        action="store_true",
        help="Headless mode: run the poller without the terminal dashboard",
    )
    p.add_argument(
        "--debug",
        action="store_true",
        help="Enable DEBUG-level logging to monitor.log",
    )
    return p.parse_args()


# ── Logging ───────────────────────────────────────────────────────────────────


def _setup_logging(debug: bool, log_path: Path = Path("monitor.log")) -> None:
    """Log to file always; also log to stderr if not running a full-screen UI."""
    level = logging.DEBUG if debug else logging.INFO
    handlers: list[logging.Handler] = [
        logging.FileHandler(log_path, encoding="utf-8"),
    ]
    # When stdout is not a TTY (piped / headless) also echo to stderr
    if not sys.stdout.isatty():
        handlers.append(logging.StreamHandler(sys.stderr))

    logging.basicConfig(
        level=level,
        format="%(asctime)s %(name)-20s %(levelname)-8s %(message)s",
        handlers=handlers,
        force=True,
    )


# ── Background task: midnight UTC JSON export ─────────────────────────────────


async def _midnight_export_loop(db: Database, exports_dir: Path) -> None:
    """Write a daily summary JSON at UTC midnight, then loop."""
    exports_dir.mkdir(parents=True, exist_ok=True)
    while True:
        now  = datetime.now(timezone.utc)
        next = (now + timedelta(days=1)).replace(
            hour=0, minute=0, second=0, microsecond=0
        )
        wait = (next - now).total_seconds()
        log.debug("Midnight export in %.0f s.", wait)

        try:
            await asyncio.sleep(wait)
        except asyncio.CancelledError:
            break

        try:
            summary  = db.get_daily_summary()
            filename = f"daily_{now.strftime('%Y-%m-%d')}.json"
            path     = exports_dir / filename
            path.write_text(json.dumps(summary, indent=2))
            log.info("Daily summary written: %s  (%d events)", path, summary["total_events_24h"])
        except Exception as exc:
            log.error("Midnight export failed: %s", exc, exc_info=True)


# ── Headless runner ───────────────────────────────────────────────────────────


async def _run_headless() -> None:
    """Block indefinitely; exits cleanly on CancelledError."""
    try:
        log.info("Headless mode — press Ctrl-C to stop.")
        await asyncio.Event().wait()
    except asyncio.CancelledError:
        pass


# ── Main ──────────────────────────────────────────────────────────────────────


async def main() -> int:
    args = _parse_args()

    # ── Config ────────────────────────────────────────────────────────────────
    if args.mock:
        cfg = mock_config(
            db_path=args.db or Path("hyperliquid_mock.db"),
            mock_account_count=20,
            poll_interval=5.0,     # faster cycles for demo
        )
    else:
        cfg = Config()
        if args.db:
            cfg.db_path = args.db

    _setup_logging(args.debug)
    log.info("=" * 60)
    log.info("Hyperliquid Monitor starting  (mock=%s, ui=%s)", cfg.mock_mode, not args.no_ui)
    log.info("Database: %s", cfg.db_path)

    # ── Database ──────────────────────────────────────────────────────────────
    db = Database(cfg.db_path)
    db.connect()

    # Tasks started so far (so finally block can always cancel them)
    bg_tasks: list[asyncio.Task] = []
    poller: Poller | None = None

    try:
        # ── Dashboard + Poller ────────────────────────────────────────────────
        if args.no_ui:
            poller = Poller(db, cfg)
        else:
            dashboard = Dashboard(db, cfg)
            poller = Poller(db, cfg, on_event=dashboard.push_event)

        await poller.start()

        # ── Background tasks ──────────────────────────────────────────────────
        bg_tasks = [
            asyncio.create_task(
                _midnight_export_loop(db, cfg.exports_dir),
                name="midnight-export",
            ),
        ]

        # ── Run until quit ────────────────────────────────────────────────────
        if args.no_ui:
            await _run_headless()
        else:
            try:
                await dashboard.run(poller)
            except KeyboardInterrupt:
                pass

    except KeyboardInterrupt:
        # Ctrl-C in headless mode before the run loop starts
        log.info("Interrupted.")

    finally:
        log.info("Shutting down…")

        for t in bg_tasks:
            t.cancel()
        if bg_tasks:
            await asyncio.gather(*bg_tasks, return_exceptions=True)

        if poller:
            await poller.stop()

        db.close()
        log.info("Goodbye.")

    return 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
