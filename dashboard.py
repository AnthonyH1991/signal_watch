"""
dashboard.py — Rich terminal dashboard for the Hyperliquid position monitor.

Public surface:
    Dashboard(db, cfg)       construct the dashboard
    dashboard.push_event(e)  called by Poller on_event; safe from async context
    await dashboard.run(poller)  blocks until user quits

Key bindings:
    F        cycle rank filter  ALL → ≤50 → ≤200 → ALL
    A        cycle asset filter ALL → BTC → ETH → SOL → ARB → WIF → HYPE → ALL
    R        reset all filters
    E        export all events to timestamped CSV
    Q / ESC / Ctrl-C    quit
"""

import asyncio
import select
import sys
import time
from collections import deque
from datetime import datetime, timezone
from pathlib import Path
from typing import TYPE_CHECKING, Optional

from rich import box
from rich.console import Console
from rich.layout import Layout
from rich.live import Live
from rich.panel import Panel
from rich.table import Table
from rich.text import Text

from config import Config
from storage import Database, Event

if TYPE_CHECKING:
    from poller import Poller

# ── Display constants ─────────────────────────────────────────────────────────

_RANK_FILTERS: list[Optional[int]] = [None, 50, 200]      # None = all ranks
_ASSET_FILTERS: list[Optional[str]] = [
    None, "BTC", "ETH", "SOL", "ARB", "WIF", "HYPE",      # None = all assets
]

_EVENT_STYLE: dict[str, str] = {
    "FLIP":        "bold bright_magenta",
    "ADD":         "bold bright_green",
    "LEVERAGE_UP": "bold bright_yellow",
    "TAKE_PROFIT": "cyan",
    "CLOSE":       "bright_red",
    "NEW":         "bright_blue",
}

_EVENT_ICON: dict[str, str] = {
    "FLIP":        "⇄",
    "ADD":         "▲",
    "LEVERAGE_UP": "⚡",
    "TAKE_PROFIT": "▼",
    "CLOSE":       "✕",
    "NEW":         "★",
}

# Reuse one Console so rich tracks terminal width correctly
_CONSOLE = Console()


# ── Helpers ───────────────────────────────────────────────────────────────────


def _rank_style(rank: int) -> str:
    if rank <= 50:
        return "bold bright_white"
    if rank <= 200:
        return "white"
    return "dim white"


def _fmt_addr(address: str) -> str:
    """Shorten to 0xABCD…efgh (10 visible chars + ellipsis)."""
    if len(address) > 12:
        return f"{address[:6]}…{address[-4:]}"
    return address


def _age(ts: int) -> str:
    delta = int(time.time()) - ts
    if delta < 60:
        return f"{delta}s"
    if delta < 3600:
        return f"{delta // 60}m"
    if delta < 86_400:
        return f"{delta // 3600}h"
    return f"{delta // 86_400}d"


def _build_layout() -> Layout:
    layout = Layout()
    layout.split_column(
        Layout(name="status", size=3),
        Layout(name="main"),
        Layout(name="footer", size=1),
    )
    layout["main"].split_row(
        Layout(name="events", ratio=3),
        Layout(name="sidebar", ratio=2),
    )
    layout["sidebar"].split_column(
        Layout(name="tpd",   ratio=5),
        Layout(name="flips", ratio=2),
    )
    return layout


# ── Dashboard ─────────────────────────────────────────────────────────────────


class Dashboard:
    """Rich terminal dashboard.  One instance per process."""

    def __init__(self, db: Database, cfg: Config) -> None:
        self._db = db
        self._cfg = cfg
        self._poller: Optional["Poller"] = None

        # Filter state (indices into the cycle lists above)
        self._rank_idx: int = 0
        self._asset_idx: int = 0

        # Short-lived status message shown in the footer after an export
        self._msg: str = ""
        self._msg_until: float = 0.0

        self._stop = asyncio.Event()
        self._started_at = time.time()
        self._layout = _build_layout()

    # ── Public ────────────────────────────────────────────────────────────────

    def push_event(self, event: Event) -> None:
        """Called by the Poller on_event callback (sync, always from the event loop)."""
        # No state stored here — we pull live from the DB on each render.
        # This method exists so callers have a hook for future notification
        # logic (e.g., audio alerts, webhook pings).
        pass

    def stop(self) -> None:
        """Signal the run loop to exit."""
        self._stop.set()

    async def run(self, poller: "Poller") -> None:
        """Main display loop.  Blocks until Q/ESC/Ctrl-C or stop() is called."""
        self._poller = poller
        loop = asyncio.get_event_loop()

        use_keyboard = sys.stdin.isatty()
        old_settings = None

        if use_keyboard:
            try:
                import termios
                import tty
                old_settings = termios.tcgetattr(sys.stdin.fileno())
                tty.setraw(sys.stdin.fileno())
            except Exception:
                use_keyboard = False

        try:
            with Live(
                self._render(),
                screen=True,
                auto_refresh=False,
                console=_CONSOLE,
            ) as live:
                last_refresh = 0.0

                while not self._stop.is_set():
                    # ── Keyboard ─────────────────────────────────────────────
                    if use_keyboard:
                        key = await loop.run_in_executor(None, _poll_key, 0.05)
                        if key is not None and self._handle_key(key):
                            break
                    else:
                        await asyncio.sleep(0.05)

                    # ── Refresh display at configured rate ───────────────────
                    now = time.monotonic()
                    if now - last_refresh >= self._cfg.dashboard_refresh:
                        live.update(self._render())
                        live.refresh()
                        last_refresh = now

        finally:
            if old_settings is not None:
                try:
                    import termios
                    termios.tcsetattr(
                        sys.stdin.fileno(), termios.TCSADRAIN, old_settings
                    )
                except Exception:
                    pass

    # ── Key handling ──────────────────────────────────────────────────────────

    def _handle_key(self, key: str) -> bool:
        """Process one keypress.  Returns True to exit the run loop."""
        k = key.lower()

        if k in ("q", "\x03", "\x1b"):      # Q, Ctrl-C, ESC
            return True

        if k == "f":
            self._rank_idx = (self._rank_idx + 1) % len(_RANK_FILTERS)

        elif k == "a":
            self._asset_idx = (self._asset_idx + 1) % len(_ASSET_FILTERS)

        elif k == "r":
            self._rank_idx = 0
            self._asset_idx = 0
            self._set_msg("Filters reset.")

        elif k == "e":
            asyncio.create_task(self._export_csv())

        return False

    def _set_msg(self, text: str, duration: float = 5.0) -> None:
        self._msg = text
        self._msg_until = time.monotonic() + duration

    async def _export_csv(self) -> None:
        """Export all events to a timestamped CSV file (runs in thread executor)."""
        stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
        path = self._cfg.exports_dir / f"events_{stamp}.csv"
        loop = asyncio.get_event_loop()
        try:
            count = await loop.run_in_executor(
                None, self._db.export_events_csv, path
            )
            self._set_msg(f"✓  Exported {count} events → {path.name}")
        except Exception as exc:
            self._set_msg(f"✗  Export failed: {exc}")

    # ── Active filter values ──────────────────────────────────────────────────

    @property
    def _filter_rank(self) -> Optional[int]:
        return _RANK_FILTERS[self._rank_idx]

    @property
    def _filter_asset(self) -> Optional[str]:
        return _ASSET_FILTERS[self._asset_idx]

    # ── Renderers ─────────────────────────────────────────────────────────────

    def _render(self) -> Layout:
        self._layout["status"].update(self._render_status())
        self._layout["events"].update(self._render_events())
        self._layout["tpd"].update(self._render_tpd())
        self._layout["flips"].update(self._render_flips())
        self._layout["footer"].update(self._render_footer())
        return self._layout

    def _render_status(self) -> Panel:
        p = self._poller
        acct_total   = self._db.get_account_count()
        acct_skipped = self._db.get_skipped_count()
        events_1h    = self._db.count_all_events_since(int(time.time()) - 3_600)

        if p and p.last_poll_at:
            age = int(time.time() - p.last_poll_at)
            poll_str = f"{age}s ago"
            cycles   = str(p.poll_cycle_count)
        else:
            poll_str = "pending…"
            cycles   = "0"

        uptime_s  = int(time.time() - self._started_at)
        uptime_h  = uptime_s // 3600
        uptime_m  = (uptime_s % 3600) // 60

        t = Text()
        t.append("⬤ LIVE  ", style="bold green")
        t.append(f"Accounts: ", style="dim")
        t.append(f"{acct_total - acct_skipped}", style="bright_white")
        t.append(f"/{acct_total}", style="dim")
        if acct_skipped:
            t.append(f"  ({acct_skipped} skipped)", style="yellow")
        t.append("   Events/1h: ", style="dim")
        t.append(f"{events_1h}", style="bright_white")
        t.append("   Last poll: ", style="dim")
        t.append(poll_str, style="bright_white")
        t.append("   Cycles: ", style="dim")
        t.append(cycles, style="bright_white")
        t.append("   Uptime: ", style="dim")
        t.append(f"{uptime_h}h {uptime_m:02d}m", style="bright_white")

        return Panel(t, style="on grey11", padding=(0, 1))

    def _render_events(self) -> Panel:
        events = self._db.get_recent_events(
            limit=self._cfg.event_feed_limit,
            max_rank=self._filter_rank,
            asset=self._filter_asset,
        )

        table = Table(
            show_header=True,
            header_style="bold dim",
            box=box.SIMPLE,
            expand=True,
            show_edge=False,
            padding=(0, 1),
        )
        table.add_column("#",       justify="right",  width=4,  no_wrap=True)
        table.add_column("Address", justify="left",   width=12, no_wrap=True)
        table.add_column("Asset",   justify="left",   width=5,  no_wrap=True)
        table.add_column("Event",   justify="left",   width=14, no_wrap=True)
        table.add_column("Δ Size",  justify="right",  width=11, no_wrap=True)
        table.add_column("Conf",    justify="center", width=4,  no_wrap=True)
        table.add_column("Age",     justify="right",  width=5,  no_wrap=True)

        if not events:
            table.add_row(
                "", "", "",
                Text("No events yet", style="dim italic"),
                "", "", "",
            )
        else:
            for ev in events:
                rs    = _rank_style(ev.rank)
                es    = _EVENT_STYLE.get(ev.event_type, "white")
                icon  = _EVENT_ICON.get(ev.event_type, "?")
                label = Text(f"{icon} {ev.event_type}", style=es)

                if ev.size_delta is not None:
                    dsize = Text(f"{ev.size_delta:+.4f}", style=es)
                else:
                    dsize = Text("—", style="dim")

                if ev.confidence == "HIGH":
                    conf = Text("HIGH", style="bold green")
                else:
                    conf = Text("inf.", style="dim")

                # For FLIPs, show the side transition in the Δ Size column
                if ev.event_type == "FLIP" and ev.old_side and ev.new_side:
                    arrow = "→"
                    dsize = Text(
                        f"{ev.old_side[0].upper()}{arrow}{ev.new_side[0].upper()}",
                        style=es,
                    )

                table.add_row(
                    Text(str(ev.rank), style=rs),
                    Text(_fmt_addr(ev.address), style=rs),
                    Text(ev.asset, style="white"),
                    label,
                    dsize,
                    conf,
                    Text(_age(ev.timestamp), style="dim"),
                )

        # Build panel title with active filter annotations.
        # Use a Text object to avoid rich interpreting "[rank≤50]" as markup.
        filters: list[str] = []
        if self._filter_rank:
            filters.append(f"rank≤{self._filter_rank}")
        if self._filter_asset:
            filters.append(f"asset={self._filter_asset}")

        title = Text("Live Events", style="bold")
        if filters:
            title.append(f"  [{', '.join(filters)}]", style="dim white")

        return Panel(table, title=title, border_style="bright_blue")

    def _render_tpd(self) -> Panel:
        records  = self._db.get_top_tpd(limit=20)
        acct_map = {a.address: a for a in self._db.get_all_accounts()}

        table = Table(
            show_header=True,
            header_style="bold dim",
            box=box.SIMPLE,
            expand=True,
            show_edge=False,
            padding=(0, 1),
        )
        table.add_column("#",       justify="right", width=4)
        table.add_column("Address", justify="left",  width=12)
        table.add_column("TPD",     justify="right", width=7)

        if not records:
            table.add_row("", Text("No TPD data yet", style="dim italic"), "")
        else:
            for rec in records:
                acct  = acct_map.get(rec.address)
                rank  = acct.rank if acct else 999
                rs    = _rank_style(rank)

                # Colour-code velocity: >30 = hot, >10 = warm, else cool
                if rec.trades_per_day > 30:
                    tpd_style = "bold bright_cyan"
                elif rec.trades_per_day > 10:
                    tpd_style = "cyan"
                else:
                    tpd_style = "dim cyan"

                table.add_row(
                    Text(str(rank), style=rs),
                    Text(_fmt_addr(rec.address), style=rs),
                    Text(f"{rec.trades_per_day:.1f}", style=tpd_style),
                )

        return Panel(table, title="[bold]Top Activity (TPD)[/]", border_style="cyan")

    def _render_flips(self) -> Panel:
        fs = self._db.get_flip_summary()

        table = Table(
            show_header=False,
            box=box.SIMPLE,
            expand=True,
            show_edge=False,
            padding=(0, 1),
        )
        table.add_column("Window", width=8)
        table.add_column("Count",  justify="right", width=5)

        for label, key in [("1 hour", "1h"), ("6 hours", "6h"), ("24 hrs", "24h")]:
            count = fs[key]
            if count > 10:
                style = "bold bright_red"
            elif count > 0:
                style = "bright_red"
            else:
                style = "dim"
            table.add_row(label, Text(str(count), style=style))

        return Panel(table, title="[bold]Flips[/]", border_style="red")

    def _render_footer(self) -> Text:
        rank_label  = f"≤{self._filter_rank}" if self._filter_rank else "ALL"
        asset_label = self._filter_asset or "ALL"

        t = Text(justify="left")
        t.append(" [F]", style="bold")
        t.append(f" Rank:{rank_label}  ", style="white")
        t.append("[A]", style="bold")
        t.append(f" Asset:{asset_label}  ", style="white")
        t.append("[R]", style="bold")
        t.append(" Reset  ", style="white")
        t.append("[E]", style="bold")
        t.append(" Export CSV  ", style="white")
        t.append("[Q]", style="bold")
        t.append(" Quit", style="white")

        # Show export / status message if within its display window
        if self._msg and time.monotonic() < self._msg_until:
            t.append(f"     {self._msg}", style="bold green")

        return t


# ── Module-level keyboard helper (runs in executor thread) ────────────────────


def _poll_key(timeout: float = 0.05) -> Optional[str]:
    """Block for up to `timeout` seconds; return a single char or None."""
    try:
        if select.select([sys.stdin], [], [], timeout)[0]:
            return sys.stdin.read(1)
    except (OSError, ValueError):
        pass
    return None
