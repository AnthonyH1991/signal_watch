"""
config.py — All tunables in one place.

Every magic number in the system lives here. Pass a Config instance to
any component that needs it; nothing else reads os.environ or argparse.
"""

from dataclasses import dataclass, field
from pathlib import Path


@dataclass
class Config:
    # ── API ───────────────────────────────────────────────────────────────────
    api_url: str = "https://api.hyperliquid.xyz/info"
    max_rps: float = 10.0           # hard ceiling: requests per second
    request_timeout: float = 15.0   # httpx timeout per request (seconds)

    # ── Watchlist ─────────────────────────────────────────────────────────────
    top_n_accounts: int = 500
    leaderboard_interval: float = 6 * 3600.0   # refresh every 6 hours

    # ── Position polling ──────────────────────────────────────────────────────
    poll_interval: float = 45.0     # seconds between full sweep starts
    batch_size: int = 10            # concurrent requests per batch
    batch_delay: float = 1.0        # seconds between batches (rate pacing)

    # ── TPD ───────────────────────────────────────────────────────────────────
    tpd_interval: float = 3600.0    # recalculate every hour
    tpd_window: int = 86_400        # rolling 24-hour window in seconds

    # ── Error handling ────────────────────────────────────────────────────────
    error_threshold: int = 3        # consecutive errors before skip
    skip_duration: int = 1800       # 30-minute skip window in seconds

    # ── Change detection thresholds ───────────────────────────────────────────
    # A size reduction of >= close_threshold is logged as CLOSE; below is TAKE_PROFIT.
    close_threshold: float = 0.80
    # Floating-point equality tolerance for size/margin comparisons.
    size_epsilon: float = 1e-8

    # ── Alert priority tiers ─────────────────────────────────────────────────
    high_priority_max_rank: int = 50    # ranks  1 – 50
    medium_priority_max_rank: int = 200 # ranks 51 – 200  (201–500 = low)

    # ── Paths ─────────────────────────────────────────────────────────────────
    db_path: Path = field(default_factory=lambda: Path("hyperliquid.db"))
    debug_dir: Path = field(default_factory=lambda: Path("debug"))
    exports_dir: Path = field(default_factory=lambda: Path("exports"))
    debug_retention_hours: int = 24

    # ── Dashboard ─────────────────────────────────────────────────────────────
    dashboard_refresh: float = 2.0  # UI redraw interval in seconds
    event_feed_limit: int = 50      # rows in the live event table

    # ── Mock / testing ────────────────────────────────────────────────────────
    mock_mode: bool = False
    mock_account_count: int = 20


# Convenience factory for offline / CI runs
def mock_config(**overrides) -> Config:
    """Return a Config wired for testing: mock mode, fast intervals, temp paths."""
    defaults = dict(
        mock_mode=True,
        mock_account_count=10,
        poll_interval=2.0,
        batch_delay=0.05,
        leaderboard_interval=9999.0,
        tpd_interval=9999.0,
        db_path=Path("/tmp/hl_mock.db"),
        debug_dir=Path("/tmp/hl_debug"),
    )
    defaults.update(overrides)
    return Config(**defaults)
