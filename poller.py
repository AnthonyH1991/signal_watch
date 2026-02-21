"""
poller.py — Async polling engine for the Hyperliquid monitor.

Public surface:
    Poller               – top-level orchestrator; start() / stop()

Internal classes:
    RateLimiter          – async token-bucket; hard-caps outbound RPS
    DebugLogger          – daily JSONL rotation with 24-h TTL purge
    HyperliquidClient    – live API wrapper (httpx)
    MockHyperliquidClient– deterministic fake data for offline testing

Module-level helpers:
    _parse_leaderboard   – raw API rows → list[Account]
    _parse_positions     – clearinghouseState dict → list[Position]
    _count_perp_fills_24h– userFills list → float TPD
"""

import asyncio
import json
import logging
import random
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable, Optional

import httpx

from config import Config
from storage import Account, Database, Event, Position

log = logging.getLogger(__name__)

# Deferred import of detector so poller is testable without a complete
# detector.py.  The stub returns [] so DB and poll plumbing can be verified
# independently before the detection logic is wired in.
try:
    from detector import detect_changes as _detect_changes
except ImportError:  # pragma: no cover
    log.warning("detector.py not found — change detection disabled (stub active).")

    def _detect_changes(  # type: ignore[misc]
        current_map: dict[str, Position],
        last_map: dict[str, Position],
        account: Account,
    ) -> list[Event]:
        return []


# ── RateLimiter ───────────────────────────────────────────────────────────────


class RateLimiter:
    """Async token-bucket rate limiter.

    Maintains a bucket that refills at `rate` tokens/second (capped at `rate`).
    Each acquire() consumes one token.  If the bucket is empty it sleeps just
    long enough to earn the next token before returning.
    """

    def __init__(self, rate: float = 10.0) -> None:
        self._rate = rate
        self._tokens: float = rate      # start full
        self._last_refill = time.monotonic()
        self._lock = asyncio.Lock()

    async def acquire(self) -> None:
        async with self._lock:
            now = time.monotonic()
            elapsed = now - self._last_refill
            self._tokens = min(self._rate, self._tokens + elapsed * self._rate)
            self._last_refill = now

            if self._tokens < 1.0:
                # Sleep exactly long enough to earn one token
                wait = (1.0 - self._tokens) / self._rate
                await asyncio.sleep(wait)
                self._last_refill = time.monotonic()
                self._tokens = 0.0
            else:
                self._tokens -= 1.0


# ── DebugLogger ───────────────────────────────────────────────────────────────


class DebugLogger:
    """Writes raw API payloads to daily JSONL files.

    One file per UTC calendar day: ``YYYY-MM-DD.jsonl``.
    ``purge_old()`` deletes files whose mtime exceeds the retention window.
    """

    def __init__(self, debug_dir: Path, retention_hours: int = 24) -> None:
        self._dir = debug_dir
        self._retention_s = retention_hours * 3600
        self._dir.mkdir(parents=True, exist_ok=True)

    def log(self, endpoint: str, address: str, payload: object) -> None:
        """Append one record synchronously.  Errors are swallowed (non-critical)."""
        today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        path = self._dir / f"{today}.jsonl"
        record = {
            "ts": int(time.time()),
            "endpoint": endpoint,
            "address": address[:10] + "…",   # partial — no full address in debug logs
            "data": payload,
        }
        try:
            with path.open("a") as fh:
                fh.write(json.dumps(record, default=str) + "\n")
        except OSError as exc:
            log.warning("Debug log write failed: %s", exc)

    def purge_old(self) -> int:
        """Delete JSONL files older than the retention window. Returns count deleted."""
        cutoff = time.time() - self._retention_s
        deleted = 0
        for path in self._dir.glob("*.jsonl"):
            try:
                if path.stat().st_mtime < cutoff:
                    path.unlink()
                    deleted += 1
                    log.debug("Purged debug log: %s", path.name)
            except OSError:
                pass
        return deleted


# ── HyperliquidClient ─────────────────────────────────────────────────────────


class HyperliquidClient:
    """Live Hyperliquid public API client.

    All requests are rate-limited via the shared RateLimiter and optionally
    mirrored to the DebugLogger.
    """

    def __init__(
        self,
        config: Config,
        rate_limiter: RateLimiter,
        debug_logger: Optional[DebugLogger] = None,
    ) -> None:
        self._url = config.api_url
        self._limiter = rate_limiter
        self._debug = debug_logger
        self._http = httpx.AsyncClient(timeout=config.request_timeout)

    async def close(self) -> None:
        await self._http.aclose()

    async def _post(self, payload: dict) -> object:
        """Rate-limited POST to the info endpoint."""
        await self._limiter.acquire()
        response = await self._http.post(self._url, json=payload)
        response.raise_for_status()
        return response.json()

    async def get_leaderboard(self) -> list[dict]:
        raw = await self._post({"type": "leaderboard"})
        if self._debug:
            self._debug.log("leaderboard", "global", raw)
        return raw.get("leaderboardRows", [])  # type: ignore[union-attr]

    async def get_clearing_state(self, address: str) -> dict:
        raw = await self._post({"type": "clearinghouseState", "user": address})
        if self._debug:
            self._debug.log("clearinghouseState", address, raw)
        return raw  # type: ignore[return-value]

    async def get_user_fills(self, address: str) -> list[dict]:
        raw = await self._post({"type": "userFills", "user": address})
        if self._debug:
            self._debug.log("userFills", address, raw)
        return raw if isinstance(raw, list) else []


# ── MockHyperliquidClient ─────────────────────────────────────────────────────

_MOCK_ASSETS = ["BTC", "ETH", "SOL", "ARB", "WIF"]
_MOCK_BASE_PX = {"BTC": 65_000.0, "ETH": 3_200.0, "SOL": 150.0, "ARB": 1.2, "WIF": 2.5}


class MockHyperliquidClient:
    """Offline stand-in for HyperliquidClient.

    Generates a stable leaderboard of N fake accounts.  For the first five
    accounts it drives a deterministic mutation sequence so every event type
    is exercised without hitting the real API:

        call 1  → ADD         (size ↑, margin ↑)
        call 2  → LEVERAGE_UP (size ↑, margin ↓)
        call 3  → FLIP        (side reversed)
        call 4  → TAKE_PROFIT (size reduced 40%)
        call 5  → CLOSE       (all positions cleared)
        call 6  → NEW         (fresh position opened)
        call 7+ → cycle repeats from ADD

    Remaining accounts hold steady positions throughout.
    """

    def __init__(self, config: Config, seed: int = 42) -> None:
        self._n = config.mock_account_count
        self._addresses = [f"0xdead{i:036x}" for i in range(self._n)]
        self._call_count: dict[str, int] = {a: 0 for a in self._addresses}
        # In-memory position state: address → {asset: raw_position_dict}
        self._state: dict[str, dict[str, dict]] = {}
        self._rng = random.Random(seed)
        self._init_state()

    # ── Initialisation ────────────────────────────────────────────────────────

    def _init_state(self) -> None:
        for addr in self._addresses:
            self._state[addr] = {}
            n = self._rng.randint(1, 3)
            for asset in self._rng.sample(_MOCK_ASSETS, k=n):
                self._state[addr][asset] = self._new_position(asset)

    def _new_position(self, asset: str, side: Optional[str] = None) -> dict:
        if side is None:
            side = self._rng.choice(["long", "short"])
        px = _MOCK_BASE_PX.get(asset, 100.0) * (1 + self._rng.uniform(-0.05, 0.05))
        size = round(self._rng.uniform(0.1, 5.0), 4)
        margin = round(size * px * self._rng.uniform(0.05, 0.15), 2)
        szi = size if side == "long" else -size
        return {
            "coin": asset,
            "szi": str(round(szi, 4)),
            "entryPx": str(round(px, 2)),
            "marginUsed": str(margin),
            "unrealizedPnl": str(round(self._rng.uniform(-500, 500), 2)),
        }

    # ── API surface ───────────────────────────────────────────────────────────

    async def get_leaderboard(self) -> list[dict]:
        await asyncio.sleep(0)  # yield so the event loop stays live
        rows = []
        for i, addr in enumerate(self._addresses):
            pnl = 1_000_000.0 - i * 10_000
            rows.append({
                "ethAddress": addr,
                "windowPerformances": [
                    ["allTime", {"pnl": str(pnl), "roi": "0.5", "vlm": str(pnl * 3)}],
                ],
                "accountValue": str(max(10_000.0, 100_000.0 - i * 1_000)),
                "displayName": f"mock_trader_{i + 1}",
            })
        return rows

    async def get_clearing_state(self, address: str) -> dict:
        count = self._call_count.get(address, 0)
        self._call_count[address] = count + 1
        # First call builds the baseline; mutations start on call 1.
        if count > 0:
            self._mutate(address, count)
        await asyncio.sleep(0)
        return self._build_response(address)

    async def get_user_fills(self, address: str) -> list[dict]:
        now_ms = int(time.time() * 1000)
        fills = []
        for _ in range(self._rng.randint(0, 20)):
            asset = self._rng.choice(_MOCK_ASSETS)
            fills.append({
                "coin": asset,                                 # no "/" → perp
                "px": str(round(self._rng.uniform(1, 70_000), 2)),
                "sz": str(round(self._rng.uniform(0.01, 2.0), 4)),
                "side": self._rng.choice(["B", "A"]),
                "time": now_ms - self._rng.randint(0, 86_400_000),
                "dir": self._rng.choice(["Open Long", "Close Long",
                                         "Open Short", "Close Short"]),
                "closedPnl": str(round(self._rng.uniform(-200, 200), 2)),
                "hash": "0x" + "ab" * 32,
                "oid": self._rng.randint(1000, 9_999_999),
                "crossed": True,
                "fee": "0.065",
                "feeToken": "USDC",
            })
        # Sprinkle a few spot fills to verify the perp-only filter
        fills.append({
            "coin": "PURR/USDC",   # spot — should be excluded from TPD
            "px": "0.5", "sz": "100", "side": "B",
            "time": now_ms - 3600_000,
            "dir": "Buy", "closedPnl": "0", "hash": "0xspot", "oid": 1,
            "crossed": False, "fee": "0.01", "feeToken": "USDC",
        })
        await asyncio.sleep(0)
        return fills

    # ── Mutation engine ───────────────────────────────────────────────────────

    def _mutate(self, address: str, call_n: int) -> None:
        """Apply one scripted mutation per call for the first 5 accounts."""
        idx = self._addresses.index(address) if address in self._addresses else 99
        if idx >= 5:
            return  # stable accounts — no mutations

        state = self._state[address]
        scenario = ((call_n - 1) % 6) + 1   # cycles 1-6

        if scenario == 1:  # ADD — size ↑, margin ↑
            if state:
                asset, p = next(iter(state.items()))
                sz = abs(float(p["szi"]))
                sign = 1 if float(p["szi"]) > 0 else -1
                p["szi"] = str(round(sz * 1.5 * sign, 4))
                p["marginUsed"] = str(round(float(p["marginUsed"]) * 1.5, 2))
                log.debug("Mock ADD        %s %s", address[:12], asset)

        elif scenario == 2:  # LEVERAGE_UP — size ↑, margin ↓
            if state:
                asset, p = next(iter(state.items()))
                sz = abs(float(p["szi"]))
                sign = 1 if float(p["szi"]) > 0 else -1
                p["szi"] = str(round(sz * 2.0 * sign, 4))
                p["marginUsed"] = str(round(float(p["marginUsed"]) * 0.6, 2))
                log.debug("Mock LEVERAGE_UP %s %s", address[:12], asset)

        elif scenario == 3:  # FLIP — reverse the sign of szi
            if state:
                asset, p = next(iter(state.items()))
                p["szi"] = str(-float(p["szi"]))
                log.debug("Mock FLIP       %s %s", address[:12], asset)

        elif scenario == 4:  # TAKE_PROFIT — reduce size 40% (< 80% → TAKE_PROFIT)
            if state:
                asset, p = next(iter(state.items()))
                sz = abs(float(p["szi"]))
                sign = 1 if float(p["szi"]) > 0 else -1
                p["szi"] = str(round(sz * 0.6 * sign, 4))
                p["marginUsed"] = str(round(float(p["marginUsed"]) * 0.6, 2))
                log.debug("Mock TAKE_PROFIT %s %s", address[:12], asset)

        elif scenario == 5:  # CLOSE — wipe all positions
            state.clear()
            log.debug("Mock CLOSE      %s (all)", address[:12])

        elif scenario == 6:  # NEW — open a fresh position
            available = [a for a in _MOCK_ASSETS if a not in state]
            if available:
                asset = self._rng.choice(available)
                state[asset] = self._new_position(asset)
                log.debug("Mock NEW        %s %s", address[:12], asset)

    # ── Response builder ──────────────────────────────────────────────────────

    def _build_response(self, address: str) -> dict:
        positions = []
        for p in self._state[address].values():
            positions.append({
                "type": "oneWay",
                "position": {
                    "coin": p["coin"],
                    "szi": p["szi"],
                    "entryPx": p["entryPx"],
                    "positionValue": str(
                        round(abs(float(p["szi"])) * float(p["entryPx"]), 2)
                    ),
                    "unrealizedPnl": p["unrealizedPnl"],
                    "returnOnEquity": "0.1",
                    "liquidationPx": None,
                    "maxLeverage": 20,
                    "marginUsed": p["marginUsed"],
                    "cumFunding": {"allTime": "0", "sinceChange": "0", "sinceOpen": "0"},
                },
            })
        return {
            "assetPositions": positions,
            "marginSummary": {
                "accountValue": "10000",
                "totalNtlPos": "50000",
                "totalRawUsd": "10000",
                "totalMarginUsed": "1200",
            },
            "time": int(time.time() * 1000),
            "withdrawable": "8800",
        }


# ── Module-level parsing helpers ──────────────────────────────────────────────


def _parse_leaderboard(raw_rows: list[dict], top_n: int) -> list[Account]:
    """Extract top_n Accounts from raw leaderboard rows.

    The leaderboard arrives pre-sorted by all-time PnL (server-side).
    We assign rank by list position (1-indexed).
    """
    accounts: list[Account] = []
    for i, row in enumerate(raw_rows[:top_n], start=1):
        address = row.get("ethAddress", "").strip()
        if not address:
            continue

        all_time_pnl = 0.0
        for entry in row.get("windowPerformances", []):
            # Each entry is a 2-element list: [window_label, perf_dict]
            if isinstance(entry, list) and len(entry) == 2 and entry[0] == "allTime":
                try:
                    all_time_pnl = float(entry[1].get("pnl", 0))
                except (TypeError, ValueError):
                    pass
                break

        accounts.append(Account(address=address, rank=i, all_time_pnl=all_time_pnl))
    return accounts


def _parse_positions(address: str, raw: dict) -> list[Position]:
    """Parse a clearinghouseState response into Position objects.

    - szi > 0  → long;  szi < 0  → short;  szi == 0 → skip
    - size is always abs(szi)
    - Malformed individual positions are skipped with a warning.
    """
    now = int(time.time())
    positions: list[Position] = []

    for ap in raw.get("assetPositions", []):
        pos = ap.get("position", {})
        try:
            szi = float(pos.get("szi", 0))
        except (TypeError, ValueError):
            continue
        if szi == 0:
            continue
        try:
            positions.append(
                Position(
                    address=address,
                    asset=pos["coin"],
                    side="long" if szi > 0 else "short",
                    size=abs(szi),
                    entry_price=float(pos.get("entryPx") or 0),
                    margin=float(pos.get("marginUsed") or 0),
                    unrealized_pnl=float(pos.get("unrealizedPnl") or 0),
                    timestamp=now,
                )
            )
        except (KeyError, TypeError, ValueError) as exc:
            log.warning(
                "Skipping malformed position for %s…%s (asset=%s): %s",
                address[:6], address[-4:], pos.get("coin", "?"), exc,
            )

    return positions


def _count_perp_fills_24h(fills: list[dict], window_s: int = 86_400) -> float:
    """Count perpetuals-only fills in the rolling window.

    Spot fills are identified by a "/" or "@" in the coin name and excluded.
    Each fill counts as 1 trade regardless of direction (velocity metric).
    """
    cutoff_ms = (time.time() - window_s) * 1000
    count = 0
    for fill in fills:
        coin = fill.get("coin", "")
        if "/" in coin or coin.startswith("@"):   # spot market identifier
            continue
        ts = fill.get("time", 0)
        if ts >= cutoff_ms:
            count += 1
    return float(count)


# ── Poller ────────────────────────────────────────────────────────────────────


class Poller:
    """Top-level orchestrator for all background polling tasks.

    Usage:
        poller = Poller(db, config, on_event=dashboard.push_event)
        await poller.start()           # returns immediately; tasks run in background
        ...
        await poller.stop()            # graceful shutdown; flushes pending DB writes
    """

    def __init__(
        self,
        db: Database,
        config: Config,
        on_event: Optional[Callable[[Event], None]] = None,
    ) -> None:
        self._db = db
        self._cfg = config
        self._on_event = on_event   # sync callback fired when an event is detected
        self._stop = asyncio.Event()
        self._tasks: list[asyncio.Task] = []

        self._limiter = RateLimiter(config.max_rps)
        self._debug_logger = DebugLogger(config.debug_dir, config.debug_retention_hours)

        if config.mock_mode:
            self._client: HyperliquidClient | MockHyperliquidClient = (
                MockHyperliquidClient(config)
            )
            log.info("Poller: MOCK mode — no real API calls will be made.")
        else:
            self._client = HyperliquidClient(config, self._limiter, self._debug_logger)

        # Metrics exposed to the dashboard
        self.last_poll_at: float = 0.0
        self.last_leaderboard_at: float = 0.0
        self.poll_cycle_count: int = 0

    # ── Lifecycle ─────────────────────────────────────────────────────────────

    async def start(self) -> None:
        """Seed the leaderboard then launch all background loops."""
        await self._refresh_leaderboard()

        self._tasks = [
            asyncio.create_task(self._leaderboard_loop(), name="leaderboard-loop"),
            asyncio.create_task(self._poll_loop(),        name="poll-loop"),
            asyncio.create_task(self._tpd_loop(),         name="tpd-loop"),
            asyncio.create_task(self._purge_loop(),       name="purge-loop"),
        ]
        log.info("Poller started (%d background tasks).", len(self._tasks))

    async def stop(self) -> None:
        """Signal all loops to exit and await their completion."""
        log.info("Poller shutting down…")
        self._stop.set()
        for t in self._tasks:
            t.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        if isinstance(self._client, HyperliquidClient):
            await self._client.close()
        log.info("Poller stopped.")

    # ── Internal sleep helper ─────────────────────────────────────────────────

    async def _sleep_or_stop(self, seconds: float) -> bool:
        """Sleep for `seconds` or until stop is signaled.

        Returns True if the stop event fired (caller should exit its loop).
        """
        try:
            await asyncio.wait_for(self._stop.wait(), timeout=seconds)
            return True          # stop was set
        except asyncio.TimeoutError:
            return False         # normal timeout — keep going

    # ── Background loops ──────────────────────────────────────────────────────

    async def _leaderboard_loop(self) -> None:
        """Refresh watchlist every leaderboard_interval seconds."""
        while True:
            if await self._sleep_or_stop(self._cfg.leaderboard_interval):
                break
            await self._refresh_leaderboard()

    async def _poll_loop(self) -> None:
        """Run a full account sweep every poll_interval seconds."""
        while not self._stop.is_set():
            t0 = time.monotonic()
            await self._run_poll_sweep()
            self.last_poll_at = time.time()
            self.poll_cycle_count += 1

            elapsed = time.monotonic() - t0
            remaining = max(0.0, self._cfg.poll_interval - elapsed)
            log.info(
                "Poll cycle %d complete (%.1fs elapsed, %.1fs until next).",
                self.poll_cycle_count, elapsed, remaining,
            )
            if await self._sleep_or_stop(remaining):
                break

    async def _tpd_loop(self) -> None:
        """Recalculate TPD for all accounts every tpd_interval seconds."""
        while True:
            if await self._sleep_or_stop(self._cfg.tpd_interval):
                break
            await self._run_tpd_sweep()

    async def _purge_loop(self) -> None:
        """Hourly: delete debug JSONL files older than the retention window."""
        while True:
            if await self._sleep_or_stop(3600.0):
                break
            deleted = self._debug_logger.purge_old()
            if deleted:
                log.info("Purged %d old debug log file(s).", deleted)

    # ── Sweep implementations ─────────────────────────────────────────────────

    async def _refresh_leaderboard(self) -> None:
        try:
            raw = await self._client.get_leaderboard()
            accounts = _parse_leaderboard(raw, self._cfg.top_n_accounts)
            self._db.upsert_accounts(accounts)
            self.last_leaderboard_at = time.time()
            log.info("Leaderboard refreshed: %d accounts.", len(accounts))
        except Exception as exc:
            log.error("Leaderboard refresh failed: %s", exc, exc_info=True)

    async def _run_poll_sweep(self) -> None:
        """Fan out across all non-skipped accounts in batches."""
        accounts = self._db.get_all_accounts()
        active = [a for a in accounts if not self._db.is_skipped(a.address)]

        skipped_n = len(accounts) - len(active)
        if skipped_n:
            log.debug("Skipping %d account(s) in error window.", skipped_n)

        for i in range(0, len(active), self._cfg.batch_size):
            if self._stop.is_set():
                break
            batch = active[i : i + self._cfg.batch_size]
            await asyncio.gather(*[self._poll_account(a) for a in batch])

            # Rate-pacing delay between batches (skip after the final batch)
            if i + self._cfg.batch_size < len(active) and not self._stop.is_set():
                await asyncio.sleep(self._cfg.batch_delay)

    async def _run_tpd_sweep(self) -> None:
        """Staggered TPD recalculation across all accounts."""
        accounts = self._db.get_all_accounts()
        log.info("TPD sweep: %d accounts.", len(accounts))
        for i in range(0, len(accounts), self._cfg.batch_size):
            if self._stop.is_set():
                break
            batch = accounts[i : i + self._cfg.batch_size]
            await asyncio.gather(*[self._compute_tpd(a) for a in batch])
            if i + self._cfg.batch_size < len(accounts):
                await asyncio.sleep(self._cfg.batch_delay)

    # ── Per-account operations ────────────────────────────────────────────────

    async def _poll_account(self, account: Account) -> None:
        """Fetch one account's state, detect changes, persist results."""
        try:
            raw = await self._client.get_clearing_state(account.address)
        except Exception as exc:
            triggered = self._db.record_error(account.address, str(exc))
            log.warning(
                "Poll error %s…%s: %s%s",
                account.address[:6], account.address[-4:], exc,
                " → skip window started." if triggered else "",
            )
            return

        current = _parse_positions(account.address, raw)
        current_map = {p.asset: p for p in current}
        last_map = self._db.get_position_map(account.address)

        events = _detect_changes(current_map, last_map, account, self._cfg)

        for event in events:
            self._db.insert_event(event)
            log.info(
                "EVENT %-12s %-5s %s…%s  Δsize=%s  rank=%-3d  %s",
                event.event_type, event.asset,
                account.address[:6], account.address[-4:],
                f"{event.size_delta:+.4f}" if event.size_delta is not None else "n/a",
                account.rank, event.confidence,
            )
            if self._on_event:
                self._on_event(event)

        # Persist current positions (no per-position commit — one transaction)
        for pos in current:
            self._db.upsert_position(pos)

        # Remove positions that disappeared since the last poll
        for asset in set(last_map) - set(current_map):
            self._db.delete_position(account.address, asset)

        self._db.commit()
        self._db.reset_errors(account.address)

    async def _compute_tpd(self, account: Account) -> None:
        """Fetch fills, count perp trades in last 24 h, store TPD.

        Also cross-references fills against recent INFERRED events and
        upgrades any matches to HIGH confidence.
        """
        try:
            fills = await self._client.get_user_fills(account.address)
        except Exception as exc:
            log.warning(
                "TPD fetch failed %s…%s: %s",
                account.address[:6], account.address[-4:], exc,
            )
            return

        tpd = _count_perp_fills_24h(fills, self._cfg.tpd_window)
        self._db.upsert_tpd(account.address, tpd)
        log.debug(
            "TPD %s…%s = %.1f trades/day",
            account.address[:6], account.address[-4:], tpd,
        )

        self._upgrade_confidence(account.address, fills)

    def _upgrade_confidence(self, address: str, fills: list[dict]) -> None:
        """Upgrade INFERRED events to HIGH when a matching fill is found.

        A fill matches an event when:
          - coin == event.asset (both must be a perp, "/" excluded already)
          - fill timestamp is within ±5 minutes of the event timestamp
        We look back 2 hours to cover the full TPD recalculation window.
        """
        since = int(time.time()) - 7_200
        inferred = self._db.get_inferred_events_since(address, since)
        if not inferred:
            return

        # Build a lookup: asset → sorted list of fill timestamps in seconds
        fill_times: dict[str, list[float]] = {}
        for fill in fills:
            coin = fill.get("coin", "")
            if "/" in coin or coin.startswith("@"):
                continue   # spot fill — skip
            ts_s = fill.get("time", 0) / 1000.0
            fill_times.setdefault(coin, []).append(ts_s)

        upgraded = 0
        for event in inferred:
            times = fill_times.get(event.asset, [])
            if any(abs(t - event.timestamp) <= 300 for t in times):
                self._db.upgrade_event_confidence(event.id)
                upgraded += 1

        if upgraded:
            log.debug(
                "Upgraded %d event(s) INFERRED→HIGH for %s…%s",
                upgraded, address[:6], address[-4:],
            )
