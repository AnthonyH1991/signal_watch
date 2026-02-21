"""
storage.py — SQLite persistence layer for the Hyperliquid monitor.

Design notes:
- Single sqlite3.Connection kept open for the lifetime of the process.
- WAL mode allows concurrent readers while a writer is active.
- All methods are synchronous. The asyncio event loop calls them directly;
  SQLite operations are sub-millisecond and don't materially block the loop
  at this workload (500 accounts, 45-second poll cycle).
- Callers control transaction boundaries for bulk writes via explicit commit().
  Single-row inserts (insert_event, upsert_tpd, etc.) commit themselves.
"""

import csv
import json
import logging
import sqlite3
import time
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Optional

log = logging.getLogger(__name__)

SCHEMA_PATH = Path(__file__).parent / "schema.sql"

# ── Domain dataclasses ────────────────────────────────────────────────────────


@dataclass
class Account:
    address: str
    rank: int
    all_time_pnl: float
    last_updated: int = 0


@dataclass
class Position:
    address: str
    asset: str
    side: str           # 'long' | 'short'
    size: float         # absolute value, always positive
    entry_price: float
    margin: float       # marginUsed in USD
    unrealized_pnl: float
    timestamp: int


@dataclass
class Event:
    address: str
    asset: str
    event_type: str     # FLIP | ADD | LEVERAGE_UP | TAKE_PROFIT | CLOSE | NEW
    rank: int
    confidence: str     # HIGH | INFERRED
    old_side: Optional[str] = None
    new_side: Optional[str] = None
    old_size: Optional[float] = None
    new_size: Optional[float] = None
    size_delta: Optional[float] = None
    old_margin: Optional[float] = None
    new_margin: Optional[float] = None
    margin_delta: Optional[float] = None
    timestamp: int = 0  # populated at insert time if left as 0
    id: int = 0         # populated after insert


@dataclass
class TPDRecord:
    address: str
    trades_per_day: float
    calculated_at: int


@dataclass
class ErrorRecord:
    address: str
    consecutive_errors: int
    skip_until: int
    last_error_msg: Optional[str]
    last_error_at: int


# ── Database ──────────────────────────────────────────────────────────────────


class Database:
    """Thin SQLite wrapper. One instance per process; one connection kept open."""

    SKIP_DURATION = 30 * 60   # seconds to freeze an account after 3 errors
    ERROR_THRESHOLD = 3

    def __init__(self, path: str | Path = "hyperliquid.db"):
        self.path = Path(path)
        self._conn: Optional[sqlite3.Connection] = None

    # ── Lifecycle ─────────────────────────────────────────────────────────────

    def connect(self, schema_path: Path = SCHEMA_PATH) -> None:
        """Open the database file and initialise the schema."""
        self._conn = sqlite3.connect(
            str(self.path),
            check_same_thread=False,  # safe: single asyncio thread
        )
        self._conn.row_factory = sqlite3.Row
        # These PRAGMAs are also in schema.sql but we set them here first
        # so they apply before executescript() runs.
        self._conn.execute("PRAGMA journal_mode = WAL")
        self._conn.execute("PRAGMA foreign_keys = ON")
        self._conn.execute("PRAGMA synchronous = NORMAL")  # safe with WAL
        self._conn.executescript(schema_path.read_text())
        self._conn.commit()
        log.info("Database ready: %s", self.path)

    def close(self) -> None:
        if self._conn:
            self._conn.commit()
            self._conn.close()
            self._conn = None
            log.info("Database closed.")

    def commit(self) -> None:
        """Explicit commit for callers that batch multiple writes."""
        self._db.commit()

    @property
    def _db(self) -> sqlite3.Connection:
        if self._conn is None:
            raise RuntimeError("Database.connect() has not been called.")
        return self._conn

    # ── Accounts ──────────────────────────────────────────────────────────────

    def upsert_accounts(self, accounts: list[Account]) -> None:
        """Bulk upsert leaderboard snapshot. Updates rank and PnL for known addresses."""
        now = int(time.time())
        self._db.executemany(
            """
            INSERT INTO accounts (address, rank, all_time_pnl, last_updated)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(address) DO UPDATE SET
                rank         = excluded.rank,
                all_time_pnl = excluded.all_time_pnl,
                last_updated = excluded.last_updated
            """,
            [(a.address, a.rank, a.all_time_pnl, now) for a in accounts],
        )
        self._db.commit()
        log.debug("Upserted %d accounts.", len(accounts))

    def get_all_accounts(self) -> list[Account]:
        rows = self._db.execute(
            "SELECT address, rank, all_time_pnl, last_updated "
            "FROM accounts ORDER BY rank"
        ).fetchall()
        return [Account(**dict(r)) for r in rows]

    def get_account(self, address: str) -> Optional[Account]:
        row = self._db.execute(
            "SELECT address, rank, all_time_pnl, last_updated "
            "FROM accounts WHERE address = ?",
            (address,),
        ).fetchone()
        return Account(**dict(row)) if row else None

    def get_account_count(self) -> int:
        return self._db.execute("SELECT COUNT(*) FROM accounts").fetchone()[0]

    # ── Positions ─────────────────────────────────────────────────────────────

    def get_position(self, address: str, asset: str) -> Optional[Position]:
        row = self._db.execute(
            "SELECT address, asset, side, size, entry_price, margin, "
            "       unrealized_pnl, timestamp "
            "FROM positions WHERE address = ? AND asset = ?",
            (address, asset),
        ).fetchone()
        return Position(**dict(row)) if row else None

    def get_positions(self, address: str) -> list[Position]:
        rows = self._db.execute(
            "SELECT address, asset, side, size, entry_price, margin, "
            "       unrealized_pnl, timestamp "
            "FROM positions WHERE address = ?",
            (address,),
        ).fetchall()
        return [Position(**dict(r)) for r in rows]

    def get_position_map(self, address: str) -> dict[str, Position]:
        """Return {asset: Position} for O(1) lookup during change detection."""
        return {p.asset: p for p in self.get_positions(address)}

    def upsert_position(self, pos: Position) -> None:
        """Write the current state of one position.

        Does NOT commit — call commit() after processing all positions for an
        account so the entire account update lands as one transaction.
        """
        self._db.execute(
            """
            INSERT INTO positions
                (address, asset, side, size, entry_price, margin,
                 unrealized_pnl, timestamp)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(address, asset) DO UPDATE SET
                side           = excluded.side,
                size           = excluded.size,
                entry_price    = excluded.entry_price,
                margin         = excluded.margin,
                unrealized_pnl = excluded.unrealized_pnl,
                timestamp      = excluded.timestamp
            """,
            (
                pos.address, pos.asset, pos.side, pos.size,
                pos.entry_price, pos.margin, pos.unrealized_pnl, pos.timestamp,
            ),
        )

    def delete_position(self, address: str, asset: str) -> None:
        """Remove a fully-closed position from the last-known-state table.

        Does NOT commit — call commit() after all position updates for the account.
        """
        self._db.execute(
            "DELETE FROM positions WHERE address = ? AND asset = ?",
            (address, asset),
        )

    # ── Events ────────────────────────────────────────────────────────────────

    def insert_event(self, event: Event) -> int:
        """Append one event. Commits immediately. Returns the new row id."""
        if event.timestamp == 0:
            event.timestamp = int(time.time())
        cursor = self._db.execute(
            """
            INSERT INTO events
                (address, asset, event_type, confidence,
                 old_side, new_side,
                 old_size, new_size, size_delta,
                 old_margin, new_margin, margin_delta,
                 rank, timestamp)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                event.address, event.asset, event.event_type, event.confidence,
                event.old_side,   event.new_side,
                event.old_size,   event.new_size,   event.size_delta,
                event.old_margin, event.new_margin, event.margin_delta,
                event.rank, event.timestamp,
            ),
        )
        self._db.commit()
        event.id = cursor.lastrowid
        return event.id

    def get_recent_events(
        self,
        limit: int = 100,
        since: int = 0,
        event_types: Optional[list[str]] = None,
        max_rank: Optional[int] = None,
        asset: Optional[str] = None,
    ) -> list[Event]:
        """Flexible event query for the dashboard feed and exports.

        All filter parameters are optional and additive (AND logic).
        Results are returned newest-first.
        """
        clauses: list[str] = ["timestamp >= ?"]
        params: list = [since]

        if event_types:
            placeholders = ",".join("?" * len(event_types))
            clauses.append(f"event_type IN ({placeholders})")
            params.extend(event_types)

        if max_rank is not None:
            clauses.append("rank <= ?")
            params.append(max_rank)

        if asset:
            clauses.append("asset = ?")
            params.append(asset)

        params.append(limit)

        rows = self._db.execute(
            f"""
            SELECT id, address, asset, event_type, confidence,
                   old_side, new_side,
                   old_size, new_size, size_delta,
                   old_margin, new_margin, margin_delta,
                   rank, timestamp
            FROM events
            WHERE {" AND ".join(clauses)}
            ORDER BY timestamp DESC
            LIMIT ?
            """,
            params,
        ).fetchall()
        return [_row_to_event(r) for r in rows]

    def count_events(
        self,
        event_type: str,
        since: int,
        max_rank: Optional[int] = None,
    ) -> int:
        """Count events of a given type since an epoch (used for summary counters)."""
        if max_rank is not None:
            row = self._db.execute(
                "SELECT COUNT(*) FROM events "
                "WHERE event_type=? AND timestamp>=? AND rank<=?",
                (event_type, since, max_rank),
            ).fetchone()
        else:
            row = self._db.execute(
                "SELECT COUNT(*) FROM events WHERE event_type=? AND timestamp>=?",
                (event_type, since),
            ).fetchone()
        return row[0]

    def count_all_events_since(self, since: int) -> int:
        """Total event count since an epoch (used for the top-bar summary)."""
        row = self._db.execute(
            "SELECT COUNT(*) FROM events WHERE timestamp >= ?",
            (since,),
        ).fetchone()
        return row[0]

    def get_inferred_events_since(self, address: str, since: int) -> list[Event]:
        """Return INFERRED events for one address since a given epoch.

        Used by the TPD loop to find events that may be upgradeable to HIGH
        once fill data is available for cross-referencing.
        """
        rows = self._db.execute(
            "SELECT id, address, asset, event_type, confidence, "
            "       old_side, new_side, "
            "       old_size, new_size, size_delta, "
            "       old_margin, new_margin, margin_delta, "
            "       rank, timestamp "
            "FROM events "
            "WHERE address = ? AND confidence = 'INFERRED' AND timestamp >= ? "
            "ORDER BY timestamp DESC",
            (address, since),
        ).fetchall()
        return [_row_to_event(r) for r in rows]

    def upgrade_event_confidence(self, event_id: int) -> None:
        """Mark a single event as HIGH confidence. Commits immediately."""
        self._db.execute(
            "UPDATE events SET confidence = 'HIGH' WHERE id = ?",
            (event_id,),
        )
        self._db.commit()

    def get_flip_summary(self) -> dict[str, int]:
        """Flip counts for the last 1 h / 6 h / 24 h shown in the dashboard."""
        now = int(time.time())
        return {
            "1h":  self.count_events("FLIP", now - 3_600),
            "6h":  self.count_events("FLIP", now - 21_600),
            "24h": self.count_events("FLIP", now - 86_400),
        }

    def export_events_csv(self, path: str | Path, since: int = 0) -> int:
        """Write all events (optionally filtered by start epoch) to a CSV file.

        Called when the user presses E in the dashboard.
        Returns the number of rows written.
        """
        events = self.get_recent_events(limit=500_000, since=since)
        path = Path(path)
        path.parent.mkdir(parents=True, exist_ok=True)

        fieldnames = [
            "id", "timestamp", "address", "asset", "event_type", "confidence",
            "rank", "old_side", "new_side",
            "old_size", "new_size", "size_delta",
            "old_margin", "new_margin", "margin_delta",
        ]
        with path.open("w", newline="") as fh:
            writer = csv.DictWriter(fh, fieldnames=fieldnames, extrasaction="ignore")
            writer.writeheader()
            for e in events:
                writer.writerow(asdict(e))

        log.info("Exported %d events → %s", len(events), path)
        return len(events)

    def get_daily_summary(self) -> dict:
        """Aggregate stats for the past 24 h. Written to JSON at midnight UTC."""
        now = int(time.time())
        day_start = now - 86_400
        event_types = ("FLIP", "ADD", "LEVERAGE_UP", "TAKE_PROFIT", "CLOSE", "NEW")
        return {
            "generated_at": now,
            "event_counts": {et: self.count_events(et, day_start) for et in event_types},
            "flip_summary": self.get_flip_summary(),
            "top_tpd": [asdict(t) for t in self.get_top_tpd(20)],
            "total_events_24h": self.count_all_events_since(day_start),
        }

    # ── TPD ───────────────────────────────────────────────────────────────────

    def upsert_tpd(self, address: str, trades_per_day: float) -> None:
        now = int(time.time())
        self._db.execute(
            """
            INSERT INTO tpd (address, trades_per_day, calculated_at)
            VALUES (?, ?, ?)
            ON CONFLICT(address) DO UPDATE SET
                trades_per_day = excluded.trades_per_day,
                calculated_at  = excluded.calculated_at
            """,
            (address, trades_per_day, now),
        )
        self._db.commit()

    def get_top_tpd(self, limit: int = 20) -> list[TPDRecord]:
        rows = self._db.execute(
            "SELECT address, trades_per_day, calculated_at "
            "FROM tpd ORDER BY trades_per_day DESC LIMIT ?",
            (limit,),
        ).fetchall()
        return [TPDRecord(**dict(r)) for r in rows]

    def get_tpd(self, address: str) -> Optional[TPDRecord]:
        row = self._db.execute(
            "SELECT address, trades_per_day, calculated_at FROM tpd WHERE address = ?",
            (address,),
        ).fetchone()
        return TPDRecord(**dict(row)) if row else None

    # ── Error tracking ────────────────────────────────────────────────────────

    def record_error(self, address: str, error_msg: str) -> bool:
        """Increment the consecutive error count for an account.

        Returns True if this error triggered the 30-minute skip window
        (i.e. the ERROR_THRESHOLD was just reached).
        """
        now = int(time.time())
        self._db.execute(
            """
            INSERT INTO account_errors
                (address, consecutive_errors, last_error_msg, last_error_at, skip_until)
            VALUES (?, 1, ?, ?, 0)
            ON CONFLICT(address) DO UPDATE SET
                consecutive_errors = consecutive_errors + 1,
                last_error_msg     = excluded.last_error_msg,
                last_error_at      = excluded.last_error_at
            """,
            (address, error_msg, now),
        )
        row = self._db.execute(
            "SELECT consecutive_errors FROM account_errors WHERE address = ?",
            (address,),
        ).fetchone()
        consecutive = row["consecutive_errors"] if row else 1

        if consecutive >= self.ERROR_THRESHOLD:
            skip_until = now + self.SKIP_DURATION
            self._db.execute(
                "UPDATE account_errors SET skip_until = ? WHERE address = ?",
                (skip_until, address),
            )
            self._db.commit()
            log.warning(
                "Account %s...%s — %d consecutive errors. "
                "Skipping for 30 minutes.",
                address[:6], address[-4:], consecutive,
            )
            return True

        self._db.commit()
        return False

    def reset_errors(self, address: str) -> None:
        """Clear error state after a successful poll."""
        self._db.execute(
            """
            INSERT INTO account_errors
                (address, consecutive_errors, skip_until, last_error_at)
            VALUES (?, 0, 0, 0)
            ON CONFLICT(address) DO UPDATE SET
                consecutive_errors = 0,
                skip_until         = 0
            """,
            (address,),
        )
        self._db.commit()

    def is_skipped(self, address: str) -> bool:
        """True if the account is currently in its 30-minute error skip window."""
        row = self._db.execute(
            "SELECT skip_until FROM account_errors WHERE address = ?",
            (address,),
        ).fetchone()
        if not row:
            return False
        return int(time.time()) < row["skip_until"]

    def get_skipped_count(self) -> int:
        """Number of accounts currently in the skip window."""
        now = int(time.time())
        row = self._db.execute(
            "SELECT COUNT(*) FROM account_errors WHERE skip_until > ?",
            (now,),
        ).fetchone()
        return row[0]

    def get_error_record(self, address: str) -> Optional[ErrorRecord]:
        row = self._db.execute(
            "SELECT address, consecutive_errors, skip_until, "
            "       last_error_msg, last_error_at "
            "FROM account_errors WHERE address = ?",
            (address,),
        ).fetchone()
        return ErrorRecord(**dict(row)) if row else None


# ── Private helpers ───────────────────────────────────────────────────────────


def _row_to_event(row: sqlite3.Row) -> Event:
    d = dict(row)
    return Event(
        id=d["id"],
        address=d["address"],
        asset=d["asset"],
        event_type=d["event_type"],
        confidence=d["confidence"],
        old_side=d["old_side"],
        new_side=d["new_side"],
        old_size=d["old_size"],
        new_size=d["new_size"],
        size_delta=d["size_delta"],
        old_margin=d["old_margin"],
        new_margin=d["new_margin"],
        margin_delta=d["margin_delta"],
        rank=d["rank"],
        timestamp=d["timestamp"],
    )
