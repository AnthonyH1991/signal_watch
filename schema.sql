PRAGMA journal_mode = WAL;
PRAGMA foreign_keys = ON;

-- ── Leaderboard accounts ──────────────────────────────────────────────────────
-- One row per tracked address. Refreshed every 6 hours from the leaderboard.

CREATE TABLE IF NOT EXISTS accounts (
    address       TEXT    PRIMARY KEY,
    rank          INTEGER NOT NULL,
    all_time_pnl  REAL    NOT NULL DEFAULT 0,
    last_updated  INTEGER NOT NULL DEFAULT 0   -- unix epoch seconds
);

CREATE INDEX IF NOT EXISTS idx_accounts_rank ON accounts (rank);

-- ── Last-known position state ─────────────────────────────────────────────────
-- One row per (account, asset). Overwritten on every successful poll.
-- The change-detector diffs incoming API state against these rows.
-- When a position fully closes it is deleted from this table.

CREATE TABLE IF NOT EXISTS positions (
    address        TEXT NOT NULL,
    asset          TEXT NOT NULL,
    side           TEXT NOT NULL CHECK (side IN ('long', 'short')),
    size           REAL NOT NULL,            -- absolute value, always positive
    entry_price    REAL NOT NULL,
    margin         REAL NOT NULL DEFAULT 0,  -- marginUsed in USD
    unrealized_pnl REAL NOT NULL DEFAULT 0,
    timestamp      INTEGER NOT NULL,         -- epoch of last successful poll
    PRIMARY KEY (address, asset)
);

-- ── Detected change events ────────────────────────────────────────────────────
-- Append-only ledger. Never updated after insert.
--
-- event_type values:
--   FLIP        — side reversed (long→short or short→long)
--   ADD         — same side, size increased (margin may or may not increase)
--   LEVERAGE_UP — same side, size increased, margin decreased (risk up)
--   TAKE_PROFIT — same side, size decreased by < 80 %
--   CLOSE       — size decreased by ≥ 80 % or went to zero
--   NEW         — position opened where none existed
--
-- confidence values:
--   HIGH      — a corresponding fill record confirms the event
--   INFERRED  — detected from position snapshot delta only; no fill match

CREATE TABLE IF NOT EXISTS events (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    address      TEXT    NOT NULL,
    asset        TEXT    NOT NULL,
    event_type   TEXT    NOT NULL
                         CHECK (event_type IN
                                ('FLIP','ADD','LEVERAGE_UP',
                                 'TAKE_PROFIT','CLOSE','NEW')),
    confidence   TEXT    NOT NULL DEFAULT 'INFERRED'
                         CHECK (confidence IN ('HIGH', 'INFERRED')),
    old_side     TEXT,                       -- NULL for NEW
    new_side     TEXT,                       -- NULL for CLOSE
    old_size     REAL,
    new_size     REAL,
    size_delta   REAL,                       -- signed: + added, − reduced
    old_margin   REAL,
    new_margin   REAL,
    margin_delta REAL,                       -- signed: + added, − reduced
    rank         INTEGER NOT NULL,
    timestamp    INTEGER NOT NULL
);

-- Composite index used by the dashboard live feed (ORDER BY timestamp DESC)
CREATE INDEX IF NOT EXISTS idx_events_timestamp  ON events (timestamp DESC);

-- Used by flip/add/etc. counters (WHERE event_type=? AND timestamp>=?)
CREATE INDEX IF NOT EXISTS idx_events_type_time  ON events (event_type, timestamp DESC);

-- Used by priority filtering (WHERE rank<=50 …)
CREATE INDEX IF NOT EXISTS idx_events_rank_time  ON events (rank, timestamp DESC);

-- Used by per-account event history lookups
CREATE INDEX IF NOT EXISTS idx_events_addr_time  ON events (address, timestamp DESC);

-- ── Trades-per-day rolling metric ─────────────────────────────────────────────
-- Recalculated every hour per account from the userFills endpoint.
-- Perpetuals only; each fill counts as 1 trade regardless of direction.

CREATE TABLE IF NOT EXISTS tpd (
    address        TEXT    PRIMARY KEY,
    trades_per_day REAL    NOT NULL DEFAULT 0,
    calculated_at  INTEGER NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS idx_tpd_velocity ON tpd (trades_per_day DESC);

-- ── Error tracking: 3-strike / 30-minute skip rule ───────────────────────────
-- consecutive_errors is reset to 0 after any successful poll.
-- When it reaches 3, skip_until is set to now + 1800 and the account is
-- excluded from the polling queue until that epoch passes.

CREATE TABLE IF NOT EXISTS account_errors (
    address            TEXT    PRIMARY KEY,
    consecutive_errors INTEGER NOT NULL DEFAULT 0,
    skip_until         INTEGER NOT NULL DEFAULT 0,   -- 0 means not skipped
    last_error_msg     TEXT,
    last_error_at      INTEGER NOT NULL DEFAULT 0
);
