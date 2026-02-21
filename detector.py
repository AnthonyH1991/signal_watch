"""
detector.py — Position change-detection logic.

Public surface: detect_changes()

This is a pure function: no IO, no DB access, no asyncio.  Everything it
needs is passed in.  The poller calls it after each successful
clearinghouseState fetch and persists whatever it returns.

Event classification (checked in this priority order):
──────────────────────────────────────────────────────
  NEW         — asset present in current snapshot but absent from last
  CLOSE       — asset absent from current snapshot (full close)

  For assets that exist in both snapshots:

  FLIP        — side reversed (long→short or short→long)
                  applies regardless of how size changed

  ADD         — same side, size increased, margin increased OR flat
                  flat margin means equity absorbed the position increase

  LEVERAGE_UP — same side, size increased, margin decreased
                  aggressive increase in effective leverage; distinct signal

  TAKE_PROFIT — same side, size decreased by < close_threshold (80%)
  CLOSE       — same side, size decreased by ≥ close_threshold (80%)
                  or went to exactly zero

  (no event)  — same side, size unchanged within size_epsilon

Confidence:
  All events emitted here carry confidence=INFERRED.
  The TPD loop in poller.py upgrades matching events to HIGH after
  cross-referencing with userFills data.
"""

import logging
from typing import Optional

from config import Config
from storage import Account, Event, Position

log = logging.getLogger(__name__)

# Module-level defaults matching Config; used when cfg is not supplied.
_DEFAULT_CLOSE_THRESHOLD = 0.80
_DEFAULT_SIZE_EPSILON = 1e-8


# ── Public entry point ────────────────────────────────────────────────────────


def detect_changes(
    current_map: dict[str, Position],
    last_map: dict[str, Position],
    account: Account,
    cfg: Optional[Config] = None,
) -> list[Event]:
    """Compare current vs. last-known positions and return detected Events.

    Parameters
    ----------
    current_map : {asset: Position} from the latest clearinghouseState call
    last_map    : {asset: Position} stored from the previous successful poll
    account     : the Account being polled (provides rank for the event)
    cfg         : optional Config; used for close_threshold and size_epsilon

    Returns
    -------
    List of Event objects with confidence=INFERRED.  Empty if nothing changed.
    """
    close_threshold = cfg.close_threshold if cfg else _DEFAULT_CLOSE_THRESHOLD
    size_epsilon = cfg.size_epsilon if cfg else _DEFAULT_SIZE_EPSILON

    events: list[Event] = []

    # ── Positions present now but absent before → NEW ─────────────────────────
    for asset, current in current_map.items():
        if asset not in last_map:
            events.append(
                _make_event(
                    account=account,
                    asset=asset,
                    event_type="NEW",
                    current=current,
                    previous=None,
                )
            )
            log.debug("NEW         %-5s  %s  rank=%-3d", asset, _addr(account), account.rank)

    # ── Positions absent now but present before → CLOSE (full exit) ───────────
    for asset, previous in last_map.items():
        if asset not in current_map:
            events.append(
                _make_event(
                    account=account,
                    asset=asset,
                    event_type="CLOSE",
                    current=None,
                    previous=previous,
                )
            )
            log.debug(
                "CLOSE(full) %-5s  %s  rank=%-3d  was_side=%s  was_size=%.4f",
                asset, _addr(account), account.rank, previous.side, previous.size,
            )

    # ── Positions present in both → classify the change ───────────────────────
    for asset, current in current_map.items():
        if asset not in last_map:
            continue  # already handled as NEW above

        previous = last_map[asset]
        event = _classify_update(current, previous, account, close_threshold, size_epsilon)
        if event is not None:
            events.append(event)
            log.debug(
                "%-12s %-5s  %s  rank=%-3d  Δsize=%s  Δmargin=%s",
                event.event_type, asset, _addr(account), account.rank,
                f"{event.size_delta:+.6f}" if event.size_delta is not None else "—",
                f"{event.margin_delta:+.2f}" if event.margin_delta is not None else "—",
            )

    return events


# ── Classification helpers ────────────────────────────────────────────────────


def _classify_update(
    current: Position,
    previous: Position,
    account: Account,
    close_threshold: float,
    size_epsilon: float,
) -> Optional[Event]:
    """Return an Event for a position present in both snapshots, or None."""

    size_delta = current.size - previous.size
    margin_delta = current.margin - previous.margin

    # ── FLIP — side changed ───────────────────────────────────────────────────
    if current.side != previous.side:
        return _make_event(
            account=account,
            asset=current.asset,
            event_type="FLIP",
            current=current,
            previous=previous,
            size_delta=size_delta,
            margin_delta=margin_delta,
        )

    # ── Same side — evaluate size direction ──────────────────────────────────
    if size_delta > size_epsilon:
        # Size increased
        if margin_delta >= -size_epsilon:
            # Margin up or flat (equity absorbed the add)
            event_type = "ADD"
        else:
            # Margin dropped while size grew → effective leverage increased
            event_type = "LEVERAGE_UP"

        return _make_event(
            account=account,
            asset=current.asset,
            event_type=event_type,
            current=current,
            previous=previous,
            size_delta=size_delta,
            margin_delta=margin_delta,
        )

    if size_delta < -size_epsilon:
        # Size decreased — decide between partial reduction and full-ish close
        reduction_pct = (previous.size - current.size) / previous.size
        event_type = "CLOSE" if reduction_pct >= close_threshold else "TAKE_PROFIT"

        return _make_event(
            account=account,
            asset=current.asset,
            event_type=event_type,
            current=current,
            previous=previous,
            size_delta=size_delta,
            margin_delta=margin_delta,
        )

    # Size unchanged within epsilon — no signal
    return None


def _make_event(
    account: Account,
    asset: str,
    event_type: str,
    current: Optional[Position],
    previous: Optional[Position],
    size_delta: Optional[float] = None,
    margin_delta: Optional[float] = None,
) -> Event:
    """Construct an Event from before/after Position snapshots."""
    return Event(
        address=account.address,
        asset=asset,
        event_type=event_type,
        rank=account.rank,
        confidence="INFERRED",
        old_side=previous.side if previous else None,
        new_side=current.side if current else None,
        old_size=previous.size if previous else None,
        new_size=current.size if current else None,
        size_delta=size_delta,
        old_margin=previous.margin if previous else None,
        new_margin=current.margin if current else None,
        margin_delta=margin_delta,
    )


# ── Internal util ─────────────────────────────────────────────────────────────


def _addr(account: Account) -> str:
    return f"{account.address[:6]}…{account.address[-4:]}"
