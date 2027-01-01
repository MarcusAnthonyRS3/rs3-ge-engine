#!/usr/bin/env python3
"""
RS3 GE Permutation Grid Backtester (backtest_grid.py) — v1.1.0

Empirically replays every combination of:
  Entry Offset x Buy Timeout (4h/12h/24h/48h/72h) x Exit Offset x Max Hold x Stop-Loss x CST Entry Window
across recorded RS3 print history (`data_rares/rares_prints.csv`) and/or whole-game
hourly history (`data/timing_history.json.gz`), ranking rules with four quant guardrails:
  1. Strict Fill-Friction Mode (requires market trade-through) vs. Optimistic (touch-fill)
  2. True Net GP / Total Slot-Hour (includes unfilled buy-timeout dead wait hours)
  3. CST Time-of-Day / Weekend entry window axis + UP / FLAT / DOWN trend regime tagging
  4. Tail-risk metrics (p95 hold, max drawdown) + 60/40 chronological walk-forward validation

Standard-library only — drop-in ready for GitHub Actions or local runs.
"""

from __future__ import annotations

import argparse
import csv
import gzip
import itertools
import json
import math
import statistics
import sys
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple
from zoneinfo import ZoneInfo

VERSION = "1.1.0"
CST_TZ = ZoneInfo("America/Chicago")
GE_TAX_RATE = 0.02

DEFAULT_RARES_CSV = Path("data_rares/rares_prints.csv")
DEFAULT_TIMING_GZ = Path("data/timing_history.json.gz")
DEFAULT_OUT_DIR = Path("data_backtest")

# Default permutation grid (tuned for fast full-sweep runtime on GitHub Actions)
DEFAULT_ENTRY_OFFSETS: Tuple[float, ...] = (-0.10, 0.00, 0.15, 0.30)
DEFAULT_BUY_TIMEOUTS_H: Tuple[int, ...] = (4, 12, 24, 48, 72)
DEFAULT_EXIT_OFFSETS: Tuple[float, ...] = (0.00, 0.15, 0.30)
DEFAULT_MAX_HOLDS_H: Tuple[int, ...] = (12, 24, 48, 72)
DEFAULT_STOP_LOSSES: Tuple[Optional[float], ...] = (None, 0.06)
DEFAULT_WINDOWS: Tuple[str, ...] = (
    "ALL",
    "OVERNIGHT_00_06",
    "MORNING_06_12",
    "PRIME_12_18",
    "EVENING_18_24",
    "WEEKDAY",
    "WEEKEND",
)


@dataclass(frozen=True)
class PricePrint:
    ts: int
    item_id: str
    name: str
    tier: str
    side: str  # "IB" (high / instant-buy) or "IS" (low / instant-sell)
    price: int
    cst_hour: int
    dow: int  # 0=Mon .. 6=Sun


@dataclass(frozen=True)
class StrategyParams:
    entry_offset: float      # fraction of spread above IS (-0.10 = 10% below IS, 0.0 = at IS)
    buy_timeout_h: int       # hours to wait for buy fill before canceling
    exit_offset: float       # fraction of spread below IB (0.0 = at IB, 0.15 = 15% inside IB)
    max_hold_h: int          # max hours to hold before forced IS liquidation
    stop_loss_pct: Optional[float]  # e.g. 0.06 = exit at IS if price drops >=6% below entry
    window: str              # CST entry window filter

    @property
    def rule_id(self) -> str:
        sl = "NO_SL" if self.stop_loss_pct is None else f"SL{int(round(self.stop_loss_pct * 100))}"
        return (
            f"E{int(round(self.entry_offset * 100)):+d}_"
            f"BT{self.buy_timeout_h}h_"
            f"X{int(round(self.exit_offset * 100))}_"
            f"MH{self.max_hold_h}h_"
            f"{sl}_{self.window}"
        )


@dataclass
class TradeOutcome:
    item_id: str
    name: str
    tier: str
    entry_ts: int
    fill_ts: Optional[int]
    exit_ts: int
    filled: bool
    exit_reason: str  # "TARGET", "TIMEOUT_LIQ", "STOP_LOSS", "BUY_TIMEOUT"
    regime: str       # "UP", "FLAT", "DOWN"
    bid: int
    ask: int
    exit_price: int
    net_gp: int
    roi_pct: float
    wait_hours: float
    hold_hours: float
    total_hours: float


def ge_net_payout(sell_price: int) -> int:
    """Exact RS3 2% GE tax (floored to integer GP)."""
    if sell_price <= 0:
        return 0
    return sell_price - math.floor(sell_price * GE_TAX_RATE)


def ge_break_even(cost: int) -> int:
    """Smallest integer sell price whose post-tax payout >= cost."""
    if cost <= 0:
        return 0
    be = math.ceil(cost / (1.0 - GE_TAX_RATE))
    while ge_net_payout(be) < cost:
        be += 1
    while be > 1 and ge_net_payout(be - 1) >= cost:
        be -= 1
    return be


def window_matches(cst_hour: int, dow: int, window: str) -> bool:
    """Return True if (cst_hour, dow [0=Mon..6=Sun]) matches the entry window."""
    if window == "ALL":
        return True
    if window == "OVERNIGHT_00_06":
        return 0 <= cst_hour < 6
    if window == "MORNING_06_12":
        return 6 <= cst_hour < 12
    if window == "PRIME_12_18":
        return 12 <= cst_hour < 18
    if window == "EVENING_18_24":
        return 18 <= cst_hour < 24
    if window == "WEEKDAY":
        return dow < 5
    if window == "WEEKEND":
        return dow >= 5
    return True


def load_rares_prints(csv_path: Path) -> Dict[str, List[PricePrint]]:
    """Load data_rares/rares_prints.csv grouped by item_id, sorted by timestamp."""
    by_item: Dict[str, List[PricePrint]] = defaultdict(list)
    if not csv_path.exists():
        return by_item

    with csv_path.open("r", encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        for row in reader:
            try:
                ts = int(float(row["ts_epoch"]))
                price = int(float(row["price"]))
                side = str(row["side"]).strip().upper()
                if side not in ("IB", "IS") or price <= 0 or ts <= 0:
                    continue
                iid = str(row["item_id"]).strip()
                name = str(row.get("name") or iid).strip()
                tier = str(row.get("tier") or "UNKNOWN").strip().upper()
                dt_cst = datetime.fromtimestamp(ts, tz=timezone.utc).astimezone(CST_TZ)
                by_item[iid].append(
                    PricePrint(
                        ts=ts,
                        item_id=iid,
                        name=name,
                        tier=tier,
                        side=side,
                        price=price,
                        cst_hour=dt_cst.hour,
                        dow=dt_cst.weekday(),
                    )
                )
            except (KeyError, ValueError, TypeError):
                continue

    for iid in list(by_item.keys()):
        by_item[iid].sort(key=lambda p: (p.ts, 0 if p.side == "IS" else 1))
    return by_item


def load_timing_history(
    gz_path: Path,
    name_map: Optional[Dict[str, str]] = None,
    min_price: int = 10_000,
) -> Dict[str, List[PricePrint]]:
    """Load data/timing_history.json.gz into PricePrint sequences per item_id."""
    by_item: Dict[str, List[PricePrint]] = defaultdict(list)
    if not gz_path.exists():
        return by_item

    name_map = name_map or {}
    with gzip.open(gz_path, "rt", encoding="utf-8") as f:
        raw = json.load(f)

    hours = raw.get("hours", {})
    if not isinstance(hours, dict):
        return by_item

    for ts_str, bucket in hours.items():
        if not str(ts_str).isdigit() or not isinstance(bucket, dict):
            continue
        ts = int(ts_str)
        dt_cst = datetime.fromtimestamp(ts, tz=timezone.utc).astimezone(CST_TZ)
        for iid, vals in bucket.items():
            if not isinstance(vals, list) or len(vals) < 4:
                continue
            avg_high, high_vol, avg_low, low_vol = vals[0], vals[1], vals[2], vals[3]
            nm = name_map.get(str(iid), f"Item_{iid}")
            ref_p = max(int(avg_high or 0), int(avg_low or 0))
            if ref_p < min_price:
                continue
            tier = "HIGH_TICKET" if ref_p >= 50_000_000 else ("MID_TICKET" if ref_p >= 1_000_000 else "BULK")
            if avg_low and low_vol and int(avg_low) > 0:
                by_item[str(iid)].append(
                    PricePrint(
                        ts=ts,
                        item_id=str(iid),
                        name=nm,
                        tier=tier,
                        side="IS",
                        price=int(avg_low),
                        cst_hour=dt_cst.hour,
                        dow=dt_cst.weekday(),
                    )
                )
            if avg_high and high_vol and int(avg_high) > 0:
                by_item[str(iid)].append(
                    PricePrint(
                        ts=ts + 1,  # keep deterministic ordering within same hour
                        item_id=str(iid),
                        name=nm,
                        tier=tier,
                        side="IB",
                        price=int(avg_high),
                        cst_hour=dt_cst.hour,
                        dow=dt_cst.weekday(),
                    )
                )

    for iid in list(by_item.keys()):
        by_item[iid].sort(key=lambda p: (p.ts, 0 if p.side == "IS" else 1))
    return by_item


def classify_regime(
    prints: Sequence[PricePrint],
    idx: int,
    current_mid: float,
    lookback_sec: int = 48 * 3600,
) -> str:
    """
    Classify trailing trend regime at index `idx` using prints in [ts - lookback_sec, ts).
    UP: current_mid > +1.5% above trailing median; DOWN: < -1.5%; else FLAT.
    """
    t_now = prints[idx].ts
    t_min = t_now - lookback_sec
    hist: List[int] = []
    j = idx - 1
    while j >= 0 and prints[j].ts >= t_min:
        hist.append(prints[j].price)
        j -= 1
    if len(hist) < 3:
        return "FLAT"
    med = statistics.median(hist)
    if med <= 0:
        return "FLAT"
    pct = (current_mid - med) / med
    if pct > 0.015:
        return "UP"
    if pct < -0.015:
        return "DOWN"
    return "FLAT"


def simulate_item(
    prints: Sequence[PricePrint],
    params: StrategyParams,
    strict: bool = True,
    start_ts: Optional[int] = None,
    end_ts: Optional[int] = None,
    ref_max_age_sec: int = 72 * 3600,
) -> List[TradeOutcome]:
    """
    Simulate sequential 1-slot execution of `params` on a single item's print history.

    - `strict=True`: buy fills only when a subsequent print trades strictly below bid
      (p < bid); sell fills only when a subsequent print trades strictly above ask (p > ask).
    - `strict=False` (optimistic): buy fills at p <= bid; sell fills at p >= ask.
    - Unfilled buy orders expire at `buy_timeout_h` and record dead wait hours.
    - Open positions that do not hit target by `max_hold_h` (or trigger `stop_loss_pct`)
      liquidate at the latest observed IS price (or latest price if no IS exists).
    """
    n = len(prints)
    if n < 4:
        return []

    outcomes: List[TradeOutcome] = []
    last_ib: Optional[Tuple[int, int]] = None  # (price, ts)
    last_is: Optional[Tuple[int, int]] = None  # (price, ts)
    slot_free_ts = 0

    for i, p in enumerate(prints):
        if p.side == "IB":
            last_ib = (p.price, p.ts)
        else:
            last_is = (p.price, p.ts)

        if start_ts is not None and p.ts < start_ts:
            continue
        if end_ts is not None and p.ts > end_ts:
            break
        if p.ts < slot_free_ts:
            continue
        if last_ib is None or last_is is None:
            continue
        if (p.ts - last_ib[1]) > ref_max_age_sec or (p.ts - last_is[1]) > ref_max_age_sec:
            continue
        if not window_matches(p.cst_hour, p.dow, params.window):
            continue

        ib_price = last_ib[0]
        is_price = last_is[0]
        spread = ib_price - is_price
        if spread <= 0:
            continue

        bid = int(round(is_price + params.entry_offset * spread))
        ask = int(round(ib_price - params.exit_offset * spread))
        if bid <= 0:
            continue
        be = ge_break_even(bid)
        if ask <= be:
            continue  # never enter a negative-expected-margin setup

        buy_deadline = p.ts + params.buy_timeout_h * 3600
        # Ensure we have enough future horizon to evaluate the buy timeout fairly
        if end_ts is not None and buy_deadline > end_ts:
            continue
        if prints[-1].ts < p.ts + 3600:
            continue

        regime = classify_regime(prints, i, (ib_price + is_price) / 2.0)

        # Phase 1: Scan forward for buy fill
        fill_idx: Optional[int] = None
        for j in range(i + 1, n):
            fp = prints[j]
            if fp.ts > buy_deadline:
                break
            if end_ts is not None and fp.ts > end_ts:
                break
            cond = (fp.price < bid) if strict else (fp.price <= bid)
            if cond:
                fill_idx = j
                break

        if fill_idx is None:
            # Unfilled buy timeout — counts as dead slot-hours
            wait_h = float(params.buy_timeout_h)
            outcomes.append(
                TradeOutcome(
                    item_id=p.item_id,
                    name=p.name,
                    tier=p.tier,
                    entry_ts=p.ts,
                    fill_ts=None,
                    exit_ts=buy_deadline,
                    filled=False,
                    exit_reason="BUY_TIMEOUT",
                    regime=regime,
                    bid=bid,
                    ask=ask,
                    exit_price=0,
                    net_gp=0,
                    roi_pct=0.0,
                    wait_hours=wait_h,
                    hold_hours=0.0,
                    total_hours=wait_h,
                )
            )
            slot_free_ts = buy_deadline
            continue

        # Phase 2: Filled — scan forward for target exit, stop-loss, or max_hold liquidation
        fill_ts = prints[fill_idx].ts
        hold_deadline = fill_ts + params.max_hold_h * 3600
        stop_price = (
            int(round(bid * (1.0 - params.stop_loss_pct)))
            if params.stop_loss_pct is not None
            else 0
        )

        exit_ts: Optional[int] = None
        exit_price: Optional[int] = None
        exit_reason = "TIMEOUT_LIQ"
        latest_is_seen = is_price
        latest_any_seen = prints[fill_idx].price

        for k in range(fill_idx + 1, n):
            sp = prints[k]
            if end_ts is not None and sp.ts > end_ts:
                break
            if sp.ts > hold_deadline:
                break
            latest_any_seen = sp.price
            if sp.side == "IS":
                latest_is_seen = sp.price

            hit_target = (sp.price > ask) if strict else (sp.price >= ask)
            if hit_target:
                exit_ts = sp.ts
                exit_price = ask
                exit_reason = "TARGET"
                break

            if stop_price > 0 and sp.price <= stop_price:
                exit_ts = sp.ts
                exit_price = min(latest_is_seen, sp.price)
                exit_reason = "STOP_LOSS"
                break

        if exit_ts is None or exit_price is None:
            # Forced liquidation at max_hold_h (only if data reaches hold_deadline; else skip truncated tail)
            horizon_end = end_ts if end_ts is not None else prints[-1].ts
            if horizon_end < hold_deadline:
                # Truncated by end of dataset — do not distort metrics with an unresolved trade
                break
            exit_ts = hold_deadline
            exit_price = min(latest_is_seen, latest_any_seen)
            exit_reason = "TIMEOUT_LIQ"

        payout = ge_net_payout(exit_price)
        net_gp = payout - bid
        roi_pct = (net_gp / bid) * 100.0 if bid > 0 else 0.0
        wait_h = max(0.05, (fill_ts - p.ts) / 3600.0)
        hold_h = max(0.05, (exit_ts - fill_ts) / 3600.0)
        total_h = wait_h + hold_h

        outcomes.append(
            TradeOutcome(
                item_id=p.item_id,
                name=p.name,
                tier=p.tier,
                entry_ts=p.ts,
                fill_ts=fill_ts,
                exit_ts=exit_ts,
                filled=True,
                exit_reason=exit_reason,
                regime=regime,
                bid=bid,
                ask=ask,
                exit_price=exit_price,
                net_gp=net_gp,
                roi_pct=roi_pct,
                wait_hours=wait_h,
                hold_hours=hold_h,
                total_hours=total_h,
            )
        )
        slot_free_ts = exit_ts

    return outcomes


def percentile(values: Sequence[float], pct: float) -> float:
    if not values:
        return 0.0
    s = sorted(values)
    k = (len(s) - 1) * pct
    f = math.floor(k)
    c = math.ceil(k)
    if f == c:
        return float(s[int(k)])
    return float(s[f] * (c - k) + s[c] * (k - f))


def summarize_outcomes(outcomes: Sequence[TradeOutcome]) -> Dict[str, Any]:
    """Compute True GP/Total Slot-Hr, fill rate, WR, p95 hold, max DD, and profit factor."""
    attempts = len(outcomes)
    if attempts == 0:
        return {
            "attempts": 0,
            "filled_trades": 0,
            "fill_rate_pct": 0.0,
            "win_rate_pct": 0.0,
            "total_net_gp": 0,
            "total_slot_hours": 0.0,
            "true_gp_per_slot_hr": 0.0,
            "closed_gp_per_hr": 0.0,
            "avg_roi_pct": 0.0,
            "median_hold_h": 0.0,
            "p95_hold_h": 0.0,
            "max_drawdown_gp": 0,
            "profit_factor": 0.0,
        }

    filled = [o for o in outcomes if o.filled]
    n_filled = len(filled)
    total_net = sum(o.net_gp for o in filled)
    total_slot_h = sum(o.total_hours for o in outcomes)
    filled_h = sum(o.total_hours for o in filled)

    wins = [o for o in filled if o.net_gp > 0]
    gross_win = sum(o.net_gp for o in filled if o.net_gp > 0)
    gross_loss = abs(sum(o.net_gp for o in filled if o.net_gp < 0))
    profit_factor = (gross_win / gross_loss) if gross_loss > 0 else (99.0 if gross_win > 0 else 0.0)

    # Chronological equity curve max drawdown across filled trades
    peak = 0
    equity = 0
    max_dd = 0
    for o in sorted(filled, key=lambda x: x.exit_ts):
        equity += o.net_gp
        if equity > peak:
            peak = equity
        dd = peak - equity
        if dd > max_dd:
            max_dd = dd

    holds = [o.hold_hours for o in filled]
    return {
        "attempts": attempts,
        "filled_trades": n_filled,
        "fill_rate_pct": round((n_filled / attempts) * 100.0, 1),
        "win_rate_pct": round((len(wins) / n_filled) * 100.0, 1) if n_filled else 0.0,
        "total_net_gp": int(total_net),
        "total_slot_hours": round(total_slot_h, 2),
        "true_gp_per_slot_hr": round(total_net / total_slot_h, 1) if total_slot_h > 0 else 0.0,
        "closed_gp_per_hr": round(total_net / filled_h, 1) if filled_h > 0 else 0.0,
        "avg_roi_pct": round(statistics.mean(o.roi_pct for o in filled), 2) if n_filled else 0.0,
        "median_hold_h": round(statistics.median(holds), 2) if holds else 0.0,
        "p95_hold_h": round(percentile(holds, 0.95), 2) if holds else 0.0,
        "max_drawdown_gp": int(max_dd),
        "profit_factor": round(min(profit_factor, 99.0), 2),
    }


def build_param_grid(
    entry_offsets: Sequence[float] = DEFAULT_ENTRY_OFFSETS,
    buy_timeouts_h: Sequence[int] = DEFAULT_BUY_TIMEOUTS_H,
    exit_offsets: Sequence[float] = DEFAULT_EXIT_OFFSETS,
    max_holds_h: Sequence[int] = DEFAULT_MAX_HOLDS_H,
    stop_losses: Sequence[Optional[float]] = DEFAULT_STOP_LOSSES,
    windows: Sequence[str] = DEFAULT_WINDOWS,
) -> List[StrategyParams]:
    grid: List[StrategyParams] = []
    for e_off, bt, x_off, mh, sl, win in itertools.product(
        entry_offsets, buy_timeouts_h, exit_offsets, max_holds_h, stop_losses, windows
    ):
        # Skip nonsensical overlap where entry bid >= exit ask (e_off + x_off >= 1.0)
        if e_off + x_off >= 0.95:
            continue
        grid.append(
            StrategyParams(
                entry_offset=e_off,
                buy_timeout_h=bt,
                exit_offset=x_off,
                max_hold_h=mh,
                stop_loss_pct=sl,
                window=win,
            )
        )
    return grid


def run_grid_backtest(
    prints_by_item: Dict[str, List[PricePrint]],
    grid: Sequence[StrategyParams],
    min_prints: int = 12,
    min_filled_trades: int = 3,
    walk_forward_split: float = 0.60,
    min_item_wf: int = 2,
    only_wf_items: bool = False,
) -> Dict[str, Any]:
    """Execute full permutation grid sweep with Strict/Optimistic + 60/40 Walk-Forward."""
    eligible: Dict[str, List[PricePrint]] = {
        iid: seq for iid, seq in prints_by_item.items() if len(seq) >= min_prints
    }
    if not eligible:
        return {
            "items_tested": 0,
            "prints_tested": 0,
            "permutations_tested": len(grid),
            "leaderboard": [],
            "item_best": [],
            "regime_best": [],
        }

    # Global chronological 60/40 split timestamp across eligible prints
    all_ts = sorted(p.ts for seq in eligible.values() for p in seq)
    split_ts = all_ts[int(len(all_ts) * walk_forward_split)]

    leaderboard_rows: List[Dict[str, Any]] = []
    item_best_map: Dict[str, Dict[str, Any]] = {}
    regime_agg: Dict[Tuple[str, str, str], List[TradeOutcome]] = defaultdict(list)

    for params in grid:
        strict_all: List[TradeOutcome] = []
        strict_train: List[TradeOutcome] = []
        strict_val: List[TradeOutcome] = []
        opt_all: List[TradeOutcome] = []

        for iid, seq in eligible.items():
            o_s = simulate_item(seq, params, strict=True)
            if o_s:
                strict_all.extend(o_s)
                # Partition by entry timestamp for walk-forward check
                for tr in o_s:
                    if tr.entry_ts <= split_ts:
                        strict_train.append(tr)
                    else:
                        strict_val.append(tr)
                    if params.window == "ALL":
                        regime_agg[(tr.tier, tr.regime, params.rule_id)].append(tr)

                # Track best rule per item with per-item chronological 60/40 walk-forward flag
                item_s = summarize_outcomes(o_s)
                if item_s["filled_trades"] >= 2 and item_s["true_gp_per_slot_hr"] > 0:
                    item_split_ts = seq[int(len(seq) * walk_forward_split)].ts
                    i_train = summarize_outcomes([tr for tr in o_s if tr.entry_ts <= item_split_ts])
                    i_val = summarize_outcomes([tr for tr in o_s if tr.entry_ts > item_split_ts])
                    item_wf_pass = (
                        i_train["filled_trades"] >= min_item_wf
                        and i_val["filled_trades"] >= min_item_wf
                        and i_train["true_gp_per_slot_hr"] > 0
                        and i_val["true_gp_per_slot_hr"] > 0
                    )
                    if only_wf_items and not item_wf_pass:
                        pass
                    else:
                        prev = item_best_map.get(iid)
                        cand_rank = (1 if item_wf_pass else 0, item_s["true_gp_per_slot_hr"])
                        prev_rank = (
                            (1 if prev["item_wf_pass"] else 0, prev["true_gp_per_slot_hr"])
                            if prev is not None
                            else (-1, -1e18)
                        )
                        if cand_rank > prev_rank:
                            item_best_map[iid] = {
                                "item_id": iid,
                                "name": seq[0].name,
                                "tier": seq[0].tier,
                                "item_wf_pass": item_wf_pass,
                                "rule_id": params.rule_id,
                                "entry_offset": params.entry_offset,
                                "buy_timeout_h": params.buy_timeout_h,
                                "exit_offset": params.exit_offset,
                                "max_hold_h": params.max_hold_h,
                                "stop_loss_pct": params.stop_loss_pct if params.stop_loss_pct is not None else "",
                                "window": params.window,
                                **item_s,
                                "item_train_gp_hr": i_train["true_gp_per_slot_hr"],
                                "item_train_trades": i_train["filled_trades"],
                                "item_val_gp_hr": i_val["true_gp_per_slot_hr"],
                                "item_val_trades": i_val["filled_trades"],
                                "item_val_wr_pct": i_val["win_rate_pct"],
                            }

            o_o = simulate_item(seq, params, strict=False)
            if o_o:
                opt_all.extend(o_o)

        s_stats = summarize_outcomes(strict_all)
        if s_stats["filled_trades"] < min_filled_trades:
            continue

        tr_stats = summarize_outcomes(strict_train)
        va_stats = summarize_outcomes(strict_val)
        op_stats = summarize_outcomes(opt_all)

        wf_pass = (
            tr_stats["filled_trades"] >= 2
            and va_stats["filled_trades"] >= 2
            and tr_stats["true_gp_per_slot_hr"] > 0
            and va_stats["true_gp_per_slot_hr"] > 0
        )

        # Guarantee-weighted composite score (favors WF pass, high WR, high True GP/hr)
        wr_factor = (s_stats["win_rate_pct"] / 100.0) ** 2
        wf_mult = 1.25 if wf_pass else 0.50
        composite_score = round(s_stats["true_gp_per_slot_hr"] * wr_factor * wf_mult, 1)

        leaderboard_rows.append(
            {
                "rule_id": params.rule_id,
                "entry_offset": params.entry_offset,
                "buy_timeout_h": params.buy_timeout_h,
                "exit_offset": params.exit_offset,
                "max_hold_h": params.max_hold_h,
                "stop_loss_pct": params.stop_loss_pct if params.stop_loss_pct is not None else "",
                "window": params.window,
                "wf_pass": wf_pass,
                "composite_score": composite_score,
                **{f"strict_{k}": v for k, v in s_stats.items()},
                "train_gp_hr": tr_stats["true_gp_per_slot_hr"],
                "train_trades": tr_stats["filled_trades"],
                "val_gp_hr": va_stats["true_gp_per_slot_hr"],
                "val_trades": va_stats["filled_trades"],
                "val_wr_pct": va_stats["win_rate_pct"],
                "opt_true_gp_hr": op_stats["true_gp_per_slot_hr"],
                "opt_filled_trades": op_stats["filled_trades"],
            }
        )

    leaderboard_rows.sort(
        key=lambda r: (
            1 if r["wf_pass"] else 0,
            r["composite_score"],
            r["strict_true_gp_per_slot_hr"],
        ),
        reverse=True,
    )

    # Best rule per (tier, regime)
    regime_best_map: Dict[Tuple[str, str], Dict[str, Any]] = {}
    for (tier, regime, rule_id), outcomes in regime_agg.items():
        st = summarize_outcomes(outcomes)
        if st["filled_trades"] < 2:
            continue
        key = (tier, regime)
        prev = regime_best_map.get(key)
        if prev is None or st["true_gp_per_slot_hr"] > prev["true_gp_per_slot_hr"]:
            regime_best_map[key] = {
                "tier": tier,
                "regime": regime,
                "rule_id": rule_id,
                **st,
            }

    item_best = sorted(
        item_best_map.values(),
        key=lambda r: (1 if r["item_wf_pass"] else 0, r["true_gp_per_slot_hr"]),
        reverse=True,
    )
    regime_best = sorted(
        regime_best_map.values(),
        key=lambda r: (r["tier"], r["regime"]),
    )

    return {
        "version": VERSION,
        "generated_utc": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
        "items_tested": len(eligible),
        "prints_tested": sum(len(v) for v in eligible.values()),
        "split_utc": datetime.fromtimestamp(split_ts, tz=timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
        "permutations_tested": len(grid),
        "qualifying_rules": len(leaderboard_rows),
        "wf_passed_rules": sum(1 for r in leaderboard_rows if r["wf_pass"]),
        "item_wf_passed": sum(1 for r in item_best if r["item_wf_pass"]),
        "leaderboard": leaderboard_rows,
        "item_best": item_best,
        "regime_best": regime_best,
    }


def write_csv(path: Path, rows: Sequence[Dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if not rows:
        path.write_text("", encoding="utf-8")
        return
    fieldnames = list(rows[0].keys())
    with path.open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fieldnames)
        w.writeheader()
        w.writerows(rows)


def export_results(results: Dict[str, Any], out_dir: Path) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    write_csv(out_dir / "grid_leaderboard.csv", results["leaderboard"])
    write_csv(out_dir / "item_best_rules.csv", results["item_best"])
    write_csv(out_dir / "regime_breakdown.csv", results["regime_best"])

    summary = {
        "version": results.get("version", VERSION),
        "generated_utc": results.get("generated_utc", ""),
        "items_tested": results.get("items_tested", 0),
        "prints_tested": results.get("prints_tested", 0),
        "split_utc": results.get("split_utc", ""),
        "permutations_tested": results.get("permutations_tested", 0),
        "qualifying_rules": results.get("qualifying_rules", 0),
        "wf_passed_rules": results.get("wf_passed_rules", 0),
        "item_wf_passed": results.get("item_wf_passed", 0),
        "top_10_rules": results["leaderboard"][:10],
        "top_10_items": results["item_best"][:10],
        "regime_best": results["regime_best"],
    }
    (out_dir / "backtest_summary.json").write_text(
        json.dumps(summary, indent=2), encoding="utf-8"
    )


def fmt_gp(val: float) -> str:
    sign = "+" if val > 0 else ("-" if val < 0 else "")
    a = abs(val)
    if a >= 1_000_000_000:
        return f"{sign}{a / 1e9:.2f}B"
    if a >= 1_000_000:
        return f"{sign}{a / 1e6:.2f}M"
    if a >= 1_000:
        return f"{sign}{a / 1e3:.0f}k"
    return f"{sign}{int(round(a))}"


def print_console_report(results: Dict[str, Any], top_n: int = 12) -> None:
    print(
        f"=== RS3 GE Permutation Grid Backtester v{VERSION} ===\n"
        f"Items: {results['items_tested']} | Prints: {results['prints_tested']} | "
        f"Permutations: {results['permutations_tested']} | "
        f"WF Rules: {results['wf_passed_rules']}/{results['qualifying_rules']} | "
        f"WF Items: {results.get('item_wf_passed', 0)}/{len(results.get('item_best', []))} "
        f"(60/40 split @ {results.get('split_utc', 'N/A')})\n"
    )
    lb = results["leaderboard"][:top_n]
    if not lb:
        print("No permutations met minimum filled-trade threshold yet.")
        return

    print(
        f"{'Rank':<4} {'WF':<3} {'Rule ID':<38} {'Strict/hr':>10} {'Opt/hr':>10} "
        f"{'Fill%':>6} {'WR%':>6} {'Fills':>5} {'p95h':>6} {'Val/hr':>10}"
    )
    print("-" * 108)
    for idx, r in enumerate(lb, 1):
        wf = "YES" if r["wf_pass"] else "no"
        print(
            f"{idx:<4} {wf:<3} {r['rule_id']:<38} "
            f"{fmt_gp(r['strict_true_gp_per_slot_hr']):>10} "
            f"{fmt_gp(r['opt_true_gp_hr']):>10} "
            f"{r['strict_fill_rate_pct']:>5.1f}% "
            f"{r['strict_win_rate_pct']:>5.1f}% "
            f"{r['strict_filled_trades']:>5} "
            f"{r['strict_p95_hold_h']:>5.1f}h "
            f"{fmt_gp(r['val_gp_hr']):>10}"
        )


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="RS3 GE Permutation Grid Backtester")
    p.add_argument(
        "--source",
        choices=("rares", "timing", "all"),
        default="rares",
        help="Input print source (default: rares)",
    )
    p.add_argument("--csv", type=Path, default=DEFAULT_RARES_CSV, help="Path to rares_prints.csv")
    p.add_argument("--history", type=Path, default=DEFAULT_TIMING_GZ, help="Path to timing_history.json.gz")
    p.add_argument("--out-dir", type=Path, default=DEFAULT_OUT_DIR, help="Output directory")
    p.add_argument("--tiers", type=str, default="", help="Comma-separated tier filter (e.g. DYE,MID_RARE,SEASONAL)")
    p.add_argument("--exclude-tiers", type=str, default="", help="Comma-separated tiers to exclude (e.g. APEX_RARE)")
    p.add_argument("--min-prints", type=int, default=12, help="Min prints per item to include")
    p.add_argument("--min-trades", type=int, default=3, help="Min strict filled trades per rule")
    p.add_argument("--min-item-wf", type=int, default=2, help="Min strict fills in BOTH train & val to pass per-item walk-forward (default: 2)")
    p.add_argument("--only-wf-items", action="store_true", help="Export only individual items that pass per-item walk-forward")
    p.add_argument("--top", type=int, default=12, help="Rows to display in console report")
    return p.parse_args(argv)


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = parse_args(argv)
    prints_by_item: Dict[str, List[PricePrint]] = defaultdict(list)

    if args.source in ("rares", "all"):
        for iid, seq in load_rares_prints(args.csv).items():
            prints_by_item[iid].extend(seq)
    if args.source in ("timing", "all"):
        for iid, seq in load_timing_history(args.history).items():
            prints_by_item[iid].extend(seq)

    include_tiers = {t.strip().upper() for t in args.tiers.split(",") if t.strip()}
    exclude_tiers = {t.strip().upper() for t in args.exclude_tiers.split(",") if t.strip()}
    if include_tiers or exclude_tiers:
        filtered: Dict[str, List[PricePrint]] = {}
        for iid, seq in prints_by_item.items():
            t = seq[0].tier.upper() if seq else ""
            if include_tiers and t not in include_tiers:
                continue
            if exclude_tiers and t in exclude_tiers:
                continue
            filtered[iid] = seq
        prints_by_item = filtered

    grid = build_param_grid()
    results = run_grid_backtest(
        prints_by_item,
        grid,
        min_prints=args.min_prints,
        min_filled_trades=args.min_trades,
        min_item_wf=args.min_item_wf,
        only_wf_items=args.only_wf_items,
    )
    export_results(results, args.out_dir)
    print_console_report(results, top_n=args.top)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())