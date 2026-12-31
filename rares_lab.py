#!/usr/bin/env python3
"""
RS3 Rares & Dyes Quant Lab (v1.1.0)
------------------------------------
Dedicated, self-learning tracker and paper-trading lab for RS3 discontinued rares,
seasonal/returning rares, and Treasure Trail / seasonal dyes.

Tracks 47 verified items across 4 tiers via the RS3 Wiki GE v2 API:
  - APEX_RARE     (10): OG Partyhats, Christmas cracker, Half full wine jug, Black Santa hat, Holly wreath
  - MID_RARE      (10): Disk of returning, Black phat, OG H'ween masks, Santa hat, Pumpkin, Easter egg, etc.
  - SEASONAL_RARE (20): Golden phat, Fish mask, seasonal Santa/H'ween/Pumpkin masks, Seasons gear, Black scythe
  - DYE            (7): Blood, Third Age, Shadow, Ice, Soul, Aurora, Barrows dyes

Outputs under data_rares/:
  - rares_prints.csv        : exact print-level log (every new highTime/lowTime event)
  - rares_snapshots.csv     : latest snapshot across all 47 items (spreads net of 2% RS3 GE tax)
  - rares_hour_heatmap.json : CST hour-of-day & day-of-week trade frequency by tier
  - rares_pending_trades.json : active simulated paper trades (3 lanes)
  - rares_closed_trades.csv : closed/expired simulated paper trades
  - rares_scorecard.csv     : lane x tier learning scorecard (fill rate, win rate, GP/slot-hr)
  - rares_state.json        : dedupe timestamps, rolling price history, sticky Discord message_id

Discord:
  - Single self-replacing embed (zero spam). Uses RARES_DISCORD_WEBHOOK env var
    (falls back silently to log-only mode if unset).
"""

from __future__ import annotations

import csv
import hashlib
import json
import math
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple
from zoneinfo import ZoneInfo

import requests

VERSION = "1.1.0"
DATA_DIR = Path(os.environ.get("RARES_DATA_DIR", "data_rares"))
USER_AGENT = "RS3-Rares-Quant-Lab/1.1 (https://github.com/MarcusAnthonyRS3/rs3-ge-engine)"
API_BASE = "https://prices.runescape.wiki/api/v2/rs"
RS3_GE_TAX_RATE = 0.02
CST_TZ = ZoneInfo("America/Chicago")

# Bankroll threshold for highlighting "Affordable Now" setups on the Discord card
AFFORDABLE_CAP_GP = int(os.environ.get("RARES_AFFORDABLE_CAP_GP", "2000000000"))

# Verified RS3 Wiki GE v2 item IDs (checked live 2026-12-29)
# Format: item_id: (name, tier, buy_limit)
TRACKED_ITEMS: Dict[int, Tuple[str, str, int]] = {
    # --- APEX_RARE (10): OG Partyhats, Cracker, Wine Jug, Black Santa, Holly Wreath ---
    962: ("Christmas cracker", "APEX_RARE", 2),
    1042: ("Blue partyhat", "APEX_RARE", 2),
    1048: ("White partyhat", "APEX_RARE", 2),
    1038: ("Red partyhat", "APEX_RARE", 2),
    1046: ("Purple partyhat", "APEX_RARE", 2),
    1040: ("Yellow partyhat", "APEX_RARE", 2),
    1989: ("Half full wine jug", "APEX_RARE", 2),
    1044: ("Green partyhat", "APEX_RARE", 2),
    30412: ("Black Santa hat", "APEX_RARE", 2),
    33628: ("Holly wreath", "APEX_RARE", 2),

    # --- MID_RARE (10): Mid-tier discontinueds & classic holiday rares ---
    981: ("Disk of returning", "MID_RARE", 2),
    56161: ("Black partyhat", "MID_RARE", 2),
    1057: ("Red hallowe'en mask", "MID_RARE", 2),
    1050: ("Santa hat", "MID_RARE", 2),
    1959: ("Pumpkin", "MID_RARE", 2),
    1055: ("Blue hallowe'en mask", "MID_RARE", 2),
    1053: ("Green hallowe'en mask", "MID_RARE", 2),
    33625: ("Christmas scythe", "MID_RARE", 2),
    59823: ("Soul dyed hallowe'en mask", "MID_RARE", 2),
    1961: ("Easter egg", "MID_RARE", 2),

    # --- SEASONAL_RARE (20): Lower-end / returning / seasonal rares ---
    58273: ("Aurora Santa hat", "SEASONAL_RARE", 2),
    59820: ("Yellow hallowe'en mask", "SEASONAL_RARE", 2),
    60115: ("Festive aurora Santa hat", "SEASONAL_RARE", 2),
    52748: ("Green Santa hat", "SEASONAL_RARE", 2),
    52664: ("Golden partyhat", "SEASONAL_RARE", 2),
    31396: ("Cloak of Seasons", "SEASONAL_RARE", 2),
    55973: ("Ensouled pumpkin mask", "SEASONAL_RARE", 2),
    53982: ("Purple hallowe'en mask", "SEASONAL_RARE", 2),
    59792: ("Ensouled pumpkin mask (black)", "SEASONAL_RARE", 2),
    55968: ("Orange hallowe'en mask", "SEASONAL_RARE", 2),
    28597: ("Crown of Seasons", "SEASONAL_RARE", 2),
    64849: ("White Santa hat", "SEASONAL_RARE", 2),
    64135: ("Pink hallowe'en mask", "SEASONAL_RARE", 2),
    60020: ("Blue Santa hat", "SEASONAL_RARE", 2),
    57941: ("Pink Santa hat", "SEASONAL_RARE", 2),
    56222: ("Purple Santa hat", "SEASONAL_RARE", 2),
    59795: ("Ensouled pumpkin mask (red)", "SEASONAL_RARE", 2),
    60016: ("Yellow Santa hat", "SEASONAL_RARE", 2),
    57903: ("Black Christmas scythe", "SEASONAL_RARE", 2),
    24431: ("Fish mask", "SEASONAL_RARE", 2),

    # --- DYE (7): Treasure Trail & seasonal dyes ---
    36274: ("Blood dye", "DYE", 2),
    33298: ("Third Age dye", "DYE", 2),
    33296: ("Shadow dye", "DYE", 2),
    41887: ("Ice dye", "DYE", 2),
    54939: ("Soul dye", "DYE", 2),
    54138: ("Aurora dye", "DYE", 2),
    33294: ("Barrows dye", "DYE", 2),
}

# Paper-trade lane rules
SCALP_MAX_HOLD_H = 72.0
DIP_MAX_HOLD_H = 336.0      # 14 days
DYE_MAX_HOLD_H = 96.0       # 4 days
MIN_SCALP_ROI_PCT = 2.5
MIN_SCALP_NET_LOW = 1_000_000      # SEASONAL_RARE / DYE
MIN_SCALP_NET_HIGH = 10_000_000    # MID_RARE / APEX_RARE
DIP_DISCOUNT_PCT = 4.0             # >= 4% below rolling median triggers RARE_DIP_SWING
MAX_HISTORY_PER_ITEM = 120         # ~30h+ of distinct prints / snapshots for rolling median
POST_CLOSE_COOLDOWN_H = 3.0        # 3h per-(lane, item) cooldown after close to prevent scorecard dominance


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def fmt_gp(v: Optional[float]) -> str:
    if v is None:
        return "N/A"
    sign = "-" if v < 0 else ""
    av = abs(v)
    if av >= 1_000_000_000:
        return f"{sign}{av / 1_000_000_000:.2f}B"
    if av >= 1_000_000:
        return f"{sign}{av / 1_000_000:.2f}M"
    if av >= 1_000:
        return f"{sign}{av / 1_000:.1f}k"
    return f"{sign}{int(round(av)):,}"


def fmt_age(ts: Optional[int], now_ts: int) -> str:
    if not ts:
        return "N/A"
    diff = max(0, now_ts - ts)
    if diff < 60:
        return f"{diff}s"
    if diff < 3600:
        return f"{diff // 60}m"
    if diff < 86400:
        return f"{diff / 3600:.1f}h"
    return f"{diff / 86400:.1f}d"


def rs3_tax(sell_price: int) -> int:
    if sell_price <= 0:
        return 0
    return int(math.floor(sell_price * RS3_GE_TAX_RATE))


def net_flip(buy_price: int, sell_price: int) -> Tuple[int, int, float]:
    """Returns (tax, net_gp, roi_pct)."""
    if buy_price <= 0 or sell_price <= 0:
        return 0, 0, 0.0
    tax = rs3_tax(sell_price)
    net_gp = sell_price - tax - buy_price
    roi_pct = (net_gp / buy_price) * 100.0
    return tax, net_gp, roi_pct


def median(values: List[int]) -> Optional[float]:
    if not values:
        return None
    s = sorted(values)
    n = len(s)
    mid = n // 2
    if n % 2 == 1:
        return float(s[mid])
    return (s[mid - 1] + s[mid]) / 2.0


def load_json(path: Path, default: Any) -> Any:
    if not path.exists():
        return default
    try:
        with path.open("r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return default


def save_json(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    with tmp.open("w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2, sort_keys=True)
    tmp.replace(path)


def append_csv_rows(path: Path, fieldnames: List[str], rows: List[Dict[str, Any]]) -> None:
    if not rows:
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    write_header = not path.exists() or path.stat().st_size == 0
    with path.open("a", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=fieldnames)
        if write_header:
            w.writeheader()
        for r in rows:
            w.writerow(r)


def write_csv_rows(path: Path, fieldnames: List[str], rows: List[Dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    with tmp.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=fieldnames)
        w.writeheader()
        for r in rows:
            w.writerow(r)
    tmp.replace(path)


def read_csv_rows(path: Path) -> List[Dict[str, str]]:
    if not path.exists():
        return []
    with path.open("r", newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


# ---------------------------------------------------------------------------
# API Fetching
# ---------------------------------------------------------------------------

def fetch_endpoint(endpoint: str, session: requests.Session) -> Dict[str, Any]:
    url = f"{API_BASE}/{endpoint}"
    resp = session.get(url, timeout=25)
    resp.raise_for_status()
    data = resp.json()
    return data.get("data", {}) if isinstance(data, dict) else {}


# ---------------------------------------------------------------------------
# Core Logic
# ---------------------------------------------------------------------------

CST_2H_BLOCKS = [f"{h:02d}-{h+2:02d}" for h in range(0, 24, 2)]


def cst_2h_block(hour_cst: int) -> str:
    b = (int(hour_cst) // 2) * 2
    return f"{b:02d}-{b+2:02d}"


def empty_heatmap() -> Dict[str, Any]:
    return {
        tier: {
            "hour_cst": {str(h): 0 for h in range(24)},
            "block_2h_cst": {b: 0 for b in CST_2H_BLOCKS},
            "fill_2h_cst": {b: {"signals": 0, "filled": 0, "wins": 0, "net_gp": 0} for b in CST_2H_BLOCKS},
            "dow": {str(d): 0 for d in range(7)},  # 0=Mon .. 6=Sun
            "total_prints": 0,
        }
        for tier in ("APEX_RARE", "MID_RARE", "SEASONAL_RARE", "DYE")
    }


def ensure_heatmap_2h_blocks(heatmap: Dict[str, Any]) -> None:
    """Backfill block_2h_cst & fill_2h_cst cleanly when upgrading from v1.0.0 heatmaps."""
    for tier in ("APEX_RARE", "MID_RARE", "SEASONAL_RARE", "DYE"):
        bucket = heatmap.setdefault(
            tier,
            {
                "hour_cst": {str(h): 0 for h in range(24)},
                "block_2h_cst": {b: 0 for b in CST_2H_BLOCKS},
                "fill_2h_cst": {b: {"signals": 0, "filled": 0, "wins": 0, "net_gp": 0} for b in CST_2H_BLOCKS},
                "dow": {str(d): 0 for d in range(7)},
                "total_prints": 0,
            },
        )
        if "block_2h_cst" not in bucket:
            b2 = {b: 0 for b in CST_2H_BLOCKS}
            for h_str, cnt in bucket.get("hour_cst", {}).items():
                try:
                    blk = cst_2h_block(int(h_str))
                    b2[blk] = b2.get(blk, 0) + int(cnt)
                except Exception:
                    pass
            bucket["block_2h_cst"] = b2
        if "fill_2h_cst" not in bucket:
            bucket["fill_2h_cst"] = {b: {"signals": 0, "filled": 0, "wins": 0, "net_gp": 0} for b in CST_2H_BLOCKS}


def record_heatmap_hit(heatmap: Dict[str, Any], tier: str, ts_epoch: int) -> None:
    ensure_heatmap_2h_blocks(heatmap)
    bucket = heatmap[tier]
    dt_cst = datetime.fromtimestamp(ts_epoch, tz=timezone.utc).astimezone(CST_TZ)
    h = str(dt_cst.hour)
    blk = cst_2h_block(dt_cst.hour)
    d = str(dt_cst.weekday())
    bucket["hour_cst"][h] = int(bucket["hour_cst"].get(h, 0)) + 1
    bucket["block_2h_cst"][blk] = int(bucket["block_2h_cst"].get(blk, 0)) + 1
    bucket["dow"][d] = int(bucket["dow"].get(d, 0)) + 1
    bucket["total_prints"] = int(bucket.get("total_prints", 0)) + 1


def record_heatmap_fill_outcome(heatmap: Dict[str, Any], tier: str, entry_block: str, outcome: str, net_gp: int) -> None:
    ensure_heatmap_2h_blocks(heatmap)
    if tier not in heatmap:
        return
    fmap = heatmap[tier].setdefault("fill_2h_cst", {})
    rec = fmap.setdefault(entry_block, {"signals": 0, "filled": 0, "wins": 0, "net_gp": 0})
    rec["signals"] = int(rec.get("signals", 0)) + 1
    if outcome != "UNFILLED":
        rec["filled"] = int(rec.get("filled", 0)) + 1
    if outcome in ("WIN", "EXPIRED_WIN"):
        rec["wins"] = int(rec.get("wins", 0)) + 1
    rec["net_gp"] = int(rec.get("net_gp", 0)) + int(net_gp)


def get_cst_window_status(heatmap: Dict[str, Any], now_ts: int, tier: Optional[str] = None) -> Tuple[str, float, str, List[str]]:
    """Return (badge_text, activity_multiplier, current_block, top_2_peak_blocks)."""
    ensure_heatmap_2h_blocks(heatmap)
    dt_cst = datetime.fromtimestamp(now_ts, tz=timezone.utc).astimezone(CST_TZ)
    curr_blk = cst_2h_block(dt_cst.hour)
    totals = {b: 0 for b in CST_2H_BLOCKS}
    tiers = [tier] if (tier and tier in heatmap) else list(heatmap.keys())
    for t in tiers:
        b2 = heatmap.get(t, {}).get("block_2h_cst", {})
        for b in CST_2H_BLOCKS:
            totals[b] += int(b2.get(b, 0))
    grand = sum(totals.values())
    active_blocks = [v for v in totals.values() if v > 0]
    if grand < 60 or len(active_blocks) < 4:
        return ("⏱️ CALIBRATING", 1.0, curr_blk, [])
    avg_blk = grand / 12.0
    mult = totals[curr_blk] / max(1.0, avg_blk)
    ranked = sorted(CST_2H_BLOCKS, key=lambda b: totals[b], reverse=True)
    top2 = [b for b in ranked[:2] if totals[b] > 0]
    if mult >= 1.25:
        badge = "🔥 PEAK WINDOW"
    elif mult <= 0.75:
        badge = "🌙 SLOW WINDOW"
    else:
        badge = "⚖️ NORMAL WINDOW"
    return (badge, round(mult, 2), curr_blk, top2)


def update_paper_trades(
    pending: List[Dict[str, Any]],
    new_closed: List[Dict[str, Any]],
    snapshots_by_id: Dict[int, Dict[str, Any]],
    state: Dict[str, Any],
    now_ts: int,
    heatmap: Optional[Dict[str, Any]] = None,
) -> List[Dict[str, Any]]:
    """Evaluates active paper trades against fresh prints and opens new simulated trades."""
    kept: List[Dict[str, Any]] = []
    open_keys = set()
    last_closed_ts: Dict[str, int] = state.setdefault("last_closed_ts", {})
    now_iso = datetime.fromtimestamp(now_ts, tz=timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    now_cst_blk = cst_2h_block(datetime.fromtimestamp(now_ts, tz=timezone.utc).astimezone(CST_TZ).hour)
    cooldown_sec = int(POST_CLOSE_COOLDOWN_H * 3600)

    def _close_trade(row: Dict[str, Any], tr: Dict[str, Any]) -> None:
        new_closed.append(row)
        last_closed_ts[f"{row['lane']}:{row['item_id']}"] = now_ts
        if heatmap is not None:
            eblk = str(tr.get("entry_block_2h") or cst_2h_block(
                datetime.fromtimestamp(int(tr.get("created_ts", now_ts)), tz=timezone.utc).astimezone(CST_TZ).hour
            ))
            record_heatmap_fill_outcome(heatmap, str(row["tier"]), eblk, str(row["outcome"]), int(row["net_gp"]))

    for trade in pending:
        iid = int(trade["item_id"])
        snap = snapshots_by_id.get(iid)
        lane = trade["lane"]
        status = trade["status"]
        created_ts = int(trade["created_ts"])
        max_hold_h = float(trade["max_hold_h"])
        bid = int(trade["bid"])
        target_sell = int(trade["target_sell"])
        age_h = (now_ts - created_ts) / 3600.0

        if snap is not None:
            hi = snap["ib"]
            hi_t = snap["ib_time"] or 0
            lo = snap["is"]
            lo_t = snap["is_time"] or 0

            # Step 1: Buy fill check (requires a fresh IS print <= bid after creation)
            if status == "PENDING_BUY":
                if lo > 0 and lo_t > created_ts and lo <= bid:
                    trade["status"] = "HOLDING"
                    trade["fill_buy_ts"] = lo_t
                    trade["fill_buy_price"] = bid
                    status = "HOLDING"
                elif age_h >= max_hold_h:
                    _close_trade({
                        "closed_utc": now_iso,
                        "lane": lane,
                        "tier": trade["tier"],
                        "item_id": iid,
                        "name": trade["name"],
                        "outcome": "UNFILLED",
                        "bid": bid,
                        "target_sell": target_sell,
                        "fill_buy": "",
                        "fill_sell": "",
                        "tax_gp": 0,
                        "net_gp": 0,
                        "roi_pct": 0.0,
                        "hold_h": round(age_h, 2),
                    }, trade)
                    continue

            # Step 2: Sell fill check (requires a fresh IB print >= target_sell after buy fill)
            if status == "HOLDING":
                buy_ts = int(trade.get("fill_buy_ts") or created_ts)
                buy_price = int(trade.get("fill_buy_price") or bid)
                hold_h = (now_ts - buy_ts) / 3600.0
                if hi > 0 and hi_t > buy_ts and hi >= target_sell:
                    tax, net_gp, roi_pct = net_flip(buy_price, target_sell)
                    _close_trade({
                        "closed_utc": now_iso,
                        "lane": lane,
                        "tier": trade["tier"],
                        "item_id": iid,
                        "name": trade["name"],
                        "outcome": "WIN" if net_gp > 0 else "LOSS",
                        "bid": bid,
                        "target_sell": target_sell,
                        "fill_buy": buy_price,
                        "fill_sell": target_sell,
                        "tax_gp": tax,
                        "net_gp": net_gp,
                        "roi_pct": round(roi_pct, 2),
                        "hold_h": round(max(0.05, hold_h), 2),
                    }, trade)
                    continue
                elif hold_h >= max_hold_h:
                    # Mark-to-market exit at live IS (or IB if IS missing)
                    mtm_sell = lo if lo > 0 else hi
                    if mtm_sell > 0:
                        tax, net_gp, roi_pct = net_flip(buy_price, mtm_sell)
                    else:
                        tax, net_gp, roi_pct = 0, 0, 0.0
                    _close_trade({
                        "closed_utc": now_iso,
                        "lane": lane,
                        "tier": trade["tier"],
                        "item_id": iid,
                        "name": trade["name"],
                        "outcome": "EXPIRED_WIN" if net_gp > 0 else "EXPIRED_LOSS",
                        "bid": bid,
                        "target_sell": target_sell,
                        "fill_buy": buy_price,
                        "fill_sell": mtm_sell,
                        "tax_gp": tax,
                        "net_gp": net_gp,
                        "roi_pct": round(roi_pct, 2),
                        "hold_h": round(max(0.05, hold_h), 2),
                    }, trade)
                    continue

        kept.append(trade)
        open_keys.add((lane, iid))

    # Open new simulated trades where rules fire and no active trade exists for (lane, item)
    price_hist: Dict[str, List[int]] = state.get("price_history", {})

    for iid, snap in snapshots_by_id.items():
        tier = snap["tier"]
        name = snap["name"]
        ib = snap["ib"]
        is_p = snap["is"]
        if ib <= 0 or is_p <= 0 or ib <= is_p:
            continue

        def _cooled_down(ln: str) -> bool:
            return (now_ts - int(last_closed_ts.get(f"{ln}:{iid}", 0))) >= cooldown_sec

        # Lane 1: RARE_SPREAD_SCALP (wide live spread after 2% GE tax)
        if tier in ("APEX_RARE", "MID_RARE", "SEASONAL_RARE"):
            key = ("RARE_SPREAD_SCALP", iid)
            if key not in open_keys and _cooled_down("RARE_SPREAD_SCALP"):
                bid = is_p + 1
                target = max(bid + 1, ib - 1)
                _, net_gp, roi_pct = net_flip(bid, target)
                min_net = MIN_SCALP_NET_LOW if tier == "SEASONAL_RARE" else MIN_SCALP_NET_HIGH
                if roi_pct >= MIN_SCALP_ROI_PCT and net_gp >= min_net:
                    kept.append({
                        "lane": "RARE_SPREAD_SCALP",
                        "tier": tier,
                        "item_id": iid,
                        "name": name,
                        "status": "PENDING_BUY",
                        "created_ts": now_ts,
                        "created_utc": now_iso,
                        "entry_block_2h": now_cst_blk,
                        "bid": bid,
                        "target_sell": target,
                        "max_hold_h": SCALP_MAX_HOLD_H,
                    })
                    open_keys.add(key)

        # Lane 2: DYE_MOMENTUM (dedicated lane for dyes)
        if tier == "DYE":
            key = ("DYE_MOMENTUM", iid)
            if key not in open_keys and _cooled_down("DYE_MOMENTUM"):
                bid = is_p + 1
                target = max(bid + 1, ib - 1)
                _, net_gp, roi_pct = net_flip(bid, target)
                if roi_pct >= 1.5 and net_gp >= MIN_SCALP_NET_LOW:
                    kept.append({
                        "lane": "DYE_MOMENTUM",
                        "tier": tier,
                        "item_id": iid,
                        "name": name,
                        "status": "PENDING_BUY",
                        "created_ts": now_ts,
                        "created_utc": now_iso,
                        "entry_block_2h": now_cst_blk,
                        "bid": bid,
                        "target_sell": target,
                        "max_hold_h": DYE_MAX_HOLD_H,
                    })
                    open_keys.add(key)

        # Lane 3: RARE_DIP_SWING (patient dip entry vs rolling observed median)
        hist = price_hist.get(str(iid), [])
        if len(hist) >= 6:
            med = median(hist)
            if med and med > 0:
                disc_pct = ((med - is_p) / med) * 100.0
                key = ("RARE_DIP_SWING", iid)
                if key not in open_keys and _cooled_down("RARE_DIP_SWING") and disc_pct >= DIP_DISCOUNT_PCT:
                    bid = is_p + 1
                    target = int(round(max(ib, med)))
                    _, net_gp, roi_pct = net_flip(bid, target)
                    if roi_pct >= 3.0 and net_gp >= MIN_SCALP_NET_LOW:
                        kept.append({
                            "lane": "RARE_DIP_SWING",
                            "tier": tier,
                            "item_id": iid,
                            "name": name,
                            "status": "PENDING_BUY",
                            "created_ts": now_ts,
                            "created_utc": now_iso,
                            "entry_block_2h": now_cst_blk,
                            "bid": bid,
                            "target_sell": target,
                            "max_hold_h": DIP_MAX_HOLD_H,
                        })
                        open_keys.add(key)

    return kept


def build_scorecard(closed_rows: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    buckets: Dict[Tuple[str, str], Dict[str, Any]] = {}
    for r in closed_rows:
        lane = str(r.get("lane", ""))
        tier = str(r.get("tier", ""))
        outcome = str(r.get("outcome", ""))
        k = (lane, tier)
        b = buckets.setdefault(
            k,
            {
                "total": 0,
                "filled": 0,
                "wins": 0,
                "net_gp_sum": 0,
                "roi_sum": 0.0,
                "hold_h_sum": 0.0,
            },
        )
        b["total"] += 1
        if outcome != "UNFILLED":
            b["filled"] += 1
            if outcome in ("WIN", "EXPIRED_WIN"):
                b["wins"] += 1
            b["net_gp_sum"] += int(float(r.get("net_gp") or 0))
            b["roi_sum"] += float(r.get("roi_pct") or 0.0)
            b["hold_h_sum"] += float(r.get("hold_h") or 0.0)

    out: List[Dict[str, Any]] = []
    for (lane, tier), b in sorted(buckets.items()):
        filled = b["filled"]
        fill_rate = (filled / b["total"] * 100.0) if b["total"] else 0.0
        win_rate = (b["wins"] / filled * 100.0) if filled else 0.0
        avg_net = (b["net_gp_sum"] / filled) if filled else 0.0
        avg_roi = (b["roi_sum"] / filled) if filled else 0.0
        gp_slot_hr = (b["net_gp_sum"] / b["hold_h_sum"]) if b["hold_h_sum"] > 0 else 0.0
        out.append({
            "lane": lane,
            "tier": tier,
            "total_signals": b["total"],
            "filled_trades": filled,
            "fill_rate_pct": round(fill_rate, 1),
            "win_rate_pct": round(win_rate, 1),
            "total_net_gp": int(b["net_gp_sum"]),
            "avg_net_gp": int(round(avg_net)),
            "avg_roi_pct": round(avg_roi, 2),
            "gp_per_slot_hr": int(round(gp_slot_hr)),
        })
    out.sort(key=lambda x: x["gp_per_slot_hr"], reverse=True)
    return out


# ---------------------------------------------------------------------------
# Discord Self-Replacing Compact Card
# ---------------------------------------------------------------------------

def build_discord_embed(
    snapshots: List[Dict[str, Any]],
    pending: List[Dict[str, Any]],
    scorecard: List[Dict[str, Any]],
    total_prints: int,
    now_ts: int,
    heatmap: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    dt_cst = datetime.fromtimestamp(now_ts, tz=timezone.utc).astimezone(CST_TZ)
    stamp = dt_cst.strftime("%b %d · %I:%M %p %Z")
    win_badge, win_mult, curr_blk, top2 = get_cst_window_status(heatmap or empty_heatmap(), now_ts)
    peak_str = f" · Peak CST: `{', '.join(top2)}`" if top2 else ""
    win_line = f"{win_badge} (`{curr_blk} CST` · `{win_mult:.2f}x` avg{peak_str})"

    # Affordable Now (<= AFFORDABLE_CAP_GP): SEASONAL_RARE + DYE with positive net spread
    affordable = [
        s for s in snapshots
        if s["is"] > 0 and s["ib"] > s["is"] and s["is"] <= AFFORDABLE_CAP_GP and s["net_gp"] > 0
    ]
    affordable.sort(key=lambda x: x["net_gp"], reverse=True)
    aff_lines = []
    for s in affordable[:6]:
        tag = "🧪" if s["tier"] == "DYE" else "🎃"
        aff_lines.append(
            f"{tag} **{s['name']}** — IS `{fmt_gp(s['is'])}` → IB `{fmt_gp(s['ib'])}` "
            f"(**+{fmt_gp(s['net_gp'])}** / `{s['roi_pct']:.1f}%` · v1h `{s['h1_vol']}`)"
        )
    if not aff_lines:
        aff_lines = ["No positive post-tax spreads under 2.00B right now."]

    # Mid & Apex Watch (> 2.00B or APEX/MID_RARE)
    big_boys = [
        s for s in snapshots
        if s["tier"] in ("APEX_RARE", "MID_RARE") or (s["tier"] == "DYE" and s["is"] > AFFORDABLE_CAP_GP)
    ]
    big_boys.sort(key=lambda x: (x["net_gp"] if x["net_gp"] > 0 else -1), reverse=True)
    big_lines = []
    for s in big_boys[:6]:
        tag = "👑" if s["tier"] == "APEX_RARE" else ("🧪" if s["tier"] == "DYE" else "🎭")
        spread_str = (
            f"**+{fmt_gp(s['net_gp'])}** / `{s['roi_pct']:.1f}%`"
            if s["net_gp"] > 0
            else f"`{fmt_gp(s['net_gp'])}` (inv/tight)"
        )
        big_lines.append(
            f"{tag} **{s['name']}** — IS `{fmt_gp(s['is'])}` → IB `{fmt_gp(s['ib'])}` "
            f"({spread_str} · age `{fmt_age(s['ib_time'], now_ts)}`)"
        )

    # Paper-Trade Scorecard
    filled_tot = sum(r["filled_trades"] for r in scorecard)
    wins_tot = sum(int(round(r["filled_trades"] * r["win_rate_pct"] / 100.0)) for r in scorecard)
    wr_str = f"{(wins_tot / filled_tot * 100.0):.1f}% ({wins_tot}/{filled_tot})" if filled_tot else "warming up"
    lab_lines = [
        f"• Prints logged: **`{total_prints:,}`** | Active paper trades: **`{len(pending)}`** | Closed WR: **`{wr_str}`**"
    ]
    for r in scorecard[:3]:
        if r["filled_trades"] > 0:
            lab_lines.append(
                f"• `{r['lane']}` ({r['tier']}): **`{fmt_gp(r['gp_per_slot_hr'])}/hr`** | "
                f"WR `{r['win_rate_pct']:.0f}%` | Fill `{r['fill_rate_pct']:.0f}%` (`n={r['total_signals']}`)"
            )

    return {
        "title": f"👑 RS3 Rares & Dyes Lab — {stamp}",
        "color": 0xD4AF37,
        "description": (
            f"{win_line}\n"
            f"Silent learning across **{len(TRACKED_ITEMS)} verified items** "
            f"(OG Partyhats, H'ween/Pumpkin/Santa masks, Seasons, & Dyes). "
            f"All spreads are net of **2% RS3 GE tax**."
        ),
        "fields": [
            {
                "name": f"💸 Affordable Now (≤ {fmt_gp(AFFORDABLE_CAP_GP)}) — Top Net Spreads",
                "value": "\n".join(aff_lines)[:1024],
                "inline": False,
            },
            {
                "name": "🏛️ Mid / Apex Rares & High-Tier Dyes",
                "value": "\n".join(big_lines)[:1024],
                "inline": False,
            },
            {
                "name": "🧠 Quant Lab Paper-Trade Status",
                "value": "\n".join(lab_lines)[:1024],
                "inline": False,
            },
        ],
        "footer": {"text": f"RS3 Rares Lab v{VERSION} · Single self-replacing card"},
    }


def upsert_sticky_discord(embed: Dict[str, Any], state: Dict[str, Any], session: requests.Session) -> None:
    webhook = os.environ.get("RARES_DISCORD_WEBHOOK", "").strip()
    if not webhook:
        print("[discord] RARES_DISCORD_WEBHOOK not set; skipping Discord post (silent mode).")
        return

    payload = {"embeds": [embed], "flags": 4096}  # silent notification flag
    payload_hash = hashlib.md5(json.dumps(embed, sort_keys=True).encode("utf-8")).hexdigest()
    msg_id = state.get("discord_message_id")
    prev_hash = state.get("discord_payload_hash")

    # If unchanged and we have an existing message, skip churn (no spam)
    if msg_id and prev_hash == payload_hash:
        print(f"[discord] Card unchanged (id={msg_id}); no edit needed.")
        return

    # Try PATCH existing message in place first (true self-replacing single message)
    if msg_id:
        patch_url = f"{webhook}/messages/{msg_id}"
        try:
            r = session.patch(patch_url, json={"embeds": [embed]}, timeout=20)
            if r.status_code in (200, 204):
                state["discord_payload_hash"] = payload_hash
                print(f"[discord] Patched sticky card in place (id={msg_id}).")
                return
            print(f"[discord] PATCH returned {r.status_code}; posting fresh sticky card.")
        except Exception as exc:
            print(f"[discord] PATCH failed ({exc}); posting fresh sticky card.")

    # POST fresh message with ?wait=true so we capture its message_id
    post_url = f"{webhook}?wait=true"
    r = session.post(post_url, json=payload, timeout=20)
    if r.status_code in (200, 201):
        new_id = r.json().get("id")
        if new_id:
            state["discord_message_id"] = str(new_id)
            state["discord_payload_hash"] = payload_hash
            print(f"[discord] Posted new sticky card (id={new_id}).")
    else:
        print(f"[discord] POST failed: {r.status_code} {r.text[:200]}")


# ---------------------------------------------------------------------------
# Main Runner
# ---------------------------------------------------------------------------

def main() -> int:
    dry_run = "--dry-run" in sys.argv
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    now_ts = int(time.time())
    now_iso = datetime.fromtimestamp(now_ts, tz=timezone.utc).strftime("%Y-%m-%d %H:%M UTC")

    session = requests.Session()
    session.headers.update({"User-Agent": USER_AGENT})

    print(f"[rares-lab v{VERSION}] Fetching RS3 Wiki v2 API at {now_iso} ...")
    latest_data = fetch_endpoint("latest", session)
    h1_data = fetch_endpoint("1h", session)
    h24_data = fetch_endpoint("24h", session)

    state_path = DATA_DIR / "rares_state.json"
    heatmap_path = DATA_DIR / "rares_hour_heatmap.json"
    prints_path = DATA_DIR / "rares_prints.csv"
    snaps_path = DATA_DIR / "rares_snapshots.csv"
    pending_path = DATA_DIR / "rares_pending_trades.json"
    closed_path = DATA_DIR / "rares_closed_trades.csv"
    scorecard_path = DATA_DIR / "rares_scorecard.csv"

    state = load_json(state_path, {"last_seen": {}, "price_history": {}, "total_prints": 0})
    heatmap = load_json(heatmap_path, empty_heatmap())
    pending = load_json(pending_path, [])

    last_seen: Dict[str, Dict[str, int]] = state.setdefault("last_seen", {})
    price_history: Dict[str, List[int]] = state.setdefault("price_history", {})

    new_prints: List[Dict[str, Any]] = []
    snapshots: List[Dict[str, Any]] = []
    snapshots_by_id: Dict[int, Dict[str, Any]] = {}

    for iid, (name, tier, limit_4h) in TRACKED_ITEMS.items():
        sid = str(iid)
        p = latest_data.get(sid, {}) or {}
        h1 = h1_data.get(sid, {}) or {}
        h24 = h24_data.get(sid, {}) or {}

        ib = int(p.get("high") or 0)
        ib_t = int(p.get("highTime") or 0)
        is_p = int(p.get("low") or 0)
        is_t = int(p.get("lowTime") or 0)

        h1_vol = int((h1.get("highPriceVolume") or 0) + (h1.get("lowPriceVolume") or 0))
        h24_vol = int((h24.get("highPriceVolume") or 0) + (h24.get("lowPriceVolume") or 0))

        tax, net_gp, roi_pct = net_flip(is_p, ib) if (ib > 0 and is_p > 0) else (0, 0, 0.0)
        spread_gp = (ib - is_p) if (ib > 0 and is_p > 0) else 0
        spread_pct = (spread_gp / is_p * 100.0) if is_p > 0 else 0.0

        # Detect new discrete trade prints
        seen = last_seen.setdefault(sid, {"highTime": 0, "lowTime": 0})
        if ib > 0 and ib_t > int(seen.get("highTime", 0)):
            dt_cst = datetime.fromtimestamp(ib_t, tz=timezone.utc).astimezone(CST_TZ)
            new_prints.append({
                "ts_utc": datetime.fromtimestamp(ib_t, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
                "ts_epoch": ib_t,
                "cst_hour": dt_cst.hour,
                "dow": dt_cst.strftime("%a"),
                "item_id": iid,
                "name": name,
                "tier": tier,
                "side": "IB",
                "price": ib,
                "spread_gp": spread_gp,
                "spread_pct": round(spread_pct, 2),
                "h1_vol": h1_vol,
            })
            record_heatmap_hit(heatmap, tier, ib_t)
            seen["highTime"] = ib_t
            hist = price_history.setdefault(sid, [])
            hist.append(ib)
            if len(hist) > MAX_HISTORY_PER_ITEM:
                price_history[sid] = hist[-MAX_HISTORY_PER_ITEM:]

        if is_p > 0 and is_t > int(seen.get("lowTime", 0)):
            dt_cst = datetime.fromtimestamp(is_t, tz=timezone.utc).astimezone(CST_TZ)
            new_prints.append({
                "ts_utc": datetime.fromtimestamp(is_t, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
                "ts_epoch": is_t,
                "cst_hour": dt_cst.hour,
                "dow": dt_cst.strftime("%a"),
                "item_id": iid,
                "name": name,
                "tier": tier,
                "side": "IS",
                "price": is_p,
                "spread_gp": spread_gp,
                "spread_pct": round(spread_pct, 2),
                "h1_vol": h1_vol,
            })
            record_heatmap_hit(heatmap, tier, is_t)
            seen["lowTime"] = is_t
            hist = price_history.setdefault(sid, [])
            hist.append(is_p)
            if len(hist) > MAX_HISTORY_PER_ITEM:
                price_history[sid] = hist[-MAX_HISTORY_PER_ITEM:]

        snap = {
            "updated_utc": now_iso,
            "item_id": iid,
            "name": name,
            "tier": tier,
            "limit_4h": limit_4h,
            "ib": ib,
            "ib_time": ib_t,
            "ib_age": fmt_age(ib_t, now_ts),
            "is": is_p,
            "is_time": is_t,
            "is_age": fmt_age(is_t, now_ts),
            "spread_gp": spread_gp,
            "tax_gp": tax,
            "net_gp": net_gp,
            "roi_pct": round(roi_pct, 2),
            "h1_vol": h1_vol,
            "h24_vol": h24_vol,
        }
        snapshots.append(snap)
        snapshots_by_id[iid] = snap

    # Paper-trade updates
    new_closed: List[Dict[str, Any]] = []
    ensure_heatmap_2h_blocks(heatmap)
    pending_next = update_paper_trades(pending, new_closed, snapshots_by_id, state, now_ts, heatmap=heatmap)
    all_closed = read_csv_rows(closed_path) + new_closed
    scorecard = build_scorecard(all_closed)

    state["total_prints"] = int(state.get("total_prints", 0)) + len(new_prints)

    print(
        f"[rares-lab] Items={len(snapshots)} | NewPrints={len(new_prints)} "
        f"(Total={state['total_prints']}) | Pending={len(pending_next)} | NewClosed={len(new_closed)}"
    )

    if dry_run:
        embed = build_discord_embed(snapshots, pending_next, scorecard, state["total_prints"], now_ts, heatmap=heatmap)
        print(json.dumps(embed, indent=2))
        return 0

    # Persist all outputs
    append_csv_rows(
        prints_path,
        ["ts_utc", "ts_epoch", "cst_hour", "dow", "item_id", "name", "tier", "side", "price", "spread_gp", "spread_pct", "h1_vol"],
        new_prints,
    )
    write_csv_rows(
        snaps_path,
        ["updated_utc", "item_id", "name", "tier", "limit_4h", "ib", "ib_time", "ib_age", "is", "is_time", "is_age", "spread_gp", "tax_gp", "net_gp", "roi_pct", "h1_vol", "h24_vol"],
        sorted(snapshots, key=lambda x: (x["tier"], -x["net_gp"])),
    )
    append_csv_rows(
        closed_path,
        ["closed_utc", "lane", "tier", "item_id", "name", "outcome", "bid", "target_sell", "fill_buy", "fill_sell", "tax_gp", "net_gp", "roi_pct", "hold_h"],
        new_closed,
    )
    write_csv_rows(
        scorecard_path,
        ["lane", "tier", "total_signals", "filled_trades", "fill_rate_pct", "win_rate_pct", "total_net_gp", "avg_net_gp", "avg_roi_pct", "gp_per_slot_hr"],
        scorecard,
    )
    save_json(heatmap_path, heatmap)
    save_json(pending_path, pending_next)

    embed = build_discord_embed(snapshots, pending_next, scorecard, state["total_prints"], now_ts, heatmap=heatmap)
    upsert_sticky_discord(embed, state, session)
    save_json(state_path, state)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
