#!/usr/bin/env python3
"""
RS3 Whole-Game Timing Matrix Lab (v1.0.1)
=========================================
Hourly collector and detrended intraday/day-of-week timing analyzer covering
ALL ~5,000 tradeable RuneScape 3 items via RS3 Wiki Prices API v2.

Tracks:
  - Track A (ARB_STAPLE): Recurring ARB inputs (GWD1/Torva pieces, contracts,
    flasks, potions, Godsword hilts/blades, Onyx, energy, scales, bars) to
    identify exact off-peak CST hours for cheaper pre-buying.
  - Track B (BULK_RHYTHM): High-limit consumables & skilling supplies (P2P+F2P)
    with repeatable 24h CST waves (buy @ trough Low, sell @ peak High).
  - Track C (HIGH_TICKET): 50M+ gear/rares/dyes/tokens aggregated into 4-hour
    CST blocks + 7-day-of-week profiles for timed lowball sniping.

Anti-Fluke Protections:
  1. Side-specific IS (avgLowPrice) vs IB (avgHighPrice) — never midpoint.
  2. Same-day median detrending — isolates pure intraday rhythm from macro drift.
  3. Trimmed medians — ignores single whale dumps / Monday update spikes.
  4. Dual-side volume gating — verifies real liquidity at BOTH buy & sell hours.
  5. 7d/30d Trend Guard — flags falling knives (<-8% drift).
  6. Confidence maturity badges — HIGH (14d+), BUILDING (5-13d), WARMING (<5d).
  7. Guarantee-weighted ranking — (hit_rate^2) * est_net_gp_per_4h_limit.

Outputs:
  - data/timing_history.json.gz       (compact 30-day rolling hourly archive)
  - data/timing_matrix_latest.json    (consumed locally by engine.py & item_check)
  - data/timing_matrix.csv            (Top 250 plays for Google Sheets IMPORTDATA)
"""

from __future__ import annotations

import argparse
import csv
import gzip
import json
import math
import statistics
import sys
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple
from zoneinfo import ZoneInfo

VERSION = "1.0.1"
WIKI_BASE = "https://prices.runescape.wiki/api/v2/rs"
USER_AGENT = "RS3-GE-Timing-Lab/1.0.0 (MarcusAnthonyRS3; GitHubActions)"
CST_TZ = ZoneInfo("America/Chicago")

ROOT_DIR = Path(__file__).resolve().parent
DATA_DIR = ROOT_DIR / "data"
HISTORY_GZ_PATH = DATA_DIR / "timing_history.json.gz"
MAPPING_CACHE_PATH = DATA_DIR / "timing_mapping_cache.json"
MATRIX_JSON_PATH = DATA_DIR / "timing_matrix_latest.json"
MATRIX_CSV_PATH = DATA_DIR / "timing_matrix.csv"

BOND_ITEM_ID = 29492
ROLLING_MAX_HOURS = 30 * 24  # 720 hours (30 days)
HIGH_TICKET_THRESHOLD_GP = 50_000_000

# Recurring ARB staples tracked automatically in Track A (case-insensitive names)
ARB_STAPLE_NAMES = {
    # GWD1 set pieces
    "armadyl helmet", "armadyl chestplate", "armadyl chainskirt",
    "armadyl gloves", "armadyl boots", "armadyl buckler",
    "bandos helmet", "bandos chestplate", "bandos tassets",
    "bandos gloves", "bandos boots", "bandos warshield",
    "hood of subjugation", "garb of subjugation", "gown of subjugation",
    "gloves of subjugation", "boots of subjugation", "ward of subjugation",
    # Torva set pieces
    "torva full helm", "torva platebody", "torva platelegs",
    "torva gloves", "torva boots",
    # Godswords
    "zamorak hilt", "armadyl hilt", "saradomin hilt", "bandos hilt",
    "godsword blade", "godsword shard 1", "godsword shard 2", "godsword shard 3",
    # Summoning contracts / pouches / scrolls
    "binding contract (kal'gerion demon)", "binding contract (ripper demon)",
    "binding contract (blood reaver)", "binding contract (hellhound)",
    "kal'gerion demon scroll (crit-i-kal)", "ripper demon scroll (death from above)",
    "blood reaver scroll (blood siphon)", "pack yak pouch",
    # Potion flasks & high-turnover decant/craft staples
    "potion flask", "crystal flask", "vial of water",
    "super ranging potion (3)", "super magic potion (3)",
    "super defence (3)", "super strength (3)", "super attack (3)",
    "saradomin brew (3)", "super restore (3)", "prayer potion (3)",
    "prayer renewal (3)", "super prayer renewal potion (3)",
    "spiritual prayer potion (3)", "vulnerability bomb",
    "soul rune", "chaos rune", "dwarf weed", "bottled dinosaur roar",
    # Assembly & crafting staples
    "onyx", "hydrix", "alchemical onyx", "alchemical hydrix",
    "ancient scale", "draconic energy", "tectonic energy", "malevolent energy",
    "stone of binding", "glorious bar", "dormant anima core body",
    "dormant anima core legs", "dormant anima core helm",
    "crest of seren", "crest of zaros", "crest of zamorak", "crest of sliske",
    "vital spark", "divine charge", "empty divine charge",
    "airut bones", "frost dragon bones", "dinosaur bones",
}

DOW_LABELS = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]
BLOCK_4H_LABELS = [
    "00-04", "04-08", "08-12", "12-16", "16-20", "20-24"
]


# =============================================================================
# UTILITIES
# =============================================================================

def rs3_ge_tax(sell_price: int, item_id: int = 0) -> int:
    """Exact RS3 2% GE tax (items < 50 GP and Bonds are exempt)."""
    if sell_price < 50 or item_id == BOND_ITEM_ID:
        return 0
    return int(math.floor(sell_price * 0.02))


def effective_buy_limit(limit: int) -> int:
    """Apply user's limit - 2 headroom rule for limits >= 10."""
    if limit <= 0:
        return 1
    return max(1, limit - 2) if limit >= 10 else limit


def trimmed_median(values: List[float], trim_frac: float = 0.15) -> float:
    """Outlier-resistant median (drops top/bottom tails when n >= 7)."""
    if not values:
        return 0.0
    s = sorted(values)
    n = len(s)
    if n >= 7:
        k = max(1, int(n * trim_frac))
        if n - 2 * k >= 3:
            s = s[k : n - k]
    return float(statistics.median(s))


def fmt_hr_cst(hr: int) -> str:
    """Format 0..23 hour in clean 12h CST label (e.g. '2 AM', '4 PM')."""
    hr = int(hr) % 24
    if hr == 0:
        return "12 AM"
    if hr < 12:
        return f"{hr} AM"
    if hr == 12:
        return "12 PM"
    return f"{hr - 12} PM"


def fmt_gp(val: float) -> str:
    a = abs(val)
    sign = "-" if val < 0 else ""
    if a >= 1_000_000_000:
        return f"{sign}{a / 1_000_000_000:.2f}B"
    if a >= 1_000_000:
        return f"{sign}{a / 1_000_000:.2f}M"
    if a >= 1_000:
        return f"{sign}{a / 1_000:.1f}k"
    return f"{sign}{int(round(a))}"


def http_get_json(url: str, timeout: int = 20) -> Optional[Any]:
    req = urllib.request.Request(
        url,
        headers={
            "User-Agent": USER_AGENT,
            "Accept": "application/json",
        },
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except Exception:
        return None


# =============================================================================
# DATA LOADING & ARCHIVE PERSISTENCE
# =============================================================================

def load_mapping(now_ts: int) -> Dict[int, Dict[str, Any]]:
    """Fetch /mapping with 24h local cache."""
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    if MAPPING_CACHE_PATH.exists():
        try:
            cached = json.loads(MAPPING_CACHE_PATH.read_text(encoding="utf-8"))
            if now_ts - int(cached.get("fetched_ts", 0)) < 86400 and cached.get("items"):
                return {int(k): v for k, v in cached["items"].items()}
        except Exception:
            pass

    raw = http_get_json(f"{WIKI_BASE}/mapping", timeout=25)
    if not isinstance(raw, list):
        # Fall back to stale cache if available
        if MAPPING_CACHE_PATH.exists():
            try:
                cached = json.loads(MAPPING_CACHE_PATH.read_text(encoding="utf-8"))
                return {int(k): v for k, v in cached.get("items", {}).items()}
            except Exception:
                pass
        return {}

    out: Dict[int, Dict[str, Any]] = {}
    for row in raw:
        iid = row.get("id")
        if iid is None:
            continue
        iid_int = int(iid)
        out[iid_int] = {
            "id": iid_int,
            "name": str(row.get("name", "")).strip(),
            "limit": int(row.get("limit") or 0),
            "members": bool(row.get("members", True)),
        }
    try:
        MAPPING_CACHE_PATH.write_text(
            json.dumps({"fetched_ts": now_ts, "items": {str(k): v for k, v in out.items()}}),
            encoding="utf-8",
        )
    except Exception:
        pass
    return out


def load_history() -> Dict[str, Any]:
    """Load rolling 30-day gzipped hourly archive."""
    if HISTORY_GZ_PATH.exists():
        try:
            with gzip.open(HISTORY_GZ_PATH, "rt", encoding="utf-8") as f:
                data = json.load(f)
                if isinstance(data, dict) and isinstance(data.get("hours"), dict):
                    return data
        except Exception as exc:
            print(f"[WARN] Could not read existing timing history ({exc}); starting fresh.")
    return {"version": VERSION, "updated_utc": "", "hours": {}}


def save_history(history: Dict[str, Any], now_ts: int) -> None:
    """Prune >30 days and write compact gzipped archive."""
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    cutoff = (now_ts // 3600) * 3600 - (ROLLING_MAX_HOURS * 3600)
    hours = history.get("hours", {})
    pruned = {
        str(k): v for k, v in hours.items()
        if str(k).isdigit() and int(k) >= cutoff and isinstance(v, dict) and v
    }
    history["hours"] = pruned
    history["version"] = VERSION
    history["updated_utc"] = datetime.fromtimestamp(now_ts, tz=timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    with gzip.open(HISTORY_GZ_PATH, "wt", encoding="utf-8", compresslevel=6) as f:
        json.dump(history, f, separators=(",", ":"))


def compress_1h_payload(raw_1h: Dict[str, Any]) -> Tuple[int, Dict[str, List[int]]]:
    """
    Convert Wiki /1h response into (hour_epoch, {iid_str: [avgHigh, highVol, avgLow, lowVol]}).
    Drops items with zero trades in that hour to keep storage tiny.
    """
    if not isinstance(raw_1h, dict):
        return 0, {}
    ts = int(raw_1h.get("timestamp") or 0)
    data = raw_1h.get("data")
    if not isinstance(data, dict):
        data = raw_1h
    if ts <= 0:
        ts = (int(time.time()) // 3600) * 3600
    else:
        ts = (ts // 3600) * 3600

    compact: Dict[str, List[int]] = {}
    for iid_str, entry in data.items():
        if not str(iid_str).isdigit() or not isinstance(entry, dict):
            continue
        hi = int(entry.get("avgHighPrice") or 0)
        hv = int(entry.get("highPriceVolume") or 0)
        lo = int(entry.get("avgLowPrice") or 0)
        lv = int(entry.get("lowPriceVolume") or 0)
        if (hi > 0 and hv > 0) or (lo > 0 and lv > 0):
            compact[str(iid_str)] = [hi, hv, lo, lv]
    return ts, compact


# =============================================================================
# DAY-1 SMART BOOTSTRAP (PROBES /1h?timestamp= FIRST, FALLS BACK TO /timeseries)
# =============================================================================

def try_backfill_1h_history(
    history: Dict[str, Any],
    current_hr_ts: int,
    backfill_days: int = 14,
) -> int:
    """
    Probe whether RS3 Wiki v2 /1h?timestamp=<ts> serves historical hourly snapshots.
    If supported, backfills up to `backfill_days` of all ~5,000 items in ~15-30s!
    Returns number of newly added historical hours.
    """
    hours = history["hours"]
    probe_ts = current_hr_ts - 7200  # 2 hours ago
    probe_raw = http_get_json(f"{WIKI_BASE}/1h?timestamp={probe_ts}", timeout=15)
    got_ts, got_map = compress_1h_payload(probe_raw or {})
    if not got_map or abs(got_ts - probe_ts) > 1800:
        print("[INFO] Wiki /1h?timestamp= backfill not supported on this endpoint; using passive hourly collection + /timeseries bootstrap.")
        return 0

    print(f"[INFO] Wiki /1h?timestamp= backfill SUPPORTED! Fetching up to {backfill_days}d of whole-game hourly snapshots...")
    target_hours = [
        current_hr_ts - (h * 3600)
        for h in range(1, backfill_days * 24 + 1)
        if str(current_hr_ts - (h * 3600)) not in hours
    ]
    if not target_hours:
        return 0

    added = 0
    if str(got_ts) not in hours:
        hours[str(got_ts)] = got_map
        added += 1

    def _fetch_one(ts_req: int) -> Tuple[int, Dict[str, List[int]]]:
        time.sleep(0.12)
        raw = http_get_json(f"{WIKI_BASE}/1h?timestamp={ts_req}", timeout=15)
        return compress_1h_payload(raw or {})

    with ThreadPoolExecutor(max_workers=4) as pool:
        futs = {pool.submit(_fetch_one, t): t for t in target_hours if t != probe_ts}
        for fut in as_completed(futs):
            try:
                ts_got, cmap = fut.result()
                if cmap and ts_got > 0 and str(ts_got) not in hours:
                    hours[str(ts_got)] = cmap
                    added += 1
            except Exception:
                continue

    print(f"[INFO] Backfilled {added} historical whole-game hours.")
    return added


def bootstrap_via_timeseries(
    history: Dict[str, Any],
    mapping: Dict[int, Dict[str, Any]],
    latest: Dict[str, Any],
    max_items: int = 220,
) -> int:
    """
    Fallback Day-1 bootstrap when /1h?timestamp= is unavailable:
    Seeds hourly points for ARB staples + top high-ticket/active items via /timeseries.
    """
    # Probe timeseries URL template
    probe_id = 20135  # Torva full helm
    active_tmpl = None
    for tmpl in (
        f"{WIKI_BASE}/timeseries?timestep=1h&id={{iid}}",
        f"{WIKI_BASE}/timeseries?lookback=14d&id={{iid}}",
        f"{WIKI_BASE}/timeseries?lookback=7d&id={{iid}}",
    ):
        r = http_get_json(tmpl.format(iid=probe_id), timeout=12)
        pts = r.get("data") if isinstance(r, dict) else None
        if isinstance(pts, list) and len(pts) >= 24:
            active_tmpl = tmpl
            break
    if not active_tmpl:
        print("[INFO] Wiki /timeseries unavailable for Day-1 bootstrap; building passively from hourly /1h snapshots.")
        return 0

    # Pick priority item IDs: all ARB staples + top priced/liquid items
    priority_ids: List[int] = []
    seen: set = set()
    for iid, info in mapping.items():
        if iid == BOND_ITEM_ID:
            continue
        if info["name"].lower() in ARB_STAPLE_NAMES:
            priority_ids.append(iid)
            seen.add(iid)

    scored_rest: List[Tuple[int, int]] = []
    for iid, info in mapping.items():
        if iid in seen or iid == BOND_ITEM_ID:
            continue
        lr = latest.get(str(iid), {})
        hi = int(lr.get("high") or 0)
        lo = int(lr.get("low") or 0)
        lim = int(info.get("limit") or 0)
        if hi <= 0 or lo <= 0 or lim <= 0:
            continue
        cap_proxy = min(hi * effective_buy_limit(lim), 2_000_000_000)
        scored_rest.append((cap_proxy, iid))
    scored_rest.sort(reverse=True)
    for _, iid in scored_rest:
        if len(priority_ids) >= max_items:
            break
        priority_ids.append(iid)

    hours = history["hours"]
    points_added = 0

    def _fetch_ts(iid: int) -> Tuple[int, List[Dict[str, Any]]]:
        time.sleep(0.10)
        r = http_get_json(active_tmpl.format(iid=iid), timeout=12)
        pts = r.get("data") if isinstance(r, dict) else []
        return iid, pts if isinstance(pts, list) else []

    with ThreadPoolExecutor(max_workers=4) as pool:
        for fut in as_completed([pool.submit(_fetch_ts, i) for i in priority_ids]):
            try:
                iid, pts = fut.result()
                iid_s = str(iid)
                for p in pts:
                    pts_ts = int(p.get("timestamp") or 0)
                    if pts_ts <= 0:
                        continue
                    hr_key = str((pts_ts // 3600) * 3600)
                    hi = int(p.get("avgHighPrice") or 0)
                    hv = int(p.get("highPriceVolume") or 0)
                    lo = int(p.get("avgLowPrice") or 0)
                    lv = int(p.get("lowPriceVolume") or 0)
                    if (hi > 0 and hv > 0) or (lo > 0 and lv > 0):
                        bucket = hours.setdefault(hr_key, {})
                        if iid_s not in bucket:
                            bucket[iid_s] = [hi, hv, lo, lv]
                            points_added += 1
            except Exception:
                continue
    print(f"[INFO] Bootstrapped {points_added:,} hourly item-points across {len(priority_ids)} priority items via /timeseries.")
    return points_added


# =============================================================================
# DETRENDED WHOLE-GAME TIMING ANALYZER
# =============================================================================

def analyze_timing_matrix(
    history: Dict[str, Any],
    mapping: Dict[int, Dict[str, Any]],
    latest: Dict[str, Any],
    now_ts: int,
    live_1h: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """
    Build detrended 24h CST, 4h-block CST, and 7-day-of-week timing profiles
    across ALL tradeable items in the rolling 30-day hourly archive.
    """
    hours_map = history.get("hours", {})
    sorted_hr_epochs = sorted(int(k) for k in hours_map.keys() if str(k).isdigit())
    total_hours = len(sorted_hr_epochs)

    # Map each hour epoch -> (cst_date_str, cst_hour 0..23, cst_dow 0..6, cst_block4 0..5)
    hr_meta: Dict[int, Tuple[str, int, int, int]] = {}
    all_days_seen: set = set()
    for ep in sorted_hr_epochs:
        dt_cst = datetime.fromtimestamp(ep, tz=timezone.utc).astimezone(CST_TZ)
        d_str = dt_cst.strftime("%Y-%m-%d")
        all_days_seen.add(d_str)
        hr_meta[ep] = (d_str, dt_cst.hour, dt_cst.weekday(), dt_cst.hour // 4)

    global_distinct_days = len(all_days_seen)

    # Re-index by item_id -> list of (ep, date_str, hr, dow, blk4, hi, hv, lo, lv)
    per_item_obs: Dict[int, List[Tuple[int, str, int, int, int, int, int, int, int]]] = {}
    for ep in sorted_hr_epochs:
        d_str, hr, dow, blk4 = hr_meta[ep]
        snap = hours_map.get(str(ep), {})
        if not isinstance(snap, dict):
            continue
        for iid_s, vals in snap.items():
            if not isinstance(vals, list) or len(vals) < 4:
                continue
            iid = int(iid_s)
            if iid == BOND_ITEM_ID or iid not in mapping:
                continue
            hi, hv, lo, lv = int(vals[0]), int(vals[1]), int(vals[2]), int(vals[3])
            per_item_obs.setdefault(iid, []).append((ep, d_str, hr, dow, blk4, hi, hv, lo, lv))

    all_plays: List[Dict[str, Any]] = []
    by_id_compact: Dict[str, Dict[str, Any]] = {}

    for iid, obs in per_item_obs.items():
        info = mapping.get(iid)
        if not info:
            continue
        name = info["name"]
        limit = int(info.get("limit") or 0)
        is_f2p = not bool(info.get("members", True))
        if not name or limit <= 0:
            continue

        # Group observations by CST calendar day for same-day median detrending
        day_lows: Dict[str, List[int]] = {}
        day_highs: Dict[str, List[int]] = {}
        for ep, d_str, hr, dow, blk4, hi, hv, lo, lv in obs:
            if lo > 0 and lv > 0:
                day_lows.setdefault(d_str, []).append(lo)
            if hi > 0 and hv > 0:
                day_highs.setdefault(d_str, []).append(hi)

        item_days = set(day_lows.keys()) | set(day_highs.keys())
        n_days = len(item_days)
        if n_days < 2:
            continue

        # Compute daily medians
        day_med_low = {d: float(statistics.median(vs)) for d, vs in day_lows.items() if vs}
        day_med_high = {d: float(statistics.median(vs)) for d, vs in day_highs.items() if vs}
        all_med_prices = list(day_med_high.values()) or list(day_med_low.values())
        if not all_med_prices:
            continue
        ref_price = float(statistics.median(all_med_prices))
        if ref_price < 20:
            continue

        # Live latest prices (for realistic current GP sizing & inverted-book check)
        lr = latest.get(str(iid), {}) if isinstance(latest, dict) else {}
        live_hi = int(lr.get("high") or 0)
        live_lo = int(lr.get("low") or 0)
        if live_hi > 0 and live_lo > 0 and live_lo > live_hi:
            # Inverted live order book (IS > IB) — skip to avoid phantom spreads
            continue
        base_hi = float(live_hi) if live_hi > 0 else float(statistics.median(day_med_high.values())) if day_med_high else ref_price
        base_lo = float(live_lo) if live_lo > 0 else float(statistics.median(day_med_low.values())) if day_med_low else ref_price

        is_staple = name.lower() in ARB_STAPLE_NAMES
        is_high_ticket = max(base_hi, ref_price) >= HIGH_TICKET_THRESHOLD_GP

        # v1.0.1 Trend Guard + Live 1h Order-Flow Guard:
        # Compare recent 3 days vs earlier days (-5% bulk / -8% high-ticket) AND check live 1h dumping pressure
        sorted_days = sorted(day_med_high.keys() if len(day_med_high) >= 4 else day_med_low.keys())
        trend_pct = 0.0
        is_falling_knife = False
        if len(sorted_days) >= 4:
            med_map = day_med_high if len(day_med_high) >= 4 else day_med_low
            split_idx = max(1, len(sorted_days) - 3)
            early_med = float(statistics.median([med_map[d] for d in sorted_days[:split_idx]]))
            late_med = float(statistics.median([med_map[d] for d in sorted_days[split_idx:]]))
            if early_med > 0:
                trend_pct = (late_med - early_med) / early_med
                fk_thresh = -0.08 if is_high_ticket else -0.05
                is_falling_knife = trend_pct < fk_thresh

        # Live 1h dumping check (prevents recommending active sell-offs like Rune bar / salvage)
        if isinstance(live_1h, dict):
            h1_vals = live_1h.get(str(iid))
            if isinstance(h1_vals, list) and len(h1_vals) >= 4:
                cur_hv, cur_lv = int(h1_vals[1] or 0), int(h1_vals[3] or 0)
                if (cur_lv >= 10 and cur_hv == 0) or (cur_lv >= 20 and (cur_hv / float(cur_lv)) < 0.75):
                    is_falling_knife = True

        # Day-of-week relative profile (normalized against overall item median)
        dow_rel_low: Dict[int, List[float]] = {d: [] for d in range(7)}
        dow_rel_high: Dict[int, List[float]] = {d: [] for d in range(7)}
        overall_low_med = float(statistics.median(day_med_low.values())) if day_med_low else ref_price
        overall_high_med = float(statistics.median(day_med_high.values())) if day_med_high else ref_price
        for d_str in item_days:
            dt_d = datetime.strptime(d_str, "%Y-%m-%d")
            dw = dt_d.weekday()
            if d_str in day_med_low and overall_low_med > 0:
                dow_rel_low[dw].append((day_med_low[d_str] - overall_low_med) / overall_low_med)
            if d_str in day_med_high and overall_high_med > 0:
                dow_rel_high[dw].append((day_med_high[d_str] - overall_high_med) / overall_high_med)

        best_buy_dow = ""
        best_buy_dow_pct = 0.0
        for dw, rels in dow_rel_low.items():
            if len(rels) >= 2:
                m = trimmed_median(rels)
                if not best_buy_dow or m < best_buy_dow_pct:
                    best_buy_dow = DOW_LABELS[dw]
                    best_buy_dow_pct = m

        # Bucket by 4-hour CST block for High-Ticket (>=50M), or 1-hour CST for all others
        use_4h_blocks = is_high_ticket
        n_buckets = 6 if use_4h_blocks else 24

        b_rel_low: Dict[int, List[float]] = {b: [] for b in range(n_buckets)}
        b_rel_high: Dict[int, List[float]] = {b: [] for b in range(n_buckets)}
        b_low_vols: Dict[int, List[int]] = {b: [] for b in range(n_buckets)}
        b_high_vols: Dict[int, List[int]] = {b: [] for b in range(n_buckets)}
        b_low_days: Dict[int, set] = {b: set() for b in range(n_buckets)}
        b_high_days: Dict[int, set] = {b: set() for b in range(n_buckets)}

        for ep, d_str, hr, dow, blk4, hi, hv, lo, lv in obs:
            b = blk4 if use_4h_blocks else hr
            # Only detrend days with >= 2 active hours so day median isn't trivially equal to the single observation
            if lo > 0 and lv > 0 and d_str in day_med_low and len(day_lows[d_str]) >= 2:
                dm = day_med_low[d_str]
                if dm > 0:
                    b_rel_low[b].append((lo - dm) / dm)
                    b_low_vols[b].append(lv)
                    b_low_days[b].add(d_str)
            if hi > 0 and hv > 0 and d_str in day_med_high and len(day_highs[d_str]) >= 2:
                dm = day_med_high[d_str]
                if dm > 0:
                    b_rel_high[b].append((hi - dm) / dm)
                    b_high_vols[b].append(hv)
                    b_high_days[b].add(d_str)

        min_bucket_days = 2 if n_days < 6 else (3 if n_days < 14 else 5)

        # Pick best BUY bucket (lowest detrended relative price) & best SELL bucket (highest)
        # For ARB Staples, also evaluate cheapest IB (high) bucket for instant-buy pre-buying
        buy_candidates: List[Tuple[float, int, float, int, int]] = []  # (med_rel, bucket, hit_rate, med_vol, days_cnt)
        sell_candidates: List[Tuple[float, int, float, int, int]] = []

        for b in range(n_buckets):
            # Buy side (passive IS low)
            if len(b_low_days[b]) >= min_bucket_days and b_rel_low[b]:
                med_r = trimmed_median(b_rel_low[b])
                hit_r = sum(1 for x in b_rel_low[b] if x <= -0.002) / float(len(b_rel_low[b]))
                med_v = int(round(trimmed_median([float(v) for v in b_low_vols[b]])))
                buy_candidates.append((med_r, b, hit_r, med_v, len(b_low_days[b])))
            # Sell side (passive IB high)
            if len(b_high_days[b]) >= min_bucket_days and b_rel_high[b]:
                med_r = trimmed_median(b_rel_high[b])
                hit_r = sum(1 for x in b_rel_high[b] if x >= 0.002) / float(len(b_rel_high[b]))
                med_v = int(round(trimmed_median([float(v) for v in b_high_vols[b]])))
                sell_candidates.append((med_r, b, hit_r, med_v, len(b_high_days[b])))

        if not buy_candidates or not sell_candidates:
            continue

        # Sort buy candidates by most negative dip (tie-break by hit_rate * vol)
        buy_candidates.sort(key=lambda x: (x[0], -x[2]))
        # Sort sell candidates by most positive peak
        sell_candidates.sort(key=lambda x: (-x[0], -x[2]))

        buy_dip_pct, buy_b, buy_hit, buy_med_vol, buy_days = buy_candidates[0]
        sell_peak_pct, sell_b, sell_hit, sell_med_vol, sell_days = sell_candidates[0]

        # Ensure buy bucket != sell bucket when possible
        if buy_b == sell_b and len(sell_candidates) > 1:
            sell_peak_pct, sell_b, sell_hit, sell_med_vol, sell_days = sell_candidates[1]

        # For ARB Staples, also compute cheapest IB hour (instant-buy discount vs peak IB)
        staple_ib_buy_b = buy_b
        staple_ib_disc_pct = 0.0
        staple_ib_hit = buy_hit
        if is_staple and not use_4h_blocks:
            ib_buy_cands = []
            for b in range(24):
                if len(b_high_days[b]) >= min_bucket_days and b_rel_high[b]:
                    mr = trimmed_median(b_rel_high[b])
                    hr_ib = sum(1 for x in b_rel_high[b] if x <= -0.002) / float(len(b_rel_high[b]))
                    ib_buy_cands.append((mr, b, hr_ib))
            if ib_buy_cands:
                ib_buy_cands.sort(key=lambda x: (x[0], -x[2]))
                staple_ib_disc_pct, staple_ib_buy_b, staple_ib_hit = ib_buy_cands[0]

        # v1.0.1: Clamp detrended multipliers & anchor bulk est_sell_px near live IB
        # Prevents stale/outlier historical highs (e.g. +30% above live IB on salvage)
        eff_dip = max(-0.20, min(0.0, buy_dip_pct))
        eff_peak = max(0.0, min(0.15 if is_high_ticket else 0.05, sell_peak_pct))
        est_buy_px = max(1, int(round(base_lo * (1.0 + eff_dip))))
        est_sell_px = max(est_buy_px, int(round(base_hi * (1.0 + eff_peak))))
        if live_hi > 0 and not is_high_ticket:
            # Never project bulk sell price more than +5% above live Instabuy
            est_sell_px = min(est_sell_px, int(round(live_hi * 1.05)))
        tax_ea = rs3_ge_tax(est_sell_px, iid)
        net_ea = est_sell_px - tax_ea - est_buy_px
        roi_pct = net_ea / float(est_buy_px) if est_buy_px > 0 else 0.0

        # Dual-side fill-capacity cap (prevents phantom 1-print volume inflation!)
        eff_lim = effective_buy_limit(limit)
        if use_4h_blocks:
            fillable_qty = max(1, min(eff_lim, max(1, buy_med_vol), max(1, sell_med_vol)))
        else:
            # Cap at 50% of observed hourly median volume at BOTH trough and peak
            cap_buy = max(0, int(buy_med_vol * 0.50))
            cap_sell = max(0, int(sell_med_vol * 0.50))
            fillable_qty = min(eff_lim, cap_buy, cap_sell)

        est_net_gp = net_ea * fillable_qty if (net_ea > 0 and fillable_qty > 0) else 0

        # For ARB Staples, value is IB discount saved per 4h limit if passive flip is smaller
        staple_save_gp = 0
        if is_staple and staple_ib_disc_pct < -0.005:
            staple_save_ea = int(round(base_hi * abs(staple_ib_disc_pct)))
            staple_save_gp = staple_save_ea * eff_lim

        # Combined hit rate & confidence tier
        combined_hit = round(min(buy_hit, sell_hit), 3) if not is_staple else round(max(min(buy_hit, sell_hit), staple_ib_hit), 3)
        min_side_days = min(buy_days, sell_days)
        if n_days >= 14 and min_side_days >= 7:
            conf_tier = "HIGH"
            conf_badge = f"🟢 HIGH ({n_days}d)"
            conf_mult = 1.0
        elif n_days >= 5 and min_side_days >= 3:
            conf_tier = "BUILDING"
            conf_badge = f"🟡 BUILDING ({n_days}d)"
            conf_mult = 0.70
        else:
            conf_tier = "WARMING"
            conf_badge = f"⚪ WARMING ({n_days}d)"
            conf_mult = 0.35

        # Track assignment
        if is_staple:
            track = "ARB_STAPLE"
        elif is_high_ticket:
            track = "HIGH_TICKET"
        else:
            track = "BULK_RHYTHM"

        # Labels for CST buy/sell windows
        if use_4h_blocks:
            buy_win_lbl = f"{BLOCK_4H_LABELS[buy_b]} CST"
            sell_win_lbl = f"{BLOCK_4H_LABELS[sell_b]} CST"
            active_buy_hrs = list(range(buy_b * 4, buy_b * 4 + 4))
        else:
            buy_hr_use = staple_ib_buy_b if (is_staple and staple_save_gp > est_net_gp) else buy_b
            buy_win_lbl = f"{fmt_hr_cst(buy_hr_use)} CST"
            sell_win_lbl = f"{fmt_hr_cst(sell_b)} CST"
            active_buy_hrs = [buy_hr_use]

        # Guarantee-weighted score: heavily rewards high hit-rate + real net GP
        primary_gp = max(est_net_gp, staple_save_gp) if is_staple else est_net_gp
        trend_mult = 0.15 if is_falling_knife else 1.0
        score = (combined_hit ** 2) * float(primary_gp) * conf_mult * trend_mult

        swing_pct = (sell_peak_pct - buy_dip_pct)

        # Store compact per-item lookup for engine.py's item_check (ALL ~5,000 items!)
        by_id_compact[str(iid)] = {
            "n": name,
            "tr": track,
            "f2p": is_f2p,
            "b_win": buy_win_lbl,
            "s_win": sell_win_lbl,
            "b_hrs": active_buy_hrs,
            "dow": best_buy_dow,
            "dow_pct": round(best_buy_dow_pct * 100, 1),
            "dip": round(buy_dip_pct * 100, 1),
            "pk": round(sell_peak_pct * 100, 1),
            "sw": round(swing_pct * 100, 1),
            "hit": round(combined_hit * 100, 0),
            "net": int(primary_gp),
            "roi": round(roi_pct * 100, 1),
            "qty": int(fillable_qty if not (is_staple and staple_save_gp > est_net_gp) else eff_lim),
            "conf": conf_badge,
            "ct": conf_tier,
            "fk": is_falling_knife,
            "days": n_days,
        }

        # Filter into ranked top_plays list (must beat tax / meaningful savings & have real volume)
        if primary_gp < 100_000:
            continue
        if not is_staple and (roi_pct < 0.015 or fillable_qty <= 0):
            continue
        if combined_hit < 0.45:
            continue

        all_plays.append({
            "id": iid,
            "name": name,
            "track": track,
            "f2p": "F2P" if is_f2p else "P2P",
            "best_buy_window_cst": buy_win_lbl,
            "best_sell_window_cst": sell_win_lbl,
            "active_buy_hours_cst": active_buy_hrs,
            "best_buy_dow": best_buy_dow or "Any",
            "best_buy_dow_pct": round(best_buy_dow_pct * 100, 1),
            "avg_dip_pct": round(buy_dip_pct * 100, 2),
            "avg_peak_pct": round(sell_peak_pct * 100, 2),
            "swing_pct": round(swing_pct * 100, 2),
            "hit_rate_pct": round(combined_hit * 100, 1),
            "est_buy_gp": est_buy_px,
            "est_sell_gp": est_sell_px,
            "fillable_qty": int(fillable_qty if not (is_staple and staple_save_gp > est_net_gp) else eff_lim),
            "limit_4h": limit,
            "trough_med_vol": buy_med_vol,
            "peak_med_vol": sell_med_vol,
            "est_net_gp": int(primary_gp),
            "est_roi_pct": round(roi_pct * 100, 2),
            "trend_pct": round(trend_pct * 100, 1),
            "falling_knife": is_falling_knife,
            "confidence_tier": conf_tier,
            "confidence_badge": conf_badge,
            "days_observed": n_days,
            "score": round(score, 1),
        })

    all_plays.sort(key=lambda x: x["score"], reverse=True)
    top_250 = all_plays[:250]

    now_utc = datetime.fromtimestamp(now_ts, tz=timezone.utc)
    now_cst = now_utc.astimezone(CST_TZ)

    return {
        "version": VERSION,
        "updated_utc": now_utc.strftime("%Y-%m-%d %H:%M UTC"),
        "updated_cst": now_cst.strftime("%Y-%m-%d %I:%M %p CST"),
        "global_days": global_distinct_days,
        "total_hours": total_hours,
        "items_profiled": len(by_id_compact),
        "qualified_plays": len(all_plays),
        "top_plays": top_250,
        "by_id": by_id_compact,
    }


def export_outputs(matrix: Dict[str, Any]) -> None:
    """Write data/timing_matrix_latest.json and data/timing_matrix.csv."""
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    with open(MATRIX_JSON_PATH, "w", encoding="utf-8") as f:
        json.dump(matrix, f, separators=(",", ":"))

    headers = [
        "Rank", "Track", "F2P", "Item_Name", "Item_ID",
        "Best_Buy_CST", "Best_Sell_CST", "Best_Day",
        "Avg_Dip_Pct", "Avg_Peak_Pct", "Swing_Pct", "Hit_Rate_Pct",
        "Est_Buy_GP", "Est_Sell_GP", "Fillable_Qty", "Limit_4h",
        "Est_Net_GP_4h", "Est_ROI_Pct", "Trough_Vol", "Peak_Vol",
        "Trend_Pct", "Confidence", "Status", "Updated_CST",
    ]
    with open(MATRIX_CSV_PATH, "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(headers)
        for idx, p in enumerate(matrix.get("top_plays", []), 1):
            status = "⚠️ FALLING KNIFE" if p["falling_knife"] else "✅ ACTIVE"
            w.writerow([
                idx,
                p["track"],
                p["f2p"],
                p["name"],
                p["id"],
                p["best_buy_window_cst"],
                p["best_sell_window_cst"],
                f"{p['best_buy_dow']} ({p['best_buy_dow_pct']:+.1f}%)" if p["best_buy_dow"] != "Any" else "Any",
                f"{p['avg_dip_pct']:+.1f}%",
                f"{p['avg_peak_pct']:+.1f}%",
                f"{p['swing_pct']:.1f}%",
                f"{p['hit_rate_pct']:.0f}%",
                p["est_buy_gp"],
                p["est_sell_gp"],
                p["fillable_qty"],
                p["limit_4h"],
                p["est_net_gp"],
                f"{p['est_roi_pct']:.1f}%",
                p["trough_med_vol"],
                p["peak_med_vol"],
                f"{p['trend_pct']:+.1f}%",
                p["confidence_badge"],
                status,
                matrix["updated_cst"],
            ])


# =============================================================================
# CLI ENTRYPOINT
# =============================================================================

def main() -> None:
    parser = argparse.ArgumentParser(description="RS3 Whole-Game Timing Matrix Lab")
    parser.add_argument("--no-backfill", action="store_true", help="Skip Day-1 historical backfill probe.")
    parser.add_argument("--backfill-days", type=int, default=14, help="Days to backfill if /1h?timestamp= is supported (default 14).")
    parser.add_argument("--status", action="store_true", help="Print current Timing Matrix status summary and exit.")
    args = parser.parse_args()

    if args.status:
        if not MATRIX_JSON_PATH.exists():
            print("No timing_matrix_latest.json found yet.")
            return
        m = json.loads(MATRIX_JSON_PATH.read_text(encoding="utf-8"))
        print(
            f"Timing Matrix v{m.get('version')} | Updated: {m.get('updated_cst')} | "
            f"Days: {m.get('global_days')} | Hours: {m.get('total_hours')} | "
            f"Profiled: {m.get('items_profiled')} | Qualified: {m.get('qualified_plays')}"
        )
        for p in m.get("top_plays", [])[:10]:
            print(
                f"  [{p['track']}/{p['f2p']}] {p['name']} | Buy {p['best_buy_window_cst']} -> "
                f"Sell {p['best_sell_window_cst']} | Hit {p['hit_rate_pct']:.0f}% | "
                f"+{fmt_gp(p['est_net_gp'])} ({p['confidence_badge']})"
            )
        return

    now_ts = int(time.time())
    print(f"[INFO] RS3 Timing Matrix Lab v{VERSION} starting...")
    mapping = load_mapping(now_ts)
    if not mapping:
        print("[ERROR] Failed to load RS3 Wiki /mapping. Aborting safely.")
        sys.exit(1)

    latest_raw = http_get_json(f"{WIKI_BASE}/latest", timeout=20)
    latest = latest_raw.get("data", latest_raw) if isinstance(latest_raw, dict) else {}

    h1_raw = http_get_json(f"{WIKI_BASE}/1h", timeout=20)
    hr_ts, compact_1h = compress_1h_payload(h1_raw or {})
    if not compact_1h:
        print("[ERROR] Failed to fetch RS3 Wiki /1h snapshot. Aborting safely.")
        sys.exit(1)

    history = load_history()
    history["hours"][str(hr_ts)] = compact_1h
    print(f"[INFO] Recorded hourly snapshot {hr_ts} ({len(compact_1h):,} active items).")

    # Smart Day-1 bootstrap if we have fewer than 48 hours in archive
    if not args.no_backfill and len(history["hours"]) < 48:
        added = try_backfill_1h_history(history, hr_ts, backfill_days=max(1, min(30, args.backfill_days)))
        if added == 0:
            bootstrap_via_timeseries(history, mapping, latest, max_items=220)

    save_history(history, now_ts)
    matrix = analyze_timing_matrix(history, mapping, latest, now_ts, live_1h=compact_1h)
    export_outputs(matrix)

    print(
        f"[OK] Timing Matrix exported | Days: {matrix['global_days']} | Hours: {matrix['total_hours']} | "
        f"Items Profiled: {matrix['items_profiled']:,} | Qualified Plays: {matrix['qualified_plays']:,} | "
        f"Top CSV Rows: {len(matrix['top_plays'])}"
    )


if __name__ == "__main__":
    main()
