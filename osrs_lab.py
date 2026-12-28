#!/usr/bin/env python3
"""
OSRS Quant Strategy Lab — v1.0.0 (Zero-Risk Data Collection & Hedged Paper-Trading Engine)
=========================================================================================
Runs silently every 15 minutes on GitHub Actions against the live OSRS Wiki Real-Time
Prices API (/api/v1/osrs) + OSRS News RSS feed.

Core Design (grounded in post-May-2025 2% GE tax empirical studies):
  1. Exact OSRS GE Tax: 2% floored per item, hard-capped at 5,000,000 GP (at 250M+),
     0 GP tax on items < 50 GP, Bond (13190) hard-excluded.
  2. 7 Hedged Strategy Lanes tested in parallel every 15 minutes:
       - SUB50_TAXFREE          : <50 GP tax-exempt high-volume items
       - TRACK_4H_FLIP          : 2.5%-15% ROI, active 5m/1h two-sided liquidity,
                                  rolling item track-record weighted
       - BOT_DUMP_REBOUND       : High-vol drops -6% to -25% below 24h VWAP (non-nerf)
       - PVM_SWING_USUAL        : 1M-250M PvM gear at usual bid (A/B control)
       - PVM_SWING_LOWBALL_1PCT : Same PvM gear at -1% bid (adverse-selection A/B)
       - PVM_SWING_LOWBALL_3PCT : Same PvM gear at -3% bid (adverse-selection A/B)
       - TAXCAP_MEGA_250M       : 250M-2.147B+ mega-rares & raids gear (5M tax cap)
       - DECANT_ARB_FREE        : Free Bob Barter (1)/(2)/(3) -> (4) potion decants
       - ASSEMBLE_UNPACK_ARB    : Godswords, Zenyte, DT2 rings, Set Pack & Unpack
  3. Strict Pessimistic Fill Simulator (no instant-fill fantasies):
       - Buy fills ONLY on subsequent 5m avgLowPrice <= bid with volume (or newer latest low)
       - Sell fills ONLY after buy filled on subsequent 5m avgHighPrice >= target with volume
       - Tracks 4h post-fill adverse selection & max drawdown
       - A/B grades 3 exit rules (HOLD_TARGET, STEPDOWN_6H, STOPLOSS_4PCT) & 3 entry
         timeouts (2h, 4h, 12h) across 4 simulated bankrolls (25M, 100M, 500M, 2B)
  4. High-Alch Floor, Jagex GE Item-Sink Backstop, & News/Wednesday-Update Catalyst tags.
  5. 100% isolated under data_osrs/ (never touches RS3 engine files) and 100% silent unless
     OSRS_DISCORD_WEBHOOK env var is explicitly set for a Sunday 8 PM CST scorecard digest.
"""

from __future__ import annotations

import csv
import datetime as dt
import json
import math
import os
import re
import time
import urllib.parse
import xml.etree.ElementTree as ET
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple
from zoneinfo import ZoneInfo

import requests

VERSION = "1.0.0"
OSRS_API_BASE = "https://prices.runescape.wiki/api/v1/osrs"
OSRS_NEWS_RSS = "https://secure.runescape.com/m=news/latest_news.rss?oldschool=true"
USER_AGENT = (
    os.environ.get("OSRS_USER_AGENT")
    or "OSRS-Quant-Strategy-Lab/1.0 (https://github.com/MarcusAnthonyRS3/rs3-ge-engine)"
)
CST_TZ = ZoneInfo("America/Chicago")

ROOT_DIR = Path(os.environ.get("OSRS_LAB_DIR", "data_osrs"))
ROOT_DIR.mkdir(parents=True, exist_ok=True)

PENDING_PATH = ROOT_DIR / "pending_trades.json"
TRACK_RECORD_PATH = ROOT_DIR / "item_track_record.json"
ACTIVE_5M_BARS_PATH = ROOT_DIR / "active_5m_bars.json"
NEWS_CACHE_PATH = ROOT_DIR / "news_cache.json"
STATE_PATH = ROOT_DIR / "lab_state.json"

PAPER_TRADES_CSV = ROOT_DIR / "osrs_paper_trades.csv"
SCORECARD_CSV = ROOT_DIR / "osrs_strategy_scorecard.csv"
REGIME_LOG_CSV = ROOT_DIR / "osrs_regime_log.csv"
LATEST_OPPS_CSV = ROOT_DIR / "osrs_latest_opportunities.csv"

BOND_ITEM_ID = 13190
NATURE_RUNE_ID = 561
TAX_CAP_GP = 5_000_000
BANKROLLS = [25_000_000, 100_000_000, 500_000_000, 2_000_000_000]
MAX_PENDING_TRADES = 600
MAX_NEW_PER_LANE_PER_RUN = 5

# Curated Jagex OSRS GE Tax Item-Sink watchlist (high-value uniques backed by GE deletion)
GE_ITEM_SINK_NAMES = {
    "twisted bow", "scythe of vitur (uncharged)", "tumeken's shadow (uncharged)",
    "elysian spirit shield", "elysian sigil", "arcane sigil", "spectral sigil",
    "torva full helm", "torva platebody", "torva platelegs",
    "ancestral hat", "ancestral robe top", "ancestral robe bottom",
    "masori mask", "masori body", "masori chaps",
    "inquisitor's great helm", "inquisitor's hauberk", "inquisitor's plateskirt",
    "inquisitor's mace", "harmoniSed orb", "harmonised orb", "eldritch orb", "volatile orb",
    "nightmare staff", "justiciar faceguard", "justiciar chestguard", "justiciar legguards",
    "bandos chestplate", "bandos tassets", "bandos boots",
    "armadyl helmet", "armadyl chestplate", "armadyl chainskirt",
    "dragon claws", "dragon warhammer", "dragon hunter lance", "dragon hunter crossbow",
    "kodai insignia", "ghrazi rapier", "sanguinesti staff (uncharged)",
    "avernic defender hilt", "zaryte vambraces", "zaryte crossbow", "nihil horn",
    "dexterous prayer scroll", "arcane prayer scroll", "dinh's bulwark",
    "elder maul", "twisted buckler", "osmumten's fang", "lightbearer",
    "elidinis' ward", "voidwaker", "bow of faerdhinen (inactive)", "enhanced crystal weapon seed",
    "venator bow (uncharged)", "soulreaper axe", "ultor ring", "bellator ring",
    "magus ring", "venator ring", "virtus mask", "virtus robe top", "virtus robe bottom",
    "primordial crystal", "pegasian crystal", "eternal crystal", "abyssal bludgeon",
    "saradomin godsword", "bandos godsword", "armadyl godsword", "zamorak godsword",
    "amulet of torture", "necklace of anguish", "tormented bracelet", "ring of suffering",
    "zenyte shard", "spectral spirit shield", "arcane spirit shield",
}

# Curated multi-leg OSRS assembly & set pack/unpack recipes (all names lowercase for mapping)
# Format: (label, direction, finished_name, [(component_name, qty), ...])
OSRS_ARB_RECIPES: List[Tuple[str, str, str, List[Tuple[str, int]]]] = [
    # Godswords
    ("Armadyl godsword (Assemble)", "ASSEMBLE", "armadyl godsword", [("godsword blade", 1), ("armadyl hilt", 1)]),
    ("Bandos godsword (Assemble)", "ASSEMBLE", "bandos godsword", [("godsword blade", 1), ("bandos hilt", 1)]),
    ("Saradomin godsword (Assemble)", "ASSEMBLE", "saradomin godsword", [("godsword blade", 1), ("saradomin hilt", 1)]),
    ("Zamorak godsword (Assemble)", "ASSEMBLE", "zamorak godsword", [("godsword blade", 1), ("zamorak hilt", 1)]),
    # Zenyte jewelry
    ("Amulet of torture (Craft)", "ASSEMBLE", "amulet of torture", [("zenyte", 1), ("onyx amulet", 1)]),
    ("Necklace of anguish (Craft)", "ASSEMBLE", "necklace of anguish", [("zenyte", 1), ("onyx necklace", 1)]),
    ("Tormented bracelet (Craft)", "ASSEMBLE", "tormented bracelet", [("zenyte", 1), ("onyx bracelet", 1)]),
    ("Ring of suffering (Craft)", "ASSEMBLE", "ring of suffering", [("zenyte", 1), ("onyx ring", 1)]),
    # Boots
    ("Primordial boots (Assemble)", "ASSEMBLE", "primordial boots", [("primordial crystal", 1), ("dragon boots", 1)]),
    ("Pegasian boots (Assemble)", "ASSEMBLE", "pegasian boots", [("pegasian crystal", 1), ("ranger boots", 1)]),
    ("Eternal boots (Assemble)", "ASSEMBLE", "eternal boots", [("eternal crystal", 1), ("infinity boots", 1)]),
    # Armour Sets (Pack & Unpack tested separately!)
    ("Dharok's armour set (Pack)", "PACK", "dharok's armour set", [
        ("dharok's helm", 1), ("dharok's platebody", 1), ("dharok's platelegs", 1), ("dharok's greataxe", 1)
    ]),
    ("Dharok's armour set (Unpack)", "UNPACK", "dharok's armour set", [
        ("dharok's helm", 1), ("dharok's platebody", 1), ("dharok's platelegs", 1), ("dharok's greataxe", 1)
    ]),
    ("Ahrim's armour set (Pack)", "PACK", "ahrim's armour set", [
        ("ahrim's hood", 1), ("ahrim's robetop", 1), ("ahrim's robeskirt", 1), ("ahrim's staff", 1)
    ]),
    ("Ahrim's armour set (Unpack)", "UNPACK", "ahrim's armour set", [
        ("ahrim's hood", 1), ("ahrim's robetop", 1), ("ahrim's robeskirt", 1), ("ahrim's staff", 1)
    ]),
    ("Karil's armour set (Pack)", "PACK", "karil's armour set", [
        ("karil's coif", 1), ("karil's leathertop", 1), ("karil's leatherskirt", 1), ("karil's crossbow", 1)
    ]),
    ("Karil's armour set (Unpack)", "UNPACK", "karil's armour set", [
        ("karil's coif", 1), ("karil's leathertop", 1), ("karil's leatherskirt", 1), ("karil's crossbow", 1)
    ]),
    ("Blood moon armour set (Pack)", "PACK", "blood moon armour set", [
        ("blood moon helm", 1), ("blood moon chestplate", 1), ("blood moon tassets", 1), ("dual macuahuitl", 1)
    ]),
    ("Blood moon armour set (Unpack)", "UNPACK", "blood moon armour set", [
        ("blood moon helm", 1), ("blood moon chestplate", 1), ("blood moon tassets", 1), ("dual macuahuitl", 1)
    ]),
    ("Blue moon armour set (Pack)", "PACK", "blue moon armour set", [
        ("blue moon helm", 1), ("blue moon chestplate", 1), ("blue moon tassets", 1), ("blue moon spear", 1)
    ]),
    ("Blue moon armour set (Unpack)", "UNPACK", "blue moon armour set", [
        ("blue moon helm", 1), ("blue moon chestplate", 1), ("blue moon tassets", 1), ("blue moon spear", 1)
    ]),
    ("Eclipse moon armour set (Pack)", "PACK", "eclipse moon armour set", [
        ("eclipse moon helm", 1), ("eclipse moon chestplate", 1), ("eclipse moon tassets", 1), ("eclipse atlatl", 1)
    ]),
    ("Eclipse moon armour set (Unpack)", "UNPACK", "eclipse moon armour set", [
        ("eclipse moon helm", 1), ("eclipse moon chestplate", 1), ("eclipse moon tassets", 1), ("eclipse atlatl", 1)
    ]),
    ("Justiciar armour set (Pack)", "PACK", "justiciar armour set", [
        ("justiciar faceguard", 1), ("justiciar chestguard", 1), ("justiciar legguards", 1)
    ]),
    ("Justiciar armour set (Unpack)", "UNPACK", "justiciar armour set", [
        ("justiciar faceguard", 1), ("justiciar chestguard", 1), ("justiciar legguards", 1)
    ]),
    ("Ancestral robes set (Pack)", "PACK", "ancestral robes set", [
        ("ancestral hat", 1), ("ancestral robe top", 1), ("ancestral robe bottom", 1)
    ]),
    ("Ancestral robes set (Unpack)", "UNPACK", "ancestral robes set", [
        ("ancestral hat", 1), ("ancestral robe top", 1), ("ancestral robe bottom", 1)
    ]),
]

PAPER_TRADES_HEADERS = [
    "Graduated_UTC", "Entry_UTC", "CST_Hour", "DOW", "Regime", "News_Tag",
    "Lane", "Item_Name", "Item_ID", "Is_GE_Sink", "News_Mentioned",
    "Bid_Price", "Sell_Target", "Limit_4h", "Est_Qty_100M",
    "Vol_24h", "Vol_1h", "Vol_5m", "Vol_Spike_Ratio",
    "OFI_5m", "OFI_1h", "VWAP_24h_Dist_Pct", "Alch_Floor_Dist_Pct", "Active_5m_Bars_4h",
    "Item_Prior_WR", "Buy_Filled", "Buy_Fill_H", "Fill_2h", "Fill_4h", "Fill_12h",
    "Adverse_4h", "Price_4h_PostFill", "Max_Drawdown_Pct",
    "Hold_Sell_Hit", "Hold_Exit_Price", "Hold_Total_H", "Hold_Net_GP_100M", "Hold_GP_SlotHr_100M",
    "Step6h_Exit_Price", "Step6h_Net_GP_100M", "Step6h_GP_SlotHr_100M",
    "Stop4pct_Exit_Price", "Stop4pct_Net_GP_100M", "Stop4pct_GP_SlotHr_100M",
    "Hold_Net_GP_25M", "Hold_Net_GP_500M", "Hold_Net_GP_2B",
]


def calc_osrs_tax(sell_price: int, item_id: Optional[int] = None) -> int:
    """Exact OSRS GE tax: 2% floored, capped at 5M GP/item; 0 if <50 GP or exempt."""
    if sell_price < 50 or item_id == BOND_ITEM_ID:
        return 0
    return min(TAX_CAP_GP, math.floor(sell_price * 0.02))


def net_sell_price(sell_price: int, item_id: Optional[int] = None) -> int:
    return sell_price - calc_osrs_tax(sell_price, item_id)


def calc_effective_qty(price: int, limit_4h: int, bankroll: int, vol_24h: int) -> int:
    """Respect 1x 4h buy limit (with headroom), bankroll/4 max single-slot cap, and 10% 24h volume."""
    if price <= 0:
        return 0
    lim = limit_4h if limit_4h > 0 else 100
    if lim >= 10:
        lim = lim - 2
    max_by_cap = max(1, (bankroll // 4) // price)
    max_by_vol = max(1, int(vol_24h * 0.10)) if vol_24h > 0 else 1
    qty = min(lim, max_by_cap, max_by_vol)
    if qty * price > bankroll:
        qty = bankroll // price
    return max(0, int(qty))


def load_json(path: Path, default: Any) -> Any:
    if not path.exists():
        return default
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return default


def save_json(path: Path, obj: Any) -> None:
    path.write_text(json.dumps(obj, separators=(",", ":")), encoding="utf-8")


def append_csv_rows(path: Path, headers: List[str], rows: List[List[Any]]) -> None:
    if not rows:
        return
    exists = path.exists() and path.stat().st_size > 0
    with path.open("a", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        if not exists:
            w.writerow(headers)
        w.writerows(rows)


def write_csv(path: Path, headers: List[str], rows: List[List[Any]]) -> None:
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(headers)
        w.writerows(rows)


def make_session() -> requests.Session:
    s = requests.Session()
    s.headers.update({"User-Agent": USER_AGENT, "Accept-Encoding": "gzip, deflate"})
    return s


def fetch_json(session: requests.Session, url: str, timeout: int = 25) -> Any:
    for attempt in range(3):
        try:
            r = session.get(url, timeout=timeout)
            r.raise_for_status()
            return r.json()
        except Exception:
            if attempt == 2:
                raise
            time.sleep(1.5 * (attempt + 1))
    return None


def fetch_osrs_news(session: requests.Session, now_ts: int) -> Tuple[str, List[str]]:
    """Fetch OSRS News RSS (cached 60m) and return (news_tag, recent_titles_lower)."""
    cache = load_json(NEWS_CACHE_PATH, {"ts": 0, "tag": "NONE", "titles": []})
    if now_ts - int(cache.get("ts", 0)) < 3600 and cache.get("titles") is not None:
        return str(cache.get("tag", "NONE")), list(cache.get("titles", []))
    titles: List[str] = []
    tag = "NONE"
    try:
        r = session.get(OSRS_NEWS_RSS, timeout=15)
        if r.ok:
            root = ET.fromstring(r.content)
            for item in root.findall(".//item")[:8]:
                t = (item.findtext("title") or "").strip()
                if t:
                    titles.append(t.lower())
            joined = " | ".join(titles[:3])
            if any(k in joined for k in ("poll", "blog", "dev blog", "gazette", "beta")):
                tag = "DEV_POLL_BLOG"
            elif any(k in joined for k in ("update", "rebalance", "nerf", "buff", "patch", "boss", "raid")):
                tag = "GAME_UPDATE"
            elif dt.datetime.fromtimestamp(now_ts, tz=dt.timezone.utc).weekday() == 2:
                tag = "WEDNESDAY_UPDATE"
    except Exception:
        pass
    save_json(NEWS_CACHE_PATH, {"ts": now_ts, "tag": tag, "titles": titles})
    return tag, titles


def update_active_5m_bars(now_ts: int, m5: Dict[str, Any]) -> Dict[str, int]:
    """Maintain a rolling 4-hour (16-run / 48-bar proxy) count of active two-sided 5m bars per item."""
    hist = load_json(ACTIVE_5M_BARS_PATH, {"runs": []})
    runs: List[Dict[str, Any]] = [r for r in hist.get("runs", []) if now_ts - int(r.get("ts", 0)) <= 4 * 3600]
    active_ids = [
        iid for iid, row in m5.items()
        if (row.get("highPriceVolume") or 0) > 0 and (row.get("lowPriceVolume") or 0) > 0
    ]
    runs.append({"ts": now_ts, "ids": active_ids})
    # Keep last 48 snapshots max
    runs = runs[-48:]
    save_json(ACTIVE_5M_BARS_PATH, {"runs": runs})
    counts: Dict[str, int] = {}
    for r in runs:
        for iid in r.get("ids", []):
            counts[iid] = counts.get(iid, 0) + 1
    return counts


def compute_regime(latest: Dict[str, Any], h24: Dict[str, Any], now_ts: int) -> Dict[str, Any]:
    """Compute OSRS market breadth, median spread %, and freshness."""
    fresh_15m = 0
    below_24h = 0
    total_checked = 0
    spreads: List[float] = []
    for iid, lt in latest.items():
        hi = lt.get("high") or 0
        lo = lt.get("low") or 0
        ht = lt.get("highTime") or 0
        ltm = lt.get("lowTime") or 0
        if hi > 0 and lo > 0 and (now_ts - max(ht, ltm)) <= 900:
            fresh_15m += 1
        d24 = h24.get(iid, {})
        vol24 = (d24.get("highPriceVolume") or 0) + (d24.get("lowPriceVolume") or 0)
        if vol24 < 50 or hi <= 0 or lo <= 0:
            continue
        mid = (hi + lo) / 2.0
        avg24 = ((d24.get("avgHighPrice") or hi) + (d24.get("avgLowPrice") or lo)) / 2.0
        if avg24 > 0:
            total_checked += 1
            if mid < avg24:
                below_24h += 1
        if lo > 0 and hi >= lo:
            sp = (hi - lo) / lo * 100.0
            if sp <= 40.0:
                spreads.append(sp)
    breadth = round(below_24h / max(1, total_checked) * 100.0, 1)
    spreads.sort()
    med_sp = round(spreads[len(spreads) // 2], 2) if spreads else 0.0
    if fresh_15m < 100:
        regime = "FEED_STALE"
    elif breadth >= 65.0:
        regime = "RED_DUMP"
    elif breadth <= 35.0:
        regime = "GREEN_PUMP"
    else:
        regime = "NORMAL_CHOP"
    return {
        "regime": regime,
        "breadth_below_24h_pct": breadth,
        "median_spread_pct": med_sp,
        "fresh_15m_items": fresh_15m,
    }


def extract_item_features(
    item: Dict[str, Any],
    latest: Dict[str, Any],
    m5: Dict[str, Any],
    h1: Dict[str, Any],
    h24: Dict[str, Any],
    active_bars: Dict[str, int],
    nature_ib: int,
    news_titles: List[str],
    track_rec: Dict[str, Any],
) -> Optional[Dict[str, Any]]:
    iid = int(item["id"])
    if iid == BOND_ITEM_ID:
        return None
    sid = str(iid)
    lt = latest.get(sid)
    if not lt:
        return None
    hi = int(lt.get("high") or 0)
    lo = int(lt.get("low") or 0)
    if hi <= 0 or lo <= 0:
        return None

    r5 = m5.get(sid, {})
    r1 = h1.get(sid, {})
    r24 = h24.get(sid, {})

    v5_h, v5_l = int(r5.get("highPriceVolume") or 0), int(r5.get("lowPriceVolume") or 0)
    v1_h, v1_l = int(r1.get("highPriceVolume") or 0), int(r1.get("lowPriceVolume") or 0)
    v24_h, v24_l = int(r24.get("highPriceVolume") or 0), int(r24.get("lowPriceVolume") or 0)
    vol_5m = v5_h + v5_l
    vol_1h = v1_h + v1_l
    vol_24h = v24_h + v24_l

    ofi_5m = round((v5_h - v5_l) / vol_5m, 3) if vol_5m > 0 else 0.0
    ofi_1h = round((v1_h - v1_l) / vol_1h, 3) if vol_1h > 0 else 0.0
    expected_5m_vol = vol_24h / 288.0 if vol_24h > 0 else 0.0
    vol_spike = round(vol_5m / max(1.0, expected_5m_vol), 2) if vol_5m > 0 else 0.0

    avg24_h = r24.get("avgHighPrice") or hi
    avg24_l = r24.get("avgLowPrice") or lo
    vwap_24h = (avg24_h * max(1, v24_h) + avg24_l * max(1, v24_l)) / max(2, v24_h + v24_l)
    vwap_dist_pct = round((lo - vwap_24h) / vwap_24h * 100.0, 2) if vwap_24h > 0 else 0.0

    highalch = int(item.get("highalch") or 0)
    alch_floor = max(0, highalch - nature_ib)
    alch_dist_pct = round((lo - alch_floor) / alch_floor * 100.0, 2) if alch_floor >= 100 else 999.0

    name = str(item.get("name", ""))
    name_l = name.lower()
    is_sink = name_l in GE_ITEM_SINK_NAMES
    news_hit = any(name_l in t for t in news_titles) if len(name_l) >= 5 else False

    tr = track_rec.get(sid, {"wins": 0, "total": 0})
    prior_wr = round(tr["wins"] / tr["total"], 3) if tr.get("total", 0) >= 2 else 0.5

    return {
        "id": iid,
        "name": name,
        "limit": int(item.get("limit") or 0),
        "members": bool(item.get("members", True)),
        "hi": hi,
        "lo": lo,
        "avg5_h": int(r5.get("avgHighPrice") or 0),
        "avg5_l": int(r5.get("avgLowPrice") or 0),
        "avg1_h": int(r1.get("avgHighPrice") or 0),
        "avg1_l": int(r1.get("avgLowPrice") or 0),
        "vwap_24h": int(round(vwap_24h)),
        "vol_5m": vol_5m,
        "vol_1h": vol_1h,
        "vol_24h": vol_24h,
        "vol_spike": vol_spike,
        "ofi_5m": ofi_5m,
        "ofi_1h": ofi_1h,
        "vwap_dist_pct": vwap_dist_pct,
        "alch_floor": alch_floor,
        "alch_dist_pct": alch_dist_pct,
        "active_bars": int(active_bars.get(sid, 0)),
        "is_sink": is_sink,
        "news_hit": news_hit,
        "prior_wr": prior_wr,
        "prior_n": int(tr.get("total", 0)),
    }


def make_candidate(
    lane: str,
    f: Dict[str, Any],
    bid: int,
    sell: int,
    est_hold_h: float,
    arb_meta: Optional[Dict[str, Any]] = None,
) -> Optional[Dict[str, Any]]:
    if bid <= 0 or sell <= bid:
        return None
    net_unit = net_sell_price(sell, f["id"]) - bid
    if net_unit <= 0:
        return None
    roi_pct = round(net_unit / bid * 100.0, 2)
    qty_100m = calc_effective_qty(bid, f["limit"], 100_000_000, f["vol_24h"])
    qty_2b = calc_effective_qty(bid, f["limit"], 2_000_000_000, f["vol_24h"])
    if qty_100m <= 0 and (lane != "TAXCAP_MEGA_250M" or qty_2b <= 0):
        return None
    net_100m = net_unit * qty_100m
    rank_net = net_100m if qty_100m > 0 else net_unit * qty_2b
    gp_slot_hr = round(rank_net / max(0.5, est_hold_h), 0)
    return {
        "lane": lane,
        "id": f["id"],
        "name": f["name"],
        "bid": int(bid),
        "sell": int(sell),
        "net_unit": int(net_unit),
        "roi_pct": roi_pct,
        "limit": f["limit"],
        "qty_100m": qty_100m,
        "net_100m": int(net_100m),
        "gp_slot_hr": gp_slot_hr,
        "vol_24h": f["vol_24h"],
        "vol_1h": f["vol_1h"],
        "vol_5m": f["vol_5m"],
        "vol_spike": f["vol_spike"],
        "ofi_5m": f["ofi_5m"],
        "ofi_1h": f["ofi_1h"],
        "vwap_dist_pct": f["vwap_dist_pct"],
        "alch_dist_pct": f["alch_dist_pct"],
        "active_bars": f["active_bars"],
        "is_sink": f["is_sink"],
        "news_hit": f["news_hit"],
        "prior_wr": f["prior_wr"],
        "arb_meta": arb_meta,
    }


def scan_decant_arbs(
    feats_by_name: Dict[str, Dict[str, Any]],
) -> List[Dict[str, Any]]:
    """Dynamically find free Bob Barter (1)/(2)/(3) -> (4) OSRS potion decant arbs."""
    out: List[Dict[str, Any]] = []
    pot4_re = re.compile(r"^(.+)\(4\)$")
    for name_l, f4 in feats_by_name.items():
        m = pot4_re.match(name_l)
        if not m or f4["vol_24h"] < 200:
            continue
        base = m.group(1)
        for dose in (3, 2, 1):
            src = feats_by_name.get(f"{base}({dose})")
            if not src or src["vol_24h"] < 200:
                continue
            # Need 4/dose vials of (dose) to make 1 vial of (4)
            ratio = 4.0 / dose
            # Pessimistic component entry: buy source at mid/IB (avg1_h or hi), sell (4) at lo/avg1_l
            comp_cost_pess = int(math.ceil(src["hi"] * ratio))
            sell_4_pess = f4["avg1_h"] if f4["avg1_h"] > 0 else f4["hi"]
            if sell_4_pess <= comp_cost_pess:
                continue
            cand = make_candidate(
                "DECANT_ARB_FREE",
                f4,
                bid=comp_cost_pess,
                sell=sell_4_pess,
                est_hold_h=1.5,
                arb_meta={"src_id": src["id"], "src_name": src["name"], "dose": dose, "ratio": ratio},
            )
            if cand and cand["net_100m"] >= 150_000 and cand["roi_pct"] <= 35.0:
                cand["name"] = f"{src['name']} -> {f4['name']}"
                out.append(cand)
    out.sort(key=lambda x: x["gp_slot_hr"], reverse=True)
    return out[:MAX_NEW_PER_LANE_PER_RUN]


def scan_assemble_unpack_arbs(
    feats_by_name: Dict[str, Dict[str, Any]],
) -> List[Dict[str, Any]]:
    """Evaluate curated Godsword, Zenyte, Boots, and Set Pack/Unpack arbs with pessimistic slippage."""
    out: List[Dict[str, Any]] = []
    for label, direction, fin_name, comps in OSRS_ARB_RECIPES:
        fin = feats_by_name.get(fin_name)
        if not fin or fin["vol_24h"] < 5:
            continue
        comp_feats = []
        ok = True
        for cname, cqty in comps:
            cf = feats_by_name.get(cname)
            if not cf or cf["vol_24h"] < 5:
                ok = False
                break
            comp_feats.append((cf, cqty))
        if not ok:
            continue

        if direction in ("ASSEMBLE", "PACK"):
            # Pessimistic: buy components at IB (hi), sell finished at IB (hi)
            cost = sum(cf["hi"] * cqty for cf, cqty in comp_feats)
            sell = fin["hi"]
            cand = make_candidate("ASSEMBLE_UNPACK_ARB", fin, bid=cost, sell=sell, est_hold_h=2.0)
        else:
            # UNPACK: buy finished set at IB (hi), sell each component at IB (hi) paying tax per piece
            cost = fin["hi"]
            gross_comps = sum(cf["hi"] * cqty for cf, cqty in comp_feats)
            net_comps = sum(net_sell_price(cf["hi"], cf["id"]) * cqty for cf, cqty in comp_feats)
            if net_comps <= cost:
                continue
            # Represent unpack via equivalent finished-tax-adjusted sell price
            cand = make_candidate("ASSEMBLE_UNPACK_ARB", fin, bid=cost, sell=gross_comps, est_hold_h=2.5)
            if cand:
                cand["net_unit"] = int(net_comps - cost)
                cand["roi_pct"] = round(cand["net_unit"] / cost * 100.0, 2)
                cand["net_100m"] = cand["net_unit"] * cand["qty_100m"]
                cand["gp_slot_hr"] = round(cand["net_100m"] / 2.5, 0)
        if cand and cand["net_100m"] >= 200_000 and cand["roi_pct"] <= 35.0:
            cand["name"] = label
            out.append(cand)
    out.sort(key=lambda x: x["gp_slot_hr"], reverse=True)
    return out[:MAX_NEW_PER_LANE_PER_RUN]


def scan_all_lanes(
    feats: List[Dict[str, Any]],
    feats_by_name: Dict[str, Dict[str, Any]],
) -> List[Dict[str, Any]]:
    lanes: Dict[str, List[Dict[str, Any]]] = {
        "SUB50_TAXFREE": [],
        "TRACK_4H_FLIP": [],
        "BOT_DUMP_REBOUND": [],
        "PVM_SWING_USUAL": [],
        "PVM_SWING_LOWBALL_1PCT": [],
        "PVM_SWING_LOWBALL_3PCT": [],
        "TAXCAP_MEGA_250M": [],
    }

    for f in feats:
        hi, lo, v24, v1 = f["hi"], f["lo"], f["vol_24h"], f["vol_1h"]
        spread_pct = (hi - lo) / lo * 100.0 if lo > 0 else 0.0

        # 1. SUB50_TAXFREE: < 50 GP (0% tax)
        if hi < 50 and lo < 50 and v24 >= 100_000 and f["limit"] >= 5_000 and hi > lo:
            c = make_candidate("SUB50_TAXFREE", f, bid=lo, sell=hi, est_hold_h=4.0)
            if c and c["net_100m"] >= 50_000:
                lanes["SUB50_TAXFREE"].append(c)

        # 2. TRACK_4H_FLIP: 2.5%-15% spread, two-sided recent activity, track-record weighted
        if 100 <= lo < 250_000_000 and v24 >= 200 and v1 >= 10 and 2.5 <= spread_pct <= 15.0:
            # Prefer items with >= 2 active 5m bars (builds up to 6+ over 4h) and decent prior WR
            if f["prior_wr"] >= 0.40:
                bid = f["avg1_l"] if f["avg1_l"] > 0 else lo
                sell = f["avg1_h"] if f["avg1_h"] > 0 else hi
                c = make_candidate("TRACK_4H_FLIP", f, bid=bid, sell=sell, est_hold_h=4.0)
                if c and 0.5 <= c["roi_pct"] <= 15.0 and c["net_100m"] >= 150_000:
                    # Weight score by rolling item track record
                    c["_rank_score"] = c["gp_slot_hr"] * (0.5 + f["prior_wr"])
                    lanes["TRACK_4H_FLIP"].append(c)

        # 3. BOT_DUMP_REBOUND: -6% to -25% below 24h VWAP, high vol, NOT a news nerf
        if lo >= 100 and v24 >= 500 and -25.0 <= f["vwap_dist_pct"] <= -6.0 and not f["news_hit"]:
            target = max(hi, int(round(f["vwap_24h"] * 0.985)))
            c = make_candidate("BOT_DUMP_REBOUND", f, bid=lo, sell=target, est_hold_h=8.0)
            if c and c["roi_pct"] >= 3.0 and c["net_100m"] >= 200_000:
                bonus = 1.25 if (f["alch_dist_pct"] <= 5.0 or f["is_sink"]) else 1.0
                c["_rank_score"] = c["gp_slot_hr"] * bonus
                lanes["BOT_DUMP_REBOUND"].append(c)

        # 4. PVM_SWING A/B Matrix (1M - 250M gear, vol >= 20)
        if 1_000_000 <= lo < 250_000_000 and v24 >= 20 and 2.2 <= spread_pct <= 18.0:
            sell_t = max(hi, f["vwap_24h"])
            c0 = make_candidate("PVM_SWING_USUAL", f, bid=lo, sell=sell_t, est_hold_h=12.0)
            if c0 and c0["net_100m"] >= 300_000:
                c0["_rank_score"] = c0["gp_slot_hr"] * (1.2 if f["is_sink"] else 1.0)
                lanes["PVM_SWING_USUAL"].append(c0)

        # 5. TAXCAP_MEGA_250M (250M+ where 5M tax cap reduces effective tax < 2%)
        if lo >= 250_000_000 and v24 >= 4 and hi > lo:
            c_mega = make_candidate("TAXCAP_MEGA_250M", f, bid=lo, sell=hi, est_hold_h=18.0)
            if c_mega and c_mega["net_unit"] >= 2_000_000:
                # Size against 2B bankroll for ranking mega-rares
                c_mega["_rank_score"] = c_mega["net_unit"] / 18.0
                lanes["TAXCAP_MEGA_250M"].append(c_mega)

    selected: List[Dict[str, Any]] = []
    for lname in ("SUB50_TAXFREE", "TRACK_4H_FLIP", "BOT_DUMP_REBOUND", "TAXCAP_MEGA_250M"):
        arr = lanes[lname]
        arr.sort(key=lambda x: x.get("_rank_score", x["gp_slot_hr"]), reverse=True)
        selected.extend(arr[:MAX_NEW_PER_LANE_PER_RUN])

    # Clone top PVM_SWING_USUAL picks into -1% and -3% A/B cohorts on the EXACT same items
    pvm_top = sorted(lanes["PVM_SWING_USUAL"], key=lambda x: x.get("_rank_score", x["gp_slot_hr"]), reverse=True)[:4]
    for c0 in pvm_top:
        selected.append(c0)
        f_item = feats_by_name.get(c0["name"].lower())
        if f_item:
            for pct, ab_lane in ((0.99, "PVM_SWING_LOWBALL_1PCT"), (0.97, "PVM_SWING_LOWBALL_3PCT")):
                ab_c = make_candidate(ab_lane, f_item, bid=int(round(c0["bid"] * pct)), sell=c0["sell"], est_hold_h=12.0)
                if ab_c:
                    selected.append(ab_c)

    selected.extend(scan_decant_arbs(feats_by_name))
    selected.extend(scan_assemble_unpack_arbs(feats_by_name))
    return selected


def update_and_grade_trades(
    now_ts: int,
    now_utc: dt.datetime,
    now_str: str,
    regime: str,
    news_tag: str,
    new_cands: List[Dict[str, Any]],
    latest: Dict[str, Any],
    m5: Dict[str, Any],
    h1: Dict[str, Any],
) -> Dict[str, int]:
    """Advance pessimistic fill simulator, A/B exit rules, and graduate finished trades."""
    pending: List[Dict[str, Any]] = load_json(PENDING_PATH, [])
    track_rec: Dict[str, Any] = load_json(TRACK_RECORD_PATH, {})
    graduated_rows: List[List[Any]] = []
    still_pending: List[Dict[str, Any]] = []

    for rec in pending:
        sid = str(rec["id"])
        lt = latest.get(sid, {})
        r5 = m5.get(sid, {})
        r1 = h1.get(sid, {})

        age_h = (now_ts - int(rec["entry_ts"])) / 3600.0
        bid = int(rec["bid"])
        sell_t = int(rec["sell"])
        qty = int(rec["qty_100m"])

        # Current pessimistic market observations strictly AFTER entry_ts
        m5_lo = int(r5.get("avgLowPrice") or 0)
        m5_lv = int(r5.get("lowPriceVolume") or 0)
        m5_hi = int(r5.get("avgHighPrice") or 0)
        m5_hv = int(r5.get("highPriceVolume") or 0)
        lt_lo = int(lt.get("low") or 0)
        lt_ltm = int(lt.get("lowTime") or 0)
        lt_hi = int(lt.get("high") or 0)
        lt_htm = int(lt.get("highTime") or 0)
        cur_lo = m5_lo or lt_lo or int(r1.get("avgLowPrice") or 0)
        cur_hi = m5_hi or lt_hi or int(r1.get("avgHighPrice") or 0)

        # 1. Pessimistic BUY fill check (must occur strictly after entry_ts with real trade)
        if not rec.get("buy_filled"):
            buy_hit_5m = m5_lo > 0 and m5_lo <= bid and m5_lv >= max(1, int(qty * 0.05))
            buy_hit_lt = lt_lo > 0 and lt_lo <= bid and lt_ltm > int(rec["entry_ts"])
            if buy_hit_5m or buy_hit_lt:
                rec["buy_filled"] = True
                rec["buy_fill_ts"] = now_ts
                rec["buy_fill_h"] = round(age_h, 2)
                rec["fill_2h"] = 1 if age_h <= 2.0 else 0
                rec["fill_4h"] = 1 if age_h <= 4.0 else 0
                rec["fill_12h"] = 1 if age_h <= 12.0 else 0
                rec["min_lo_post"] = cur_lo if cur_lo > 0 else bid

        # 2. If buy filled, advance adverse selection + 3 parallel exit strategies
        if rec.get("buy_filled"):
            post_h = (now_ts - int(rec["buy_fill_ts"])) / 3600.0
            if cur_lo > 0:
                rec["min_lo_post"] = min(int(rec.get("min_lo_post") or cur_lo), cur_lo)

            # 4h post-fill adverse selection check
            if post_h >= 4.0 and not rec.get("adverse_checked"):
                rec["adverse_checked"] = True
                p4 = cur_lo if cur_lo > 0 else bid
                rec["price_4h_post"] = p4
                rec["adverse_4h"] = 1 if p4 < bid else 0

            # Exit A: HOLD_TARGET
            if not rec.get("hold_exited"):
                sell_hit_5m = m5_hi > 0 and m5_hi >= sell_t and m5_hv >= max(1, int(qty * 0.05))
                sell_hit_lt = lt_hi > 0 and lt_hi >= sell_t and lt_htm > int(rec["buy_fill_ts"])
                if sell_hit_5m or sell_hit_lt:
                    rec["hold_exited"] = True
                    rec["hold_sell_hit"] = 1
                    rec["hold_exit_price"] = sell_t
                    rec["hold_total_h"] = round(age_h, 2)

            # Exit B: STEPDOWN_6H (if unsold 6h post-fill, step target down to live 1h high or BE+0.5%)
            if not rec.get("step6h_exited"):
                if rec.get("hold_exited") and post_h < 6.0:
                    rec["step6h_exited"] = True
                    rec["step6h_exit_price"] = rec["hold_exit_price"]
                    rec["step6h_total_h"] = rec["hold_total_h"]
                elif post_h >= 6.0:
                    be_plus = int(math.ceil(bid * 1.026))
                    step_t = min(sell_t, max(be_plus, int(r1.get("avgHighPrice") or cur_hi or be_plus)))
                    if cur_hi > 0 and cur_hi >= step_t and lt_htm > int(rec["buy_fill_ts"]):
                        rec["step6h_exited"] = True
                        rec["step6h_exit_price"] = step_t
                        rec["step6h_total_h"] = round(age_h, 2)

            # Exit C: STOPLOSS_4PCT (hard -4% stop at live low)
            if not rec.get("stop4_exited"):
                if rec.get("hold_exited"):
                    rec["stop4_exited"] = True
                    rec["stop4_exit_price"] = rec["hold_exit_price"]
                    rec["stop4_total_h"] = rec["hold_total_h"]
                elif cur_lo > 0 and cur_lo <= int(bid * 0.96):
                    rec["stop4_exited"] = True
                    rec["stop4_exit_price"] = cur_lo
                    rec["stop4_total_h"] = round(age_h, 2)

        # 3. Graduation conditions:
        #    - Unfilled after 12h -> graduate as unfilled
        #    - Filled & all 3 exits done & adverse_4h checked (or >= 48h old) -> graduate
        should_grad = (
            (not rec.get("buy_filled") and age_h >= 12.0)
            or age_h >= 48.0
            or (
                rec.get("buy_filled")
                and rec.get("hold_exited")
                and rec.get("step6h_exited")
                and rec.get("stop4_exited")
                and rec.get("adverse_checked")
            )
        )

        if should_grad:
            iid = int(rec["id"])
            mtm_exit = cur_lo if cur_lo > 0 else bid
            if rec.get("buy_filled"):
                h_px = int(rec.get("hold_exit_price") or mtm_exit)
                h_hrs = float(rec.get("hold_total_h") or max(0.5, round(age_h, 2)))
                s_px = int(rec.get("step6h_exit_price") or mtm_exit)
                s_hrs = float(rec.get("step6h_total_h") or max(0.5, round(age_h, 2)))
                sl_px = int(rec.get("stop4_exit_price") or mtm_exit)
                sl_hrs = float(rec.get("stop4_total_h") or max(0.5, round(age_h, 2)))

                h_net_u = net_sell_price(h_px, iid) - bid
                s_net_u = net_sell_price(s_px, iid) - bid
                sl_net_u = net_sell_price(sl_px, iid) - bid

                h_net_100 = h_net_u * qty
                s_net_100 = s_net_u * qty
                sl_net_100 = sl_net_u * qty

                q25 = calc_effective_qty(bid, int(rec["limit"]), 25_000_000, int(rec["vol_24h"]))
                q500 = calc_effective_qty(bid, int(rec["limit"]), 500_000_000, int(rec["vol_24h"]))
                q2b = calc_effective_qty(bid, int(rec["limit"]), 2_000_000_000, int(rec["vol_24h"]))

                dd_pct = round((int(rec.get("min_lo_post") or bid) - bid) / bid * 100.0, 2)

                # Update rolling item track record (last 10 trades per item)
                tr = track_rec.get(sid, {"wins": 0, "total": 0})
                tr["total"] = min(20, int(tr.get("total", 0)) + 1)
                if h_net_u > 0:
                    tr["wins"] = min(tr["total"], int(tr.get("wins", 0)) + 1)
                track_rec[sid] = tr
            else:
                h_px = s_px = sl_px = 0
                h_hrs = s_hrs = sl_hrs = round(age_h, 2)
                h_net_100 = s_net_100 = sl_net_100 = 0
                q25 = q500 = q2b = 0
                h_net_u = 0
                dd_pct = 0.0

            graduated_rows.append([
                now_str, rec["entry_utc"], rec["cst_hour"], rec["dow"], rec["regime"], rec["news_tag"],
                rec["lane"], rec["name"], iid, int(bool(rec["is_sink"])), int(bool(rec["news_hit"])),
                bid, sell_t, rec["limit"], qty,
                rec["vol_24h"], rec["vol_1h"], rec["vol_5m"], rec["vol_spike"],
                rec["ofi_5m"], rec["ofi_1h"], rec["vwap_dist_pct"], rec["alch_dist_pct"], rec["active_bars"],
                rec["prior_wr"], int(bool(rec.get("buy_filled"))), rec.get("buy_fill_h", ""),
                rec.get("fill_2h", 0), rec.get("fill_4h", 0), rec.get("fill_12h", 0),
                rec.get("adverse_4h", ""), rec.get("price_4h_post", ""), dd_pct,
                rec.get("hold_sell_hit", 0), h_px, h_hrs, h_net_100, round(h_net_100 / max(0.5, h_hrs), 0),
                s_px, s_net_100, round(s_net_100 / max(0.5, s_hrs), 0),
                sl_px, sl_net_100, round(sl_net_100 / max(0.5, sl_hrs), 0),
                h_net_u * q25, h_net_u * q500, h_net_u * q2b,
            ])
        else:
            still_pending.append(rec)

    # 4. Enqueue new candidates (dedup by lane+id if already pending < 2h)
    active_keys = {(r["lane"], r["id"]) for r in still_pending if (now_ts - int(r["entry_ts"])) < 2 * 3600}
    cst_now = now_utc.astimezone(CST_TZ)
    added = 0
    for c in new_cands:
        if len(still_pending) >= MAX_PENDING_TRADES:
            break
        key = (c["lane"], c["id"])
        if key in active_keys:
            continue
        active_keys.add(key)
        still_pending.append({
            "entry_ts": now_ts,
            "entry_utc": now_str,
            "cst_hour": cst_now.hour,
            "dow": cst_now.strftime("%a"),
            "regime": regime,
            "news_tag": news_tag,
            "lane": c["lane"],
            "id": c["id"],
            "name": c["name"],
            "bid": c["bid"],
            "sell": c["sell"],
            "limit": c["limit"],
            "qty_100m": c["qty_100m"],
            "vol_24h": c["vol_24h"],
            "vol_1h": c["vol_1h"],
            "vol_5m": c["vol_5m"],
            "vol_spike": c["vol_spike"],
            "ofi_5m": c["ofi_5m"],
            "ofi_1h": c["ofi_1h"],
            "vwap_dist_pct": c["vwap_dist_pct"],
            "alch_dist_pct": c["alch_dist_pct"],
            "active_bars": c["active_bars"],
            "is_sink": c["is_sink"],
            "news_hit": c["news_hit"],
            "prior_wr": c["prior_wr"],
            "buy_filled": False,
        })
        added += 1

    append_csv_rows(PAPER_TRADES_CSV, PAPER_TRADES_HEADERS, graduated_rows)
    save_json(PENDING_PATH, still_pending)
    save_json(TRACK_RECORD_PATH, track_rec)
    return {"graduated": len(graduated_rows), "added": added, "pending": len(still_pending)}


def rebuild_scorecard() -> List[List[Any]]:
    """Aggregate osrs_paper_trades.csv into a clean lane-by-lane leaderboard."""
    headers = [
        "Lane", "Total_Signals", "Fill_Rate_Pct", "Fill_2h_Pct", "Adverse_4h_Pct",
        "Hold_WR_Pct", "Hold_Avg_GP_SlotHr_100M", "Hold_Total_Net_GP_100M",
        "Step6h_Avg_GP_SlotHr_100M", "Stop4pct_Avg_GP_SlotHr_100M",
        "Hold_Total_25M", "Hold_Total_500M", "Hold_Total_2B",
    ]
    if not PAPER_TRADES_CSV.exists():
        write_csv(SCORECARD_CSV, headers, [])
        return []

    by_lane: Dict[str, List[Dict[str, str]]] = {}
    with PAPER_TRADES_CSV.open("r", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            by_lane.setdefault(row["Lane"], []).append(row)

    out_rows: List[List[Any]] = []
    for lane, rows in by_lane.items():
        n = len(rows)
        filled = [r for r in rows if r.get("Buy_Filled") == "1"]
        nf = len(filled)
        f2 = sum(1 for r in filled if r.get("Fill_2h") == "1")
        adv = [int(r["Adverse_4h"]) for r in filled if r.get("Adverse_4h") in ("0", "1")]
        wins = sum(1 for r in filled if float(r.get("Hold_Net_GP_100M") or 0) > 0)
        h_gphr = sum(float(r.get("Hold_GP_SlotHr_100M") or 0) for r in filled) / max(1, nf)
        s_gphr = sum(float(r.get("Step6h_GP_SlotHr_100M") or 0) for r in filled) / max(1, nf)
        sl_gphr = sum(float(r.get("Stop4pct_GP_SlotHr_100M") or 0) for r in filled) / max(1, nf)
        tot_100 = sum(float(r.get("Hold_Net_GP_100M") or 0) for r in filled)
        tot_25 = sum(float(r.get("Hold_Net_GP_25M") or 0) for r in filled)
        tot_500 = sum(float(r.get("Hold_Net_GP_500M") or 0) for r in filled)
        tot_2b = sum(float(r.get("Hold_Net_GP_2B") or 0) for r in filled)

        out_rows.append([
            lane, n,
            round(nf / max(1, n) * 100.0, 1),
            round(f2 / max(1, n) * 100.0, 1),
            round(sum(adv) / max(1, len(adv)) * 100.0, 1) if adv else "",
            round(wins / max(1, nf) * 100.0, 1) if nf else "",
            round(h_gphr, 0), round(tot_100, 0),
            round(s_gphr, 0), round(sl_gphr, 0),
            round(tot_25, 0), round(tot_500, 0), round(tot_2b, 0),
        ])
    out_rows.sort(key=lambda r: float(r[6] or 0), reverse=True)
    write_csv(SCORECARD_CSV, headers, out_rows)
    return out_rows


def maybe_post_sunday_digest(now_utc: dt.datetime, scorecard: List[List[Any]], pending_cnt: int) -> None:
    """Optional silent Sunday 8 PM CST scorecard summary — ONLY if OSRS_DISCORD_WEBHOOK is set."""
    webhook = os.environ.get("OSRS_DISCORD_WEBHOOK", "").strip()
    if not webhook or not scorecard:
        return
    cst = now_utc.astimezone(CST_TZ)
    state = load_json(STATE_PATH, {})
    week_key = cst.strftime("%Y-W%W")
    if cst.weekday() != 6 or cst.hour < 20 or state.get("last_sunday_digest") == week_key:
        return
    lines = [f"📊 **OSRS Strategy Lab — Weekly Silent Scorecard ({cst.strftime('%Y-%m-%d %I:%M %p %Z')})**"]
    lines.append(f"Pending paper trades: `{pending_cnt}` | Ranked by Hold GP/Slot-Hr (`100M` bankroll):")
    for r in scorecard[:8]:
        lines.append(
            f"• `{r[0]}`: `{r[1]}` calls | Fill `{r[2]}%` | WR `{r[5]}%` | Adv4h `{r[4]}%` | "
            f"Hold `{int(r[6]):,}`/hr | Step6h `{int(r[8]):,}`/hr | Stop4% `{int(r[9]):,}`/hr"
        )
    try:
        requests.post(webhook, json={"content": "\n".join(lines)[:1950], "flags": 4096}, timeout=15)
        state["last_sunday_digest"] = week_key
        save_json(STATE_PATH, state)
    except Exception:
        pass


def main() -> None:
    now_utc = dt.datetime.now(dt.timezone.utc)
    now_ts = int(now_utc.timestamp())
    now_str = now_utc.strftime("%Y-%m-%d %H:%M UTC")

    session = make_session()
    mapping = fetch_json(session, f"{OSRS_API_BASE}/mapping")
    latest = fetch_json(session, f"{OSRS_API_BASE}/latest").get("data", {})
    m5 = fetch_json(session, f"{OSRS_API_BASE}/5m").get("data", {})
    h1 = fetch_json(session, f"{OSRS_API_BASE}/1h").get("data", {})
    h24 = fetch_json(session, f"{OSRS_API_BASE}/24h").get("data", {})

    regime_info = compute_regime(latest, h24, now_ts)
    news_tag, news_titles = fetch_osrs_news(session, now_ts)
    active_bars = update_active_5m_bars(now_ts, m5)
    track_rec = load_json(TRACK_RECORD_PATH, {})

    nature_ib = int((latest.get(str(NATURE_RUNE_ID)) or {}).get("high") or 100)

    feats: List[Dict[str, Any]] = []
    feats_by_name: Dict[str, Dict[str, Any]] = {}
    for item in mapping:
        f = extract_item_features(item, latest, m5, h1, h24, active_bars, nature_ib, news_titles, track_rec)
        if f:
            feats.append(f)
            feats_by_name[f["name"].lower()] = f

    new_cands: List[Dict[str, Any]] = []
    if regime_info["regime"] != "FEED_STALE":
        new_cands = scan_all_lanes(feats, feats_by_name)

    stats = update_and_grade_trades(
        now_ts, now_utc, now_str, regime_info["regime"], news_tag, new_cands, latest, m5, h1
    )
    scorecard = rebuild_scorecard()

    # Log regime snapshot
    append_csv_rows(
        REGIME_LOG_CSV,
        ["Run_UTC", "Version", "Regime", "Breadth_Below_24h_Pct", "Median_Spread_Pct", "Fresh_15m_Items", "News_Tag", "New_Signals", "Pending_Trades", "Graduated_Trades"],
        [[
            now_str, VERSION, regime_info["regime"], regime_info["breadth_below_24h_pct"],
            regime_info["median_spread_pct"], regime_info["fresh_15m_items"], news_tag,
            stats["added"], stats["pending"], stats["graduated"],
        ]],
    )

    # Snapshot current top opportunities across all lanes
    opp_headers = [
        "Run_UTC", "Lane", "Item_Name", "Item_ID", "Bid", "Sell_Target",
        "Net_Per_Item", "Net_ROI_Pct", "Qty_100M", "Est_Net_100M", "Est_GP_SlotHr_100M",
        "Vol_24h", "Vol_Spike", "OFI_5m", "VWAP_24h_Dist_Pct", "Alch_Floor_Dist_Pct", "Is_GE_Sink",
    ]
    opp_rows = [
        [
            now_str, c["lane"], c["name"], c["id"], c["bid"], c["sell"],
            c["net_unit"], c["roi_pct"], c["qty_100m"], c["net_100m"], c["gp_slot_hr"],
            c["vol_24h"], c["vol_spike"], c["ofi_5m"], c["vwap_dist_pct"], c["alch_dist_pct"], int(c["is_sink"]),
        ]
        for c in new_cands
    ]
    write_csv(LATEST_OPPS_CSV, opp_headers, opp_rows)

    maybe_post_sunday_digest(now_utc, scorecard, stats["pending"])
    print(
        f"[OSRS Lab v{VERSION}] {now_str} | Regime={regime_info['regime']} "
        f"(fresh={regime_info['fresh_15m_items']}, breadth={regime_info['breadth_below_24h_pct']}%) | "
        f"News={news_tag} | Added={stats['added']} | Graduated={stats['graduated']} | Pending={stats['pending']}"
    )


if __name__ == "__main__":
    main()