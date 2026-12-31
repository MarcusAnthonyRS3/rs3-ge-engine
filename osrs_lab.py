#!/usr/bin/env python3
"""
OSRS Quant Strategy Lab — v1.2.0 (Full-Spectrum Zero-Risk Data Collection & ML Dataset Engine)
==============================================================================================
Runs silently every 15 minutes on GitHub Actions against the live OSRS Wiki Real-Time
Prices API (/api/v1/osrs) + OSRS News RSS feed.

Core Design (grounded in post-May-2025 2% GE tax empirical studies):
  1. Exact OSRS GE Tax: 2% floored per item, hard-capped at 5,000,000 GP (at 250M+),
     0 GP tax on items < 50 GP, Bond (13190) hard-excluded.
  2. 12 Hedged Strategy & Control Lanes tested in parallel every run:
       - SUB50_TAXFREE          : <50 GP tax-exempt high-volume items
       - TRACK_4H_FLIP          : 50 GP-250M, 2.5%-15% spread, two-sided liquidity,
                                  true rolling 20-trade item track-record weighted
       - BOT_DUMP_REBOUND       : High-vol drops -6% to -25% below 24h VWAP (non-nerf, >=50 GP)
       - PVM_SWING_USUAL        : 1M-250M PvM gear at usual bid (A/B control)
       - PVM_SWING_LOWBALL_1PCT : Same PvM gear at -1% bid (adverse-selection A/B)
       - PVM_SWING_NEAR_TOP_025PCT : Same PvM gear at +0.25% near-top-of-book bid (fill-speed A/B)
       - TAXCAP_MEGA_250M       : 250M-2.147B+ mega-rares & raids gear (5M tax cap)
       - DECANT_ARB_FREE        : Dynamic Bob Barter (1)/(2)/(3) -> (4) potion decants
       - ZAHUR_UNF_ARB          : Dynamic Zahur instant unfinished potions (herb + vial + 200 GP)
       - HIGH_ALCH_ARB          : Dynamic High Alch floor arbs (0% GE tax on alch exit)
       - ASSEMBLE_UNPACK_ARB    : 56 verified Godsword, Zenyte, Boots, High-Ticket PvM,
                                  Zulrah Scale Dismantle, & 17 Armour/Cannon Set Pack/Unpack arbs
       - EXPLORATION_RANDOM     : Unbiased random liquid control sample (5/run) for ML training
  3. Strict Pessimistic Multi-Leg Fill Simulator (v1.1.0 fixes):
       - Buy fills ONLY on subsequent 5m avgLowPrice <= bid with volume (or newer latest low)
       - Sell fills NEVER trigger on the same tick as buy fill (strictly subsequent run)
       - Multi-leg arbs grade buy/sell fills against live component leg sums & per-leg tax
       - Rolling 20-trade item track record uses a true sliding window (zero 1.0 drift)
       - A/B grades 3 exit rules (HOLD_TARGET, STEPDOWN_6H, STOPLOSS_4PCT) & 3 entry
         timeouts (2h, 4h, 12h) across 4 simulated bankrolls (25M, 100M, 500M, 2B)
  4. 100% isolated under data_osrs/ and 100% schema-compatible with v1.0.0 CSVs.
"""

from __future__ import annotations

import csv
import datetime as dt
import json
import math
import os
import random
import re
import time
import xml.etree.ElementTree as ET
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple
from zoneinfo import ZoneInfo

import requests

VERSION = "1.2.0"
OSRS_API_BASE = "https://prices.runescape.wiki/api/v1/osrs"
OSRS_NEWS_RSS = "https://secure.runescape.com/m=news/latest_news.rss?oldschool=true"
USER_AGENT = (
    os.environ.get("OSRS_USER_AGENT")
    or "OSRS-Quant-Strategy-Lab/1.2 (https://github.com/MarcusAnthonyRS3/rs3-ge-engine)"
)
CST_TZ = ZoneInfo("America/Chicago")

ROOT_DIR = Path(os.environ.get("OSRS_LAB_DIR", "data_osrs"))
ROOT_DIR.mkdir(parents=True, exist_ok=True)

PENDING_PATH = ROOT_DIR / "pending_trades.json"
TRACK_RECORD_PATH = ROOT_DIR / "item_track_record.json"
ACTIVE_5M_BARS_PATH = ROOT_DIR / "active_5m_bars.json"
NEWS_CACHE_PATH = ROOT_DIR / "news_cache.json"
STATE_PATH = ROOT_DIR / "lab_state.json"
HEATMAP_PATH = ROOT_DIR / "osrs_hour_heatmap.json"

PAPER_TRADES_CSV = ROOT_DIR / "osrs_paper_trades.csv"
SCORECARD_CSV = ROOT_DIR / "osrs_strategy_scorecard.csv"
REGIME_LOG_CSV = ROOT_DIR / "osrs_regime_log.csv"
LATEST_OPPS_CSV = ROOT_DIR / "osrs_latest_opportunities.csv"

BOND_ITEM_ID = 13190
NATURE_RUNE_ID = 561
TAX_CAP_GP = 5_000_000
ZAHUR_FEE_GP = 200
BANKROLLS = [25_000_000, 100_000_000, 500_000_000, 2_000_000_000]
MAX_PENDING_TRADES = 1200
MAX_NEW_PER_LANE_PER_RUN = 8
MAX_EXPLORATION_PER_RUN = 5

# Curated Jagex OSRS GE Tax Item-Sink watchlist (high-value uniques backed by GE deletion)
GE_ITEM_SINK_NAMES = {
    "twisted bow", "scythe of vitur (uncharged)", "tumeken's shadow (uncharged)",
    "elysian spirit shield", "elysian sigil", "arcane sigil", "spectral sigil",
    "torva full helm", "torva platebody", "torva platelegs",
    "ancestral hat", "ancestral robe top", "ancestral robe bottom",
    "masori mask", "masori body", "masori chaps",
    "inquisitor's great helm", "inquisitor's hauberk", "inquisitor's plateskirt",
    "inquisitor's mace", "harmonised orb", "eldritch orb", "volatile orb",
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

# Curated multi-leg OSRS assembly, dismantle, & set pack/unpack recipes (all names verified lowercase)
# Format: (label, direction, primary_name, [(other_name, qty), ...])
# - ASSEMBLE / PACK : buy [(other_name, qty), ...] -> sell 1x primary_name
# - UNPACK          : buy 1x primary_name -> sell [(other_name, qty), ...]
# - DISMANTLE       : buy 1x primary_name -> sell [(other_name, qty), ...]
OSRS_ARB_RECIPES: List[Tuple[str, str, str, List[Tuple[str, int]]]] = [
    # Godswords (4)
    ("Armadyl godsword (Assemble)", "ASSEMBLE", "armadyl godsword", [("godsword blade", 1), ("armadyl hilt", 1)]),
    ("Bandos godsword (Assemble)", "ASSEMBLE", "bandos godsword", [("godsword blade", 1), ("bandos hilt", 1)]),
    ("Saradomin godsword (Assemble)", "ASSEMBLE", "saradomin godsword", [("godsword blade", 1), ("saradomin hilt", 1)]),
    ("Zamorak godsword (Assemble)", "ASSEMBLE", "zamorak godsword", [("godsword blade", 1), ("zamorak hilt", 1)]),
    # Zenyte jewelry (4)
    ("Amulet of torture (Craft)", "ASSEMBLE", "amulet of torture", [("zenyte", 1), ("onyx amulet", 1)]),
    ("Necklace of anguish (Craft)", "ASSEMBLE", "necklace of anguish", [("zenyte", 1), ("onyx necklace", 1)]),
    ("Tormented bracelet (Craft)", "ASSEMBLE", "tormented bracelet", [("zenyte", 1), ("onyx bracelet", 1)]),
    ("Ring of suffering (Craft)", "ASSEMBLE", "ring of suffering", [("zenyte", 1), ("onyx ring", 1)]),
    # Cerberus Boots (3)
    ("Primordial boots (Assemble)", "ASSEMBLE", "primordial boots", [("primordial crystal", 1), ("dragon boots", 1)]),
    ("Pegasian boots (Assemble)", "ASSEMBLE", "pegasian boots", [("pegasian crystal", 1), ("ranger boots", 1)]),
    ("Eternal boots (Assemble)", "ASSEMBLE", "eternal boots", [("eternal crystal", 1), ("infinity boots", 1)]),
    # High-Ticket PvM Assemblies (6)
    ("Dragon hunter lance (Assemble)", "ASSEMBLE", "dragon hunter lance", [("hydra's claw", 1), ("zamorakian hasta", 1)]),
    ("Kodai wand (Assemble)", "ASSEMBLE", "kodai wand", [("kodai insignia", 1), ("master wand", 1)]),
    ("Zaryte crossbow (Assemble)", "ASSEMBLE", "zaryte crossbow", [("nihil horn", 1), ("armadyl crossbow", 1), ("nihil shard", 250)]),
    ("Venator bow (Assemble)", "ASSEMBLE", "venator bow (uncharged)", [("venator shard", 5)]),
    ("Voidwaker (Assemble)", "ASSEMBLE", "voidwaker", [("voidwaker blade", 1), ("voidwaker gem", 1), ("voidwaker hilt", 1)]),
    ("Saturated heart (Imbue)", "ASSEMBLE", "saturated heart", [("imbued heart", 1), ("ancient essence", 150000)]),
    # Zulrah Scale Dismantles — zero-skill instant 20,000 scales (5)
    ("Tanzanite fang -> 20k Scales", "DISMANTLE", "tanzanite fang", [("zulrah's scales", 20000)]),
    ("Magic fang -> 20k Scales", "DISMANTLE", "magic fang", [("zulrah's scales", 20000)]),
    ("Serpentine visage -> 20k Scales", "DISMANTLE", "serpentine visage", [("zulrah's scales", 20000)]),
    ("Toxic blowpipe (empty) -> 20k Scales", "DISMANTLE", "toxic blowpipe (empty)", [("zulrah's scales", 20000)]),
    ("Serpentine helm -> 20k Scales", "DISMANTLE", "serpentine helm (uncharged)", [("zulrah's scales", 20000)]),
    # Armour & Utility Sets — Pack & Unpack tested separately (17 sets x 2 = 34)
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
    ("Guthan's armour set (Pack)", "PACK", "guthan's armour set", [
        ("guthan's helm", 1), ("guthan's platebody", 1), ("guthan's chainskirt", 1), ("guthan's warspear", 1)
    ]),
    ("Guthan's armour set (Unpack)", "UNPACK", "guthan's armour set", [
        ("guthan's helm", 1), ("guthan's platebody", 1), ("guthan's chainskirt", 1), ("guthan's warspear", 1)
    ]),
    ("Verac's armour set (Pack)", "PACK", "verac's armour set", [
        ("verac's helm", 1), ("verac's brassard", 1), ("verac's plateskirt", 1), ("verac's flail", 1)
    ]),
    ("Verac's armour set (Unpack)", "UNPACK", "verac's armour set", [
        ("verac's helm", 1), ("verac's brassard", 1), ("verac's plateskirt", 1), ("verac's flail", 1)
    ]),
    ("Torag's armour set (Pack)", "PACK", "torag's armour set", [
        ("torag's helm", 1), ("torag's platebody", 1), ("torag's platelegs", 1), ("torag's hammers", 1)
    ]),
    ("Torag's armour set (Unpack)", "UNPACK", "torag's armour set", [
        ("torag's helm", 1), ("torag's platebody", 1), ("torag's platelegs", 1), ("torag's hammers", 1)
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
    ("Torva armour set (Pack)", "PACK", "torva armour set", [
        ("torva full helm", 1), ("torva platebody", 1), ("torva platelegs", 1)
    ]),
    ("Torva armour set (Unpack)", "UNPACK", "torva armour set", [
        ("torva full helm", 1), ("torva platebody", 1), ("torva platelegs", 1)
    ]),
    ("Masori armour set (f) (Pack)", "PACK", "masori armour set (f)", [
        ("masori mask (f)", 1), ("masori body (f)", 1), ("masori chaps (f)", 1)
    ]),
    ("Masori armour set (f) (Unpack)", "UNPACK", "masori armour set (f)", [
        ("masori mask (f)", 1), ("masori body (f)", 1), ("masori chaps (f)", 1)
    ]),
    ("Virtus armour set (Pack)", "PACK", "virtus armour set", [
        ("virtus mask", 1), ("virtus robe top", 1), ("virtus robe bottom", 1)
    ]),
    ("Virtus armour set (Unpack)", "UNPACK", "virtus armour set", [
        ("virtus mask", 1), ("virtus robe top", 1), ("virtus robe bottom", 1)
    ]),
    ("Inquisitor's armour set (Pack)", "PACK", "inquisitor's armour set", [
        ("inquisitor's great helm", 1), ("inquisitor's hauberk", 1), ("inquisitor's plateskirt", 1)
    ]),
    ("Inquisitor's armour set (Unpack)", "UNPACK", "inquisitor's armour set", [
        ("inquisitor's great helm", 1), ("inquisitor's hauberk", 1), ("inquisitor's plateskirt", 1)
    ]),
    ("Obsidian armour set (Pack)", "PACK", "obsidian armour set", [
        ("obsidian helmet", 1), ("obsidian platebody", 1), ("obsidian platelegs", 1)
    ]),
    ("Obsidian armour set (Unpack)", "UNPACK", "obsidian armour set", [
        ("obsidian helmet", 1), ("obsidian platebody", 1), ("obsidian platelegs", 1)
    ]),
    ("Dwarf cannon set (Pack)", "PACK", "dwarf cannon set", [
        ("cannon base", 1), ("cannon stand", 1), ("cannon barrels", 1), ("cannon furnace", 1)
    ]),
    ("Dwarf cannon set (Unpack)", "UNPACK", "dwarf cannon set", [
        ("cannon base", 1), ("cannon stand", 1), ("cannon barrels", 1), ("cannon furnace", 1)
    ]),
]

# Zahur instant unfinished potion mapping: (unf_name_lower, clean_herb_lower, vial_name_lower)
ZAHUR_UNF_RECIPES: List[Tuple[str, str, str]] = [
    ("guam potion (unf)", "guam leaf", "vial of water"),
    ("marrentill potion (unf)", "marrentill", "vial of water"),
    ("tarromin potion (unf)", "tarromin", "vial of water"),
    ("harralander potion (unf)", "harralander", "vial of water"),
    ("ranarr potion (unf)", "ranarr weed", "vial of water"),
    ("toadflax potion (unf)", "toadflax", "vial of water"),
    ("irit potion (unf)", "irit leaf", "vial of water"),
    ("avantoe potion (unf)", "avantoe", "vial of water"),
    ("kwuarm potion (unf)", "kwuarm", "vial of water"),
    ("snapdragon potion (unf)", "snapdragon", "vial of water"),
    ("cadantine potion (unf)", "cadantine", "vial of water"),
    ("lantadyme potion (unf)", "lantadyme", "vial of water"),
    ("dwarf weed potion (unf)", "dwarf weed", "vial of water"),
    ("torstol potion (unf)", "torstol", "vial of water"),
    ("huasca potion (unf)", "huasca", "vial of water"),
    ("cadantine blood potion (unf)", "cadantine", "vial of blood"),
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
        with path.open("r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return default


def save_json(path: Path, obj: Any) -> None:
    with path.open("w", encoding="utf-8") as f:
        json.dump(obj, f, separators=(",", ":"))


def append_csv_rows(path: Path, headers: List[str], rows: List[List[Any]]) -> None:
    if not rows:
        return
    need_header = not path.exists() or path.stat().st_size == 0
    with path.open("a", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        if need_header:
            w.writerow(headers)
        w.writerows(rows)


def write_csv(path: Path, headers: List[str], rows: List[List[Any]]) -> None:
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(headers)
        w.writerows(rows)


def make_session() -> requests.Session:
    s = requests.Session()
    s.headers.update({"User-Agent": USER_AGENT, "Accept": "application/json"})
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
    return {}


def fetch_osrs_news(session: requests.Session, now_ts: int) -> Tuple[str, List[str]]:
    """Fetch OSRS news RSS (cached 6h) to detect Wednesday updates / nerf / buff / boss catalysts."""
    cache = load_json(NEWS_CACHE_PATH, {})
    if cache and (now_ts - int(cache.get("ts", 0))) < 6 * 3600:
        return str(cache.get("tag", "NONE")), list(cache.get("titles", []))

    titles: List[str] = []
    tag = "NONE"
    try:
        r = session.get(OSRS_NEWS_RSS, timeout=15)
        if r.status_code == 200 and r.text.strip():
            root = ET.fromstring(r.text)
            for item in root.findall(".//item")[:8]:
                t = (item.findtext("title") or "").strip()
                if t:
                    titles.append(t.lower())
            joined = " | ".join(titles[:3])
            if any(k in joined for k in ("balance", "rebalance", "nerf", "buff", "changes", "tweaks")):
                tag = "BALANCE_NEWS"
            elif any(k in joined for k in ("raid", "boss", "quest", "varlamore", "sailing", "delve", "update")):
                tag = "CONTENT_NEWS"
            elif any(k in joined for k in ("poll", "blog", "gazette")):
                tag = "POLL_BLOG"
    except Exception:
        pass

    save_json(NEWS_CACHE_PATH, {"ts": now_ts, "tag": tag, "titles": titles})
    return tag, titles


def update_active_5m_bars(now_ts: int, m5: Dict[str, Any]) -> Dict[str, int]:
    """Maintain rolling 4h window of how many 5m runs each item had two-sided prints."""
    state = load_json(ACTIVE_5M_BARS_PATH, {"runs": []})
    runs: List[Dict[str, Any]] = state.get("runs", [])
    cutoff = now_ts - 4 * 3600
    runs = [r for r in runs if int(r.get("ts", 0)) >= cutoff]

    active_ids: List[str] = []
    for sid, row in m5.items():
        if (row.get("highPriceVolume") or 0) > 0 and (row.get("lowPriceVolume") or 0) > 0:
            active_ids.append(sid)
    runs.append({"ts": now_ts, "ids": active_ids})
    save_json(ACTIVE_5M_BARS_PATH, {"runs": runs[-20:]})

    counts: Dict[str, int] = {}
    for r in runs:
        for sid in r.get("ids", []):
            counts[sid] = counts.get(sid, 0) + 1
    return counts


def compute_regime(latest: Dict[str, Any], h24: Dict[str, Any], now_ts: int) -> Dict[str, Any]:
    """Classify overall OSRS GE regime from breadth, median spread, and feed freshness."""
    fresh_15m = 0
    below_24h = 0
    compared = 0
    spreads: List[float] = []

    for sid, lt in latest.items():
        hi = lt.get("high") or 0
        lo = lt.get("low") or 0
        ht = lt.get("highTime") or 0
        ltm = lt.get("lowTime") or 0
        if max(ht, ltm) >= now_ts - 900:
            fresh_15m += 1
        if hi > 0 and lo > 0 and hi >= lo:
            r24 = h24.get(sid)
            if r24:
                v24 = (r24.get("highPriceVolume") or 0) + (r24.get("lowPriceVolume") or 0)
                avg24_h = r24.get("avgHighPrice") or 0
                avg24_l = r24.get("avgLowPrice") or 0
                if v24 >= 100 and avg24_h > 0 and avg24_l > 0:
                    mid_now = (hi + lo) / 2.0
                    mid_24 = (avg24_h + avg24_l) / 2.0
                    compared += 1
                    if mid_now < mid_24:
                        below_24h += 1
                    sp = (hi - lo) / lo * 100.0
                    if 0.0 <= sp <= 50.0:
                        spreads.append(sp)

    breadth = round((below_24h / compared * 100.0), 1) if compared > 0 else 50.0
    spreads.sort()
    med_spread = round(spreads[len(spreads) // 2], 2) if spreads else 0.0

    if fresh_15m < 250:
        regime = "FEED_STALE"
    elif breadth >= 68.0:
        regime = "BROAD_SELLOFF"
    elif breadth <= 32.0:
        regime = "BROAD_RALLY"
    elif med_spread >= 5.5:
        regime = "WIDE_VOLATILITY"
    else:
        regime = "NORMAL_CHOP"

    return {
        "regime": regime,
        "fresh_15m_items": fresh_15m,
        "breadth_below_24h_pct": breadth,
        "median_spread_pct": med_spread,
    }


def get_item_prior_wr(track_rec: Dict[str, Any], sid: str) -> Tuple[float, int]:
    """Read true rolling 20-trade win rate (backward-compatible with v1.0.0 {wins, total})."""
    tr = track_rec.get(sid)
    if not tr:
        return 0.5, 0
    recent = tr.get("recent")
    if isinstance(recent, list):
        n = len(recent)
        return (round(sum(int(x) for x in recent) / n, 3), n) if n >= 2 else (0.5, n)
    tot = int(tr.get("total", 0))
    wins = int(tr.get("wins", 0))
    return (round(wins / tot, 3), tot) if tot >= 2 else (0.5, tot)


def record_item_outcome(track_rec: Dict[str, Any], sid: str, is_win: bool) -> None:
    """Append binary win/loss to a true sliding 20-trade window (never drifts to 1.0)."""
    tr = track_rec.get(sid)
    if isinstance(tr, dict) and isinstance(tr.get("recent"), list):
        recent = [int(x) for x in tr["recent"]]
    elif isinstance(tr, dict) and int(tr.get("total", 0)) > 0:
        tot = min(20, int(tr.get("total", 0)))
        wins = min(tot, int(tr.get("wins", 0)))
        recent = [1] * wins + [0] * (tot - wins)
    else:
        recent = []
    recent.append(1 if is_win else 0)
    recent = recent[-20:]
    track_rec[sid] = {"recent": recent, "wins": sum(recent), "total": len(recent)}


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

    prior_wr, prior_n = get_item_prior_wr(track_rec, sid)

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
        "highalch": highalch,
        "alch_floor": alch_floor,
        "alch_dist_pct": alch_dist_pct,
        "active_bars": int(active_bars.get(sid, 0)),
        "is_sink": is_sink,
        "news_hit": news_hit,
        "prior_wr": prior_wr,
        "prior_n": prior_n,
    }


def make_candidate(
    lane: str,
    f: Dict[str, Any],
    bid: int,
    sell: int,
    est_hold_h: float,
    arb_legs: Optional[Dict[str, Any]] = None,
    override_net_unit: Optional[int] = None,
    allow_negative: bool = False,
) -> Optional[Dict[str, Any]]:
    if bid <= 0 or sell <= 0:
        return None
    if override_net_unit is not None:
        net_u = int(override_net_unit)
    elif arb_legs and arb_legs.get("alch_exit"):
        net_u = sell - bid  # 0% GE tax on High Alch
    else:
        net_u = net_sell_price(sell, f["id"]) - bid

    if not allow_negative and net_u <= 0:
        return None
    roi_pct = round(net_u / bid * 100.0, 2)
    qty_100m = calc_effective_qty(bid, f["limit"], 100_000_000, f["vol_24h"])
    qty_2b = calc_effective_qty(bid, f["limit"], 2_000_000_000, f["vol_24h"])
    if qty_100m <= 0 and (lane != "TAXCAP_MEGA_250M" or qty_2b <= 0):
        return None
    net_100m = net_u * qty_100m
    gp_slot_hr = round(net_100m / max(0.5, est_hold_h), 0)
    return {
        "lane": lane,
        "id": f["id"],
        "name": f["name"],
        "bid": int(bid),
        "sell": int(sell),
        "net_unit": int(net_u),
        "roi_pct": roi_pct,
        "limit": f["limit"],
        "qty_100m": qty_100m,
        "net_100m": net_100m,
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
        "arb_legs": arb_legs,
    }


def scan_decant_arbs(feats_by_name: Dict[str, Dict[str, Any]]) -> List[Dict[str, Any]]:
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
            ratio = 4.0 / dose
            comp_cost_pess = int(math.ceil(src["hi"] * ratio))
            sell_4_pess = f4["avg1_h"] if f4["avg1_h"] > 0 else f4["hi"]
            if sell_4_pess <= comp_cost_pess:
                continue
            arb_legs = {
                "buy": [[src["id"], ratio]],
                "sell": [[f4["id"], 1.0]],
                "npc_fee": 0,
                "alch_exit": False,
            }
            cand = make_candidate(
                "DECANT_ARB_FREE",
                f4,
                bid=comp_cost_pess,
                sell=sell_4_pess,
                est_hold_h=1.5,
                arb_legs=arb_legs,
            )
            if cand and cand["net_100m"] >= 150_000 and cand["roi_pct"] <= 35.0:
                cand["name"] = f"{src['name']} -> {f4['name']}"
                out.append(cand)
    out.sort(key=lambda x: x["gp_slot_hr"], reverse=True)
    return out[:MAX_NEW_PER_LANE_PER_RUN]


def scan_zahur_unf_arbs(feats_by_name: Dict[str, Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Dynamically scan Zahur instant unfinished potions (clean herb + vial + 200 GP -> unf)."""
    out: List[Dict[str, Any]] = []
    for unf_name, herb_name, vial_name in ZAHUR_UNF_RECIPES:
        unf = feats_by_name.get(unf_name)
        herb = feats_by_name.get(herb_name)
        vial = feats_by_name.get(vial_name)
        if not unf or not herb or not vial:
            continue
        if unf["vol_24h"] < 500 or herb["vol_24h"] < 500:
            continue
        comp_cost = herb["hi"] + vial["hi"] + ZAHUR_FEE_GP
        sell_px = unf["avg1_h"] if unf["avg1_h"] > 0 else unf["hi"]
        if net_sell_price(sell_px, unf["id"]) <= comp_cost:
            continue
        arb_legs = {
            "buy": [[herb["id"], 1.0], [vial["id"], 1.0]],
            "sell": [[unf["id"], 1.0]],
            "npc_fee": ZAHUR_FEE_GP,
            "alch_exit": False,
        }
        cand = make_candidate(
            "ZAHUR_UNF_ARB",
            unf,
            bid=comp_cost,
            sell=sell_px,
            est_hold_h=1.5,
            arb_legs=arb_legs,
        )
        if cand and cand["net_100m"] >= 100_000 and cand["roi_pct"] <= 35.0:
            cand["name"] = f"Zahur: {herb['name']} -> {unf['name']}"
            out.append(cand)
    out.sort(key=lambda x: x["gp_slot_hr"], reverse=True)
    return out[:MAX_NEW_PER_LANE_PER_RUN]


def scan_high_alch_arbs(feats: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Dynamically find liquid items trading below High Alch - Nature Rune (0% GE tax on alch)."""
    out: List[Dict[str, Any]] = []
    for f in feats:
        if f["alch_floor"] < 500 or f["vol_24h"] < 100 or f["lo"] <= 0:
            continue
        net_u = f["alch_floor"] - f["lo"]
        if net_u < 150:
            continue
        arb_legs = {
            "buy": [[f["id"], 1.0]],
            "sell": [],
            "npc_fee": 0,
            "alch_exit": True,
        }
        cand = make_candidate(
            "HIGH_ALCH_ARB",
            f,
            bid=f["lo"],
            sell=f["alch_floor"],
            est_hold_h=2.0,
            arb_legs=arb_legs,
            override_net_unit=net_u,
        )
        if cand and cand["net_100m"] >= 50_000 and cand["roi_pct"] <= 40.0:
            out.append(cand)
    out.sort(key=lambda x: x["gp_slot_hr"], reverse=True)
    return out[:MAX_NEW_PER_LANE_PER_RUN]


def scan_assemble_unpack_arbs(feats_by_name: Dict[str, Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Evaluate 56 verified Godsword, Zenyte, Boots, PvM, Zulrah Dismantle, & Set Pack/Unpack arbs."""
    out: List[Dict[str, Any]] = []
    for label, direction, fin_name, comps in OSRS_ARB_RECIPES:
        fin = feats_by_name.get(fin_name)
        if not fin or fin["vol_24h"] < 5:
            continue
        comp_feats: List[Tuple[Dict[str, Any], int]] = []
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
            cost = sum(cf["hi"] * cqty for cf, cqty in comp_feats)
            sell = fin["hi"]
            arb_legs = {
                "buy": [[cf["id"], float(cqty)] for cf, cqty in comp_feats],
                "sell": [[fin["id"], 1.0]],
                "npc_fee": 0,
                "alch_exit": False,
            }
            cand = make_candidate(
                "ASSEMBLE_UNPACK_ARB",
                fin,
                bid=cost,
                sell=sell,
                est_hold_h=2.0,
                arb_legs=arb_legs,
            )
        else:
            # UNPACK or DISMANTLE: buy 1x primary at IB, sell components paying per-item OSRS tax
            cost = fin["hi"]
            gross_comps = sum(cf["hi"] * cqty for cf, cqty in comp_feats)
            net_comps = sum(net_sell_price(cf["hi"], cf["id"]) * cqty for cf, cqty in comp_feats)
            if net_comps <= cost:
                continue
            arb_legs = {
                "buy": [[fin["id"], 1.0]],
                "sell": [[cf["id"], float(cqty)] for cf, cqty in comp_feats],
                "npc_fee": 0,
                "alch_exit": False,
            }
            cand = make_candidate(
                "ASSEMBLE_UNPACK_ARB",
                fin,
                bid=cost,
                sell=gross_comps,
                est_hold_h=2.5,
                arb_legs=arb_legs,
                override_net_unit=int(net_comps - cost),
            )
        if cand and cand["net_100m"] >= 150_000 and cand["roi_pct"] <= 35.0:
            cand["name"] = label
            out.append(cand)
    out.sort(key=lambda x: x["gp_slot_hr"], reverse=True)
    return out[:MAX_NEW_PER_LANE_PER_RUN]


def scan_all_lanes(
    feats: List[Dict[str, Any]],
    feats_by_name: Dict[str, Dict[str, Any]],
    now_ts: int,
) -> List[Dict[str, Any]]:
    lanes: Dict[str, List[Dict[str, Any]]] = {
        "SUB50_TAXFREE": [],
        "TRACK_4H_FLIP": [],
        "BOT_DUMP_REBOUND": [],
        "PVM_SWING_USUAL": [],
        "PVM_SWING_LOWBALL_1PCT": [],
        "PVM_SWING_NEAR_TOP_025PCT": [],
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

        # 2. TRACK_4H_FLIP: 50 GP - 250M (closes 50-99 GP dead-zone), 2.5%-15% spread
        if 50 <= lo < 250_000_000 and v24 >= 200 and v1 >= 10 and 2.5 <= spread_pct <= 15.0:
            if f["prior_wr"] >= 0.40:
                bid = f["avg1_l"] if f["avg1_l"] > 0 else lo
                sell = f["avg1_h"] if f["avg1_h"] > 0 else hi
                c = make_candidate("TRACK_4H_FLIP", f, bid=bid, sell=sell, est_hold_h=4.0)
                if c and 0.5 <= c["roi_pct"] <= 15.0 and c["net_100m"] >= 150_000:
                    c["_rank_score"] = c["gp_slot_hr"] * (0.5 + f["prior_wr"])
                    lanes["TRACK_4H_FLIP"].append(c)

        # 3. BOT_DUMP_REBOUND: >=50 GP, -6% to -25% below 24h VWAP, high vol, NOT a news nerf
        if lo >= 50 and v24 >= 500 and -25.0 <= f["vwap_dist_pct"] <= -6.0 and not f["news_hit"]:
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
                c_mega["_rank_score"] = c_mega["net_unit"] / 18.0
                lanes["TAXCAP_MEGA_250M"].append(c_mega)

    selected: List[Dict[str, Any]] = []
    for lname in ("SUB50_TAXFREE", "TRACK_4H_FLIP", "BOT_DUMP_REBOUND", "TAXCAP_MEGA_250M"):
        arr = lanes[lname]
        arr.sort(key=lambda x: x.get("_rank_score", x["gp_slot_hr"]), reverse=True)
        selected.extend(arr[:MAX_NEW_PER_LANE_PER_RUN])

    # Clone top PVM_SWING_USUAL picks into -1% lowball and +0.25% near-top-of-book A/B cohorts on the EXACT same items
    pvm_top = sorted(lanes["PVM_SWING_USUAL"], key=lambda x: x.get("_rank_score", x["gp_slot_hr"]), reverse=True)[:4]
    for c0 in pvm_top:
        selected.append(c0)
        f_item = feats_by_name.get(c0["name"].lower())
        if f_item:
            near_top_bid = min(c0["sell"] - 1, max(c0["bid"] + 1, int(round(c0["bid"] * 1.0025))))
            ab_specs = (
                (int(round(c0["bid"] * 0.99)), "PVM_SWING_LOWBALL_1PCT"),
                (near_top_bid, "PVM_SWING_NEAR_TOP_025PCT"),
            )
            for ab_bid, ab_lane in ab_specs:
                ab_c = make_candidate(ab_lane, f_item, bid=ab_bid, sell=c0["sell"], est_hold_h=12.0)
                if ab_c:
                    selected.append(ab_c)

    selected.extend(scan_decant_arbs(feats_by_name))
    selected.extend(scan_zahur_unf_arbs(feats_by_name))
    selected.extend(scan_high_alch_arbs(feats))
    selected.extend(scan_assemble_unpack_arbs(feats_by_name))

    # 12. EXPLORATION_RANDOM: unbiased control sample outside top picks so ML avoids selection bias
    picked_ids = {c["id"] for c in selected}
    pool = [
        f for f in feats
        if f["id"] not in picked_ids and f["lo"] >= 50 and f["hi"] > f["lo"] and f["vol_24h"] >= 50
    ]
    rng = random.Random(now_ts)
    rng.shuffle(pool)
    exp_added = 0
    for f in pool:
        if exp_added >= MAX_EXPLORATION_PER_RUN:
            break
        ec = make_candidate("EXPLORATION_RANDOM", f, bid=f["lo"], sell=f["hi"], est_hold_h=4.0, allow_negative=True)
        if ec:
            selected.append(ec)
            exp_added += 1

    return selected


def _eval_leg_prices(
    legs: List[List[Any]],
    latest: Dict[str, Any],
    m5: Dict[str, Any],
    h1: Dict[str, Any],
    side: str,
    after_ts: int,
) -> Tuple[int, int, bool]:
    """Evaluate aggregate live gross/net price across multi-leg arb components.

    Returns (gross_sum, net_sum_after_tax, has_fresh_print_after_ts).
    """
    gross_sum = 0.0
    net_sum = 0.0
    all_fresh = True
    for leg_id, leg_qty in legs:
        sid = str(int(leg_id))
        qty_f = float(leg_qty)
        lt = latest.get(sid, {})
        r5 = m5.get(sid, {})
        r1 = h1.get(sid, {})
        if side == "buy":
            px = int(r5.get("avgLowPrice") or lt.get("low") or r1.get("avgLowPrice") or 0)
            fresh = (int(r5.get("lowPriceVolume") or 0) > 0) or (int(lt.get("lowTime") or 0) > after_ts)
        else:
            px = int(r5.get("avgHighPrice") or lt.get("high") or r1.get("avgHighPrice") or 0)
            fresh = (int(r5.get("highPriceVolume") or 0) > 0) or (int(lt.get("highTime") or 0) > after_ts)
        if px <= 0:
            return 0, 0, False
        gross_sum += px * qty_f
        net_sum += net_sell_price(px, int(leg_id)) * qty_f
        if not fresh:
            all_fresh = False
    return int(round(gross_sum)), int(round(net_sum)), all_fresh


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
        arb_legs = rec.get("arb_legs")

        age_h = (now_ts - int(rec["entry_ts"])) / 3600.0
        bid = int(rec["bid"])
        sell_t = int(rec["sell"])
        qty = int(rec["qty_100m"])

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

        # For multi-leg arbs, evaluate live buy-leg & sell-leg composite prices
        is_multi_leg = bool(arb_legs and arb_legs.get("buy") and not arb_legs.get("alch_exit"))
        is_alch_exit = bool(arb_legs and arb_legs.get("alch_exit"))
        leg_buy_gross = 0
        leg_sell_gross = 0
        leg_sell_net = 0
        leg_buy_fresh = False
        leg_sell_fresh = False
        if is_multi_leg:
            npc_fee = int(arb_legs.get("npc_fee") or 0)
            b_gross, _, leg_buy_fresh = _eval_leg_prices(
                arb_legs["buy"], latest, m5, h1, "buy", int(rec["entry_ts"])
            )
            leg_buy_gross = b_gross + npc_fee if b_gross > 0 else 0
            if rec.get("buy_filled"):
                leg_sell_gross, leg_sell_net, leg_sell_fresh = _eval_leg_prices(
                    arb_legs["sell"], latest, m5, h1, "sell", int(rec["buy_fill_ts"])
                )
            else:
                leg_sell_gross, leg_sell_net, leg_sell_fresh = _eval_leg_prices(
                    arb_legs["sell"], latest, m5, h1, "sell", int(rec["entry_ts"])
                )

        # 1. Pessimistic BUY fill check (must occur strictly after entry_ts)
        buy_filled_this_tick = False
        if not rec.get("buy_filled"):
            if is_multi_leg:
                buy_hit = leg_buy_gross > 0 and leg_buy_gross <= bid and leg_buy_fresh and now_ts > int(rec["entry_ts"])
            else:
                buy_hit_5m = m5_lo > 0 and m5_lo <= bid and m5_lv >= max(1, int(qty * 0.05)) and now_ts > int(rec["entry_ts"])
                buy_hit_lt = lt_lo > 0 and lt_lo <= bid and lt_ltm > int(rec["entry_ts"])
                buy_hit = buy_hit_5m or buy_hit_lt
            if buy_hit:
                rec["buy_filled"] = True
                rec["buy_fill_ts"] = now_ts
                rec["buy_fill_h"] = round(age_h, 2)
                rec["fill_2h"] = 1 if age_h <= 2.0 else 0
                rec["fill_4h"] = 1 if age_h <= 4.0 else 0
                rec["fill_12h"] = 1 if age_h <= 12.0 else 0
                obs_lo = leg_buy_gross if (is_multi_leg and leg_buy_gross > 0) else (cur_lo if cur_lo > 0 else bid)
                rec["min_lo_post"] = obs_lo
                buy_filled_this_tick = True

        # 2. If buy filled on a PRIOR tick, advance adverse selection + 3 parallel exit strategies
        #    (Fix #1: NEVER allow sell exit on the exact same tick the buy filled!)
        if rec.get("buy_filled") and not buy_filled_this_tick:
            post_h = (now_ts - int(rec["buy_fill_ts"])) / 3600.0
            obs_lo = leg_buy_gross if (is_multi_leg and leg_buy_gross > 0) else cur_lo
            obs_hi = leg_sell_gross if (is_multi_leg and leg_sell_gross > 0) else cur_hi
            if obs_lo > 0:
                rec["min_lo_post"] = min(int(rec.get("min_lo_post") or obs_lo), obs_lo)

            # 4h post-fill adverse selection check
            if post_h >= 4.0 and not rec.get("adverse_checked"):
                rec["adverse_checked"] = True
                p4 = obs_lo if obs_lo > 0 else bid
                rec["price_4h_post"] = p4
                rec["adverse_4h"] = 1 if p4 < bid else 0

            # Exit A: HOLD_TARGET
            if not rec.get("hold_exited"):
                if is_alch_exit:
                    # High Alch converts immediately once buy is filled (0% GE tax)
                    rec["hold_exited"] = True
                    rec["hold_sell_hit"] = 1
                    rec["hold_exit_price"] = sell_t
                    rec["hold_exit_net"] = sell_t
                    rec["hold_total_h"] = round(age_h, 2)
                elif is_multi_leg:
                    if leg_sell_gross > 0 and leg_sell_gross >= sell_t and leg_sell_fresh:
                        rec["hold_exited"] = True
                        rec["hold_sell_hit"] = 1
                        rec["hold_exit_price"] = sell_t
                        rec["hold_exit_net"] = leg_sell_net
                        rec["hold_total_h"] = round(age_h, 2)
                else:
                    sell_hit_5m = m5_hi > 0 and m5_hi >= sell_t and m5_hv >= max(1, int(qty * 0.05))
                    sell_hit_lt = lt_hi > 0 and lt_hi >= sell_t and lt_htm > int(rec["buy_fill_ts"])
                    if sell_hit_5m or sell_hit_lt:
                        rec["hold_exited"] = True
                        rec["hold_sell_hit"] = 1
                        rec["hold_exit_price"] = sell_t
                        rec["hold_total_h"] = round(age_h, 2)

            # Exit B: STEPDOWN_6H
            if not rec.get("step6h_exited"):
                if rec.get("hold_exited") and post_h < 6.0:
                    rec["step6h_exited"] = True
                    rec["step6h_exit_price"] = rec["hold_exit_price"]
                    if "hold_exit_net" in rec:
                        rec["step6h_exit_net"] = rec["hold_exit_net"]
                    rec["step6h_total_h"] = rec["hold_total_h"]
                elif post_h >= 6.0:
                    be_plus = int(math.ceil(bid * 1.026))
                    ref_hi = obs_hi if is_multi_leg else (int(r1.get("avgHighPrice") or cur_hi or be_plus))
                    step_t = min(sell_t, max(be_plus, ref_hi))
                    if is_multi_leg:
                        hit_step = leg_sell_gross > 0 and leg_sell_gross >= step_t and leg_sell_fresh
                    else:
                        hit_step = cur_hi > 0 and cur_hi >= step_t and lt_htm > int(rec["buy_fill_ts"])
                    if hit_step:
                        rec["step6h_exited"] = True
                        rec["step6h_exit_price"] = step_t
                        if is_multi_leg:
                            rec["step6h_exit_net"] = leg_sell_net
                        rec["step6h_total_h"] = round(age_h, 2)

            # Exit C: STOPLOSS_4PCT
            if not rec.get("stop4_exited"):
                if rec.get("hold_exited"):
                    rec["stop4_exited"] = True
                    rec["stop4_exit_price"] = rec["hold_exit_price"]
                    if "hold_exit_net" in rec:
                        rec["stop4_exit_net"] = rec["hold_exit_net"]
                    rec["stop4_total_h"] = rec["hold_total_h"]
                elif obs_lo > 0 and obs_lo <= int(bid * 0.96):
                    rec["stop4_exited"] = True
                    rec["stop4_exit_price"] = obs_lo
                    if is_multi_leg and leg_sell_net > 0:
                        rec["stop4_exit_net"] = leg_sell_net
                    rec["stop4_total_h"] = round(age_h, 2)

        # 3. Graduation conditions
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
            mtm_exit = (leg_sell_gross if (is_multi_leg and leg_sell_gross > 0) else (cur_lo if cur_lo > 0 else bid))
            if rec.get("buy_filled"):
                h_px = int(rec.get("hold_exit_price") or mtm_exit)
                h_hrs = float(rec.get("hold_total_h") or max(0.5, round(age_h, 2)))
                s_px = int(rec.get("step6h_exit_price") or mtm_exit)
                s_hrs = float(rec.get("step6h_total_h") or max(0.5, round(age_h, 2)))
                sl_px = int(rec.get("stop4_exit_price") or mtm_exit)
                sl_hrs = float(rec.get("stop4_total_h") or max(0.5, round(age_h, 2)))

                if is_alch_exit:
                    h_net_u = h_px - bid
                    s_net_u = s_px - bid
                    sl_net_u = sl_px - bid
                elif is_multi_leg:
                    mtm_net = leg_sell_net if leg_sell_net > 0 else net_sell_price(mtm_exit, iid)
                    h_net_u = int(rec.get("hold_exit_net") or mtm_net) - bid
                    s_net_u = int(rec.get("step6h_exit_net") or mtm_net) - bid
                    sl_net_u = int(rec.get("stop4_exit_net") or mtm_net) - bid
                else:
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

                # Fix #2: True sliding 20-trade rolling item track record
                record_item_outcome(track_rec, sid, h_net_u > 0)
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

    # 4. Enqueue new candidates (dedup by lane+name if already pending < 2h)
    active_keys = {(r["lane"], r["name"]) for r in still_pending if (now_ts - int(r["entry_ts"])) < 2 * 3600}
    cst_now = now_utc.astimezone(CST_TZ)
    added = 0
    for c in new_cands:
        if len(still_pending) >= MAX_PENDING_TRADES:
            break
        key = (c["lane"], c["name"])
        if key in active_keys:
            continue
        active_keys.add(key)
        entry_rec: Dict[str, Any] = {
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
        }
        if c.get("arb_legs"):
            entry_rec["arb_legs"] = c["arb_legs"]
        still_pending.append(entry_rec)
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
        tot_100 = sum(float(r.get("Hold_Net_GP_100M") or 0) for r in filled)
        tot_25 = sum(float(r.get("Hold_Net_GP_25M") or 0) for r in filled)
        tot_500 = sum(float(r.get("Hold_Net_GP_500M") or 0) for r in filled)
        tot_2b = sum(float(r.get("Hold_Net_GP_2B") or 0) for r in filled)
        # v1.2.0: For >100M mega-ticket lanes (e.g. TAXCAP_MEGA_250M) where Qty_100M==0,
        # grade Win Rate and primary GP/Slot-Hr on native 2B bankroll instead of reporting 0.0% / 0 GP.
        use_native_2b = (lane == "TAXCAP_MEGA_250M") or (
            nf > 0 and all(float(r.get("Hold_Net_GP_100M") or 0) == 0 for r in filled) and tot_2b != 0
        )
        if use_native_2b:
            wins = sum(1 for r in filled if float(r.get("Hold_Net_GP_2B") or 0) > 0)
            h_gphr = sum(
                float(r.get("Hold_Net_GP_2B") or 0) / max(0.5, float(r.get("Hold_Total_H") or 1.0))
                for r in filled
            ) / max(1, nf)
        else:
            wins = sum(1 for r in filled if float(r.get("Hold_Net_GP_100M") or 0) > 0)
            h_gphr = sum(float(r.get("Hold_GP_SlotHr_100M") or 0) for r in filled) / max(1, nf)
        s_gphr = sum(float(r.get("Step6h_GP_SlotHr_100M") or 0) for r in filled) / max(1, nf)
        sl_gphr = sum(float(r.get("Stop4pct_GP_SlotHr_100M") or 0) for r in filled) / max(1, nf)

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

CST_2H_BLOCKS = [f"{h:02d}-{h+2:02d}" for h in range(0, 24, 2)]


def cst_2h_block(hour_cst: int) -> str:
    b = (int(hour_cst) // 2) * 2
    return f"{b:02d}-{b+2:02d}"


def rebuild_cst_2h_heatmap(now_utc: dt.datetime) -> Dict[str, Any]:
    """Build 2-hour CST liquidity & fill-velocity heatmap (overall + per-lane) from osrs_paper_trades.csv."""
    _tz_chi = ZoneInfo("America/Chicago") if ZoneInfo is not None else dt.timezone(dt.timedelta(hours=-6))
    cst_now = now_utc.astimezone(_tz_chi)
    curr_blk = cst_2h_block(cst_now.hour)
    overall: Dict[str, Dict[str, Any]] = {
        b: {"signals": 0, "filled": 0, "fill_2h": 0, "wins": 0, "gphr_sum": 0.0}
        for b in CST_2H_BLOCKS
    }
    by_lane: Dict[str, Dict[str, Dict[str, Any]]] = {}

    if PAPER_TRADES_CSV.exists():
        with PAPER_TRADES_CSV.open("r", encoding="utf-8") as f:
            for r in csv.DictReader(f):
                try:
                    blk = cst_2h_block(int(float(r.get("CST_Hour") or 0)))
                except Exception:
                    continue
                lane = str(r.get("Lane") or "OTHER")
                filled = 1 if r.get("Buy_Filled") == "1" else 0
                f2h = 1 if r.get("Fill_2h") == "1" else 0
                net_100 = float(r.get("Hold_Net_GP_100M") or 0)
                net_2b = float(r.get("Hold_Net_GP_2B") or 0)
                hrs = max(0.5, float(r.get("Hold_Total_H") or 1.0))
                use_2b = (lane == "TAXCAP_MEGA_250M") or (net_100 == 0 and net_2b != 0)
                win = 1 if (filled and ((net_2b > 0) if use_2b else (net_100 > 0))) else 0
                gphr = (net_2b / hrs) if use_2b else float(r.get("Hold_GP_SlotHr_100M") or 0)

                for tgt in (
                    overall[blk],
                    by_lane.setdefault(lane, {
                        b: {"signals": 0, "filled": 0, "fill_2h": 0, "wins": 0, "gphr_sum": 0.0}
                        for b in CST_2H_BLOCKS
                    })[blk],
                ):
                    tgt["signals"] += 1
                    tgt["filled"] += filled
                    tgt["fill_2h"] += f2h
                    tgt["wins"] += win
                    if filled:
                        tgt["gphr_sum"] += gphr

    def _finalize(d: Dict[str, Dict[str, Any]]) -> Dict[str, Dict[str, Any]]:
        out: Dict[str, Dict[str, Any]] = {}
        for b in CST_2H_BLOCKS:
            s = d[b]["signals"]
            fl = d[b]["filled"]
            out[b] = {
                "signals": s,
                "filled": fl,
                "fill_rate_pct": round(fl / max(1, s) * 100.0, 1) if s else 0.0,
                "fill_2h_pct": round(d[b]["fill_2h"] / max(1, s) * 100.0, 1) if s else 0.0,
                "win_rate_pct": round(d[b]["wins"] / max(1, fl) * 100.0, 1) if fl else 0.0,
                "avg_gp_slot_hr": round(d[b]["gphr_sum"] / max(1, fl), 0) if fl else 0.0,
            }
        return out

    ov_final = _finalize(overall)
    lane_final = {ln: _finalize(bmap) for ln, bmap in sorted(by_lane.items())}
    populated = [b for b in CST_2H_BLOCKS if ov_final[b]["signals"] >= 10]
    if len(populated) >= 4:
        avg_f2h = sum(ov_final[b]["fill_2h_pct"] for b in populated) / len(populated)
        curr_f2h = ov_final[curr_blk]["fill_2h_pct"]
        mult = curr_f2h / max(1.0, avg_f2h)
        if mult >= 1.15:
            badge = "🔥 PEAK WINDOW"
        elif mult <= 0.85:
            badge = "🌙 SLOW WINDOW"
        else:
            badge = "⚖️ NORMAL WINDOW"
        ranked = sorted(populated, key=lambda b: (ov_final[b]["fill_2h_pct"], ov_final[b]["avg_gp_slot_hr"]), reverse=True)
        peak_blocks = ranked[:3]
        slow_blocks = ranked[-3:]
    else:
        mult = 1.0
        badge = "⏱️ CALIBRATING"
        peak_blocks = []
        slow_blocks = []

    payload = {
        "updated_utc": now_utc.strftime("%Y-%m-%d %H:%M UTC"),
        "current_block_2h_cst": curr_blk,
        "current_window_badge": badge,
        "current_velocity_mult": round(mult, 2),
        "peak_blocks_cst": peak_blocks,
        "slow_blocks_cst": slow_blocks,
        "overall_by_block_2h_cst": ov_final,
        "by_lane_block_2h_cst": lane_final,
    }
    save_json(HEATMAP_PATH, payload)
    return payload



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
    lines = [f"📊 **OSRS Strategy Lab v{VERSION} — Weekly Silent Scorecard ({cst.strftime('%Y-%m-%d %I:%M %p %Z')})**"]
    lines.append(f"Pending paper trades: `{pending_cnt}` | Ranked by Hold GP/Slot-Hr (`100M` bankroll):")
    for r in scorecard[:10]:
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
        new_cands = scan_all_lanes(feats, feats_by_name, now_ts)

    stats = update_and_grade_trades(
        now_ts, now_utc, now_str, regime_info["regime"], news_tag, new_cands, latest, m5, h1
    )
    scorecard = rebuild_scorecard()
    heatmap_2h = rebuild_cst_2h_heatmap(now_utc)

    append_csv_rows(
        REGIME_LOG_CSV,
        ["Run_UTC", "Version", "Regime", "Breadth_Below_24h_Pct", "Median_Spread_Pct", "Fresh_15m_Items", "News_Tag", "New_Signals", "Pending_Trades", "Graduated_Trades"],
        [[
            now_str, VERSION, regime_info["regime"], regime_info["breadth_below_24h_pct"],
            regime_info["median_spread_pct"], regime_info["fresh_15m_items"], news_tag,
            stats["added"], stats["pending"], stats["graduated"],
        ]],
    )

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
        f"News={news_tag} | Window={heatmap_2h['current_window_badge']} ({heatmap_2h['current_block_2h_cst']} CST) | "
        f"Added={stats['added']} | Graduated={stats['graduated']} | Pending={stats['pending']}"
    )


if __name__ == "__main__":
    main()
