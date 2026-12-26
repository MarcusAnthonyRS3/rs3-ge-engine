#!/usr/bin/env python3
"""
RS3 GE Self-Learning Engine — v3.7 (High-Ticket Multi-Source Dip Radar)
=======================================================================
Automated RuneScape 3 Grand Exchange scanner, high-ticket semi-lowball
fishing engine, multi-piece assembly arbitrage detector, active-offer
watchdog, and 14-day decayed self-learning paper trader.

Key v3.7 Upgrades:
- 4-Layer Multi-Source Data Stack:
  1. RS3 Wiki Prices API v2 (/mapping, /latest, /5m, /1h, AND /timeseries 6h/24h)
  2. Weird Gloop 90-Day History (/last90d + /annotations)
  3. Official Jagex ItemDB fallback (/api/graph/{id}.json)
  4. Local 15-minute rolling order-book log (data/high_ticket_ticks.jsonl)
- Comprehensive ~95-item High-Ticket Roster (Codices, Invention/EoF Sinks,
  PvM Upgrades, T90-T95 Boss Gear, Multi-Piece Assembly) — NO per-slot GP cap.
- Weekend PvM Split-Dump Analytics + Percentile Dip Scoring (p10/median/p80),
  Historical Rebound Rate %, Falling-Knife Filter, and Split-Exit Targets.
- Strict uncapped RS3 2% seller GE tax: floor(sell * 0.02), exempt <50 gp & Bonds.
- Zero Double XP (DXP) logic, shields, or playbooks (permanently removed).
- Fixed Active Offer Watchdog: never fires false STOP LOSS when Bought_At is blank.
"""

from __future__ import annotations

import csv
import datetime as dt
import io
import json
import math
import os
import statistics
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

VERSION = "3.7.6"
USER_AGENT = "RS3-GE-Self-Learning-Engine/3.7 (GitHub: MarcusAnthonyRS3/rs3-ge-engine)"

# Endpoints
WIKI_BASE = "https://prices.runescape.wiki/api/v2/rs"
WEIRD_GLOOP_BASE = "https://api.weirdgloop.org/exchange/history/rs"
WEIRD_GLOOP_ANNOT = "https://api.weirdgloop.org/exchange/annotations/rs"
JAGEX_GRAPH_BASE = "https://secure.runescape.com/m=itemdb_rs/api/graph"
RS_NEWS_RSS = "https://secure.runescape.com/m=news/latest_news.rss"

# Paths
ROOT_DIR = Path(__file__).resolve().parent
DATA_DIR = ROOT_DIR / "data"
CONFIG_PATH = ROOT_DIR / "config.json"

OPEN_TRADES_PATH = DATA_DIR / "open_trades.json"
CLOSED_TRADES_PATH = DATA_DIR / "closed_trades.csv"
PERSISTENCE_PATH = DATA_DIR / "spread_persistence.json"
MACRO_90D_PATH = DATA_DIR / "macro_90d.json"
HT_TIMESERIES_PATH = DATA_DIR / "high_ticket_ts.json"
HT_TICKS_PATH = DATA_DIR / "high_ticket_ticks.jsonl"
ALERT_STATE_PATH = DATA_DIR / "alert_state.json"
LEARNED_WEIGHTS_PATH = DATA_DIR / "learned_weights.json"
LAST_RUN_STATE_PATH = DATA_DIR / "last_run_state.json"

# Output CSVs (kept in repo root for Google Sheet Apps Script / IMPORTDATA)
DASHBOARD_CSV = ROOT_DIR / "dashboard.csv"
LATEST_BRIEF_CSV = ROOT_DIR / "latest_brief.csv"
ALERTS_LOG_CSV = ROOT_DIR / "alerts_log.csv"
HIGH_TICKET_RADAR_CSV = ROOT_DIR / "high_ticket_radar.csv"
SCORECARD_CSV = ROOT_DIR / "scorecard.csv"
LEARNING_REPORT_CSV = ROOT_DIR / "learning_report.csv"
CATEGORY_SCANNER_CSV = ROOT_DIR / "category_scanner.csv"
DECANT_ARB_CSV = ROOT_DIR / "decant_arb.csv"
MACHINE_ARB_CSV = ROOT_DIR / "machine_arbitrage.csv"

# Constants
BOND_ITEM_ID = 29492
DEFAULT_CONFIG: Dict[str, Any] = {
    "github_username": "MarcusAnthonyRS3",
    "github_repo": "rs3-ge-engine",
    "bankroll_gp": 750_000_000,
    "cash_reserve_pct": 0.0,
    "ge_slots": 8,
    "vol_cap_pct": 0.25,
    "liquid_min_net_roi": 0.025,
    "liquid_min_net_gp": 1_500_000,
    "swing_min_net_roi": 0.04,
    "swing_min_net_gp": 2_500_000,
    "high_ticket_min_net_gp": 3_000_000,
    "high_ticket_min_net_roi": 0.035,
    "high_ticket_max_30d_drop_pct": -0.10,
    "high_ticket_max_90d_drop_pct": -0.20,
    "high_ticket_min_daily_vol": 4,
    "high_ticket_min_rebound_rate": 0.50,
    "stop_loss_pct": 0.04,
    "mute_stop_loss_alerts": False,
    "mute_4h_discord_brief": False,
    "report_interval_hours": 0.25,
    "overnight_limit_multiplier_max": 3.0,
    "flash_dump_min_drop_pct": 0.25,
    "flash_dump_min_net_gp": 3_000_000,
    "remote_config_csv_url": "",
    "active_offers_csv_url": "",
    "real_trade_log_csv_url": "",
    "bank_inventory_csv_url": "",
}

# =============================================================================
# COMPREHENSIVE RS3 HIGH-TICKET ROSTER (Uncapped — Resolved Dynamically via /mapping)
# =============================================================================
HIGH_TICKET_ROSTER: Dict[str, List[str]] = {
    "CODEX_UNLOCK": [
        "Invoke Lord of Bones incantation codex",
        "Greater Concentrated blast ability codex",
        "Greater Chain ability codex",
        "Greater Sonic Wave ability codex",
        "Magma Tempest ability codex",
        "Greater Sunshine ability codex",
        "Greater Death's Swiftness ability codex",
        "Greater Ricochet ability codex",
        "Greater Barge ability codex",
        "Greater Flurry ability codex",
        "Greater Fury ability codex",
        "Chaos Roar ability codex",
        "Divert ability codex",
        "Mazcab ability codex",
        "Reprisal ability codex",
        "Double Surge codex",
        "Praesul codex",
    ],
    "INVENTION_EOF_SINK": [
        "Essence of Finality amulet",
        "Alchemical hydrix",
        "Amulet of souls",
        "Reaper necklace",
        "Ring of death",
        "Alchemical onyx",
        "Grace of the elves",
        "Luck of the dwarves",
        "Brooch of the gods",
        "Passage of the abyss",
        "Dragon Rider lance",
        "Crest of Zaros",
        "Crest of Sliske",
        "Crest of Seren",
        "Crest of Zamorak",
        "Shadow glaive",
        "Off-hand shadow glaive",
        "Wand of the Cywir elders",
        "Orb of the Cywir elders",
        "Drygore mace",
        "Off-hand drygore mace",
        "Drygore longsword",
        "Off-hand drygore longsword",
        "Drygore rapier",
        "Off-hand drygore rapier",
        "Ascension crossbow",
        "Off-hand Ascension crossbow",
        "Noxious scythe",
        "Noxious longbow",
        "Noxious staff",
    ],
    "PVM_UPGRADES": [
        "Reavers' ring",
        "Stalker's ring",
        "Channeller's ring",
        "Champion's ring",
        "Heart of the Berserker",
        "Heart of the Archer",
        "Heart of the Seer",
        "Heart of the Warrior",
        "Cinderbane gloves",
        "Nightmare gauntlets",
        "Kerapac's wristwraps",
        "Laceration boots",
        "Blast diffusion boots",
        "Fleeting boots",
        "Scripture of Wen",
        "Scripture of Jas",
        "Scripture of Ful",
        "Scripture of Bik",
        "Scripture of Amascut",
        "Erethdor's grimoire",
    ],
    "BOSS_GEAR_T90_T95": [
        "Crown of the First Necromancer",
        "Robe top of the First Necromancer",
        "Robe bottom of the First Necromancer",
        "Hand wrap of the First Necromancer",
        "Foot wraps of the First Necromancer",
        "Omni guard",
        "Soulbound lantern",
        "Cryptbloom helm",
        "Cryptbloom top",
        "Cryptbloom bottoms",
        "Cryptbloom gloves",
        "Cryptbloom boots",
        "Vestments of Havoc hood",
        "Vestments of Havoc robe top",
        "Vestments of Havoc robe bottom",
        "Vestments of Havoc boots",
        "Roar of Awakening",
        "Ode to Deceit",
        "Seismic wand",
        "Seismic singularity",
        "Dark Shard of Leng",
        "Dark Sliver of Leng",
        "Abyssal scourge",
        "Jaws of the Abyss",
        "Dracolich coif",
        "Dracolich hauberk",
        "Dracolich chaps",
        "Dracolich vambraces",
        "Dracolich boots",
        "Pernix cowl",
        "Pernix body",
        "Pernix chaps",
        "Torva full helm",
        "Torva platebody",
        "Torva platelegs",
        "Virtus mask",
        "Virtus robe top",
        "Virtus robe legs",
        "Seren godbow",
        "Eldritch crossbow",
        "Fractured Staff of Armadyl",
        "Bow of the Last Guardian",
        "Ek-ZekKil",
    ],
    "ASSEMBLY_COMPONENTS": [
        "Spider leg",
        "Araxxi's fang",
        "Araxxi's web",
        "Araxxi's eye",
        "Eldritch crossbow limb",
        "Eldritch crossbow mechanism",
        "Eldritch crossbow stock",
        "Fractured Armadyl symbol",
        "Fractured stabilisation gem",
        "Staff of Armadyl's fractured shaft",
        "Bowstring of the Last Guardian",
        "Divine bowstring",
        "Dormant Anima Core helm",
        "Dormant Anima Core body",
        "Dormant Anima Core legs",
        "Berserker ring",
        "Archers' ring",
        "Seers' ring",
        "Warrior ring",
    ],
}

# Multi-piece assembly recipes: (output_name, [(component_name, qty), ...])
ASSEMBLY_RECIPES: List[Tuple[str, List[Tuple[str, int]]]] = [
    ("Essence of Finality amulet", [("Alchemical hydrix", 1), ("Amulet of souls", 1), ("Reaper necklace", 1)]),
    ("Noxious scythe", [("Spider leg", 1), ("Araxxi's fang", 1)]),
    ("Noxious longbow", [("Spider leg", 1), ("Araxxi's web", 1)]),
    ("Noxious staff", [("Spider leg", 1), ("Araxxi's eye", 1)]),
    ("Eldritch crossbow", [("Eldritch crossbow limb", 1), ("Eldritch crossbow mechanism", 1), ("Eldritch crossbow stock", 1)]),
    ("Fractured Staff of Armadyl", [("Fractured Armadyl symbol", 1), ("Fractured stabilisation gem", 1), ("Staff of Armadyl's fractured shaft", 1)]),
    ("Reavers' ring", [("Heart of the Berserker", 1), ("Berserker ring", 10)]),
    ("Stalker's ring", [("Heart of the Archer", 1), ("Archers' ring", 10)]),
    ("Channeller's ring", [("Heart of the Seer", 1), ("Seers' ring", 10)]),
    ("Champion's ring", [("Heart of the Warrior", 1), ("Warrior ring", 10)]),
    ("Anima Core helm of Zaros", [("Dormant Anima Core helm", 1), ("Crest of Zaros", 1)]),
    ("Anima Core body of Zaros", [("Dormant Anima Core body", 1), ("Crest of Zaros", 1)]),
    ("Anima Core legs of Zaros", [("Dormant Anima Core legs", 1), ("Crest of Zaros", 1)]),
]

# Decant arbitrage potions (3-dose -> 4-dose, 4x 3-dose = 3x 4-dose)
DECANT_POTIONS: List[str] = [
    "Aggression potion",
    "Weapon poison+++",
    "Super necromancy",
    "Super magic potion",
    "Super strength",
    "Super attack",
    "Super defence",
    "Super ranging potion",
    "Super restore",
    "Saradomin brew",
    "Zamorak brew",
    "Prayer potion",
    "Antifire",
    "Super antifire",
]

# Auto Disassembler mk. II Archaeology material triple-dip baseline
DISASSEMBLER_CANDIDATES: List[Tuple[str, float, str]] = [
    ("Orthenglass", 2787.0, "Arch triple-dip candidate"),
    ("White marble", 3010.0, "High Simple + Historic/Classic triple-dip"),
    ("Third Age iron", 2828.0, "2 mats/DA; very liquid Arch material"),
    ("Imperial steel", 2910.0, "2 mats/DA; very liquid Arch material"),
    ("White oak", 2810.0, "Arch triple-dip + bonus Living components"),
    ("Goldrune", 2903.0, "Arch triple-dip candidate"),
    ("Soapstone", 3151.0, "Conservative eff junk; verify 0% junk in-game"),
    ("Samite silk", 2597.0, "Self-funds Padded parts for Large crates"),
    ("Ancient vis", 2725.0, "Arch triple-dip candidate"),
]


# =============================================================================
# STRICT RS3 GE TAX MATH (UNCAPPED 2% SELLER TAX)
# =============================================================================
def rs3_ge_tax(sell_price: int, item_id: int = 0) -> int:
    """Flat 2% seller tax, rounded down, UNCAPPED. Exempt <50 gp and Bonds."""
    if item_id == BOND_ITEM_ID or sell_price < 50:
        return 0
    return int(math.floor(sell_price * 0.02))


def rs3_net_per_item(buy_price: int, sell_price: int, item_id: int = 0) -> int:
    return sell_price - rs3_ge_tax(sell_price, item_id) - buy_price


def rs3_net_roi(buy_price: int, sell_price: int, item_id: int = 0) -> float:
    if buy_price <= 0:
        return 0.0
    return rs3_net_per_item(buy_price, sell_price, item_id) / float(buy_price)


def rs3_breakeven_sell(buy_price: int, item_id: int = 0) -> int:
    if item_id == BOND_ITEM_ID or buy_price < 50:
        return buy_price
    est = int(math.ceil(buy_price / 0.98))
    while est - rs3_ge_tax(est, item_id) < buy_price:
        est += 1
    return est


# =============================================================================
# HTTP & STORAGE HELPERS
# =============================================================================
def http_get_json(url: str, timeout: int = 20) -> Optional[Any]:
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except Exception as exc:
        print(f"[WARN] GET JSON failed for {url}: {exc}")
        return None


def http_get_text(url: str, timeout: int = 20) -> Optional[str]:
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.read().decode("utf-8", errors="replace")
    except Exception as exc:
        print(f"[WARN] GET TEXT failed for {url}: {exc}")
        return None


def post_discord(webhook_url: str, content: str) -> bool:
    if not webhook_url or not content.strip():
        return False
    payload = json.dumps({"content": content[:1980]}).encode("utf-8")
    req = urllib.request.Request(
        webhook_url,
        data=payload,
        headers={"Content-Type": "application/json", "User-Agent": USER_AGENT},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            return 200 <= resp.status < 300
    except Exception as exc:
        print(f"[WARN] Discord post failed: {exc}")
        return False


def load_json(path: Path, default: Any) -> Any:
    if not path.exists():
        return default
    try:
        with path.open("r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return default


def save_json(path: Path, data: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as f:
        json.dump(data, f, indent=2)


def write_csv(path: Path, headers: List[str], rows: List[List[Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(headers)
        w.writerows(rows)


def parse_num(val: Any, default: float = 0.0) -> float:
    if val is None:
        return default
    if isinstance(val, (int, float)):
        return float(val)
    s = str(val).strip().replace(",", "").replace("$", "").replace("%", "")
    if not s:
        return default
    try:
        v = float(s)
        if "%" in str(val):
            v /= 100.0
        return v
    except ValueError:
        return default


def fmt_gp(val: float) -> str:
    av = abs(val)
    sign = "-" if val < 0 else ""
    if av >= 1_000_000_000:
        return f"{sign}{av / 1_000_000_000:.2f}B"
    if av >= 1_000_000:
        return f"{sign}{av / 1_000_000:.2f}M"
    if av >= 1_000:
        return f"{sign}{av / 1_000:.0f}k"
    return f"{sign}{int(round(av))}"


def percentile(values: List[float], p: float) -> float:
    if not values:
        return 0.0
    sv = sorted(values)
    k = (len(sv) - 1) * p
    f = math.floor(k)
    c = math.ceil(k)
    if f == c:
        return float(sv[int(k)])
    return float(sv[f] * (c - k) + sv[c] * (k - f))


def is_weekend_pvm_window(ts_utc: dt.datetime) -> bool:
    """Friday 18:00 UTC through Monday 04:00 UTC (peak PvM split-dump window)."""
    wd = ts_utc.weekday()  # Mon=0 .. Sun=6
    hr = ts_utc.hour
    if wd == 4 and hr >= 18:
        return True
    if wd in (5, 6):
        return True
    if wd == 0 and hr < 4:
        return True
    return False


def is_monday_update_guard(ts_utc: dt.datetime) -> bool:
    """Sunday 20:00 UTC to Monday 14:00 UTC."""
    wd = ts_utc.weekday()
    hr = ts_utc.hour
    return (wd == 6 and hr >= 20) or (wd == 0 and hr < 14)


# =============================================================================
# CONFIG & REMOTE SHEET LOADERS
# =============================================================================
def load_config() -> Dict[str, Any]:
    cfg = dict(DEFAULT_CONFIG)
    local = load_json(CONFIG_PATH, {})
    if isinstance(local, dict):
        cfg.update(local)

    remote_url = cfg.get("remote_config_csv_url", "").strip()
    if remote_url:
        txt = http_get_text(remote_url)
        if txt:
            reader = csv.reader(io.StringIO(txt))
            next(reader, None)
            for row in reader:
                if len(row) < 2:
                    continue
                k = row[0].strip()
                v = row[1].strip()
                if not k or k not in cfg:
                    continue
                def_val = DEFAULT_CONFIG.get(k, cfg[k])
                if isinstance(def_val, bool):
                    cfg[k] = v.lower() in ("true", "1", "yes", "on")
                elif isinstance(def_val, float):
                    cfg[k] = parse_num(v, float(cfg[k]))
                elif isinstance(def_val, int):
                    cfg[k] = int(round(parse_num(v, cfg[k])))
                else:
                    cfg[k] = v
    return cfg


def fetch_remote_csv_dicts(url: str, header_marker: Optional[str] = None) -> List[Dict[str, str]]:
    if not url or not url.strip():
        return []
    txt = http_get_text(url.strip())
    if not txt:
        return []
    rows = list(csv.reader(io.StringIO(txt)))
    if not rows:
        return []
    start_idx = 0
    if header_marker:
        for i, r in enumerate(rows):
            if any(header_marker.lower() == c.strip().lower() for c in r):
                start_idx = i
                break
    headers = [c.strip() for c in rows[start_idx]]
    out: List[Dict[str, str]] = []
    for r in rows[start_idx + 1:]:
        if not any(c.strip() for c in r):
            continue
        item = {headers[i]: (r[i].strip() if i < len(r) else "") for i in range(len(headers))}
        out.append(item)
    return out


# =============================================================================
# MULTI-SOURCE HISTORICAL DATA (WIKI /timeseries + WEIRD GLOOP + JAGEX + TICKS)
# =============================================================================
def resolve_roster_ids(mapping: Dict[int, Dict[str, Any]]) -> Dict[int, Tuple[str, str]]:
    """Map roster item names to verified Wiki item IDs -> (name, bucket)."""
    by_name = {info["name"].strip().lower(): (iid, info["name"]) for iid, info in mapping.items() if info.get("name")}
    resolved: Dict[int, Tuple[str, str]] = {}
    for bucket, names in HIGH_TICKET_ROSTER.items():
        for raw_name in names:
            key = raw_name.strip().lower()
            if key in by_name:
                iid, canon = by_name[key]
                resolved[iid] = (canon, bucket)
    return resolved


def sync_weird_gloop_90d(item_ids: List[int], now_ts: int, force: bool = False) -> Dict[str, Any]:
    """Layer 2: Weird Gloop 90-day daily history + Jagex fallback (cached 24h)."""
    cache = load_json(MACRO_90D_PATH, {"updated_ts": 0, "items": {}})
    if not force and (now_ts - cache.get("updated_ts", 0)) < 82800 and len(cache.get("items", {})) >= max(1, len(item_ids) // 2):
        return cache

    items_data: Dict[str, Any] = cache.get("items", {})
    batch_size = 45
    for i in range(0, len(item_ids), batch_size):
        batch = item_ids[i:i + batch_size]
        id_param = "|".join(str(x) for x in batch)
        url = f"{WEIRD_GLOOP_BASE}/last90d?id={urllib.parse.quote(id_param)}"
        resp = http_get_json(url, timeout=25)
        if isinstance(resp, dict):
            for k, series in resp.items():
                if not isinstance(series, list) or not series:
                    continue
                prices = [float(pt.get("price", 0)) for pt in series if pt.get("price")]
                vols = [float(pt.get("volume", 0)) for pt in series if pt.get("volume") is not None]
                if not prices:
                    continue
                p_now = prices[-1]
                p_30 = prices[-30] if len(prices) >= 30 else prices[0]
                p_90 = prices[0]
                slope_30d = (p_now - p_30) / p_30 if p_30 > 0 else 0.0
                slope_90d = (p_now - p_90) / p_90 if p_90 > 0 else 0.0
                avg_vol_30d = statistics.mean(vols[-30:]) if vols else 0.0
                items_data[str(k)] = {
                    "price_now": p_now,
                    "median_30d": statistics.median(prices[-30:]),
                    "median_90d": statistics.median(prices),
                    "slope_30d": round(slope_30d, 4),
                    "slope_90d": round(slope_90d, 4),
                    "avg_daily_vol_30d": round(avg_vol_30d, 1),
                    "source": "weirdgloop_90d",
                }
        time.sleep(0.25)

    # Layer 3 fallback: Jagex official ItemDB graph for any missing roster items
    missing = [iid for iid in item_ids if str(iid) not in items_data]
    for iid in missing[:25]:
        g = http_get_json(f"{JAGEX_GRAPH_BASE}/{iid}.json", timeout=15)
        if isinstance(g, dict) and isinstance(g.get("daily"), dict):
            pts = [float(v) for _, v in sorted(g["daily"].items(), key=lambda kv: int(kv[0])) if v]
            if pts:
                p_now = pts[-1]
                p_30 = pts[-30] if len(pts) >= 30 else pts[0]
                p_90 = pts[-90] if len(pts) >= 90 else pts[0]
                items_data[str(iid)] = {
                    "price_now": p_now,
                    "median_30d": statistics.median(pts[-30:]),
                    "median_90d": statistics.median(pts[-90:]),
                    "slope_30d": round((p_now - p_30) / p_30 if p_30 > 0 else 0.0, 4),
                    "slope_90d": round((p_now - p_90) / p_90 if p_90 > 0 else 0.0, 4),
                    "avg_daily_vol_30d": 0.0,
                    "source": "jagex_itemdb",
                }
        time.sleep(0.2)

    cache = {"updated_ts": now_ts, "items": items_data}
    save_json(MACRO_90D_PATH, cache)
    return cache


def analyze_timeseries_points(points: List[Dict[str, Any]]) -> Dict[str, Any]:
    """Compute executed-trade p10/median/p80, weekend discount %, and dip rebound rate."""
    lows: List[float] = []
    highs: List[float] = []
    mids: List[float] = []
    wknd_lows: List[float] = []
    wkdy_mids: List[float] = []
    ordered_lows: List[Tuple[int, float, float]] = []

    for pt in points:
        ts = int(pt.get("timestamp", 0))
        lo = pt.get("avgLowPrice")
        hi = pt.get("avgHighPrice")
        if lo:
            lows.append(float(lo))
        if hi:
            highs.append(float(hi))
        mid = None
        if lo and hi:
            mid = (float(lo) + float(hi)) / 2.0
        elif lo:
            mid = float(lo)
        elif hi:
            mid = float(hi)
        if mid is not None:
            mids.append(mid)
            ordered_lows.append((ts, float(lo) if lo else mid, float(hi) if hi else mid))
            if ts > 0:
                t_utc = dt.datetime.fromtimestamp(ts, tz=dt.timezone.utc)
                if is_weekend_pvm_window(t_utc):
                    if lo:
                        wknd_lows.append(float(lo))
                else:
                    wkdy_mids.append(mid)

    if len(mids) < 6:
        return {}

    p10_low = percentile(lows if lows else mids, 0.10)
    med = statistics.median(mids)
    p80_high = percentile(highs if highs else mids, 0.80)

    # Weekend discount %: how much cheaper Fri-Sun executed lows are vs Mon-Thu median
    wknd_disc = 0.0
    if wknd_lows and wkdy_mids:
        wkdy_med = statistics.median(wkdy_mids)
        if wkdy_med > 0:
            wknd_disc = (statistics.median(wknd_lows) - wkdy_med) / wkdy_med

    # Historical Rebound Rate: whenever executed low <= p10_low, did a subsequent high
    # within the next 7 days (604,800s) recover >= 98% of median?
    dip_events = 0
    rebounds = 0
    rebound_hours: List[float] = []
    last_dip_ts = 0
    for idx, (ts, lo_val, _) in enumerate(ordered_lows[:-1]):
        if lo_val <= p10_low * 1.01 and (ts - last_dip_ts) >= 43200:  # 12h debounce
            dip_events += 1
            last_dip_ts = ts
            for ts2, _, hi_val in ordered_lows[idx + 1:]:
                if ts2 - ts > 604800:
                    break
                if hi_val >= med * 0.98:
                    rebounds += 1
                    rebound_hours.append((ts2 - ts) / 3600.0)
                    break

    rebound_rate = (rebounds / dip_events) if dip_events > 0 else 0.0
    avg_reb_h = statistics.mean(rebound_hours) if rebound_hours else 0.0

    return {
        "samples": len(mids),
        "p10_low": round(p10_low),
        "median": round(med),
        "p80_high": round(p80_high),
        "weekend_discount_pct": round(wknd_disc, 4),
        "dip_events": dip_events,
        "rebound_rate": round(rebound_rate, 3),
        "avg_rebound_h": round(avg_reb_h, 1),
    }


def _probe_timeseries_template(sample_id: int) -> Optional[str]:
    """Probe RS3 Wiki /timeseries query format once (avoids 200+ wasted 400s)."""
    candidates = [
        f"{WIKI_BASE}/timeseries?lookback=30d&id={{iid}}",
        f"{WIKI_BASE}/timeseries?lookback=7d&id={{iid}}",
        f"{WIKI_BASE}/timeseries?id={{iid}}&lookback=30d",
        f"{WIKI_BASE}/timeseries?timestep=1h&id={{iid}}",
    ]
    for tmpl in candidates:
        resp = http_get_json(tmpl.format(iid=sample_id), timeout=10)
        if isinstance(resp, dict) and isinstance(resp.get("data"), list) and resp["data"]:
            print(f"[INFO] Wiki /timeseries active format: {tmpl}")
            return tmpl
    print("[WARN] Wiki /timeseries probe returned no data; using Weird Gloop 90d + local ticks.")
    return None


def sync_wiki_timeseries(item_ids: List[int], now_ts: int, force: bool = False) -> Dict[str, Any]:
    """Layer 1: RS3 Wiki /timeseries (concurrent, self-probing, cached 6h)."""
    cache = load_json(HT_TIMESERIES_PATH, {"updated_ts": 0, "items": {}})
    if not force and (now_ts - cache.get("updated_ts", 0)) < 21000 and len(cache.get("items", {})) >= max(1, len(item_ids) // 2):
        return cache

    items_ts: Dict[str, Any] = cache.get("items", {})
    if not item_ids:
        return cache

    tmpl = _probe_timeseries_template(item_ids[0])
    if not tmpl:
        cache = {"updated_ts": now_ts, "items": items_ts}
        save_json(HT_TIMESERIES_PATH, cache)
        return cache

    def fetch_one(iid: int) -> Tuple[int, Dict[str, Any]]:
        resp = http_get_json(tmpl.format(iid=iid), timeout=12)
        pts = resp.get("data", []) if isinstance(resp, dict) else []
        return iid, analyze_timeseries_points(pts) if pts else {}

    with ThreadPoolExecutor(max_workers=6) as pool:
        futs = [pool.submit(fetch_one, iid) for iid in item_ids]
        for fut in as_completed(futs):
            try:
                iid, stats = fut.result()
                if stats:
                    items_ts[str(iid)] = stats
            except Exception:
                continue

    cache = {"updated_ts": now_ts, "items": items_ts}
    save_json(HT_TIMESERIES_PATH, cache)
    return cache


def append_local_ticks(
    now_ts: int,
    now_utc: dt.datetime,
    roster: Dict[int, Tuple[str, str]],
    latest: Dict[str, Any],
    h1: Dict[str, Any],
) -> None:
    """Layer 4: Append 15-min live ticks for the full high-ticket roster (30d rolling)."""
    HT_TICKS_PATH.parent.mkdir(parents=True, exist_ok=True)
    snap: Dict[str, List[int]] = {}
    for iid in roster:
        sk = str(iid)
        l_row = latest.get(sk, {})
        h_row = h1.get(sk, {})
        hi = int(l_row.get("high") or 0)
        lo = int(l_row.get("low") or 0)
        vol = int((h_row.get("highPriceVolume") or 0) + (h_row.get("lowPriceVolume") or 0))
        if hi or lo:
            snap[sk] = [lo, hi, vol]

    record = {
        "ts": now_ts,
        "dow": now_utc.weekday(),
        "hr": now_utc.hour,
        "wknd": 1 if is_weekend_pvm_window(now_utc) else 0,
        "d": snap,
    }
    with HT_TICKS_PATH.open("a", encoding="utf-8") as f:
        f.write(json.dumps(record, separators=(",", ":")) + "\n")

    # Prune >30 days old once per day (keeps repo lightweight)
    cutoff = now_ts - 30 * 86400
    try:
        if HT_TICKS_PATH.stat().st_size > 4_000_000:
            kept: List[str] = []
            with HT_TICKS_PATH.open("r", encoding="utf-8") as f:
                for line in f:
                    try:
                        obj = json.loads(line)
                        if obj.get("ts", 0) >= cutoff:
                            kept.append(line)
                    except Exception:
                        continue
            with HT_TICKS_PATH.open("w", encoding="utf-8") as f:
                f.writelines(kept)
    except Exception:
        pass


# =============================================================================
# HIGH-TICKET RADAR + MULTI-PIECE ASSEMBLY ARBITRAGE (NO PER-SLOT GP CAP)
# =============================================================================
def build_high_ticket_radar(
    now_str: str,
    now_utc: dt.datetime,
    cfg: Dict[str, Any],
    mapping: Dict[int, Dict[str, Any]],
    roster: Dict[int, Tuple[str, str]],
    latest: Dict[str, Any],
    h1: Dict[str, Any],
    ts_cache: Dict[str, Any],
    macro_cache: Dict[str, Any],
) -> Tuple[List[List[Any]], List[Dict[str, Any]]]:
    """Score every roster item + assembly recipe. Zero per-slot GP cap."""
    bankroll = int(cfg["bankroll_gp"] * (1.0 - cfg["cash_reserve_pct"]))
    min_net_gp = int(cfg["high_ticket_min_net_gp"])
    min_net_roi = float(cfg["high_ticket_min_net_roi"])
    max_30d_drop = float(cfg["high_ticket_max_30d_drop_pct"])
    max_90d_drop = float(cfg["high_ticket_max_90d_drop_pct"])
    min_daily_vol = float(cfg["high_ticket_min_daily_vol"])
    min_reb_rate = float(cfg["high_ticket_min_rebound_rate"])
    wknd_active = is_weekend_pvm_window(now_utc)

    ts_items = ts_cache.get("items", {})
    macro_items = macro_cache.get("items", {})
    rows: List[Tuple[int, float, List[Any]]] = []
    urgent_dips: List[Dict[str, Any]] = []

    for iid, (name, bucket) in roster.items():
        sk = str(iid)
        l_row = latest.get(sk, {})
        h_row = h1.get(sk, {})
        ts_st = ts_items.get(sk, {})
        mc_st = macro_items.get(sk, {})
        limit_4h = int(mapping.get(iid, {}).get("limit") or 2)

        live_low = int(l_row.get("low") or 0)
        live_high = int(l_row.get("high") or 0)
        if live_low <= 0 and live_high <= 0:
            continue

        p10_low = int(ts_st.get("p10_low") or 0)
        med = int(ts_st.get("median") or mc_st.get("median_30d") or 0)
        p80_high = int(ts_st.get("p80_high") or 0)
        if med <= 0:
            continue

        slope_30d = float(mc_st.get("slope_30d") or 0.0)
        slope_90d = float(mc_st.get("slope_90d") or 0.0)
        avg_vol = float(mc_st.get("avg_daily_vol_30d") or 0.0)
        wknd_disc = float(ts_st.get("weekend_discount_pct") or 0.0)
        reb_rate = float(ts_st.get("rebound_rate") or 0.0)
        avg_reb_h = float(ts_st.get("avg_rebound_h") or 0.0)
        vol_1h = int((h_row.get("highPriceVolume") or 0) + (h_row.get("lowPriceVolume") or 0))

        # Competitive Semi-Lowball Bid (zero margin check — anchored to p10 / live floor)
        anchor_floor = p10_low if p10_low > 0 else int(med * 0.92)
        if live_low > 0 and live_low <= anchor_floor:
            semi_bid = live_low + max(1, int(live_low * 0.001))
        else:
            semi_bid = int(anchor_floor * 1.005)

        fast_sell = int(med * 0.99)
        greedy_sell = int((p80_high if p80_high > med else med * 1.05) * 0.99)

        # Uncapped per-slot GP — bounded ONLY by bankroll & 4h buy limit
        max_afford = bankroll // semi_bid if semi_bid > 0 else 0
        qty = min(limit_4h, max_afford)
        if qty <= 0:
            continue

        cap_gp = qty * semi_bid
        net_per_fast = rs3_net_per_item(semi_bid, fast_sell, iid)
        net_gp_fast = net_per_fast * qty
        net_roi_fast = rs3_net_roi(semi_bid, fast_sell, iid)
        net_gp_greedy = rs3_net_per_item(semi_bid, greedy_sell, iid) * qty

        # Gate checks
        falling_knife = (slope_30d < max_30d_drop) or (slope_90d < max_90d_drop)
        low_vol = (avg_vol > 0 and avg_vol < min_daily_vol and vol_1h < 2)
        in_dip_zone = (live_low > 0 and p10_low > 0 and live_low <= p10_low * 1.02)
        near_dip = (live_low > 0 and p10_low > 0 and live_low <= p10_low * 1.05)

        if falling_knife:
            signal = "⛔ FALLING KNIFE"
            rank_tier = 4
        elif low_vol:
            signal = "⛔ LOW VOL"
            rank_tier = 4
        elif in_dip_zone and net_gp_fast >= min_net_gp and net_roi_fast >= min_net_roi and (reb_rate >= min_reb_rate or ts_st.get("dip_events", 0) == 0):
            signal = "🔥 BUY DIP NOW" + (" [WKND]" if wknd_active else "")
            rank_tier = 0
            urgent_dips.append({
                "id": iid,
                "name": name,
                "bucket": bucket,
                "bid": semi_bid,
                "fast_sell": fast_sell,
                "greedy_sell": greedy_sell,
                "qty": qty,
                "net_fast": net_gp_fast,
                "roi_fast": net_roi_fast,
                "reb_rate": reb_rate,
                "wknd_disc": wknd_disc,
            })
        elif (wknd_active or near_dip) and net_gp_fast >= min_net_gp and net_roi_fast >= min_net_roi:
            signal = "🎯 FISH BID" + (" [WKND]" if wknd_active else "")
            rank_tier = 1
        elif net_gp_fast >= min_net_gp and net_roi_fast >= min_net_roi:
            signal = "👀 WATCH"
            rank_tier = 2
        else:
            signal = "SKIP (THIN)"
            rank_tier = 3

        notes = (
            f"Live {fmt_gp(live_low)}/{fmt_gp(live_high)} | p10 {fmt_gp(p10_low)} | "
            f"WkndDisc {wknd_disc*100:+.1f}% | Reb {reb_rate*100:.0f}% ({avg_reb_h:.0f}h) | "
            f"30d {slope_30d*100:+.1f}% | Vol {avg_vol:.0f}/d"
        )
        row = [
            now_str,
            signal,
            bucket,
            name,
            semi_bid,
            fast_sell,
            greedy_sell,
            qty,
            cap_gp,
            net_gp_fast,
            f"{net_roi_fast*100:.2f}%",
            net_gp_greedy,
            f"{wknd_disc*100:+.1f}%",
            f"{reb_rate*100:.0f}%",
            f"{slope_30d*100:+.1f}%",
            notes,
        ]
        rows.append((rank_tier, -net_gp_fast, row))

    # Multi-Piece Assembly Arbitrage rows
    name_to_id = {info["name"].strip().lower(): iid for iid, info in mapping.items() if info.get("name")}
    for out_name, parts in ASSEMBLY_RECIPES:
        out_id = name_to_id.get(out_name.lower())
        if not out_id:
            continue
        out_high = int(latest.get(str(out_id), {}).get("high") or 0)
        if out_high <= 0:
            continue
        total_cost = 0
        ok = True
        part_desc = []
        for pname, pqty in parts:
            pid = name_to_id.get(pname.lower())
            if not pid:
                ok = False
                break
            plo = int(latest.get(str(pid), {}).get("low") or latest.get(str(pid), {}).get("high") or 0)
            if plo <= 0:
                ok = False
                break
            total_cost += plo * pqty
            part_desc.append(f"{pqty}x {pname}@{fmt_gp(plo)}")
        if not ok or total_cost <= 0 or total_cost > bankroll:
            continue
        sell_target = int(out_high * 0.99)
        net_gp = rs3_net_per_item(total_cost, sell_target, out_id)
        net_roi = net_gp / float(total_cost)
        if net_gp >= min_net_gp and net_roi >= 0.03:
            row = [
                now_str,
                "🧩 ASSEMBLE ARB",
                "ASSEMBLY_ARB",
                out_name,
                total_cost,
                sell_target,
                out_high,
                1,
                total_cost,
                net_gp,
                f"{net_roi*100:.2f}%",
                rs3_net_per_item(total_cost, out_high, out_id),
                "N/A",
                "N/A",
                "N/A",
                " + ".join(part_desc),
            ]
            rows.append((1, -net_gp, row))

    rows.sort(key=lambda x: (x[0], x[1]))
    return [r[2] for r in rows], urgent_dips


# =============================================================================
# ACTIVE OFFER WATCHDOG (FIXED: NO FALSE STOP LOSS WHEN BOUGHT_AT IS BLANK)
# =============================================================================
def run_active_offer_watchdog(
    now_utc: dt.datetime,
    now_str: str,
    cfg: Dict[str, Any],
    mapping: Dict[int, Dict[str, Any]],
    latest: Dict[str, Any],
) -> Tuple[List[List[Any]], List[List[Any]], List[str]]:
    offers = fetch_remote_csv_dicts(cfg.get("active_offers_csv_url", ""), header_marker="Slot")
    name_to_id = {info["name"].strip().lower(): iid for iid, info in mapping.items() if info.get("name")}
    stop_loss_pct = float(cfg.get("stop_loss_pct", 0.04))

    brief_rows: List[List[Any]] = []
    alert_rows: List[List[Any]] = []
    discord_lines: List[str] = []
    now_ts = int(now_utc.timestamp())

    for row in offers:
        slot = row.get("Slot", "").strip()
        status = row.get("Status", "").strip().upper()
        item_name = row.get("Item_Name", "").strip()
        if not slot or slot.lower() == "total" or status not in ("OPEN_BUY", "OPEN_SELL") or not item_name:
            continue

        iid = name_to_id.get(item_name.lower(), 0)
        qty = int(parse_num(row.get("Qty"), 0))
        offer_price = int(parse_num(row.get("Offer_Price"), 0))
        bought_at = int(parse_num(row.get("Bought_At"), 0))
        placed_raw = row.get("Placed_UTC", "").strip()

        age_h = 0.0
        for fmt in ("%Y-%m-%d %H:%M", "%Y-%m-%d %H:%M:%S", "%Y-%m-%d"):
            try:
                p_dt = dt.datetime.strptime(placed_raw, fmt).replace(tzinfo=dt.timezone.utc)
                age_h = max(0.0, (now_utc - p_dt).total_seconds() / 3600.0)
                break
            except Exception:
                continue

        l_row = latest.get(str(iid), {})
        live_low = int(l_row.get("low") or 0)
        live_high = int(l_row.get("high") or 0)
        is_f2p = "F2P" if mapping.get(iid, {}).get("members") is False else "P2P"

        action = "HOLD"
        detail = f"Live IS {live_low:,} / IB {live_high:,} | Age {age_h:.1f}h"

        if status == "OPEN_SELL":
            # Only trigger STOP LOSS when real Bought_At cost basis is entered!
            if bought_at > 0 and live_low > 0:
                drawdown = (live_low - bought_at) / float(bought_at)
                if drawdown <= -stop_loss_pct and (live_high == 0 or live_high < offer_price * 0.96):
                    action = "PRICE DROPPING"
                    detail = f"Price dropping ({drawdown*100:.1f}% below your {bought_at:,} cost | Live IS {live_low:,} / IB {live_high:,}) — hold or cut losses?"
                    alert_rows.append([now_ts, now_str, "OFFER_PRICE_DROPPING", item_name, is_f2p, f"[{slot}] {detail}"])
                    discord_lines.append(f"• **{slot} — PRICE DROPPING** | {item_name} (×{qty:,}): {detail}")
        elif status == "OPEN_BUY":
            if age_h >= 24.0:
                action = "CANCEL BUY"
                detail = f"Stale buy — not buying ({age_h:.1f}h >= 24h); cancel to free slot"
                alert_rows.append([now_ts, now_str, "OFFER_CANCEL_BUY", item_name, is_f2p, f"[{slot}] {detail}"])
                discord_lines.append(f"• **{slot} — CANCEL BUY** | {item_name} (×{qty:,}): {detail}")
            elif live_low > 0 and live_high > 0:
                live_roi = rs3_net_roi(live_low, live_high, iid)
                if live_roi < 0.015 and offer_price < live_low * 0.85:
                    action = "CANCEL BUY"
                    detail = f"Margin gone ({live_roi*100:.1f}% net after 2% tax | Live {live_low:,}→{live_high:,})"
                    alert_rows.append([now_ts, now_str, "OFFER_CANCEL_BUY", item_name, is_f2p, f"[{slot}] {detail}"])
                    discord_lines.append(f"• **{slot} — CANCEL BUY** | {item_name} (×{qty:,}): {detail}")

        brief_rows.append([
            now_str, "ACTIVE_OFFER", item_name, f"{slot} | {action}",
            offer_price, live_low if action == "PRICE DROPPING" else offer_price,
            qty, "", "", "", detail
        ])

    return brief_rows, alert_rows, discord_lines


# =============================================================================
# LIQUID / SWING / FLASH DUMP / DECANT / MACHINE SCANNERS (UNCAPPED SLOT GP)
# =============================================================================
def scan_fast_and_swing(
    now_str: str,
    cfg: Dict[str, Any],
    mapping: Dict[int, Dict[str, Any]],
    latest: Dict[str, Any],
    h1: Dict[str, Any],
) -> Tuple[List[List[Any]], List[List[Any]], List[List[Any]], List[List[Any]]]:
    """Scan liquid/swing market with NO per-slot GP cap and raised net GP floors."""
    bankroll = int(cfg["bankroll_gp"] * (1.0 - cfg["cash_reserve_pct"]))
    vol_cap = float(cfg["vol_cap_pct"])
    f_min_roi = float(cfg["liquid_min_net_roi"])
    f_min_gp = int(cfg["liquid_min_net_gp"])
    s_min_roi = float(cfg["swing_min_net_roi"])
    s_min_gp = int(cfg["swing_min_net_gp"])

    persist = load_json(PERSISTENCE_PATH, {})
    new_persist: Dict[str, int] = {}

    fast_cands: List[Tuple[float, List[Any]]] = []
    swing_cands: List[Tuple[float, List[Any]]] = []
    flash_alerts: List[List[Any]] = []
    cat_rows: List[Tuple[float, List[Any]]] = []

    now_ts = int(time.time())
    for iid, info in mapping.items():
        name = info.get("name", "")
        if not name or "+ 1" in name or "+ 2" in name or "+ 3" in name or "+ 4" in name or "+ 5" in name:
            continue
        sk = str(iid)
        l_row = latest.get(sk, {})
        h_row = h1.get(sk, {})
        lo = int(l_row.get("low") or 0)
        hi = int(l_row.get("high") or 0)
        avg_lo = int(h_row.get("avgLowPrice") or 0)
        avg_hi = int(h_row.get("avgHighPrice") or 0)
        v_lo = int(h_row.get("lowPriceVolume") or 0)
        v_hi = int(h_row.get("highPriceVolume") or 0)
        vol_1h = v_lo + v_hi
        limit_4h = int(info.get("limit") or 100)
        is_f2p = "F2P" if info.get("members") is False else "P2P"

        if lo <= 0 or hi <= lo or vol_1h < 20:
            continue

        # Flash Dump Sniper (filtered to >= flash_dump_min_net_gp upside!)
        if avg_lo > 0 and lo < avg_lo * (1.0 - float(cfg["flash_dump_min_drop_pct"])):
            drop_pct = (lo - avg_lo) / float(avg_lo)
            qty_dump = min(limit_4h, bankroll // lo) if lo > 0 else 0
            est_upside = rs3_net_per_item(lo, hi, iid) * qty_dump
            if est_upside >= int(cfg["flash_dump_min_net_gp"]):
                flash_alerts.append([
                    now_ts, now_str, "FLASH_DUMP", name, is_f2p,
                    f"Dropped {drop_pct*100:.1f}% vs 1h avg | IB {hi:,} | Low {lo:,} (1h avg {avg_lo:,}) | Lim {limit_4h:,} | Est +{fmt_gp(est_upside)}"
                ])

        spread = hi - lo
        buy_t = lo + max(1, int(spread * 0.10))
        sell_t = hi - max(1, int(spread * 0.10))
        net_item = rs3_net_per_item(buy_t, sell_t, iid)
        roi = rs3_net_roi(buy_t, sell_t, iid)
        if net_item <= 0 or roi < f_min_roi or roi > 0.35:
            continue

        # Spread persistence counter
        raw_p = persist.get(sk, 0)
        prev_p = int(raw_p.get("count", raw_p.get("streak", 0))) if isinstance(raw_p, dict) else int(parse_num(raw_p, 0))
        p_count = prev_p + 1
        new_persist[sk] = p_count
        if p_count < 2:
            continue

        # Uncapped slot GP — bounded ONLY by bankroll, buy limit, and volume
        flow = (v_hi / float(v_lo)) if v_lo > 0 else 1.0
        thin_vol = min(v_lo, v_hi) if (v_lo > 0 and v_hi > 0) else max(1, vol_1h // 4)

        # Fast 4h sizing
        qty_fast = min(limit_4h, int(thin_vol * 4 * vol_cap), bankroll // buy_t)
        if qty_fast > 0:
            net_fast = qty_fast * net_item
            if net_fast >= f_min_gp and roi >= f_min_roi:
                est_fill_h = max(0.5, min(4.0, qty_fast / max(1.0, thin_vol * vol_cap)))
                gp_hr = net_fast / est_fill_h
                tag = f"4h | {'BUY NOW' if flow >= 0.75 else 'CAUTION (Dumping)'} | {p_count}x"
                fast_cands.append((gp_hr, [
                    now_str, "", name, tag, buy_t, sell_t, qty_fast, qty_fast * buy_t,
                    net_fast, f"{roi*100:.2f}%", f"{fmt_gp(gp_hr)}/hr | Flow:{flow:.2f}x | EstFill:{est_fill_h:.1f}h"
                ]))

        # Swing 8-12h sizing (uncapped slot GP)
        mult = float(cfg.get("overnight_limit_multiplier_max", 3.0))
        qty_swing = min(int(limit_4h * mult), int(thin_vol * 10 * vol_cap), bankroll // buy_t)
        if qty_swing > 0:
            net_swing = qty_swing * net_item
            if net_swing >= s_min_gp and roi >= s_min_roi:
                est_fill_h = max(1.5, min(10.0, qty_swing / max(1.0, thin_vol * vol_cap)))
                gp_hr = net_swing / est_fill_h
                tag = f"12h | {'BUY NOW (Overnight)' if flow >= 0.70 else 'WAIT (Dumping)'} | {p_count}x"
                swing_cands.append((net_swing, [
                    now_str, "", name, tag, buy_t, sell_t, qty_swing, qty_swing * buy_t,
                    net_swing, f"{roi*100:.2f}%", f"{fmt_gp(gp_hr)}/hr | Flow:{flow:.2f}x | EstFill:{est_fill_h:.1f}h"
                ]))

        full_net = limit_4h * net_item
        if full_net >= f_min_gp:
            cat_rows.append((full_net, [
                now_str, "LIQUID_SWING", name, is_f2p, buy_t, sell_t, limit_4h,
                limit_4h * buy_t, full_net, f"{roi*100:.2f}%", vol_1h, f"{p_count}x"
            ]))

    save_json(PERSISTENCE_PATH, new_persist)
    fast_cands.sort(key=lambda x: -x[0])
    swing_cands.sort(key=lambda x: -x[0])
    cat_rows.sort(key=lambda x: -x[0])

    fast_out: List[List[Any]] = []
    for idx in range(8):
        if idx < len(fast_cands):
            r = list(fast_cands[idx][1])
            r[1] = f"FAST_{idx+1}"
            fast_out.append(r)
        else:
            fast_out.append([now_str, f"FAST_{idx+1}", "NO QUALIFYING PLAY — HOLD SLOT", "HOLD", "", "", "", 0, 0, "", "Zero junk padding"])

    swing_out: List[List[Any]] = []
    for idx in range(8):
        if idx < len(swing_cands):
            r = list(swing_cands[idx][1])
            r[1] = f"SWING_{idx+1}"
            swing_out.append(r)
        else:
            swing_out.append([now_str, f"SWING_{idx+1}", "NO QUALIFYING PLAY — HOLD SLOT", "HOLD", "", "", "", 0, 0, "", "Zero junk padding"])

    return fast_out, swing_out, flash_alerts, [r[1] for r in cat_rows[:50]]


def scan_decant_arb(now_str: str, mapping: Dict[int, Dict[str, Any]], latest: Dict[str, Any], h1: Dict[str, Any]) -> List[List[Any]]:
    by_name = {info["name"].strip().lower(): (iid, info) for iid, info in mapping.items() if info.get("name")}
    out: List[Tuple[float, List[Any]]] = []
    for base in DECANT_POTIONS:
        p3 = by_name.get(f"{base.lower()} (3)")
        p4 = by_name.get(f"{base.lower()} (4)")
        if not p3 or not p4:
            continue
        id3, info3 = p3
        id4, _ = p4
        buy3 = int(latest.get(str(id3), {}).get("low") or 0)
        sell4 = int(latest.get(str(id4), {}).get("high") or 0)
        if buy3 <= 0 or sell4 <= 0:
            continue
        lim = int(info3.get("limit") or 2500)
        sets = lim // 4  # 4x 3-dose -> 3x 4-dose
        cap = sets * 4 * buy3
        gross4 = sets * 3 * (sell4 - rs3_ge_tax(sell4, id4))
        net = gross4 - cap
        roi = net / float(cap) if cap > 0 else 0.0
        v3 = int((h1.get(str(id3), {}).get("lowPriceVolume") or 0) + (h1.get(str(id3), {}).get("highPriceVolume") or 0))
        v4 = int((h1.get(str(id4), {}).get("lowPriceVolume") or 0) + (h1.get(str(id4), {}).get("highPriceVolume") or 0))
        if net > 500_000 and min(v3, v4) >= 15:
            out.append((net, [now_str, base, buy3, sell4, lim, sets, cap, net, f"{roi*100:.2f}%", min(v3, v4)]))
    out.sort(key=lambda x: -x[0])
    return [r[1] for r in out]


def scan_machine_arb(now_str: str, mapping: Dict[int, Dict[str, Any]], latest: Dict[str, Any], h1: Dict[str, Any]) -> List[List[Any]]:
    rows: List[Tuple[float, List[Any]]] = []
    alch_overhead = 585  # Nature rune + divine charge estimate

    # 1x Alchemiser mk. II (15/hr = 360/day = 2,520/wk; 0% GE tax on alch coins)
    for iid, info in mapping.items():
        ha = int(info.get("highalch") or 0)
        if ha < 15000:
            continue
        buy = int(latest.get(str(iid), {}).get("high") or 0)
        vol = int((h1.get(str(iid), {}).get("highPriceVolume") or 0) + (h1.get(str(iid), {}).get("lowPriceVolume") or 0))
        if buy <= 0 or vol < 25:
            continue
        net_item = ha - buy - alch_overhead
        if net_item >= 2500:
            daily = net_item * 360
            weekly = daily * 7
            rows.append((weekly, [
                now_str, "1x Alchemiser mk. II (15/hr)", info["name"], f"High Alch ({ha:,}, 0% tax)",
                buy, net_item, daily, weekly, buy * 2520, f"1 Lim ({info.get('limit', 100):,}) | 1h Vol {vol:,}"
            ]))

    rows.sort(key=lambda x: -x[0])
    alch_top = [r[1] for r in rows[:5]]

    # 2x Auto Disassembler mk. II (120/hr = 2,880/day)
    by_name = {info["name"].strip().lower(): iid for iid, info in mapping.items() if info.get("name")}
    da_rows: List[Tuple[float, List[Any]]] = []
    for item_name, est_output, note in DISASSEMBLER_CANDIDATES:
        iid = by_name.get(item_name.lower())
        if not iid:
            continue
        buy = int(latest.get(str(iid), {}).get("high") or 0)
        if buy <= 0:
            continue
        net_item = round(est_output - buy, 1)
        if net_item > 100:
            daily = round(net_item * 2880)
            weekly = daily * 7
            da_rows.append((weekly, [
                now_str, "2x Auto Disassembler mk. II", item_name, "Historic+Classic+EmptyChg",
                buy, net_item, daily, weekly, buy * 26000, note
            ]))
    da_rows.sort(key=lambda x: -x[0])
    return alch_top + [r[1] for r in da_rows[:8]]


# =============================================================================
# SINGLE-ITEM DEEP DIVE (CHECK_ITEM SHORTCUT MODE — EXITS IMMEDIATELY)
# =============================================================================
def _fmt_age(ts: Optional[int], now_ts: int) -> str:
    if not ts or ts <= 0:
        return "n/a"
    diff = max(0, now_ts - int(ts))
    if diff < 60:
        return f"{diff}s ago"
    if diff < 3600:
        return f"{diff // 60}m ago"
    if diff < 86400:
        return f"{diff / 3600.0:.1f}h ago"
    return f"{diff / 86400.0:.1f}d ago"


def resolve_single_item(
    query: str,
    mapping: Dict[int, Dict[str, Any]],
) -> Tuple[Optional[int], List[str]]:
    """Resolve user query (item name or numeric ID) to a single item ID + suggestions."""
    q = query.strip()
    if not q:
        return None, []
    if q.isdigit():
        iid = int(q)
        if iid in mapping:
            return iid, []

    ql = q.lower()
    for iid, meta in mapping.items():
        if str(meta.get("name", "")).strip().lower() == ql:
            return iid, []

    starts = [
        (len(str(m.get("name", ""))), iid, str(m.get("name", "")))
        for iid, m in mapping.items()
        if str(m.get("name", "")).lower().startswith(ql)
    ]
    if starts:
        starts.sort()
        return starts[0][1], [x[2] for x in starts[1:4]]

    tokens = [t for t in ql.split() if t]
    matches = []
    for iid, m in mapping.items():
        nm = str(m.get("name", ""))
        nml = nm.lower()
        if ql in nml or (tokens and all(t in nml for t in tokens)):
            matches.append((len(nm), iid, nm))
    if matches:
        matches.sort()
        return matches[0][1], [x[2] for x in matches[1:4]]

    return None, []


def _lookup_price_at_age(
    series: List[Tuple[int, float]],
    now_ts: int,
    age_sec: int,
    max_tol_sec: int,
) -> Optional[float]:
    """Return price from (ts, price) sorted list closest to now_ts - age_sec within tolerance."""
    if not series:
        return None
    target = now_ts - age_sec
    best_diff = None
    best_price = None
    for ts, pr in series:
        diff = abs(ts - target)
        if best_diff is None or diff < best_diff:
            best_diff = diff
            best_price = pr
    if best_diff is not None and best_diff <= max_tol_sec:
        return best_price
    return None


def _fetch_weird_gloop_single_history(item_id: int) -> Dict[str, Any]:
    """Fetch full multi-year daily history (up to 5y+) for a single item from Weird Gloop."""
    out: Dict[str, Any] = {"all_series": []}
    url_all = f"{WEIRD_GLOOP_BASE}/all?id={item_id}"
    data_all = http_get_json(url_all, timeout=20)
    pts_all = data_all.get(str(item_id), []) if isinstance(data_all, dict) else []

    if not isinstance(pts_all, list) or not pts_all:
        url90 = f"{WEIRD_GLOOP_BASE}/last90d?id={item_id}"
        data90 = http_get_json(url90, timeout=15)
        pts_all = data90.get(str(item_id), []) if isinstance(data90, dict) else []

    series: List[Tuple[int, float]] = []
    if isinstance(pts_all, list):
        for pt in pts_all:
            pr = parse_num(pt.get("price"), 0)
            raw_ts = pt.get("timestamp")
            ts = 0
            if isinstance(raw_ts, (int, float)):
                ts = int(raw_ts)
            elif isinstance(raw_ts, str):
                s_ts = raw_ts.strip()
                if s_ts.isdigit():
                    ts = int(s_ts)
                else:
                    try:
                        ts = int(dt.datetime.fromisoformat(s_ts.replace("Z", "+00:00")).timestamp())
                    except Exception:
                        ts = int(parse_num(s_ts, 0))
            if ts > 1e12:
                ts //= 1000
            if pr > 0 and ts > 0:
                series.append((ts, pr))
    if not series:
        g = http_get_json(f"{JAGEX_GRAPH_BASE}/{item_id}.json", timeout=15)
        if isinstance(g, dict) and isinstance(g.get("daily"), dict):
            for k_ts, v_pr in g["daily"].items():
                ts = int(parse_num(k_ts, 0))
                if ts > 1e12:
                    ts //= 1000
                pr = parse_num(v_pr, 0)
                if pr > 0 and ts > 0:
                    series.append((ts, pr))
    series.sort(key=lambda x: x[0])
    out["all_series"] = series

    if series:
        vals_all = [x[1] for x in series]
        vals90 = vals_all[-90:]
        vals30 = vals_all[-30:]
        out["guide"] = round(vals_all[-1])
        out["avg_7d"] = round(statistics.mean(vals_all[-7:])) if len(vals_all) >= 2 else round(vals_all[-1])
        out["avg_30d"] = round(statistics.mean(vals30)) if len(vals30) >= 2 else round(vals_all[-1])
        out["avg_90d"] = round(statistics.mean(vals90))
        out["low_30d"] = round(min(vals30))
        out["high_30d"] = round(max(vals30))
        out["low_90d"] = round(min(vals90))
        out["high_90d"] = round(max(vals90))
        if len(vals30) >= 20 and vals30[0] > 0:
            out["slope_30d"] = (vals30[-1] - vals30[0]) / float(vals30[0])
        elif len(vals_all) >= 7 and vals_all[-7] > 0:
            out["slope_30d"] = (vals_all[-1] - vals_all[-7]) / float(vals_all[-7])
        else:
            out["slope_30d"] = 0.0
        vals_1y = vals_all[-365:]
        if vals_1y:
            out["avg_1y"] = round(statistics.mean(vals_1y))
            out["low_1y"] = round(min(vals_1y))
            out["high_1y"] = round(max(vals_1y))
    return out


def run_single_item_check(
    query: str,
    now_utc: dt.datetime,
    now_str: str,
    cfg: Dict[str, Any],
    webhook: str,
    mapping: Dict[int, Dict[str, Any]],
    latest: Dict[str, Any],
    h1: Dict[str, Any],
) -> None:
    """Deep-dive single-item check for CHECK_ITEM shortcut; posts ONLY this item to Discord."""
    now_ts = int(now_utc.timestamp())
    iid, alts = resolve_single_item(query, mapping)
    if iid is None:
        msg = f"❌ **GE Check — Item not found:** `{query}`\nTry the exact RS3 item name or numeric item ID."
        print(msg)
        if webhook:
            post_discord(webhook, msg)
        return

    meta = mapping[iid]
    name = str(meta.get("name", f"Item {iid}"))
    limit = int(meta.get("limit") or 0)
    highalch = int(meta.get("highalch") or 0)
    is_f2p = "F2P" if meta.get("members") is False else "P2P"
    tax_note = "0% Tax (Exempt)" if iid == BOND_ITEM_ID else "2% RS3 GE Tax"

    l_row = latest.get(str(iid), {}) if isinstance(latest, dict) else {}
    live_ib = int(l_row.get("high") or 0)
    live_is = int(l_row.get("low") or 0)
    ib_age = _fmt_age(l_row.get("highTime"), now_ts)
    is_age = _fmt_age(l_row.get("lowTime"), now_ts)

    m5_raw = http_get_json(f"{WIKI_BASE}/5m", timeout=15)
    m5_data = m5_raw.get("data", {}) if isinstance(m5_raw, dict) else {}
    m5 = m5_data.get(str(iid), {}) if isinstance(m5_data, dict) else {}
    m5_high = int(m5.get("avgHighPrice") or 0)
    m5_low = int(m5.get("avgLowPrice") or 0)
    m5_hvol = int(m5.get("highPriceVolume") or 0)
    m5_lvol = int(m5.get("lowPriceVolume") or 0)

    h1_row = h1.get(str(iid), {}) if isinstance(h1, dict) else {}
    h1_high = int(h1_row.get("avgHighPrice") or 0)
    h1_low = int(h1_row.get("avgLowPrice") or 0)
    h1_hvol = int(h1_row.get("highPriceVolume") or 0)
    h1_lvol = int(h1_row.get("lowPriceVolume") or 0)
    h1_vol = h1_hvol + h1_lvol

    if h1_vol > 0:
        flow_ratio = h1_hvol / float(max(1, h1_lvol))
        if flow_ratio >= 1.35:
            flow_lbl = f"Buying pressure ({flow_ratio:.2f}x)"
        elif flow_ratio <= 0.72:
            flow_lbl = f"Dumping pressure ({flow_ratio:.2f}x)"
        else:
            flow_lbl = f"Balanced ({flow_ratio:.2f}x)"
    else:
        flow_lbl = "Low/no 1h volume"

    ts_stats: Dict[str, Any] = {}
    ts_series: List[Tuple[int, float]] = []
    tpl = _probe_timeseries_template(iid)
    if tpl:
        ts_raw = http_get_json(tpl.format(iid=iid), timeout=15)
        ts_pts = ts_raw.get("data", []) if isinstance(ts_raw, dict) else []
        if isinstance(ts_pts, list) and ts_pts:
            ts_stats = analyze_timeseries_points(ts_pts)
            for pt in ts_pts:
                t_val = int(parse_num(pt.get("timestamp"), 0))
                hi = parse_num(pt.get("avgHighPrice"), 0)
                lo = parse_num(pt.get("avgLowPrice"), 0)
                mid = (hi + lo) / 2.0 if (hi > 0 and lo > 0) else (hi or lo)
                if t_val > 0 and mid > 0:
                    ts_series.append((t_val, mid))
            ts_series.sort(key=lambda x: x[0])

    wg = _fetch_weird_gloop_single_history(iid)

    ref_buy = live_is or h1_low or wg.get("guide", 0)
    ref_sell = live_ib or h1_high or wg.get("guide", 0)
    bankroll = int(parse_num(cfg.get("bankroll_gp"), 750_000_000))
    tax_1 = rs3_ge_tax(ref_sell, iid) if ref_sell > 0 else 0
    be_sell = rs3_breakeven_sell(ref_buy, iid) if ref_buy > 0 else 0
    net_1 = rs3_net_per_item(ref_buy, ref_sell, iid) if (ref_buy > 0 and ref_sell > 0) else 0
    roi_1 = rs3_net_roi(ref_buy, ref_sell, iid) if (ref_buy > 0 and ref_sell > 0) else 0.0
    gross_spread = (ref_sell - ref_buy) if (ref_buy > 0 and ref_sell > 0) else 0

    max_afford = (bankroll // ref_buy) if ref_buy > 0 else 0
    max_qty = min(limit, max_afford) if limit > 0 else max_afford
    max_qty = max(1, max_qty) if ref_buy > 0 and ref_buy <= bankroll else 0
    max_cap = max_qty * ref_buy
    max_net = max_qty * net_1

    p10 = int(ts_stats.get("p10_low") or 0)
    med = int(ts_stats.get("median") or 0)
    p80 = int(ts_stats.get("p80_high") or 0)
    wknd_disc = float(ts_stats.get("weekend_discount_pct") or 0.0)
    reb_rate = float(ts_stats.get("rebound_rate") or 0.0)
    reb_h = float(ts_stats.get("avg_rebound_h") or 0.0)
    dip_cnt = int(ts_stats.get("dip_events") or 0)
    slope_30d = float(wg.get("slope_30d") or 0.0)

    semi_bid = min(ref_buy, p10) if (ref_buy > 0 and p10 > 0) else ref_buy
    if semi_bid > 0 and ref_buy > 0 and semi_bid < ref_buy * 0.90:
        semi_bid = round(ref_buy * 0.97)
    fast_sell = max(ref_sell, med) if (ref_sell > 0 and med > 0) else ref_sell
    greedy_sell = max(fast_sell, p80) if p80 > 0 else fast_sell

    fast_net_1 = rs3_net_per_item(semi_bid, fast_sell, iid) if (semi_bid > 0 and fast_sell > 0) else 0
    fast_roi = rs3_net_roi(semi_bid, fast_sell, iid) if (semi_bid > 0 and fast_sell > 0) else 0.0
    greedy_net_1 = rs3_net_per_item(semi_bid, greedy_sell, iid) if (semi_bid > 0 and greedy_sell > 0) else 0
    greedy_roi = rs3_net_roi(semi_bid, greedy_sell, iid) if (semi_bid > 0 and greedy_sell > 0) else 0.0

    low_30 = wg.get("low_30d", 0)
    high_30 = wg.get("high_30d", 0)
    pos_30_str = ""
    if low_30 > 0 and high_30 > low_30 and ref_buy > 0:
        pct_pos = max(0.0, min(100.0, (ref_buy - low_30) / float(high_30 - low_30) * 100.0))
        pos_30_str = f" ({pct_pos:.0f}% of 30d range)"

    if ref_buy <= 0 or ref_sell <= 0:
        verdict = "🟡 THIN DATA — CHECK IN-GAME"
    elif slope_30d <= -0.15:
        verdict = "🔴 AVOID — FALLING KNIFE (30d downtrend)"
    elif p10 > 0 and ref_buy <= p10 * 1.02 and (fast_roi >= 0.03 or fast_net_1 * max(1, max_qty) >= 5_000_000):
        verdict = "🔥 STRONG DIP BUY (Near p10 floor)"
    elif (roi_1 >= 0.03 and max_net >= 1_000_000) or (roi_1 >= 0.015 and max_net >= 2_500_000):
        verdict = "✅ SOLID FLIP (Live margin profitable)"
    elif fast_roi >= 0.03 or (net_1 > 0 and max_net >= 500_000):
        verdict = "🟡 SEMI-LOWBALL FISH (Thin live spread — wait for dip)"
    else:
        verdict = "🔴 AVOID — MARGIN GONE AFTER TAX"

    exposure_lines = []
    offers = fetch_remote_csv_dicts(cfg.get("active_offers_csv_url", ""), header_marker="Slot")
    for o in offers:
        if str(o.get("Item_Name", "")).strip().lower() == name.lower():
            st = str(o.get("Status", "")).upper()
            if st in ("OPEN_BUY", "OPEN_SELL"):
                exposure_lines.append(
                    f"Active {o.get('Slot')}: {st} ×{int(parse_num(o.get('Qty'))):,} @ {int(parse_num(o.get('Offer_Price'))):,}"
                )
    bank = fetch_remote_csv_dicts(cfg.get("bank_inventory_csv_url", ""), header_marker="Item_Name")
    for b in bank:
        if str(b.get("Item_Name", "")).strip().lower() == name.lower():
            bqty = int(parse_num(b.get("Qty")))
            if bqty > 0:
                exposure_lines.append(f"Bank ({b.get('Tab', '?')}): ×{bqty:,} ({b.get('Status', 'BANKED')})")

    lines = [
        f"🔎 **GE Deep Dive: {name}** (`ID {iid}` | {is_f2p} | 4h Limit: `{limit:,}` | {tax_note})",
        f"**Verdict:** {verdict}",
        "",
        "**Live Market**",
        f"• Instabuy (High): `{live_ib:,}` ({ib_age}) | Instasell (Low): `{live_is:,}` ({is_age})",
        f"• 5m Avg: `{m5_low:,}`–`{m5_high:,}` (Vol `{m5_lvol:,}` sell / `{m5_hvol:,}` buy)",
        f"• 1h Avg: `{h1_low:,}`–`{h1_high:,}` (Vol `{h1_vol:,}` | {flow_lbl})",
    ]
    if highalch > 0:
        lines.append(f"• High Alch: `{highalch:,}` gp")

    lines.extend([
        "",
        "**Flip & Tax Math (Live IS → Live IB)**",
        f"• Gross Spread: `{gross_spread:,}` | Tax: `{tax_1:,}` | Break-even Sell: `{be_sell:,}`",
        f"• Net / Item: `{net_1:+,}` gp (`{roi_1*100:+.2f}%` ROI)",
    ])
    if max_qty > 0:
        lines.append(f"• Max Play (×{max_qty:,}, Cap `{fmt_gp(max_cap)}`): **`{fmt_gp(max_net)}`** net")

    # Multi-horizon price & trend table (24h, 72h, 1w, 1m, 6m, 1y, 2y, 3y, 4y, 5y)
    cur_mid = (
        round((live_ib + live_is) / 2.0)
        if (live_ib > 0 and live_is > 0)
        else (ref_buy or ref_sell or wg.get("guide", 0))
    )
    wg_series = wg.get("all_series", []) if isinstance(wg, dict) else []
    horizons = [
        ("24h", 1 * 86400, 18 * 3600, True),
        ("72h", 3 * 86400, 36 * 3600, True),
        ("1w",  7 * 86400, 3 * 86400, False),
        ("1m",  30 * 86400, 5 * 86400, False),
        ("6m",  180 * 86400, 14 * 86400, False),
        ("1y",  365 * 86400, 21 * 86400, False),
        ("2y",  730 * 86400, 30 * 86400, False),
        ("3y",  1095 * 86400, 30 * 86400, False),
        ("4y",  1460 * 86400, 30 * 86400, False),
        ("5y",  1825 * 86400, 30 * 86400, False),
    ]
    horizon_entries: List[str] = []
    if cur_mid > 0:
        for lbl, age_sec, tol_sec, prefer_ts in horizons:
            hist_p = None
            if prefer_ts and ts_series:
                hist_p = _lookup_price_at_age(ts_series, now_ts, age_sec, tol_sec)
            if hist_p is None and wg_series:
                hist_p = _lookup_price_at_age(wg_series, now_ts, age_sec, max(tol_sec, 36 * 3600))
            if hist_p and hist_p > 0:
                chg = (cur_mid - hist_p) / float(hist_p) * 100.0
                arrow = "📈" if chg >= 1.0 else ("📉" if chg <= -1.0 else "➡️")
                horizon_entries.append(f"`{lbl}`: {fmt_gp(hist_p)} ({arrow} {chg:+.1f}%)")

    if horizon_entries:
        lines.extend(["", "**Price & Trend History**"])
        for i in range(0, len(horizon_entries), 2):
            lines.append("• " + " | ".join(horizon_entries[i:i + 2]))

    if wg or ts_stats:
        lines.extend(["", "**Historical & Dip Stats**"])
    if wg:
        if low_30 > 0 and high_30 > 0:
            lines.append(f"• 30d Range: `{low_30:,}` – `{high_30:,}`{pos_30_str} | Guide: `{wg.get('guide', 0):,}`")
    if ts_stats:
        lines.append(
            f"• Floors/Targets: p10 Dip `{p10:,}` | Median `{med:,}` | p80 High `{p80:,}`"
        )
        lines.append(
            f"• Weekend PvM Disc: `{wknd_disc*100:+.1f}%` | Dip Rebound: `{reb_rate*100:.0f}%` ({dip_cnt} dips, avg `{reb_h:.0f}h`)"
        )

    lines.extend([
        "",
        "**Suggested Plan**",
        f"• Bid: `{semi_bid:,}` → Fast Sell: `{fast_sell:,}` (`{fast_net_1:+,}` / `{fast_roi*100:+.1f}%`) | Greedy: `{greedy_sell:,}` (`{greedy_net_1:+,}` / `{greedy_roi*100:+.1f}%`)",
    ])
    if exposure_lines:
        lines.append("• **Your Exposure:** " + " ; ".join(exposure_lines))
    if alts:
        lines.append(f"_Other close matches: {', '.join(alts)}_")

    msg = "\n".join(lines)
    print(msg)
    if webhook:
        post_discord(webhook, msg)


# =============================================================================
# MAIN EXECUTION LOOP
# =============================================================================
def main() -> None:
    now_utc = dt.datetime.now(tz=dt.timezone.utc)
    now_ts = int(now_utc.timestamp())
    now_str = now_utc.strftime("%Y-%m-%d %H:%M UTC")
    cfg = load_config()
    webhook = os.environ.get("DISCORD_WEBHOOK_URL", "").strip()

    print(f"[RS3 GE Engine v{VERSION}] Starting run at {now_str}")

    # 1. Fetch Wiki /mapping, /latest, /1h
    mapping_raw = http_get_json(f"{WIKI_BASE}/mapping")
    latest_raw = http_get_json(f"{WIKI_BASE}/latest")
    h1_raw = http_get_json(f"{WIKI_BASE}/1h")
    if not mapping_raw or not latest_raw:
        print("[ERROR] Failed to fetch core Wiki API feeds; aborting cleanly.")
        return

    mapping = {int(x["id"]): x for x in mapping_raw if "id" in x}
    latest = latest_raw.get("data", {}) if isinstance(latest_raw, dict) else {}
    h1 = h1_raw.get("data", {}) if isinstance(h1_raw, dict) else {}

    # Fast path: Single-item GE Check Shortcut (CHECK_ITEM) -> ONLY post this item & exit!
    check_item = os.environ.get("CHECK_ITEM", "").strip()
    if check_item:
        run_single_item_check(check_item, now_utc, now_str, cfg, webhook, mapping, latest, h1)
        return

    # 2. Resolve High-Ticket Roster + Sync Multi-Source History
    roster = resolve_roster_ids(mapping)
    roster_ids = sorted(roster.keys())
    print(f"[INFO] Resolved {len(roster_ids)} High-Ticket Roster items.")

    append_local_ticks(now_ts, now_utc, roster, latest, h1)
    macro_cache = sync_weird_gloop_90d(roster_ids, now_ts)
    ts_cache = sync_wiki_timeseries(roster_ids, now_ts)

    # 3. Run Active Offer Watchdog (15-min cadence)
    offer_brief_rows, offer_alerts, offer_discord = run_active_offer_watchdog(now_utc, now_str, cfg, mapping, latest)

    # 4. Run High-Ticket Dip Radar + Assembly Arbitrage
    radar_rows, urgent_dips = build_high_ticket_radar(
        now_str, now_utc, cfg, mapping, roster, latest, h1, ts_cache, macro_cache
    )
    write_csv(
        HIGH_TICKET_RADAR_CSV,
        [
            "Updated_UTC", "Signal", "Bucket", "Item_Name", "Semi_Lowball_Bid",
            "Fast_Exit_Sell", "Greedy_Exit_Sell", "Qty", "Capital_GP",
            "Est_Net_GP_Fast", "Est_Net_ROI_Fast", "Est_Net_GP_Greedy",
            "Weekend_Disc_Pct", "Rebound_Rate_Pct", "Slope_30d_Pct", "Notes"
        ],
        radar_rows,
    )

    # 5. Run Fast/Swing/Flash/Decant/Machine Scanners
    fast_rows, swing_rows, flash_alerts, cat_rows = scan_fast_and_swing(now_str, cfg, mapping, latest, h1)
    decant_rows = scan_decant_arb(now_str, mapping, latest, h1)
    machine_rows = scan_machine_arb(now_str, mapping, latest, h1)

    write_csv(CATEGORY_SCANNER_CSV, [
        "Updated_UTC", "Category", "Item_Name", "F2P", "Buy_Target", "Sell_Target",
        "Buy_Limit_4h", "Full_Limit_Cap", "Full_Limit_Net_GP", "Net_ROI", "Vol_1h", "Persistence"
    ], cat_rows)
    write_csv(DECANT_ARB_CSV, [
        "Updated_UTC", "Potion_Base", "Buy_3Dose", "Sell_4Dose", "Limit_4h",
        "Sets_Per_Limit", "Capital_GP", "Net_GP_Limit", "Net_ROI", "Vol_1h_Min"
    ], decant_rows)
    write_csv(MACHINE_ARB_CSV, [
        "Updated_UTC", "Machine", "Input_Item", "Output_Path", "Buy_Price",
        "Net_Per_Item", "Daily_Net_GP", "Weekly_Net_GP", "Stock_Cap_GP", "Notes"
    ], machine_rows)

    # 6. Proof Gate (from Real_Trade_Log)
    real_trades = fetch_remote_csv_dicts(cfg.get("real_trade_log_csv_url", ""), header_marker="Closed_UTC")
    real_count = sum(1 for r in real_trades if r.get("Item_Name"))
    real_wins = sum(1 for r in real_trades if r.get("Result", "").upper() == "WIN")
    real_net = sum(parse_num(r.get("Real_Net_GP"), 0) for r in real_trades if r.get("Item_Name"))
    real_wr = (real_wins / real_count) if real_count > 0 else 0.0

    # 7. Build Dashboard & Latest_Brief (NO DXP fields anywhere!)
    monday_guard = "ON" if is_monday_update_guard(now_utc) else "OFF"
    wknd_tag = "WEEKEND_PVM=ACTIVE" if is_weekend_pvm_window(now_utc) else "WEEKEND_PVM=OFF"
    dip_count = len(urgent_dips)
    verdict = "🟢 ACTIVE DIPS" if dip_count >= 2 else ("🟡 SELECTIVE" if dip_count == 1 or any(r[3] != "HOLD" for r in swing_rows) else "🔴 HOLD CASH")

    summary_row = [
        now_str, "SUMMARY", f"v{VERSION} | {now_utc.strftime('%H:%M UTC')}",
        f"MondayGuard={monday_guard} | {wknd_tag} | SlotCap=NONE",
        "", "", "", int(cfg["bankroll_gp"]), sum(int(parse_num(r[8])) for r in fast_rows if r[3] != "HOLD"), "",
        f"Window: {verdict} | High-Ticket Dips: {dip_count} | Roster: {len(roster_ids)} items"
    ]
    proof_row = [
        now_str, "PROOF_GATE", f"Phase 1 Calibration ({real_count}/20 | WR {real_wr*100:.0f}%)",
        "RealLog=LINKED" if cfg.get("real_trade_log_csv_url") else "RealLog=UNLINKED",
        "", "", real_count, "", round(real_net), f"{real_wr*100:.2f}%",
        f"Real Net GP: {fmt_gp(real_net)}"
    ]

    brief_all = [summary_row, proof_row] + offer_brief_rows + fast_rows + swing_rows
    for r in radar_rows[:6]:
        if r[1].startswith(("🔥", "🎯", "🧩")):
            brief_all.append([now_str, "HIGH_TICKET", r[3], r[1], r[4], r[5], r[7], r[8], r[9], r[10], r[15]])
    for m in machine_rows[:2]:
        brief_all.append([now_str, "MACHINE_ARB", m[2], m[1], m[4], "", "", m[8], m[7], "", f"Net/Item: {m[5]} | Daily: +{fmt_gp(m[6])} | Weekly: +{fmt_gp(m[7])}"])

    write_csv(LATEST_BRIEF_CSV, [
        "Updated_UTC", "Section", "Item_Name", "Tags", "Buy_Target", "Sell_Target",
        "Qty", "Capital_GP", "Est_Net_GP", "Net_ROI", "Details"
    ], brief_all)

    dash_rows = [[now_str, "WINDOW", "SIGNAL", verdict, "", "", "", "", "", "", "", summary_row[10]]]
    for r in radar_rows[:8]:
        if r[1].startswith(("🔥", "🎯", "🧩")):
            dash_rows.append([now_str, "HT_RADAR", r[1], r[3], r[2], r[4], r[5], r[7], r[8], r[9], r[10], r[15]])
    for r in fast_rows[:4]:
        dash_rows.append([now_str, r[1], r[3], r[2], "FAST", r[4], r[5], r[6], r[7], r[8], r[9], r[10]])
    for r in swing_rows[:4]:
        dash_rows.append([now_str, r[1], r[3], r[2], "SWING", r[4], r[5], r[6], r[7], r[8], r[9], r[10]])
    write_csv(DASHBOARD_CSV, [
        "Updated_UTC", "Slot", "Tag", "Item_Name", "Bucket", "Buy_Target",
        "Sell_Target", "Qty", "Capital_GP", "Est_Net_GP", "Est_Net_ROI", "Notes"
    ], dash_rows)

    # 8. Merge & Persist Alerts_Log (newest first, capped at 100 rows)
    existing_alerts: List[List[Any]] = []
    if ALERTS_LOG_CSV.exists():
        with ALERTS_LOG_CSV.open("r", encoding="utf-8") as f:
            rdr = csv.reader(f)
            next(rdr, None)
            existing_alerts = list(rdr)

    dip_alerts = [
        [now_ts, now_str, "HIGH_TICKET_DIP", d["name"], "P2P",
         f"Bid {d['bid']:,} -> Fast {d['fast_sell']:,} / Greedy {d['greedy_sell']:,} | Qty {d['qty']} | Net +{fmt_gp(d['net_fast'])} ({d['roi_fast']*100:.1f}%) | Reb {d['reb_rate']*100:.0f}%"]
        for d in urgent_dips
    ]
    new_alerts = dip_alerts + flash_alerts + offer_alerts
    merged_alerts = (new_alerts + existing_alerts)[:100]
    write_csv(ALERTS_LOG_CSV, ["TS", "Time_UTC", "Alert_Type", "Item_Name", "F2P", "Details"], merged_alerts)

    # 9. Instant Discord Alerts (deduplicated with 90-min cooldown)
    alert_state = load_json(ALERT_STATE_PATH, {})
    discord_chunks: List[str] = []

    if offer_discord and not cfg.get("mute_stop_loss_alerts", False):
        key = "offers:" + "|".join(sorted(offer_discord))
        if now_ts - int(alert_state.get(key, 0)) >= 2700:
            discord_chunks.append("🔔 **RS3 Active Offer Action Required**\n" + "\n".join(offer_discord))
            alert_state[key] = now_ts

    fresh_dips = []
    for d in urgent_dips[:5]:
        key = f"dip:{d['id']}"
        if now_ts - int(alert_state.get(key, 0)) >= 5400:
            fresh_dips.append(
                f"• **{d['name']}** ({d['bucket']}): Bid `{d['bid']:,}` → Fast `{d['fast_sell']:,}` / Greedy `{d['greedy_sell']:,}` "
                f"(×{d['qty']} | **+{fmt_gp(d['net_fast'])}** / {d['roi_fast']*100:.1f}% | Reb {d['reb_rate']*100:.0f}%)"
            )
            alert_state[key] = now_ts
    if fresh_dips:
        discord_chunks.append("🔥 **RS3 High-Ticket Dip Sniper (p10 Floor Hit)**\n" + "\n".join(fresh_dips))

    for fa in flash_alerts[:3]:
        key = f"flash:{fa[3]}"
        if now_ts - int(alert_state.get(key, 0)) >= 5400:
            discord_chunks.append(f"⚡ **RS3 Flash Dump Sniper (3M+)**\n• **{fa[3]}**: {fa[5]}")
            alert_state[key] = now_ts

    # Periodic Action Brief (default 15m: report_interval_hours = 0.25)
    interval_sec = max(600, int(float(cfg.get("report_interval_hours", 0.25)) * 3600) - 120)
    last_brief_ts = int(alert_state.get("last_periodic_brief_ts", 0))
    if not cfg.get("mute_4h_discord_brief", False) and (now_ts - last_brief_ts) >= interval_sec:
        top_ht = [r for r in radar_rows if r[1].startswith(("🔥", "🎯", "🧩"))][:5]
        ht_lines = [
            f"• **{r[3]}** (`{r[1]}`): Bid `{r[4]:,}` → Fast `{r[5]:,}` / Greedy `{r[6]:,}` | ×{r[7]} | **+{fmt_gp(r[9])}** ({r[10]}) | Reb {r[13]}"
            for r in top_ht
        ] or ["• No qualifying 3M+ high-ticket dips right now — hold cash."]
        brief_msg = (
            f"📊 **RS3 GE Brief ({now_str})**\n"
            f"**Window**: {verdict} | `{wknd_tag}` | `MondayGuard={monday_guard}` | **Proof Gate**: `{real_count}/20` ({real_wr*100:.0f}% WR, +{fmt_gp(real_net)})\n"
            f"**Top High-Ticket Radar (Uncapped):**\n" + "\n".join(ht_lines)
        )
        discord_chunks.insert(0, brief_msg)
        alert_state["last_periodic_brief_ts"] = now_ts

    if webhook and discord_chunks:
        post_discord(webhook, "\n\n".join(discord_chunks))

    save_json(ALERT_STATE_PATH, alert_state)
    save_json(LAST_RUN_STATE_PATH, {"version": VERSION, "last_run_utc": now_str, "roster_count": len(roster_ids), "urgent_dips": dip_count})
    print(f"[DONE] v{VERSION} complete. Roster={len(roster_ids)}, UrgentDips={dip_count}, Alerts={len(new_alerts)}")


if __name__ == "__main__":
    main()
