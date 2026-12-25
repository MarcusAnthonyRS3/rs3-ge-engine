#!/usr/bin/env python3
"""
RS3 Full-Decision Self-Learning GE Engine (v3.6)
- Dual 8+8 Decision Menus: 8x Fast 4h Cyclers (GP/hr ranked) + 8x Overnight 8-12h Swings (4%+ ROI)
- OSRS-Proven Spread Persistence Gate (multi-scan filter kills 1-tick margin bait)
- Anti-Wall Price Offsets + Volume-Capped Exact Qty Sizing + Exact RS3 2% Uncapped GE Tax
- Live My_Active_Offers Watchdog (15-min HOLD / MODIFY / CANCEL / REPRICE / STOP-LOSS alerts)
- Real_Trade_Log Proof Gate & Bucket Calibration (Paper vs. Real GP verification)
- Post-Nov 23 Alchemiser Mk. II Refill Box (>= +5k/alch, obsolete bulk alch-floor removed)
- Live Invention Guild Machine_Arbitrage Scanner (Arch triple-dip Disassemblers + Herb Potions)
- Clean Category_Scanner + Decant_Arb exports + Zero-404 CSV initialization
"""

import csv
import datetime as dt
import io
import json
import math
import os
import re
import statistics
import sys
import time
import xml.etree.ElementTree as ET
from pathlib import Path
from urllib.parse import quote
import requests

ROOT = Path(__file__).resolve().parent
DATA_DIR = ROOT / "data"
DATA_DIR.mkdir(exist_ok=True)

CONFIG_PATH = ROOT / "config.json"
STATE_PATH = DATA_DIR / "state.json"
OPEN_TRADES_PATH = DATA_DIR / "open_trades.json"
CLOSED_TRADES_PATH = DATA_DIR / "closed_trades.csv"
MACRO_PATH = DATA_DIR / "macro_90d.json"
BAND_7D_PATH = DATA_DIR / "band_7d.json"
PERSISTENCE_PATH = DATA_DIR / "spread_persistence.json"
MAPPING_CACHE = DATA_DIR / "mapping_cache.json"
WEIGHTS_PATH = DATA_DIR / "learned_weights.json"

LATEST_BRIEF_PATH = DATA_DIR / "latest_brief.csv"
ALERTS_LOG_PATH = DATA_DIR / "alerts_log.csv"
DASHBOARD_PATH = DATA_DIR / "dashboard.csv"
SCORECARD_PATH = DATA_DIR / "scorecard.csv"
LEARNING_REPORT_PATH = DATA_DIR / "learning_report.csv"
UTC_HEATMAP_PATH = DATA_DIR / "utc_heatmap.csv"
DXP_PLAYBOOK_PATH = DATA_DIR / "dxp_playbook.csv"
MACHINE_ARB_PATH = DATA_DIR / "machine_arbitrage.csv"
CATEGORY_SCANNER_PATH = DATA_DIR / "category_scanner.csv"
DECANT_ARB_PATH = DATA_DIR / "decant_arb.csv"

BOND_ID = 29492
NATURE_RUNE_ID = "561"
DIVINE_CHARGE_ID = "36390"

CLOSED_FIELDS = [
    "trade_id", "opened_at", "open_ts", "utc_block", "item_id", "item_name",
    "bucket", "trade_type", "horizon_h", "buffer_pct", "buy_target", "sell_target",
    "qty", "filled_qty", "capital", "status", "buy_fill_ts", "closed_ts",
    "exit_price", "gross_gp", "tax_gp", "net_gp", "net_roi", "featured",
    "spread_band", "roi_tier", "vol_tier", "flow_bucket", "price_tier",
    "z_band", "near_floor", "regime", "notes"
]

DXP_START_DATES = [
    "2022-02-18", "2022-05-20", "2022-08-12", "2022-11-11",
    "2023-02-17", "2023-05-19", "2023-08-18", "2023-11-10",
    "2024-02-16", "2024-05-17", "2024-08-02", "2024-11-15",
    "2025-02-21", "2025-08-15", "2026-05-01", "2026-11-06"
]

POST_PROTEAN_KEYWORDS = (
    "herb", "torstol", "fellstalk", "dwarf weed", "arbuck", "extract", "bomb",
    "potion", "brew", "restore", "poison", "dragonstone", "dragonhide",
    "plank", "logs", "frame", "pouch", "talisman", "yak-hide", "bones"
)

# Invention Guild Auto Disassembler mk. II universe:
# (Item Name, is_arch_material, simple_parts_per_item_T9_junk_adj, notes)
DISASSEMBLER_UNIVERSE = [
    ("Soapstone", True, 0.728, "Conservative 27.2% eff junk; verify if 0% junk in-game (1.00 Simple)"),
    ("White oak", True, 0.346, "Arch triple-dip + bonus Living components"),
    ("White marble", True, 0.570, "High Simple + Historic/Classic triple-dip"),
    ("Imperial steel", True, 0.458, "2 mats/DA; very liquid Arch material"),
    ("Third Age iron", True, 0.366, "2 mats/DA; very liquid Arch material"),
    ("Samite silk", True, 0.107, "Self-funds Padded parts for Large crates"),
    ("Goldrune", True, 0.450, "Arch triple-dip candidate"),
    ("Orthenglass", True, 0.320, "Arch triple-dip candidate"),
    ("Everlight silvthril", True, 0.360, "Arch triple-dip candidate"),
    ("Hellfire metal", True, 0.350, "Arch triple-dip candidate"),
    ("Vulcanised rubber", True, 0.300, "Arch triple-dip candidate"),
    ("Cobalt blue", True, 0.280, "Arch triple-dip candidate"),
    ("Malachite green", True, 0.280, "Arch triple-dip candidate"),
    ("Cadmium red", True, 0.280, "Arch triple-dip candidate"),
    ("Tyrian purple", True, 0.280, "Arch triple-dip candidate"),
    ("Ancient vis", True, 0.250, "Arch triple-dip candidate"),
    ("Blood of Orcus", True, 0.250, "Arch triple-dip candidate"),
    ("Tempered fungal shaft", False, 0.566, "Low working-capital baseline (~3.3M for 26k)"),
    ("Maple logs", False, 0.590, "Ultra-liquid baseline logs"),
    ("Mahogany logs", False, 0.634, "Higher Simple yield baseline logs"),
]

POTION_PRODUCER_HERBS = [
    "Spirit weed", "Dwarf weed", "Fellstalk", "Torstol", "Arbuck",
    "Lantadyme", "Avantoe", "Kwuarm", "Cadantine", "Bloodweed"
]

# =============================================================================
# 1. CONFIG, STORAGE, TAX & PRICING HELPERS
# =============================================================================

def utc_now():
    return dt.datetime.now(dt.timezone.utc)


def get_utc_block(now_dt=None):
    now_dt = now_dt or utc_now()
    start = (now_dt.hour // 4) * 4
    return f"{start:02d}:00-{start+4:02d}:00"


def fmt_gp(val):
    if abs(val) >= 1_000_000_000:
        return f"{val / 1_000_000_000:.2f}B"
    if abs(val) >= 1_000_000:
        return f"{val / 1_000_000:.2f}M"
    if abs(val) >= 1_000:
        return f"{val / 1_000:.0f}k"
    return f"{int(round(val)):,}"


def parse_sheet_number(v_str):
    s = str(v_str).strip().replace(",", "").replace("$", "")
    if not s:
        raise ValueError("empty")
    if s.endswith("%"):
        return float(s[:-1].strip()) / 100.0
    return float(s)


def load_json(path, default):
    if path.exists():
        try:
            with open(path, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            pass
    return default


def save_json(path, data, compact=False):
    with open(path, "w", encoding="utf-8") as f:
        if compact:
            json.dump(data, f, separators=(",", ":"))
        else:
            json.dump(data, f, indent=2, sort_keys=True)


def write_csv(path, headers, rows):
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(headers)
        w.writerows(rows)


def ensure_csv_headers():
    """Guarantee every feed CSV exists with headers so Sheets never hits 404/#N/A."""
    defaults = [
        (ALERTS_LOG_PATH, ["TS", "Time_UTC", "Alert_Type", "Item_Name", "F2P", "Details"]),
        (SCORECARD_PATH, ["Item_ID", "Item_Name", "Bucket", "Total_Calls", "Filled", "Wins", "Misses", "Fill_Rate", "Win_Rate", "Cum_Net_GP", "Avg_Net_ROI", "Avg_Fill_H", "Status"]),
        (LEARNING_REPORT_PATH, ["Dimension", "Bucket", "Samples", "Fill_Rate", "Win_Rate", "Avg_Net_ROI", "Expectancy"]),
        (UTC_HEATMAP_PATH, ["UTC_Block", "Horizon", "Total_Calls", "Filled", "Wins", "Fill_Rate", "Win_Rate", "Cum_Net_GP"]),
        (MACHINE_ARB_PATH, ["Updated_UTC", "Machine", "Input_Item", "Output_Path", "Buy_Price", "Net_Per_Item", "Daily_Net_GP", "Weekly_Net_GP", "Stock_Cap_GP", "Notes"]),
        (CATEGORY_SCANNER_PATH, ["Updated_UTC", "Category", "Item_Name", "F2P", "Buy_Target", "Sell_Target", "Buy_Limit_4h", "Full_Limit_Cap", "Full_Limit_Net_GP", "Net_ROI", "Vol_1h", "Persistence"]),
        (DECANT_ARB_PATH, ["Updated_UTC", "Potion_Base", "Buy_3Dose", "Sell_4Dose", "Limit_4h", "Sets_Per_Limit", "Capital_GP", "Net_GP_Limit", "Net_ROI", "Vol_1h_Min"]),
    ]
    for path, hdr in defaults:
        if not path.exists() or path.stat().st_size == 0:
            write_csv(path, hdr, [])


def append_alert_log(alert_type, item_name, details, is_f2p=False):
    now_ts = int(time.time())
    now_iso = utc_now().strftime("%Y-%m-%d %H:%M UTC")
    cutoff = now_ts - 172800
    rows = []
    if ALERTS_LOG_PATH.exists():
        try:
            with open(ALERTS_LOG_PATH, "r", newline="", encoding="utf-8") as f:
                for r in csv.DictReader(f):
                    if int(float(r.get("TS") or 0)) >= cutoff:
                        rows.append([
                            r["TS"], r["Time_UTC"], r["Alert_Type"],
                            r["Item_Name"], r["F2P"], r["Details"]
                        ])
        except Exception:
            pass
    rows.insert(0, [str(now_ts), now_iso, alert_type, item_name, "F2P" if is_f2p else "P2P", details])
    write_csv(ALERTS_LOG_PATH, ["TS", "Time_UTC", "Alert_Type", "Item_Name", "F2P", "Details"], rows[:50])


def load_closed_trades():
    if not CLOSED_TRADES_PATH.exists():
        return []
    out = []
    with open(CLOSED_TRADES_PATH, "r", newline="", encoding="utf-8") as f:
        for r in csv.DictReader(f):
            try:
                out.append({
                    "trade_id": r["trade_id"],
                    "opened_at": r["opened_at"],
                    "open_ts": int(float(r.get("open_ts") or 0)),
                    "utc_block": r.get("utc_block", ""),
                    "item_id": int(float(r.get("item_id") or 0)),
                    "item_name": r.get("item_name", ""),
                    "bucket": r.get("bucket", ""),
                    "trade_type": r.get("trade_type") or "SPREAD",
                    "horizon_h": int(float(r.get("horizon_h") or 4)),
                    "buffer_pct": float(r.get("buffer_pct") or 0.10),
                    "buy_target": int(float(r.get("buy_target") or 0)),
                    "sell_target": int(float(r.get("sell_target") or 0)),
                    "qty": int(float(r.get("qty") or 0)),
                    "filled_qty": int(float(r.get("filled_qty") or 0)),
                    "capital": int(float(r.get("capital") or 0)),
                    "status": r.get("status", ""),
                    "buy_fill_ts": int(float(r.get("buy_fill_ts") or 0)),
                    "closed_ts": int(float(r.get("closed_ts") or 0)),
                    "exit_price": int(float(r.get("exit_price") or 0)),
                    "gross_gp": int(float(r.get("gross_gp") or 0)),
                    "tax_gp": int(float(r.get("tax_gp") or 0)),
                    "net_gp": int(float(r.get("net_gp") or 0)),
                    "net_roi": float(r.get("net_roi") or 0.0),
                    "featured": str(r.get("featured", "")).lower() in ("true", "1"),
                    "spread_band": r.get("spread_band", ""),
                    "roi_tier": r.get("roi_tier", ""),
                    "vol_tier": r.get("vol_tier", ""),
                    "flow_bucket": r.get("flow_bucket", ""),
                    "price_tier": r.get("price_tier", ""),
                    "z_band": r.get("z_band", ""),
                    "near_floor": int(float(r.get("near_floor") or 0)),
                    "regime": r.get("regime", ""),
                    "notes": r.get("notes", "")
                })
            except Exception:
                continue
    return out


def append_closed_trades(trades):
    if not trades:
        return
    if CLOSED_TRADES_PATH.exists() and CLOSED_TRADES_PATH.stat().st_size > 0:
        with open(CLOSED_TRADES_PATH, "r", encoding="utf-8") as f:
            first_line = f.readline()
        if "trade_type" not in first_line:
            existing = load_closed_trades()
            with open(CLOSED_TRADES_PATH, "w", newline="", encoding="utf-8") as f:
                w = csv.DictWriter(f, fieldnames=CLOSED_FIELDS, extrasaction="ignore")
                w.writeheader()
                for row in existing + trades:
                    w.writerow(row)
            return
    need_header = not CLOSED_TRADES_PATH.exists() or CLOSED_TRADES_PATH.stat().st_size == 0
    with open(CLOSED_TRADES_PATH, "a", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=CLOSED_FIELDS, extrasaction="ignore")
        if need_header:
            w.writeheader()
        for t in trades:
            w.writerow(t)


def load_config():
    cfg = {}
    if CONFIG_PATH.exists():
        with open(CONFIG_PATH, "r", encoding="utf-8") as f:
            cfg = json.load(f)

    cfg.setdefault("user_agent", "RS3-GE-Self-Learning-Engine/3.6 (GitHub: MarcusAnthonyRS3)")
    cfg.setdefault("wiki_api_bases", [
        "https://prices.runescape.wiki/api/v2/rs",
        "https://prices.runescape.wiki/api/v1/rs"
    ])
    cfg.setdefault("weird_gloop_base", "https://api.weirdgloop.org/exchange/history/rs")
    cfg.setdefault("bankroll_gp", 750_000_000)
    cfg.setdefault("cash_reserve_pct", 0.0)
    cfg.setdefault("ge_slots", 8)
    cfg.setdefault("max_liquid_slot_gp", 100_000_000)
    cfg.setdefault("max_swing_slot_gp", 120_000_000)
    cfg.setdefault("max_gear_slot_gp", 110_000_000)
    cfg.setdefault("liquid_min_net_roi", 0.025)
    cfg.setdefault("liquid_min_net_gp", 750_000)
    cfg.setdefault("swing_min_net_roi", 0.04)
    cfg.setdefault("swing_min_net_gp", 1_000_000)
    cfg.setdefault("gear_min_gross_roi", 0.06)
    cfg.setdefault("stop_loss_pct", 0.04)
    cfg.setdefault("mute_stop_loss_alerts", False)
    cfg.setdefault("report_interval_hours", 4)
    cfg.setdefault("overnight_limit_multiplier_max", 3)

    cfg.setdefault("min_hourly_trades_liquid", 8)
    cfg.setdefault("min_hourly_trades_swing", 4)
    cfg.
