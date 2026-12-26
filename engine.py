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
    cfg.setdefault("min_hourly_trades_gear", 2)
    cfg.setdefault("vol_cap_pct", 0.25)
    cfg.setdefault("queue_fill_capture_pct", 0.25)
    cfg.setdefault("max_gross_roi_auto", 0.28)
    cfg.setdefault("max_1h_avg_deviation", 0.15)
    cfg.setdefault("bait_spread_spike_pct", 0.20)
    cfg.setdefault("min_persistence_scans", 2)
    cfg.setdefault("shadow_trades_per_hour", 30)
    cfg.setdefault("ab_spread_buffers", [0.05, 0.10, 0.18])
    cfg.setdefault("stall_alert_hours_fast", 2.0)
    cfg.setdefault("stall_alert_hours_swing", 6.0)
    cfg.setdefault("decay_half_life_days", 14.0)
    cfg.setdefault("macro_sync_batch_per_night", 75)
    cfg.setdefault("keep_closed_days", 45)

    cfg.setdefault("flash_dump_drop_pct", 0.15)
    cfg.setdefault("flash_dump_min_1h_vol", 150)
    cfg.setdefault("flash_dump_min_hourly_gp", 5_000_000)
    cfg.setdefault("band_dip_min_discount_pct", 0.15)
    cfg.setdefault("band_dip_exit_median_pct", 0.90)
    cfg.setdefault("band_dip_min_bounces", 2)
    cfg.setdefault("band_dip_min_net_roi", 0.08)
    cfg.setdefault("band_dip_min_limit_gp", 500_000)
    cfg.setdefault("band_dip_horizon_h", 36)
    cfg.setdefault("band_dip_max_shadow_per_hour", 8)
    cfg.setdefault("band_timeseries_backfill_cap", 25)

    # Post-Nov 23 Alchemiser Mk. II Refill settings (15/hr cap -> only >= 5k/alch)
    cfg.setdefault("alch_sniper_min_profit_per_item", 5000)
    cfg.setdefault("alch_sniper_min_1h_vol", 20)
    cfg.setdefault("alch_sniper_alert_profit_per_item", 8000)

    cfg.setdefault("mute_4h_discord_brief", True)
    cfg.setdefault("remote_config_csv_url", "")
    cfg.setdefault("my_active_offers_csv_url", "")
    cfg.setdefault("real_trade_log_csv_url", "")
    cfg.setdefault("excluded_item_ids", [])
    cfg.setdefault("excluded_keywords", [
        "+ 1", "+ 2", "+ 3", "+ 4", "+ 5", "furniture", "token", "walk override",
        "pet token", "cosmetic", "flatpack", "unstrung", "broken", "damaged"
    ])
    cfg.setdefault("dxp_backtest_items", [])

    remote_url = cfg.get("remote_config_csv_url", "").strip()
    if remote_url:
        try:
            r = requests.get(remote_url, timeout=15)
            if r.status_code == 200:
                reader = csv.reader(io.StringIO(r.text))
                for row in reader:
                    if len(row) < 2:
                        continue
                    k, v = row[0].strip(), row[1].strip()
                    if not k or k.lower() == "key" or k not in cfg or v == "":
                        continue
                    orig = cfg[k]
                    try:
                        if isinstance(orig, bool):
                            cfg[k] = v.lower() in ("true", "1", "yes")
                        elif isinstance(orig, int):
                            cfg[k] = int(round(parse_sheet_number(v)))
                        elif isinstance(orig, float):
                            cfg[k] = float(parse_sheet_number(v))
                        elif isinstance(orig, list):
                            if all(isinstance(x, int) for x in orig):
                                cfg[k] = [int(round(parse_sheet_number(x))) for x in v.split(",") if x.strip()]
                            elif all(isinstance(x, float) for x in orig):
                                cfg[k] = [float(parse_sheet_number(x)) for x in v.split(",") if x.strip()]
                            else:
                                cfg[k] = [x.strip() for x in v.split(",") if x.strip()]
                        else:
                            cfg[k] = v
                    except Exception as parse_err:
                        print(f"Live_Config skip key={k} val={v!r}: {parse_err}")
                print("Applied remote Live_Config overrides from Google Sheets.")
        except Exception as e:
            print(f"Remote config warning (using config.json): {e}")

    cfg["discord_webhook"] = os.environ.get("DISCORD_WEBHOOK_URL", "").strip()
    return cfg


def calc_rs3_tax(sell_price, item_id):
    """Exact RS3 GE tax: 2% floored, NO CAP. Exempt: Bonds (29492) and items < 50 gp."""
    if int(item_id) == BOND_ID or sell_price < 50:
        return 0
    return int(math.floor(sell_price * 0.02))


def break_even_sell(buy_price, item_id):
    if int(item_id) == BOND_ID or buy_price < 50:
        return int(buy_price)
    return int(math.ceil(buy_price / 0.98))


def apply_anti_wall_offset(price, spread, side, item_id):
    """Nudge high-value offers off round-number walls (000/500/100) without eating spread."""
    if price < 10_000 or spread < 200:
        return int(price)
    base_nudge = 17 + (int(item_id) % 73)
    scale = 1 if price < 500_000 else (10 if price < 10_000_000 else 100)
    nudge = min(base_nudge * scale, max(1, int(spread * 0.015)))
    if side == "buy":
        cand = int(price) + nudge
        if cand % 1000 == 0 or cand % 500 == 0:
            cand += 13
        return cand
    else:
        cand = int(price) - nudge
        if cand % 1000 == 0 or cand % 500 == 0:
            cand -= 13
        return max(1, cand)


# =============================================================================
# 2. WIKI LIVE API, /TIMESERIES BAND BUILDER & EVENT SHIELD
# =============================================================================

def make_session(cfg):
    s = requests.Session()
    s.headers.update({"User-Agent": cfg["user_agent"], "Accept": "application/json"})
    return s


def resolve_wiki_base(state, session, cfg):
    cached = state.get("active_api_base", "")
    bases = ([cached] if cached else []) + [b for b in cfg["wiki_api_bases"] if b != cached]
    for base in bases:
        try:
            r = session.get(f"{base}/latest", timeout=20)
            if r.status_code == 200 and "data" in r.json():
                state["active_api_base"] = base
                return base
        except Exception:
            continue
    raise RuntimeError(f"Could not reach RS3 Wiki Live Prices API on any base: {bases}")


def fetch_mapping(session, base):
    if MAPPING_CACHE.exists():
        age_h = (time.time() - MAPPING_CACHE.stat().st_mtime) / 3600.0
        cached = load_json(MAPPING_CACHE, {})
        sample = next(iter(cached.values()), {}) if cached else {}
        if age_h < 24 and "members" in sample:
            return cached
    r = session.get(f"{base}/mapping", timeout=25)
    r.raise_for_status()
    by_id = {}
    for item in r.json():
        iid = int(item["id"])
        by_id[str(iid)] = {
            "id": iid,
            "name": item.get("name", f"Item {iid}"),
            "limit": int(item.get("limit") or 1000),
            "highalch": int(item.get("highalch") or 0),
            "value": int(item.get("value") or 0),
            "members": bool(item.get("members", True))
        }
    save_json(MAPPING_CACHE, by_id)
    return by_id


def update_7d_bands(session, base, hourly, latest, mapping, cfg):
    band_store = load_json(BAND_7D_PATH, {})
    now_ts = int(time.time())
    cutoff_ts = now_ts - (7 * 86400)
    excl_ids = set(cfg["excluded_item_ids"])
    excl_kw = [k.lower() for k in cfg["excluded_keywords"]]
    ranked_active = []
    priority_backfill = []
    for iid_str, h1 in hourly.items():
        iid = int(iid_str)
        if iid in excl_ids or iid == BOND_ID:
            continue
        meta = mapping.get(iid_str)
        if not meta:
            continue
        name_low = meta["name"].lower()
        if any(kw in name_low for kw in excl_kw):
            continue
        h_vol = int(h1.get("highPriceVolume") or 0)
        l_vol = int(h1.get("lowPriceVolume") or 0)
        tot_vol = h_vol + l_vol
        if tot_vol < 25:
            continue
        ah = h1.get("avgHighPrice")
        al = h1.get("avgLowPrice")
        ref_px = ah or al
        if not ref_px or ref_px < 50:
            continue
        ranked_active.append((tot_vol * ref_px, iid_str, al or ah, ah or al, tot_vol))
        lp = latest.get(iid_str, {})
        live_high = lp.get("high")
        if live_high and ref_px and live_high <= ref_px * 0.88 and len(band_store.get(iid_str, [])) < 24:
            priority_backfill.append(iid_str)

    ranked_active.sort(reverse=True)
    top_ids = [x[1] for x in ranked_active[:300]]
    keep_set = set(top_ids) | set(priority_backfill[:25])
    hour_bucket_ts = (now_ts // 3600) * 3600

    for _, iid_str, al, ah, _ in ranked_active[:300]:
        pts = band_store.get(iid_str, [])
        if not isinstance(pts, list):
            pts = []
        pts = [p for p in pts if isinstance(p, list) and len(p) >= 3 and p[0] >= cutoff_ts]
        if not pts or pts[-1][0] < hour_bucket_ts:
            pts.append([hour_bucket_ts, int(al), int(ah)])
        else:
            pts[-1] = [hour_bucket_ts, int(al), int(ah)]
        band_store[iid_str] = pts[-168:]

    backfill_queue = []
    for iid_str in priority_backfill:
        if iid_str not in backfill_queue:
            backfill_queue.append(iid_str)
    for iid_str in top_ids:
        if len(band_store.get(iid_str, [])) < 24 and iid_str not in backfill_queue:
            backfill_queue.append(iid_str)

    calls_made = 0
    cap = cfg["band_timeseries_backfill_cap"]
    for iid_str in backfill_queue:
        if calls_made >= cap:
            break
        try:
            r = session.get(f"{base}/timeseries", params={"timestep": "1h", "id": iid_str}, timeout=15)
            calls_made += 1
            if r.status_code == 200:
                raw_pts = r.json().get("data", [])
                parsed = []
                for p in raw_pts:
                    ts = int(p.get("timestamp") or 0)
                    if ts < cutoff_ts:
                        continue
                    al = p.get("avgLowPrice")
                    ah = p.get("avgHighPrice")
                    if not al and not ah:
                        continue
                    parsed.append([ts, int(al or ah), int(ah or al)])
                if parsed:
                    parsed.sort(key=lambda x: x[0])
                    band_store[iid_str] = parsed[-168:]
            elif r.status_code == 404:
                break
            time.sleep(0.15)
        except Exception:
            break

    trimmed = {k: v for k, v in band_store.items() if k in keep_set and isinstance(v, list) and v}
    save_json(BAND_7D_PATH, trimmed, compact=True)
    return trimmed


def analyze_band_7d(pts):
    if not isinstance(pts, list) or len(pts) < 12:
        return None
    mids = [(float(p[1]) + float(p[2])) / 2.0 for p in pts if isinstance(p, list) and len(p) >= 3 and p[1] > 0 and p[2] > 0]
    if len(mids) < 12:
        return None
    med = float(statistics.median(mids))
    if med <= 0:
        return None
    sorted_m = sorted(mids)
    p15 = float(sorted_m[int(len(sorted_m) * 0.15)])
    p85 = float(sorted_m[min(len(sorted_m) - 1, int(len(sorted_m) * 0.85))])
    now_ts = int(time.time())
    recent_24h = [float(p[2]) for p in pts if isinstance(p, list) and len(p) >= 3 and p[0] >= (now_ts - 86400) and p[2] > 0]
    recent_high = max(recent_24h) if recent_24h else max(float(p[2]) for p in pts[-12:])
    bounces = 0
    in_dip = False
    for p in pts:
        if not isinstance(p, list) or len(p) < 3:
            continue
        low_p, high_p = float(p[1]), float(p[2])
        if not in_dip and low_p <= med * 0.90:
            in_dip = True
        elif in_dip and high_p >= med * 0.97:
            bounces += 1
            in_dip = False
    return {
        "points": len(pts),
        "median": med,
        "p15": p15,
        "p85": p85,
        "recent_24h_high": recent_high,
        "bounces": bounces
    }


def check_event_shield(state, session, cfg):
    now = utc_now()
    monday_guard = (now.weekday() == 6 and now.hour >= 20) or (now.weekday() == 0 and now.hour <= 14)
    dxp_active = False
    regime = "MONDAY_PATCH" if monday_guard else "NORMAL"
    note = "Monday Update Window" if monday_guard else "Clear"
    try:
        r = session.get("https://secure.runescape.com/m=news/latest_news.rss", timeout=15)
        if r.status_code == 200:
            root = ET.fromstring(r.content)
            items = root.findall("./channel/item")[:8]
            last_alerted = state.get("last_rss_alert_title", "")
            for it in items:
                title = (it.findtext("title") or "").strip()
                t_low = title.lower()
                pub_str = it.findtext("pubDate") or ""
                age_days = 0.0
                try:
                    pub_dt = dt.datetime.strptime(pub_str[:25], "%a, %d %b %Y %H:%M:%S").replace(tzinfo=dt.timezone.utc)
                    age_days = (now - pub_dt).total_seconds() / 86400.0
                except Exception:
                    pass
                if age_days <= 14 and ("double xp" in t_low or "dxp" in t_low):
                    dxp_active = True
                    regime = "DXP_WINDOW"
                    note = f"DXP News: {title}"
                    if title != last_alerted:
                        append_alert_log("DXP_SHIELD", "RS3 News", title)
                        if cfg["discord_webhook"]:
                            send_discord(
                                cfg["discord_webhook"],
                                f"🚨 **RS3 Event Shield — DXP News Detected**\n**{title}**\nCheck your `DXP_Playbook` tab now!"
                            )
                        state["last_rss_alert_title"] = title
                    break
                if age_days <= 1.5 and ("this week in runescape" in t_low or "game update" in t_low or "maintenance" in t_low):
                    monday_guard = True
                    regime = "MONDAY_PATCH"
                    note = f"Update Watch: {title}"
    except Exception as e:
        print(f"RSS shield warning: {e}")
    return {"monday_guard": monday_guard, "dxp_active": dxp_active, "regime": regime, "note": note}


# =============================================================================
# 3. REAL_TRADE_LOG PROOF GATE & MY_ACTIVE_OFFERS LIVE WATCHDOG
# =============================================================================

def load_real_trade_proof(session, cfg):
    """Reads user's published Real_Trade_Log CSV to verify real fills and calibrate bucket multipliers."""
    summary = {
        "enabled": False,
        "total_trades": 0,
        "bot_trades": 0,
        "wins": 0,
        "win_rate": 0.0,
        "total_net_gp": 0,
        "avg_gp_hr": 0.0,
        "phase": "Phase 1 Calibration (0/20 trades)",
        "bucket_mults": {}
    }
    url = cfg.get("real_trade_log_csv_url", "").strip()
    if not url:
        return summary
    try:
        r = session.get(url, timeout=15)
        if r.status_code != 200:
            return summary
        summary["enabled"] = True
        rows = list(csv.reader(io.StringIO(r.text)))
        hdr_idx = None
        for idx, row in enumerate(rows[:10]):
            if any(c.strip() == "Item_Name" for c in row) and any(c.strip() == "Real_Net_GP" for c in row):
                hdr_idx = idx
                break
        if hdr_idx is None:
            return summary
        headers = [c.strip() for c in rows[hdr_idx]]
        col = {h: i for i, h in enumerate(headers)}
        bucket_stats = {}
        tot_hours = 0.0
        for row in rows[hdr_idx + 1:]:
            if len(row) <= col["Item_Name"]:
                continue
            item_name = row[col["Item_Name"]].strip()
            if not item_name:
                continue
            src = row[col.get("Source", 1)].strip().upper() if len(row) > col.get("Source", 1) else ""
            bkt = row[col.get("Bucket", 2)].strip().upper() if len(row) > col.get("Bucket", 2) else ""
            try:
                net_gp = int(round(parse_sheet_number(row[col["Real_Net_GP"]])))
            except Exception:
                continue
            hold_h = 0.0
            if "Hold_Hours" in col and len(row) > col["Hold_Hours"] and row[col["Hold_Hours"]].strip():
                try:
                    hold_h = max(0.0, float(parse_sheet_number(row[col["Hold_Hours"]])))
                except Exception:
                    hold_h = 0.0
            summary["total_trades"] += 1
            summary["total_net_gp"] += net_gp
            tot_hours += hold_h
            is_win = net_gp > 0
            if is_win:
                summary["wins"] += 1
            if src == "BOT_CALL":
                summary["bot_trades"] += 1
                if bkt:
                    bs = bucket_stats.setdefault(bkt, {"n": 0, "w": 0})
                    bs["n"] += 1
                    if is_win:
                        bs["w"] += 1
        n = summary["total_trades"]
        if n > 0:
            summary["win_rate"] = summary["wins"] / n
            summary["avg_gp_hr"] = summary["total_net_gp"] / tot_hours if tot_hours > 0 else 0.0
        if n < 20:
            summary["phase"] = f"Phase 1 Calibration ({n}/20 | WR {summary['win_rate']:.0%})"
        elif n < 50:
            gate = "PASSING" if (summary["win_rate"] >= 0.75 and summary["total_net_gp"] > 0) else "TUNING"
            summary["phase"] = f"Phase 2 Live Tuning ({n}/50 | WR {summary['win_rate']:.0%} | {gate})"
        else:
            summary["phase"] = f"Phase 3 Proven ({n} trades | WR {summary['win_rate']:.0%})"
        for bkt, bs in bucket_stats.items():
            if bs["n"] >= 5:
                wr = bs["w"] / bs["n"]
                if wr < 0.60:
                    summary["bucket_mults"][bkt] = 0.65
                elif wr >= 0.75:
                    summary["bucket_mults"][bkt] = 1.20
    except Exception as e:
        print(f"Real_Trade_Log read warning: {e}")
    return summary


def run_active_offers_watchdog(state, session, base, mapping, cfg, data_latest=None, data_5m=None):
    """Checks My_Active_Offers CSV every 15m and fires HOLD / MODIFY / CANCEL / REPRICE / STOP LOSS directives."""
    url = cfg.get("my_active_offers_csv_url", "").strip()
    if not url:
        return []
    try:
        r = session.get(url, timeout=15)
        if r.status_code != 200:
            return []
        if data_latest is None:
            rl = session.get(f"{base}/latest", timeout=20)
            rl.raise_for_status()
            data_latest = rl.json().get("data", {})
        if data_5m is None:
            r5 = session.get(f"{base}/5m", timeout=20)
            r5.raise_for_status()
            data_5m = r5.json().get("data", {})
    except Exception as e:
        print(f"Active offers watchdog warning: {e}")
        return []

    name_to_meta = {m["name"].strip().lower(): m for m in mapping.values()}
    now_ts = int(time.time())
    undercut_streaks = state.get("offer_undercut_streaks", {})
    alerted_map = state.get("offer_alerted_ts", {})
    directives = []
    discord_pings = []

    reader = csv.DictReader(io.StringIO(r.text))
    for row in reader:
        slot = (row.get("Slot") or "").strip()
        status = (row.get("Status") or "").strip().upper()
        item_name = (row.get("Item_Name") or "").strip()
        if not slot or slot.upper() == "TOTAL" or status not in ("OPEN_BUY", "OPEN_SELL") or not item_name:
            continue
        meta = name_to_meta.get(item_name.lower())
        if not meta:
            directives.append({
                "slot": slot, "status": status, "item": item_name,
                "action": "CHECK NAME", "new_price": "", "reason": "Exact item name not found in Wiki mapping"
            })
            continue

        iid = meta["id"]
        iid_str = str(iid)
        lp = data_latest.get(iid_str, {})
        t5 = data_5m.get(iid_str, {})
        live_high = int(lp.get("high") or t5.get("avgHighPrice") or 0)
        live_low = int(lp.get("low") or t5.get("avgLowPrice") or 0)
        if live_high <= 0 or live_low <= 0:
            continue

        try:
            qty = int(round(parse_sheet_number(row.get("Qty") or 1)))
            offer_px = int(round(parse_sheet_number(row.get("Offer_Price") or 0)))
        except Exception:
            continue
        if offer_px <= 0:
            continue

        bought_at = 0
        if (row.get("Bought_At") or "").strip():
            try:
                bought_at = int(round(parse_sheet_number(row["Bought_At"])))
            except Exception:
                bought_at = 0

        horizon_h = 4.0
        if (row.get("Horizon_H") or "").strip():
            try:
                horizon_h = float(parse_sheet_number(row["Horizon_H"]))
            except Exception:
                horizon_h = 4.0

        age_h = 0.0
        placed_str = (row.get("Placed_UTC") or "").strip()
        if placed_str:
            for fmt in ("%Y-%m-%d %H:%M", "%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M"):
                try:
                    pdt = dt.datetime.strptime(placed_str[:19], fmt).replace(tzinfo=dt.timezone.utc)
                    age_h = max(0.0, (utc_now() - pdt).total_seconds() / 3600.0)
                    break
                except Exception:
                    continue

        streak_key = f"{slot}|{iid}|{status}"
        action = "HOLD"
        new_price = offer_px
        reason = f"Live IS {live_low:,} / IB {live_high:,} | Age {age_h:.1f}h"
        urgent = False
        escalated = False

        if status == "OPEN_BUY":
            timeout_h = cfg["stall_alert_hours_fast"] if horizon_h <= 4 else cfg["stall_alert_hours_swing"]
            min_roi = cfg["liquid_min_net_roi"] if horizon_h <= 4 else cfg["swing_min_net_roi"]
            spread = max(0, live_high - live_low)
            cand_buy = apply_anti_wall_offset(int(round(live_low + 0.10 * spread)), spread, "buy", iid)
            cand_sell = apply_anti_wall_offset(int(round(live_high - 0.10 * spread)), spread, "sell", iid)
            cand_net = cand_sell - calc_rs3_tax(cand_sell, iid) - cand_buy
            cand_roi = cand_net / max(1, cand_buy)

            if age_h >= timeout_h and timeout_h > 0:
                action = "CANCEL BUY"
                new_price = 0
                reason = f"Zero-fill timeout ({age_h:.1f}h >= {timeout_h:.0f}h) — free slot for fresher call"
                urgent, escalated = True, True
            elif cand_roi < (min_roi * 0.65) or cand_net <= 0:
                action = "CANCEL BUY"
                new_price = 0
                reason = f"Spread collapsed ({cand_roi:.1%} net ROI after 2% tax) | Live {live_low:,}→{live_high:,}"
                urgent, escalated = True, True
            elif live_low > offer_px * 1.015:
                undercut_streaks[streak_key] = undercut_streaks.get(streak_key, 0) + 1
                if undercut_streaks[streak_key] >= 2:
                    action = "MODIFY BUY"
                    new_price = cand_buy
                    reason = f"Outbid ({offer_px:,} < Live IS {live_low:,}); reprice to {cand_buy:,} for {cand_roi:.1%} net ROI"
                    urgent = True
            else:
                undercut_streaks[streak_key] = 0

        elif status == "OPEN_SELL":
            cost_basis = bought_at if bought_at > 0 else offer_px
            be_sell = break_even_sell(cost_basis, iid)
            drop_pct = (cost_basis - live_low) / max(1, cost_basis)
            if drop_pct >= cfg["stop_loss_pct"] and not cfg.get("mute_stop_loss_alerts", False):
                action = "STOP LOSS"
                new_price = live_low
                reason = f"Down -{drop_pct*100:.1f}% vs cost {cost_basis:,} (Live IS {live_low:,}) — cut or review"
                urgent, escalated = True, True
            elif live_high < offer_px * 0.995:
                undercut_streaks[streak_key] = undercut_streaks.get(streak_key, 0) + 1
                if undercut_streaks[streak_key] >= 2:
                    spread = max(0, live_high - live_low)
                    cand_sell = apply_anti_wall_offset(max(live_low + 1, live_high - max(1, int(spread * 0.05))), spread, "sell", iid)
                    proj_net = (cand_sell - calc_rs3_tax(cand_sell, iid) - cost_basis) * qty
                    be_tag = "PROFIT" if cand_sell >= be_sell else f"BELOW BE ({be_sell:,})"
                    action = "REPRICE SELL"
                    new_price = cand_sell
                    reason = f"Undercut 2x (Offer {offer_px:,} > Live IB {live_high:,}); relist {cand_sell:,} ({be_tag}, {fmt_gp(proj_net)})"
                    urgent = True
            else:
                undercut_streaks[streak_key] = 0

        directives.append({
            "slot": slot, "status": status, "item": item_name, "qty": qty,
            "offer_px": offer_px, "action": action, "new_price": new_price, "reason": reason
        })

        if urgent:
            akey = f"{slot}|{iid}|{action}"
            last_ping = int(alerted_map.get(akey, 0))
            if escalated or (now_ts - last_ping) >= 5400:
                alerted_map[akey] = now_ts
                append_alert_log(f"OFFER_{action.replace(' ', '_')}", item_name, f"[{slot}] {reason}", not meta["members"])
                px_txt = f" → `{new_price:,}`" if new_price else ""
                discord_pings.append(f"• **{slot} — {action}{px_txt}** | **{item_name}** (×{qty:,}): {reason}")

    state["offer_undercut_streaks"] = undercut_streaks
    state["offer_alerted_ts"] = {k: v for k, v in alerted_map.items() if (now_ts - int(v)) < 86400}

    if discord_pings and cfg["discord_webhook"]:
        send_discord(cfg["discord_webhook"], "🔔 **RS3 Active Offer Action Required**\n" + "\n".join(discord_pings[:10]))

    return directives


# =============================================================================
# 4. INVENTION GUILD MACHINE ARBITRAGE SCANNER
# =============================================================================

def run_machine_arbitrage(latest, hourly, mapping, alch_snipes):
    """Live weekly GP calculator for Option 1 (1x Alch II, 2x Disassembler II, 1x Potion Producer)."""
    now_iso = utc_now().strftime("%Y-%m-%d %H:%M UTC")
    name_to_id = {m["name"].strip().lower(): str(m["id"]) for m in mapping.values()}

    def get_px(item_name, side="high", fallback=0):
        iid_str = name_to_id.get(item_name.strip().lower())
        if not iid_str:
            return fallback
        lp = latest.get(iid_str, {})
        h1 = hourly.get(iid_str, {})
        if side == "high":
            return int(lp.get("high") or h1.get("avgHighPrice") or lp.get("low") or fallback)
        return int(lp.get("low") or h1.get("avgLowPrice") or lp.get("high") or fallback)

    div_chg_px = get_px("Divine charge", "high", 62_900)
    charge_cost = div_chg_px / 3000.0
    hist_crate = get_px("Large crate (historic components)", "low", 9_325_677)
    clas_crate = get_px("Large crate (classic components)", "low", 32_150_559)
    empty_chg = get_px("Divine charge (empty)", "low", 19_249)

    net_hist = (hist_crate * 0.98) / 1000.0
    net_clas = (clas_crate * 0.98) / 1000.0
    net_simple = (empty_chg * 0.98) / 20.0
    arch_baseline = (0.16 * net_hist) + (0.04 * net_clas) - 20.0
    da_charge_per_item = (230.0 / 60.0) * charge_cost

    dis_rows = []
    for item_name, is_arch, simple_yield, note in DISASSEMBLER_UNIVERSE:
        buy_px = get_px(item_name, "low", 0)
        if buy_px <= 0:
            continue
        out_val = (arch_baseline if is_arch else 0.0) + (simple_yield * net_simple)
        net_item = out_val - buy_px - da_charge_per_item
        daily_2x = int(round(net_item * 2880))
        weekly_2x = int(round(net_item * 20160))
        dis_rows.append({
            "machine": "2x Auto Disassembler mk. II",
            "input": item_name,
            "output": "Historic+Classic+EmptyChg" if is_arch else "Empty Divine Charge",
            "buy_px": buy_px,
            "net_item": round(net_item, 1),
            "daily_gp": daily_2x,
            "weekly_gp": weekly_2x,
            "stock_cap": buy_px * 26_000,
            "notes": note
        })
    dis_rows.sort(key=lambda x: x["weekly_gp"], reverse=True)

    base_pot_chg = (75.0 / 13.0) * charge_cost + 10.0
    pot_rows = []
    for herb in POTION_PRODUCER_HERBS:
        buy_px = get_px(f"Clean {herb.lower()}", "low", 0) or get_px(herb, "low", 0)
        sell_px = get_px(f"{herb} potion (unf)", "low", 0)
        if buy_px <= 0 or sell_px <= 0:
            continue
        net_item = (sell_px * 0.98) - buy_px - base_pot_chg
        pot_rows.append({
            "machine": "1x Base Potion Producer",
            "input": herb,
            "output": f"{herb} potion (unf)",
            "buy_px": buy_px,
            "net_item": round(net_item, 1),
            "daily_gp": int(round(net_item * 312)),
            "weekly_gp": int(round(net_item * 2184)),
            "stock_cap": buy_px * 2500,
            "notes": f"DX (6,720/wk) est: +{fmt_gp(net_item * 6720)}/wk"
        })
    pot_rows.sort(key=lambda x: x["weekly_gp"], reverse=True)

    alch_rows = []
    for a in alch_snipes[:3]:
        alch_rows.append({
            "machine": "1x Alchemiser mk. II (15/hr)",
            "input": a["name"],
            "output": f"High Alch ({a['alch_val']:,}, 0% tax)",
            "buy_px": a["buy"],
            "net_item": a["net_per_alch"],
            "daily_gp": int(a["net_per_alch"] * 360),
            "weekly_gp": int(a["net_per_alch"] * 2520),
            "stock_cap": a["buy"] * 2520,
            "notes": f"1 Lim ({a['qty']:,}) = +{fmt_gp(a['est_net_gp'])} | 1h Vol {a['vol_1h']:,}"
        })

    all_rows = alch_rows + dis_rows[:12] + pot_rows[:6]
    csv_rows = [
        [now_iso, r["machine"], r["input"], r["output"], r["buy_px"], r["net_item"],
         r["daily_gp"], r["weekly_gp"], r["stock_cap"], r["notes"]]
        for r in all_rows
    ]
    write_csv(
        MACHINE_ARB_PATH,
        ["Updated_UTC", "Machine", "Input_Item", "Output_Path", "Buy_Price",
         "Net_Per_Item", "Daily_Net_GP", "Weekly_Net_GP", "Stock_Cap_GP", "Notes"],
        csv_rows
    )

    top_picks = []
    if alch_rows:
        top_picks.append(alch_rows[0])
    if dis_rows:
        top_picks.append(dis_rows[0])
    if pot_rows:
        top_picks.append(pot_rows[0])
    return top_picks


# =============================================================================
# 5. CLASSIFICATION, FEATURE BUCKETS, SCORECARD & LEARNING WEIGHTS
# =============================================================================

def classify_item(meta, price):
    name = meta["name"].lower()
    limit = meta.get("limit", 1000)
    if "crate" in name:
        return "ARCH_INV_SKILLING", 12
    if "pouch" in name or ("scroll" in name and "clue" not in name and "title" not in name):
        return "POUCHES_SCROLLS", 12
    if any(k in name for k in ("potion", "brew", "restore", "bomb", "powerburst", "poison", "grimy ", "clean ", "extract", "unfinished")):
        return "POTIONS_HERBLORE", 4
    if price >= 25_000_000 or (price >= 10_000_000 and limit <= 5):
        return "EXPENSIVE_GEAR", 12
    if any(k in name for k in ("rune", "energy", "charge", "sailfish", "jellyfish", "rocktail", "arrow", "bolt", "ectoplasm", "shard")):
        return "HIGH_VOL_STAPLES", 4
    if any(k in name for k in ("chronote", "bones", "logs", "plank", "dragonhide", "dragonstone", "bar", "ore", "siphon", "vis", "orcus", "hellfire", "silvthril", "iron", "silk", "rubber", "goldrune", "steel", "soapstone", "marble")):
        return "ARCH_INV_SKILLING", 4
    return ("SWING_MID", 12) if limit <= 100 or price >= 500_000 else ("LIQUID_GENERAL", 4)


def shared_limit_group(name):
    clean = re.sub(r"\s*\(\d+\)\s*$", "", name.strip().lower())
    clean = re.sub(r"^(grimy|clean)\s+", "", clean)
    return clean


def bucket_features(gross_roi, net_roi, thin_vol, flow_ratio, price, z_score):
    if gross_roi < 0.04:
        spread_band = "S_2_4%"
    elif gross_roi < 0.07:
        spread_band = "S_4_7%"
    elif gross_roi < 0.12:
        spread_band = "S_7_12%"
    else:
        spread_band = "S_12%+"

    if net_roi < 0.025:
        roi_tier = "R_1.2_2.5%"
    elif net_roi < 0.05:
        roi_tier = "R_2.5_5%"
    elif net_roi < 0.10:
        roi_tier = "R_5_10%"
    else:
        roi_tier = "R_10%+"

    if thin_vol < 15:
        vol_tier = "V_LOW_5_15"
    elif thin_vol < 75:
        vol_tier = "V_MED_15_75"
    elif thin_vol < 350:
        vol_tier = "V_HIGH_75_350"
    else:
        vol_tier = "V_MEGA_350+"

    if flow_ratio >= 1.35:
        flow_bucket = "F_BUYING"
    elif flow_ratio <= 0.72:
        flow_bucket = "F_DUMPING"
    else:
        flow_bucket = "F_BALANCED"

    if price < 10_000:
        price_tier = "P_<10k"
    elif price < 100_000:
        price_tier = "P_10k_100k"
    elif price < 1_000_000:
        price_tier = "P_100k_1M"
    elif price < 15_000_000:
        price_tier = "P_1M_15M"
    else:
        price_tier = "P_15M+"

    if z_score is None:
        z_band = "Z_UNKNOWN"
    elif z_score <= -1.25:
        z_band = "Z_DEEP_DISCOUNT"
    elif z_score <= 0.75:
        z_band = "Z_NEUTRAL"
    else:
        z_band = "Z_EXTENDED"
    return spread_band, roi_tier, vol_tier, flow_bucket, price_tier, z_band


def compute_learning_multiplier(weights, feat_dict):
    feats = weights.get("features", {})
    mult = 1.0
    for dim, val in feat_dict.items():
        stat = feats.get(f"{dim}:{val}")
        if stat and stat.get("samples", 0) >= 8:
            exp = stat.get("expectancy", 0.0)
            adj = max(0.65, min(1.45, 1.0 + (exp * 10.0)))
            mult *= adj
    return max(0.45, min(2.0, mult))


def build_scorecard_map(closed_trades):
    by_item = {}
    for r in sorted(closed_trades, key=lambda x: x["closed_ts"]):
        iid = r["item_id"]
        st = by_item.setdefault(iid, {
            "item_id": iid, "name": r["item_name"], "bucket": r["bucket"],
            "total": 0, "filled": 0, "wins": 0, "misses": 0,
            "cum_net": 0, "roi_sum": 0.0, "win_hours": [], "miss_streak": 0
        })
        st["total"] += 1
        if r["status"] != "NO_FILL":
            st["filled"] += 1
            st["cum_net"] += r["net_gp"]
            st["roi_sum"] += r["net_roi"]
            if r["status"] == "WIN":
                st["wins"] += 1
                st["miss_streak"] = 0
                dur_h = max(0.25, (r["closed_ts"] - r["open_ts"]) / 3600.0)
                st["win_hours"].append(dur_h)
            elif r["status"] == "MISS_BAGHELD":
                st["misses"] += 1
                st["miss_streak"] += 1
    out = {}
    for iid, s in by_item.items():
        fill_rate = s["filled"] / max(1, s["total"])
        win_rate = s["wins"] / max(1, s["filled"]) if s["filled"] > 0 else 0.0
        avg_roi = s["roi_sum"] / max(1, s["filled"]) if s["filled"] > 0 else 0.0
        avg_win_h = statistics.mean(s["win_hours"]) if s["win_hours"] else 2.5
        if s["miss_streak"] >= 3:
            status = "DEMOTED"
        elif s["filled"] >= 5 and win_rate >= 0.70 and fill_rate >= 0.60 and s["cum_net"] > 0:
            status = "PROVEN"
        else:
            status = "TESTING"
        out[iid] = {**s, "fill_rate": fill_rate, "win_rate": win_rate, "avg_roi": avg_roi, "avg_win_h": avg_win_h, "status": status}
    return out


# =============================================================================
# 6. STEP A (15-MIN): SEQUENTIAL FILL VERIFICATION (SPREAD + REBOUND)
# =============================================================================

def run_fill_verification(session, base, cfg, data_5m=None, data_latest=None):
    open_trades = load_json(OPEN_TRADES_PATH, [])
    if not open_trades:
        return False
    if data_5m is None:
        r5 = session.get(f"{base}/5m", timeout=20)
        r5.raise_for_status()
        data_5m = r5.json().get("data", {})
    if data_latest is None:
        rl = session.get(f"{base}/latest", timeout=20)
        rl.raise_for_status()
        data_latest = rl.json().get("data", {})

    now_ts = int(time.time())
    capture = cfg["queue_fill_capture_pct"]
    still_open, newly_closed, alerts = [], [], []

    for t in open_trades:
        if not isinstance(t, dict) or "item_id" not in t or "buy_target" not in t or "sell_target" not in t:
            continue
        open_ts = t.get("open_ts") or t.get("opened_ts")
        if not open_ts and t.get("opened_at"):
            try:
                open_ts = int(dt.datetime.fromisoformat(str(t["opened_at"]).replace("Z", "+00:00")).timestamp())
            except Exception:
                open_ts = 0
        if not open_ts:
            continue
        t["open_ts"] = int(open_ts)
        t.setdefault("horizon_h", 4)
        t.setdefault("status", "OPEN")
        t.setdefault("qty", 1)
        t.setdefault("buy_fill_ts", 0)
        t.setdefault("item_name", f"Item {t['item_id']}")
        iid = str(t["item_id"])
        t5 = data_5m.get(iid, {})
        tl = data_latest.get(iid, {})
        is_rebound = (t.get("trade_type") == "REBOUND")
        expired = (now_ts - t["open_ts"]) >= (t["horizon_h"] * 3600)

        if t["status"] == "OPEN":
            avg_low = t5.get("avgLowPrice")
            avg_high = t5.get("avgHighPrice")
            low_vol = int(t5.get("lowPriceVolume") or 0)
            high_vol = int(t5.get("highPriceVolume") or 0)
            filled_qty = int(t.get("filled_qty") or 0)
            buy_vol = 0
            if avg_low is not None and avg_low <= t["buy_target"] and low_vol > 0:
                buy_vol += low_vol
            if is_rebound and avg_high is not None and avg_high <= t["buy_target"] and high_vol > 0:
                buy_vol += high_vol
            if buy_vol > 0:
                captured = max(1, int(math.floor(buy_vol * capture)))
                filled_qty = min(t["qty"], filled_qty + captured)
                t["filled_qty"] = filled_qty
                if filled_qty >= max(1, int(t["qty"] * 0.25)):
                    t["status"] = "BUY_FILLED"
                    t["buy_fill_ts"] = now_ts
                still_open.append(t)
                continue
            if expired:
                if filled_qty > 0:
                    live_low = int(tl.get("low") or t["buy_target"])
                    tax = calc_rs3_tax(live_low, t["item_id"]) * filled_qty
                    gross = (live_low - t["buy_target"]) * filled_qty
                    net = gross - tax
                    t.update({
                        "status": "MISS_BAGHELD", "closed_ts": now_ts, "exit_price": live_low,
                        "gross_gp": gross, "tax_gp": tax, "net_gp": net,
                        "net_roi": round(net / max(1, t["buy_target"] * filled_qty), 5)
                    })
                else:
                    t.update({"status": "NO_FILL", "closed_ts": now_ts, "net_gp": 0, "net_roi": 0.0})
                newly_closed.append(t)
            else:
                still_open.append(t)

        elif t["status"] == "BUY_FILLED" and now_ts > t["buy_fill_ts"]:
            filled_qty = max(1, int(t.get("filled_qty") or t["qty"]))
            avg_high = t5.get("avgHighPrice")
            high_vol = int(t5.get("highPriceVolume") or 0)
            min_sell_vol = max(1, int(filled_qty * 0.25))
            if avg_high is not None and avg_high >= t["sell_target"] and (high_vol * capture) >= min_sell_vol:
                tax = calc_rs3_tax(t["sell_target"], t["item_id"]) * filled_qty
                gross = (t["sell_target"] - t["buy_target"]) * filled_qty
                net = gross - tax
                t.update({
                    "status": "WIN", "closed_ts": now_ts, "exit_price": t["sell_target"],
                    "gross_gp": gross, "tax_gp": tax, "net_gp": net,
                    "net_roi": round(net / max(1, t["buy_target"] * filled_qty), 5)
                })
                newly_closed.append(t)
                continue

            live_low = int(tl.get("low") or 0)
            drop_pct = (t["buy_target"] - live_low) / t["buy_target"] if live_low > 0 else 0.0
            held_h = (now_ts - t["buy_fill_ts"]) / 3600.0
            stall_limit = 28 if is_rebound else (cfg["stall_alert_hours_swing"] if t["horizon_h"] >= 8 else cfg["stall_alert_hours_fast"])
            stop_threshold = max(0.08, cfg["stop_loss_pct"] * 2) if is_rebound else cfg["stop_loss_pct"]
            if t.get("featured") and not t.get("stop_alerted") and not cfg.get("mute_stop_loss_alerts", False):
                if drop_pct > stop_threshold or held_h > stall_limit:
                    t["stop_alerted"] = True
                    lbl = "REBOUND" if is_rebound else f"{t['horizon_h']}h"
                    alert_txt = f"{lbl} | Entry {t['buy_target']:,} -> Live Low {live_low:,} (-{drop_pct*100:.1f}%, held {held_h:.1f}h)"
                    append_alert_log("STOP_LOSS", t["item_name"], alert_txt)
                    alerts.append(
                        f"• **{t['item_name']}** ({lbl}) | Entry `{t['buy_target']:,}` → Live Low `{live_low:,}` "
                        f"(`-{drop_pct*100:.1f}%`, held `{held_h:.1f}h`)"
                    )
            if expired:
                exit_px = live_low if live_low > 0 else t["buy_target"]
                tax = calc_rs3_tax(exit_px, t["item_id"]) * filled_qty
                gross = (exit_px - t["buy_target"]) * filled_qty
                net = gross - tax
                t.update({
                    "status": "MISS_BAGHELD", "closed_ts": now_ts, "exit_price": exit_px,
                    "gross_gp": gross, "tax_gp": tax, "net_gp": net,
                    "net_roi": round(net / max(1, t["buy_target"] * filled_qty), 5)
                })
                newly_closed.append(t)
            else:
                still_open.append(t)
        else:
            still_open.append(t)

    save_json(OPEN_TRADES_PATH, still_open)
    if newly_closed:
        append_closed_trades(newly_closed)
    if alerts and cfg["discord_webhook"]:
        send_discord(cfg["discord_webhook"], "⚠️ **RS3 Featured Shadow Stop-Loss / Baghold Alert**\n" + "\n".join(alerts[:8]))
    return len(newly_closed) > 0


# =============================================================================
# 7. STEP B (30-MIN): DUAL 8+8 FULL-DECISION SCANNER + PERSISTENCE + MACHINES
# =============================================================================

def evaluate_swing_window(events, utc_block, flow_ratios, swing_cands, band_dips, weights):
    if events["monday_guard"]:
        return "🔴 HOLD OFF", "Monday RS3 update window active — avoid locking capital in 8–12h+ offers until post-patch."
    median_flow = statistics.median(flow_ratios) if flow_ratios else 1.0
    utc_stat = weights.get("utc_swing_stats", {}).get(utc_block, {})
    utc_wr = utc_stat.get("win_rate")
    utc_n = utc_stat.get("filled", 0)
    reasons, score = [], 0
    if len(band_dips) >= 1:
        score += 2
        reasons.append(f"{len(band_dips)} proven 7d Band-Dip rebound(s) live")
    if len(swing_cands) >= 4:
        score += 1
        reasons.append(f"{len(swing_cands)} qualifying 4%+ overnight swings")
    if 0.85 <= median_flow <= 1.45:
        score += 1
        reasons.append(f"healthy market flow ({median_flow:.2f}x buy/sell)")
    elif median_flow < 0.70:
        score -= 2
        reasons.append(f"broad market dumping ({median_flow:.2f}x) — favor Band-Dips & cautious bids")
    if utc_n >= 10:
        if utc_wr >= 0.68:
            score += 1
            reasons.append(f"{utc_block} UTC swing WR {utc_wr*100:.0f}%")
        elif utc_wr < 0.45:
            score -= 1
            reasons.append(f"{utc_block} UTC historically weak ({utc_wr*100:.0f}% WR)")
    if events["dxp_active"]:
        reasons.append("DXP active — favor dumped outputs over raw inputs")
    if score >= 2:
        return "🟢 GOOD TIME", " | ".join(reasons)
    if score >= 0:
        return "🟡 SELECTIVE", " | ".join(reasons) if reasons else "Mixed spreads — stick to high-persistence setups"
    return "🔴 CAUTION", " | ".join(reasons)


def select_menu_slots(cands, n_slots, deployable):
    """Selects up to n_slots deduplicated items fitting inside deployable GP; never pads weak plays."""
    picks = []
    used_groups = set()
    used_cap = 0
    for c in cands:
        if len(picks) >= n_slots:
            break
        if c["group"] in used_groups:
            continue
        if used_cap + c["capital"] > deployable:
            rem_cap = deployable - used_cap
            if rem_cap < c["buy"]:
                continue
            adj_qty = min(c["qty"], int(rem_cap // c["buy"]))
            if adj_qty < 1:
                continue
            adj_net = c["net_per"] * adj_qty
            if adj_net < c["min_gp_floor"]:
                continue
            c = dict(c)
            c["qty"] = adj_qty
            c["capital"] = c["buy"] * adj_qty
            c["est_net_gp"] = adj_net
            c["gp_per_hr"] = adj_net / max(0.5, c["avg_fill_h"])
        used_groups.add(c["group"])
        used_cap += c["capital"]
        picks.append(c)
    return picks


def export_decant_arb_csv(latest, hourly, mapping):
    """Scans (3) -> (4) RS3 potion decanting arbitrage after 2% GE tax."""
    now_iso = utc_now().strftime("%Y-%m-%d %H:%M UTC")
    by_base = {}
    for iid_str, meta in mapping.items():
        m = re.match(r"^(.+?)\s*\(([34])\)$", meta["name"])
        if not m:
            continue
        base_name, dose = m.group(1).strip(), m.group(2)
        if any(bad in base_name.lower() for bad in ("flask", "barbarian", "mix", "keg", "cup")):
            continue
        by_base.setdefault(base_name, {})[dose] = meta

    rows = []
    for base_name, doses in by_base.items():
        if "3" not in doses or "4" not in doses:
            continue
        m3, m4 = doses["3"], doses["4"]
        lp3, lp4 = latest.get(str(m3["id"]), {}), latest.get(str(m4["id"]), {})
        h3, h4 = hourly.get(str(m3["id"]), {}), hourly.get(str(m4["id"]), {})
        buy_3 = int(lp3.get("low") or h3.get("avgLowPrice") or 0)
        sell_4 = int(lp4.get("high") or h4.get("avgHighPrice") or 0)
        vol_3 = int(h3.get("lowPriceVolume") or 0) + int(h3.get("highPriceVolume") or 0)
        vol_4 = int(h4.get("lowPriceVolume") or 0) + int(h4.get("highPriceVolume") or 0)
        min_vol = min(vol_3, vol_4)
        if buy_3 < 50 or sell_4 < 50 or min_vol < 15:
            continue
        cost_set = 4 * buy_3
        rev_set = 3 * (sell_4 - calc_rs3_tax(sell_4, m4["id"]))
        net_set = rev_set - cost_set
        roi = net_set / max(1, cost_set)
        if net_set <= 0 or roi < 0.02:
            continue
        sets_lim = max(1, m3["limit"] // 4)
        net_lim = net_set * sets_lim
        if net_lim < 250_000:
            continue
        rows.append((
            net_lim,
            [now_iso, base_name, buy_3, sell_4, m3["limit"], sets_lim,
             cost_set * sets_lim, net_lim, f"{roi:.2%}", min_vol]
        ))
    rows.sort(key=lambda x: x[0], reverse=True)
    write_csv(
        DECANT_ARB_PATH,
        ["Updated_UTC", "Potion_Base", "Buy_3Dose", "Sell_4Dose", "Limit_4h",
         "Sets_Per_Limit", "Capital_GP", "Net_GP_Limit", "Net_ROI", "Vol_1h_Min"],
        [r[1] for r in rows[:25]]
    )


def export_category_scanner_csv(all_cands):
    """Exports top spreads per category showing full 4h buy-limit profit potential."""
    now_iso = utc_now().strftime("%Y-%m-%d %H:%M UTC")
    by_cat = {}
    for c in all_cands:
        by_cat.setdefault(c["bucket"], []).append(c)
    rows = []
    for cat in sorted(by_cat.keys()):
        items = sorted(by_cat[cat], key=lambda x: x["full_limit_net_gp"], reverse=True)[:8]
        for c in items:
            rows.append([
                now_iso, cat, c["name"], "F2P" if c["is_f2p"] else "P2P",
                c["buy"], c["sell"], c["limit"], c["buy"] * c["limit"],
                c["full_limit_net_gp"], f"{c['net_roi']:.2%}", c["total_1h_vol"],
                f"{c['persist_streak']}x"
            ])
    write_csv(
        CATEGORY_SCANNER_PATH,
        ["Updated_UTC", "Category", "Item_Name", "F2P", "Buy_Target", "Sell_Target",
         "Buy_Limit_4h", "Full_Limit_Cap", "Full_Limit_Net_GP", "Net_ROI", "Vol_1h", "Persistence"],
        rows
    )


def run_market_scan(state, session, base, cfg, events, mapping, latest, hourly, active_directives, proof, open_shadow=True):
    band_store = update_7d_bands(session, base, hourly, latest, mapping, cfg)

    # Post-Nov 23 Alchemiser Mk. II overhead: 1 Nature rune + 10 charges (150/hr ÷ 15/hr out of 3,000/Divine charge)
    nat_data = latest.get(NATURE_RUNE_ID, {})
    nature_price = int(nat_data.get("high") or nat_data.get("low") or 350)
    chg_data = latest.get(DIVINE_CHARGE_ID, {})
    divine_charge_price = int(chg_data.get("high") or chg_data.get("low") or 62_900)
    charge_per_alch = int(math.ceil(divine_charge_price / 300.0))
    alch_overhead = nature_price + charge_per_alch

    closed_trades = load_closed_trades()
    scorecard = build_scorecard_map(closed_trades)
    macro_map = load_json(MACRO_PATH, {})
    weights = load_json(WEIGHTS_PATH, {"features": {}, "best_buffer_by_vol": {}, "utc_swing_stats": {}})
    prev_persist = load_json(PERSISTENCE_PATH, {})
    next_persist = {}

    now_ts = int(time.time())
    utc_block = get_utc_block()
    deployable = int(cfg["bankroll_gp"] * (1.0 - cfg["cash_reserve_pct"]))
    excl_ids = set(cfg["excluded_item_ids"])
    excl_kw = [k.lower() for k in cfg["excluded_keywords"]]
    scans_done = int(state.get("persistence_scans_completed", 0))
    enforce_persist = scans_done >= cfg["min_persistence_scans"]

    fast_cands, swing_cands, gear_alerts, band_dips, flash_dumps, alch_snipes, all_cat_cands = (
        [], [], [], [], [], [], []
    )
    active_ids_for_macro, market_flows = [], []

    for iid_str, lp in latest.items():
        iid = int(iid_str)
        if iid in excl_ids or iid == BOND_ID:
            continue
        meta = mapping.get(iid_str)
        if not meta:
            continue
        name_low = meta["name"].lower()
        if any(kw in name_low for kw in excl_kw):
            continue
        high = lp.get("high")
        low = lp.get("low")
        ht = lp.get("highTime") or 0
        lt = lp.get("lowTime") or 0
        if not high or not low or low < 50 or high <= low:
            continue

        is_f2p = not bool(meta.get("members", True))
        h1 = hourly.get(iid_str, {})
        h_vol = int(h1.get("highPriceVolume") or 0)
        l_vol = int(h1.get("lowPriceVolume") or 0)
        thin_vol = min(h_vol, l_vol)
        total_1h_vol = h_vol + l_vol
        avg_h1 = h1.get("avgHighPrice")
        avg_l1 = h1.get("avgLowPrice")
        if total_1h_vol >= 20:
            active_ids_for_macro.append([iid, meta["name"], total_1h_vol])

        bucket, default_horizon = classify_item(meta, low)
        is_gear = (bucket == "EXPENSIVE_GEAR")
        alch_val = meta.get("highalch", 0)

        # POST-NOV 23 ALCHEMISER MK. II REFILL BOX (Strict >= +5k/alch, 0% GE tax)
        if (
            alch_val > 0
            and not is_gear
            and high <= 500_000
            and total_1h_vol >= cfg["alch_sniper_min_1h_vol"]
            and (now_ts - ht) <= 7200
        ):
            net_alch_ib = alch_val - int(high) - alch_overhead
            if net_alch_ib >= cfg["alch_sniper_min_profit_per_item"]:
                qty_1lim = min(meta["limit"], max(0, int(cfg["max_swing_slot_gp"] // int(high))))
                if qty_1lim >= 1:
                    alch_snipes.append({
                        "id": iid, "name": meta["name"], "is_f2p": is_f2p,
                        "buy": int(high), "low": int(low), "alch_val": alch_val,
                        "overhead": alch_overhead, "net_per_alch": net_alch_ib,
                        "qty": qty_1lim, "capital": int(high) * qty_1lim,
                        "est_net_gp": net_alch_ib * qty_1lim,
                        "daily_gp_360": net_alch_ib * 360,
                        "weekly_gp_2520": net_alch_ib * 2520,
                        "net_roi": net_alch_ib / int(high), "vol_1h": total_1h_vol
                    })

        sc = scorecard.get(iid)
        if sc and sc["status"] == "DEMOTED":
            continue
        if is_gear and events["monday_guard"]:
            continue

        max_age = 7200 if (is_gear or default_horizon >= 8) else 3600
        if (now_ts - ht) > max_age or (now_ts - lt) > max_age:
            continue

        flow_ratio = (h_vol + 1.0) / (l_vol + 1.0)
        if total_1h_vol >= 15:
            market_flows.append(flow_ratio)

        macro = macro_map.get(iid_str) if isinstance(macro_map.get(iid_str), dict) else None
        z_score = macro.get("z_score") if macro else None
        p10 = macro.get("p10_90d", 0) if macro else 0
        near_floor = 1 if (p10 > 0 and low <= p10) else 0

        # STRATEGY 1: 7-DAY BAND-DIP REBOUND DETECTOR
        band_info = analyze_band_7d(band_store.get(iid_str))
        if (
            band_info
            and not is_gear
            and not events["monday_guard"]
            and total_1h_vol >= 30
            and (now_ts - ht) <= 3600
        ):
            med7 = band_info["median"]
            discount_pct = (med7 - high) / med7
            min_bounces = 1 if near_floor else cfg["band_dip_min_bounces"]
            recent_ok = band_info["recent_24h_high"] >= (med7 * 0.90)
            if discount_pct >= cfg["band_dip_min_discount_pct"] and band_info["bounces"] >= min_bounces and recent_ok:
                buy_entry = int(high)
                exit_target = int(round(med7 * cfg["band_dip_exit_median_pct"]))
                if exit_target > buy_entry:
                    tax_r = calc_rs3_tax(exit_target, iid)
                    net_r = exit_target - tax_r - buy_entry
                    roi_r = net_r / buy_entry
                    qty_1lim = min(meta["limit"], max(0, int(cfg["max_swing_slot_gp"] // buy_entry)))
                    net_1lim = net_r * qty_1lim
                    if roi_r >= cfg["band_dip_min_net_roi"] and net_1lim >= cfg["band_dip_min_limit_gp"] and qty_1lim >= 1:
                        sb_r, rt_r, vt_r, fb_r, pt_r, zb_r = bucket_features(
                            (exit_target - buy_entry) / buy_entry, roi_r, max(1, thin_vol), flow_ratio, buy_entry, z_score
                        )
                        band_dips.append({
                            "id": iid, "name": meta["name"], "bucket": bucket, "is_f2p": is_f2p,
                            "group": shared_limit_group(meta["name"]),
                            "buy": buy_entry, "low": low, "sell": exit_target,
                            "med_7d": int(round(med7)), "discount_pct": discount_pct,
                            "bounces": band_info["bounces"], "qty": qty_1lim,
                            "capital": buy_entry * qty_1lim, "est_net_gp": net_1lim,
                            "net_roi": roi_r, "horizon_h": cfg["band_dip_horizon_h"],
                            "flow_ratio": flow_ratio, "flow_bucket": fb_r,
                            "spread_band": sb_r, "roi_tier": rt_r, "vol_tier": vt_r,
                            "price_tier": pt_r, "z_band": zb_r, "near_floor": near_floor
                        })

        # FLASH DUMP SNIPER
        hourly_gp_turnover = low * total_1h_vol
        single_limit_cap_gp = low * meta["limit"]
        if (
            not is_gear
            and total_1h_vol >= cfg["flash_dump_min_1h_vol"]
            and l_vol >= 40
            and hourly_gp_turnover >= cfg["flash_dump_min_hourly_gp"]
            and single_limit_cap_gp >= 500_000
            and avg_l1 and low <= avg_l1 * (1.0 - cfg["flash_dump_drop_pct"])
        ):
            flash_dumps.append({
                "id": iid, "name": meta["name"], "is_f2p": is_f2p,
                "low": low, "high": high, "avg_l1": int(avg_l1),
                "drop_pct": (avg_l1 - low) / avg_l1, "limit": meta["limit"]
            })

        # STRATEGY 2: DUAL 8+8 SPREAD & SWING ENGINE
        max_dev = cfg["max_1h_avg_deviation"]
        if avg_h1 and h_vol < 30 and high > avg_h1 * (1.0 + max_dev):
            continue
        if avg_l1 and l_vol < 30 and low < avg_l1 * (1.0 - max_dev):
            continue
        if avg_h1 and h_vol < 5 and high > avg_h1 * (1.0 + cfg["bait_spread_spike_pct"]):
            continue

        min_v_any = cfg["min_hourly_trades_gear"] if is_gear else min(cfg["min_hourly_trades_liquid"], cfg["min_hourly_trades_swing"])
        if thin_vol < min_v_any:
            continue

        eff_high = min(high, int(avg_h1 * 1.03)) if (avg_h1 and h_vol < 15) else high
        eff_low = max(low, int(avg_l1 * 0.97)) if (avg_l1 and l_vol < 15) else low
        if eff_high <= eff_low:
            continue
        spread = eff_high - eff_low
        gross_roi = spread / eff_low
        if gross_roi > (0.35 if is_gear else cfg["max_gross_roi_auto"]):
            continue

        prelim_vol_tier = (
            "V_LOW_5_15" if thin_vol < 15 else
            ("V_MED_15_75" if thin_vol < 75 else ("V_HIGH_75_350" if thin_vol < 350 else "V_MEGA_350+"))
        )
        base_buf = weights.get("best_buffer_by_vol", {}).get(prelim_vol_tier, 0.10)
        raw_buy = int(round(eff_low + base_buf * spread))
        raw_sell = int(round(eff_high - base_buf * spread))
        buy_t = apply_anti_wall_offset(raw_buy, spread, "buy", iid)
        sell_t = apply_anti_wall_offset(raw_sell, spread, "sell", iid)
        if sell_t <= buy_t:
            buy_t, sell_t = raw_buy, raw_sell
        if sell_t <= buy_t:
            continue

        tax = calc_rs3_tax(sell_t, iid)
        net_per = sell_t - tax - buy_t
        if net_per <= 0:
            continue
        net_roi = net_per / buy_t

        # Spread Persistence streak (consecutive scans <= 90m apart)
        prev = prev_persist.get(iid_str)
        if prev and (now_ts - int(prev.get("last_seen_ts", 0))) <= 5400:
            streak = int(prev.get("streak", 1)) + 1
            first_ts = int(prev.get("first_seen_ts", now_ts))
        else:
            streak = 1
            first_ts = now_ts
        next_persist[iid_str] = {
            "streak": streak, "first_seen_ts": first_ts, "last_seen_ts": now_ts,
            "last_low": eff_low, "last_high": eff_high
        }

        spread_band, roi_tier, vol_tier, flow_bucket, price_tier, z_band = bucket_features(
            gross_roi, net_roi, thin_vol, flow_ratio, eff_low, z_score
        )
        proven_boost = 1.30 if (sc and sc["status"] == "PROVEN") else 1.0
        persist_mult = 1.15 if streak >= 3 else (1.0 if streak >= 2 else 0.75)
        real_bkt_mult = proof["bucket_mults"].get(bucket, 1.0)
        full_limit_net_gp = net_per * meta["limit"]

        base_record = {
            "id": iid, "name": meta["name"], "bucket": bucket, "is_f2p": is_f2p,
            "limit": meta["limit"], "group": shared_limit_group(meta["name"]),
            "buffer_pct": base_buf, "low": eff_low, "high": eff_high,
            "buy": buy_t, "sell": sell_t, "net_per": net_per,
            "net_roi": net_roi, "gross_roi": gross_roi, "full_limit_net_gp": full_limit_net_gp,
            "flow_ratio": flow_ratio, "flow_bucket": flow_bucket,
            "thin_vol": thin_vol, "total_1h_vol": total_1h_vol,
            "spread_band": spread_band, "roi_tier": roi_tier, "vol_tier": vol_tier,
            "price_tier": price_tier, "z_band": z_band, "near_floor": near_floor,
            "status_tag": sc["status"] if sc else "NEW", "wr": sc["win_rate"] if sc else None,
            "persist_streak": streak, "is_gear": is_gear
        }
        all_cat_cands.append(base_record)

        # Route A: Expensive Gear -> [CHECK MARGIN]
        if is_gear:
            if gross_roi >= cfg["gear_min_gross_roi"]:
                g_qty = min(2, meta["limit"], max(0, int(cfg["max_gear_slot_gp"] // buy_t)))
                if g_qty >= 1:
                    g_rec = dict(base_record)
                    g_rec.update({
                        "horizon_h": 12, "qty": g_qty, "capital": buy_t * g_qty,
                        "est_net_gp": net_per * g_qty, "avg_fill_h": 6.0,
                        "gp_per_hr": (net_per * g_qty) / 6.0,
                        "timing": "VERIFY 1x (Manual IB/IS)"
                    })
                    gear_alerts.append(g_rec)
            continue

        # Enforce Spread Persistence Gate once >= 2 scans exist
        if enforce_persist and streak < cfg["min_persistence_scans"]:
            continue

        # Route B: Daytime Fast 4h Cyclers (Ranked by GP/hr/slot)
        if thin_vol >= cfg["min_hourly_trades_liquid"] and (now_ts - ht) <= 3600 and (now_ts - lt) <= 3600:
            vol_cap_4h = max(1, int(thin_vol * cfg["vol_cap_pct"] * 2.0))
            qty_4h = min(meta["limit"], vol_cap_4h, max(0, int(cfg["max_liquid_slot_gp"] // buy_t)))
            if qty_4h >= 1:
                est_net_4h = net_per * qty_4h
                if net_roi >= cfg["liquid_min_net_roi"] and est_net_4h >= cfg["liquid_min_net_gp"]:
                    avg_fill_4h = min(4.0, sc["avg_win_h"]) if sc else (1.5 if thin_vol >= 75 else 2.5)
                    learn_4h = compute_learning_multiplier(weights, {
                        "spread": spread_band, "roi_tier": roi_tier, "vol": vol_tier,
                        "flow": flow_bucket, "price": price_tier, "z": z_band,
                        "utc": utc_block, "horizon": "4", "trade_type": "SPREAD"
                    })
                    gp_hr = est_net_4h / max(0.5, avg_fill_4h)
                    timing = "BUY NOW" if (streak >= 2 and flow_ratio >= 0.75) else ("VERIFY 1x" if streak < 2 else "CAUTION (Dumping)")
                    f_rec = dict(base_record)
                    f_rec.update({
                        "horizon_h": 4, "qty": qty_4h, "capital": buy_t * qty_4h,
                        "est_net_gp": est_net_4h, "avg_fill_h": avg_fill_4h,
                        "gp_per_hr": gp_hr, "min_gp_floor": cfg["liquid_min_net_gp"],
                        "rank_score": gp_hr * proven_boost * persist_mult * learn_4h * real_bkt_mult,
                        "timing": timing
                    })
                    fast_cands.append(f_rec)

        # Route C: Bedtime Overnight 8-12h Swings (Strict 4%+ Net ROI & 1M+ Net GP)
        if thin_vol >= cfg["min_hourly_trades_swing"] and not events["monday_guard"]:
            vol_cap_12h = max(1, int(thin_vol * cfg["vol_cap_pct"] * 4.0))
            qty_12h = min(meta["limit"], vol_cap_12h, max(0, int(cfg["max_swing_slot_gp"] // buy_t)))
            if qty_12h >= 1:
                est_net_12h = net_per * qty_12h
                if net_roi >= cfg["swing_min_net_roi"] and est_net_12h >= cfg["swing_min_net_gp"]:
                    avg_fill_12h = sc["avg_win_h"] if sc else (5.0 if default_horizon == 4 else 7.0)
                    learn_12h = compute_learning_multiplier(weights, {
                        "spread": spread_band, "roi_tier": roi_tier, "vol": vol_tier,
                        "flow": flow_bucket, "price": price_tier, "z": z_band,
                        "utc": utc_block, "horizon": "12", "trade_type": "SPREAD"
                    })
                    gp_hr_12 = est_net_12h / max(1.0, avg_fill_12h)
                    timing = "BUY NOW (Overnight)" if (streak >= 2 and flow_ratio >= 0.75) else ("VERIFY 1x" if streak < 2 else "WAIT (Dumping)")
                    s_rec = dict(base_record)
                    s_rec.update({
                        "horizon_h": 12, "qty": qty_12h, "capital": buy_t * qty_12h,
                        "est_net_gp": est_net_12h, "avg_fill_h": avg_fill_12h,
                        "gp_per_hr": gp_hr_12, "min_gp_floor": cfg["swing_min_net_gp"],
                        "rank_score": (est_net_12h * 0.65 + gp_hr_12 * 3.0) * proven_boost * persist_mult * learn_12h * real_bkt_mult,
                        "timing": timing
                    })
                    swing_cands.append(s_rec)

    save_json(PERSISTENCE_PATH, next_persist, compact=True)
    state["persistence_scans_completed"] = scans_done + 1

    active_ids_for_macro.sort(key=lambda x: x[2], reverse=True)
    state["active_universe"] = active_ids_for_macro[:500]

    fast_cands.sort(key=lambda x: x["rank_score"], reverse=True)
    swing_cands.sort(key=lambda x: x["rank_score"], reverse=True)
    gear_alerts.sort(key=lambda x: x["est_net_gp"], reverse=True)
    band_dips.sort(key=lambda x: (x["est_net_gp"] * (1.0 + 0.1 * min(x["bounces"], 5))), reverse=True)
    alch_snipes.sort(key=lambda x: (x["net_per_alch"], x["est_net_gp"]), reverse=True)

    n_slots = int(cfg["ge_slots"])
    fast_menu = select_menu_slots(fast_cands, n_slots, deployable)
    swing_menu = select_menu_slots(swing_cands, n_slots, deployable)

    swing_verdict, swing_reason = evaluate_swing_window(
        events, utc_block, market_flows, swing_cands, band_dips, weights
    )

    featured_ids = {c["id"] for c in fast_menu} | {c["id"] for c in swing_menu} | {b["id"] for b in band_dips[:3]}
    if open_shadow:
        open_shadow_batch(fast_menu, swing_menu, fast_cands, swing_cands, band_dips, featured_ids, cfg, utc_block, events["regime"])

    machine_top = run_machine_arbitrage(latest, hourly, mapping, alch_snipes)
    export_category_scanner_csv(all_cat_cands)
    export_decant_arb_csv(latest, hourly, mapping)

    res_bundle = {
        "utc_block": utc_block,
        "fast_menu": fast_menu,
        "swing_menu": swing_menu,
        "n_slots": n_slots,
        "band_dips": band_dips[:4],
        "gear_alerts": gear_alerts[:4],
        "alch_snipes": alch_snipes[:5],
        "machine_top": machine_top,
        "active_directives": active_directives,
        "proof": proof,
        "alch_overhead": alch_overhead,
        "nature_price": nature_price,
        "swing_verdict": swing_verdict,
        "swing_reason": swing_reason,
        "persist_enforced": enforce_persist
    }

    export_dashboard_csv(res_bundle)
    export_latest_brief_csv(cfg, events, res_bundle)

    # Urgent Alerts (Deep Alch >= 8k/alch, Band-Dips, Flash Dumps)
    deep_alchs = [
        a for a in alch_snipes[:3]
        if a["net_per_alch"] >= cfg["alch_sniper_alert_profit_per_item"] and a["vol_1h"] >= 50
    ]
    if deep_alchs:
        alch_map = state.get("alch_alerted_ts", {})
        fresh_alchs = [a for a in deep_alchs if (now_ts - int(alch_map.get(str(a["id"]), 0))) >= 43200]
        if fresh_alchs:
            a_lines = [f"🔥 **RS3 Alchemiser Mk. II Top Refill Alert** (Overhead `{alch_overhead:,}`, 15/hr cap)"]
            for a in fresh_alchs:
                f2p_tag = " `[F2P]`" if a["is_f2p"] else ""
                append_alert_log(
                    "ALCH_MK2", a["name"],
                    f"IB {a['buy']:,} vs Alch {a['alch_val']:,} = +{a['net_per_alch']:,}/alch | Daily(360): +{fmt_gp(a['daily_gp_360'])}",
                    a["is_f2p"]
                )
                a_lines.append(
                    f"• **{a['name']}**{f2p_tag} — IB `{a['buy']:,}` vs Alch `{a['alch_val']:,}` → **`+{a['net_per_alch']:,}/alch`** "
                    f"(`+{fmt_gp(a['daily_gp_360'])}/day` | 1 Lim `{a['qty']:,}` = `+{fmt_gp(a['est_net_gp'])}`)"
                )
                alch_map[str(a["id"])] = now_ts
            state["alch_alerted_ts"] = {k: v for k, v in alch_map.items() if (now_ts - int(v)) < 172800}
            if cfg["discord_webhook"]:
                send_discord(cfg["discord_webhook"], "\n".join(a_lines))

    if band_dips:
        alerted_map = state.get("band_dip_alerted_ts", {})
        fresh_dips = [d for d in band_dips[:3] if (now_ts - int(alerted_map.get(str(d["id"]), 0))) >= 43200]
        if fresh_dips:
            d_lines = ["📉 **RS3 7-Day Band-Dip Rebound Alert (Mean Reversion)**"]
            for d in fresh_dips:
                f2p_tag = " `[F2P]`" if d["is_f2p"] else ""
                append_alert_log(
                    "BAND_DIP", d["name"],
                    f"IB {d['buy']:,} (-{d['discount_pct']*100:.0f}% vs 7d med {d['med_7d']:,}, {d['bounces']}x) -> Exit {d['sell']:,} | 1 Lim {d['qty']:,} = +{fmt_gp(d['est_net_gp'])}",
                    d["is_f2p"]
                )
                d_lines.append(
                    f"• **{d['name']}**{f2p_tag} — IB `{d['buy']:,}` (**-{d['discount_pct']*100:.0f}%** vs 7d med `{d['med_7d']:,}`, `{d['bounces']}x` bounces)\n"
                    f"  1 Lim (`{d['qty']:,}`, cap `{fmt_gp(d['capital'])}`) → Target `{d['sell']:,}` = **`+{fmt_gp(d['est_net_gp'])}`** (`+{d['net_roi']*100:.0f}%` net)"
                )
                alerted_map[str(d["id"])] = now_ts
            state["band_dip_alerted_ts"] = {k: v for k, v in alerted_map.items() if (now_ts - int(v)) < 172800}
            if cfg["discord_webhook"]:
                send_discord(cfg["discord_webhook"], "\n".join(d_lines))

    if flash_dumps:
        dip_ids = {d["id"] for d in band_dips[:3]}
        flash_dumps = [f for f in flash_dumps if f["id"] not in dip_ids]
        if flash_dumps:
            flash_dumps.sort(key=lambda x: x["drop_pct"], reverse=True)
            top_dump = flash_dumps[0]
            cur_key = f"{top_dump['id']}_{utc_block}"
            if cur_key != state.get("last_flash_dump_key", ""):
                f2p_tag = " `[F2P]`" if top_dump["is_f2p"] else ""
                append_alert_log(
                    "FLASH_DUMP", top_dump["name"],
                    f"Dropped -{top_dump['drop_pct']*100:.1f}% vs 1h avg | IB {top_dump['high']:,} | Low {top_dump['low']:,} (1h avg {top_dump['avg_l1']:,}) | Lim {top_dump['limit']:,}",
                    top_dump["is_f2p"]
                )
                if cfg["discord_webhook"]:
                    send_discord(
                        cfg["discord_webhook"],
                        f"⚡ **RS3 Flash Dump Sniper**\n**{top_dump['name']}**{f2p_tag} dropped **-{top_dump['drop_pct']*100:.1f}%** below 1h avg!\n"
                        f"Live IB: `{top_dump['high']:,}` | Live IS: `{top_dump['low']:,}` (1h Avg Low: `{top_dump['avg_l1']:,}`) | 4h Limit: `{top_dump['limit']:,}`"
                    )
                state["last_flash_dump_key"] = cur_key

    return res_bundle


def open_shadow_batch(fast_menu, swing_menu, fast_cands, swing_cands, band_dips, featured_ids, cfg, utc_block, regime):
    open_trades = load_json(OPEN_TRADES_PATH, [])
    open_keys = {(t["item_id"], t.get("trade_type", "SPREAD"), int(t.get("horizon_h", 4))) for t in open_trades}
    now_iso = utc_now().isoformat()
    now_ts = int(time.time())
    pool = fast_menu + swing_menu + fast_cands[:12] + swing_cands[:12]
    opened = 0
    ab_buffers = cfg["ab_spread_buffers"]

    for c in pool:
        if opened >= cfg["shadow_trades_per_hour"]:
            break
        key = (c["id"], "SPREAD", c["horizon_h"])
        if key in open_keys:
            continue
        open_keys.add(key)
        buffers_to_test = ab_buffers if (opened < 3 and not c["is_gear"]) else [c["buffer_pct"]]
        spread = c["high"] - c["low"]
        for buf in buffers_to_test:
            bt = int(round(c["low"] + buf * spread))
            st = int(round(c["high"] - buf * spread))
            if st <= bt:
                continue
            is_featured = (c["id"] in featured_ids) and (abs(buf - c["buffer_pct"]) < 0.001)
            open_trades.append({
                "trade_id": f"T-{now_ts}-{c['id']}-{c['horizon_h']}h-{int(buf*100)}",
                "opened_at": now_iso, "open_ts": now_ts, "utc_block": utc_block,
                "item_id": c["id"], "item_name": c["name"], "bucket": c["bucket"],
                "trade_type": "SPREAD", "horizon_h": c["horizon_h"], "buffer_pct": buf,
                "buy_target": bt, "sell_target": st, "qty": c["qty"], "filled_qty": 0,
                "capital": bt * c["qty"], "status": "OPEN", "buy_fill_ts": 0, "closed_ts": 0,
                "exit_price": 0, "gross_gp": 0, "tax_gp": 0, "net_gp": 0, "net_roi": 0.0,
                "stop_alerted": False, "featured": is_featured,
                "spread_band": c["spread_band"], "roi_tier": c["roi_tier"],
                "vol_tier": c["vol_tier"], "flow_bucket": c["flow_bucket"],
                "price_tier": c["price_tier"], "z_band": c["z_band"],
                "near_floor": c["near_floor"], "regime": regime,
                "notes": f"flow={c['flow_ratio']:.2f},persist={c['persist_streak']}x"
            })
        opened += 1

    reb_opened = 0
    for d in band_dips:
        if reb_opened >= cfg["band_dip_max_shadow_per_hour"]:
            break
        key = (d["id"], "REBOUND", d["horizon_h"])
        if key in open_keys:
            continue
        open_keys.add(key)
        open_trades.append({
            "trade_id": f"R-{now_ts}-{d['id']}",
            "opened_at": now_iso, "open_ts": now_ts, "utc_block": utc_block,
            "item_id": d["id"], "item_name": d["name"], "bucket": d["bucket"],
            "trade_type": "REBOUND", "horizon_h": d["horizon_h"], "buffer_pct": 0.0,
            "buy_target": d["buy"], "sell_target": d["sell"], "qty": d["qty"], "filled_qty": 0,
            "capital": d["capital"], "status": "OPEN", "buy_fill_ts": 0, "closed_ts": 0,
            "exit_price": 0, "gross_gp": 0, "tax_gp": 0, "net_gp": 0, "net_roi": 0.0,
            "stop_alerted": False, "featured": (d["id"] in featured_ids),
            "spread_band": d["spread_band"], "roi_tier": d["roi_tier"],
            "vol_tier": d["vol_tier"], "flow_bucket": d["flow_bucket"],
            "price_tier": d["price_tier"], "z_band": d["z_band"],
            "near_floor": d["near_floor"], "regime": regime,
            "notes": f"dip=-{d['discount_pct']*100:.0f}%,bounces={d['bounces']},med7={d['med_7d']}"
        })
        reb_opened += 1

    save_json(OPEN_TRADES_PATH, open_trades)


# =============================================================================
# 8. STEP C (NIGHTLY): 14-DAY DECAYED LEARNING, MACRO SYNC & PRUNING
# =============================================================================

def run_nightly_learning(state, session, cfg):
    closed = load_closed_trades()
    now_ts = int(time.time())
    lam = math.log(2) / max(1.0, cfg["decay_half_life_days"] * 86400.0)
    feat_acc, buf_acc, utc_swing = {}, {}, {}

    def add_acc(store, key, w, filled, win, roi):
        s = store.setdefault(key, {"w_sum": 0.0, "w_filled": 0.0, "w_win": 0.0, "w_roi": 0.0, "n": 0})
        s["w_sum"] += w
        s["n"] += 1
        if filled:
            s["w_filled"] += w
            s["w_roi"] += w * roi
            if win:
                s["w_win"] += w

    for r in closed:
        age = max(0, now_ts - (r["closed_ts"] or r["open_ts"]))
        w = math.exp(-lam * age)
        is_filled = (r["status"] != "NO_FILL")
        is_win = (r["status"] == "WIN")
        roi = r["net_roi"]
        dims = {
            "trade_type": r.get("trade_type", "SPREAD"),
            "roi_tier": r["roi_tier"], "spread": r["spread_band"],
            "vol": r["vol_tier"], "flow": r["flow_bucket"],
            "price": r["price_tier"], "z": r["z_band"],
            "utc": r["utc_block"], "horizon": str(r["horizon_h"])
        }
        for dim, val in dims.items():
            if val:
                add_acc(feat_acc, f"{dim}:{val}", w, is_filled, is_win, roi)
        if r.get("trade_type", "SPREAD") == "SPREAD" and r["vol_tier"]:
            add_acc(buf_acc, f"{r['vol_tier']}|{r['buffer_pct']:.2f}", w, is_filled, is_win, roi)
        if r["horizon_h"] >= 8 and is_filled:
            ub = r["utc_block"]
            u = utc_swing.setdefault(ub, {"filled": 0, "wins": 0})
            u["filled"] += 1
            if is_win:
                u["wins"] += 1

    learned_features, learning_rows = {}, []
    for k, s in sorted(feat_acc.items()):
        fill_rate = s["w_filled"] / max(1e-9, s["w_sum"])
        win_rate = s["w_win"] / max(1e-9, s["w_filled"]) if s["w_filled"] > 0 else 0.0
        avg_roi = s["w_roi"] / max(1e-9, s["w_filled"]) if s["w_filled"] > 0 else 0.0
        expectancy = fill_rate * avg_roi
        learned_features[k] = {
            "samples": s["n"], "fill_rate": round(fill_rate, 4),
            "win_rate": round(win_rate, 4), "avg_roi": round(avg_roi, 4),
            "expectancy": round(expectancy, 5)
        }
        dim, val = k.split(":", 1)
        learning_rows.append([dim, val, s["n"], f"{fill_rate:.1%}", f"{win_rate:.1%}", f"{avg_roi:.2%}", f"{expectancy:.4%}"])

    best_buf_by_vol, grouped_buf = {}, {}
    for bkey, s in buf_acc.items():
        if s["n"] < 10:
            continue
        vt, bp = bkey.split("|")
        exp = (s["w_filled"] / max(1e-9, s["w_sum"])) * (s["w_roi"] / max(1e-9, s["w_filled"]) if s["w_filled"] > 0 else 0.0)
        grouped_buf.setdefault(vt, []).append((exp, float(bp)))
    for vt, lst in grouped_buf.items():
        lst.sort(reverse=True)
        best_buf_by_vol[vt] = lst[0][1]

    utc_swing_stats = {
        ub: {"filled": v["filled"], "win_rate": round(v["wins"] / max(1, v["filled"]), 3)}
        for ub, v in utc_swing.items()
    }
    save_json(WEIGHTS_PATH, {
        "updated_at": utc_now().isoformat(),
        "features": learned_features,
        "best_buffer_by_vol": best_buf_by_vol,
        "utc_swing_stats": utc_swing_stats
    })
    write_csv(LEARNING_REPORT_PATH, ["Dimension", "Bucket", "Samples", "Fill_Rate", "Win_Rate", "Avg_Net_ROI", "Expectancy"], learning_rows)
    export_scorecard_and_heatmap(closed)
    sync_macro_batch(state, session, cfg)
    prune_old_closed_trades(closed, cfg["keep_closed_days"])


def sync_macro_batch(state, session, cfg):
    universe = state.get("active_universe", [])
    if not universe:
        return
    macro_map = load_json(MACRO_PATH, {})
    cursor = int(state.get("macro_cursor", 0))
    if cursor >= len(universe):
        cursor = 0
    batch = universe[cursor:cursor + cfg["macro_sync_batch_per_night"]]
    state["macro_cursor"] = (cursor + cfg["macro_sync_batch_per_night"]) % len(universe)
    now_iso = utc_now().isoformat()
    for i in range(0, len(batch), 25):
        chunk = batch[i:i + 25]
        id_str = "|".join(str(x[0]) for x in chunk)
        try:
            r = session.get(f"{cfg['weird_gloop_base']}/last90d?id={id_str}", timeout=25)
            if r.status_code != 200:
                continue
            payload = r.json()
            for iid, name, _ in chunk:
                series = payload.get(str(iid))
                if not isinstance(series, list) or len(series) < 5:
                    continue
                prices = [float(p["price"]) for p in series if p.get("price")]
                vols = [float(p.get("volume") or 0) for p in series]
                if not prices:
                    continue
                cur_px = prices[-1]
                mean90 = statistics.mean(prices)
                sd = statistics.stdev(prices) if len(prices) > 1 else 1.0
                s_px = sorted(prices)
                macro_map[str(iid)] = {
                    "name": name, "current_guide": cur_px, "mean_90d": round(mean90, 1),
                    "low_90d": s_px[0], "high_90d": s_px[-1],
                    "p10_90d": s_px[int(len(s_px) * 0.10)],
                    "z_score": round((cur_px - mean90) / (sd if sd > 0 else 1.0), 2),
                    "avg_daily_vol": round(statistics.mean(vols), 1) if vols else 0.0,
                    "updated_at": now_iso
                }
            time.sleep(0.35)
        except Exception as e:
            print(f"Macro sync warning: {e}")
    save_json(MACRO_PATH, macro_map)


def prune_old_closed_trades(closed_trades, keep_days):
    cutoff = int(time.time()) - (keep_days * 86400)
    old = [r for r in closed_trades if 0 < r["closed_ts"] < cutoff]
    if not old:
        return
    keep = [r for r in closed_trades if not (0 < r["closed_ts"] < cutoff)]
    arch_path = DATA_DIR / f"archive_trades_{utc_now().year}.csv"
    need_hdr = not arch_path.exists()
    with open(arch_path, "a", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=CLOSED_FIELDS, extrasaction="ignore")
        if need_hdr:
            w.writeheader()
        for r in old:
            w.writerow(r)
    with open(CLOSED_TRADES_PATH, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=CLOSED_FIELDS, extrasaction="ignore")
        w.writeheader()
        for r in keep:
            w.writerow(r)


# =============================================================================
# 9. MULTI-YEAR DXP HISTORICAL BACKTESTER
# =============================================================================

def fetch_weird_gloop_all(session, cfg, names):
    encoded = "|".join(quote(n, safe="") for n in names)
    url = f"{cfg['weird_gloop_base']}/all?name={encoded}"
    r = session.get(url, timeout=30)
    if r.status_code == 200:
        data = r.json()
        if isinstance(data, dict) and data.get("success") is not False:
            return data
    merged = {}
    for n in names:
        try:
            r1 = session.get(f"{cfg['weird_gloop_base']}/all?name={quote(n, safe='')}", timeout=20)
            if r1.status_code == 200:
                d1 = r1.json()
                if isinstance(d1, dict) and d1.get("success") is not False:
                    merged.update(d1)
            time.sleep(0.15)
        except Exception:
            continue
    return merged


def run_dxp_backtest(session, cfg):
    print("Running multi-year RS3 DXP historical backtest...")
    items = cfg.get("dxp_backtest_items", [])
    dxp_dts = [dt.datetime.strptime(d, "%Y-%m-%d").replace(tzinfo=dt.timezone.utc) for d in DXP_START_DATES]
    rows_out = []
    for i in range(0, len(items), 8):
        chunk = items[i:i + 8]
        try:
            payload = fetch_weird_gloop_all(session, cfg, chunk)
            payload_low = {k.lower(): v for k, v in payload.items()}
            for item_name in chunk:
                series = payload.get(item_name) or payload_low.get(item_name.lower())
                if not isinstance(series, list) or len(series) < 90:
                    continue
                by_day = {}
                for pt in series:
                    ts, px = pt.get("timestamp"), pt.get("price")
                    if not ts or not px:
                        continue
                    sec = ts / 1000.0 if ts > 1e11 else ts
                    by_day[dt.datetime.fromtimestamp(sec, tz=dt.timezone.utc).strftime("%Y-%m-%d")] = float(px)

                def get_px_near(target_dt, window=3):
                    for delta in range(0, window + 1):
                        for sign in (0, -1, 1):
                            k = (target_dt + dt.timedelta(days=delta * sign)).strftime("%Y-%m-%d")
                            if k in by_day:
                                return by_day[k]
                    return None

                pre_gains, crash_depths, rebounds, rebound_days = [], [], [], []
                for start_dt in dxp_dts:
                    p_t30 = get_px_near(start_dt - dt.timedelta(days=30))
                    p_t14 = get_px_near(start_dt - dt.timedelta(days=14))
                    p_d1 = get_px_near(start_dt + dt.timedelta(days=1))
                    if p_t30 and p_d1 and p_t30 > 0:
                        pre_gains.append(((p_d1 * 0.98) - p_t30) / p_t30)
                    dxp_pts = [(d, px) for d in range(2, 11) if (px := get_px_near(start_dt + dt.timedelta(days=d), 1))]
                    if p_t14 and dxp_pts:
                        low_day, low_px = min(dxp_pts, key=lambda x: x[1])
                        crash_depths.append((low_px - p_t14) / p_t14)
                        post_pts = [(d, px) for d in range(14, 46) if (px := get_px_near(start_dt + dt.timedelta(days=d), 1))]
                        if post_pts and low_px > 0:
                            peak_day, peak_px = max(post_pts, key=lambda x: x[1])
                            rebounds.append(((peak_px * 0.98) - low_px) / low_px)
                            rebound_days.append(peak_day - low_day)

                if not pre_gains and not rebounds:
                    continue
                pre_wr = sum(1 for x in pre_gains if x > 0) / max(1, len(pre_gains))
                med_pre = statistics.median(pre_gains) if pre_gains else 0.0
                crash_rate = sum(1 for x in crash_depths if x < -0.02) / max(1, len(crash_depths))
                med_crash = statistics.median(crash_depths) if crash_depths else 0.0
                med_reb = statistics.median(rebounds) if rebounds else 0.0
                med_days = int(round(statistics.median(rebound_days))) if rebound_days else 0
                if med_reb >= 0.03 and crash_rate >= 0.45:
                    role = "DURING_DXP_CRASHER"
                elif med_pre >= 0.03 and pre_wr >= 0.55:
                    role = "PRE_DXP_CLIMBER"
                else:
                    role = "MIXED_WATCH"
                post_protean = "HIGH_BOOST" if any(k in item_name.lower() for k in POST_PROTEAN_KEYWORDS) else "STANDARD"
                rows_out.append([
                    item_name, role, len(pre_gains), f"{pre_wr:.0%}", f"{med_pre:.1%}",
                    f"{crash_rate:.0%}", f"{med_crash:.1%}", f"{med_reb:.1%}", med_days, post_protean
                ])
            time.sleep(0.35)
        except Exception as e:
            print(f"DXP backtest warning: {e}")

    rows_out.sort(key=lambda r: (r[1], -float(r[7].strip("%"))))
    write_csv(
        DXP_PLAYBOOK_PATH,
        ["Item_Name", "Playbook_Role", "DXPs_Sampled", "PreDXP_Climb_Rate",
         "Median_PreDXP_NetROI", "DuringDXP_Crash_Rate", "Median_Crash_Depth",
         "Median_Rebound_NetROI", "Days_To_Peak", "Post_Nov2026_Protean_Impact"],
        rows_out
    )
    print(f"Saved DXP Playbook with {len(rows_out)} items.")
    return rows_out


# =============================================================================
# 10. CSV EXPORTS (DUAL 8+8 MENUS, MACHINES, WATCHDOG) & DISCORD
# =============================================================================

def export_dashboard_csv(res):
    now_iso = utc_now().strftime("%Y-%m-%d %H:%M UTC")
    n_slots = res["n_slots"]
    rows = [[now_iso, "WINDOW", "8-12H SIGNAL", res["swing_verdict"], "", "", "", "", "", "", "", res["swing_reason"]]]

    for i in range(1, n_slots + 1):
        if i <= len(res["fast_menu"]):
            c = res["fast_menu"][i - 1]
            f2p = " [F2P]" if c["is_f2p"] else ""
            tag = f"4H {c['timing']} | {c['persist_streak']}x{f2p}"
            rows.append([
                now_iso, f"FAST {i}", tag, c["name"], c["bucket"],
                c["buy"], c["sell"], c["qty"], c["capital"], c["est_net_gp"], f"{c['net_roi']:.2%}",
                f"{fmt_gp(c['gp_per_hr'])}/hr | 1Lim {fmt_gp(c['full_limit_net_gp'])} | Flow:{c['flow_ratio']:.2f}x | EstFill:{c['avg_fill_h']:.1f}h"
            ])
        else:
            rows.append([now_iso, f"FAST {i}", "HOLD", "NO QUALIFYING PLAY — HOLD SLOT", "", "", "", "", "", "", "", "Did not clear 2.5% ROI / 750k / persistence gate"])

    for i in range(1, n_slots + 1):
        if i <= len(res["swing_menu"]):
            c = res["swing_menu"][i - 1]
            f2p = " [F2P]" if c["is_f2p"] else ""
            tag = f"12H {c['timing']} | {c['persist_streak']}x{f2p}"
            rows.append([
                now_iso, f"SWING {i}", tag, c["name"], c["bucket"],
                c["buy"], c["sell"], c["qty"], c["capital"], c["est_net_gp"], f"{c['net_roi']:.2%}",
                f"{fmt_gp(c['gp_per_hr'])}/hr | 1Lim {fmt_gp(c['full_limit_net_gp'])} | Flow:{c['flow_ratio']:.2f}x | EstFill:{c['avg_fill_h']:.1f}h"
            ])
        else:
            rows.append([now_iso, f"SWING {i}", "HOLD", "NO QUALIFYING PLAY — HOLD SLOT", "", "", "", "", "", "", "", "Did not clear 4.0% ROI / 1.0M / persistence gate"])

    for a in res["alch_snipes"]:
        f2p = " [F2P]" if a["is_f2p"] else ""
        rows.append([
            now_iso, "ALCH_MK2", f"[REFILL 15/HR]{f2p}", a["name"], "ALCH_PROFIT",
            a["buy"], a["alch_val"], a["qty"], a["capital"], a["est_net_gp"], f"{a['net_roi']:.2%}",
            f"+{a['net_per_alch']:,}/alch | Daily(360): +{fmt_gp(a['daily_gp_360'])} | 1h Vol {a['vol_1h']:,}"
        ])

    for d in res["band_dips"]:
        f2p = " [F2P]" if d["is_f2p"] else ""
        rows.append([
            now_iso, "BAND_DIP", f"[REBOUND 36H]{f2p}", d["name"], d["bucket"],
            d["buy"], d["sell"], d["qty"], d["capital"], d["est_net_gp"], f"{d['net_roi']:.2%}",
            f"-{d['discount_pct']*100:.0f}% vs 7d Med {d['med_7d']:,} | Bounced {d['bounces']}x"
        ])

    for h in res["gear_alerts"]:
        rows.append([
            now_iso, "CHECK", "[CHECK MARGIN]", h["name"], h["bucket"],
            h["buy"], h["sell"], h["qty"], h["capital"], h["est_net_gp"], f"{h['net_roi']:.2%}",
            "Manual 1-item IB/IS check before committing GP"
        ])

    write_csv(
        DASHBOARD_PATH,
        ["Updated_UTC", "Slot", "Tag", "Item_Name", "Bucket", "Buy_Target",
         "Sell_Target", "Qty", "Capital_GP", "Est_Net_GP", "Est_Net_ROI", "Notes"],
        rows
    )


def export_latest_brief_csv(cfg, events, res):
    now_iso = utc_now().strftime("%Y-%m-%d %H:%M UTC")
    deployable = int(cfg["bankroll_gp"] * (1.0 - cfg["cash_reserve_pct"]))
    fast_cap = sum(c["capital"] for c in res["fast_menu"])
    fast_net = sum(c["est_net_gp"] for c in res["fast_menu"])
    swing_cap = sum(c["capital"] for c in res["swing_menu"])
    swing_net = sum(c["est_net_gp"] for c in res["swing_menu"])
    proof = res["proof"]

    rows = [[
        now_iso, "SUMMARY", f"{res['utc_block']} UTC",
        f"MondayGuard={'ON' if events['monday_guard'] else 'OFF'} | DXP={'ACTIVE' if events['dxp_active'] else 'CLEAR'} | Persist={'ON' if res['persist_enforced'] else 'BOOTSTRAPPING'}",
        "", "", "", deployable, fast_net, "",
        f"8-12h Window: {res['swing_verdict']} ({res['swing_reason']}) | Fast8: {len(res['fast_menu'])}/8 ({fmt_gp(fast_cap)} -> +{fmt_gp(fast_net)}) | Swing8: {len(res['swing_menu'])}/8 ({fmt_gp(swing_cap)} -> +{fmt_gp(swing_net)}) | Alch Overhead: {res['alch_overhead']:,}"
    ], [
        now_iso, "PROOF_GATE", proof["phase"],
        f"RealLog={'LINKED' if proof['enabled'] else 'NOT_LINKED'}",
        "", "", proof["total_trades"], "", proof["total_net_gp"], f"{proof['win_rate']:.1%}",
        f"Bot Calls: {proof['bot_trades']} | Real GP/Slot-Hr: {fmt_gp(proof['avg_gp_hr'])}/hr"
    ]]

    for act in res["active_directives"]:
        rows.append([
            now_iso, "ACTIVE_OFFER", act["item"], f"{act['slot']} | {act['action']}",
            act.get("offer_px", ""), act.get("new_price", ""), act.get("qty", ""), "", "", "", act["reason"]
        ])

    for i in range(1, res["n_slots"] + 1):
        if i <= len(res["fast_menu"]):
            c = res["fast_menu"][i - 1]
            tags = f"4h | {c['timing']} | {c['persist_streak']}x | {c['status_tag']}" + (" | F2P" if c["is_f2p"] else "")
            rows.append([
                now_iso, f"FAST_{i}", c["name"], tags, c["buy"], c["sell"], c["qty"],
                c["capital"], c["est_net_gp"], f"{c['net_roi']:.2%}",
                f"{fmt_gp(c['gp_per_hr'])}/hr | 1Lim {fmt_gp(c['full_limit_net_gp'])} | Flow:{c['flow_ratio']:.2f}x | EstFill:{c['avg_fill_h']:.1f}h"
            ])
        else:
            rows.append([now_iso, f"FAST_{i}", "NO QUALIFYING PLAY — HOLD SLOT", "HOLD", "", "", "", 0, 0, "", "Zero junk padding"])

    for i in range(1, res["n_slots"] + 1):
        if i <= len(res["swing_menu"]):
            c = res["swing_menu"][i - 1]
            tags = f"12h | {c['timing']} | {c['persist_streak']}x | {c['status_tag']}" + (" | F2P" if c["is_f2p"] else "")
            rows.append([
                now_iso, f"SWING_{i}", c["name"], tags, c["buy"], c["sell"], c["qty"],
                c["capital"], c["est_net_gp"], f"{c['net_roi']:.2%}",
                f"{fmt_gp(c['gp_per_hr'])}/hr | 1Lim {fmt_gp(c['full_limit_net_gp'])} | Flow:{c['flow_ratio']:.2f}x | EstFill:{c['avg_fill_h']:.1f}h"
            ])
        else:
            rows.append([now_iso, f"SWING_{i}", "NO QUALIFYING PLAY — HOLD SLOT", "HOLD", "", "", "", 0, 0, "", "Zero junk padding"])

    for m in res["machine_top"]:
        rows.append([
            now_iso, "MACHINE_ARB", m["input"], m["machine"], m["buy_px"], "", "",
            m["stock_cap"], m["weekly_gp"], "",
            f"Net/Item: {m['net_item']} gp | Daily: +{fmt_gp(m['daily_gp'])} | Weekly: +{fmt_gp(m['weekly_gp'])} | {m['notes']}"
        ])

    for d in res["band_dips"]:
        tags = "REBOUND_36H" + (" | F2P" if d["is_f2p"] else "")
        rows.append([
            now_iso, "BAND_DIP", d["name"], tags, d["buy"], d["sell"], d["qty"],
            d["capital"], d["est_net_gp"], f"{d['net_roi']:.2%}",
            f"-{d['discount_pct']*100:.0f}% vs 7d med {d['med_7d']:,} | Bounced {d['bounces']}x"
        ])

    for h in res["gear_alerts"]:
        rows.append([
            now_iso, "CHECK_MARGIN", h["name"], h["bucket"], h["buy"], h["sell"], h["qty"],
            h["capital"], h["est_net_gp"], f"{h['net_roi']:.2%}", "Manual 1-item IB/IS check"
        ])

    write_csv(
        LATEST_BRIEF_PATH,
        ["Updated_UTC", "Section", "Item_Name", "Tags", "Buy_Target", "Sell_Target",
         "Qty", "Capital_GP", "Est_Net_GP", "Net_ROI", "Details"],
        rows
    )


def export_scorecard_and_heatmap(closed_trades):
    sc_map = build_scorecard_map(closed_trades)
    sc_sorted = sorted(sc_map.values(), key=lambda x: x["cum_net"], reverse=True)
    sc_out = [
        [
            s["item_id"], s["name"], s["bucket"], s["total"], s["filled"],
            s["wins"], s["misses"], f"{s['fill_rate']:.1%}", f"{s['win_rate']:.1%}",
            int(s["cum_net"]), f"{s['avg_roi']:.2%}", f"{s['avg_win_h']:.1f}h", s["status"]
        ]
        for s in sc_sorted
    ]
    write_csv(
        SCORECARD_PATH,
        ["Item_ID", "Item_Name", "Bucket", "Total_Calls", "Filled", "Wins", "Misses",
         "Fill_Rate", "Win_Rate", "Cum_Net_GP", "Avg_Net_ROI", "Avg_Fill_H", "Status"],
        sc_out
    )

    hm = {}
    for r in closed_trades:
        key = (r["utc_block"], f"{r['horizon_h']}h")
        x = hm.setdefault(key, {"total": 0, "filled": 0, "wins": 0, "net": 0})
        x["total"] += 1
        if r["status"] != "NO_FILL":
            x["filled"] += 1
            x["net"] += r["net_gp"]
            if r["status"] == "WIN":
                x["wins"] += 1
    hm_out = [
        [k[0], k[1], v["total"], v["filled"], v["wins"],
         f"{v['filled']/max(1, v['total']):.1%}", f"{v['wins']/max(1, v['filled']):.1%}", int(v["net"])]
        for k, v in sorted(hm.items())
    ]
    write_csv(
        UTC_HEATMAP_PATH,
        ["UTC_Block", "Horizon", "Total_Calls", "Filled", "Wins", "Fill_Rate", "Win_Rate", "Cum_Net_GP"],
        hm_out
    )


def send_discord(webhook_url, text):
    if not webhook_url:
        print("[Discord skipped — no webhook set]\n" + text)
        return
    chunks, cur = [], ""
    for line in text.split("\n"):
        if len(cur) + len(line) + 1 > 1900:
            chunks.append(cur)
            cur = line
        else:
            cur = f"{cur}\n{line}" if cur else line
    if cur:
        chunks.append(cur)
    for ch in chunks:
        requests.post(webhook_url, json={"content": ch}, timeout=15)
        time.sleep(0.3)


def format_and_send_4h_brief(cfg, events, res):
    if cfg.get("mute_4h_discord_brief", True):
        return
    lines = [
        f"📊 **RS3 v3.6 GE BRIEF | {res['utc_block']} UTC**",
        f"🛡️ Monday Guard: **{'ON' if events['monday_guard'] else 'OFF'}** | DXP: **{'ACTIVE' if events['dxp_active'] else 'CLEAR'}** | Window: **{res['swing_verdict']}**",
        f"\n**⚡ DAYTIME MENU — FAST 4H CYCLERS ({len(res['fast_menu'])}/{res['n_slots']}):**"
    ]
    for i, c in enumerate(res["fast_menu"], 1):
        f2p = " `[F2P]`" if c["is_f2p"] else ""
        lines.append(
            f"{i}. **{c['name']}**{f2p} [{c['timing']} · {c['persist_streak']}x] — Buy `{c['buy']:,}` → Sell `{c['sell']:,}` | Qty `{c['qty']:,}` | `+{fmt_gp(c['est_net_gp'])}` (`{fmt_gp(c['gp_per_hr'])}/hr`)"
        )
    lines.append(f"\n**🌙 BEDTIME MENU — OVERNIGHT 8–12H SWINGS ({len(res['swing_menu'])}/{res['n_slots']}):**")
    for i, c in enumerate(res["swing_menu"], 1):
        f2p = " `[F2P]`" if c["is_f2p"] else ""
        lines.append(
            f"{i}. **{c['name']}**{f2p} [{c['timing']} · {c['persist_streak']}x] — Buy `{c['buy']:,}` → Sell `{c['sell']:,}` | Qty `{c['qty']:,}` | `+{fmt_gp(c['est_net_gp'])}` (`+{c['net_roi']*100:.1f}%`)"
        )
    if res["machine_top"]:
        lines.append("\n**⚙️ INVENTION GUILD TOP PASSIVE LOADS:**")
        for m in res["machine_top"]:
            lines.append(f"• **{m['machine']}:** `{m['input']}` @ `{m['buy_px']:,}` → `+{fmt_gp(m['weekly_gp'])}/wk`")
    send_discord(cfg["discord_webhook"], "\n".join(lines))


# =============================================================================
# 11. MAIN ORCHESTRATOR
# =============================================================================

def main():
    mode = sys.argv[1] if len(sys.argv) > 1 else "auto"
    ensure_csv_headers()
    cfg = load_config()
    state = load_json(STATE_PATH, {})
    session = make_session(cfg)

    try:
        if mode == "dxp_backtest":
            rows = run_dxp_backtest(session, cfg)
            if cfg["discord_webhook"]:
                send_discord(cfg["discord_webhook"], f"📈 **RS3 Multi-Year DXP Backtest Complete** ({len(rows)} items → `DXP_Playbook`)")
            return

        base = resolve_wiki_base(state, session, cfg)
        events = check_event_shield(state, session, cfg)
        mapping = fetch_mapping(session, base)

        r5 = session.get(f"{base}/5m", timeout=20)
        rl = session.get(f"{base}/latest", timeout=25)
        r5.raise_for_status()
        rl.raise_for_status()
        data_5m = r5.json().get("data", {})
        data_latest = rl.json().get("data", {})

        now_ts = int(time.time())
        any_closed = run_fill_verification(session, base, cfg, data_5m=data_5m, data_latest=data_latest)
        if any_closed:
            export_scorecard_and_heatmap(load_closed_trades())

        # Always run 15-min Active Offers Watchdog on every tick
        active_directives = run_active_offers_watchdog(
            state, session, base, mapping, cfg, data_latest=data_latest, data_5m=data_5m
        )

        if mode == "learn_now":
            run_nightly_learning(state, session, cfg)
            save_json(STATE_PATH, state)
            print("Manual learning cycle complete.")
            return

        last_scan = int(state.get("last_hourly_scan_ts", 0))
        last_report = int(state.get("last_4h_report_ts", 0))
        need_report = (mode == "report_now") or ((now_ts - last_report) >= (cfg["report_interval_hours"] * 3600 - 300))
        # Run full scan every 30 min (1700s) so Spread Persistence builds 2x streaks fast
        need_scan = need_report or ((now_ts - last_scan) >= 1700)

        if need_scan:
            r1 = session.get(f"{base}/1h", timeout=25)
            r1.raise_for_status()
            data_1h = r1.json().get("data", {})
            proof = load_real_trade_proof(session, cfg)
            res = run_market_scan(
                state, session, base, cfg, events, mapping,
                data_latest, data_1h, active_directives, proof, open_shadow=True
            )
            state["last_hourly_scan_ts"] = now_ts
            if need_report:
                format_and_send_4h_brief(cfg, events, res)
                state["last_4h_report_ts"] = now_ts

        last_nightly = int(state.get("last_nightly_ts", 0))
        if (now_ts - last_nightly) >= 82800:
            run_nightly_learning(state, session, cfg)
            state["last_nightly_ts"] = now_ts

        if not DXP_PLAYBOOK_PATH.exists() and cfg.get("dxp_backtest_items"):
            run_dxp_backtest(session, cfg)

        save_json(STATE_PATH, state)
        print(f"Engine v3.6 cycle complete (mode={mode}, api={base}, scan={need_scan}).")

    except Exception as e:
        err = f"❌ **RS3 GE Engine v3.6 Error ({mode}):** `{type(e).__name__}: {e}`"
        print(err)
        if cfg.get("discord_webhook"):
            send_discord(cfg["discord_webhook"], err)
        raise

def run_item_check():
    import os, urllib.parse, requests
    item = os.getenv("CHECK_ITEM", "").strip()
    webhook = os.getenv("DISCORD_WEBHOOK_URL", "").strip()
    if not item or not webhook:
        return

    url = f"https://api.weirdgloop.org/exchange/history/rs/all?name={urllib.parse.quote(item)}"
    r = requests.get(url, headers={"User-Agent": "rs3-ge-engine"}, timeout=15)
    data = r.json()

    if not isinstance(data, dict) or not data:
        requests.post(webhook, json={"content": f"❌ GE Check: `{item}` not found."})
        return

    name, history = next(iter(data.items()))
    prices = [p["price"] for p in history if "price" in p]
    if not prices:
        return

    latest = prices[-1]
    avg = lambda n: round(sum(prices[-n:]) / min(len(prices), n))
    be = round(latest / 0.98) if latest >= 50 else latest

    msg = (
        f"📊 **GE History: {name}**\n"
        f"• **Guide:** {latest:,} gp (2% tax break-even: {be:,} gp)\n"
        f"• **7d avg:** {avg(7):,} gp | **30d avg:** {avg(30):,} gp\n"
        f"• **90d avg:** {avg(90):,} gp | **1y avg:** {avg(365):,} gp"
    )
    requests.post(webhook, json={"content": msg}, timeout=15)
if __name__ == "__main__":
    main()
    run_item_check()
