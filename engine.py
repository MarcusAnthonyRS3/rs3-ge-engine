#!/usr/bin/env python3
"""
RS3 GE Self-Learning Engine — v4.0.0 (Full-Market Funnel + Dependability/Slot-Hr + 6h Self-Grader + Pinned Board + 60s Watchdog)
=======================================================================
Automated RuneScape 3 Grand Exchange scanner, high-ticket semi-lowball
fishing engine, multi-piece assembly arbitrage detector, active-offer
watchdog, and 14-day decayed self-learning paper trader.

Key v3.9.3 Upgrades (Explicit IB + Slow-Buy IS & Savings per Component, Bond 10% Fee):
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

import argparse
import csv
import datetime as dt
import hashlib
import io
import json
import math
import os
import re
import statistics
import time
import urllib.error
import urllib.parse
import urllib.request
try:
    from zoneinfo import ZoneInfo
except Exception:
    ZoneInfo = None  # type: ignore


def fmt_texas_time(utc_dt: dt.datetime, include_seconds: bool = False) -> str:
    """Format a UTC datetime in Texas Central Time (CST/CDT automatically via America/Chicago)."""
    if utc_dt.tzinfo is None:
        utc_dt = utc_dt.replace(tzinfo=dt.timezone.utc)
    try:
        if ZoneInfo is not None:
            local_dt = utc_dt.astimezone(ZoneInfo("America/Chicago"))
            tz_lbl = local_dt.tzname() or "CST"
        else:
            local_dt = utc_dt.astimezone(dt.timezone(dt.timedelta(hours=-6)))
            tz_lbl = "CST"
    except Exception:
        local_dt = utc_dt.astimezone(dt.timezone(dt.timedelta(hours=-6)))
        tz_lbl = "CST"
    fmt = "%Y-%m-%d %I:%M:%S %p" if include_seconds else "%Y-%m-%d %I:%M %p"
    return f"{local_dt.strftime(fmt)} {tz_lbl}"
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

VERSION = "5.3.25"
USER_AGENT = "RS3-GE-Self-Learning-Engine/5.1.0 (GitHub: MarcusAnthonyRS3/rs3-ge-engine)"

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
WATCHDOG_STATE_PATH = DATA_DIR / "watchdog_state.json"
VOL_HISTORY_PATH = DATA_DIR / "vol_history.json"
SELF_GRADE_PATH = DATA_DIR / "self_grade_ledger.json"
THIN_BOOK_STATE_PATH = DATA_DIR / "thin_book_state.json"
OUTCOMES_STATE_PATH = DATA_DIR / "call_outcomes_pending.json"
NEWS_CACHE_PATH = DATA_DIR / "news_cache.json"
CST_HEATMAP_PATH = DATA_DIR / "cst_2h_heatmap.json"
PEAK_TIMING_CACHE_PATH = DATA_DIR / "peak_timing_cache.json"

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
ENGINE_HEALTH_CSV = ROOT_DIR / "engine_health_log.csv"
THIN_BOOK_CSV = ROOT_DIR / "thin_book_tracker.csv"
CALL_OUTCOMES_CSV = ROOT_DIR / "call_outcomes.csv"
MARKET_REGIME_CSV = ROOT_DIR / "market_regime_log.csv"
ITEM_CHECKS_CSV = ROOT_DIR / "item_checks.csv"
ITEM_CHECKS_HEADERS = [
    "Time_CST", "Time_UTC", "Item_Name", "Item_ID", "F2P", "Verdict",
    "Live_IB", "IB_Age", "Live_IS", "IS_Age", "Gross_Spread", "Net_Per_Item",
    "Net_ROI_Pct", "BreakEven_Sell", "Limit_4h", "Daily_Vol", "H1_Vol_Flow",
    "Range_30d", "Dip_Stats", "Suggested_Plan", "Trend_History",
    "Arb_And_Exposure", "Wiki_Chart_URL", "Full_Discord_Report",
]

# Constants
BOND_ITEM_ID = 29492
DEFAULT_CONFIG: Dict[str, Any] = {
    "github_username": "MarcusAnthonyRS3",
    "github_repo": "rs3-ge-engine",
    "bankroll_gp": 4_000_000_000,
    "cash_reserve_pct": 0.0,
    "ge_slots": 8,
    "vol_cap_pct": 0.25,
    "liquid_min_net_roi": 0.025,
    "liquid_min_net_gp": 3_000_000,
    "swing_min_net_roi": 0.04,
    "swing_min_net_gp": 4_000_000,
    "high_ticket_min_net_gp": 5_000_000,
    "directional_min_capital_gp": 15_000_000,
    "instant_arb_min_net_gp": 1_000_000,
    "slow_arb_min_net_gp": 5_000_000,
    "stale_sell_reprice_hours": 24.0,
    "hard_exit_sell_hours": 72.0,
    "high_vol_commodity_daily_vol": 50_000,
    "high_vol_commodity_max_target_pct": 0.05,
    "high_ticket_min_net_roi": 0.04,
    "high_ticket_max_30d_drop_pct": -0.02,
    "high_ticket_max_90d_drop_pct": -0.20,
    "high_ticket_min_daily_vol": 30,
    "high_ticket_max_buy_stale_hours": 24.0,
    "high_ticket_min_rebound_rate": 0.50,
    "stop_loss_pct": 0.04,
    "watchdog_min_roi": 0.04,
    "max_concentration_pct": 0.30,
    "stale_buy_cancel_hours": 6.0,
    "dip_buy_cancel_hours": 24.0,
    "dip_bid_gap_pct": 0.035,
    "dip_bid_runaway_pct": 0.18,
    "underwater_sell_review_hours": 48.0,
    "push_alert_cooldown_sec": 43200,
    "push_alert_daily_cap": 5,
    "arb_max_price_age_sec": 3600,
    "shard_min_daily_vol": 500,
    "machine_alch_min_limit_4h": 60,
    "mute_stop_loss_alerts": False,
    "mute_4h_discord_brief": False,
    "report_interval_hours": 0.25,
    "discord_ping_user_id": "324655294321786881",
    "overnight_limit_multiplier_max": 3.0,
    "flash_dump_min_drop_pct": 0.25,
    "flash_dump_min_net_gp": 4_000_000,
    "remote_config_csv_url": "",
    "active_offers_csv_url": "",
    "real_trade_log_csv_url": "",
    "bank_inventory_csv_url": "",
    "bond_sell_qty": 5,
    "bond_sell_target_gp": 140_000_000,
    "bond_alert_near_gp": 138_000_000,
    "timing_min_gp_main": 1_000_000,
    "timing_min_gp_f2p": 500_000,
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

# Multi-piece assembly & craft recipes: (output_name, category_tag, [(component_name, qty), ...])
ASSEMBLY_RECIPES: List[Tuple[str, str, List[Tuple[str, int]]]] = [
    # T92-T95 Weapons & High-Ticket Gear
    ("Bow of the Last Guardian", "ASSEMBLY_ARB", [("Bowstring of the Last Guardian", 1), ("Top of the Last Guardian", 1), ("Bottom of the Last Guardian", 1)]),
    ("Ek-ZekKil", "ASSEMBLY_ARB", [("Obsidian blade", 1), ("Magma core", 1), ("Igneous hilt", 1)]),
    ("Fractured Staff of Armadyl", "ASSEMBLY_ARB", [("Fractured Armadyl symbol", 1), ("Fractured stabilisation gem", 1), ("Staff of Armadyl's fractured shaft", 1)]),
    ("Eldritch crossbow", "ASSEMBLY_ARB", [("Eldritch crossbow limb", 1), ("Eldritch crossbow mechanism", 1), ("Eldritch crossbow stock", 1)]),
    ("Noxious scythe", "ASSEMBLY_ARB", [("Spider leg", 1), ("Araxxi's fang", 1)]),
    ("Noxious longbow", "ASSEMBLY_ARB", [("Spider leg", 1), ("Araxxi's web", 1)]),
    ("Noxious staff", "ASSEMBLY_ARB", [("Spider leg", 1), ("Araxxi's eye", 1)]),
    ("Inquisitor staff", "ASSEMBLY_ARB", [("Inquisitor staff rod", 1), ("Inquisitor staff ornament", 1), ("Inquisitor staff censer", 1)]),
    ("Terrasaur maul", "ASSEMBLY_ARB", [("Superior long bone", 1), ("Tribal fin", 1), ("Volcanic fragments", 1)]),
    # High-Ticket Jewellery & Rings
    ("Essence of Finality amulet", "ASSEMBLY_ARB", [("Alchemical hydrix", 1), ("Amulet of souls", 1), ("Reaper necklace", 1)]),
    ("Reavers' ring", "ASSEMBLY_ARB", [("Heart of the Berserker", 1), ("Berserker ring", 10)]),
    ("Stalker's ring", "ASSEMBLY_ARB", [("Heart of the Archer", 1), ("Archers' ring", 10)]),
    ("Channeller's ring", "ASSEMBLY_ARB", [("Heart of the Seer", 1), ("Seers' ring", 10)]),
    ("Champion's ring", "ASSEMBLY_ARB", [("Heart of the Warrior", 1), ("Warrior ring", 10)]),
    # Hydrix 1-Click Craft + Enchant Jewellery
    ("Amulet of souls", "HYDRIX_CRAFT", [("Hydrix", 1), ("Gold bar", 1)]),
    ("Reaper necklace", "HYDRIX_CRAFT", [("Hydrix", 1), ("Gold bar", 1)]),
    ("Ring of death", "HYDRIX_CRAFT", [("Hydrix", 1), ("Gold bar", 1)]),
    ("Deathtouch bracelet", "HYDRIX_CRAFT", [("Hydrix", 1), ("Gold bar", 1)]),
    # Alchemical Onyx & Hydrix Direct Jewelry Upgrades
    ("Grace of the elves", "ALCH_JEWELRY", [("Alchemical onyx", 1), ("Gold bar", 1)]),
    ("Luck of the dwarves", "ALCH_JEWELRY", [("Alchemical onyx", 1), ("Gold bar", 1)]),
    ("Passage of the abyss", "ALCH_JEWELRY", [("Alchemical onyx", 1), ("Gold bar", 1)]),
    ("Brooch of the gods", "ALCH_JEWELRY", [("Alchemical hydrix", 1), ("Elder rune bar", 5), ("Gold leaf", 5)]),
    # Expanded T70-T95 Weapons, Shields & Gear Assemblies
    ("Armadyl godsword", "ASSEMBLY_ARB", [("Godsword blade", 1), ("Armadyl hilt", 1)]),
    ("Bandos godsword", "ASSEMBLY_ARB", [("Godsword blade", 1), ("Bandos hilt", 1)]),
    ("Saradomin godsword", "ASSEMBLY_ARB", [("Godsword blade", 1), ("Saradomin hilt", 1)]),
    ("Zamorak godsword", "ASSEMBLY_ARB", [("Godsword blade", 1), ("Zamorak hilt", 1)]),
    # v5.3.8: Godsword Blade from Shards + Spirit Shields (Blessed spirit shield + Sigil)
    ("Godsword blade", "ASSEMBLY_ARB", [("Godsword shard 1", 1), ("Godsword shard 2", 1), ("Godsword shard 3", 1)]),
    ("Arcane spirit shield", "ASSEMBLY_ARB", [("Blessed spirit shield", 1), ("Arcane sigil", 1)]),
    ("Elysian spirit shield", "ASSEMBLY_ARB", [("Blessed spirit shield", 1), ("Elysian sigil", 1)]),
    ("Divine spirit shield", "ASSEMBLY_ARB", [("Blessed spirit shield", 1), ("Divine sigil", 1)]),
    ("Spectral spirit shield", "ASSEMBLY_ARB", [("Blessed spirit shield", 1), ("Spectral sigil", 1)]),
    ("Masterwork spear of annihilation", "ASSEMBLY_ARB", [("Masterwork spear of annihilation tip", 1), ("Spear of annihilation", 1)]),
    ("Armadyl battlestaff", "ASSEMBLY_ARB", [("Orb of Armadyl", 100), ("Battlestaff", 1)]),
    ("Dragonfire shield", "ASSEMBLY_ARB", [("Anti-dragon shield", 1), ("Draconic visage", 1)]),
    ("Amulet of fury", "HYDRIX_CRAFT", [("Onyx", 1), ("Gold bar", 1)]),
    ("Regen bracelet", "HYDRIX_CRAFT", [("Onyx", 1), ("Gold bar", 1)]),
    ("Ring of stone", "HYDRIX_CRAFT", [("Onyx", 1), ("Gold bar", 1)]),
    # GWD2 Anima Core (All 4 Factions)
    ("Anima Core helm of Zaros", "ASSEMBLY_ARB", [("Dormant Anima Core helm", 1), ("Crest of Zaros", 1)]),
    ("Anima Core body of Zaros", "ASSEMBLY_ARB", [("Dormant Anima Core body", 1), ("Crest of Zaros", 1)]),
    ("Anima Core legs of Zaros", "ASSEMBLY_ARB", [("Dormant Anima Core legs", 1), ("Crest of Zaros", 1)]),
    ("Anima Core helm of Seren", "ASSEMBLY_ARB", [("Dormant Anima Core helm", 1), ("Crest of Seren", 1)]),
    ("Anima Core body of Seren", "ASSEMBLY_ARB", [("Dormant Anima Core body", 1), ("Crest of Seren", 1)]),
    ("Anima Core legs of Seren", "ASSEMBLY_ARB", [("Dormant Anima Core legs", 1), ("Crest of Seren", 1)]),
    ("Anima Core helm of Zamorak", "ASSEMBLY_ARB", [("Dormant Anima Core helm", 1), ("Crest of Zamorak", 1)]),
    ("Anima Core body of Zamorak", "ASSEMBLY_ARB", [("Dormant Anima Core body", 1), ("Crest of Zamorak", 1)]),
    ("Anima Core legs of Zamorak", "ASSEMBLY_ARB", [("Dormant Anima Core legs", 1), ("Crest of Zamorak", 1)]),
    ("Anima Core helm of Sliske", "ASSEMBLY_ARB", [("Dormant Anima Core helm", 1), ("Crest of Sliske", 1)]),
    ("Anima Core body of Sliske", "ASSEMBLY_ARB", [("Dormant Anima Core body", 1), ("Crest of Sliske", 1)]),
    ("Anima Core legs of Sliske", "ASSEMBLY_ARB", [("Dormant Anima Core legs", 1), ("Crest of Sliske", 1)]),
    # T90 Energy / Scale Armour Crafting
    ("Sirenic mask", "T90_CRAFT", [("Sirenic scale", 14), ("Algarum thread", 1)]),
    ("Sirenic hauberk", "T90_CRAFT", [("Sirenic scale", 42), ("Algarum thread", 3)]),
    ("Sirenic chaps", "T90_CRAFT", [("Sirenic scale", 28), ("Algarum thread", 2)]),
    ("Tectonic mask", "T90_CRAFT", [("Tectonic energy", 14), ("Stone of binding", 1)]),
    ("Tectonic robe top", "T90_CRAFT", [("Tectonic energy", 42), ("Stone of binding", 3)]),
    ("Tectonic robe bottom", "T90_CRAFT", [("Tectonic energy", 28), ("Stone of binding", 2)]),
    ("Malevolent helm", "T90_CRAFT", [("Malevolent energy", 14), ("Reinforcing plate", 1)]),
    ("Malevolent cuirass", "T90_CRAFT", [("Malevolent energy", 42), ("Reinforcing plate", 3)]),
    ("Malevolent greaves", "T90_CRAFT", [("Malevolent energy", 28), ("Reinforcing plate", 2)]),
]

# GE Armour Set Pack & Unpack (1-click at GE Clerk, both directions)
GE_ARMOUR_SETS: List[Tuple[str, List[str]]] = [
    ("Torva armour set", ["Torva full helm", "Torva platebody", "Torva platelegs", "Torva gloves", "Torva boots"]),
    ("Pernix armour set", ["Pernix cowl", "Pernix body", "Pernix chaps", "Pernix gloves", "Pernix boots"]),
    ("Virtus armour set", ["Virtus mask", "Virtus robe top", "Virtus robe legs", "Virtus gloves", "Virtus boots"]),
    ("Masterwork armour set", ["Masterwork helm", "Masterwork platebody", "Masterwork platelegs", "Masterwork gloves", "Masterwork boots"]),
    ("Trimmed masterwork armour set", ["Trimmed masterwork helm", "Trimmed masterwork platebody", "Trimmed masterwork platelegs", "Trimmed masterwork gloves", "Trimmed masterwork boots"]),
    ("Bandos armour set", ["Bandos helmet", "Bandos chestplate", "Bandos tassets", "Bandos boots", "Bandos gloves", "Bandos warshield"]),
    ("Armadyl armour set", ["Armadyl helmet", "Armadyl chestplate", "Armadyl chainskirt", "Armadyl boots", "Armadyl gloves", "Armadyl buckler"]),
    ("Robes of subjugation set", ["Hood of subjugation", "Garb of subjugation", "Gown of subjugation", "Boots of subjugation", "Gloves of subjugation", "Ward of subjugation"]),
    ("Dharok's armour set", ["Dharok's helm", "Dharok's platebody", "Dharok's platelegs", "Dharok's greataxe"]),
    ("Guthan's armour set", ["Guthan's helm", "Guthan's platebody", "Guthan's chainskirt", "Guthan's warspear"]),
    ("Ahrim's armour set", ["Ahrim's hood", "Ahrim's robe top", "Ahrim's robe skirt", "Ahrim's staff"]),
    ("Karil's armour set", ["Karil's coif", "Karil's top", "Karil's skirt", "Karil's pistol crossbow"]),
    ("Torag's armour set", ["Torag's helm", "Torag's platebody", "Torag's platelegs", "Torag's hammer"]),
    ("Verac's armour set", ["Verac's helm", "Verac's brassard", "Verac's plateskirt", "Verac's flail"]),
    # v5.3.8: Modern Crafting/Smithing +5 Sets, Apex Hide, Dragon Plate, Infinity & Rock-shell
    ("Starbloom robes set + 5", ["Starbloom hat + 5", "Starbloom robe top + 5", "Starbloom robe bottom + 5", "Starbloom gloves + 5", "Starbloom boots + 5"]),
    ("Primal armour set + 5", ["Primal full helm + 5", "Primal platebody + 5", "Primal platelegs + 5", "Primal kiteshield + 5"]),
    ("Apex hide armour set", ["Apex hide cowl", "Apex hide body", "Apex hide chaps", "Apex hide vambraces", "Apex hide boots"]),
    ("Dragon plate armour set (lg)", ["Dragon full helm", "Dragon platebody", "Dragon platelegs"]),
    ("Infinity robes set", ["Infinity hat", "Infinity top", "Infinity bottoms", "Infinity gloves", "Infinity boots"]),
    ("Rock-shell armour set", ["Rock-shell helm", "Rock-shell plate", "Rock-shell legs", "Rock-shell boots", "Rock-shell gloves"]),
]

# v5.3.4: Patient-hold GWD1 armour sets & Godswords (never chase low undercuts — hold for spike-sell ROI)
GWD1_PATIENT_SETS = {
    "bandos armour set",
    "armadyl armour set",
    "robes of subjugation set",
    "zamorak godsword",
    "armadyl godsword",
    "saradomin godsword",
    "bandos godsword",
}

# v5.3.24: Verified CST Peak Sell-Window Profiles for Regular Flip Holdings (Sets, ZGS, Anima Core)
# peak_hours: list of (start_hr, end_hr) in America/Chicago CST (24h, end exclusive)
# best_days: set of weekday ints (0=Mon .. 6=Sun)
# trough_days: set of weekday ints to avoid selling (e.g. Sat/Sun K'ril/GWD2 supply dumps)
# trough_hours: list of (start_hr, end_hr) CST to avoid dumping
PEAK_SELL_PROFILES: Dict[str, Dict[str, Any]] = {
    "bandos armour set": {
        "peak_hours": [(18, 24)],
        "best_days": {2, 5, 6},
        "trough_days": set(),
        "trough_hours": [(6, 9)],
        "label": "9PM–12AM CST (Wed/Sat/Sun)",
    },
    "armadyl armour set": {
        "peak_hours": [(15, 21)],
        "best_days": {4, 5, 6},
        "trough_days": set(),
        "trough_hours": [(6, 9)],
        "label": "3PM–9PM CST (Sat–Sun)",
    },
    "robes of subjugation set": {
        "peak_hours": [(21, 24), (0, 3)],
        "best_days": {0, 1, 6},
        "trough_days": set(),
        "trough_hours": [(6, 9)],
        "label": "9PM–3AM CST (Sun–Tue)",
    },
    "torva armour set": {
        "peak_hours": [(12, 18)],
        "best_days": {3, 4, 5},
        "trough_days": set(),
        "trough_hours": [(6, 9)],
        "label": "3PM–6PM CST (Thu–Sat)",
    },
    "pernix armour set": {
        "peak_hours": [(12, 18)],
        "best_days": {4, 5},
        "trough_days": set(),
        "trough_hours": [(6, 9)],
        "label": "3PM–6PM CST (Fri–Sat)",
    },
    "virtus armour set": {
        "peak_hours": [(18, 24)],
        "best_days": {4, 5},
        "trough_days": set(),
        "trough_hours": [(6, 9)],
        "label": "9PM–12AM CST (Fri–Sat)",
    },
    "zamorak godsword": {
        "peak_hours": [(9, 15), (21, 24), (0, 3)],
        "best_days": {0, 1, 2, 3},
        "trough_days": {5, 6},
        "trough_hours": [(6, 9)],
        "label": "9AM–3PM & 9PM–3AM CST (Mon–Thu; avoid Sat/Sun)",
    },
    "armadyl godsword": {
        "peak_hours": [(9, 15), (21, 24), (0, 3)],
        "best_days": {0, 1, 2, 3},
        "trough_days": {5, 6},
        "trough_hours": [(6, 9)],
        "label": "9AM–3PM & 9PM–3AM CST (Mon–Thu)",
    },
    "saradomin godsword": {
        "peak_hours": [(9, 15), (21, 24), (0, 3)],
        "best_days": {0, 1, 2, 3},
        "trough_days": {5, 6},
        "trough_hours": [(6, 9)],
        "label": "9AM–3PM & 9PM–3AM CST (Mon–Thu)",
    },
    "bandos godsword": {
        "peak_hours": [(9, 15), (21, 24), (0, 3)],
        "best_days": {0, 1, 2, 3},
        "trough_days": {5, 6},
        "trough_hours": [(6, 9)],
        "label": "9AM–3PM & 9PM–3AM CST (Mon–Thu)",
    },
    "anima core body of zamorak": {
        "peak_hours": [(12, 24)],
        "best_days": {6, 4, 1},
        "trough_days": {5},
        "trough_hours": [(6, 12)],
        "label": "12PM–12AM CST (Sun/Fri/Tue; avoid Sat)",
    },
    "anima core body of seren": {
        "peak_hours": [(9, 15)],
        "best_days": {1, 2, 3},
        "trough_days": {4, 6},
        "trough_hours": [(15, 21)],
        "label": "9AM–3PM CST (Tue–Thu)",
    },
    "anima core body of zaros": {
        "peak_hours": [(9, 15), (21, 24)],
        "best_days": {0, 1, 4},
        "trough_days": {5},
        "trough_hours": [(6, 9)],
        "label": "9AM–3PM & 9PM–12AM CST (Mon–Tue)",
    },
    "anima core body of sliske": {
        "peak_hours": [(18, 24)],
        "best_days": {0, 1, 3},
        "trough_days": {5},
        "trough_hours": [(9, 12)],
        "label": "9PM–12AM CST (Tue/Thu)",
    },
}
GWD1_SET_PIECES: Dict[str, List[Tuple[str, str]]] = {
    "Armadyl armour set": [
        ("Helm", "Armadyl helmet"),
        ("Chest", "Armadyl chestplate"),
        ("Skirt", "Armadyl chainskirt"),
        ("Boots", "Armadyl boots"),
        ("Gloves", "Armadyl gloves"),
        ("Buckler", "Armadyl buckler"),
    ],
    "Bandos armour set": [
        ("Helm", "Bandos helmet"),
        ("Chest", "Bandos chestplate"),
        ("Tassets", "Bandos tassets"),
        ("Boots", "Bandos boots"),
        ("Gloves", "Bandos gloves"),
        ("Shield", "Bandos warshield"),
    ],
    "Robes of subjugation set": [
        ("Hood", "Hood of subjugation"),
        ("Garb", "Garb of subjugation"),
        ("Gown", "Gown of subjugation"),
        ("Boots", "Boots of subjugation"),
        ("Gloves", "Gloves of subjugation"),
        ("Ward", "Ward of subjugation"),
    ],
}


# Verified Fortunate-component Clue scroll items (for live Alchemical Onyx/Hydrix crafting cost)
FORTUNATE_CLUE_ITEMS: List[str] = [
    "Rune platebody (g)", "Rune platebody (t)", "Rune platelegs (g)", "Rune platelegs (t)",
    "Rune full helm (g)", "Rune full helm (t)", "Rune kiteshield (g)", "Rune kiteshield (t)",
    "Zamorak platebody", "Saradomin platebody", "Guthix platebody", "Armadyl platebody",
    "Bandos platebody", "Ancient platebody", "Black dragonhide body (g)", "Black dragonhide body (t)",
    "Magic comp bow", "Yew comp bow", "Willow comp bow", "Amulet of glory (t)",
    "Amulet of fury (t)", "Robin Hood hat", "Ranger boots",
]

# Verified Rumbling-component Drygore sources (5 Rumbling comps per Drygore)
RUMBLING_DRYGORE_ITEMS: List[str] = [
    "Drygore mace", "Off-hand drygore mace", "Drygore longsword", "Off-hand drygore longsword",
    "Drygore rapier", "Off-hand drygore rapier",
]

# Exact RS3 Divine Charge energy counts per 1 Divine charge (+20 simple parts ~3k gp)
DIVINE_CHARGE_ENERGIES: List[Tuple[str, int]] = [
    ("Incandescent energy", 225),
    ("Luminous energy", 350),
    ("Radiant energy", 400),
    ("Brilliant energy", 450),
    ("Elder energy", 500),
    ("Lustrous energy", 550),
    ("Vibrant energy", 650),
]

# Herblore 99 Cape 1-tick Unfinished (unf) potion conversions: (grimy_name, clean_name, unf_name)
HERB_UNF_RECIPES: List[Tuple[str, str, str]] = [
    ("Grimy dwarf weed", "Clean dwarf weed", "Dwarf weed potion (unf)"),
    ("Grimy lantadyme", "Clean lantadyme", "Lantadyme potion (unf)"),
    ("Grimy torstol", "Clean torstol", "Torstol potion (unf)"),
    ("Grimy fellstalk", "Clean fellstalk", "Fellstalk potion (unf)"),
    ("Grimy bloodweed", "Clean bloodweed", "Bloodweed potion (unf)"),
    ("Grimy arbuck", "Clean arbuck", "Arbuck potion (unf)"),
    ("Grimy spirit weed", "Clean spirit weed", "Spirit weed potion (unf)"),
    ("Grimy snapdragon", "Clean snapdragon", "Snapdragon potion (unf)"),
    ("Grimy toadflax", "Clean toadflax", "Toadflax potion (unf)"),
    ("Grimy kwuarm", "Clean kwuarm", "Kwuarm potion (unf)"),
    ("Grimy cadantine", "Clean cadantine", "Cadantine potion (unf)"),
    ("Grimy avantoe", "Clean avantoe", "Avantoe potion (unf)"),
    ("Grimy irit", "Clean irit", "Irit potion (unf)"),
    ("Grimy ranarr", "Clean ranarr", "Ranarr potion (unf)"),
]

# v5.3.8: Active-Effort Potion Crafting (1-click bank preset at Portable Well; priced conservatively 1:1 without Well/Cleansing procs)
# Tuple: (output_name, output_qty_per_batch, [(component_name, qty_per_batch), ...], note)
# Standard 3-dose potions are priced as 4x (3)-dose -> 3x (4)-dose (1-click Bob Barter decant for max liquidity).
POTION_CRAFT_RECIPES: List[Tuple[str, int, List[Tuple[str, int]], str]] = [
    ("Vulnerability bomb", 1, [("Bomb vial", 1), ("Primal extract", 1), ("Clean dwarf weed", 1), ("Bottled dinosaur roar", 2), ("Soul rune", 5), ("Chaos rune", 3)], "Base recipe (107+ Herb uses half roar/fewer runes = extra upside)"),
    ("Super restore (4)", 3, [("Snapdragon potion (unf)", 4), ("Red spiders' eggs", 4)], "Mix 4x (3) -> Bob Barter decant to 3x (4)"),
    ("Saradomin brew (4)", 3, [("Toadflax potion (unf)", 4), ("Crushed nest", 4)], "Mix 4x (3) -> Bob Barter decant to 3x (4)"),
    ("Super necromancy (4)", 3, [("Spirit weed potion (unf)", 4), ("Congealed blood", 20)], "Mix 4x (3) -> Bob Barter decant to 3x (4)"),
    ("Aggression potion (4)", 3, [("Bloodweed potion (unf)", 4), ("Searing ashes", 4)], "Mix 4x (3) -> Bob Barter decant to 3x (4)"),
    ("Super magic potion (4)", 3, [("Lantadyme potion (unf)", 4), ("Potato cactus", 4)], "Mix 4x (3) -> Bob Barter decant to 3x (4)"),
    ("Super ranging potion (4)", 3, [("Dwarf weed potion (unf)", 4), ("Wine of Zamorak", 4)], "Mix 4x (3) -> Bob Barter decant to 3x (4)"),
    ("Super strength (4)", 3, [("Kwuarm potion (unf)", 4), ("Limpwurt root", 4)], "Mix 4x (3) -> Bob Barter decant to 3x (4)"),
    ("Super defence (4)", 3, [("Cadantine potion (unf)", 4), ("White berries", 4)], "Mix 4x (3) -> Bob Barter decant to 3x (4)"),
    ("Super attack (4)", 3, [("Irit potion (unf)", 4), ("Eye of newt", 4)], "Mix 4x (3) -> Bob Barter decant to 3x (4)"),
    ("Prayer potion (4)", 3, [("Ranarr potion (unf)", 4), ("Snape grass", 4)], "Mix 4x (3) -> Bob Barter decant to 3x (4)"),
    ("Prayer renewal (4)", 3, [("Fellstalk potion (unf)", 4), ("Morchella mushroom", 4)], "Mix 4x (3) -> Bob Barter decant to 3x (4)"),
]

# v5.3.8: Zero-Charm Obelisk Pouch/Contract -> Scroll Conversion (1-click at Summoning obelisk; +20% free scrolls during Amlodd VoS!)
# Tuple: (input_pouch_name, output_scroll_name, scrolls_per_pouch)
SCROLL_CONVERT_RECIPES: List[Tuple[str, str, int]] = [
    ("Binding contract (ripper demon)", "Ripper Demon scroll (Death From Above)", 20),
    ("Binding contract (blood reaver)", "Blood Reaver scroll (Blood Siphon)", 20),
    ("Binding contract (kal'gerion demon)", "Kal'gerion demon scroll (Crit-i-Kal)", 20),
    ("Pack yak pouch", "Pack Yak scroll (Winter Storage)", 10),
    ("Steel titan pouch", "Steel Titan scroll (Steel of Legends)", 10),
    ("Unicorn stallion pouch", "Unicorn Stallion scroll (Healing Aura)", 10),
]

# v5.3.8: Summoning Pouch & Blank Binding Contract Crafting (monetizes banked charms at Taverley/Prifddinas obelisk)
# Tuple: (output_pouch_name, charm_label, [(component_name, qty), ...])
POUCH_CRAFT_RECIPES: List[Tuple[str, str, List[Tuple[str, int]]]] = [
    ("Binding contract", "Blue charm", [("Pouch", 1), ("Spirit shards", 200), ("Blood of Orcus", 2), ("Hellfire metal", 2)]),
    ("Pack yak pouch", "Crimson charm", [("Pouch", 1), ("Spirit shards", 211), ("Yak-hide", 1)]),
    ("Steel titan pouch", "Crimson charm", [("Pouch", 1), ("Spirit shards", 178), ("Steel platebody", 1)]),
    ("Geyser titan pouch", "Blue charm", [("Pouch", 1), ("Spirit shards", 222), ("Water talisman", 1)]),
    ("Unicorn stallion pouch", "Green charm", [("Pouch", 1), ("Spirit shards", 140), ("Unicorn horn", 1)]),
]

# All-dose potion & flask decant roster (vials 1/2/3->4, partial flasks 1-5->6, vials+flask->6)
DECANT_POTIONS: List[str] = [
    "Aggression potion",
    "Weapon poison+++",
    "Super necromancy",
    "Super magic potion",
    "Super strength",
    "Super attack",
    "Super defence",
    "Super ranging potion",
    "Saradomin brew",
    "Super Saradomin brew",
    "Super Guthix brew",
    "Super restore",
    "Prayer potion",
    "Prayer renewal",
    "Spiritual prayer",
    "Super antifire",
    "Antifire",
    "Extreme necromancy",
    "Super adrenaline",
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


def rs3_bond_convert_fee(buy_price: int, item_id: int = 0) -> int:
    """GE-bought Bonds become untradeable; converting back to tradeable to resell costs 10% of GE price."""
    if item_id == BOND_ITEM_ID and buy_price > 0:
        return int(math.floor(buy_price * 0.10))
    return 0


def rs3_net_per_item(buy_price: int, sell_price: int, item_id: int = 0) -> int:
    return sell_price - rs3_ge_tax(sell_price, item_id) - buy_price - rs3_bond_convert_fee(buy_price, item_id)


def rs3_net_roi(buy_price: int, sell_price: int, item_id: int = 0) -> float:
    eff_cost = buy_price + rs3_bond_convert_fee(buy_price, item_id)
    if eff_cost <= 0:
        return 0.0
    return rs3_net_per_item(buy_price, sell_price, item_id) / float(eff_cost)


def rs3_breakeven_sell(buy_price: int, item_id: int = 0) -> int:
    if item_id == BOND_ITEM_ID:
        return buy_price + rs3_bond_convert_fee(buy_price, item_id)
    if buy_price < 50:
        return buy_price
    est = int(math.ceil(buy_price / 0.98))
    while est - rs3_ge_tax(est, item_id) < buy_price:
        est += 1
    return est




# =============================================================================
# v4.0 HELPERS: BUY-LIMIT HEADROOM, RANGE POSITION, FLIP SCORE, VOL/LIM, AGE
# =============================================================================
def effective_buy_limit(limit: int) -> int:
    """Reserve 2 units of buy-limit headroom on limit >= 10 for in-game price checks."""
    lim = max(1, int(limit or 1))
    return max(1, lim - 2) if lim >= 10 else lim


def realistic_bulk_qty_cap(
    limit_4h: int,
    daily_vol: float,
    h1_row: Optional[Dict[str, Any]],
    unit_price: int,
    vol_cap_pct: float = 0.25,
    max_fill_hours: float = 4.0,
) -> Tuple[int, float]:
    """
    v5.3.0 Realistic Fill-Time & 1h-Liquidity Qty Cap.
    Prevents recommending 5k-10k bulk stacks on items whose live 1h volume is tiny
    (e.g., Jade: 21k/d historical vol but only ~200/hr live, 4 buys/hr).
    Returns (max_fillable_qty, est_fill_hours).
    - High-ticket / low-limit items (price >= 10M or limit_4h <= 25): keep daily-volume cap
      so legitimate overnight dips/rares aren't blocked by a quiet 1h bucket.
    - Bulk / stackable items (price < 10M and limit_4h > 25): require TWO-SIDED 1h liquidity
      and cap qty to what realistically fills within `max_fill_hours` at `vol_cap_pct` queue share
      of the thinner 1h side: `min(limit_4h, int(daily_vol * vol_cap_pct), int(thin_1h * max_fill_hours * vol_cap_pct))`.
    """
    lim = max(1, int(limit_4h or 1))
    dcap = max(1, int(float(daily_vol or 0) * vol_cap_pct)) if (daily_vol and daily_vol > 0) else lim
    if unit_price >= 10_000_000 or lim <= 25:
        qty = max(1, min(lim, dcap))
        hourly_est = max(0.1, float(daily_vol or 1) / 24.0)
        return qty, round(min(24.0, qty / max(0.1, hourly_est * vol_cap_pct)), 1)

    hr = h1_row if isinstance(h1_row, dict) else {}
    v_lo = int(hr.get("lowPriceVolume") or 0)
    v_hi = int(hr.get("highPriceVolume") or 0)
    v_1h = v_lo + v_hi
    if v_lo <= 0 or v_hi <= 0 or v_1h < 20:
        return 0, 99.0

    thin_1h = min(v_lo, v_hi)
    # Cap at realistic queue share of thinner side over max_fill_hours (and <= 25% of total 1h vol * max_fill_hours / 2)
    h1_qty_cap = int(thin_1h * max_fill_hours * vol_cap_pct)
    if h1_qty_cap <= 0:
        return 0, 99.0

    qty = min(lim, dcap, h1_qty_cap)
    est_h = max(0.5, qty / max(0.5, thin_1h * vol_cap_pct))
    return qty, round(est_h, 1)


def calc_range_pos_pct(price: float, low_30d: float, high_30d: float) -> Optional[int]:
    """0% = at 30-day low, 100% = at 30-day high."""
    if price <= 0 or low_30d <= 0 or high_30d <= low_30d:
        return None
    pct = (price - low_30d) / float(high_30d - low_30d) * 100.0
    return int(max(0, min(100, round(pct))))


def calc_flip_score(net_gp_4h: float, daily_vol: float, volatility_pct: float, dependability_pct: float = 65.0) -> int:
    """0-99 Volatility-Adjusted Flip Score: balanced across profit (35), liquidity (25), dependability (25), stability (15)."""
    if net_gp_4h <= 0 or daily_vol <= 0:
        return 0
    # Profit component: 1.5M -> ~14, 10M -> ~24, 30M -> ~31, 100M+ -> 35
    gp_pts = min(35.0, max(0.0, (math.log10(max(100_000.0, net_gp_4h)) - 5.0) * 11.5))
    # Liquidity component: 5/d -> ~7, 50/d -> ~14, 500/d -> ~21, 5000+/d -> 25
    vol_pts = min(25.0, max(0.0, math.log10(max(1.0, daily_vol)) * 6.8))
    # Dependability component (0-100% -> 0-25 pts)
    dep_pts = (max(0.0, min(100.0, float(dependability_pct))) / 100.0) * 25.0
    # Volatility stability component (lower volatility = higher stability score, 0-15 pts)
    v = max(0.01, float(volatility_pct or 0.08))
    stab_pts = max(0.0, min(15.0, 15.0 - max(0.0, (v - 0.03)) * 55.0))
    return int(max(1, min(99, round(gp_pts + vol_pts + dep_pts + stab_pts))))


def fmt_limit(limit_4h: int) -> str:
    """Format 4h buy limits cleanly (e.g. 2500 -> '2.5k', 1000 -> '1k', 25000 -> '25k')."""
    lim = max(1, int(limit_4h or 1))
    if lim >= 1_000_000:
        val = lim / 1_000_000.0
        return f"{val:.1f}M".replace(".0M", "M")
    if lim >= 1_000:
        val = lim / 1_000.0
        return f"{val:.1f}k".replace(".0k", "k")
    return str(lim)


def fmt_vol_lim(daily_vol: int, limit_4h: int) -> str:
    """Format 'Vol 12.4k/d | Lim 2.5k | 1.2x lim/d' so user sees all 3 without mental math."""
    lim = max(1, int(limit_4h or 1))
    vol_s = fmt_daily_vol(daily_vol)
    lim_s = fmt_limit(lim)
    if daily_vol > 0:
        ratio = daily_vol / float(lim)
        r_s = f"{ratio:.1f}x" if ratio < 100 else f"{ratio:.0f}x"
    else:
        r_s = "N/A"
    return f"Vol `{vol_s}` | Lim `{lim_s}` | `{r_s} lim/d`"


def fmt_vol_lim_inline(daily_vol: int, limit_4h: int, age_s: str = "") -> str:
    """Pipe-free inline telemetry for ARB/Decant components so '|' Notes splitting never truncates them."""
    lim = max(1, int(limit_4h or 1))
    vol_s = fmt_daily_vol(daily_vol)
    lim_s = fmt_limit(lim)
    if daily_vol > 0:
        ratio = daily_vol / float(lim)
        r_s = f"{ratio:.1f}x" if ratio < 100 else f"{ratio:.0f}x"
    else:
        r_s = "N/A"
    bits = [f"Vol `{vol_s}`", f"Lim `{lim_s}`", f"`{r_s} lim/d`"]
    if age_s:
        bits.append(age_s)
    return " · ".join(bits)


def fmt_price_age(l_row: Dict[str, Any], now_ts: int) -> str:
    """Compact human-readable age of the most recent executed trade."""
    ts = max(int(l_row.get("highTime") or 0), int(l_row.get("lowTime") or 0))
    if ts <= 0:
        return "⏱️ N/A"
    delta = max(0, now_ts - ts)
    if delta < 60:
        return f"⏱️ {delta}s"
    if delta < 3600:
        return f"⏱️ {delta // 60}m"
    if delta < 86400:
        return f"⏱️ {delta / 3600.0:.1f}h"
    return f"⏱️ {delta / 86400.0:.1f}d"


def price_age_seconds(l_row: Dict[str, Any], now_ts: int) -> int:
    ts = max(int(l_row.get("highTime") or 0), int(l_row.get("lowTime") or 0))
    if ts <= 0:
        return 999_999
    return max(0, now_ts - ts)


def classify_horizon(est_fill_h: float, is_thin: bool = False) -> str:
    """Dual-horizon tag: Active (<=4h) vs Overnight (>4h) vs Probe (thin book)."""
    if is_thin:
        return "🧪 PROBE"
    if est_fill_h <= 4.0:
        return "⚡ ACTIVE"
    return "🌙 OVERNIGHT"


def update_vol_history(now_ts: int, h5m: Dict[str, Any], h1: Dict[str, Any]) -> Dict[str, Dict[str, int]]:
    """Persist rolling snapshots of /5m and /1h volumes to estimate 4h/12h/24h/48h/72h windows."""
    hist = load_json(VOL_HISTORY_PATH, {"snapshots": []})
    snaps = hist.get("snapshots", [])
    # Keep at most 72h of hourly buckets (deduplicated to 1 snapshot per ~55 min)
    cutoff = now_ts - 72 * 3600
    snaps = [s for s in snaps if int(s.get("ts", 0)) >= cutoff]
    if not snaps or (now_ts - int(snaps[-1].get("ts", 0))) >= 3300:
        compact_1h: Dict[str, int] = {}
        for iid_s, row in h1.items():
            v = int(row.get("highPriceVolume") or 0) + int(row.get("lowPriceVolume") or 0)
            if v > 0:
                compact_1h[iid_s] = v
        snaps.append({"ts": now_ts, "v1h": compact_1h})
        save_json(VOL_HISTORY_PATH, {"snapshots": snaps[-75:]})

    # Aggregate rolling windows for fast lookup
    agg: Dict[str, Dict[str, int]] = {}
    for iid_s, row in h5m.items():
        v5 = int(row.get("highPriceVolume") or 0) + int(row.get("lowPriceVolume") or 0)
        if v5 > 0:
            agg.setdefault(iid_s, {})["5m"] = v5
    for iid_s, row in h1.items():
        v1 = int(row.get("highPriceVolume") or 0) + int(row.get("lowPriceVolume") or 0)
        if v1 > 0:
            agg.setdefault(iid_s, {})["1h"] = v1
    for win_h, label in ((4, "4h"), (12, "12h"), (24, "24h"), (48, "48h"), (72, "72h")):
        w_cut = now_ts - win_h * 3600
        for s in snaps:
            if int(s.get("ts", 0)) >= w_cut:
                for iid_s, v in s.get("v1h", {}).items():
                    d = agg.setdefault(iid_s, {})
                    d[label] = d.get(label, 0) + int(v)
    return agg


def update_self_grade_ledger(
    now_ts: int,
    now_str: str,
    recommendations: List[Dict[str, Any]],
    latest: Dict[str, Any],
    h1: Dict[str, Any],
) -> Dict[str, Dict[str, int]]:
    """
    Gielinor Gains + osrs-flipwatch 6-hour automated pessimistic self-grader.
    Snapshots recommendations every ~2h, then grades them 6h later against actual trades:
    pessimistic fill requires market low <= buy_target AND subsequent high >= sell_target (or net > 0).
    Returns per-item {item_id_str: {"wins": W, "total": N}}.
    """
    ledger = load_json(SELF_GRADE_PATH, {"last_snap_ts": 0, "pending": [], "history": {}})
    pending: List[Dict[str, Any]] = ledger.get("pending", [])
    history: Dict[str, List[int]] = ledger.get("history", {})

    # 1. Update running min_low / max_high observed on pending items & grade items >= 6h old
    still_pending: List[Dict[str, Any]] = []
    for p in pending:
        sk = str(p.get("id", ""))
        l_row = latest.get(sk, {})
        h_row = h1.get(sk, {})
        obs_lo = [x for x in (int(l_row.get("low") or 0), int(h_row.get("avgLowPrice") or 0)) if x > 0]
        obs_hi = [x for x in (int(l_row.get("high") or 0), int(h_row.get("avgHighPrice") or 0)) if x > 0]
        if obs_lo:
            cur_min = min(obs_lo)
            p["min_low"] = cur_min if not p.get("min_low") else min(int(p["min_low"]), cur_min)
        if obs_hi:
            cur_max = max(obs_hi)
            p["max_high"] = cur_max if not p.get("max_high") else max(int(p["max_high"]), cur_max)

        age_s = now_ts - int(p.get("ts", now_ts))
        if age_s >= 21600:  # 6 hours elapsed -> pessimistic grade
            buy_t = int(p.get("buy", 0))
            sell_t = int(p.get("sell", 0))
            m_lo = int(p.get("min_low", 0))
            m_hi = int(p.get("max_high", 0))
            # Pessimistic fill: market had to trade at or below buy_t AND at or above sell_t
            filled_buy = (m_lo > 0 and m_lo <= buy_t)
            filled_sell = (m_hi > 0 and m_hi >= sell_t)
            win = 1 if (filled_buy and filled_sell) else 0
            arr = history.setdefault(sk, [])
            arr.append(win)
            history[sk] = arr[-10:]  # Keep last 10 checks
        elif age_s < 86400:
            still_pending.append(p)

    # 2. Snapshot new recommendations every 2 hours
    if now_ts - int(ledger.get("last_snap_ts", 0)) >= 7200 and recommendations:
        for rec in recommendations[:40]:
            sk = str(rec.get("id", ""))
            if not sk or int(rec.get("buy", 0)) <= 0 or int(rec.get("sell", 0)) <= 0:
                continue
            still_pending.append({
                "id": sk,
                "name": rec.get("name", ""),
                "buy": int(rec["buy"]),
                "sell": int(rec["sell"]),
                "ts": now_ts,
                "min_low": 0,
                "max_high": 0,
            })
        ledger["last_snap_ts"] = now_ts

    ledger["pending"] = still_pending[-400:]
    ledger["history"] = history
    save_json(SELF_GRADE_PATH, ledger)

    summary: Dict[str, Dict[str, int]] = {}
    for sk, arr in history.items():
        if arr:
            summary[sk] = {"wins": sum(arr), "total": len(arr)}
    return summary


def update_thin_book_tracker(
    now_ts: int,
    now_str: str,
    mapping: Dict[int, Dict[str, Any]],
    latest: Dict[str, Any],
    h1: Dict[str, Any],
    volumes: Dict[str, int],
) -> int:
    """
    Track >2.0x IB/IS 'merch war' spreads and check 4h / 12h / 24h later whether trades actually cleared near IB.
    Writes thin_book_tracker.csv and returns count of active tracked traps.
    """
    state = load_json(THIN_BOOK_STATE_PATH, {"items": []})
    tracked: List[Dict[str, Any]] = state.get("items", [])
    existing_keys = {(str(x.get("id")), int(x.get("ts", 0)) // 14400) for x in tracked}

    # Evaluate existing tracked traps at 4h / 12h / 24h
    for tr in tracked:
        sk = str(tr.get("id", ""))
        l_row = latest.get(sk, {})
        h_row = h1.get(sk, {})
        cur_hi = int(l_row.get("high") or 0)
        cur_lo = int(l_row.get("low") or 0)
        h_hi_vol = int(h_row.get("highPriceVolume") or 0)
        age_h = (now_ts - int(tr.get("ts", now_ts))) / 3600.0
        init_ib = int(tr.get("init_ib", 0))
        cleared = (cur_hi >= int(init_ib * 0.90) and h_hi_vol > 0)
        if age_h >= 4.0 and not tr.get("check_4h"):
            tr["check_4h"] = f"{'CLEARED' if cleared else 'NO_FILL'} (IB {cur_hi:,} / IS {cur_lo:,})"
        if age_h >= 12.0 and not tr.get("check_12h"):
            tr["check_12h"] = f"{'CLEARED' if cleared else 'NO_FILL'} (IB {cur_hi:,} / IS {cur_lo:,})"
        if age_h >= 24.0 and not tr.get("check_24h"):
            tr["check_24h"] = f"{'CLEARED' if cleared else 'NO_FILL'} (IB {cur_hi:,} / IS {cur_lo:,})"

    # Discover new >2.0x IB/IS spreads ranked by liquidity * GP potential (filter out low-vol junk)
    bucket_4h = now_ts // 14400
    new_cands: List[Tuple[float, Dict[str, Any]]] = []
    for iid, info in mapping.items():
        if iid == BOND_ITEM_ID:
            continue
        sk = str(iid)
        l_row = latest.get(sk, {})
        lo = int(l_row.get("low") or 0)
        hi = int(l_row.get("high") or 0)
        if lo < 500 or hi <= lo * 2.0 or hi > lo * 30.0 or price_age_seconds(l_row, now_ts) > 7200:
            continue
        dvol = resolve_daily_vol(iid, volumes, None, h1)
        if dvol < 20:
            continue
        lim = int(info.get("limit") or 10)
        pot_gp = rs3_net_per_item(lo, hi, iid) * effective_buy_limit(lim)
        if pot_gp < 5_000_000:
            continue
        if (sk, bucket_4h) not in existing_keys:
            new_cands.append((
                pot_gp * math.log10(max(10.0, float(dvol))),
                {
                    "ts": now_ts,
                    "time_utc": now_str,
                    "id": iid,
                    "name": info.get("name", ""),
                    "init_is": lo,
                    "init_ib": hi,
                    "ratio": round(hi / float(lo), 2),
                    "daily_vol": dvol,
                    "check_4h": "",
                    "check_12h": "",
                    "check_24h": "",
                },
            ))
    new_cands.sort(key=lambda x: -x[0])
    for _, rec in new_cands[:30]:
        tracked.append(rec)
        existing_keys.add((str(rec["id"]), bucket_4h))

    tracked = tracked[-150:]
    save_json(THIN_BOOK_STATE_PATH, {"items": tracked})

    rows = [
        [
            t.get("time_utc", ""), t.get("name", ""), t.get("init_is", 0), t.get("init_ib", 0),
            f"{t.get('ratio', 0):.2f}x", t.get("daily_vol", 0),
            t.get("check_4h", ""), t.get("check_12h", ""), t.get("check_24h", ""),
        ]
        for t in reversed(tracked)
    ]
    write_csv(
        THIN_BOOK_CSV,
        ["Detected_UTC", "Item_Name", "Init_IS", "Init_IB", "IB_IS_Ratio", "Daily_Vol", "Check_4h", "Check_12h", "Check_24h"],
        rows,
    )
    return len(tracked)


def upsert_live_board_embed(
    webhook_url: str,
    title: str,
    description: str,
    fields: List[Dict[str, Any]],
    footer_text: str,
    color: int = 0x2ECC71,
    existing_msg_id: Optional[str] = None,
) -> Optional[str]:
    """
    Edit-in-place pinned live board embed via Discord Webhook PATCH /messages/{id}.
    Falls back to POST ?wait=true if no message_id exists or message was deleted (404).
    Enforces Discord's 1024 char/field and 6000 total char limits safely.
    """
    if not webhook_url:
        return existing_msg_id

    safe_fields: List[Dict[str, Any]] = []
    total_chars = len(title) + len(description) + len(footer_text)
    # Always reserve space for '🧪 TOP DECANTS' and '📖 How to Read' so ARBs never crowd them out
    reserved_tail: List[Dict[str, Any]] = []
    body_flds: List[Dict[str, Any]] = []
    for _f in fields:
        _fnm = str(_f.get("name", ""))
        if ("TOP DECANTS" in _fnm) or ("How to Read" in _fnm):
            reserved_tail.append(_f)
        else:
            body_flds.append(_f)
    tail_budget = sum(
        len(str(rf.get("name", ""))[:256]) + min(len(str(rf.get("value", ""))), 1020)
        for rf in reserved_tail
    )

    for fld in body_flds[:22]:
        nm = str(fld.get("name", ""))[:256]
        val = str(fld.get("value", ""))
        if len(val) > 1020:
            val = val[:1017] + "..."
        if not val.strip():
            val = "—"
        if total_chars + len(nm) + len(val) + tail_budget > 5880:
            continue
        safe_fields.append({"name": nm, "value": val, "inline": bool(fld.get("inline", False))})
        total_chars += len(nm) + len(val)

    for rf in reserved_tail:
        rnm = str(rf.get("name", ""))[:256]
        rval = str(rf.get("value", ""))
        if len(rval) > 1020:
            rval = rval[:1017] + "..."
        if not rval.strip():
            rval = "—"
        if total_chars + len(rnm) + len(rval) <= 5950:
            safe_fields.append({"name": rnm, "value": rval, "inline": False})
            total_chars += len(rnm) + len(rval)

    embed = {
        "title": title[:256],
        "description": description[:4096],
        "color": color,
        "fields": safe_fields,
        "footer": {"text": footer_text[:2048]},
    }
    # Sticky Bottom Board: flags=4096 (SUPPRESS_NOTIFICATIONS) so silent reposts never buzz your phone
    payload = json.dumps({"content": "", "flags": 4096, "embeds": [embed]}).encode("utf-8")
    base_url = webhook_url.split("?")[0].rstrip("/")

    # 1. Delete previous live board message so old boards never clutter #general
    if existing_msg_id:
        del_url = f"{base_url}/messages/{existing_msg_id}"
        del_req = urllib.request.Request(
            del_url,
            headers={"User-Agent": USER_AGENT},
            method="DELETE",
        )
        try:
            with urllib.request.urlopen(del_req, timeout=10) as _:
                pass
        except urllib.error.HTTPError as exc:
            if exc.code != 404:
                print(f"[WARN] Discord DELETE previous live board failed ({exc.code}): {exc}")
        except Exception as exc:
            print(f"[WARN] Discord DELETE previous live board error: {exc}")

    # 2. POST fresh silent live board at the very bottom of #general (?wait=true returns new message ID)
    post_url = f"{base_url}?wait=true"
    req = urllib.request.Request(
        post_url,
        data=payload,
        headers={"Content-Type": "application/json", "User-Agent": USER_AGENT},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            body = json.loads(resp.read().decode("utf-8"))
            new_id = str(body.get("id") or "")
            if new_id:
                print(f"[INFO] Reposted sticky bottom live board message id={new_id}.")
                return new_id
    except Exception as exc:
        print(f"[WARN] Discord POST live board failed: {exc}")
    return existing_msg_id


def upsert_watchdog_sticky_embed(
    webhook_url: str,
    title: str,
    description: str,
    fields: List[Dict[str, Any]],
    footer_text: str,
    color: int = 0x2ECC71,
    existing_msg_id: Optional[str] = None,
    replace_message: bool = False,
) -> Optional[str]:
    """Maintain strictly 1 self-replacing Watchdog Discord embed (silent flags=4096, zero spam).
    - When replace_message=True (slot actions changed): DELETE old message and POST 1 fresh card at the bottom.
    - When replace_message=False (unchanged heartbeat): PATCH existing message silently in place.
    """
    if not webhook_url:
        return existing_msg_id
    base_url = webhook_url.split("?")[0].rstrip("/")
    embed_obj: Dict[str, Any] = {
        "title": str(title)[:256],
        "description": str(description)[:4096],
        "color": int(color),
        "fields": [
            {"name": str(f.get("name", ""))[:256], "value": str(f.get("value", ""))[:1024], "inline": False}
            for f in (fields or [])[:25]
        ],
    }
    if footer_text:
        embed_obj["footer"] = {"text": str(footer_text)[:2048]}

    if existing_msg_id and replace_message:
        del_req = urllib.request.Request(
            f"{base_url}/messages/{existing_msg_id}",
            headers={"User-Agent": USER_AGENT},
            method="DELETE",
        )
        try:
            with urllib.request.urlopen(del_req, timeout=15) as resp:
                resp.read()
        except urllib.error.HTTPError as exc:
            if exc.code != 404:
                print(f"[WARN] Watchdog DELETE {existing_msg_id} failed ({exc.code}): {exc}")
        except Exception as exc:
            print(f"[WARN] Watchdog DELETE {existing_msg_id} error: {exc}")
        existing_msg_id = None

    if existing_msg_id:
        patch_payload = json.dumps({"embeds": [embed_obj]}).encode("utf-8")
        patch_req = urllib.request.Request(
            f"{base_url}/messages/{existing_msg_id}",
            data=patch_payload,
            headers={"Content-Type": "application/json", "User-Agent": USER_AGENT},
            method="PATCH",
        )
        try:
            with urllib.request.urlopen(patch_req, timeout=15) as resp:
                resp.read()
            return existing_msg_id
        except urllib.error.HTTPError as exc:
            if exc.code != 404:
                print(f"[WARN] Watchdog PATCH {existing_msg_id} failed ({exc.code}): {exc}")
                return existing_msg_id
            print(f"[INFO] Watchdog sticky message {existing_msg_id} not found (404); posting fresh card.")
        except Exception as exc:
            print(f"[WARN] Watchdog PATCH {existing_msg_id} error: {exc}")
            return existing_msg_id

    post_payload = json.dumps({"embeds": [embed_obj], "flags": 4096}).encode("utf-8")
    post_req = urllib.request.Request(
        f"{base_url}?wait=true",
        data=post_payload,
        headers={"Content-Type": "application/json", "User-Agent": USER_AGENT},
        method="POST",
    )
    try:
        with urllib.request.urlopen(post_req, timeout=15) as resp:
            body = json.loads(resp.read().decode("utf-8", errors="replace"))
            mid = str(body.get("id", "")).strip()
            return mid or existing_msg_id
    except Exception as exc:
        print(f"[WARN] Watchdog POST sticky card failed: {exc}")
        return existing_msg_id


def upsert_live_board_messages(
    webhook_url: str,
    boards: List[Dict[str, Any]],
    existing_msg_ids: Optional[List[str]] = None,
) -> List[str]:
    """Delete previous sticky-bottom board messages and post fresh multi-board silent embeds (flags=4096).
    Each board dict has: title, description, fields, footer_text, color.
    Safely splits any single board >5800 chars across multiple messages so ZERO items or component lines are dropped.
    """
    if not webhook_url or not boards:
        return existing_msg_ids or []
    base_url = webhook_url.split("?")[0].rstrip("/")
    for old_id in (existing_msg_ids or []):
        if not old_id:
            continue
        del_req = urllib.request.Request(
            f"{base_url}/messages/{old_id}",
            headers={"User-Agent": USER_AGENT},
            method="DELETE",
        )
        try:
            with urllib.request.urlopen(del_req, timeout=10) as _:
                pass
        except urllib.error.HTTPError as exc:
            if exc.code != 404:
                print(f"[WARN] Discord DELETE old board {old_id} failed ({exc.code}): {exc}")
        except Exception as exc:
            print(f"[WARN] Discord DELETE old board {old_id} error: {exc}")
        time.sleep(0.15)

    # Expand any board that exceeds Discord's 5800-char embed budget into overflow embeds automatically
    expanded: List[Dict[str, Any]] = []
    for b in boards:
        title = str(b.get("title", ""))[:256]
        desc = str(b.get("description", ""))[:4096]
        ftr = str(b.get("footer_text", ""))[:2048]
        color = int(b.get("color", 0x2ECC71))
        raw_flds = b.get("fields", []) or []
        cur_flds: List[Dict[str, Any]] = []
        cur_chars = len(title) + len(desc) + len(ftr)
        part_num = 1
        for fld in raw_flds:
            nm = str(fld.get("name", ""))[:256]
            val = str(fld.get("value", ""))
            if len(val) > 1020:
                val = val[:1017] + "..."
            if not val.strip():
                val = "—"
            f_len = len(nm) + len(val)
            if cur_flds and (cur_chars + f_len > 5750 or len(cur_flds) >= 24):
                expanded.append({
                    "title": title if part_num == 1 else f"{title} (cont.)",
                    "description": desc if part_num == 1 else "",
                    "color": color,
                    "fields": cur_flds,
                    "footer": {"text": ftr},
                })
                part_num += 1
                cur_flds = []
                cur_chars = len(title) + 10 + len(ftr)
            cur_flds.append({"name": nm, "value": val, "inline": bool(fld.get("inline", False))})
            cur_chars += f_len
        if cur_flds or desc:
            expanded.append({
                "title": title if part_num == 1 else f"{title} (cont.)",
                "description": desc if part_num == 1 else "",
                "color": color,
                "fields": cur_flds,
                "footer": {"text": ftr},
            })

    new_ids: List[str] = []
    post_url = f"{base_url}?wait=true"
    for idx, emb in enumerate(expanded):
        payload = json.dumps({"content": "", "flags": 4096, "embeds": [emb]}).encode("utf-8")
        req = urllib.request.Request(
            post_url,
            data=payload,
            headers={"Content-Type": "application/json", "User-Agent": USER_AGENT},
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=15) as resp:
                body = json.loads(resp.read().decode("utf-8", errors="ignore"))
                if isinstance(body, dict) and body.get("id"):
                    new_ids.append(str(body["id"]))
        except Exception as exc:
            print(f"[WARN] Discord POST sticky board #{idx+1} failed: {exc}")
        if idx < len(expanded) - 1:
            time.sleep(0.35)
    return new_ids


def load_self_grade_blacklist(
    min_samples: int = 3,
    max_wr: float = 0.35,
    half_life_days: float = 14.0,
    now_ts: Optional[int] = None,
) -> Dict[int, Tuple[int, int, float]]:
    """Return {item_id: (wins, total, decayed_wr)} using 14-day exponential decay (backwards-compatible with raw [0,1] lists)."""
    ledger = load_json(SELF_GRADE_PATH, {})
    hist = ledger.get("history", {}) if isinstance(ledger, dict) else {}
    cur_ts = int(now_ts) if now_ts is not None else int(time.time())
    bl: Dict[int, Tuple[int, int, float]] = {}
    for k, outcomes in hist.items():
        if not isinstance(outcomes, list) or len(outcomes) < min_samples:
            continue
        try:
            iid = int(k)
        except Exception:
            continue
        w_wins = 0.0
        w_tot = 0.0
        raw_wins = 0
        raw_tot = 0
        for ent in outcomes:
            if isinstance(ent, dict):
                ok = 1 if int(ent.get("ok", 0)) == 1 else 0
                ets = int(ent.get("ts", cur_ts))
                age_d = max(0.0, (cur_ts - ets) / 86400.0)
                if age_d > 45.0:
                    continue
                wt = 0.5 ** (age_d / max(1.0, half_life_days))
            else:
                ok = 1 if int(ent) == 1 else 0
                wt = 1.0
            raw_wins += ok
            raw_tot += 1
            w_wins += ok * wt
            w_tot += wt
        if raw_tot < min_samples or w_tot <= 0.5:
            continue
        wr = w_wins / w_tot
        if wr < max_wr:
            bl[iid] = (raw_wins, raw_tot, wr)
    return bl


# =============================================================================
# v5.1.0 QUANT MICROSTRUCTURE, REGIME CLASSIFIER & MULTI-HORIZON OUTCOME ENGINE
# =============================================================================

def compute_ofi(h5m_row: Dict[str, Any], h1_row: Dict[str, Any]) -> Tuple[float, float]:
    """Compute 5m and 1h Order-Flow Imbalance: (highVol - lowVol) / (highVol + lowVol) in [-1, +1]."""
    def _ofi(row: Dict[str, Any]) -> float:
        if not isinstance(row, dict):
            return 0.0
        hv = float(row.get("highPriceVolume") or 0)
        lv = float(row.get("lowPriceVolume") or 0)
        tot = hv + lv
        return round((hv - lv) / tot, 3) if tot > 0 else 0.0
    return _ofi(h5m_row), _ofi(h1_row)


def compute_vwap(h5m_row: Dict[str, Any], h1_row: Dict[str, Any]) -> int:
    """Volume-Weighted Average Price across 5m and 1h windows (resistant to 1-unit spikes)."""
    num = 0.0
    den = 0.0
    for row in (h5m_row, h1_row):
        if not isinstance(row, dict):
            continue
        ah = float(row.get("avgHighPrice") or 0)
        hv = float(row.get("highPriceVolume") or 0)
        al = float(row.get("avgLowPrice") or 0)
        lv = float(row.get("lowPriceVolume") or 0)
        if ah > 0 and hv > 0:
            num += ah * hv
            den += hv
        if al > 0 and lv > 0:
            num += al * lv
            den += lv
    return int(round(num / den)) if den > 0 else 0


def is_single_print_spike(l_row: Dict[str, Any], h1_row: Dict[str, Any]) -> bool:
    """Detect thin-book 1-unit instabuy spikes: live IB > 1.08x 1h avgHigh with <=2 hourly high-prints."""
    if not isinstance(l_row, dict) or not isinstance(h1_row, dict):
        return False
    ib = int(l_row.get("high") or 0)
    avg_hi = int(h1_row.get("avgHighPrice") or 0)
    hv = int(h1_row.get("highPriceVolume") or 0)
    if ib > 0 and avg_hi > 0 and hv <= 2 and ib > int(avg_hi * 1.08):
        return True
    return False


def compute_14d_zscore(live_price: int, ts_st: Dict[str, Any], mc_st: Dict[str, Any]) -> Optional[float]:
    """Volatility-normalized Z-score: (live_price - median) / (volatility * median)."""
    med = float(ts_st.get("median") or mc_st.get("median_30d") or 0)
    volat = float(ts_st.get("volatility_pct") or 0.0)
    if live_price <= 0 or med <= 0:
        return None
    std_gp = max(med * max(0.015, volat), 1.0)
    z = (float(live_price) - med) / std_gp
    return round(max(-5.0, min(5.0, z)), 2)


def compute_structural_floor(iid: int, info: Dict[str, Any]) -> Tuple[int, str]:
    """Return hard RS3 structural price floor (High Alch floor - 585 overhead) for asymmetric downside protection."""
    ha = int(info.get("highalch") or 0)
    if ha >= 10_000:
        return max(0, ha - 585), "ALCH_FLOOR"
    return 0, ""


def classify_rs3_sector(name: str, bucket: str = "") -> str:
    """Group RS3 items into market sectors for cross-sectional relative-strength tracking."""
    nl = str(name or "").lower()
    bl = str(bucket or "").upper()
    if "CODEX" in bl or "codex" in nl or "incantation" in nl:
        return "CODEX"
    if "EOF" in bl or "ALCH" in bl or "HYDRIX" in bl or any(k in nl for k in ("hydrix", "onyx", "finality", "souls", "reaper", "brooch", "grace of the elves", "luck of the dwarves", "fortunate")):
        return "EOF_INVENTION"
    if any(k in nl for k in ("potion", "flask", "bomb", "powder", "rune", "arrow", "bolt", "chinchompa", "blubber", "sailfish", "incense", "charge")):
        return "CONSUMABLES"
    if any(k in nl for k in ("partyhat", "santa hat", "h'ween", "halloween", "mask", "dye", "phat", "walk token")):
        return "RARES_CLUES"
    if any(k in nl for k in ("bar", "ore", "log", "plank", "cloth", "hide", "leather", "herb", "seed", "energy", "crate", "chronote", "talisman")):
        return "SKILLING_MATS"
    return "PVM_GEAR"


def fetch_rs3_news_tag(now_utc: dt.datetime, now_ts: int) -> str:
    """Check cached RS3 official news RSS (6h cache) to tag game updates / patch days."""
    cache = load_json(NEWS_CACHE_PATH, {})
    if isinstance(cache, dict) and (now_ts - int(cache.get("ts", 0))) < 21600 and cache.get("tag"):
        return str(cache["tag"])
    tag = "MON_UPDATE" if (now_utc.weekday() == 0 and 9 <= now_utc.hour <= 16) else "NONE"
    try:
        req = urllib.request.Request(RS_NEWS_RSS, headers={"User-Agent": USER_AGENT})
        with urllib.request.urlopen(req, timeout=8) as resp:
            xml_txt = resp.read().decode("utf-8", errors="ignore")
        m_title = re.search(r"<item>.*?<title>(?:<!\[CDATA\[)?(.*?)(?:\]\]>)?</title>.*?<pubDate>(.*?)</pubDate>", xml_txt, flags=re.S)
        if m_title:
            title_s = re.sub(r"\s+", " ", m_title.group(1)).strip()[:55]
            pub_s = m_title.group(2).strip()
            # Tag if published within last 24h
            try:
                from email.utils import parsedate_to_datetime
                pdt = parsedate_to_datetime(pub_s)
                if pdt.tzinfo is None:
                    pdt = pdt.replace(tzinfo=dt.timezone.utc)
                if (now_utc - pdt).total_seconds() <= 86400:
                    tag = f"NEWS: {title_s}"
            except Exception:
                pass
    except Exception:
        pass
    save_json(NEWS_CACHE_PATH, {"ts": now_ts, "tag": tag})
    return tag


def compute_market_regime(
    mapping: Dict[int, Dict[str, Any]],
    latest: Dict[str, Any],
    h1: Dict[str, Any],
    macro_cache: Dict[str, Any],
    fresh_2h_count: int,
) -> Dict[str, Any]:
    """Classify overall GE market weather (Market Breadth + Spread Width + Stale-API Circuit Breaker)."""
    if fresh_2h_count < 150:
        return {
            "regime": "FEED_STALE",
            "feed_stale": True,
            "breadth_below_pct": 0.0,
            "median_spread_pct": 0.0,
            "sample_n": 0,
            "top_sector": "N/A",
            "weak_sector": "N/A",
        }
    mc_items = macro_cache.get("items", {}) if isinstance(macro_cache, dict) else {}
    below_cnt = 0
    tot_cnt = 0
    spreads: List[float] = []
    sector_slopes: Dict[str, List[float]] = {}
    for sk, mrow in mc_items.items():
        if not isinstance(mrow, dict):
            continue
        med30 = float(mrow.get("median_30d") or 0)
        lrow = latest.get(str(sk), {})
        lo = int(lrow.get("low") or 0)
        hi = int(lrow.get("high") or 0)
        if med30 > 0 and lo > 0:
            tot_cnt += 1
            if lo < med30 * 0.99:
                below_cnt += 1
        if lo > 0 and hi > lo:
            sp = (hi - lo) / float(lo)
            if 0.0 < sp < 0.50:
                spreads.append(sp)
        slp = float(mrow.get("slope_30d") or 0.0)
        try:
            nm = str(mapping.get(int(sk), {}).get("name", ""))
        except Exception:
            nm = ""
        if nm and slp != 0.0:
            sec = classify_rs3_sector(nm)
            sector_slopes.setdefault(sec, []).append(slp)

    breadth_pct = round((below_cnt / float(tot_cnt)) * 100.0, 1) if tot_cnt >= 10 else 50.0
    med_sp = round(statistics.median(spreads) * 100.0, 2) if spreads else 0.0
    if breadth_pct >= 65.0:
        regime = "RISK_OFF_DUMP"
    elif breadth_pct <= 35.0:
        regime = "BOUNCE_RECOVERY"
    else:
        regime = "NORMAL_CHOP"

    sec_avgs = {s: (sum(vs) / len(vs)) for s, vs in sector_slopes.items() if len(vs) >= 3}
    top_sec = max(sec_avgs.items(), key=lambda x: x[1])[0] if sec_avgs else "N/A"
    weak_sec = min(sec_avgs.items(), key=lambda x: x[1])[0] if sec_avgs else "N/A"
    return {
        "regime": regime,
        "feed_stale": False,
        "breadth_below_pct": breadth_pct,
        "median_spread_pct": med_sp,
        "sample_n": tot_cnt,
        "top_sector": top_sec,
        "weak_sector": weak_sec,
    }


CALL_OUTCOMES_HEADERS = [
    "Snap_UTC", "CST_Hour", "DOW", "Regime", "News_Tag", "Shadow_Blocked", "Block_Reason",
    "Lane", "Sector", "Item_Name", "Item_ID", "Bid", "Sell_Target", "Vol_Daily",
    "Slope_30d_Pct", "OFI_1h", "ZScore_14d", "Floor_Dist_Pct",
    "Buy_Hit_6h", "Sell_Hit_6h", "Buy_Hit_24h", "Sell_Hit_24h", "Buy_Hit_48h", "Sell_Hit_48h",
    "Max_Drawdown_Pct", "Est_Net_ROI_Pct", "Realized_Sim_GP_SlotHr",
]


def update_call_outcomes(
    now_ts: int,
    now_utc: dt.datetime,
    now_str: str,
    new_snapshots: List[Dict[str, Any]],
    latest: Dict[str, Any],
    h1: Dict[str, Any],
    regime_info: Dict[str, Any],
    news_tag: str,
) -> Dict[str, Any]:
    """Multi-horizon (6h / 24h / 48h) outcome tracker + shadow-grader for blocked calls."""
    state = load_json(OUTCOMES_STATE_PATH, {"last_snap_ts": 0, "pending": []})
    pending: List[Dict[str, Any]] = list(state.get("pending", []))
    graduated_rows: List[List[Any]] = []
    still_pending: List[Dict[str, Any]] = []

    for rec in pending:
        sid = str(rec.get("id", ""))
        lr = latest.get(sid, {})
        hr = h1.get(sid, {})
        cur_lo = int(lr.get("low") or hr.get("avgLowPrice") or 0)
        cur_hi = int(lr.get("high") or hr.get("avgHighPrice") or 0)
        bid = int(rec.get("bid", 0))
        sell_t = int(rec.get("sell", 0))
        age_h = (now_ts - int(rec.get("ts", now_ts))) / 3600.0

        if cur_lo > 0:
            rec["min_low"] = min(int(rec.get("min_low") or cur_lo), cur_lo)
        if cur_hi > 0:
            rec["max_high"] = max(int(rec.get("max_high") or cur_hi), cur_hi)

        # Pessimistic fill checks: buy fills if market traded <= bid; sell fills after buy if market traded >= sell_t
        if cur_lo > 0 and bid > 0 and cur_lo <= bid:
            rec["buy_hit"] = True
            if not rec.get("buy_hit_h"):
                rec["buy_hit_h"] = round(age_h, 2)
        if rec.get("buy_hit") and cur_hi > 0 and sell_t > 0 and cur_hi >= sell_t:
            rec["sell_hit"] = True
            if not rec.get("sell_hit_h"):
                rec["sell_hit_h"] = round(age_h, 2)

        for hz in (6, 24, 48):
            if age_h >= hz and not rec.get(f"chk_{hz}h"):
                rec[f"chk_{hz}h"] = True
                rec[f"buy_{hz}h"] = 1 if rec.get("buy_hit") else 0
                rec[f"sell_{hz}h"] = 1 if rec.get("sell_hit") else 0

        if age_h >= 48.0 or (rec.get("buy_hit") and rec.get("sell_hit") and age_h >= 6.0):
            # Fill any unchecked later horizons with final hit state
            for hz in (6, 24, 48):
                if f"buy_{hz}h" not in rec:
                    rec[f"buy_{hz}h"] = 1 if rec.get("buy_hit") else 0
                    rec[f"sell_{hz}h"] = 1 if rec.get("sell_hit") else 0
            min_l = int(rec.get("min_low") or bid)
            dd_pct = round(((min_l - bid) / float(bid)) * 100.0, 2) if (bid > 0 and min_l > 0) else 0.0
            est_net = int(rec.get("est_net_gp", 0))
            hold_h = max(0.5, float(rec.get("sell_hit_h") or 48.0))
            sim_gp_hr = int(round(est_net / hold_h)) if rec.get("sell_hit") else 0
            graduated_rows.append([
                rec.get("snap_utc", ""), rec.get("cst_hour", ""), rec.get("dow", ""),
                rec.get("regime", ""), rec.get("news_tag", ""),
                "YES" if rec.get("shadow") else "NO", rec.get("block_reason", ""),
                rec.get("lane", ""), rec.get("sector", ""), rec.get("name", ""), rec.get("id", ""),
                bid, sell_t, rec.get("vol", 0), rec.get("slope_30d", 0.0),
                rec.get("ofi_1h", 0.0), rec.get("zscore", ""), rec.get("floor_dist", ""),
                rec.get("buy_6h", 0), rec.get("sell_6h", 0),
                rec.get("buy_24h", 0), rec.get("sell_24h", 0),
                rec.get("buy_48h", 0), rec.get("sell_48h", 0),
                dd_pct, rec.get("roi_pct", 0.0), sim_gp_hr,
            ])
        else:
            still_pending.append(rec)

    # Snapshot new calls every 2 hours (keeps dataset clean and bounded)
    if (now_ts - int(state.get("last_snap_ts", 0))) >= 7200 and new_snapshots:
        try:
            cst_dt = now_utc.astimezone(ZoneInfo("America/Chicago")) if ZoneInfo else (now_utc - dt.timedelta(hours=6))
        except Exception:
            cst_dt = now_utc - dt.timedelta(hours=6)
        cst_h = cst_dt.hour
        dow_s = cst_dt.strftime("%a")
        for sn in new_snapshots[:30]:
            still_pending.append({
                "ts": now_ts,
                "snap_utc": now_str,
                "cst_hour": cst_h,
                "dow": dow_s,
                "regime": regime_info.get("regime", "NORMAL_CHOP"),
                "news_tag": news_tag,
                "shadow": bool(sn.get("shadow", False)),
                "block_reason": str(sn.get("block_reason", "")),
                "lane": str(sn.get("lane", "")),
                "sector": str(sn.get("sector", "")),
                "name": str(sn.get("name", "")),
                "id": int(sn.get("id", 0)),
                "bid": int(sn.get("bid", 0)),
                "sell": int(sn.get("sell", 0)),
                "vol": int(sn.get("vol", 0)),
                "slope_30d": round(float(sn.get("slope_30d", 0.0)) * 100.0, 2),
                "ofi_1h": float(sn.get("ofi_1h", 0.0)),
                "zscore": sn.get("zscore", ""),
                "floor_dist": sn.get("floor_dist", ""),
                "est_net_gp": int(sn.get("est_net_gp", 0)),
                "roi_pct": round(float(sn.get("roi_pct", 0.0)) * 100.0, 2),
                "min_low": int(sn.get("bid", 0)),
                "max_high": int(sn.get("bid", 0)),
                "buy_hit": False,
                "sell_hit": False,
            })
        state["last_snap_ts"] = now_ts

    state["pending"] = still_pending[-400:]
    save_json(OUTCOMES_STATE_PATH, state)

    existing_rows: List[List[Any]] = []
    if CALL_OUTCOMES_CSV.exists():
        with CALL_OUTCOMES_CSV.open("r", encoding="utf-8") as f:
            rdr = csv.reader(f)
            next(rdr, None)
            existing_rows = list(rdr)
    if graduated_rows or not CALL_OUTCOMES_CSV.exists():
        merged = (graduated_rows + existing_rows)[:2000]
        write_csv(CALL_OUTCOMES_CSV, CALL_OUTCOMES_HEADERS, merged)
        existing_rows = merged
    return {
        "pending_count": len(state["pending"]),
        "graduated_this_run": len(graduated_rows),
        "total_logged": len(existing_rows),
    }


def build_weekly_learning_digest(now_cst: str, regime_info: Dict[str, Any], bl_count: int) -> str:
    """Build 1 concise Sunday Learning Digest from call_outcomes.csv (7-day window)."""
    if not CALL_OUTCOMES_CSV.exists():
        return ""
    rows: List[Dict[str, str]] = []
    with CALL_OUTCOMES_CSV.open("r", encoding="utf-8") as f:
        rdr = csv.DictReader(f)
        for r in rdr:
            rows.append(r)
    if len(rows) < 5:
        return (
            f"🧠 **Weekly Learning Digest ({now_cst})**\n"
            f"• Collecting baseline multi-horizon outcomes (`{len(rows)}` graduated so far) | Active Blacklist: `{bl_count}` items\n"
            f"• Current Regime: `{regime_info.get('regime')}` (`{regime_info.get('breadth_below_pct')}%` below 30d med)"
        )
    recent = rows[:300]
    active = [r for r in recent if r.get("Shadow_Blocked") != "YES"]
    shadow = [r for r in recent if r.get("Shadow_Blocked") == "YES"]
    lane_stats: Dict[str, List[int]] = {}
    for r in active:
        ln = r.get("Lane") or "OTHER"
        hit = 1 if r.get("Sell_Hit_48h") == "1" else 0
        lane_stats.setdefault(ln, []).append(hit)
    lane_lines = [
        f"`{ln}`: {sum(v)}/{len(v)} ({sum(v)/len(v)*100:.0f}% 48h fill)"
        for ln, v in sorted(lane_stats.items(), key=lambda x: -(sum(x[1])/max(1, len(x[1]))))
    ]
    sh_avoided = sum(1 for r in shadow if r.get("Sell_Hit_48h") == "0")
    sh_pct = (sh_avoided / len(shadow) * 100.0) if shadow else 0.0
    return (
        f"🧠 **Weekly Learning Digest ({now_cst})**\n"
        f"• **Active Calls Graded (48h):** {' | '.join(lane_lines) if lane_lines else 'Calibrating'}\n"
        f"• **Shadow-Blocked Traps Avoided:** `{sh_avoided}/{len(shadow)}` ({sh_pct:.0f}% would have failed) | **14d Blacklist:** `{bl_count}` items\n"
        f"• **Market Weather:** `{regime_info.get('regime')}` | Strongest Sector: `{regime_info.get('top_sector')}` | Weakest: `{regime_info.get('weak_sector')}`"
    )

CST_2H_BLOCKS = [f"{h:02d}-{h+2:02d}" for h in range(0, 24, 2)]


def _cst_2h_block(hour_cst: int) -> str:
    b = (int(hour_cst) // 2) * 2
    return f"{b:02d}-{b+2:02d}"


def rebuild_live_scorecard_and_learning_report(now_str: str) -> Dict[str, Any]:
    """v5.3.5: Rebuild scorecard.csv & learning_report.csv live from call_outcomes.csv.

    Fixes legacy frozen v4.x files that reported 0.0% WR and flagged profitable items as DEMOTED.
    """
    sc_headers = [
        "Updated_UTC", "Item_Name", "Lane", "Sector", "Signals",
        "Buy_Fills_48h", "Sell_Wins_48h", "Fill_Rate_Pct", "Win_Rate_Pct",
        "Avg_Est_ROI_Pct", "Avg_Sim_GP_SlotHr", "Avg_Max_DD_Pct", "Status",
    ]
    lr_headers = [
        "Updated_UTC", "Group_Type", "Bucket", "Signals", "Shadow_Blocked",
        "Buy_Hit_6h_Pct", "Sell_Hit_6h_Pct", "Buy_Hit_24h_Pct", "Sell_Hit_24h_Pct",
        "Buy_Hit_48h_Pct", "Sell_Hit_48h_Pct", "Avg_Est_ROI_Pct",
        "Avg_Sim_GP_SlotHr", "Avg_Max_DD_Pct",
    ]
    if not CALL_OUTCOMES_CSV.exists():
        write_csv(SCORECARD_CSV, sc_headers, [])
        write_csv(LEARNING_REPORT_CSV, lr_headers, [])
        return {"items": 0, "buckets": 0, "shadow_n": 0}

    rows: List[Dict[str, str]] = []
    with CALL_OUTCOMES_CSV.open("r", encoding="utf-8") as f:
        for r in csv.DictReader(f):
            rows.append(r)

    # 1) Item-level scorecard (active non-shadow calls)
    item_buckets: Dict[Tuple[str, str, str], List[Dict[str, str]]] = {}
    for r in rows:
        if r.get("Shadow_Blocked") == "YES":
            continue
        key = (str(r.get("Item_Name") or ""), str(r.get("Lane") or "OTHER"), str(r.get("Sector") or "OTHER"))
        item_buckets.setdefault(key, []).append(r)

    sc_rows: List[List[Any]] = []
    for (nm, ln, sec), grp in item_buckets.items():
        n = len(grp)
        buys = sum(1 for r in grp if r.get("Buy_Hit_48h") == "1")
        wins = sum(1 for r in grp if r.get("Sell_Hit_48h") == "1")
        fill_pct = round(buys / max(1, n) * 100.0, 1)
        wr_pct = round(wins / max(1, buys) * 100.0, 1) if buys > 0 else round(wins / max(1, n) * 100.0, 1)
        avg_roi = round(sum(float(r.get("Est_Net_ROI_Pct") or 0) for r in grp) / max(1, n), 2)
        avg_gphr = round(sum(float(r.get("Realized_Sim_GP_SlotHr") or 0) for r in grp) / max(1, n), 0)
        avg_dd = round(sum(float(r.get("Max_Drawdown_Pct") or 0) for r in grp) / max(1, n), 2)
        if n >= 3 and wr_pct >= 65.0 and avg_gphr > 0:
            status = "PROMOTED"
        elif n >= 3 and buys >= 2 and wr_pct < 35.0:
            status = "DEMOTED"
        else:
            status = "CALIBRATING"
        sc_rows.append([
            now_str, nm, ln, sec, n, buys, wins, fill_pct, wr_pct,
            avg_roi, int(avg_gphr), avg_dd, status,
        ])
    sc_rows.sort(key=lambda x: (x[10], x[8], x[4]), reverse=True)
    write_csv(SCORECARD_CSV, sc_headers, sc_rows)

    # 2) Bucket-level learning report (by Lane, Sector, and Shadow_Blocked)
    def _agg_bucket(gtype: str, bname: str, grp: List[Dict[str, str]], is_sh: str) -> List[Any]:
        n = len(grp)
        b6 = round(sum(1 for r in grp if r.get("Buy_Hit_6h") == "1") / max(1, n) * 100.0, 1)
        s6 = round(sum(1 for r in grp if r.get("Sell_Hit_6h") == "1") / max(1, n) * 100.0, 1)
        b24 = round(sum(1 for r in grp if r.get("Buy_Hit_24h") == "1") / max(1, n) * 100.0, 1)
        s24 = round(sum(1 for r in grp if r.get("Sell_Hit_24h") == "1") / max(1, n) * 100.0, 1)
        b48 = round(sum(1 for r in grp if r.get("Buy_Hit_48h") == "1") / max(1, n) * 100.0, 1)
        s48 = round(sum(1 for r in grp if r.get("Sell_Hit_48h") == "1") / max(1, n) * 100.0, 1)
        aroi = round(sum(float(r.get("Est_Net_ROI_Pct") or 0) for r in grp) / max(1, n), 2)
        agp = int(round(sum(float(r.get("Realized_Sim_GP_SlotHr") or 0) for r in grp) / max(1, n), 0))
        add = round(sum(float(r.get("Max_Drawdown_Pct") or 0) for r in grp) / max(1, n), 2)
        return [now_str, gtype, bname, n, is_sh, b6, s6, b24, s24, b48, s48, aroi, agp, add]

    active_rows = [r for r in rows if r.get("Shadow_Blocked") != "YES"]
    shadow_rows = [r for r in rows if r.get("Shadow_Blocked") == "YES"]
    lr_rows: List[List[Any]] = []

    by_lane: Dict[str, List[Dict[str, str]]] = {}
    by_sec: Dict[str, List[Dict[str, str]]] = {}
    for r in active_rows:
        by_lane.setdefault(str(r.get("Lane") or "OTHER"), []).append(r)
        by_sec.setdefault(str(r.get("Sector") or "OTHER"), []).append(r)

    for ln, grp in sorted(by_lane.items()):
        lr_rows.append(_agg_bucket("LANE", ln, grp, "NO"))
    for sec, grp in sorted(by_sec.items()):
        lr_rows.append(_agg_bucket("SECTOR", sec, grp, "NO"))
    if shadow_rows:
        lr_rows.append(_agg_bucket("SHADOW_AUDIT", "ALL_BLOCKED", shadow_rows, "YES"))
        by_reason: Dict[str, List[Dict[str, str]]] = {}
        for r in shadow_rows:
            rsn = str(r.get("Block_Reason") or "BLOCKED").split("(")[0].strip()
            by_reason.setdefault(rsn, []).append(r)
        for rsn, grp in sorted(by_reason.items()):
            lr_rows.append(_agg_bucket("SHADOW_REASON", rsn, grp, "YES"))

    write_csv(LEARNING_REPORT_CSV, lr_headers, lr_rows)
    return {"items": len(sc_rows), "buckets": len(lr_rows), "shadow_n": len(shadow_rows)}


def update_cst_2h_heatmap(
    now_ts: int,
    now_utc: dt.datetime,
    latest: Dict[str, Any],
    h1: Dict[str, Any],
) -> Dict[str, Any]:
    """v5.3.5: Track 2-hour CST volume & fill-velocity heatmap in data/cst_2h_heatmap.json."""
    _tz_chi = ZoneInfo("America/Chicago") if ZoneInfo is not None else dt.timezone(dt.timedelta(hours=-6))
    cst_now = now_utc.astimezone(_tz_chi)
    curr_blk = _cst_2h_block(cst_now.hour)
    hm = load_json(CST_HEATMAP_PATH, {"blocks": {}})
    blocks: Dict[str, Dict[str, Any]] = hm.setdefault("blocks", {})
    for b in CST_2H_BLOCKS:
        blocks.setdefault(b, {"samples": 0, "avg_fresh_15m": 0.0, "avg_h1_vol": 0.0})

    # Live 15m fresh prints & aggregate 1h volume across RS3 GE
    fresh_15m = 0
    for rec in latest.values():
        if not isinstance(rec, dict):
            continue
        ht = int(rec.get("highTime") or 0)
        lt = int(rec.get("lowTime") or 0)
        if (now_ts - max(ht, lt)) <= 900:
            fresh_15m += 1
    tot_h1_vol = 0
    for rec in h1.values():
        if isinstance(rec, dict):
            tot_h1_vol += int((rec.get("highPriceVolume") or 0) + (rec.get("lowPriceVolume") or 0))

    # Rolling mean update per 2h CST block
    cb = blocks[curr_blk]
    n_prev = int(cb.get("samples", 0))
    n_new = min(n_prev + 1, 200)  # cap smoothing window so regime shifts adapt
    cb["samples"] = n_prev + 1
    cb["avg_fresh_15m"] = round(((float(cb.get("avg_fresh_15m", 0.0)) * (n_new - 1)) + fresh_15m) / n_new, 1)
    cb["avg_h1_vol"] = round(((float(cb.get("avg_h1_vol", 0.0)) * (n_new - 1)) + tot_h1_vol) / n_new, 0)

    # Overlay fill-velocity from call_outcomes.csv by 2h CST block
    fill_map: Dict[str, Dict[str, Any]] = {
        b: {"signals": 0, "buy_6h": 0, "sell_24h": 0, "sell_48h": 0, "gphr_sum": 0.0}
        for b in CST_2H_BLOCKS
    }
    if CALL_OUTCOMES_CSV.exists():
        with CALL_OUTCOMES_CSV.open("r", encoding="utf-8") as f:
            for r in csv.DictReader(f):
                if r.get("Shadow_Blocked") == "YES":
                    continue
                try:
                    blk = _cst_2h_block(int(float(r.get("CST_Hour") or 0)))
                except Exception:
                    continue
                fm = fill_map[blk]
                fm["signals"] += 1
                if r.get("Buy_Hit_6h") == "1":
                    fm["buy_6h"] += 1
                if r.get("Sell_Hit_24h") == "1":
                    fm["sell_24h"] += 1
                if r.get("Sell_Hit_48h") == "1":
                    fm["sell_48h"] += 1
                fm["gphr_sum"] += float(r.get("Realized_Sim_GP_SlotHr") or 0)

    for b in CST_2H_BLOCKS:
        fm = fill_map[b]
        s = fm["signals"]
        blocks[b]["outcome_signals"] = s
        blocks[b]["buy_6h_pct"] = round(fm["buy_6h"] / max(1, s) * 100.0, 1) if s else 0.0
        blocks[b]["sell_24h_pct"] = round(fm["sell_24h"] / max(1, s) * 100.0, 1) if s else 0.0
        blocks[b]["sell_48h_pct"] = round(fm["sell_48h"] / max(1, s) * 100.0, 1) if s else 0.0
        blocks[b]["avg_sim_gp_slot_hr"] = round(fm["gphr_sum"] / max(1, s), 0) if s else 0.0

    # Determine PEAK / NORMAL / SLOW window from fresh_15m activity across observed blocks
    observed = [b for b in CST_2H_BLOCKS if int(blocks[b].get("samples", 0)) > 0]
    if len(observed) >= 4:
        avg_fresh = sum(float(blocks[b]["avg_fresh_15m"]) for b in observed) / len(observed)
        mult = float(blocks[curr_blk]["avg_fresh_15m"]) / max(1.0, avg_fresh)
        if mult >= 1.20:
            badge = "🔥 PEAK WINDOW"
        elif mult <= 0.80:
            badge = "🌙 SLOW WINDOW"
        else:
            badge = "⚖️ NORMAL WINDOW"
        ranked = sorted(observed, key=lambda b: float(blocks[b]["avg_fresh_15m"]), reverse=True)
        peak_blocks = ranked[:3]
        slow_blocks = ranked[-3:]
    else:
        mult = 1.0
        badge = "⏱️ CALIBRATING"
        peak_blocks = []
        slow_blocks = []

    hm["updated_utc"] = now_utc.strftime("%Y-%m-%d %H:%M UTC")
    hm["current_block_2h_cst"] = curr_blk
    hm["current_window_badge"] = badge
    hm["current_activity_mult"] = round(mult, 2)
    hm["peak_blocks_cst"] = peak_blocks
    hm["slow_blocks_cst"] = slow_blocks
    save_json(CST_HEATMAP_PATH, hm)
    return hm



def can_send_push_alert(
    alert_state: Dict[str, Any],
    now_ts: int,
    now_utc: dt.datetime,
    key: str,
    metric_val: float = 0.0,
    cooldown_sec: int = 43200,
    daily_cap: int = 5,
) -> bool:
    """Enforce 12h per-item cooldown (re-ping early ONLY if metric improves >= 5%) and hard max 5 push pings/day."""
    day_key = now_utc.strftime("%Y-%m-%d")
    daily_counts = alert_state.get("push_daily_counts", {})
    if not isinstance(daily_counts, dict):
        daily_counts = {}
    if int(daily_counts.get(day_key, 0)) >= daily_cap:
        return False
    push_items = alert_state.get("push_items", {})
    if not isinstance(push_items, dict):
        push_items = {}
    prev = push_items.get(key)
    if isinstance(prev, dict):
        prev_ts = int(prev.get("ts", 0))
        prev_m = float(prev.get("metric", 0.0))
        if (now_ts - prev_ts) < cooldown_sec:
            if not (metric_val > 0 and prev_m > 0 and metric_val >= prev_m * 1.05):
                return False
    return True


def record_push_alert(
    alert_state: Dict[str, Any],
    now_ts: int,
    now_utc: dt.datetime,
    key: str,
    metric_val: float = 0.0,
) -> None:
    """Record a sent push alert against both the per-item 12h cooldown and the daily 5-ping cap."""
    day_key = now_utc.strftime("%Y-%m-%d")
    daily_counts = alert_state.get("push_daily_counts")
    if not isinstance(daily_counts, dict):
        daily_counts = {}
        alert_state["push_daily_counts"] = daily_counts
    # Prune old days (keep last 7)
    for old_d in sorted(daily_counts.keys())[:-7]:
        daily_counts.pop(old_d, None)
    daily_counts[day_key] = int(daily_counts.get(day_key, 0)) + 1
    push_items = alert_state.get("push_items")
    if not isinstance(push_items, dict):
        push_items = {}
        alert_state["push_items"] = push_items
    push_items[key] = {"ts": now_ts, "metric": float(metric_val)}


def summarize_bank_bags(
    bank_rows: List[Dict[str, str]],
    mapping: Dict[int, Dict[str, Any]],
    latest: Dict[str, Any],
) -> Dict[str, Any]:
    """Summarize total unsold bag count and known cost basis from Bank_Inventory (replaces retired Win-Rate)."""
    n2id = {str(info.get("name", "")).strip().lower(): iid for iid, info in mapping.items() if info.get("name")}
    bag_count = 0
    known_cost_gp = 0
    est_mkt_gp = 0
    by_item_cap: Dict[str, int] = {}
    for row in bank_rows or []:
        elig = str(row.get("Sell_Eligible", "")).strip().upper()
        st = str(row.get("Status", "")).strip().upper()
        nm = str(row.get("Item_Name", "")).strip()
        if elig != "YES" or st == "SOLD" or not nm or nm.startswith("["):
            continue
        qty = int(parse_num(row.get("Qty"), 0))
        if qty <= 0:
            continue
        bag_count += 1
        avg_cost = int(parse_num(row.get("Avg_Cost_GP"), 0))
        sid = n2id.get(nm.lower(), 0)
        l_ib = int(latest.get(str(sid), {}).get("high") or 0) if sid else 0
        if avg_cost > 0:
            known_cost_gp += avg_cost * qty
            by_item_cap[nm] = by_item_cap.get(nm, 0) + (avg_cost * qty)
        elif l_ib > 0:
            by_item_cap[nm] = by_item_cap.get(nm, 0) + (l_ib * qty)
        if l_ib > 0:
            est_mkt_gp += l_ib * qty
    return {
        "bag_count": bag_count,
        "known_cost_gp": known_cost_gp,
        "est_mkt_gp": est_mkt_gp,
        "by_item_cap": by_item_cap,
    }


def format_components_multiline(comp_str: str, indent: str = "  ") -> str:
    """Format a 'Comps IB: ... (Tot X)' string with one component per line showing explicit IB, IS, slow-buy savings, and Vol."""
    raw = str(comp_str or "").strip()
    if not raw:
        return ""
    if raw.startswith("Comps IB:"):
        raw = raw[len("Comps IB:"):].strip()
    tot_part = ""
    if " (Tot " in raw and raw.endswith(")"):
        idx = raw.rfind(" (Tot ")
        tot_part = raw[idx + 2:-1].strip()
        raw = raw[:idx].strip()
    parts = [x.strip() for x in raw.split(" + ") if x.strip()]
    header = f"{indent}↳ **Components (IB {tot_part}):**" if tot_part else f"{indent}↳ **Components (IB):**"
    lines = [header]
    _compact = len(parts) >= 4
    for pt in parts:
        if "@" in pt:
            nm_p, rest = pt.split("@", 1)
            rest = rest.strip()
            if not rest.startswith("IB "):
                rest = f"IB {rest}"
            if _compact:
                # Trim verbose "(save 0 slow)" and "Xx lim/d" tokens so 5-6 piece sets never clip at 1,024 chars
                rest = re.sub(r"\s*\*\(save 0 slow\)\*", "", rest)
                rest = re.sub(r"\s*·\s*`[0-9.,]+x lim/d`", "", rest)
            lines.append(f"{indent}  · `{nm_p.strip()}` — {rest}")
        else:
            lines.append(f"{indent}  · `{pt}`")
    return "\n".join(lines)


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


def _split_discord_chunks(content: str, limit: int = 1900) -> List[str]:
    if len(content) <= limit:
        return [content]
    chunks: List[str] = []
    cur: List[str] = []
    cur_len = 0
    for line in content.splitlines():
        if len(line) > limit:
            line = line[: limit - 3] + "..."
        add_len = len(line) + (1 if cur else 0)
        if cur and cur_len + add_len > limit:
            chunks.append("\n".join(cur))
            cur = [line]
            cur_len = len(line)
        else:
            cur.append(line)
            cur_len += add_len
    if cur:
        chunks.append("\n".join(cur))
    return chunks


def _norm_ge_item_name(name: str) -> str:
    """Normalize GE item/recipe names so '(Pack)'/'(Unpack)' variants match base item names."""
    s = str(name or "").strip().lower()
    for suf in (" (pack)", " (unpack)", " (set)"):
        if s.endswith(suf):
            s = s[: -len(suf)].strip()
    return s


def _parse_utc_ts_loose(raw: str) -> Optional[int]:
    """Parse UTC timestamp strings like '2026-12-28 05:37' or '2026-12-28 5:06 UTC' into epoch seconds."""
    s = str(raw or "").strip().replace("UTC", "").replace("T", " ").rstrip("Z").strip()
    if not s:
        return None
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M"):
        try:
            d = dt.datetime.strptime(s, fmt).replace(tzinfo=dt.timezone.utc)
            return int(d.timestamp())
        except Exception:
            continue
    return None


def _extract_potion_base(name: str) -> str:
    """Normalize a potion/flask/decant ARB label to its canonical base name (e.g. 'super strength') or '' if not a potion."""
    s = str(name or "").strip().lower()
    if not s:
        return ""
    if not (re.search(r"\(\d\)", s) or "flask" in s or "→" in s or "->" in s or "potion" in s):
        return ""
    s = re.sub(r"\[.*?\]", "", s)  # strip [3->4 ARB] tags
    s = re.sub(r"\s*\(mix\s*\+.*?\)", "", s)  # strip (Mix + Well Upside) craft tags
    s = re.sub(r"\s*\(\d\)\s*\+\s*flask\s*(?:→|->)\s*\(\d\)", "", s)
    s = re.sub(r"\s*\(\d\)\s*(?:→|->)\s*\(\d\)", "", s)
    s = re.sub(r"\s*flask\s*\(\d\)", "", s)
    s = re.sub(r"\s*\(\d\)", "", s)
    s = re.sub(r"\s*flask\b", "", s)
    s = re.sub(r"\s*potion\b", "", s)
    s = re.sub(r"\s+", " ", s).strip()
    return s


def update_4h_buy_limit_locks(
    active_offer_rows: List[Dict[str, str]],
    real_trades: List[Dict[str, str]],
    mapping: Dict[int, Dict[str, Any]],
    alert_state: Dict[str, Any],
    now_ts: int,
) -> set:
    """Track rolling 4-hour GE buy limits from My_Active_Offers + Real_Trade_Log and return normalized locked item names."""
    n2lim: Dict[str, int] = {}
    for _iid, _info in mapping.items():
        _nm = _norm_ge_item_name(str(_info.get("name", "")))
        if _nm:
            n2lim[_nm] = int(_info.get("limit") or 0)

    # Known bottleneck component limits for Set Packs / Assembly Arbs
    bottleneck_limits: Dict[str, int] = {
        "robes of subjugation set": 1,
        "armadyl armour set": 1,
        "bandos armour set": 1,
        "anima core body of zaros": 10,
        "anima core helm of zaros": 10,
        "anima core legs of zaros": 10,
        "anima core body of seren": 10,
        "anima core helm of seren": 10,
        "anima core legs of seren": 10,
        "zamorak godsword": 10,
        "armadyl godsword": 10,
        "bandos godsword": 10,
        "saradomin godsword": 10,
        "essence of finality amulet": 2,
        "brooch of the gods": 2,
    }

    events: List[Dict[str, Any]] = list(alert_state.get("buy_limit_events") or [])
    seen_keys: set = set(alert_state.get("buy_limit_seen_keys") or [])

    # Prune events older than 4 hours (14,400s)
    events = [e for e in events if (now_ts - int(e.get("ts", 0))) < 14400]

    # 1. Record active offers with Placed_UTC (or now_ts)
    for ao in active_offer_rows:
        st = str(ao.get("Status", "")).strip().upper()
        if st not in ("OPEN_BUY", "OPEN_SELL"):
            continue
        nm = _norm_ge_item_name(str(ao.get("Item_Name", "")))
        qty = int(parse_num(ao.get("Qty"), 0))
        if not nm or qty <= 0:
            continue
        pts = _parse_utc_ts_loose(str(ao.get("Placed_UTC", "")))
        ev_ts = pts if (pts and (now_ts - pts) < 14400) else None
        if ev_ts is None:
            continue
        ek = f"ao:{ao.get('Slot','')}:{nm}:{qty}:{ev_ts}"
        if ek not in seen_keys:
            seen_keys.add(ek)
            events.append({"name": nm, "qty": qty, "ts": ev_ts})

    # 2. Record newly closed trades in Real_Trade_Log (tracks 4h cooldown even after slot clears)
    # v5.3.9: Convert DECANT_ARB 4-dose (or 6-dose flask) output qty back to equivalent 3-dose bought qty (4/3 or 2x)
    for idx, rt in enumerate(real_trades):
        nm = _norm_ge_item_name(str(rt.get("Item_Name", "")))
        qty = int(parse_num(rt.get("Qty"), 0))
        if not nm or qty <= 0:
            continue
        bkt_rt = str(rt.get("Bucket", "") or rt.get("Strategy", "") or rt.get("Notes", "")).strip().upper()
        eff_qty = qty
        if "DECANT" in bkt_rt or "3->4" in bkt_rt or "3→4" in bkt_rt:
            if "(4)" in nm:
                eff_qty = int(math.ceil(qty * 4.0 / 3.0))
            elif "(6)" in nm or "flask" in nm:
                eff_qty = int(math.ceil(qty * 2.0))
        closed_raw = str(rt.get("Closed_UTC", "") or rt.get("Date", "")).strip()
        cts = _parse_utc_ts_loose(closed_raw)
        ek = f"rt:{idx}:{nm}:{eff_qty}:{rt.get('Real_Net_GP', '')}"
        if ek in seen_keys:
            continue
        seen_keys.add(ek)
        # Only start a 4h lock if Closed_UTC is within 4h, OR if it's a brand-new trade row detected after baseline
        if cts is not None:
            if (now_ts - cts) < 14400:
                events.append({"name": nm, "qty": eff_qty, "ts": cts})
        elif alert_state.get("buy_limit_initialized"):
            # New trade row with date-only string detected on this run -> lock from now_ts
            events.append({"name": nm, "qty": eff_qty, "ts": now_ts})

    alert_state["buy_limit_initialized"] = True
    alert_state["buy_limit_events"] = events[-200:]
    alert_state["buy_limit_seen_keys"] = list(seen_keys)[-400:]

    # Sum 4h purchased qty per normalized item and compare to GE 4h limit
    qty_4h: Dict[str, int] = {}
    for e in events:
        if (now_ts - int(e.get("ts", 0))) < 14400:
            nm = str(e.get("name", ""))
            qty_4h[nm] = qty_4h.get(nm, 0) + int(e.get("qty", 0))

    earliest_ts_4h: Dict[str, int] = {}
    for e in events:
        ets = int(e.get("ts", 0))
        if (now_ts - ets) < 14400:
            nm = str(e.get("name", ""))
            if nm not in earliest_ts_4h or ets < earliest_ts_4h[nm]:
                earliest_ts_4h[nm] = ets

    locked: set = set()
    unlock_ts_map: Dict[str, int] = {}
    for nm, qsum in qty_4h.items():
        lim = bottleneck_limits.get(nm, n2lim.get(nm, 0))
        if lim <= 0:
            continue
        eff_lim = effective_buy_limit(lim) if lim >= 10 else lim
        if qsum >= max(1, eff_lim):
            locked.add(nm)
            unlock_ts_map[nm] = earliest_ts_4h.get(nm, now_ts) + 14400

    # v5.3.2: Shared Godsword 4h buy-limit family (all hilts, blades, shards, and assembled godswords share 10/4h)
    _gs_family = {
        "godsword blade", "godsword shard 1", "godsword shard 2", "godsword shard 3",
        "armadyl hilt", "bandos hilt", "saradomin hilt", "zamorak hilt",
        "armadyl godsword", "bandos godsword", "saradomin godsword", "zamorak godsword",
    }
    _gs_qty = sum(q for n, q in qty_4h.items() if n in _gs_family)
    if _gs_qty >= 10:
        _gs_ts = min((earliest_ts_4h[n] for n in qty_4h if n in _gs_family and n in earliest_ts_4h), default=now_ts)
        for _gn in _gs_family:
            locked.add(_gn)
            unlock_ts_map[_gn] = _gs_ts + 14400

    # v5.3.9: Shared Torva platebody + platelegs 2/4h buy-limit family
    _torva_body_legs = {"torva platebody", "torva platelegs"}
    _torva_bl_qty = sum(q for n, q in qty_4h.items() if n in _torva_body_legs)
    if _torva_bl_qty >= 2:
        _tbl_ts = min((earliest_ts_4h[n] for n in qty_4h if n in _torva_body_legs and n in earliest_ts_4h), default=now_ts)
        for _tn in _torva_body_legs:
            locked.add(_tn)
            unlock_ts_map[_tn] = _tbl_ts + 14400

    # v5.3.9: Shared Potion / Flask 4h buy-limit summing across all doses (1)-(6) & flasks
    # Sums equivalent 3-dose bought qty per base potion family; when >= 95% of GE limit (e.g. 2,500),
    # locks ALL dose variants in `locked` AND records exact unlock timestamp in `decant_cooldown_bases`.
    potion_qty_4h: Dict[str, int] = {}
    potion_earliest_ts: Dict[str, int] = {}
    potion_limit_map: Dict[str, int] = {}
    for _nm_m, _lm_m in n2lim.items():
        if _lm_m > 0:
            _pb_m = _extract_potion_base(_nm_m)
            if _pb_m and _pb_m != "potion":
                potion_limit_map[_pb_m] = max(potion_limit_map.get(_pb_m, 0), _lm_m)

    decant_cooldown_bases: Dict[str, int] = {}
    for e in events:
        ets = int(e.get("ts", 0))
        if (now_ts - ets) >= 14400:
            continue
        pbase = _extract_potion_base(str(e.get("name", "")))
        if pbase and pbase != "potion":
            potion_qty_4h[pbase] = potion_qty_4h.get(pbase, 0) + int(e.get("qty", 0))
            if pbase not in potion_earliest_ts or ets < potion_earliest_ts[pbase]:
                potion_earliest_ts[pbase] = ets

    for pbase, pq in potion_qty_4h.items():
        plim = potion_limit_map.get(pbase, 2500)
        eff_plim = effective_buy_limit(plim) if plim >= 10 else plim
        # Lock if >= 95% of effective limit (prevents 1-2 dose rounding leaks on 4/3 decants)
        if pq >= max(1, int(math.floor(eff_plim * 0.95))):
            u_ts = potion_earliest_ts.get(pbase, now_ts) + 14400
            decant_cooldown_bases[pbase] = u_ts
            locked.add(pbase)
            unlock_ts_map[pbase] = u_ts
            for _suf in (
                " (1)", " (2)", " (3)", " (4)", " (5)", " (6)",
                " potion (1)", " potion (2)", " potion (3)", " potion (4)",
                " flask (1)", " flask (2)", " flask (3)", " flask (4)", " flask (5)", " flask (6)",
                " potion flask (6)",
            ):
                _vnm = f"{pbase}{_suf}"
                locked.add(_vnm)
                unlock_ts_map[_vnm] = u_ts

    alert_state["buy_limit_locks"] = sorted(locked)
    alert_state["buy_limit_unlock_ts"] = unlock_ts_map
    alert_state["decant_cooldown_bases"] = decant_cooldown_bases
    alert_state["potion_4h_usage"] = {
        pb: {"used": pq, "limit": potion_limit_map.get(pb, 2500), "unlock_ts": potion_earliest_ts.get(pb, now_ts) + 14400}
        for pb, pq in potion_qty_4h.items()
    }
    return locked



def build_godsword_cooldown_field(
    mapping: Dict[int, Dict[str, Any]],
    latest: Dict[str, Any],
    volumes: Dict[str, int],
    h1: Dict[str, Any],
    buy_limit_locked_names: set,
    now_ts: int,
) -> Optional[Dict[str, Any]]:
    """v5.3.3: When shared 4h Godsword limit is READY, rank all 4 hilts (10 hilts + helper's 10 blades)."""
    _gs_lock_keys = {
        "godsword blade", "zamorak godsword", "armadyl godsword",
        "saradomin godsword", "bandos godsword", "zamorak hilt",
        "armadyl hilt", "saradomin hilt", "bandos hilt",
    }
    if any(k in buy_limit_locked_names for k in _gs_lock_keys):
        return None
    n2id = {str(info.get("name", "")).strip().lower(): iid for iid, info in mapping.items() if info.get("name")}
    b_id = n2id.get("godsword blade", 11690)
    b_row = latest.get(str(b_id), {})
    b_ib = int(b_row.get("high") or 0)
    if b_ib <= 0:
        return None

    # Check 3-shard IB bonus
    shard_ibs = [int((latest.get(str(n2id.get(f"godsword shard {k}", 11708 + 2 * k)), {})).get("high") or 0) for k in (1, 2, 3)]
    shard_tot = sum(shard_ibs) if all(x > 0 for x in shard_ibs) else 0
    shard_save = (b_ib - shard_tot) if (shard_tot > 0 and shard_tot < b_ib) else 0

    rows = []
    for god in ("Zamorak", "Armadyl", "Saradomin", "Bandos"):
        gs_nm = f"{god} godsword"
        h_nm = f"{god} hilt"
        gs_id = n2id.get(gs_nm.lower(), 0)
        h_id = n2id.get(h_nm.lower(), 0)
        gs_r = latest.get(str(gs_id), {}) if gs_id else {}
        h_r = latest.get(str(h_id), {}) if h_id else {}
        gs_ib = int(gs_r.get("high") or 0)
        gs_is = int(gs_r.get("low") or 0)
        h_ib = int(h_r.get("high") or 0)
        if gs_ib <= 0 or h_ib <= 0:
            continue
        cost = b_ib + h_ib
        sell_p = max(1, gs_ib - 1)
        net_ea = rs3_net_per_item(cost, sell_p, gs_id)
        roi_pct = rs3_net_roi(cost, sell_p, gs_id) * 100.0
        vol_d = resolve_daily_vol(gs_id, volumes, None, h1)
        age_s = fmt_price_age(gs_r, now_ts)
        rows.append((net_ea, roi_pct, god, gs_id, h_ib, cost, gs_ib, gs_is, vol_d, age_s))

    if not rows:
        return None
    rows.sort(key=lambda x: (x[0], x[1]), reverse=True)
    lines = [f"Blade IB `{b_ib:,}`" + (f" *(3 Shards `{shard_tot:,}` save `+{fmt_gp(shard_save)}/ea`)*" if shard_save >= 25_000 else "")]
    for rank, (net_ea, roi_pct, god, gs_id, h_ib, cost, gs_ib, gs_is, vol_d, age_s) in enumerate(rows, 1):
        badge = "🥇" if rank == 1 else ("🥈" if rank == 2 else ("🥉" if rank == 3 else "4️⃣"))
        sign = "+" if net_ea >= 0 else ""
        lines.append(
            f"{badge} **{wiki_item_link(god + ' godsword', gs_id)}**: Hilt `{fmt_gp(h_ib)}` (Tot `{fmt_gp(cost)}`) → "
            f"GS IB `{fmt_gp(gs_ib)}` / IS `{fmt_gp(gs_is)}` | **{sign}{fmt_gp(net_ea)}/ea** (`{roi_pct:+.1f}%` · 10× `{sign}{fmt_gp(net_ea * 10)}`) · Vol `{fmt_daily_vol(vol_d)}` · {age_s}"
        )
    return {
        "name": "⚔️ GODSWORD 4-HILT CHECK (READY — 10 Hilts + Helper 10 Blades)",
        "value": _safe_truncate_md("\n".join(lines), 1000),
        "inline": False,
    }


def build_gwd1_sets_cooldown_field(
    mapping: Dict[int, Dict[str, Any]],
    latest: Dict[str, Any],
    buy_limit_locked_names: set,
    macro_cache: Dict[str, Any],
    now_ts: int,
    spike_roi_floor: float = 0.15,
) -> Optional[Dict[str, Any]]:
    """v5.3.3: For every READY GWD1 armour set, show piece-by-piece live IB + Set IB/IS + List vs Hold-for-Spike."""
    n2id = {str(info.get("name", "")).strip().lower(): iid for iid, info in mapping.items() if info.get("name")}
    blocks: List[str] = []
    for set_nm, pieces in GWD1_SET_PIECES.items():
        if _norm_ge_item_name(set_nm) in buy_limit_locked_names:
            continue
        set_id = n2id.get(set_nm.lower(), 0)
        s_row = latest.get(str(set_id), {}) if set_id else {}
        s_ib = int(s_row.get("high") or 0)
        s_is = int(s_row.get("low") or 0)
        if s_ib <= 0:
            continue
        piece_parts: List[str] = []
        comp_tot = 0
        missing = False
        for short_lbl, full_nm in pieces:
            pid = n2id.get(full_nm.lower(), 0)
            p_ib = int((latest.get(str(pid), {})).get("high") or 0) if pid else 0
            if p_ib <= 0:
                missing = True
                break
            comp_tot += p_ib
            piece_parts.append(f"{short_lbl} `{fmt_gp(p_ib)}`")
        if missing or comp_tot <= 0:
            continue
        sell_now = max(1, s_ib - 1)
        net_now = rs3_net_per_item(comp_tot, sell_now, set_id)
        roi_now = rs3_net_roi(comp_tot, sell_now, set_id)
        age_s = fmt_price_age(s_row, now_ts)

        # Compare live Set IB against 30d median/high from macro_cache if available
        med_30 = 0
        hi_30 = 0
        mc_items = macro_cache.get("items", macro_cache) if isinstance(macro_cache, dict) else {}
        wg_entry = mc_items.get(str(set_id), {}) if isinstance(mc_items, dict) else {}
        if isinstance(wg_entry, dict):
            med_30 = int(wg_entry.get("med_30d") or wg_entry.get("median_30d") or 0)
            hi_30 = int(wg_entry.get("high_30d") or wg_entry.get("max_30d") or 0)
        is_dipped = (roi_now < spike_roi_floor) or (med_30 > 0 and s_ib < int(med_30 * 0.97))
        if is_dipped:
            target_p = max(int(rs3_breakeven_sell(comp_tot, set_id) * (1.0 + spike_roi_floor)), med_30, hi_30)
            target_net = rs3_net_per_item(comp_tot, target_p, set_id)
            target_roi = rs3_net_roi(comp_tot, target_p, set_id) * 100.0
            guidance = f"🛡️ **HOLD FOR SPIKE** (Target `{fmt_gp(target_p)}` → **+{fmt_gp(target_net)}** / `+{target_roi:.1f}%`)"
        else:
            guidance = f"🔥 **LIST NOW @ `{sell_now:,}`**"

        sign = "+" if net_now >= 0 else ""
        blocks.append(
            f"• **{wiki_item_link(set_nm, set_id)}** — Comps `{fmt_gp(comp_tot)}` → Set IB `{fmt_gp(s_ib)}` / IS `{fmt_gp(s_is)}` ({age_s}) | "
            f"Now **{sign}{fmt_gp(net_now)}** (`{roi_now*100:+.1f}%`) · {guidance}\n"
            f"  Pieces IB: {' + '.join(piece_parts)}"
        )
    if not blocks:
        return None
    return {
        "name": "🛡️ GWD1 ARMOUR SETS READY (Piece-by-Piece IB & Spike Hold)",
        "value": _safe_truncate_md("\n".join(blocks), 1000),
        "inline": False,
    }


def _safe_truncate_md(text: str, limit: int = 1000) -> str:
    """Truncate Discord embed field text cleanly at line/word boundaries without leaving unclosed markdown."""
    s = (text or "").strip()
    if len(s) <= limit:
        return s
    cut = s[: max(1, limit - 4)]
    nl = cut.rfind("\n")
    if nl > int(limit * 0.5):
        cut = cut[:nl].rstrip()
    else:
        sp = cut.rfind(" ")
        if sp > int(limit * 0.6):
            cut = cut[:sp].rstrip()
    if cut.count("`") % 2 == 1:
        cut += "`"
    if cut.count("**") % 2 == 1:
        cut += "**"
    return cut + "..."


def post_discord(webhook_url: str, content: str, silent: bool = False) -> bool:
    if not webhook_url or not content.strip():
        return False
    chunks = _split_discord_chunks(content.strip(), limit=1900)
    ok_all = True
    for idx, ch in enumerate(chunks):
        body: Dict[str, Any] = {"content": ch}
        if silent:
            body["flags"] = 4096  # SUPPRESS_NOTIFICATIONS
        payload = json.dumps(body).encode("utf-8")
        req = urllib.request.Request(
            webhook_url,
            data=payload,
            headers={"Content-Type": "application/json", "User-Agent": USER_AGENT},
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=15) as resp:
                if not (200 <= resp.status < 300):
                    ok_all = False
        except Exception as exc:
            print(f"[WARN] Discord post failed (chunk {idx+1}/{len(chunks)}): {exc}")
            ok_all = False
        if idx + 1 < len(chunks):
            time.sleep(0.35)
    return ok_all


WIKI_PRICE_ITEM_URL = "https://prices.runescape.wiki/rs/item/{iid}"


def wiki_item_url(iid: Optional[int]) -> str:
    if iid and int(iid) > 0:
        return WIKI_PRICE_ITEM_URL.format(iid=int(iid))
    return ""


def wiki_item_link(name: str, iid: Optional[int] = None, name_to_id: Optional[Dict[str, int]] = None) -> str:
    """Return a Discord clickable masked link [name](https://prices.runescape.wiki/rs/item/{iid})."""
    nm = str(name or "").strip()
    if not nm or nm.startswith("[") and "](" in nm:
        return nm
    resolved = int(iid) if (iid and int(iid) > 0) else 0
    if not resolved and name_to_id:
        resolved = int(name_to_id.get(nm.lower(), 0) or 0)
    if resolved > 0:
        return f"[{nm}]({WIKI_PRICE_ITEM_URL.format(iid=resolved)})"
    return nm


def _link_bold_items_in_text(txt: str, name_to_id: Dict[str, int]) -> str:
    """Auto-hyperlink **Item Name** spans (and **Item Name (extra)** / **Item A → B**) when known in RS3 mapping."""
    if not txt or not name_to_id:
        return txt

    def _repl(m: re.Match) -> str:
        inner = m.group(1)
        if "](" in inner or "http://" in inner or "https://" in inner:
            return m.group(0)
        key = inner.strip().lower()
        if key in name_to_id:
            return f"**[{inner}]({WIKI_PRICE_ITEM_URL.format(iid=name_to_id[key])})**"
        # Handle decant titles like "Super magic potion (3)→(4)" -> link finished "(4)" item
        m_dec = re.match(r"^(.+?)\s*\((\d)\)\s*(?:→|->)\s*\((\d)\)$", inner.strip())
        if m_dec:
            base, d_to = m_dec.group(1).strip(), m_dec.group(3)
            fin_key = f"{base} ({d_to})".lower()
            if fin_key in name_to_id:
                return f"**[{inner}]({WIKI_PRICE_ITEM_URL.format(iid=name_to_id[fin_key])})**"
        # Handle recipe/ARB titles like "Anima Core helm of Zaros (Dormant + Crest)" or "Item A -> Item B"
        for sep in (" (", " — ", " - ", " → ", " -> ", ": "):
            if sep in inner:
                head, tail = inner.split(sep, 1)
                hkey = head.strip().lower()
                if hkey in name_to_id:
                    return f"**[{head}]({WIKI_PRICE_ITEM_URL.format(iid=name_to_id[hkey])}){sep}{tail}**"
        return m.group(0)

    return re.sub(r"\*\*([^\*\n]{2,95})\*\*", _repl, txt)


def post_discord_with_file(webhook_url: str, content: str, file_path: Optional[Path]) -> bool:
    """Post a Discord message with an optional PNG chart attached (falls back cleanly to post_discord)."""
    if not webhook_url or not content.strip():
        return False
    if not file_path or not file_path.exists():
        return post_discord(webhook_url, content)
    chunks = _split_discord_chunks(content.strip(), limit=1900)
    try:
        import requests as _req  # type: ignore
    except Exception:
        return post_discord(webhook_url, content)

    ok_all = True
    for idx, ch in enumerate(chunks):
        try:
            if idx == len(chunks) - 1:
                with file_path.open("rb") as fh:
                    resp = _req.post(
                        webhook_url,
                        data={"payload_json": json.dumps({"content": ch})},
                        files={"file": (file_path.name, fh, "image/png")},
                        headers={"User-Agent": USER_AGENT},
                        timeout=25,
                    )
            else:
                resp = _req.post(
                    webhook_url,
                    json={"content": ch},
                    headers={"User-Agent": USER_AGENT},
                    timeout=15,
                )
            if not (200 <= resp.status_code < 300):
                print(f"[WARN] Discord multipart post status {resp.status_code}")
                ok_all = False
        except Exception as exc:
            print(f"[WARN] Discord multipart post failed: {exc}")
            ok_all = False
        if idx + 1 < len(chunks):
            time.sleep(0.35)
    return ok_all


def _render_item_check_chart(
    iid: int,
    name: str,
    now_ts: int,
    ts_pts: List[Dict[str, Any]],
    wg_series: List[Tuple[int, float]],
    live_ib: int,
    live_is: int,
    p10: int,
    med: int,
) -> Optional[Path]:
    """Render a dark-themed 30-day RS3 price & volume PNG chart for GE Check Discord posts."""
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
        import matplotlib.dates as mdates
        from matplotlib.ticker import FuncFormatter
    except Exception:
        return None

    _tx_tz = ZoneInfo("America/Chicago") if ZoneInfo is not None else dt.timezone(dt.timedelta(hours=-6))
    cutoff = now_ts - 30 * 86400
    hi_pts: List[Tuple[dt.datetime, float]] = []
    lo_pts: List[Tuple[dt.datetime, float]] = []
    vol_pts: List[Tuple[dt.datetime, float]] = []

    for pt in (ts_pts or []):
        t_val = int(parse_num(pt.get("timestamp"), 0))
        if t_val < cutoff or t_val <= 0:
            continue
        t_dt = dt.datetime.fromtimestamp(t_val, tz=dt.timezone.utc).astimezone(_tx_tz)
        hi = parse_num(pt.get("avgHighPrice"), 0)
        lo = parse_num(pt.get("avgLowPrice"), 0)
        hv = parse_num(pt.get("highPriceVolume"), 0)
        lv = parse_num(pt.get("lowPriceVolume"), 0)
        if hi > 0:
            hi_pts.append((t_dt, hi))
        if lo > 0:
            lo_pts.append((t_dt, lo))
        if hv + lv > 0:
            vol_pts.append((t_dt, hv + lv))

    guide_pts: List[Tuple[dt.datetime, float]] = []
    for t_val, val in (wg_series or []):
        if t_val >= cutoff and val > 0:
            guide_pts.append((dt.datetime.fromtimestamp(t_val, tz=dt.timezone.utc).astimezone(_tx_tz), float(val)))

    if len(hi_pts) < 2 and len(lo_pts) < 2 and len(guide_pts) < 2:
        return None

    try:
        bg_fig = "#1e1f22"
        bg_ax = "#2b2d31"
        grid_c = "#3f4147"
        txt_c = "#f2f3f5"
        muted_c = "#b5bac1"

        has_vol = len(vol_pts) >= 2
        if has_vol:
            fig, (ax1, ax2) = plt.subplots(
                2, 1, figsize=(9.0, 5.2), dpi=140, sharex=True,
                gridspec_kw={"height_ratios": [3.4, 1.1], "hspace": 0.08},
            )
            axes = (ax1, ax2)
        else:
            fig, ax1 = plt.subplots(1, 1, figsize=(9.0, 4.4), dpi=140)
            ax2 = None
            axes = (ax1,)

        fig.patch.set_facecolor(bg_fig)
        for ax in axes:
            ax.set_facecolor(bg_ax)
            ax.grid(True, color=grid_c, linestyle="--", linewidth=0.6, alpha=0.7)
            ax.tick_params(colors=muted_c, labelsize=8.5)
            for sp in ax.spines.values():
                sp.set_color(grid_c)

        if guide_pts:
            guide_pts.sort(key=lambda x: x[0])
            ax1.plot(
                [p[0] for p in guide_pts], [p[1] for p in guide_pts],
                color="#5865f2", linewidth=1.4, alpha=0.75, linestyle="-", label="30d Guide",
            )
        if hi_pts:
            hi_pts.sort(key=lambda x: x[0])
            ax1.plot(
                [p[0] for p in hi_pts], [p[1] for p in hi_pts],
                color="#2ecc71", linewidth=2.0, label=f"Instabuy (Live {fmt_gp(live_ib)})" if live_ib > 0 else "Instabuy",
            )
        if lo_pts:
            lo_pts.sort(key=lambda x: x[0])
            ax1.plot(
                [p[0] for p in lo_pts], [p[1] for p in lo_pts],
                color="#f39c12", linewidth=2.0, label=f"Instasell (Live {fmt_gp(live_is)})" if live_is > 0 else "Instasell",
            )

        if p10 > 0:
            ax1.axhline(p10, color="#00d2d3", linestyle=":", linewidth=1.3, alpha=0.9, label=f"p10 Floor ({fmt_gp(p10)})")
        if med > 0:
            ax1.axhline(med, color="#a29bfe", linestyle="--", linewidth=1.2, alpha=0.85, label=f"Median ({fmt_gp(med)})")

        ax1.yaxis.set_major_formatter(FuncFormatter(lambda y, _: fmt_gp(int(round(y)))))
        ax1.set_title(
            f"{name} (ID {iid}) — 30-Day Live Price & Spread",
            color=txt_c, fontsize=11.5, fontweight="bold", pad=10,
        )
        leg = ax1.legend(loc="upper left", fontsize=8.0, frameon=True, facecolor=bg_fig, edgecolor=grid_c)
        for t_lbl in leg.get_texts():
            t_lbl.set_color(txt_c)

        if ax2 is not None:
            vol_pts.sort(key=lambda x: x[0])
            ax2.bar([p[0] for p in vol_pts], [p[1] for p in vol_pts], width=0.22, color="#3498db", alpha=0.75)
            ax2.set_ylabel("Vol", color=muted_c, fontsize=8.5)
            ax2.yaxis.set_major_formatter(FuncFormatter(lambda y, _: fmt_gp(int(round(y)))))
            ax2.xaxis.set_major_formatter(mdates.DateFormatter("%b %d", tz=_tx_tz))
        else:
            ax1.xaxis.set_major_formatter(mdates.DateFormatter("%b %d", tz=_tx_tz))

        fig.autofmt_xdate(rotation=20, ha="right")
        out_path = Path(f"/tmp/ge_check_{iid}.png")
        fig.savefig(out_path, bbox_inches="tight", facecolor=bg_fig)
        plt.close(fig)
        return out_path if out_path.exists() and out_path.stat().st_size > 1000 else None
    except Exception as exc:
        print(f"[WARN] Chart render failed for {name}: {exc}")
        return None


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


def fetch_daily_volumes() -> Dict[str, int]:
    """Fetch official RS3 typical daily trade volumes for all items from Wiki /volumes."""
    raw = http_get_json(f"{WIKI_BASE}/volumes", timeout=15)
    data = raw.get("data", raw) if isinstance(raw, dict) else {}
    out: Dict[str, int] = {}
    if isinstance(data, dict):
        for k, v in data.items():
            iv = int(parse_num(v, 0))
            if iv > 0:
                out[str(k)] = iv
    return out


_VOL_WINDOWS_CACHE: Dict[str, Dict[str, int]] = {}


def resolve_daily_vol(
    iid: int,
    volumes: Dict[str, int],
    macro_items: Optional[Dict[str, Any]] = None,
    h1: Optional[Dict[str, Any]] = None,
    wg_avg_vol: float = 0.0,
    vol_windows: Optional[Dict[str, Dict[str, int]]] = None,
) -> int:
    """v5.3.12: Resolve typical daily trade volume without phantom 1h*24 extrapolation."""
    sk = str(iid)
    v = int(volumes.get(sk, 0) or 0)
    if v > 0:
        return v
    if wg_avg_vol and wg_avg_vol > 0:
        return int(round(wg_avg_vol))
    if macro_items:
        mv = float(macro_items.get(sk, {}).get("avg_daily_vol_30d") or 0.0)
        if mv > 0:
            return int(round(mv))
    vw = (vol_windows if vol_windows is not None else _VOL_WINDOWS_CACHE).get(sk, {})
    v24 = int(vw.get("24h") or 0)
    if v24 > 0:
        return v24
    if h1:
        hr = h1.get(sk, {})
        v1h = int((hr.get("highPriceVolume") or 0) + (hr.get("lowPriceVolume") or 0))
        if v1h > 0:
            return v1h
    return 0


def fmt_daily_vol(vol: int) -> str:
    if vol <= 0:
        return "N/A"
    if vol >= 1_000_000:
        return f"{vol / 1_000_000:.2f}M/d"
    if vol >= 10_000:
        return f"{vol / 1_000:.1f}k/d"
    return f"{vol:,}/d"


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

    for _env_k, _cfg_k in (
        ("REMOTE_CONFIG_CSV_URL", "remote_config_csv_url"),
        ("ACTIVE_OFFERS_CSV_URL", "active_offers_csv_url"),
        ("REAL_TRADE_LOG_CSV_URL", "real_trade_log_csv_url"),
        ("BANK_INVENTORY_CSV_URL", "bank_inventory_csv_url"),
    ):
        _ev = os.environ.get(_env_k, "").strip()
        if _ev:
            cfg[_cfg_k] = _ev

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




def discover_full_market_candidates(
    mapping: Dict[int, Dict[str, Any]],
    latest: Dict[str, Any],
    h5m: Dict[str, Any],
    h1: Dict[str, Any],
    volumes: Dict[str, int],
    now_ts: int,
    cfg: Dict[str, Any],
    existing_ids: set,
    max_dynamic: int = 120,
) -> Dict[int, Tuple[str, str]]:
    """
    v4.0 Stage-1 Full-Market Funnel (~5,000+ tradeable RS3 items, any tier, zero arbitrary price floor).
    Hard-excludes Bonds (29492). Filters by Net GP per 4h Limit >= 1.5M, active liquidity, and freshness.
    Returns top dynamic candidates to enrich with /timeseries without rate-limiting the Wiki API.
    """
    min_net_4h = int(cfg.get("liquid_min_net_gp", 1_500_000))
    scored: List[Tuple[float, int, str]] = []
    for iid, info in mapping.items():
        if iid == BOND_ITEM_ID or iid in existing_ids:
            continue
        name = str(info.get("name") or "").strip()
        if not name or any(s in name for s in ("+ 1", "+ 2", "+ 3", "+ 4", "+ 5")):
            continue
        sk = str(iid)
        l_row = latest.get(sk, {})
        lo = int(l_row.get("low") or 0)
        hi = int(l_row.get("high") or 0)
        if lo <= 0 or hi <= lo:
            continue
        if price_age_seconds(l_row, now_ts) > 21600:  # <= 6h fresh
            continue
        h1_row = h1.get(sk, {})
        h5_row = h5m.get(sk, {})
        v1h = int(h1_row.get("highPriceVolume") or 0) + int(h1_row.get("lowPriceVolume") or 0)
        v5m = int(h5_row.get("highPriceVolume") or 0) + int(h5_row.get("lowPriceVolume") or 0)
        dvol = resolve_daily_vol(iid, volumes, None, h1)
        if dvol < 4 and v1h < 2 and v5m < 1:
            continue
        lim = effective_buy_limit(int(info.get("limit") or 10))
        net_u = rs3_net_per_item(lo, hi, iid)
        roi = rs3_net_roi(lo, hi, iid)
        if net_u <= 0 or roi < 0.02 or roi > 0.60:
            continue
        real_qty, _ = realistic_bulk_qty_cap(
            lim, dvol, h1_row, lo,
            vol_cap_pct=float(cfg.get("vol_cap_pct", 0.25)),
            max_fill_hours=8.0,
        )
        if real_qty <= 0:
            continue
        net_4h = net_u * real_qty
        if net_4h < min_net_4h:
            continue
        # Rank by liquidity-weighted net potential
        vol_lim_ratio = min(10.0, dvol / float(max(1, lim))) if dvol > 0 else 0.5
        scored.append((net_4h * (0.5 + vol_lim_ratio), iid, name))

    scored.sort(key=lambda x: -x[0])
    out: Dict[int, Tuple[str, str]] = {}
    for _, iid, name in scored[:max_dynamic]:
        out[iid] = (name, "FULL_MARKET_SCAN")
    return out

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

    # v4.0: 30d Range (low/high), p95_high, volatility_pct, and Dependability/Entropy score (uni_buy/uni_sell)
    p95_high = percentile(highs if highs else mids, 0.95)
    low_30d = min(lows) if lows else min(mids)
    high_30d = max(highs) if highs else max(mids)
    volatility_pct = ((p80_high - p10_low) / med) if med > 0 else 0.05

    # Dependability / Entropy score (0-100%): split timeline into up to 8 chronological buckets
    # and measure how evenly good buy (<= p10*1.03) and good sell (>= p80*0.97) prices recur.
    n_pts = len(ordered_lows)
    n_buckets = min(8, max(2, n_pts // 3))
    buy_hits = [0] * n_buckets
    sell_hits = [0] * n_buckets
    price_span = max(0.0, high_30d - low_30d)
    buy_band = (low_30d + price_span * 0.20) if price_span > 0 else p10_low
    sell_band = (high_30d - price_span * 0.20) if price_span > 0 else p80_high
    for idx, (_, lo_v, hi_v) in enumerate(ordered_lows):
        b = min(n_buckets - 1, int(idx * n_buckets / max(1, n_pts)))
        if lo_v <= buy_band:
            buy_hits[b] += 1
        if hi_v >= sell_band:
            sell_hits[b] += 1

    def _norm_entropy(counts: List[int]) -> float:
        tot = sum(counts)
        if tot <= 1:
            return 0.0
        ent = 0.0
        for c in counts:
            if c > 0:
                p = c / float(tot)
                ent -= p * math.log(p)
        max_ent = math.log(len(counts))
        return (ent / max_ent) if max_ent > 0 else 0.0

    uni_buy = _norm_entropy(buy_hits)
    uni_sell = _norm_entropy(sell_hits)
    dependability_pct = int(round(((uni_buy + uni_sell) / 2.0) * 100.0))

    return {
        "samples": len(mids),
        "p10_low": round(p10_low),
        "median": round(med),
        "p80_high": round(p80_high),
        "p95_high": round(p95_high),
        "low_30d": round(low_30d),
        "high_30d": round(high_30d),
        "volatility_pct": round(volatility_pct, 4),
        "dependability_pct": dependability_pct,
        "ts_slope_30d": round(((mids[-1] - mids[0]) / float(mids[0])), 4) if (len(mids) >= 6 and mids[0] > 0) else 0.0,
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
    """Layer 1: RS3 Wiki /timeseries (concurrent, self-probing, cached 6h; auto-refreshes on schema upgrade)."""
    cache = load_json(HT_TIMESERIES_PATH, {"schema": 0, "updated_ts": 0, "items": {}})
    schema_ok = int(cache.get("schema", 0)) >= 4
    if not force and schema_ok and (now_ts - cache.get("updated_ts", 0)) < 21000 and len(cache.get("items", {})) >= max(1, len(item_ids) // 2):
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

    cache = {"schema": 4, "updated_ts": now_ts, "items": items_ts}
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
    volumes: Optional[Dict[str, int]] = None,
) -> Tuple[List[List[Any]], List[Dict[str, Any]]]:
    volumes = volumes or {}
    """Score every roster item + assembly recipe. Zero per-slot GP cap."""
    bankroll = int(cfg["bankroll_gp"] * (1.0 - cfg["cash_reserve_pct"]))
    min_net_gp = int(cfg["high_ticket_min_net_gp"])
    min_net_roi = max(float(cfg["high_ticket_min_net_roi"]), float(cfg.get("swing_min_net_roi", 0.04)))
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
        if iid == BOND_ITEM_ID:
            continue
        sk = str(iid)
        l_row = latest.get(sk, {})
        h_row = h1.get(sk, {})
        ts_st = ts_items.get(sk, {})
        mc_st = macro_items.get(sk, {})
        raw_limit_4h = int(mapping.get(iid, {}).get("limit") or 2)
        limit_4h = effective_buy_limit(raw_limit_4h)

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
        if slope_30d == 0.0 and ts_st.get("ts_slope_30d"):
            slope_30d = float(ts_st.get("ts_slope_30d") or 0.0)
        slope_90d = float(mc_st.get("slope_90d") or 0.0)
        avg_vol = float(resolve_daily_vol(iid, volumes, macro_items, h1))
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
        # v5.3.21: Cap sell targets on >50k/d high-volume commodities to realistic live IB / +5% Fast Exit
        _hv_vol = float(cfg.get("high_vol_commodity_daily_vol", 50_000))
        _hv_pct = float(cfg.get("high_vol_commodity_max_target_pct", 0.05))
        if avg_vol >= _hv_vol:
            _hv_cap = int(max(live_high if live_high > 0 else semi_bid, semi_bid) * (1.0 + _hv_pct))
            if _hv_cap > 0:
                fast_sell = min(fast_sell, _hv_cap)
                greedy_sell = min(greedy_sell, _hv_cap)

        # Realistic fill qty — bounded by bankroll, 4h buy limit, daily vol, AND live 1h two-sided liquidity for bulk items
        max_afford = bankroll // semi_bid if semi_bid > 0 else 0
        vol_qty_cap, _ht_est_fill_h = realistic_bulk_qty_cap(
            limit_4h, avg_vol, h_row, semi_bid,
            vol_cap_pct=float(cfg.get("vol_cap_pct", 0.25)),
            max_fill_hours=12.0,
        )
        qty = min(limit_4h, max_afford, vol_qty_cap)
        if qty <= 0:
            continue

        cap_gp = qty * semi_bid
        # v5.3.21: 4B directional min capital floor (cuts sub-15M clutter; ARBs are evaluated separately)
        if cap_gp < int(cfg.get("directional_min_capital_gp", 15_000_000)):
            continue
        net_per_fast = rs3_net_per_item(semi_bid, fast_sell, iid)
        net_gp_fast = net_per_fast * qty
        net_roi_fast = rs3_net_roi(semi_bid, fast_sell, iid)
        net_gp_greedy = rs3_net_per_item(semi_bid, greedy_sell, iid) * qty

        # v5.1.0 Quant Signals: Single-Print Spike, OFI, 14d Z-Score, Structural Floor
        if "_sg_blacklist" not in locals():
            _sg_blacklist = load_self_grade_blacklist(min_samples=3, max_wr=0.35)
        sg_ban = _sg_blacklist.get(iid)
        sp_spike = is_single_print_spike(l_row, h_row)
        _, ofi_1h = compute_ofi({}, h_row)
        z_14d = compute_14d_zscore(live_low if live_low > 0 else semi_bid, ts_st, mc_st)
        fl_gp, fl_type = compute_structural_floor(iid, mapping.get(iid, {}))
        fl_dist_pct = round(((semi_bid - fl_gp) / float(fl_gp)) * 100.0, 1) if (fl_gp > 0 and semi_bid > 0) else None
        high_vel_bounce_override = (avg_vol >= 50 and reb_rate >= 0.90 and sg_ban is None and slope_30d >= -0.08)
        falling_knife = ((slope_30d < max_30d_drop) and not high_vel_bounce_override) or (slope_90d < max_90d_drop)
        # v5.2.4: Allow lower daily vol (down to 8/d) on 50M+ high-value items with strong live margins
        eff_min_vol = 8.0 if (semi_bid >= 50_000_000 and net_gp_fast >= 5_000_000 and net_roi_fast >= 0.03) else min_daily_vol
        low_vol = (avg_vol < eff_min_vol)
        # v5.3.12: Guard against stale buy-side (highTime > 24h) hidden by a recent instasell
        now_ts_r = int(now_utc.timestamp())
        high_ts = int(l_row.get("highTime") or 0)
        high_age_h = (max(0, now_ts_r - high_ts) / 3600.0) if high_ts > 0 else 9999.0
        max_buy_stale_h = float(cfg.get("high_ticket_max_buy_stale_hours", 24.0))
        stale_buy_side = (high_age_h > max_buy_stale_h)
        in_dip_zone = (live_low > 0 and p10_low > 0 and live_low <= p10_low * 1.02)
        near_dip = (live_low > 0 and p10_low > 0 and live_low <= p10_low * 1.05)
        live_spread_net_ea = (live_high - rs3_ge_tax(live_high, iid) - live_low) if (live_low > 0 and live_high > live_low) else 0
        live_spread_roi = (live_spread_net_ea / float(live_low)) if live_low > 0 else 0.0
        is_ht_spread_flip = (
            semi_bid >= 50_000_000
            and live_spread_net_ea >= 3_000_000
            and live_spread_roi >= 0.025
            and net_gp_fast >= min_net_gp
            and net_roi_fast >= 0.03
        )

        if sg_ban is not None:
            signal = f"⛔ SELF-GRADE BAN ({sg_ban[0]}/{sg_ban[1]})"
            rank_tier = 4
        elif sp_spike:
            signal = "⛔ SINGLE-PRINT SPIKE"
            rank_tier = 4
        elif falling_knife:
            signal = "⛔ FALLING KNIFE"
            rank_tier = 4
        elif low_vol:
            signal = "⛔ LOW VOL"
            rank_tier = 4
        elif stale_buy_side:
            _stale_lbl = f"{high_age_h/24.0:.1f}d" if high_age_h >= 24.0 else f"{high_age_h:.0f}h"
            signal = f"⛔ STALE BUY ({_stale_lbl})"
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
                "daily_vol": int(round(avg_vol)),
            })
        elif (wknd_active or near_dip) and net_gp_fast >= min_net_gp and net_roi_fast >= min_net_roi:
            signal = "🎯 FISH BID" + (" [WKND]" if wknd_active else "")
            rank_tier = 1
        elif is_ht_spread_flip:
            signal = "💎 HIGH-TICKET FLIP" + (" [LOW VOL]" if avg_vol < min_daily_vol else "")
            rank_tier = 1
        elif net_gp_fast >= min_net_gp and net_roi_fast >= min_net_roi:
            signal = "👀 WATCH"
            rank_tier = 2
        else:
            signal = "SKIP (THIN)"
            rank_tier = 3

        dvol_int = int(round(avg_vol))
        low_30d_v = float(ts_st.get("low_30d") or p10_low or 0)
        high_30d_v = float(ts_st.get("high_30d") or p80_high or 0)
        rpos = calc_range_pos_pct(live_low if live_low > 0 else med, low_30d_v, high_30d_v)
        rpos_s = f"30dPos {rpos}%" if rpos is not None else "30dPos N/A"
        dep_pct = int(ts_st.get("dependability_pct") or 65)
        volat_pct = float(ts_st.get("volatility_pct") or 0.05)
        fscore = calc_flip_score(net_gp_fast, max(1.0, avg_vol), volat_pct, dep_pct)
        est_h = max(1.0, avg_reb_h if avg_reb_h > 0 else (4.0 if dvol_int >= raw_limit_4h else 12.0))
        gp_slot_hr = net_gp_fast / est_h
        is_thin_ht = (live_low > 0 and live_high > int(live_low * 2.0))
        hmode = classify_horizon(est_h, is_thin=is_thin_ht)
        age_s = fmt_price_age(l_row, now_ts_r)
        if high_age_h >= 12.0 and high_age_h < 9000.0:
            _ib_lbl = f"{high_age_h/24.0:.1f}d" if high_age_h >= 24.0 else f"{high_age_h:.0f}h"
            age_s = f"{age_s} (IB {_ib_lbl})"
        z_tok = f"Z {z_14d:+.1f}σ" if z_14d is not None else "Z N/A"
        ofi_tok = f"OFI {ofi_1h:+.2f}" + (" ⚠️dump" if ofi_1h < -0.5 else "")
        fl_tok = f" | Floor +{fl_dist_pct:.1f}% ({fl_type})" if (fl_dist_pct is not None and fl_dist_pct <= 15.0) else ""
        notes = (
            f"{hmode} | {fmt_gp(gp_slot_hr)}/slot-hr | Score {fscore} | {z_tok} | {ofi_tok}{fl_tok} | Dep {dep_pct}% | {rpos_s} | {age_s} | "
            f"{fmt_vol_lim(dvol_int, raw_limit_4h)} | Live {fmt_gp(live_low)}/{fmt_gp(live_high)} | "
            f"p10 {fmt_gp(p10_low)} | Reb {reb_rate*100:.0f}% ({avg_reb_h:.0f}h) | 30d {slope_30d*100:+.1f}%"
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
            fmt_daily_vol(dvol_int),
            notes,
        ]
        # v5.1.0 EV/Slot-Hr ranking with OFI inflection, Z-score dislocation, and Structural Floor bonus
        speed_mult = 1.0 if (avg_reb_h <= 0 or avg_reb_h <= 24.0) else (0.90 if avg_reb_h <= 48.0 else 0.80)
        eff_reb = reb_rate if ts_st.get("dip_events", 0) > 0 else 0.70
        ofi_mult = 0.75 if ofi_1h < -0.50 else (1.12 if ofi_1h >= 0.10 else 1.0)
        z_mult = 1.15 if (z_14d is not None and z_14d <= -1.5) else 1.0
        fl_mult = 1.15 if (fl_dist_pct is not None and fl_dist_pct <= 6.0) else 1.0
        exp_score = gp_slot_hr * max(0.25, eff_reb) * speed_mult * ofi_mult * z_mult * fl_mult
        rows.append((rank_tier, -exp_score, row))

    # Comprehensive Conversion & Arbitrage Engine (Assembly, Sets, 120-Shards, Alch Onyx/Hydrix, Hydrix, T90, Divine, Unf)
    conv_plays = evaluate_all_conversions(now_str, cfg, mapping, latest, h1, volumes=volumes)
    for cp in conv_plays:
        # v5.3.7: Two-Tier ARB Gate — Priority #1 Quick-Sell (IS-Safe + 1.5% slippage buffer);
        # Tier #2 Big Slow-Sell Exception (>=15% ROI & >=3M net GP). Drop mediocre slow-sell & thin-spread ARBs.
        is_thin = bool(cp.get("thin_spread", False))
        is_quick_ok = (not is_thin) and bool(cp.get("is_quick_safe", False))
        is_big_slow = (not is_thin) and (not is_quick_ok) and bool(cp.get("is_big_slow_sell", False))
        if is_quick_ok or is_big_slow:
            is_inst = is_quick_ok
            sig = "⚡ INSTANT ARB" if is_inst else "🐢 BIG SLOW-SELL ARB"
            comp_ib_unit = cp["inst_cost_unit"]
            disp_net = cp.get("quick_net_total", cp["inst_net_total"]) if is_inst else cp["inst_net_total"]
            disp_roi = cp.get("quick_roi", cp["inst_roi"]) if is_inst else cp["inst_roi"]
            row = [
                now_str,
                sig,
                cp["bucket"],
                cp["title"],
                comp_ib_unit,
                cp["sell_fast_unit"],
                cp["sell_greedy_unit"],
                cp["qty"],
                comp_ib_unit * cp["qty"],
                disp_net,
                f"{disp_roi*100:.2f}%",
                cp["greedy_net_total"],
                "N/A",
                "N/A",
                "N/A",
                fmt_daily_vol(cp.get("daily_vol", 0)),
                cp["notes"],
            ]
            # Rank Tier 1 by Quick-Sell Net GP; Tier 2 behind Tier 1 by Slow-Sell Net GP
            rank_net = disp_net if is_inst else int(cp["inst_net_total"] * 0.70)
            rows.append((0 if is_inst else 1, -rank_net, row))
            if is_inst and cp["inst_net_total"] >= 5_000_000:
                urgent_dips.append({
                    "id": cp["alert_key"],
                    "name": f"{cp['title']} ({sig})",
                    "bucket": cp["bucket"],
                    "is_arb": True,
                    "bid": comp_ib_unit,
                    "fast_sell": cp["sell_fast_unit"],
                    "greedy_sell": cp["sell_greedy_unit"],
                    "finished_low": cp["finished_low"],
                    "finished_high": cp["finished_high"],
                    "finished_spread": cp["finished_spread"],
                    "comp_ib_desc": cp["comp_ib_desc"],
                    "qty": cp["qty"],
                    "net_fast": cp["inst_net_total"],
                    "roi_fast": cp["inst_roi"],
                    "reb_rate": 1.0,
                    "daily_vol": cp.get("daily_vol", 0),
                    "one_at_a_time": bool(cp.get("one_at_a_time", False)),
                })
            elif False and (not is_thin) and cp["slow_net_total"] >= 10_000_000 and cp["bucket"] in ("ASSEMBLY_ARB", "SET_PACK", "SET_UNPACK", "SHARD_COMBINE", "ALCH_CRAFT", "HYDRIX_CRAFT"):
                urgent_dips.append({
                    "id": cp["alert_key"],
                    "name": f"{cp['title']} ({sig})",
                    "bucket": cp["bucket"],
                    "is_arb": True,
                    "is_slow_arb": True,
                    "bid": comp_ib_unit,
                    "slow_buy_cost": int(cp.get("slow_cost_unit", comp_ib_unit)),
                    "fast_sell": cp["sell_fast_unit"],
                    "greedy_sell": cp["sell_greedy_unit"],
                    "finished_low": cp["finished_low"],
                    "finished_high": cp["finished_high"],
                    "finished_spread": cp["finished_spread"],
                    "comp_ib_desc": cp["comp_ib_desc"],
                    "qty": cp["qty"],
                    "net_fast": cp["slow_net_total"],
                    "roi_fast": cp["slow_roi"],
                    "reb_rate": 1.0,
                    "daily_vol": cp.get("daily_vol", 0),
                })

    rows.sort(key=lambda x: (x[0], x[1]))
    return [r[2] for r in rows], urgent_dips


def _cheapest_fortunate_and_rumbling(
    name_to_id: Dict[str, int],
    latest: Dict[str, Any],
) -> Tuple[Optional[Tuple[str, int, int]], Optional[Tuple[str, int, int]]]:
    """Return realistic median Fortunate Clue basket (name, low, high) and cheapest Drygore Rumbling item.

    Using the median across FORTUNATE_CLUE_ITEMS prevents a single thin 2-limit clue item
    fluke trade (e.g., 501k IS on Amulet of glory (t)) from hallucinating fake +60M profit.
    """
    fort_his: List[int] = []
    fort_los: List[int] = []
    for nm in FORTUNATE_CLUE_ITEMS:
        iid = name_to_id.get(nm.lower())
        if not iid:
            continue
        row = latest.get(str(iid), {})
        lo = int(row.get("low") or row.get("high") or 0)
        hi = int(row.get("high") or row.get("low") or 0)
        if hi >= 500_000 and lo >= 500_000:
            fort_his.append(hi)
            fort_los.append(min(lo, hi))
    best_fort = None
    if fort_his:
        med_hi = int(statistics.median(fort_his))
        med_lo = int(statistics.median(fort_los))
        # Clamp slow-buy floor to >= 75% of median IB so thin IS outliers never distort 50x craft math
        med_lo = max(med_lo, int(med_hi * 0.75))
        best_fort = ("Median Clue Basket (~2 lim/item)", med_lo, med_hi)
    best_rumb = None
    for nm in RUMBLING_DRYGORE_ITEMS:
        iid = name_to_id.get(nm.lower())
        if not iid:
            continue
        row = latest.get(str(iid), {})
        lo = int(row.get("low") or row.get("high") or 0)
        hi = int(row.get("high") or row.get("low") or 0)
        if lo >= 1_000_000 and (best_rumb is None or lo < best_rumb[1]):
            best_rumb = (nm, lo, hi)
    return best_fort, best_rumb


def _extract_vos_clans(entry: Any) -> set:
    if not isinstance(entry, dict):
        return set()
    out = set()
    for k in ("district1", "district2", "voice1", "voice2"):
        v = str(entry.get(k) or "").strip().lower()
        if v:
            out.add(v)
    if isinstance(entry.get("districts"), list):
        for v in entry["districts"]:
            sv = str(v or "").strip().lower()
            if sv:
                out.add(sv)
    return out


def fetch_amlodd_vos_status(now_utc: Optional[dt.datetime] = None, _mock_history: Any = None) -> Dict[str, Any]:
    """v5.3.14: Live Amlodd Voice of Seren status + earliest countdown via Weird Gloop API.
    RS3 VoS rolls randomly every :00 UTC (2 of 8 clans active; 2-hour cooldown excludes
    current + previous hour's 4 clans, giving each of the 4 eligible clans a 50% chance).
    """
    now_u = now_utc or dt.datetime.now(tz=dt.timezone.utc)
    mins_left = max(1, 60 - now_u.minute)
    hist_raw = _mock_history if _mock_history is not None else http_get_json(
        "https://api.weirdgloop.org/runescape/vos/history", timeout=8
    )
    entries: List[Dict[str, Any]] = []
    if isinstance(hist_raw, list):
        entries = [e for e in hist_raw if isinstance(e, dict)]
    elif isinstance(hist_raw, dict):
        if isinstance(hist_raw.get("data"), list):
            entries = [e for e in hist_raw["data"] if isinstance(e, dict)]
        elif hist_raw.get("district1") or hist_raw.get("districts"):
            entries = [hist_raw]

    if not entries and _mock_history is None:
        cur_raw = http_get_json("https://api.weirdgloop.org/runescape/vos", timeout=8)
        if isinstance(cur_raw, dict) and (cur_raw.get("district1") or cur_raw.get("districts")):
            entries = [cur_raw]

    if not entries:
        return {
            "active": False,
            "state": "UNKNOWN",
            "mins_to_roll": mins_left,
            "tag": f"⏰ Next VoS roll in {mins_left}m",
        }

    # Sort newest first if timestamps exist (Weird Gloop returns newest first by default)
    cur_clans = _extract_vos_clans(entries[0])
    prev_clans = _extract_vos_clans(entries[1]) if len(entries) >= 2 else set()

    if "amlodd" in cur_clans:
        return {
            "active": True,
            "state": "ACTIVE",
            "mins_to_roll": mins_left,
            "tag": f"✨ AMLODD LIVE ({mins_left}m left!)",
        }
    if "amlodd" in prev_clans:
        return {
            "active": False,
            "state": "COOLDOWN_1H",
            "mins_to_roll": 60 + mins_left,
            "tag": f"⏳ Amlodd CD (earliest 1h {mins_left}m · 50% roll)",
        }
    return {
        "active": False,
        "state": "ELIGIBLE",
        "mins_to_roll": mins_left,
        "tag": f"🎲 Amlodd eligible in {mins_left}m (50% roll)",
    }


def evaluate_all_conversions(
    now_str: str,
    cfg: Dict[str, Any],
    mapping: Dict[int, Dict[str, Any]],
    latest: Dict[str, Any],
    h1: Dict[str, Any],
    filter_item_lower: Optional[str] = None,
    volumes: Optional[Dict[str, int]] = None,
    now_ts: Optional[int] = None,
) -> List[Dict[str, Any]]:
    """Evaluate Assembly, GE Set Pack/Unpack, 120-Shards, Alch Onyx/Hydrix, Hydrix, T90, Divine Charges, Herb (unf)."""
    volumes = volumes or {}
    cur_ts = int(now_ts) if now_ts is not None else int(time.time())
    max_age_sec = int(cfg.get("arb_max_price_age_sec", 3600))  # v5.0.0: 60m freshness cutoff for automated ARB radar

    def _is_fresh_buy(item_row: Dict[str, Any], max_sec: int = max_age_sec) -> bool:
        # v5.3.7: Side-specific freshness for components we must INSTABUY (highTime only)
        ht = int(item_row.get("highTime") or 0)
        return ht > 0 and (cur_ts - ht) <= max_sec

    def _is_fresh_sell(item_row: Dict[str, Any], max_sec: int = max_age_sec * 2) -> bool:
        # v5.3.7: Side-specific freshness for finished outputs we want to INSTASELL (lowTime only)
        lt = int(item_row.get("lowTime") or 0)
        return lt > 0 and (cur_ts - lt) <= max_sec

    def _is_fresh(item_row: Dict[str, Any], max_sec: int = max_age_sec * 2) -> bool:
        ht = int(item_row.get("highTime") or 0)
        lt = int(item_row.get("lowTime") or 0)
        ts = max(ht, lt)
        return ts > 0 and (cur_ts - ts) <= max_sec

    def _comp_ok(cid: int, cqty: int, crow: Dict[str, Any]) -> bool:
        if filter_item_lower:
            return True
        # Require fresh highTime (<= 2h for gear/sets) and >= 5/d volume so components actually fill at IB
        if not _is_fresh_buy(crow, max(max_age_sec, 7200)):
            return False
        cvol = resolve_daily_vol(cid, volumes, None, h1)
        if cvol <= 0:
            return False  # Hard-reject Vol = N/A phantom prices
        min_vol = max(5, cqty // 2)
        return cvol >= min_vol

    bankroll = int(parse_num(cfg.get("bankroll_gp"), 2_000_000_000) * (1.0 - parse_num(cfg.get("cash_reserve_pct"), 0.0)))
    name_to_id: Dict[str, int] = {}
    for iid, info in mapping.items():
        nm = str(info.get("name") or "").strip()
        if nm:
            name_to_id[nm.lower()] = iid

    plays: List[Dict[str, Any]] = []

    def _fmt_comp_entry(
        label: str, hi: int, lo: int, qty: int = 1, vol_s: str = "", exact_gp: bool = False,
        lim: int = 0, dvol_int: int = 0, age_s: str = "",
    ) -> str:
        hi_s = f"{hi:,}" if exact_gp else fmt_gp(hi)
        if lim > 0 and dvol_int > 0:
            vol_bit = f" ({fmt_vol_lim_inline(dvol_int, lim, age_s)})"
        elif vol_s:
            vol_bit = f" (Vol `{vol_s}`" + (f" · {age_s})" if age_s else ")")
        else:
            vol_bit = f" ({age_s})" if age_s else ""
        if lo > 0:
            inv_flag = " ⚠️inv" if lo > hi else ""
            lo_s = f"{lo:,}" if exact_gp else fmt_gp(lo)
            save_tot = max(0, (hi - lo) * max(1, qty))
            save_s = fmt_gp(save_tot) if save_tot > 0 else "0"
            return f"{label}@IB `{hi_s}` / IS `{lo_s}`{inv_flag} *(save {save_s} slow)*{vol_bit}"
        return f"{label}@IB `{hi_s}` / IS `N/A`{vol_bit}"

    def _add_play(
        alert_key: str,
        signal: str,
        bucket: str,
        title: str,
        involved_names: List[str],
        slow_cost_u: int,
        inst_cost_u: int,
        sell_fast_u: int,
        sell_greedy_u: int,
        sell_out_id: Optional[int],
        max_qty_lim: int,
        part_ib_desc: str,
        finished_low_u: int = 0,
        finished_high_u: int = 0,
        piece_sells: Optional[List[Tuple[int, int]]] = None,
        bottleneck_hint: str = "",
    ) -> None:
        if filter_item_lower:
            if not any(filter_item_lower == nm.lower() for nm in involved_names):
                return
        if slow_cost_u <= 0 or sell_fast_u <= 0:
            return
        if piece_sells is not None:
            # Unpacking: tax applies per individual piece sold
            fast_after_tax = sum(p - rs3_ge_tax(p, pid) for pid, p in piece_sells)
            greedy_after_tax = fast_after_tax
        else:
            fast_after_tax = sell_fast_u - rs3_ge_tax(sell_fast_u, sell_out_id)
            greedy_after_tax = sell_greedy_u - rs3_ge_tax(sell_greedy_u, sell_out_id)

        slow_net_u = fast_after_tax - slow_cost_u
        inst_net_u = fast_after_tax - inst_cost_u if inst_cost_u > 0 else -1
        greedy_net_u = greedy_after_tax - slow_cost_u
        if (inst_cost_u <= 0 or inst_net_u <= 0) and not filter_item_lower:
            return

        out_dvol = 0
        if sell_out_id:
            out_dvol = resolve_daily_vol(sell_out_id, volumes, None, h1)
        elif piece_sells:
            pvols = [resolve_daily_vol(pid, volumes, None, h1) for pid, _ in piece_sells]
            pvols = [pv for pv in pvols if pv > 0]
            out_dvol = min(pvols) if pvols else 0

        if not filter_item_lower and out_dvol < 10:
            return

        eff_cost = inst_cost_u if inst_cost_u > 0 else slow_cost_u
        qty_cap = bankroll // eff_cost if eff_cost > 0 else 0
        # v5.3.7: Tighter instant-dump batch cap (10% of daily vol, bounded by 2x 1h IS volume when present)
        vol_qty_cap = max(1, int(out_dvol * 0.10)) if out_dvol > 0 else max_qty_lim
        if sell_out_id:
            _h1_lo_v = int((h1.get(str(sell_out_id), {}) or {}).get("lowPriceVolume") or 0)
            if _h1_lo_v > 0:
                vol_qty_cap = min(vol_qty_cap, max(1, _h1_lo_v * 2))
        qty = max(1, min(max_qty_lim, qty_cap, vol_qty_cap)) if qty_cap >= 1 else 0
        if qty <= 0 and not filter_item_lower:
            return
        qty = max(1, qty)
        # v5.3.23: 1-at-a-time rule for Anima Core pieces and thin-book (<50/d or inverted) assembled/packed ARBs
        _f_lo_chk = finished_low_u if finished_low_u > 0 else 0
        _f_hi_chk = finished_high_u if finished_high_u > 0 else sell_greedy_u
        _is_inv_fin = (_f_lo_chk > 0 and _f_hi_chk > 0 and _f_lo_chk > _f_hi_chk)
        _one_at_a_time = (
            bucket in ("ASSEMBLY_ARB", "SET_PACK", "SET_UNPACK")
            and (("anima core" in title.lower()) or out_dvol < 50 or _is_inv_fin)
        )
        if _one_at_a_time and (out_dvol < 35 or _is_inv_fin):
            qty = 1

        slow_roi = slow_net_u / float(slow_cost_u)
        inst_roi = (inst_net_u / float(inst_cost_u)) if inst_cost_u > 0 else -1.0

        f_lo = finished_low_u if finished_low_u > 0 else 0
        f_hi = finished_high_u if finished_high_u > 0 else sell_greedy_u
        if f_lo > 0 and f_hi > 0:
            fin_inv = " ⚠️inv" if f_lo > f_hi else ""
            finished_spread = f"IS {f_lo:,} / IB {f_hi:,}{fin_inv}"
        elif f_hi > 0:
            finished_spread = f"IS N/A / IB {f_hi:,}"
        else:
            finished_spread = "N/A"

        # Flag thin-market spike if finished IB is >60% above finished IS (or IS is missing on high-ticket)
        thin_spread = (f_lo <= 0 and f_hi >= 5_000_000) or (f_lo > 0 and f_hi > int(f_lo * 1.60))
        # If IS > IB (stale inverted spread), use conservative min(IS, IB) as QuickSell floor
        eff_quick_floor = min(f_lo, f_hi) if (f_lo > 0 and f_hi > 0) else f_lo
        is_floor_after_tax = (eff_quick_floor - rs3_ge_tax(eff_quick_floor, sell_out_id)) if (eff_quick_floor > 0 and piece_sells is None) else int(eff_quick_floor * 0.98)
        # v5.3.7: +1.5% IB input slippage stress test + side-specific output lowTime freshness
        _slip_cost_u = int(inst_cost_u * 1.015) if inst_cost_u > 0 else 0
        _out_is_fresh = _is_fresh_sell(latest.get(str(sell_out_id), {}), max(max_age_sec * 2, 7200)) if sell_out_id else True
        _q_net_unit_raw = (is_floor_after_tax - inst_cost_u) if (eff_quick_floor > 0 and inst_cost_u > 0) else -1
        _q_roi_raw = (_q_net_unit_raw / float(inst_cost_u)) if inst_cost_u > 0 else -1.0
        is_floor_safe = (eff_quick_floor > 0 and inst_cost_u > 0 and (is_floor_after_tax - _slip_cost_u) > 0)
        # v5.3.21: Guaranteed IS-safe Instant ARB carve-out (>= 1M net GP, no min capital floor)
        _inst_arb_min = int(cfg.get("instant_arb_min_net_gp", 1_000_000))
        _slow_arb_min = int(cfg.get("slow_arb_min_net_gp", 5_000_000))
        is_quick_safe = (
            _out_is_fresh
            and is_floor_safe
            and (_q_net_unit_raw * qty >= _inst_arb_min)
            and (_q_roi_raw >= 0.025)
        )
        # Tier 2 Exception: Big Slow-Sell ARB (>= 15% ROI and >= 5M net GP, fresh output highTime)
        _out_ib_fresh = _is_fresh_buy(latest.get(str(sell_out_id), {}), max(max_age_sec * 2, 7200)) if sell_out_id else True
        is_big_slow_sell = (
            (not thin_spread)
            and _out_ib_fresh
            and (inst_cost_u > 0)
            and (inst_net_u * qty >= _slow_arb_min)
            and (inst_roi >= 0.15)
        )

        ib_after_tax = (f_hi - rs3_ge_tax(f_hi, sell_out_id)) if (f_hi > 0 and piece_sells is None) else int(f_hi * 0.98)
        base_cost_u = inst_cost_u if inst_cost_u > 0 else slow_cost_u
        if f_lo > 0 and base_cost_u > 0:
            q_net_u = is_floor_after_tax - base_cost_u
            q_roi = q_net_u / float(base_cost_u)
            q_sign = "+" if q_net_u >= 0 else ""
            q_slow_bit = ""
            if slow_cost_u > 0 and slow_cost_u < base_cost_u:
                qs_net_u = is_floor_after_tax - slow_cost_u
                qs_roi = qs_net_u / float(slow_cost_u)
                q_slow_bit = f" (Slow-Comps: **{('+' if qs_net_u >= 0 else '')}{fmt_gp(qs_net_u)}/ea**, {qs_roi*100:+.1f}%)"
            _is_inv = (f_hi > 0 and f_lo > f_hi)
            _q_lbl = f"Inverted Floor `{fmt_gp(eff_quick_floor)}`" if _is_inv else f"Dump @ IS `{fmt_gp(f_lo)}`"
            quick_tag = f"QuickSell ({_q_lbl}): **{q_sign}{fmt_gp(q_net_u)}/ea** ({q_roi*100:+.2f}%){q_slow_bit}"
        else:
            quick_tag = "QuickSell: Dump @ IS `N/A`"
        if f_hi > 0 and base_cost_u > 0:
            s_net_u = ib_after_tax - base_cost_u
            s_roi = s_net_u / float(base_cost_u)
            s_sign = "+" if s_net_u >= 0 else ""
            s_slow_bit = ""
            if slow_cost_u > 0 and slow_cost_u < base_cost_u:
                ss_net_u = ib_after_tax - slow_cost_u
                ss_roi = ss_net_u / float(slow_cost_u)
                s_slow_bit = f" (Slow-Comps: **{('+' if ss_net_u >= 0 else '')}{fmt_gp(ss_net_u)}/ea**, {ss_roi*100:+.1f}%)"
            slow_tag = f"SlowSell: @ IB `{fmt_gp(f_hi)}`: **{s_sign}{fmt_gp(s_net_u)}/ea** ({s_roi*100:+.2f}%){s_slow_bit}"
        else:
            slow_tag = "SlowSell: @ IB `N/A`"
        # Auto-generate 1-line Play call (identify biggest slow-buy saving component)
        play_tip = ""
        if f_lo > 0 and f_hi > 0 and f_lo > f_hi:
            if _one_at_a_time:
                play_tip = "Play: ⚠️ 1 at a time (thin/inverted buy book) — build & sell 1 before crafting #2"
            else:
                play_tip = "Play: ⚠️ Inverted finished spread (IS > IB) — price-check set before packing"
        elif _one_at_a_time:
            if is_floor_safe:
                play_tip = "Play: ⚠️ 1 at a time (thin buy book) — build & sell 1 before crafting #2; IB comps & insta-dump at IS"
            else:
                play_tip = "Play: ⚠️ 1 at a time (thin buy book) — build & sell 1 before crafting #2; slow-sell finished @ IB"
        elif is_floor_safe:
            play_tip = "Play: 💡 IB all comps & insta-dump at IS for instant locked profit"
        else:
            play_tip = "Play: 💡 IB all comps & slow-sell finished @ IB (check volume before scaling)"
        save_per_set = max(0, inst_cost_u - slow_cost_u) if (inst_cost_u > 0 and slow_cost_u > 0) else 0
        if inst_cost_u > 0 and slow_cost_u > 0:
            tot_summary = f"Tot {fmt_gp(inst_cost_u)}, Slow-Buy Tot {fmt_gp(slow_cost_u)} — save {fmt_gp(save_per_set)}/set"
            comp_tot_tag = f"Comps IB: {part_ib_desc} ({tot_summary})"
        elif inst_cost_u > 0:
            comp_tot_tag = f"Comps IB: {part_ib_desc} (Tot {fmt_gp(inst_cost_u)})"
        else:
            comp_tot_tag = f"Comps IB: {part_ib_desc}"
        spread_tag = f"Finished Spread: {finished_spread}" + (" [THIN]" if thin_spread else "")
        inst_tag = f"Instabuy Net: {fmt_gp(inst_net_u)}/ea ({inst_roi*100:+.1f}%)" if inst_cost_u > 0 else ""
        vol_tag = f"Vol {fmt_daily_vol(out_dvol)}"
        bn_tag = f"⚠️ Test-buy first: {bottleneck_hint}" if bottleneck_hint else ""
        notes = " | ".join(x for x in [comp_tot_tag, bn_tag, spread_tag, quick_tag, slow_tag, play_tip, inst_tag, vol_tag] if x)
        plays.append({
            "daily_vol": out_dvol,
            "thin_spread": thin_spread,
            "one_at_a_time": _one_at_a_time,
            "is_floor_safe": is_floor_safe,
            "is_quick_safe": is_quick_safe,
            "is_big_slow_sell": is_big_slow_sell,
            "quick_net_unit": _q_net_unit_raw,
            "quick_net_total": _q_net_unit_raw * qty,
            "quick_roi": _q_roi_raw,
            "alert_key": alert_key,
            "signal": signal,
            "bucket": bucket,
            "title": title,
            "involved": involved_names,
            "slow_cost_unit": slow_cost_u,
            "inst_cost_unit": inst_cost_u,
            "sell_fast_unit": sell_fast_u,
            "sell_greedy_unit": sell_greedy_u,
            "finished_low": f_lo,
            "finished_high": f_hi,
            "finished_spread": finished_spread,
            "comp_ib_desc": part_ib_desc,
            "qty": qty,
            "slow_cap_total": slow_cost_u * qty,
            "slow_net_total": slow_net_u * qty,
            "slow_net_unit": slow_net_u,
            "slow_roi": slow_roi,
            "inst_net_total": inst_net_u * qty,
            "inst_net_unit": inst_net_u,
            "inst_roi": inst_roi,
            "greedy_net_total": greedy_net_u * qty,
            "notes": notes,
        })

    # 1. Multi-Piece Assembly, Hydrix Jewellery, Alch Jewellery, T90 Energy Armour
    for out_name, bkt, parts in ASSEMBLY_RECIPES:
        out_id = name_to_id.get(out_name.lower())
        if not out_id:
            continue
        out_row = latest.get(str(out_id), {})
        out_low = int(out_row.get("low") or 0)
        out_high = int(out_row.get("high") or 0)
        if out_high <= 0 or (not filter_item_lower and not _is_fresh(out_row)):
            continue
        slow_cost = 0
        inst_cost = 0
        lim_sets = 5 if "godsword" in out_name.lower() else 10
        ok = True
        desc_parts_ib = []
        inv_names = [out_name]
        bn_cand = None  # (vol, -age_sec, pname)
        for pname, pqty in parts:
            inv_names.append(pname)
            pid = name_to_id.get(pname.lower())
            if not pid:
                ok = False
                break
            prow = latest.get(str(pid), {})
            raw_lo = int(prow.get("low") or 0)
            raw_hi = int(prow.get("high") or 0)
            plo = min(raw_lo, raw_hi) if (raw_lo > 0 and raw_hi > 0) else (raw_lo or raw_hi)
            # v5.3.7: Inverted-spread protection — never price component IB below its own IS
            phi = max(raw_hi, raw_lo) if (raw_hi > 0 and raw_lo > 0) else (raw_hi or raw_lo)
            if plo <= 0 or phi <= 0 or not _comp_ok(pid, pqty, prow):
                ok = False
                break
            plim = int(mapping[pid].get("limit") or 10)
            if plim > 0:
                lim_sets = min(lim_sets, max(1, plim // max(1, pqty)))
            slow_cost += plo * pqty
            inst_cost += phi * pqty
            pvol_i = resolve_daily_vol(pid, volumes, None, h1)
            pvol = fmt_daily_vol(pvol_i)
            _p_age = cur_ts - int(prow.get("highTime") or 0)
            if bn_cand is None or (pvol_i, -_p_age) < (bn_cand[0], bn_cand[1]):
                bn_cand = (pvol_i, -_p_age, f"{pname} ({pvol})")
            desc_parts_ib.append(_fmt_comp_entry(f"{pqty}x {pname}", phi, raw_lo, pqty, pvol, lim=plim, dvol_int=pvol_i, age_s=fmt_price_age(prow, cur_ts)))
        if not ok:
            continue
        sig_map = {
            "ASSEMBLY_ARB": "🧩 ASSEMBLE ARB",
            "HYDRIX_CRAFT": "💎 HYDRIX CRAFT",
            "ALCH_JEWELRY": "✨ ALCH JEWELRY",
            "T90_CRAFT": "🛡️ T90 CRAFT",
        }
        _add_play(
            f"asm:{out_id}", sig_map.get(bkt, "🧩 ASSEMBLE ARB"), bkt, out_name, inv_names,
            slow_cost, inst_cost, int(out_high * 0.99), out_high, out_id, lim_sets,
            " + ".join(desc_parts_ib),
            finished_low_u=out_low, finished_high_u=out_high,
            bottleneck_hint=(bn_cand[2] if (bn_cand and len(parts) >= 2) else ""),
        )

    # 2. GE Armour Set Packing & Unpacking (1-click at GE Clerk, both directions)
    for set_name, pieces in GE_ARMOUR_SETS:
        sid = name_to_id.get(set_name.lower())
        if not sid:
            continue
        srow = latest.get(str(sid), {})
        s_lo = int(srow.get("low") or 0)
        s_hi = int(srow.get("high") or 0)
        if s_hi <= 0 or (not filter_item_lower and not _is_fresh(srow)):
            continue
        s_lo_eff = s_lo if s_lo > 0 else s_hi
        piece_ids = [name_to_id.get(pn.lower()) for pn in pieces]
        if any(pid is None for pid in piece_ids):
            continue
        p_slow_sum = 0
        p_inst_sum = 0
        p_ib_parts = []
        p_sell_list: List[Tuple[int, int]] = []
        set_bn = None
        ok = True
        for pn, pid in zip(pieces, piece_ids):
            prow = latest.get(str(pid), {})
            raw_lo = int(prow.get("low") or 0)
            raw_hi = int(prow.get("high") or 0)
            plo = min(raw_lo, raw_hi) if (raw_lo > 0 and raw_hi > 0) else (raw_lo or raw_hi)
            # v5.3.7: Inverted-spread protection — never price piece IB below its own IS
            phi = max(raw_hi, raw_lo) if (raw_hi > 0 and raw_lo > 0) else (raw_hi or raw_lo)
            if plo <= 0 or phi <= 0 or not _comp_ok(int(pid), 1, prow):
                ok = False
                break
            p_slow_sum += plo
            p_inst_sum += phi
            pvol_i = resolve_daily_vol(int(pid), volumes, None, h1)
            pvol = fmt_daily_vol(pvol_i)
            plim_s = int(mapping[int(pid)].get("limit") or 10)
            _p_age = cur_ts - int(prow.get("highTime") or 0)
            if set_bn is None or (pvol_i, -_p_age) < (set_bn[0], set_bn[1]):
                set_bn = (pvol_i, -_p_age, f"{pn} ({pvol})")
            p_ib_parts.append(_fmt_comp_entry(f"1x {pn}", phi, raw_lo, 1, pvol, lim=plim_s, dvol_int=pvol_i, age_s=fmt_price_age(prow, cur_ts)))
            p_sell_list.append((int(pid), int(phi * 0.99)))
        if not ok:
            continue
        inv_names = [set_name] + list(pieces)
        # PACK: buy pieces -> box into Set -> sell Set (cap qty by lowest piece 4h buy limit!)
        pack_lim_qty = min(int(mapping[int(pid)].get("limit") or 2) for pid in piece_ids)
        pack_lim_qty = max(1, min(pack_lim_qty, 2))
        _add_play(
            f"setpack:{sid}", "📦 PACK SET", "SET_PACK", f"{set_name} (Pack)", inv_names,
            p_slow_sum, p_inst_sum, int(s_hi * 0.99), s_hi, sid, pack_lim_qty,
            " + ".join(p_ib_parts),
            finished_low_u=s_lo, finished_high_u=s_hi,
            bottleneck_hint=(set_bn[2] if set_bn else ""),
        )
        # UNPACK: buy Set -> unbox into pieces -> sell pieces (show input Set + all unpacked output pieces)
        unpack_gross = sum(p for _, p in p_sell_list)
        s_vol_i = resolve_daily_vol(sid, volumes, None, h1)
        s_lim_u = int(mapping[sid].get("limit") or 2)
        unpack_in_entry = _fmt_comp_entry(
            f"Buy 1x {set_name}", s_hi, s_lo, 1, fmt_daily_vol(s_vol_i),
            lim=s_lim_u, dvol_int=s_vol_i, age_s=fmt_price_age(srow, cur_ts),
        )
        unpack_out_entries = [f"Sell {pe}" for pe in p_ib_parts]
        _add_play(
            f"setunpack:{sid}", "📂 UNPACK SET", "SET_UNPACK", f"{set_name} (Unpack)", inv_names,
            s_lo_eff, s_hi, unpack_gross, unpack_gross, None, 2,
            " + ".join([unpack_in_entry] + unpack_out_entries),
            finished_low_u=p_slow_sum, finished_high_u=p_inst_sum,
            piece_sells=p_sell_list,
        )

    # 3. CoinShare 120-Shard Combining (auto-discovered from /mapping)
    for nm_l, sh_id in name_to_id.items():
        if not nm_l.endswith(" shard"):
            continue
        base_l = nm_l[:-6].strip()
        full_id = name_to_id.get(base_l)
        if not full_id:
            continue
        sh_row = latest.get(str(sh_id), {})
        fu_row = latest.get(str(full_id), {})
        sh_lo = int(sh_row.get("low") or sh_row.get("high") or 0)
        sh_hi = int(sh_row.get("high") or sh_row.get("low") or 0)
        fu_lo = int(fu_row.get("low") or 0)
        fu_hi = int(fu_row.get("high") or 0)
        if sh_lo <= 0 or sh_hi <= 0 or fu_hi < 5_000_000:
            continue
        sh_dvol_chk = resolve_daily_vol(sh_id, volumes, None, h1)
        min_sh_vol = int(cfg.get("shard_min_daily_vol", 500))
        if not filter_item_lower:
            if not _is_fresh(fu_row) or not _comp_ok(sh_id, 120, sh_row):
                continue
            if sh_dvol_chk < min_sh_vol:
                continue
            if sh_hi < int((fu_hi / 120.0) * 0.25):
                continue  # Sanity guard against stale/corrupt shard prices (e.g. 101 gp dead shards)
        sh_name = str(mapping[sh_id].get("name", ""))
        fu_name = str(mapping[full_id].get("name", ""))
        sh_lim = int(mapping[sh_id].get("limit") or 120)
        max_sets = max(1, min(5, sh_lim // 120))
        _add_play(
            f"shard:{full_id}", "🔷 120-SHARD COMBINE", "SHARD_COMBINE", f"{fu_name} (120 Shards)",
            [fu_name, sh_name],
            sh_lo * 120, sh_hi * 120, int(fu_hi * 0.99), fu_hi, full_id, max_sets,
            _fmt_comp_entry(f"120x {sh_name}", sh_hi, sh_lo, 120, fmt_daily_vol(resolve_daily_vol(sh_id, volumes, None, h1)), exact_gp=True),
            finished_low_u=fu_lo, finished_high_u=fu_hi,
        )

    # 4. Alchemical Onyx & Alchemical Hydrix Crafting (live 50 Fortunate + Rumbling pricing)
    best_fort, best_rumb = _cheapest_fortunate_and_rumbling(name_to_id, latest)
    if best_fort:
        f_nm, f_lo, f_hi = best_fort
        refined_overhead = 250_000  # 10 Refined + Precious comps rough estimate
        onyx_id = name_to_id.get("onyx")
        alch_onyx_id = name_to_id.get("alchemical onyx")
        if onyx_id and alch_onyx_id:
            o_row = latest.get(str(onyx_id), {})
            ao_row = latest.get(str(alch_onyx_id), {})
            o_lo = int(o_row.get("low") or o_row.get("high") or 0)
            o_hi = int(o_row.get("high") or o_row.get("low") or 0)
            ao_lo = int(ao_row.get("low") or 0)
            ao_hi = int(ao_row.get("high") or 0)
            if o_lo > 0 and ao_hi > 0 and (filter_item_lower or (_is_fresh(ao_row) and _comp_ok(onyx_id, 1, o_row))):
                _add_play(
                    f"alchcraft:{alch_onyx_id}", "⚗️ ALCH ONYX CRAFT", "ALCH_CRAFT", "Alchemical onyx (50 Fort)",
                    ["Alchemical onyx", "Onyx", f_nm],
                    o_lo + 50 * f_lo + refined_overhead,
                    o_hi + 50 * f_hi + refined_overhead,
                    int(ao_hi * 0.99), ao_hi, alch_onyx_id, 5,
                    _fmt_comp_entry("1x Onyx", o_hi, o_lo, 1, fmt_daily_vol(resolve_daily_vol(onyx_id, volumes, None, h1))) + " + " + _fmt_comp_entry(f"50x Fort ({f_nm})", f_hi, f_lo, 50),
                    finished_low_u=ao_lo, finished_high_u=ao_hi,
                )
        hydrix_id = name_to_id.get("hydrix")
        alch_hydrix_id = name_to_id.get("alchemical hydrix")
        if hydrix_id and alch_hydrix_id and best_rumb:
            r_nm, r_lo, r_hi = best_rumb
            h_row = latest.get(str(hydrix_id), {})
            ah_row = latest.get(str(alch_hydrix_id), {})
            h_lo = int(h_row.get("low") or h_row.get("high") or 0)
            h_hi = int(h_row.get("high") or h_row.get("low") or 0)
            ah_lo = int(ah_row.get("low") or 0)
            ah_hi = int(ah_row.get("high") or 0)
            rumb_2_lo = int(r_lo * 0.4)  # 2 of 5 Rumbling comps from 1 Drygore
            rumb_2_hi = int(r_hi * 0.4)
            if h_lo > 0 and ah_hi > 0 and (filter_item_lower or (_is_fresh(ah_row) and _comp_ok(hydrix_id, 1, h_row))):
                _add_play(
                    f"alchcraft:{alch_hydrix_id}", "⚗️ ALCH HYDRIX CRAFT", "ALCH_CRAFT", "Alchemical hydrix (50 Fort)",
                    ["Alchemical hydrix", "Hydrix", f_nm, r_nm],
                    h_lo + 50 * f_lo + rumb_2_lo + refined_overhead,
                    h_hi + 50 * f_hi + rumb_2_hi + refined_overhead,
                    int(ah_hi * 0.99), ah_hi, alch_hydrix_id, 4,
                    _fmt_comp_entry("1x Hydrix", h_hi, h_lo, 1, fmt_daily_vol(resolve_daily_vol(hydrix_id, volumes, None, h1))) + " + " + _fmt_comp_entry(f"50x Fort ({f_nm})", f_hi, f_lo, 50) + " + " + _fmt_comp_entry(f"2 Rumb ({r_nm})", r_hi, r_lo, 1),
                    finished_low_u=ah_lo, finished_high_u=ah_hi,
                )

    # 5. Divine Charge Weaving (exact Wiki energy counts per charge)
    dc_id = name_to_id.get("divine charge")
    if dc_id:
        dc_row = latest.get(str(dc_id), {})
        dc_lo = int(dc_row.get("low") or 0)
        dc_hi = int(dc_row.get("high") or 0)
        if dc_hi > 0:
            for e_name, e_qty in DIVINE_CHARGE_ENERGIES:
                eid = name_to_id.get(e_name.lower())
                if not eid:
                    continue
                erow = latest.get(str(eid), {})
                elo = int(erow.get("low") or erow.get("high") or 0)
                ehi = int(erow.get("high") or erow.get("low") or 0)
                if elo <= 0 or (not filter_item_lower and (not _is_fresh(dc_row) or not _comp_ok(eid, e_qty, erow))):
                    continue
                elim = int(mapping[eid].get("limit") or 25000)
                max_dc = max(1, elim // e_qty)
                simple_est = 3000  # ~20 simple parts
                _add_play(
                    f"divcharge:{eid}", "🔋 DIVINE CHARGE", "DIVINE_CHARGE", f"Divine charge ({e_name})",
                    ["Divine charge", e_name],
                    elo * e_qty + simple_est, ehi * e_qty + simple_est,
                    int(dc_hi * 0.99), dc_hi, dc_id, max_dc,
                    _fmt_comp_entry(f"{e_qty}x {e_name}", ehi, elo, e_qty, fmt_daily_vol(resolve_daily_vol(eid, volumes, None, h1)), exact_gp=True) + " + 20 Simple",
                    finished_low_u=dc_lo, finished_high_u=dc_hi,
                )

    # 6. Herblore 99 Cape 1-Tick Unfinished (unf) Potions
    vial_id = name_to_id.get("vial of water")
    vial_lo = int(latest.get(str(vial_id), {}).get("low") or 10) if vial_id else 10
    vial_hi = int(latest.get(str(vial_id), {}).get("high") or 15) if vial_id else 15
    for grimy_nm, clean_nm, unf_nm in HERB_UNF_RECIPES:
        uid = name_to_id.get(unf_nm.lower())
        if not uid:
            continue
        u_row = latest.get(str(uid), {})
        u_lo = int(u_row.get("low") or 0)
        u_hi = int(u_row.get("high") or 0)
        if u_hi <= 0:
            continue
        for src_nm in (clean_nm, grimy_nm):
            hid = name_to_id.get(src_nm.lower())
            if not hid:
                continue
            hrow = latest.get(str(hid), {})
            hlo = int(hrow.get("low") or hrow.get("high") or 0)
            hhi = int(hrow.get("high") or hrow.get("low") or 0)
            if hlo <= 0 or (not filter_item_lower and (not _is_fresh(u_row) or not _comp_ok(hid, 100, hrow))):
                continue
            hlim = int(mapping[hid].get("limit") or 10000)
            _add_play(
                f"herbunf:{hid}", "🌿 HERB (UNF)", "HERB_UNF", f"{unf_nm} (from {src_nm})",
                [unf_nm, src_nm],
                hlo + vial_lo, hhi + vial_hi,
                int(u_hi * 0.99), u_hi, uid, hlim,
                _fmt_comp_entry(f"1x {src_nm}", hhi, hlo, 1, fmt_daily_vol(resolve_daily_vol(hid, volumes, None, h1)), exact_gp=True) + " + " + _fmt_comp_entry("1x Vial of water", vial_hi, vial_lo, 1, exact_gp=True),
                finished_low_u=u_lo, finished_high_u=u_hi,
            )


    # 7. Irreversible Gem-to-Dust Grinding (1x Gem -> 10x Dust — ⚠️ IRREVERSIBLE)
    for gem_nm, dust_nm, dust_mult in [
        ("Alchemical hydrix", "Alchemical hydrix dust", 10),
        ("Onyx", "Onyx dust", 10),
    ]:
        gid = name_to_id.get(gem_nm.lower())
        did = name_to_id.get(dust_nm.lower())
        if not gid or not did:
            continue
        grow = latest.get(str(gid), {})
        drow = latest.get(str(did), {})
        glo = int(grow.get("low") or grow.get("high") or 0)
        ghi = int(grow.get("high") or grow.get("low") or 0)
        dlo = int(drow.get("low") or 0)
        dhi = int(drow.get("high") or 0)
        if glo <= 0 or dhi <= 0:
            continue
        if not filter_item_lower and (not _is_fresh(drow) or not _comp_ok(gid, 1, grow)):
            continue
        glim = effective_buy_limit(int(mapping[gid].get("limit") or 10))
        gvol = resolve_daily_vol(gid, volumes, None, h1)
        gage = fmt_price_age(grow, cur_ts)
        _add_play(
            f"dust:{gid}", "⚠️ IRREVERSIBLE DUST", "DUST_CONVERT", f"{gem_nm} → {dust_mult}× {dust_nm} (⚠️ IRREVERSIBLE)",
            [gem_nm, dust_nm],
            glo, ghi,
            int(dhi * 0.99) * dust_mult, dhi * dust_mult, did, glim,
            _fmt_comp_entry(f"1x {gem_nm}", ghi, glo, 1, fmt_daily_vol(gvol), lim=int(mapping[gid].get("limit") or 10), dvol_int=gvol, age_s=gage),
            finished_low_u=dlo * dust_mult, finished_high_u=dhi * dust_mult,
        )

    # 8. v5.3.8: Active-Effort Potion Crafting (1:1 conservative pricing; Well/Cleansing procs = extra upside)
    for out_nm, out_mult, comps, pnote in POTION_CRAFT_RECIPES:
        oid = name_to_id.get(out_nm.lower())
        if not oid:
            continue
        orow = latest.get(str(oid), {})
        olo = int(orow.get("low") or 0)
        ohi = int(orow.get("high") or 0)
        if ohi <= 0 or (not filter_item_lower and not _is_fresh(orow)):
            continue
        batch_slow = 0
        batch_inst = 0
        max_batches = 2500  # realistic 1-session batch cap
        ok = True
        desc_parts = []
        inv_names = [out_nm]
        bn_cand = None
        for cname, cqty in comps:
            inv_names.append(cname)
            cid = name_to_id.get(cname.lower())
            if not cid:
                ok = False
                break
            crow = latest.get(str(cid), {})
            raw_lo = int(crow.get("low") or 0)
            raw_hi = int(crow.get("high") or 0)
            clo = min(raw_lo, raw_hi) if (raw_lo > 0 and raw_hi > 0) else (raw_lo or raw_hi)
            chi = max(raw_hi, raw_lo) if (raw_hi > 0 and raw_lo > 0) else (raw_hi or raw_lo)
            if clo <= 0 or chi <= 0 or (not filter_item_lower and not _comp_ok(cid, cqty, crow)):
                ok = False
                break
            clim = int(mapping[cid].get("limit") or 1000)
            if clim > 0:
                max_batches = min(max_batches, max(1, clim // max(1, cqty)))
            batch_slow += clo * cqty
            batch_inst += chi * cqty
            cvol_i = resolve_daily_vol(cid, volumes, None, h1)
            cage = fmt_price_age(crow, cur_ts)
            if bn_cand is None or cvol_i < bn_cand[0]:
                bn_cand = (cvol_i, f"{cname} ({fmt_daily_vol(cvol_i)})")
            desc_parts.append(_fmt_comp_entry(f"{cqty}x {cname}", chi, raw_lo, cqty, fmt_daily_vol(cvol_i), lim=clim, dvol_int=cvol_i, age_s=cage, exact_gp=True))
        if not ok or batch_inst <= 0:
            continue
        unit_slow = int(round(batch_slow / float(out_mult)))
        unit_inst = int(round(batch_inst / float(out_mult)))
        total_out_qty = max(1, max_batches * out_mult)
        _add_play(
            f"potcraft:{oid}", "🧪 POTION CRAFT", "POTION_CRAFT", f"{out_nm} (Mix + Well Upside)",
            inv_names,
            unit_slow, unit_inst,
            int(ohi * 0.99), ohi, oid, total_out_qty,
            " + ".join(desc_parts) + f" | {pnote}",
            finished_low_u=olo, finished_high_u=ohi,
            bottleneck_hint=bn_cand[1] if bn_cand else "",
        )

    # 9. v5.3.11: Zero-Charm Obelisk Pouch/Contract -> Scroll Conversion (1x Pouch -> 10x/20x Scrolls)
    # Classifies ARB driver (Cheap Pouch -> Stock for Amlodd VoS vs Scroll Spike -> Convert Now) + exact +20% Amlodd net GP.
    def _h1_mid(iid: int, fallback: int) -> float:
        row_1h = h1.get(str(iid), {}) if h1 else {}
        ah = float(row_1h.get("avgHighPrice") or 0)
        al = float(row_1h.get("avgLowPrice") or 0)
        if ah > 0 and al > 0:
            return (ah + al) / 2.0
        return ah if ah > 0 else (al if al > 0 else float(fallback))

    _amlodd_vos = fetch_amlodd_vos_status()
    _amlodd_tag = _amlodd_vos.get("tag", "")
    _amlodd_live = bool(_amlodd_vos.get("active", False))

    for pouch_nm, scroll_nm, smult in SCROLL_CONVERT_RECIPES:
        pid = name_to_id.get(pouch_nm.lower())
        sid = name_to_id.get(scroll_nm.lower())
        if not pid or not sid:
            continue
        prow = latest.get(str(pid), {})
        srow = latest.get(str(sid), {})
        raw_plo = int(prow.get("low") or 0)
        raw_phi = int(prow.get("high") or 0)
        plo = min(raw_plo, raw_phi) if (raw_plo > 0 and raw_phi > 0) else (raw_plo or raw_phi)
        phi = max(raw_phi, raw_plo) if (raw_phi > 0 and raw_plo > 0) else (raw_phi or raw_plo)
        slo = int(srow.get("low") or 0)
        shi = int(srow.get("high") or 0)
        if plo <= 0 or phi <= 0 or shi <= 0:
            continue
        if not filter_item_lower and (not _is_fresh(srow) or not _comp_ok(pid, 1, prow)):
            continue
        plim = min(2000, effective_buy_limit(int(mapping[pid].get("limit") or 1000)))
        pvol = resolve_daily_vol(pid, volumes, None, h1)
        page = fmt_price_age(prow, cur_ts)

        # Driver classification: Pouch IB vs 1h avg AND Scroll IS/IB vs 1h avg
        p_ref = _h1_mid(pid, phi)
        s_exit_ref_px = slo if slo > 0 else shi
        s_ref = _h1_mid(sid, s_exit_ref_px)
        p_delta = (phi - p_ref) / p_ref if p_ref > 0 else 0.0
        s_delta = (s_exit_ref_px - s_ref) / s_ref if s_ref > 0 else 0.0

        if _amlodd_live:
            driver_tag = "✨ AMLODD LIVE → CONVERT NOW (+20%)"
        elif p_delta <= -0.025 and s_delta >= 0.025:
            driver_tag = "🔥 DOUBLE EDGE (Stock + Convert NOW)"
        elif p_delta <= -0.025 or ((-p_delta) > (s_delta + 0.02) and p_delta < -0.01):
            driver_tag = "📉 CHEAP POUCH → STOCK FOR AMLODD"
        elif s_delta >= 0.025 or (s_delta > (-p_delta + 0.02) and s_delta > 0.01):
            driver_tag = "📈 SCROLL SPIKE → CONVERT NOW"
        else:
            driver_tag = "⚖️ STEADY SPREAD → WAIT FOR AMLODD"

        amlodd_mult = int(round(smult * 1.2))  # 24 for Binding contracts, 12 for standard pouches
        amlodd_is_net = int(math.floor(s_exit_ref_px * 0.98)) * amlodd_mult - phi
        driver_detail = (
            f" | {driver_tag} (Pouch {p_delta*100:+.1f}% vs 1h · Scroll {s_delta*100:+.1f}% vs 1h)"
            f" | {_amlodd_tag}"
            f" | Amlodd {amlodd_mult}× IS-Net: {fmt_gp(amlodd_is_net)}/ea ({fmt_gp(amlodd_is_net * plim)}/{plim:,})"
        )
        _add_play(
            f"scroll:{pid}", "📜 SCROLL CRAFT", "SCROLL_CRAFT", f"{pouch_nm} → {smult}× {scroll_nm} [{driver_tag}]",
            [pouch_nm, scroll_nm],
            plo, phi,
            int(shi * 0.99) * smult, shi * smult, sid, plim,
            _fmt_comp_entry(f"1x {pouch_nm}", phi, raw_plo, 1, fmt_daily_vol(pvol), lim=int(mapping[pid].get("limit") or 1000), dvol_int=pvol, age_s=page, exact_gp=True) + driver_detail,
            finished_low_u=slo * smult, finished_high_u=shi * smult,
        )

    # 10. v5.3.8: Summoning Pouch & Blank Binding Contract Crafting (Banked Charm Monetizer)
    for out_nm, charm_lbl, comps in POUCH_CRAFT_RECIPES:
        oid = name_to_id.get(out_nm.lower())
        if not oid:
            continue
        orow = latest.get(str(oid), {})
        olo = int(orow.get("low") or 0)
        ohi = int(orow.get("high") or 0)
        if ohi <= 0 or (not filter_item_lower and not _is_fresh(orow)):
            continue
        slow_c = 0
        inst_c = 0
        max_qty = 1000  # realistic charm session batch cap
        ok = True
        desc_parts = []
        inv_names = [out_nm]
        bn_cand = None
        for cname, cqty in comps:
            inv_names.append(cname)
            cid = name_to_id.get(cname.lower())
            if not cid:
                ok = False
                break
            crow = latest.get(str(cid), {})
            raw_lo = int(crow.get("low") or 0)
            raw_hi = int(crow.get("high") or 0)
            clo = min(raw_lo, raw_hi) if (raw_lo > 0 and raw_hi > 0) else (raw_lo or raw_hi)
            chi = max(raw_hi, raw_lo) if (raw_hi > 0 and raw_lo > 0) else (raw_hi or raw_lo)
            if clo <= 0 or chi <= 0 or (not filter_item_lower and not _comp_ok(cid, cqty, crow)):
                ok = False
                break
            clim = int(mapping[cid].get("limit") or 1000)
            if cname.lower() != "spirit shards" and clim > 0:
                max_qty = min(max_qty, max(1, clim // max(1, cqty)))
            slow_c += clo * cqty
            inst_c += chi * cqty
            cvol_i = resolve_daily_vol(cid, volumes, None, h1)
            cage = fmt_price_age(crow, cur_ts)
            if bn_cand is None or cvol_i < bn_cand[0]:
                bn_cand = (cvol_i, f"{cname} ({fmt_daily_vol(cvol_i)})")
            desc_parts.append(_fmt_comp_entry(f"{cqty}x {cname}", chi, raw_lo, cqty, fmt_daily_vol(cvol_i), lim=clim, dvol_int=cvol_i, age_s=cage, exact_gp=True))
        if not ok or inst_c <= 0:
            continue
        _add_play(
            f"pouch:{oid}", "🐺 POUCH CRAFT", "POUCH_CRAFT", f"{out_nm} (+1 {charm_lbl})",
            inv_names,
            slow_c, inst_c,
            int(ohi * 0.99), ohi, oid, max_qty,
            " + ".join(desc_parts) + f" + 1x {charm_lbl} | {_amlodd_tag}",
            finished_low_u=olo, finished_high_u=ohi,
            bottleneck_hint=bn_cand[1] if bn_cand else "",
        )

    plays.sort(key=lambda x: -x["inst_net_unit"])
    return plays


# =============================================================================
# ACTIVE OFFER WATCHDOG (FIXED: NO FALSE STOP LOSS WHEN BOUGHT_AT IS BLANK)
# =============================================================================
def run_active_offer_watchdog(
    now_utc: dt.datetime,
    now_str: str,
    cfg: Dict[str, Any],
    mapping: Dict[int, Dict[str, Any]],
    latest: Dict[str, Any],
    volumes: Optional[Dict[str, int]] = None,
) -> Tuple[List[List[Any]], List[List[Any]], List[str]]:
    volumes = volumes or {}
    offers = fetch_remote_csv_dicts(cfg.get("active_offers_csv_url", ""), header_marker="Slot")
    name_to_id = {info["name"].strip().lower(): iid for iid, info in mapping.items() if info.get("name")}
    stop_loss_pct = float(cfg.get("stop_loss_pct", 0.04))
    min_wd_roi = float(cfg.get("watchdog_min_roi", 0.04))
    stale_buy_h = float(cfg.get("stale_buy_cancel_hours", 6.0))
    dip_buy_h = float(cfg.get("dip_buy_cancel_hours", 24.0))
    dip_gap_pct = float(cfg.get("dip_bid_gap_pct", 0.035))
    dip_runaway_pct = float(cfg.get("dip_bid_runaway_pct", 0.18))
    underwater_sell_h = float(cfg.get("underwater_sell_review_hours", 48.0))
    stale_sell_h = float(cfg.get("stale_sell_reprice_hours", 24.0))
    hard_exit_h = float(cfg.get("hard_exit_sell_hours", 72.0))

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

        dvol_str = fmt_daily_vol(resolve_daily_vol(iid, volumes, None, None)) if iid else "N/A"
        placed_ts = int(now_ts - age_h * 3600) if placed_raw else 0
        low_time = int(l_row.get("lowTime") or 0)
        high_time = int(l_row.get("highTime") or 0)
        age_p = fmt_price_age(l_row, now_ts)
        action = "HOLD"
        detail = f"Live IS {live_low:,} / IB {live_high:,} | Vol {dvol_str} | {age_p} | Offer Age {age_h:.1f}h"

        if status == "OPEN_SELL":
            is_patient_gwd_set = item_name.lower() in GWD1_PATIENT_SETS
            gwd_spike_roi = float(cfg.get("gwd1_set_spike_roi", 0.15))
            # 0. v5.3.3: GWD1 Set Spike-Sell alert (live IB jumped >=3% above listed offer)
            if is_patient_gwd_set and offer_price > 0 and live_high >= int(offer_price * 1.03):
                sp_sell = max(1, live_high - 1)
                sp_net = rs3_net_per_item(bought_at, sp_sell, iid) * max(1, qty) if bought_at > 0 else 0
                sp_roi = rs3_net_roi(bought_at, sp_sell, iid) if bought_at > 0 else 0.0
                action = "🚀 SPIKE SELL (GWD1 SET)"
                detail = (
                    f"Set IB spiked to `{live_high:,}` (yours `{offer_price:,}` | {age_p}). "
                    f"Raise/Sell @ `{sp_sell:,}`" + (f" | Est Net **{fmt_gp(sp_net)}** ({sp_roi*100:+.1f}%)" if bought_at > 0 else "")
                )
                alert_rows.append([now_ts, now_str, "OFFER_SPIKE_SELL", item_name, is_f2p, f"[{slot}] {detail}"])
                discord_lines.append(f"• **{slot} — {action}** | {item_name} (×{qty:,}): {detail}")
            # 1. Undercut detection: live_high < offer_price AFTER we placed the offer
            elif offer_price > 0 and live_high > 0 and live_high < offer_price and (placed_ts == 0 or high_time > placed_ts):
                new_sell = max(1, live_high - 1)
                be_sell = rs3_breakeven_sell(bought_at, iid) if bought_at > 0 else 0
                if bought_at > 0:
                    new_net = rs3_net_per_item(bought_at, new_sell, iid) * max(1, qty)
                    new_roi = rs3_net_roi(bought_at, new_sell, iid)
                    if is_patient_gwd_set and (new_roi < gwd_spike_roi or live_high < int(offer_price * 0.96)):
                        action = "🛡️ HOLD SET (PATIENT — WAIT FOR SPIKE)"
                        detail = (
                            f"Set IB dipped to `{live_high:,}` (yours `{offer_price:,}` | {age_p}; {new_roi*100:+.1f}% ROI). "
                            f"Patient GWD1 rule: **HOLD** — do not chase low undercut; wait for spike sell."
                        )
                    elif new_sell < be_sell:
                        if age_h >= underwater_sell_h:
                            action = "🛑 CUT vs HOLD (>48h UNDERWATER)"
                            detail = (
                                f"Underwater {age_h:.0f}h at IB `{live_high:,}` vs BE `{be_sell:,}` ({new_roi*100:+.1f}%). "
                                f"Decide: cut loss @ `{new_sell:,}` to free slot or hold in bank."
                            )
                        else:
                            action = "⬇️ UNDERCUT (HOLD — BELOW BREAK-EVEN)"
                            detail = (
                                f"Undercut at IB `{live_high:,}` (yours `{offer_price:,}` | {age_p}). "
                                f"⚠️ Chasing to `{new_sell:,}` drops below break-even `{be_sell:,}` ({new_roi*100:+.1f}%) — **HOLD**."
                            )
                    elif new_roi < min_wd_roi:
                        action = "⬇️ UNDERCUT (HOLD — ROI < 4%)"
                        detail = (
                            f"Undercut at IB `{live_high:,}` (yours `{offer_price:,}` | {age_p}). "
                            f"Chasing to `{new_sell:,}` leaves only {new_roi*100:+.1f}% (<4% floor) — **HOLD**."
                        )
                    else:
                        action = "⬇️ UNDERCUT"
                        detail = (
                            f"Undercut at IB `{live_high:,}` (yours `{offer_price:,}` | {age_p}). "
                            f"Edit Sell → `{new_sell:,}` | New Net **{fmt_gp(new_net)}** ({new_roi*100:+.1f}%)"
                        )
                else:
                    action = "⬇️ UNDERCUT"
                    detail = f"Undercut at IB `{live_high:,}` (yours `{offer_price:,}` | {age_p}). Edit Sell → `{new_sell:,}`"
                if not action.startswith("🛡️ HOLD SET"):
                    alert_rows.append([now_ts, now_str, "OFFER_UNDERCUT", item_name, is_f2p, f"[{slot}] {detail}"])
                    discord_lines.append(f"• **{slot} — {action}** | {item_name} (×{qty:,}): {detail}")

            # 1b. v5.3.21: 24h/72h Hold-Time Exit Triggers (empirical >72h holds avg negative EV)
            _is_rare_or_bond = any(k in item_name.lower() for k in ("santa hat", "partyhat", "h'ween", "halloween", "pumpkin", "dye", "bond", "black nails"))
            if (not is_patient_gwd_set) and (not _is_rare_or_bond) and age_h >= hard_exit_h:
                _hx_p = max(1, live_high - 1) if live_high > 0 else offer_price
                _hx_be = rs3_breakeven_sell(bought_at, iid) if bought_at > 0 else 0
                action = "🛑 >72h DEAD SLOT — EXIT"
                detail = (
                    f"Held {age_h:.0f}h (>{hard_exit_h:.0f}h hard cap | Live IB `{live_high:,}`"
                    + (f" vs BE `{_hx_be:,}`" if _hx_be > 0 else "")
                    + f"). Exit @ `{_hx_p:,}` to recycle slot & capital."
                )
                alert_rows.append([now_ts, now_str, "OFFER_TIME_STOP_72H", item_name, is_f2p, f"[{slot}] {detail}"])
                discord_lines.append(f"• **{slot} — {action}** | {item_name} (×{qty:,}): {detail}")
            elif (not is_patient_gwd_set) and (not _is_rare_or_bond) and age_h >= stale_sell_h and live_high > 0 and offer_price > live_high and not action.startswith("⬇️") and not action.startswith("🛑"):
                _st_p = max(1, live_high - 1)
                _st_be = rs3_breakeven_sell(bought_at, iid) if bought_at > 0 else 0
                action = "⏱️ >24h STALE SELL — TRIM TO IB"
                detail = (
                    f"Sitting {age_h:.0f}h above live IB `{live_high:,}` (yours `{offer_price:,}`"
                    + (f" | BE `{_st_be:,}`" if _st_be > 0 else "")
                    + f"). Trim to `{_st_p:,}` to recycle slot before 72h cliff."
                )
                alert_rows.append([now_ts, now_str, "OFFER_STALE_24H", item_name, is_f2p, f"[{slot}] {detail}"])
                discord_lines.append(f"• **{slot} — {action}** | {item_name} (×{qty:,}): {detail}")

            # 2. Only trigger STOP LOSS when real Bought_At cost basis is entered (skip patient GWD1 sets)!
            if bought_at > 0 and live_low > 0 and not is_patient_gwd_set:
                drawdown = (live_low - bought_at) / float(bought_at)
                if drawdown <= -stop_loss_pct and (live_high == 0 or live_high < offer_price * 0.96):
                    action = "PRICE DROPPING"
                    detail = f"Price dropping ({drawdown*100:.1f}% below your {bought_at:,} cost | Live IS {live_low:,} / IB {live_high:,} | Vol {dvol_str}) — hold or cut losses?"
                    alert_rows.append([now_ts, now_str, "OFFER_PRICE_DROPPING", item_name, is_f2p, f"[{slot}] {detail}"])
                    discord_lines.append(f"• **{slot} — PRICE DROPPING** | {item_name} (×{qty:,}): {detail}")
        elif status == "OPEN_BUY":
            horizon_h = float(parse_num(row.get("Horizon_H"), 0.0))
            notes_l = str(row.get("Notes", "") or "").lower()
            gap_below_is = ((live_low - offer_price) / float(live_low)) if (live_low > offer_price > 0) else 0.0
            is_dip_bid = (
                gap_below_is >= dip_gap_pct
                or horizon_h >= 12.0
                or any(k in notes_l for k in ("dip", "lowball", "overnight", "fast exit", "greedy"))
            )
            eff_stale_h = horizon_h if horizon_h > 0 else (dip_buy_h if is_dip_bid else stale_buy_h)

            if age_h >= eff_stale_h:
                action = "CANCEL BUY"
                detail = f"Unfilled {age_h:.1f}h (>{eff_stale_h:.0f}h limit | Vol {dvol_str}) — cancel & redeploy slot"
                alert_rows.append([now_ts, now_str, "OFFER_CANCEL_BUY", item_name, is_f2p, f"[{slot}] {detail}"])
                discord_lines.append(f"• **{slot} — CANCEL BUY** | {item_name} (×{qty:,}): {detail}")
            elif is_dip_bid and gap_below_is > dip_runaway_pct and not (live_high > 0 and live_low > live_high):
                action = "CANCEL BUY"
                detail = f"Market ran +{gap_below_is*100:.1f}% above dip bid (IS `{live_low:,}` vs yours `{offer_price:,}` | Vol {dvol_str}) — cancel & redeploy"
                alert_rows.append([now_ts, now_str, "OFFER_CANCEL_BUY", item_name, is_f2p, f"[{slot}] {detail}"])
                discord_lines.append(f"• **{slot} — CANCEL BUY** | {item_name} (×{qty:,}): {detail}")
            elif is_dip_bid and gap_below_is >= dip_gap_pct and not (live_high > 0 and live_low > live_high):
                action = "HOLD DIP BID"
                detail = f"Resting {gap_below_is*100:.1f}% below IS `{live_low:,}` (waiting for wick/dump | {age_h:.1f}h/{eff_stale_h:.0f}h | Vol {dvol_str})"
            elif offer_price > 0 and live_low > offer_price and (placed_ts == 0 or low_time > placed_ts) and not (live_high > 0 and live_low > live_high):
                new_buy = live_low + 1
                if live_high > new_buy:
                    new_net = rs3_net_per_item(new_buy, live_high, iid) * max(1, qty)
                    new_roi = rs3_net_roi(new_buy, live_high, iid)
                    if new_roi < min_wd_roi:
                        if is_dip_bid:
                            action = "HOLD DIP BID"
                            detail = f"IS `{live_low:,}` ({gap_below_is*100:.1f}% above dip bid); chasing leaves {new_roi*100:+.1f}% (<4% floor) — holding trap."
                        else:
                            action = "⬆️ OUTBID (HOLD/CANCEL — ROI < 4%)"
                            detail = (
                                f"Outbid at IS `{live_low:,}` (yours `{offer_price:,}` | {age_p}). "
                                f"⚠️ Chasing to `{new_buy:,}` leaves only {new_roi*100:+.1f}% (<4% floor) — **HOLD / CANCEL**."
                            )
                            alert_rows.append([now_ts, now_str, "OFFER_OUTBID", item_name, is_f2p, f"[{slot}] {detail}"])
                            discord_lines.append(f"• **{slot} — {action}** | {item_name} (×{qty:,}): {detail}")
                    else:
                        action = "⬆️ OUTBID"
                        detail = (
                            f"Outbid at IS `{live_low:,}` (yours `{offer_price:,}` | {age_p}). "
                            f"Edit Buy → `{new_buy:,}` | Est Net **{fmt_gp(new_net)}** ({new_roi*100:+.1f}% vs IB `{live_high:,}`)"
                        )
                        alert_rows.append([now_ts, now_str, "OFFER_OUTBID", item_name, is_f2p, f"[{slot}] {detail}"])
                        discord_lines.append(f"• **{slot} — {action}** | {item_name} (×{qty:,}): {detail}")
                else:
                    action = "⬆️ OUTBID"
                    detail = f"Outbid at IS `{live_low:,}` (yours `{offer_price:,}` | {age_p}). Edit Buy → `{new_buy:,}`"
                    alert_rows.append([now_ts, now_str, "OFFER_OUTBID", item_name, is_f2p, f"[{slot}] {detail}"])
                    discord_lines.append(f"• **{slot} — {action}** | {item_name} (×{qty:,}): {detail}")
            elif not is_dip_bid and live_low > 0 and live_high > 0:
                live_roi = rs3_net_roi(live_low, live_high, iid)
                if live_roi < 0.015 and offer_price < live_low * 0.85:
                    action = "CANCEL BUY"
                    detail = f"Margin gone ({live_roi*100:.1f}% net after 2% tax | Live {live_low:,}→{live_high:,} | Vol {dvol_str})"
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
    volumes: Optional[Dict[str, int]] = None,
) -> Tuple[List[List[Any]], List[List[Any]], List[List[Any]], List[List[Any]]]:
    volumes = volumes or {}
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
    _sg_bl_fs = load_self_grade_blacklist(min_samples=3, max_wr=0.35)
    for iid, info in mapping.items():
        if iid == BOND_ITEM_ID or iid in _sg_bl_fs:
            continue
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
        raw_limit_4h = int(info.get("limit") or 100)
        limit_4h = effective_buy_limit(raw_limit_4h)
        is_f2p = "F2P" if info.get("members") is False else "P2P"

        if lo <= 0 or hi <= lo or vol_1h < 50:
            continue
        if is_single_print_spike(l_row, h_row):
            continue  # v5.1.0: block 1-unit instabuy traps

        # Flash Dump Sniper (realistic fill cap: max 20% of 4h limit AND 50% of 1h volume)
        if avg_lo > 0 and lo < avg_lo * (1.0 - float(cfg["flash_dump_min_drop_pct"])):
            drop_pct = (lo - avg_lo) / float(avg_lo)
            max_by_bank = (bankroll // lo) if lo > 0 else 0
            lim_20 = max(1, int(limit_4h * 0.20))
            vol_50 = max(1, int(vol_1h * 0.50))
            qty_dump = min(limit_4h, max_by_bank, lim_20, vol_50)
            # Conservative exit cap: never value Flash Dump profit on a thin-book spiked IB above 1h avg
            eff_exit = min(hi, avg_hi) if avg_hi > 0 else min(hi, avg_lo)
            if avg_lo > 0:
                eff_exit = min(eff_exit, int(avg_lo * 1.50))
            est_upside = rs3_net_per_item(lo, eff_exit, iid) * qty_dump
            if qty_dump >= 1 and eff_exit > lo and est_upside >= int(cfg["flash_dump_min_net_gp"]):
                dvol_f = resolve_daily_vol(iid, volumes, None, h1)
                flash_alerts.append([
                    now_ts, now_str, "FLASH_DUMP", name, is_f2p,
                    f"Dropped {drop_pct*100:.1f}% vs 1h avg | Est Exit {eff_exit:,} (IB {hi:,}) | Low {lo:,} (1h avg {avg_lo:,}) | Est +{fmt_gp(est_upside)} (~{qty_dump:,} fill of {limit_4h:,} lim) | Vol {fmt_daily_vol(dvol_f)}"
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

        # Uncapped slot GP — bounded ONLY by bankroll, buy limit, and TWO-SIDED 1h liquidity
        if v_lo <= 0 or v_hi <= 0:
            continue
        flow = v_hi / float(v_lo)
        thin_vol = min(v_lo, v_hi)

        # v5.3.21: Enforce 4B min directional capital (15M), <=25% daily vol cap, and >50k/d commodity target cap
        dvol_i = resolve_daily_vol(iid, volumes, None, h1)
        _min_dir_cap = int(cfg.get("directional_min_capital_gp", 15_000_000))
        _hv_vol_f = float(cfg.get("high_vol_commodity_daily_vol", 50_000))
        _hv_pct_f = float(cfg.get("high_vol_commodity_max_target_pct", 0.05))
        if dvol_i >= _hv_vol_f and buy_t > 0:
            sell_t = min(sell_t, int(buy_t * (1.0 + _hv_pct_f)))
            net_item = rs3_net_per_item(buy_t, sell_t, iid)
            roi = rs3_net_roi(buy_t, sell_t, iid)
        _dvol_cap_qty = max(1, int(dvol_i * vol_cap)) if dvol_i > 0 else limit_4h

        # Fast 4h sizing
        qty_fast = min(limit_4h, int(thin_vol * 4 * vol_cap), _dvol_cap_qty, bankroll // buy_t)
        if qty_fast > 0 and (qty_fast * buy_t) >= _min_dir_cap:
            net_fast = qty_fast * net_item
            if net_fast >= f_min_gp and roi >= f_min_roi:
                est_fill_h = max(0.5, min(4.0, qty_fast / max(1.0, thin_vol * vol_cap)))
                gp_hr = net_fast / est_fill_h
                is_thin_f = (lo > 0 and hi > int(lo * 2.0))
                hmode = classify_horizon(est_fill_h, is_thin=is_thin_f)
                age_s = fmt_price_age(l_row, now_ts)
                tag = f"{hmode} | {'BUY NOW' if flow >= 0.75 else 'CAUTION (Dumping)'} | {p_count}x"
                rank_fast = gp_hr * (1.0 if flow >= 0.75 else 0.45)
                fast_cands.append((rank_fast, [
                    now_str, "", name, tag, buy_t, sell_t, qty_fast, qty_fast * buy_t,
                    net_fast, f"{roi*100:.2f}%", f"{fmt_gp(gp_hr)}/slot-hr | {fmt_vol_lim(dvol_i, raw_limit_4h)} | {age_s} | Flow:{flow:.2f}x | EstFill:{est_fill_h:.1f}h"
                ]))

        # Swing 8-12h sizing (uncapped slot GP, <=25% daily vol & >=15M directional capital)
        mult = float(cfg.get("overnight_limit_multiplier_max", 3.0))
        qty_swing = min(int(limit_4h * mult), int(thin_vol * 10 * vol_cap), _dvol_cap_qty, bankroll // buy_t)
        if qty_swing > 0 and (qty_swing * buy_t) >= _min_dir_cap:
            net_swing = qty_swing * net_item
            if net_swing >= s_min_gp and roi >= s_min_roi:
                est_fill_h = max(1.5, min(10.0, qty_swing / max(1.0, thin_vol * vol_cap)))
                gp_hr = net_swing / est_fill_h
                is_thin_s = (lo > 0 and hi > int(lo * 2.0))
                hmode_s = classify_horizon(est_fill_h, is_thin=is_thin_s)
                age_s = fmt_price_age(l_row, now_ts)
                tag = f"{hmode_s} | {'BUY NOW (Overnight)' if flow >= 0.70 else 'WAIT (Dumping)'} | {p_count}x"
                rank_swing = net_swing * (1.0 if flow >= 0.70 else 0.45)
                swing_cands.append((rank_swing, [
                    now_str, "", name, tag, buy_t, sell_t, qty_swing, qty_swing * buy_t,
                    net_swing, f"{roi*100:.2f}%", f"{fmt_gp(gp_hr)}/slot-hr | {fmt_vol_lim(dvol_i, raw_limit_4h)} | {age_s} | Flow:{flow:.2f}x | EstFill:{est_fill_h:.1f}h"
                ]))

        cat_qty = qty_fast if qty_fast > 0 else 0
        full_net = cat_qty * net_item
        if cat_qty > 0 and full_net >= f_min_gp:
            cat_rows.append((full_net, [
                now_str, "LIQUID_SWING", name, is_f2p, buy_t, sell_t, cat_qty,
                cat_qty * buy_t, full_net, f"{roi*100:.2f}%", vol_1h, f"{p_count}x"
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


def scan_decant_arb(
    now_str: str,
    mapping: Dict[int, Dict[str, Any]],
    latest: Dict[str, Any],
    h1: Dict[str, Any],
    filter_item_lower: Optional[str] = None,
    volumes: Optional[Dict[str, int]] = None,
    cfg: Optional[Dict[str, Any]] = None,
) -> List[List[Any]]:
    """All-dose decant arbitrage: (1)/(2)/(3)->(4) vials, (1)-(5)->(6) flasks, and (1)-(4) vials + Potion flask -> (6) flasks."""
    volumes = volumes or {}
    cur_ts = int(time.time())
    max_age_sec = 3600  # v5.3.7: 60m side-specific freshness gate for consumables

    def _fresh_buy(row: Dict[str, Any]) -> bool:
        ht = int(row.get("highTime") or 0)
        return ht > 0 and (cur_ts - ht) <= max_age_sec

    def _fresh_sell(row: Dict[str, Any]) -> bool:
        lt = int(row.get("lowTime") or 0)
        return lt > 0 and (cur_ts - lt) <= max_age_sec

    by_name = {info["name"].strip().lower(): (iid, info) for iid, info in mapping.items() if info.get("name")}
    pf_entry = by_name.get("potion flask")
    pf_row = latest.get(str(pf_entry[0]), {}) if pf_entry else {}
    _pf_lo = int(pf_row.get("low") or 0) if pf_entry else 0
    _pf_hi = int(pf_row.get("high") or 0) if pf_entry else 0
    pf_cost_slow = min(_pf_lo, _pf_hi) if (_pf_lo > 0 and _pf_hi > 0) else (_pf_lo or _pf_hi)
    pf_cost_ib = max(_pf_hi, _pf_lo) if (_pf_hi > 0 and _pf_lo > 0) else (_pf_hi or _pf_lo)
    best_by_output: Dict[int, Tuple[float, List[Any]]] = {}
    all_filtered: List[Tuple[float, List[Any]]] = []

    def _eval_ratio(
        label: str,
        in_entry: Tuple[int, Dict[str, Any]],
        out_entry: Tuple[int, Dict[str, Any]],
        in_per_set: int,
        out_per_set: int,
        extra_slow_per_out: int = 0,
        extra_ib_per_out: int = 0,
    ) -> None:
        id_in, info_in = in_entry
        id_out, info_out = out_entry
        nm_in = str(info_in.get("name", ""))
        nm_out = str(info_out.get("name", ""))
        if filter_item_lower and filter_item_lower not in (nm_in.lower(), nm_out.lower()):
            return
        in_row = latest.get(str(id_in), {})
        out_row = latest.get(str(id_out), {})
        # v5.3.7: Input component MUST have fresh highTime (<=60m) so it actually fills at IB
        if not filter_item_lower and (not _fresh_buy(in_row)):
            return
        if not filter_item_lower and extra_ib_per_out > 0 and pf_entry and (not _fresh_buy(pf_row)):
            return

        _raw_in_lo = int(in_row.get("low") or 0)
        _raw_in_hi = int(in_row.get("high") or 0)
        buy_in_slow = min(_raw_in_lo, _raw_in_hi) if (_raw_in_lo > 0 and _raw_in_hi > 0) else (_raw_in_lo or _raw_in_hi)
        # v5.3.7: Inverted-spread protection — never price input IB below its own IS
        buy_in_ib = max(_raw_in_hi, _raw_in_lo) if (_raw_in_hi > 0 and _raw_in_lo > 0) else (_raw_in_hi or _raw_in_lo)
        sell_out_lo = int(out_row.get("low") or 0)
        sell_out_hi = int(out_row.get("high") or 0)
        if buy_in_ib <= 0 or sell_out_hi <= 0:
            return

        # Anti-ghost thin-spread guard: reject 1-off spiked IB (>1.6x IS or missing IS)
        if not filter_item_lower:
            if sell_out_lo <= 0 or sell_out_hi > int(sell_out_lo * 1.60):
                return
            if buy_in_slow > 0 and buy_in_ib > int(buy_in_slow * 2.00):
                return

        in_dvol = resolve_daily_vol(id_in, volumes, None, h1)
        out_dvol = resolve_daily_vol(id_out, volumes, None, h1)
        h1_in_hi = int((h1.get(str(id_in), {}) or {}).get("highPriceVolume") or 0)
        h1_out_lo = int((h1.get(str(id_out), {}) or {}).get("lowPriceVolume") or 0)
        is_thin_dose_vial = ("(1)" in nm_in or "(2)" in nm_in) and ("flask" not in nm_in.lower())
        if not filter_item_lower:
            # v5.3.20: Active volume + 1h order-book depth gate (kills dead flasks <1,500/d & thin vials <1,000/d)
            min_in_dvol = 1000 if is_thin_dose_vial else 500
            min_out_dvol = 1500 if ("flask" in nm_out.lower()) else 1000
            min_h1_in = 100 if is_thin_dose_vial else 50
            if in_dvol < min_in_dvol or out_dvol < min_out_dvol:
                return
            if h1_in_hi < min_h1_in:
                return

        # v5.3.7: Instant-dump realistic batch sizing — cap at 10% of daily vol & 2x 1h IS depth
        lim = int(info_in.get("limit") or 2500)
        in_qty_cap = min(lim, max(in_per_set, int(in_dvol * 0.10))) if in_dvol > 0 else lim
        out_qty_cap = max(out_per_set, int(out_dvol * 0.10)) if out_dvol > 0 else lim
        if h1_out_lo > 0 and not filter_item_lower:
            out_qty_cap = min(out_qty_cap, max(out_per_set, h1_out_lo * 2))
        sets = min(in_qty_cap // max(1, in_per_set), out_qty_cap // max(1, out_per_set))
        if sets <= 0:
            return

        sell_after_tax = sell_out_hi - rs3_ge_tax(sell_out_hi, id_out)
        eff_out_lo = min(sell_out_lo, sell_out_hi) if (sell_out_lo > 0 and sell_out_hi > 0) else sell_out_lo
        is_after_tax = (eff_out_lo - rs3_ge_tax(eff_out_lo, id_out)) if eff_out_lo > 0 else 0

        # Evaluate INSTANT decant (instabuy input + flask -> sell finished)
        inst_cap = sets * (in_per_set * buy_in_ib + out_per_set * extra_ib_per_out)
        slip_cap = int(inst_cap * 1.015)  # +1.5% IB input slippage stress buffer
        gross_hi = sets * out_per_set * sell_after_tax
        gross_lo = sets * out_per_set * is_after_tax if is_after_tax > 0 else 0
        inst_net = gross_hi - inst_cap
        inst_roi = inst_net / float(inst_cap) if inst_cap > 0 else -1.0
        quick_net = (gross_lo - inst_cap) if gross_lo > 0 else -1
        quick_roi = (quick_net / float(inst_cap)) if (gross_lo > 0 and inst_cap > 0) else -1.0
        _dec_cfg = cfg or DEFAULT_CONFIG
        _dec_inst_min = int(_dec_cfg.get("instant_arb_min_net_gp", 1_000_000))
        _dec_slow_min = int(_dec_cfg.get("slow_arb_min_net_gp", 5_000_000))
        floor_safe = (
            _fresh_sell(out_row)
            and (h1_out_lo >= 50 or bool(filter_item_lower))
            and (gross_lo > slip_cap)
            and (quick_net >= _dec_inst_min)
            and (quick_roi >= 0.025)
        )
        big_slow_ok = (
            _fresh_buy(out_row)
            and (inst_net >= _dec_slow_min)
            and (inst_roi >= 0.18)
        )

        # Clamp inverted-spread slow-buy prices so Slow-Buy Tot never exceeds IB Tot
        buy_in_slow_eff = min(buy_in_ib, buy_in_slow) if buy_in_slow > 0 else buy_in_ib
        extra_slow_eff = min(extra_ib_per_out, extra_slow_per_out) if extra_slow_per_out > 0 else extra_ib_per_out
        slow_cap = sets * (in_per_set * buy_in_slow_eff + out_per_set * extra_slow_eff) if buy_in_slow_eff > 0 else 0
        slow_net = (gross_hi - slow_cap) if slow_cap > 0 else -1
        slow_roi = (slow_net / float(slow_cap)) if slow_cap > 0 else -1.0

        # v5.3.7: Tier 1 = Quick-Sell IS-Safe (ranked by Quick-Sell GP); Tier 2 = Big Slow-Sell Exception (>=18% ROI & >=1.5M)
        is_instant = floor_safe or big_slow_ok
        if floor_safe:
            mode_tag = "⚡ INSTANT [IS-SAFE]"
            use_buy = buy_in_ib
            use_cap = inst_cap
            use_net = quick_net
            use_roi = quick_roi
            rank_score = float(quick_net) * 1.50
        elif big_slow_ok:
            mode_tag = "🐢 BIG SLOW-SELL"
            use_buy = buy_in_ib
            use_cap = inst_cap
            use_net = inst_net
            use_roi = inst_roi
            rank_score = float(inst_net) * 0.65
        elif filter_item_lower and inst_net > 0:
            mode_tag = "⚡ INSTANT [IS-SAFE]" if (gross_lo > inst_cap) else "🐢 BIG SLOW-SELL"
            use_buy = buy_in_ib
            use_cap = inst_cap
            use_net = quick_net if (gross_lo > inst_cap) else inst_net
            use_roi = quick_roi if (gross_lo > inst_cap) else inst_roi
            rank_score = float(use_net)
        else:
            return

        v_in = int((h1.get(str(id_in), {}).get("lowPriceVolume") or 0) + (h1.get(str(id_in), {}).get("highPriceVolume") or 0))
        v_out = int((h1.get(str(id_out), {}).get("lowPriceVolume") or 0) + (h1.get(str(id_out), {}).get("highPriceVolume") or 0))
        fin_spread = f"IS {sell_out_lo:,} / IB {sell_out_hi:,}" if sell_out_lo > 0 else f"IS N/A / IB {sell_out_hi:,}"
        vol_pair = f"In {fmt_daily_vol(in_dvol)} / Out {fmt_daily_vol(out_dvol)}"
        qty_in = sets * in_per_set
        qty_out = sets * out_per_set
        pf_use = pf_cost_ib if is_instant else pf_cost_slow
        flask_note = f"+{qty_out:,}× Potion flask @ {pf_use:,}" if extra_ib_per_out > 0 else ""
        in_vol_s = fmt_daily_vol(in_dvol)
        out_vol_s = fmt_daily_vol(out_dvol)
        pf_dvol = resolve_daily_vol(pf_entry[0], volumes, None, h1) if pf_entry else 0
        pf_vol_s = fmt_daily_vol(pf_dvol) if pf_entry else "N/A"
        cur_ts_dec = int(time.time())
        in_lim_raw = int(mapping.get(id_in, {}).get("limit") or 1000)
        out_lim_raw = int(mapping.get(id_out, {}).get("limit") or 1000)
        pf_lim_raw = int(mapping.get(pf_entry[0], {}).get("limit") or 1000) if pf_entry else 1000
        in_meta = fmt_vol_lim_inline(in_dvol, in_lim_raw, fmt_price_age(latest.get(str(id_in), {}), cur_ts_dec))
        out_meta = fmt_vol_lim_inline(out_dvol, out_lim_raw, fmt_price_age(latest.get(str(id_out), {}), cur_ts_dec))
        pf_meta = fmt_vol_lim_inline(pf_dvol, pf_lim_raw, fmt_price_age(latest.get(str(pf_entry[0]), {}), cur_ts_dec)) if pf_entry else "Vol `N/A`"
        buy_mode = "Instabuy" if is_instant else "Slow-Buy"
        dq_net = (sets * out_per_set * is_after_tax) - use_cap if is_after_tax > 0 else None
        dq_roi = (dq_net / float(use_cap)) if (dq_net is not None and use_cap > 0) else 0.0
        ds_net = (sets * out_per_set * sell_after_tax) - use_cap
        ds_roi = (ds_net / float(use_cap)) if use_cap > 0 else 0.0
        if dq_net is not None:
            dq_sign = "+" if dq_net >= 0 else ""
            q_line = f"  · Quick Sell (Dump @ IS `{sell_out_lo:,}`): **{dq_sign}{fmt_gp(dq_net)}** ({dq_roi*100:+.2f}%)\n"
        else:
            q_line = "  · Quick Sell (Dump @ IS `N/A`)\n"
        ds_sign = "+" if ds_net >= 0 else ""
        s_line = f"  · Slow Sell (@ IB `{sell_out_hi:,}`): **{ds_sign}{fmt_gp(ds_net)}** ({ds_roi*100:+.2f}%)\n"

        dec_save_tot = max(0, inst_cap - slow_cap) if (inst_cap > 0 and slow_cap > 0) else 0
        tot_line = (
            f"  ↳ **Comps (IB Tot {fmt_gp(inst_cap)}, Slow-Buy Tot {fmt_gp(slow_cap)} — save {fmt_gp(dec_save_tot)} slow):**\n"
            if (inst_cap > 0 and slow_cap > 0) else ""
        )

        if buy_in_slow > 0:
            in_save = max(0, (buy_in_ib - buy_in_slow) * qty_in)
            in_save_s = f" *(save {fmt_gp(in_save) if in_save > 0 else '0'} slow)*"
            in_spread_s = f"IB `{buy_in_ib:,}` / IS `{buy_in_slow:,}`{in_save_s}"
        else:
            in_spread_s = f"IB `{buy_in_ib:,}` / IS `N/A`"

        if extra_ib_per_out > 0:
            if pf_cost_slow > 0:
                pf_save = max(0, (pf_cost_ib - pf_cost_slow) * qty_out)
                pf_save_s = f" *(save {fmt_gp(pf_save) if pf_save > 0 else '0'} slow)*"
                pf_spread_s = f"IB `{pf_cost_ib:,}` / IS `{pf_cost_slow:,}`{pf_save_s}"
            else:
                pf_spread_s = f"IB `{pf_cost_ib:,}` / IS `N/A`"
            step_desc = (
                q_line + s_line + tot_line
                + f"  · Buy `{qty_in:,}×` **{nm_in}** ({buy_mode}: {in_spread_s} · {in_meta})\n"
                + f"  · Buy `{qty_out:,}×` **Potion flask** ({buy_mode}: {pf_spread_s} · {pf_meta})\n"
                + f"  · Decant (Max Guild) → `{qty_out:,}×` **{nm_out}** | Spread `{fin_spread}` ({out_meta})"
            )
        else:
            step_desc = (
                q_line + s_line + tot_line
                + f"  · Buy `{qty_in:,}×` **{nm_in}** ({buy_mode}: {in_spread_s} · {in_meta})\n"
                + f"  · Decant (Max Guild) → `{qty_out:,}×` **{nm_out}** | Spread `{fin_spread}` ({out_meta})"
            )
        if is_instant and floor_safe:
            dec_win = 94 if min(in_dvol, out_dvol) >= 500 else 90
        elif is_instant:
            dec_win = 84 if out_dvol >= 500 else 78
        else:
            dec_win = 68 if in_dvol >= 500 else 60
        row = [
            now_str,
            f"{mode_tag} | {label}",
            use_buy,
            sell_out_hi,
            qty_in,
            qty_out,
            use_cap,
            use_net,
            f"{use_roi*100:.2f}%",
            min(v_in, v_out),
            fin_spread,
            vol_pair,
            flask_note,
            step_desc,
            dec_win,
        ]
        if filter_item_lower:
            all_filtered.append((rank_score, row))
        else:
            prev = best_by_output.get(id_out)
            if prev is None or rank_score > prev[0]:
                best_by_output[id_out] = (rank_score, row)

    for base in DECANT_POTIONS:
        bl = base.lower()
        p4 = by_name.get(f"{bl} (4)")
        # 1. Vials: (1)->(4) [4:1], (2)->(4) [2:1], (3)->(4) [4:3]
        if p4:
            for d_in, in_q, out_q in [(1, 4, 1), (2, 2, 1), (3, 4, 3)]:
                pin = by_name.get(f"{bl} ({d_in})")
                if pin:
                    _eval_ratio(f"{base} ({d_in})→(4)", pin, p4, in_q, out_q)

        # Find matching 6-dose flask name (e.g. "Saradomin brew flask (6)" or "Super restore flask (6)")
        flask_base = bl[:-7].strip() if bl.endswith(" potion") else bl
        f6 = by_name.get(f"{flask_base} flask (6)") or by_name.get(f"{bl} flask (6)")
        if f6:
            # 2. Partial flasks (1)-(5) -> (6)
            for d_in, in_q, out_q in [(1, 6, 1), (2, 3, 1), (3, 2, 1), (4, 3, 2), (5, 6, 5)]:
                fin = by_name.get(f"{flask_base} flask ({d_in})") or by_name.get(f"{bl} flask ({d_in})")
                if fin:
                    _eval_ratio(f"{base} flask ({d_in})→(6)", fin, f6, in_q, out_q)
            # 3. Vials (1)-(4) + empty Potion flask -> (6) flask
            if pf_cost_ib > 0:
                for d_in, in_q, out_q in [(1, 6, 1), (2, 3, 1), (3, 2, 1), (4, 3, 2)]:
                    pin = by_name.get(f"{bl} ({d_in})")
                    if pin:
                        _eval_ratio(
                            f"{base} ({d_in})+Flask→(6)",
                            pin,
                            f6,
                            in_q,
                            out_q,
                            extra_slow_per_out=pf_cost_slow,
                            extra_ib_per_out=pf_cost_ib,
                        )

    out = all_filtered if filter_item_lower else list(best_by_output.values())
    out.sort(key=lambda x: -x[0])
    return [r[1] for r in out]


def scan_machine_arb(now_str: str, mapping: Dict[int, Dict[str, Any]], latest: Dict[str, Any], h1: Dict[str, Any]) -> List[List[Any]]:
    """v5.3.23: Post-Nov 23, 2026 Late-Game Rebalance & Fort Forinthry T3 Workshop (200 power):
    - 3x Auto Disassembler mk. II (120 power, 180/hr = 30,240/wk, 230 chg/hr per machine)
    - 1x Alchemiser mk. II (55 power, capped at 1 machine, 15/hr = 2,520/wk, 120 chg/hr)
    - Removed phantom Simple parts from Archaeology materials (only logs credit Simple parts)."""
    by_name = {info["name"].strip().lower(): iid for iid, info in mapping.items() if info.get("name")}

    def _live_sell(item_nm: str, fallback: int) -> int:
        iid = by_name.get(item_nm.lower())
        if not iid:
            return fallback
        row = latest.get(str(iid), {})
        lo = int(row.get("low") or 0)
        hi = int(row.get("high") or 0)
        return lo if lo > 0 else (hi if hi > 0 else fallback)

    def _live_buy(item_nm: str, fallback: int) -> int:
        iid = by_name.get(item_nm.lower())
        if not iid:
            return fallback
        row = latest.get(str(iid), {})
        hi = int(row.get("high") or 0)
        lo = int(row.get("low") or 0)
        return hi if hi > 0 else (lo if lo > 0 else fallback)

    # Live net-of-2%-tax component values from GE crates & empty divine charges
    hist_crate_px = _live_sell("Large crate (historic components)", 8_600_000)
    clas_crate_px = _live_sell("Large crate (classic components)", 14_000_000)
    empty_chg_px = _live_sell("Divine charge (empty)", 20_000)
    div_chg_px = _live_buy("Divine charge", 58_500)
    nat_rune_px = _live_buy("Nature rune", 340)

    hist_val = (hist_crate_px * 0.98) / 1000.0
    clas_val = (clas_crate_px * 0.98) / 1000.0
    simp_val = (empty_chg_px * 0.98) / 20.0
    charge_gp = div_chg_px / 3000.0  # 1 Divine charge = 3,000 machine charges

    # 3x Auto Disassembler mk. II (120 power, pairs with 1x Alchemiser = 175/200 power):
    # 180/hr = 4,320/day = 30,240/wk; 230 charges/hr per DA mk. II => 3.833 charges/item
    da_charge_per_item = (230.0 / 60.0) * charge_gp

    # Expected yield per disassembly at 99+ Invention (effective after junk reduction):
    # (item_name, historic_per_da, classic_per_da, simple_per_da, fallback_gross_gp, note)
    da_specs: List[Tuple[str, float, float, float, float, str]] = [
        ("Yew logs", 0.0, 0.0, 0.80, 780.0, "Top Simple parts -> Empty/Full Divine Charges"),
        ("Maple logs", 0.0, 0.0, 0.73, 710.0, "Budget Simple parts -> Empty/Full Divine Charges"),
        ("Magic logs", 0.0, 0.0, 0.85, 830.0, "High Simple parts -> Empty/Full Divine Charges"),
        ("White marble", 0.16, 0.04, 0.0, 1900.0, "Arch Historic/Classic crate play (0 Simple parts)"),
        ("Soapstone", 0.16, 0.04, 0.0, 1900.0, "Arch Historic/Classic crate play (0 Simple parts)"),
        ("Third Age iron", 0.14, 0.035, 0.0, 1660.0, "Liquid Arch Historic/Classic crate play"),
        ("Imperial steel", 0.14, 0.035, 0.0, 1660.0, "Liquid Arch Historic/Classic crate play"),
        ("Goldrune", 0.14, 0.035, 0.0, 1660.0, "Arch Historic/Classic crate play"),
        ("Orthenglass", 0.14, 0.035, 0.0, 1660.0, "Arch Historic/Classic crate play"),
        ("Samite silk", 0.12, 0.03, 0.0, 1420.0, "Self-funds Padded parts for Large crates"),
        ("Ancient vis", 0.14, 0.035, 0.0, 1660.0, "Arch Historic/Classic crate play"),
    ]

    da_rows: List[Tuple[float, List[Any]]] = []
    for item_name, h_y, c_y, s_y, fb_gross, note in da_specs:
        iid = by_name.get(item_name.lower())
        if not iid:
            continue
        buy = int(latest.get(str(iid), {}).get("high") or 0)
        if buy <= 0:
            continue
        live_gross = (h_y * hist_val) + (c_y * clas_val) + (s_y * simp_val)
        gross_used = live_gross if live_gross > 0 else fb_gross
        net_item = round(gross_used - buy - da_charge_per_item, 1)
        if net_item > 50:
            daily = round(net_item * 4320)
            weekly = daily * 7  # 30,240 items/wk across 3x DA mk. II
            out_lbl = (
                f"Hist({hist_crate_px/1e6:.1f}M)+Clas({clas_crate_px/1e6:.1f}M)"
                if h_y > 0 else f"EmptyChg({empty_chg_px/1e3:.0f}k)"
            )
            da_rows.append((weekly, [
                now_str, "3x Auto Disassembler mk. II (180/hr)", item_name, out_lbl,
                buy, net_item, daily, weekly, buy * 30240,
                f"ChgDrain ~{int(round(da_charge_per_item))}gp/ea | {note}"
            ]))
    da_rows.sort(key=lambda x: -x[0])

    # Benchmark: 1x Alchemiser mk. II (Post-Nov 23, 2026 nerf: 15/hr = 360/day = 2,520/wk; 0% GE tax)
    alch_charge_per_item = (120.0 / 15.0) * charge_gp  # 120 machine charges/hr / 15 alchs/hr = 8.0 chg/item
    alch_overhead = int(round(nat_rune_px + alch_charge_per_item))
    alch_rows: List[Tuple[float, List[Any]]] = []
    for iid, info in mapping.items():
        ha = int(info.get("highalch") or 0)
        if ha < 5000:
            continue
        if int(info.get("limit") or 0) < 60:
            continue  # 15/hr * 4h = 60/4h needed to run 24/7
        buy = int(latest.get(str(iid), {}).get("high") or 0)
        vol = int((h1.get(str(iid), {}).get("highPriceVolume") or 0) + (h1.get(str(iid), {}).get("lowPriceVolume") or 0))
        if buy <= 0 or vol < 25:
            continue
        net_item = ha - buy - alch_overhead
        if net_item >= 1500:
            daily = net_item * 360
            weekly = daily * 7  # 2,520 alchs/wk per Alchemiser mk. II
            alch_rows.append((weekly, [
                now_str, "1x Alchemiser mk. II (15/hr)", info["name"], f"High Alch ({ha:,}, 0% tax)",
                buy, net_item, daily, weekly, buy * 2520, f"1 Lim ({info.get('limit', 60):,}) | 1h Vol {vol:,}"
            ]))
    alch_rows.sort(key=lambda x: -x[0])
    return [r[1] for r in da_rows[:10]] + [r[1] for r in alch_rows[:5]]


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
    vol_series: List[float] = []
    if isinstance(pts_all, list):
        for pt in pts_all:
            pr = parse_num(pt.get("price"), 0)
            vl = parse_num(pt.get("volume"), 0)
            if vl > 0:
                vol_series.append(vl)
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
    if vol_series:
        out["avg_vol_30d"] = round(statistics.mean(vol_series[-30:]))
    return out


def _ensure_item_checks_csv_exists() -> None:
    """Ensure item_checks.csv exists with headers so Google Sheet IMPORTDATA never errors."""
    if not ITEM_CHECKS_CSV.exists():
        write_csv(ITEM_CHECKS_CSV, ITEM_CHECKS_HEADERS, [])


def _append_item_check_csv(row: List[Any], max_rows: int = 50) -> None:
    """Prepend the newest item check to item_checks.csv (keeping latest max_rows, newest on top)."""
    existing: List[List[str]] = []
    for candidate in (ITEM_CHECKS_CSV, DATA_DIR / "item_checks.csv"):
        if candidate.exists():
            try:
                with candidate.open("r", encoding="utf-8", newline="") as f:
                    reader = list(csv.reader(f))
                if len(reader) > 1:
                    existing = reader[1:]
                break
            except Exception:
                pass
    clean_row = [str(v).replace("\r\n", " || ").replace("\n", " || ").replace("\r", " ") for v in row]
    merged = [clean_row] + existing[: max(0, max_rows - 1)]
    write_csv(ITEM_CHECKS_CSV, ITEM_CHECKS_HEADERS, merged)


def load_timing_matrix() -> Dict[str, Any]:
    """Load data/timing_matrix_latest.json produced hourly by timing_lab.py (zero extra API calls)."""
    for cand in (DATA_DIR / "timing_matrix_latest.json", ROOT_DIR / "data" / "timing_matrix_latest.json"):
        if cand.exists():
            try:
                data = json.loads(cand.read_text(encoding="utf-8"))
                if isinstance(data, dict) and data.get("version"):
                    return data
            except Exception:
                continue
    return {}


def format_item_timing_line(iid: int, tm: Optional[Dict[str, Any]] = None) -> str:
    """Return a compact Timing Matrix readout for item_check (any of ~5,000 tradeable items)."""
    if tm is None:
        tm = load_timing_matrix()
    entry = (tm.get("by_id") or {}).get(str(iid)) if isinstance(tm, dict) else None
    if not isinstance(entry, dict):
        return ""
    dow_s = f" | Best Day: `{entry['dow']}` ({entry.get('dow_pct', 0):+.1f}%)" if entry.get("dow") else ""
    fk_s = " ⚠️ FALLING KNIFE" if entry.get("fk") else ""
    net_gp = int(entry.get("net") or 0)
    net_s = f" | Est `+{fmt_gp(net_gp)}`/4h" if net_gp > 0 else ""
    return (
        f"• ⏰ **Timing Matrix ({entry.get('tr', 'TIMING')}):** "
        f"Buy `{entry.get('b_win', '?')}` (`{entry.get('dip', 0):+.1f}%`) → "
        f"Sell `{entry.get('s_win', '?')}` (`{entry.get('pk', 0):+.1f}%`) | "
        f"Hit `{int(round(float(entry.get('hit') or 0)))}%`{dow_s}{net_s} · {entry.get('conf', '')}{fk_s}"
    )




def load_backtest_item_rules() -> Dict[str, Dict[str, Any]]:
    """Load data_backtest/item_best_rules.csv produced by backtest_grid.py (zero extra API calls)."""
    for cand in (ROOT_DIR / "data_backtest" / "item_best_rules.csv", Path("data_backtest/item_best_rules.csv")):
        if cand.exists():
            try:
                out: Dict[str, Dict[str, Any]] = {}
                with cand.open("r", encoding="utf-8", newline="") as f:
                    for row in csv.DictReader(f):
                        iid = str(row.get("item_id") or "").strip()
                        if iid:
                            out[iid] = row
                return out
            except Exception:
                continue
    return {}


def format_item_backtest_line(iid: int, rules: Optional[Dict[str, Dict[str, Any]]] = None) -> str:
    """Return a compact Backtest Playbook line for item_check from data_backtest/item_best_rules.csv."""
    if rules is None:
        rules = load_backtest_item_rules()
    row = rules.get(str(iid)) if isinstance(rules, dict) else None
    if not isinstance(row, dict):
        return ""
    try:
        wf_pass = str(row.get("item_wf_pass", "")).strip().lower() == "true"
        e_off = int(round(float(row.get("entry_offset") or 0) * 100))
        bt_h = int(float(row.get("buy_timeout_h") or 0))
        x_off = int(round(float(row.get("exit_offset") or 0) * 100))
        mh_h = int(float(row.get("max_hold_h") or 0))
        sl_raw = str(row.get("stop_loss_pct") or "").strip()
        sl_s = f" | SL `-{int(round(float(sl_raw) * 100))}%`" if sl_raw else ""
        win_raw = str(row.get("window") or "ALL").strip()
        win_map = {
            "ALL": "All CST",
            "OVERNIGHT_00_06": "00-06 CST",
            "MORNING_06_12": "06-12 CST",
            "PRIME_12_18": "12-18 CST",
            "EVENING_18_24": "18-24 CST",
            "WEEKDAY": "Weekday",
            "WEEKEND": "Weekend",
        }
        win_s = win_map.get(win_raw, win_raw)
        strict_hr = float(row.get("true_gp_per_slot_hr") or 0)
        wr = float(row.get("win_rate_pct") or 0)
        fills = int(float(row.get("filled_trades") or 0))
        p95_h = float(row.get("p95_hold_h") or 0)
        val_hr = float(row.get("item_val_gp_hr") or 0)
        val_fills = int(float(row.get("item_val_trades") or 0))

        badge = "✅ WF Verified" if wf_pass else "⚠️ Early Sample"
        val_s = f" | Val `{fmt_gp(val_hr)}/hr` ({val_fills})" if wf_pass else " (needs more fills for WF)"
        return (
            f"• 🧪 **Backtest Playbook ({badge}):** "
            f"Bid `{e_off:+d}%` IS · Cancel `{bt_h}h` → Exit `-{x_off}%` IB · Max `{mh_h}h`{sl_s} · `{win_s}` | "
            f"Strict **`{fmt_gp(strict_hr)}/hr`** · WR `{wr:.0f}%` ({fills} fills) · p95 `{p95_h:.1f}h`{val_s}"
        )
    except Exception:
        return ""


def _sanitize_timing_play(
    p: Dict[str, Any],
    cfg: Dict[str, Any],
) -> Optional[Dict[str, Any]]:
    """
    Recompute realistic fillable qty, exact Bid->Sell net GP (2% RS3 GE tax), and true ROI
    so Timing Matrix never displays 3.9B bankroll-overflow plays or mismatched GP/ROI math.
    """
    buy_gp = int(p.get("est_buy_gp") or 0)
    sell_gp = int(p.get("est_sell_gp") or 0)
    if buy_gp <= 0 or sell_gp <= 0:
        return None
    track = str(p.get("track", ""))
    is_f2p = str(p.get("f2p", "")).upper() == "F2P"
    raw_qty = max(1, int(p.get("fillable_qty") or 1))
    lim_4h = int(p.get("limit_4h") or 0)
    tr_vol = int(p.get("trough_med_vol") or 0)
    pk_vol = int(p.get("peak_med_vol") or 0)

    # Realistic capital cap: max 25% of Main bankroll per timed slot (or 100M for F2P alt)
    bankroll = int(parse_num(cfg.get("bankroll_gp"), 2_000_000_000))
    max_slot_cap = 100_000_000 if is_f2p else max(250_000_000, int(bankroll * 0.25))
    cap_qty = max(1, max_slot_cap // buy_gp)
    if buy_gp > max_slot_cap:
        return None  # Item unit price exceeds slot capital budget (e.g. 6.3B Black partyhat)

    # Realistic hourly liquidity cap (can't fill 98x in a 6/h trough window)
    eff_qty = min(raw_qty, cap_qty)
    if lim_4h > 0:
        eff_qty = min(eff_qty, lim_4h)
    if tr_vol > 0:
        eff_qty = min(eff_qty, max(1, tr_vol * 2))
    if pk_vol > 0 and track != "ARB_STAPLE":
        eff_qty = min(eff_qty, max(1, pk_vol * 2))
    eff_qty = max(1, eff_qty)

    # Exact post-tax flip math from displayed Bid -> Sell
    iid = int(p.get("id") or 0)
    tax_ea = rs3_ge_tax(sell_gp, iid) if iid else int(sell_gp * 0.02)
    net_ea = sell_gp - tax_ea - buy_gp
    true_roi_pct = (net_ea / float(buy_gp)) * 100.0
    true_net_gp = net_ea * eff_qty

    # Sanity filter: reject outlier print glitches (>250% ROI) and razor-thin traps
    if true_roi_pct > 250.0:
        return None
    if track == "ARB_STAPLE":
        # ARB staples: require either >=1.5% net flip ROI OR >=1.0% trough discount saving >=250k
        dip_pct = abs(float(p.get("avg_dip_pct") or 0.0))
        save_gp = int(buy_gp * (dip_pct / 100.0) * eff_qty)
        if true_roi_pct >= 1.5 and true_net_gp >= 250_000:
            mode = "FLIP"
        elif dip_pct >= 1.0 and save_gp >= 250_000:
            mode = "PREBUY"
        else:
            return None
        return {
            **p,
            "_eff_qty": eff_qty,
            "_true_net_gp": true_net_gp if mode == "FLIP" else save_gp,
            "_true_roi_pct": true_roi_pct if mode == "FLIP" else dip_pct,
            "_staple_mode": mode,
        }
    else:
        min_roi = float(cfg.get("timing_min_roi_pct", 2.5) or 2.5)
        if true_roi_pct < min_roi or true_net_gp <= 0:
            return None
        return {
            **p,
            "_eff_qty": eff_qty,
            "_true_net_gp": true_net_gp,
            "_true_roi_pct": true_roi_pct,
            "_staple_mode": "FLIP",
        }


def _format_timing_play_entry(
    p: Dict[str, Any],
    when_tag: str,
    name_to_id: Optional[Dict[str, int]] = None,
    volumes: Optional[Dict[str, int]] = None,
) -> str:
    """Format a rich 2-line Timing Matrix entry with Bid->Sell, exact ROI, Vol/h + Daily Vol, Limit, Trend & Best Day."""
    nm = str(p.get("name", "")).strip()
    iid_str = str(p.get("id") or "")
    hit_pct = int(round(float(p.get("hit_rate_pct") or 0)))
    buy_w = str(p.get("best_buy_window_cst", ""))
    sell_w = str(p.get("best_sell_window_cst", ""))
    conf_short = "🟢" if p.get("confidence_tier") == "HIGH" else ("🟡" if p.get("confidence_tier") == "BUILDING" else "⚪")

    buy_gp = int(p.get("est_buy_gp") or 0)
    sell_gp = int(p.get("est_sell_gp") or 0)
    qty = int(p.get("_eff_qty") or p.get("fillable_qty") or 1)
    lim_4h = int(p.get("limit_4h") or 0)
    net_gp = int(p.get("_true_net_gp") if "_true_net_gp" in p else (p.get("est_net_gp") or 0))
    roi_pct = float(p.get("_true_roi_pct") if "_true_roi_pct" in p else (p.get("est_roi_pct") or 0.0))
    staple_mode = str(p.get("_staple_mode") or "FLIP")
    dip_s = f"{float(p.get('avg_dip_pct') or 0):+.1f}%"
    pk_s = f"{float(p.get('avg_peak_pct') or 0):+.1f}%"
    tr_vol = int(p.get("trough_med_vol") or 0)
    pk_vol = int(p.get("peak_med_vol") or 0)
    trend_s = f"{float(p.get('trend_pct') or 0):+.1f}%"
    best_dow = str(p.get("best_buy_dow") or "Any")
    dow_s = f" | Best `{best_dow}`" if best_dow and best_dow != "Any" else ""

    d_vol = int((volumes or {}).get(iid_str) or 0)
    if d_vol >= 1000:
        dvol_s = f" · `{d_vol / 1000.0:.1f}k/d`"
    elif d_vol > 0:
        dvol_s = f" · `{d_vol:,}/d`"
    else:
        dvol_s = ""

    lim_s = f" (Lim `{lim_4h:,}`)" if lim_4h > 0 else ""
    if staple_mode == "PREBUY":
        price_s = f"Pre-Buy `{buy_gp:,}` | " if buy_gp > 0 else ""
        gain_s = f"**Save ~{fmt_gp(net_gp)}** (`-{roi_pct:.1f}%` trough)"
    else:
        price_s = f"Bid `{buy_gp:,}` → Sell `{sell_gp:,}` | " if (buy_gp > 0 and sell_gp > 0) else ""
        gain_s = f"**+{fmt_gp(net_gp)}** (`+{roi_pct:.1f}%`)"

    line1 = (
        f"• {conf_short} **{nm}** (`{when_tag}` · `{hit_pct}%` hit): "
        f"{price_s}`×{qty:,}`{lim_s} · {gain_s}"
    )
    if name_to_id:
        line1 = _link_bold_items_in_text(line1, name_to_id)
    line2 = (
        f"  ↳ `{buy_w}` ({dip_s}) → `{sell_w}` ({pk_s}) | "
        f"Vol `{tr_vol:,}/h→{pk_vol:,}/h`{dvol_s} | Trend `{trend_s}`{dow_s}"
    )
    return f"{line1}\n{line2}"


def build_timing_window_fields(
    now_utc: datetime,
    cfg: Dict[str, Any],
    blocked_names: Optional[set] = None,
    tm: Optional[Dict[str, Any]] = None,
    name_to_id: Optional[Dict[str, int]] = None,
    volumes: Optional[Dict[str, int]] = None,
) -> List[Dict[str, Any]]:
    """
    Build up to 3 dedicated, non-truncated Discord embed fields for the Timing Matrix:
      1) ARB Staples (Pre-Buy Cheaper)
      2) Main Guaranteed Windows
      3) F2P Alt Windows
    Splitting into dedicated fields guarantees zero 1,024-char truncation.
    """
    if tm is None:
        tm = load_timing_matrix()
    now_cst = now_utc.astimezone(ZoneInfo("America/Chicago"))
    cur_hr = now_cst.hour
    next_hr = (cur_hr + 1) % 24
    hr_lbl = now_cst.strftime("%I %p").lstrip("0") + " CST"

    if not tm or not tm.get("top_plays"):
        days_obs = int(tm.get("global_days") or 0) if isinstance(tm, dict) else 0
        hrs_obs = int(tm.get("total_hours") or 0) if isinstance(tm, dict) else 0
        status_txt = (
            f"⚪ **Calibrating** (`{days_obs}d` / `{hrs_obs}h` logged) — hourly `timing_lab.py` archive is building; "
            f"high-confidence buy windows appear once ≥2 days of hourly snapshots are recorded."
            if tm
            else "⚪ **Waiting for first `timing_lab.py` run** — deploy `timing_lab.py` + hourly workflow to activate whole-game buy windows."
        )
        return [{
            "name": f"⏰ TIMING MATRIX — BUY WINDOWS NOW ({hr_lbl})",
            "value": status_txt,
            "inline": False,
        }]

    blocked = {str(x).lower() for x in (blocked_names or set())}
    min_main = int(cfg.get("timing_min_gp_main", 1_000_000) or 1_000_000)
    min_f2p = int(cfg.get("timing_min_gp_f2p", 500_000) or 500_000)

    staples_now: List[str] = []
    main_now: List[str] = []
    f2p_now: List[str] = []
    f2p_upcoming: List[Dict[str, Any]] = []

    for raw_p in tm.get("top_plays", []):
        if raw_p.get("falling_knife"):
            continue
        nm = str(raw_p.get("name", "")).strip()
        if not nm or nm.lower() in blocked:
            continue
        p = _sanitize_timing_play(raw_p, cfg)
        if p is None:
            continue

        track = str(p.get("track", ""))
        is_f2p = str(p.get("f2p", "")).upper() == "F2P"
        net_gp = int(p.get("_true_net_gp") or 0)

        hrs = p.get("active_buy_hours_cst") or []
        is_now = cur_hr in hrs
        is_next = (not is_now) and (next_hr in hrs)
        if not (is_now or is_next):
            if is_f2p and net_gp >= min_f2p and len(f2p_upcoming) < 1:
                f2p_upcoming.append(p)
            continue

        when_tag = "NOW" if is_now else "NEXT HR"
        entry = _format_timing_play_entry(p, when_tag, name_to_id=name_to_id, volumes=volumes)

        if track == "ARB_STAPLE":
            if len(staples_now) < 3:
                staples_now.append(entry)
        elif is_f2p:
            if len(f2p_now) < 3 and net_gp >= min_f2p:
                f2p_now.append(entry)
        else:
            if len(main_now) < 3 and net_gp >= min_main:
                main_now.append(entry)

        if len(staples_now) >= 3 and len(main_now) >= 3 and len(f2p_now) >= 3:
            break

    fields: List[Dict[str, Any]] = []
    hdr = (
        f"_Archive: `{tm.get('global_days', 0)}d` · `{tm.get('items_profiled', 0):,}` items · "
        f"Floors: Main `≥{fmt_gp(min_main)}` / F2P `≥{fmt_gp(min_f2p)}` · Cap- & Vol-checked_"
    )

    if staples_now:
        fields.append({
            "name": f"🧱 TIMING MATRIX — ARB STAPLES ({hr_lbl})",
            "value": _safe_truncate_md("\n".join([hdr] + staples_now), 1000),
            "inline": False,
        })

    if main_now:
        main_body = ([hdr] if not staples_now else []) + main_now
        fields.append({
            "name": f"⏰ TIMING MATRIX — MAIN WINDOWS ({hr_lbl})",
            "value": _safe_truncate_md("\n".join(main_body), 1000),
            "inline": False,
        })
    elif not staples_now:
        upcoming = []
        for raw_u in tm.get("top_plays", []):
            if raw_u.get("falling_knife"):
                continue
            su = _sanitize_timing_play(raw_u, cfg)
            if su and str(su.get("f2p", "")).upper() != "F2P" and int(su.get("_true_net_gp") or 0) >= min_main:
                upcoming.append(su)
                if len(upcoming) >= 2:
                    break
        if upcoming:
            up_lines = [
                _format_timing_play_entry(u, "UPCOMING", name_to_id=name_to_id, volumes=volumes)
                for u in upcoming
            ]
            fields.append({
                "name": f"⏰ TIMING MATRIX — MAIN WINDOWS ({hr_lbl})",
                "value": _safe_truncate_md("\n".join([hdr, "No Main trough open this hour. **Next top windows:**"] + up_lines), 1000),
                "inline": False,
            })
        else:
            fields.append({
                "name": f"⏰ TIMING MATRIX — MAIN WINDOWS ({hr_lbl})",
                "value": f"{hdr}\nNo qualifying Main timed buy windows open this hour.",
                "inline": False,
            })

    if f2p_now:
        fields.append({
            "name": f"🆓 TIMING MATRIX — F2P ALT WINDOWS ({hr_lbl})",
            "value": _safe_truncate_md("\n".join(f2p_now), 1000),
            "inline": False,
        })
    elif f2p_upcoming:
        u_f2p = f2p_upcoming[0]
        fields.append({
            "name": f"🆓 TIMING MATRIX — F2P ALT WINDOWS ({hr_lbl})",
            "value": _safe_truncate_md(
                "No F2P window open this hour. **Next F2P window:**\n"
                + _format_timing_play_entry(u_f2p, "UPCOMING", name_to_id=name_to_id, volumes=volumes),
                1000,
            ),
            "inline": False,
        })

    return fields


def build_timing_window_field(
    now_utc: datetime,
    cfg: Dict[str, Any],
    blocked_names: Optional[set] = None,
    tm: Optional[Dict[str, Any]] = None,
    name_to_id: Optional[Dict[str, int]] = None,
    volumes: Optional[Dict[str, int]] = None,
) -> Dict[str, Any]:
    """Backward-compatible single-field wrapper returning the primary Timing Matrix field."""
    return build_timing_window_fields(
        now_utc, cfg, blocked_names=blocked_names, tm=tm, name_to_id=name_to_id, volumes=volumes
    )[0]


def run_single_item_check(
    query: str,
    now_utc: dt.datetime,
    now_str: str,
    cfg: Dict[str, Any],
    webhook: str,
    mapping: Dict[int, Dict[str, Any]],
    latest: Dict[str, Any],
    h1: Dict[str, Any],
    volumes: Optional[Dict[str, int]] = None,
) -> None:
    volumes = volumes or {}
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
    tax_note = "0% GE Tax (+10% Bond convert fee if GE-bought to flip)" if iid == BOND_ITEM_ID else "2% RS3 GE Tax"

    l_row = latest.get(str(iid), {}) if isinstance(latest, dict) else {}
    live_ib = int(l_row.get("high") or 0)
    live_is = int(l_row.get("low") or 0)
    ib_age = _fmt_age(l_row.get("highTime"), now_ts)
    is_age = _fmt_age(l_row.get("lowTime"), now_ts)
    _ib_ts = int(l_row.get("highTime") or 0)
    _is_ts = int(l_row.get("lowTime") or 0)
    ib_age_s = (now_ts - _ib_ts) if _ib_ts > 0 else None
    is_age_s = (now_ts - _is_ts) if _is_ts > 0 else None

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
    ts_pts: List[Dict[str, Any]] = []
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

    # v4.0.6: Compute 72h change up front so verdict & targets never anchor to stale pre-crash 30d medians
    chg_72h_pct: Optional[float] = None
    _cur_mid_chk = (ref_buy + ref_sell) / 2.0 if (ref_buy > 0 and ref_sell > 0) else (ref_buy or ref_sell)
    if ts_series and _cur_mid_chk > 0:
        _t72 = now_ts - 3 * 86400
        _best72 = min(ts_series, key=lambda x: abs(x[0] - _t72))
        if abs(_best72[0] - _t72) <= 36 * 3600 and _best72[1] > 0:
            chg_72h_pct = (_cur_mid_chk - _best72[1]) / _best72[1]

    semi_bid = min(ref_buy, p10) if (ref_buy > 0 and p10 > 0) else ref_buy
    if semi_bid > 0 and ref_buy > 0 and semi_bid < ref_buy * 0.90:
        semi_bid = round(ref_buy * 0.97)
    if slope_30d <= -0.15:
        # 30d crash: never suggest stale pre-crash 30d median/p80 targets — anchor to live IB
        fast_sell = ref_sell
        greedy_sell = round(ref_sell * 1.03) if ref_sell > 0 else 0
    else:
        fast_sell = max(ref_sell, med) if (ref_sell > 0 and med > 0) else ref_sell
        if ref_sell > 0 and fast_sell > round(ref_sell * 1.15):
            fast_sell = round(ref_sell * 1.15)
        greedy_sell = max(fast_sell, p80) if p80 > 0 else fast_sell
        if ref_sell > 0 and greedy_sell > round(ref_sell * 1.30):
            greedy_sell = round(ref_sell * 1.30)

    fast_net_1 = rs3_net_per_item(semi_bid, fast_sell, iid) if (semi_bid > 0 and fast_sell > 0) else 0
    fast_roi = rs3_net_roi(semi_bid, fast_sell, iid) if (semi_bid > 0 and fast_sell > 0) else 0.0
    greedy_net_1 = rs3_net_per_item(semi_bid, greedy_sell, iid) if (semi_bid > 0 and greedy_sell > 0) else 0
    greedy_roi = rs3_net_roi(semi_bid, greedy_sell, iid) if (semi_bid > 0 and greedy_sell > 0) else 0.0

    # Blend Wiki 30d timeseries min/max with Weird Gloop guide range so 30d Range matches live trades
    low_30 = wg.get("low_30d", 0)
    high_30 = wg.get("high_30d", 0)
    if ts_series:
        _ts_vals = [int(round(v)) for t, v in ts_series if (now_ts - t) <= 31 * 86400 and v > 0]
        if _ts_vals:
            low_30 = min(x for x in (low_30, min(_ts_vals), ref_buy) if x > 0)
            high_30 = max(low_30, high_30, max(_ts_vals), ref_sell)
    pos_30_str = ""
    if low_30 > 0 and high_30 > low_30 and ref_buy > 0:
        pct_pos = max(0.0, min(100.0, (ref_buy - low_30) / float(high_30 - low_30) * 100.0))
        pos_30_str = f" ({pct_pos:.0f}% of 30d range)"

    is_inverted = (ref_buy > 0 and ref_sell > 0 and ref_buy > ref_sell)
    ib_is_stale = (
        ib_age_s is not None
        and is_age_s is not None
        and ib_age_s >= 3600
        and ib_age_s > max(1800, is_age_s * 3)
    )
    _flow_val = (h1_hvol / float(max(1, h1_lvol))) if h1_vol > 0 else 1.0
    if ref_buy <= 0 or ref_sell <= 0:
        verdict = "🟡 THIN DATA — CHECK IN-GAME"
    elif is_inverted:
        if ib_is_stale:
            verdict = "🟡 INVERTED / STALE IB QUOTE — MARGIN CHECK IN-GAME"
        else:
            verdict = "🟡 INVERTED SPREAD — MARGIN CHECK IN-GAME"
    elif slope_30d <= -0.15:
        if (chg_72h_pct is not None and chg_72h_pct >= -0.02) and roi_1 >= 0.02 and _flow_val >= 0.90:
            verdict = f"🟡 SCALP ONLY — 30d CRASH (72h {chg_72h_pct*100:+.1f}% stabilized; quick flip only, DO NOT HOLD)"
        else:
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
        f"🔎 **GE Deep Dive: {wiki_item_link(name, iid)}** (`ID {iid}` | {is_f2p} | 4h Limit: `{limit:,}` | {tax_note} | `{fmt_texas_time(now_utc)}`)",
        f"**Verdict:** {verdict}",
        "",
        "**Live Market**",
        f"• Instabuy (High): `{live_ib:,}` ({ib_age}) | Instasell (Low): `{live_is:,}` ({is_age})",
        f"• 5m Avg: `{m5_low:,}`–`{m5_high:,}` (Vol `{m5_lvol:,}` sell / `{m5_hvol:,}` buy)",
        f"• 1h Avg: `{h1_low:,}`–`{h1_high:,}` (Vol `{h1_vol:,}` | {flow_lbl})",
        f"• Typical Daily Vol: `{fmt_daily_vol(resolve_daily_vol(iid, volumes, None, h1, float(wg.get('avg_vol_30d') or 0)))}`"
        + (f" (30d avg `{int(wg['avg_vol_30d']):,}/d`)" if wg.get("avg_vol_30d") else ""),
    ]
    if highalch > 0:
        lines.append(f"• High Alch: `{highalch:,}` gp")

    lines.extend([
        "",
        "**Flip & Tax Math (Live IS → Live IB)**",
        f"• Gross Spread: `{gross_spread:,}` | Tax: `{tax_1:,}` | Break-even Sell: `{be_sell:,}`",
        f"• Net / Item: `{net_1:+,}` gp (`{roi_1*100:+.2f}%` ROI)",
    ])
    if is_inverted:
        lines.append(
            f"• ⚠️ **Inverted quote:** Live IS (`{live_is:,}`, {is_age}) > Live IB (`{live_ib:,}`, {ib_age}) — "
            f"{'IB is stale while price spiked; ' if ib_is_stale else ''}run a 1× margin check in-game before trading."
        )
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

    _semi_be = rs3_breakeven_sell(semi_bid, iid) if semi_bid > 0 else 0
    if is_inverted:
        _plan_line = (
            f"• **No trade plan (inverted/stale quote):** Live IS (`{live_is:,}`, {is_age}) > Live IB (`{live_ib:,}`, {ib_age}). "
            f"Run a 1× in-game margin check first; break-even sell above current IS is `{be_sell:,}`."
        )
        _plan_csv = f"NO TRADE (Inverted quote: IS {live_is:,} > IB {live_ib:,}; BE >= {be_sell:,})"
    elif fast_net_1 <= 0 and greedy_net_1 <= 0:
        _target_pullback = int(ref_sell * (0.98 if iid != BOND_ITEM_ID else 1.0) * 0.97) if ref_sell > 0 else 0
        _pb_str = f" Wait for a pullback to `<= {_target_pullback:,}` (~3% net margin) or check in-game." if _target_pullback > 0 else ""
        _plan_line = (
            f"• **No profitable flip at current quotes** (break-even sell on `{semi_bid:,}` is `{_semi_be:,}`).{_pb_str}"
        )
        _plan_csv = f"NO TRADE (Margin gone after tax; pullback bid <= {_target_pullback:,})"
    elif fast_net_1 <= 0 < greedy_net_1:
        _plan_line = (
            f"• Bid: `{semi_bid:,}` → Fast Sell: `N/A (negative after tax)` | "
            f"Greedy: `{greedy_sell:,}` (`{greedy_net_1:+,}` / `{greedy_roi*100:+.1f}%`)"
        )
        _plan_csv = f"Bid {semi_bid:,} -> Fast N/A | Greedy {greedy_sell:,} ({greedy_net_1:+,} / {greedy_roi*100:+.1f}%)"
    else:
        _plan_line = (
            f"• Bid: `{semi_bid:,}` → Fast Sell: `{fast_sell:,}` (`{fast_net_1:+,}` / `{fast_roi*100:+.1f}%`) | "
            f"Greedy: `{greedy_sell:,}` (`{greedy_net_1:+,}` / `{greedy_roi*100:+.1f}%`)"
        )
        _plan_csv = (
            f"Bid {semi_bid:,} -> Fast {fast_sell:,} ({fast_net_1:+,} / {fast_roi*100:+.1f}%) | "
            f"Greedy {greedy_sell:,} ({greedy_net_1:+,} / {greedy_roi*100:+.1f}%)"
        )

    lines.extend([
        "",
        "**Suggested Plan**",
        _plan_line,
    ])
    # Craft / Convert / Set / Shard / All-Dose Decant Breakdown for this item
    conv_hits = evaluate_all_conversions(now_str, cfg, mapping, latest, h1, filter_item_lower=name.lower(), volumes=volumes)
    dec_hits = scan_decant_arb(now_str, mapping, latest, h1, filter_item_lower=name.lower(), volumes=volumes, cfg=cfg)
    arb_lines: List[str] = []
    for cp in conv_hits[:3]:
        comp_ib_tot = cp["inst_cost_unit"] if cp["inst_cost_unit"] > 0 else cp["slow_cost_unit"]
        inst_part = f" | Instabuy Net: `{fmt_gp(cp['inst_net_unit'])}` ({cp['inst_roi']*100:+.1f}%)" if cp["inst_cost_unit"] > 0 else ""
        arb_lines.append(
            f"• {cp['signal']} **{cp['title']}**: Comps IB `{comp_ib_tot:,}` → Finished Spread `{cp['finished_spread']}` (Vol `{fmt_daily_vol(cp.get('daily_vol', 0))}`){inst_part}\n" + format_components_multiline(cp["comp_ib_desc"])
        )
    for dr in dec_hits[:2]:
        fin_sp = dr[10] if len(dr) > 10 else f"IB {dr[3]:,}"
        arb_lines.append(
            f"• 🧪 **{dr[1]}**: Comp IB `{dr[2]:,}` → Finished Spread `{fin_sp}` | 4h Net **`+{fmt_gp(dr[7])}`** ({dr[8]})"
        )
    if arb_lines:
        lines.extend(["", "**Craft / Convert Arbitrage**"])
        lines.extend(arb_lines)

    _tm_line = format_item_timing_line(iid)
    if _tm_line:
        lines.append(_tm_line)
    _bt_line = format_item_backtest_line(iid)
    if _bt_line:
        lines.append(_bt_line)
    if exposure_lines:
        lines.append("• **Your Exposure:** " + " ; ".join(exposure_lines))
    if alts:
        lines.append(f"_Other close matches: {', '.join(alts)}_")

    ping_uid = str(cfg.get("discord_ping_user_id", "") or "").strip()
    msg = "\n".join(lines)
    try:
        _daily_vol_str = fmt_daily_vol(
            resolve_daily_vol(iid, volumes, None, h1, float(wg.get("avg_vol_30d") or 0))
        )
        _range_str = (
            f"{low_30:,} - {high_30:,}{pos_30_str} | Guide {int(wg.get('guide') or 0):,}"
            if (low_30 > 0 and high_30 > 0)
            else f"Guide {int(wg.get('guide') or 0):,}" if wg else ""
        )
        _dip_str = (
            f"p10 {p10:,} | Med {med:,} | p80 {p80:,} | Wknd {wknd_disc*100:+.1f}% | "
            f"Reb {reb_rate*100:.0f}% ({dip_cnt} dips, avg {reb_h:.0f}h)"
            if ts_stats
            else ""
        )
        _plan_str = _plan_csv
        _trend_str = " | ".join(h.replace("`", "") for h in horizon_entries)
        _arb_exp_parts = [a.replace("\n", " / ") for a in arb_lines]
        if exposure_lines:
            _arb_exp_parts.append("Exposure: " + " ; ".join(exposure_lines))
        _append_item_check_csv([
            fmt_texas_time(now_utc),
            now_str,
            name,
            iid,
            is_f2p,
            verdict,
            live_ib,
            ib_age,
            live_is,
            is_age,
            gross_spread,
            net_1,
            f"{roi_1*100:+.2f}%",
            be_sell,
            limit,
            _daily_vol_str,
            f"{h1_vol:,} | {flow_lbl}",
            _range_str,
            _dip_str,
            _plan_str,
            _trend_str,
            " || ".join(_arb_exp_parts),
            wiki_item_url(iid),
            msg,
        ])
    except Exception as _csv_err:
        print(f"[WARN] Failed writing item_checks.csv: {_csv_err}")
    chart_path = _render_item_check_chart(iid, name, now_ts, ts_pts, wg_series, live_ib, live_is, p10, med)
    print(msg)
    if webhook:
        out_msg = f"<@{ping_uid}>\n{msg}" if ping_uid else msg
        post_discord_with_file(webhook, out_msg, chart_path)


# =============================================================================
# MAIN EXECUTION LOOP
# =============================================================================

def build_all_slots_action_lines(
    active_offer_rows: List[Dict[str, str]],
    mapping: Dict[int, Dict[str, Any]],
    latest: Dict[str, Any],
    now_ts: int,
    main_recs: Optional[List[str]] = None,
    f2p_recs: Optional[List[str]] = None,
    cfg: Optional[Dict[str, Any]] = None,
    compact_action_only: bool = False,
    volumes: Optional[Dict[str, int]] = None,
    ts_items: Optional[Dict[str, Any]] = None,
    macro_items: Optional[Dict[str, Any]] = None,
) -> List[str]:
    """Build unified, reasoned action lines for EVERY real GE slot (Main 1-8 + F2P 1-2).

    Shared across Board 4/4 ('MY GE SLOTS'), 15-min 'Active Offer Action Required',
    and 60-second Outbid/Undercut Watchdog urgent pings so all three never contradict.
    """
    if not active_offer_rows:
        return [
            "ℹ️ Set GitHub Secret `ACTIVE_OFFERS_CSV_URL` to enable live slot-by-slot GE action advice & active-offer filtering."
        ]
    n2id = {str(info.get("name", "")).strip().lower(): iid for iid, info in mapping.items() if info.get("name")}
    cfg = cfg or {}
    volumes = volumes or {}
    if ts_items is None:
        ts_items = (load_json(TS_CACHE_PATH, {}) or {}).get("items", {})
    if macro_items is None:
        macro_items = (load_json(MACRO_CACHE_PATH, {}) or {}).get("items", {})

    def _slot_meta_line(sid_i: int, st_i: str, l_is_i: int, l_ib_i: int, lr_i: Dict[str, Any], ba_i: int, op_i: int, age_h_i: float) -> str:
        bits: List[str] = []
        if l_is_i > 0 or l_ib_i > 0:
            bits.append(f"IS `{fmt_gp(l_is_i) if l_is_i > 0 else 'N/A'}` / IB `{fmt_gp(l_ib_i) if l_ib_i > 0 else 'N/A'}`")
        if sid_i:
            dv_i = resolve_daily_vol(sid_i, volumes, macro_items, None)
            bits.append(f"Vol `{fmt_daily_vol(dv_i)}`")
            sk_i = str(sid_i)
            ts_st_i = ts_items.get(sk_i, {}) if isinstance(ts_items, dict) else {}
            mc_st_i = macro_items.get(sk_i, {}) if isinstance(macro_items, dict) else {}
            med_i = int(ts_st_i.get("median") or mc_st_i.get("median_30d") or 0)
            p10_i = int(ts_st_i.get("p10_low") or 0)
            p80_i = int(ts_st_i.get("p80_high") or 0)
            l30_i = float(ts_st_i.get("low_30d") or p10_i or 0)
            h30_i = float(ts_st_i.get("high_30d") or p80_i or 0)
            ref_p = l_ib_i if (st_i == "OPEN_SELL" and l_ib_i > 0) else (l_is_i if l_is_i > 0 else med_i)
            rpos_i = calc_range_pos_pct(ref_p, l30_i, h30_i) if (ref_p > 0 and l30_i > 0 and h30_i > l30_i) else None
            sl30_i = float(mc_st_i.get("slope_30d") or ts_st_i.get("ts_slope_30d") or 0.0)
            if med_i > 0:
                bits.append(f"Med `{fmt_gp(med_i)}`")
            if rpos_i is not None:
                bits.append(f"30dPos `{rpos_i}%`")
            if sl30_i != 0.0:
                bits.append(f"30d `{sl30_i*100:+.1f}%`")
        if st_i == "OPEN_SELL" and ba_i > 0:
            be_i = rs3_breakeven_sell(ba_i, sid_i) if sid_i else int(round(ba_i / 0.98))
            roi_i = rs3_net_roi(ba_i, op_i, sid_i) if (op_i > 0 and sid_i) else (((op_i * 0.98) - ba_i) / float(ba_i) if op_i > 0 else 0.0)
            bits.append(f"BE `{fmt_gp(be_i)}` (`{roi_i*100:+.1f}%`)")
        if age_h_i > 0.05:
            age_lbl = f"{age_h_i/24.0:.1f}d" if age_h_i >= 24.0 else f"{age_h_i:.1f}h"
            bits.append(f"Open `{age_lbl}`")
        return f"\n  ↳ {' · '.join(bits)}" if bits else ""
    min_wd_roi = float(cfg.get("watchdog_min_roi", 0.04))
    stale_buy_h = float(cfg.get("stale_buy_cancel_hours", 6.0))
    dip_buy_h = float(cfg.get("dip_buy_cancel_hours", 24.0))
    dip_gap_pct = float(cfg.get("dip_bid_gap_pct", 0.035))
    dip_runaway_pct = float(cfg.get("dip_bid_runaway_pct", 0.18))
    underwater_sell_h = float(cfg.get("underwater_sell_review_hours", 48.0))
    stale_sell_h = float(cfg.get("stale_sell_reprice_hours", 24.0))
    hard_exit_h = float(cfg.get("hard_exit_sell_hours", 72.0))
    bankroll_gp = int(parse_num(cfg.get("bankroll_gp"), 4_000_000_000))
    max_conc_pct = float(cfg.get("max_concentration_pct", 0.30))
    now_utc_s = dt.datetime.fromtimestamp(now_ts, tz=dt.timezone.utc)
    m_recs = list(main_recs or [])
    f_recs = list(f2p_recs or [])
    m_idx = 0
    f_idx = 0
    out: List[str] = []
    action_lines: List[str] = []
    ok_hold_count = 0
    item_cap_map: Dict[str, int] = {}

    for ao in active_offer_rows:
        slot = str(ao.get("Slot", "")).strip()
        if not slot or not re.match(r"^(Main|F2P|Slot)\s+\d+$", slot, flags=re.IGNORECASE):
            continue
        is_f2p_slot = slot.lower().startswith("f2p")
        st = str(ao.get("Status", "")).strip().upper()
        nm = str(ao.get("Item_Name", "")).strip()
        qty = int(parse_num(ao.get("Qty"), 0))
        op = int(parse_num(ao.get("Offer_Price"), 0))
        ba = int(parse_num(ao.get("Bought_At"), 0))
        if st == "EMPTY" or not nm:
            if is_f2p_slot:
                if f_idx < len(f_recs):
                    rec_txt = f" → Buy/Flip {f_recs[f_idx]}"
                    f_idx += 1
                else:
                    rec_txt = " → Hold cash (no qualifying F2P-only play right now)"
            else:
                if m_idx < len(m_recs):
                    rec_txt = f" → Fill with {m_recs[m_idx]}"
                    m_idx += 1
                else:
                    rec_txt = " → Empty slot (check Boards 1–4 for top open play)"
            ln = f"• **{slot}** (`EMPTY`){rec_txt}"
            out.append(ln)
            action_lines.append(ln)
            continue
        if st not in ("OPEN_BUY", "OPEN_SELL"):
            continue
        placed_raw = str(ao.get("Placed_UTC", "")).strip().replace("UTC", "").replace("T", " ").rstrip("Z").strip()
        age_h = 0.0
        for fmt in ("%Y-%m-%d %H:%M", "%Y-%m-%d %H:%M:%S", "%Y-%m-%d"):
            try:
                p_dt = dt.datetime.strptime(placed_raw, fmt).replace(tzinfo=dt.timezone.utc)
                age_h = max(0.0, (now_utc_s - p_dt).total_seconds() / 3600.0)
                break
            except Exception:
                continue
        cap_unit = ba if (st == "OPEN_SELL" and ba > 0) else op
        if cap_unit > 0 and qty > 0:
            item_cap_map[nm] = item_cap_map.get(nm, 0) + (cap_unit * qty)
        sid = n2id.get(nm.lower(), 0)
        lr = latest.get(str(sid), {}) if sid else {}
        l_ib = int(lr.get("high") or 0)
        l_is = int(lr.get("low") or 0)
        age_s = fmt_price_age(lr, now_ts) if lr else "⏱️ N/A"
        is_action = False
        if st == "OPEN_BUY":
            horizon_h = float(parse_num(ao.get("Horizon_H"), 0.0))
            notes_l = str(ao.get("Notes", "") or "").lower()
            gap_below_is = ((l_is - op) / float(l_is)) if (l_is > op > 0) else 0.0
            is_dip_bid = (
                gap_below_is >= dip_gap_pct
                or horizon_h >= 12.0
                or any(k in notes_l for k in ("dip", "lowball", "overnight", "fast exit", "greedy"))
            )
            eff_stale_h = horizon_h if horizon_h > 0 else (dip_buy_h if is_dip_bid else stale_buy_h)

            if age_h >= eff_stale_h:
                act = f"⏳ **CANCEL BUY** — unfilled {age_h:.0f}h (>{eff_stale_h:.0f}h limit); free slot & redeploy"
                is_action = True
            elif l_is > 0 and l_ib > 0:
                if l_is > l_ib:
                    act = f"✅ **HOLD** — inverted spread (IS `{l_is:,}` > IB `{l_ib:,}`)"
                elif is_dip_bid and gap_below_is > dip_runaway_pct:
                    act = f"🛑 **CANCEL BUY** — market ran +{gap_below_is*100:.1f}% above dip bid (IS `{l_is:,}`); redeploy slot"
                    is_action = True
                elif is_dip_bid and gap_below_is >= dip_gap_pct:
                    act = f"🎯 **HOLD DIP BID** — resting {gap_below_is*100:.1f}% below IS `{l_is:,}` (waiting for wick/dump · {age_h:.1f}h/{eff_stale_h:.0f}h)"
                elif l_is > op:
                    new_bid = l_is + 1
                    tax_b = rs3_ge_tax(l_ib, sid) if sid else int(l_ib * 0.02)
                    net_new = (l_ib - tax_b - new_bid) * max(1, qty)
                    roi_new = (l_ib - tax_b - new_bid) / float(max(1, new_bid))
                    if roi_new >= min_wd_roi and net_new > 0:
                        act = f"⬆️ **RAISE BID → `{new_bid:,}`** — outbid @ IS `{l_is:,}`; leaves +{fmt_gp(net_new)} ({roi_new*100:.1f}%)"
                        is_action = True
                    elif is_dip_bid:
                        act = f"🎯 **HOLD DIP BID** — IS `{l_is:,}` ({gap_below_is*100:.1f}% above bid), chasing leaves {roi_new*100:+.1f}% (<4% floor)"
                    else:
                        act = f"🛑 **CANCEL / HOLD** — outbid @ IS `{l_is:,}`, chasing leaves only {roi_new*100:+.1f}% (<4% floor)"
                        is_action = True
                else:
                    act = f"✅ **HOLD** — top of book (`{op:,}` >= IS `{l_is:,}`)"
            else:
                act = "✅ **HOLD** — awaiting fresh market tick"
            ln = f"• **{slot} BUY** `{qty:,}×` **{wiki_item_link(nm, sid)}** @ `{op:,}` ({age_s}) → {act}" + _slot_meta_line(sid, st, l_is, l_ib, lr, ba, op, age_h)
            out.append(ln)
            if is_action:
                action_lines.append(ln)
            else:
                ok_hold_count += 1
        else:  # OPEN_SELL
            is_patient_gwd_set = nm.lower() in GWD1_PATIENT_SETS
            gwd_spike_roi = float(cfg.get("gwd1_set_spike_roi", 0.15))
            tax_op = rs3_ge_tax(op, sid) if sid else int(op * 0.02)
            be = rs3_breakeven_sell(ba, sid) if ba > 0 else 0
            net_op = (op - tax_op - ba) * max(1, qty) if ba > 0 else 0
            bond_target_gp = int(parse_num(cfg.get("bond_sell_target_gp"), 140_000_000))
            if l_ib > 0:
                if nm.lower() == "bond" and l_ib < bond_target_gp:
                    act = f"🛡️ **HOLD BOND (Patient Target `{fmt_gp(bond_target_gp)}`)** — live IB `{l_ib:,}` below target; handled by Bond Watch"
                elif is_patient_gwd_set and op > 0 and l_ib >= int(op * 1.03):
                    sp_sell = max(1, l_ib - 1)
                    sp_net = rs3_net_per_item(ba, sp_sell, sid) * max(1, qty) if ba > 0 else 0
                    sp_roi = rs3_net_roi(ba, sp_sell, sid) if ba > 0 else 0.0
                    extra_sp = f"; locks +{fmt_gp(sp_net)} ({sp_roi*100:.1f}%)" if ba > 0 else ""
                    act = f"🚀 **SPIKE SELL → `{sp_sell:,}`** — set IB jumped to `{l_ib:,}`{extra_sp}"
                    is_action = True
                elif (not is_patient_gwd_set) and (not any(k in nm.lower() for k in ("santa hat", "partyhat", "h'ween", "halloween", "pumpkin", "dye", "bond", "black nails"))) and age_h >= hard_exit_h:
                    hx_p = max(1, l_ib - 1)
                    be_bit = f" vs BE `{be:,}`" if be > 0 else ""
                    act = f"🛑 **>72h DEAD SLOT ({age_h:.0f}h) — EXIT → `{hx_p:,}`** — live IB `{l_ib:,}`{be_bit}; recycle slot"
                    is_action = True
                elif l_ib < op:
                    new_sell = max(1, l_ib - 1)
                    tax_ns = rs3_ge_tax(new_sell, sid) if sid else int(new_sell * 0.02)
                    if ba > 0:
                        net_ns = (new_sell - tax_ns - ba) * max(1, qty)
                        roi_ns = (new_sell - tax_ns - ba) / float(ba)
                        if is_patient_gwd_set and (roi_ns < gwd_spike_roi or l_ib < int(op * 0.96)):
                            act = f"🛡️ **HOLD SET (Wait for Spike)** — IB `{l_ib:,}` ({roi_ns*100:+.1f}% ROI); no rush to chase undercut"
                        elif new_sell >= be and roi_ns >= min_wd_roi and net_ns > 0:
                            act = f"⬇️ **LOWER SELL → `{new_sell:,}`** — undercut @ IB `{l_ib:,}`; locks +{fmt_gp(net_ns)} ({roi_ns*100:.1f}%)"
                            is_action = True
                        elif age_h >= underwater_sell_h and l_ib < be:
                            act = f"🛑 **CUT vs HOLD** — underwater {age_h:.0f}h (IB `{l_ib:,}` vs BE `{be:,}`)"
                            is_action = True
                        elif l_ib < int(ba * 0.94):
                            act = f"🛑 **REVIEW / STOP-LOSS** — IB `{l_ib:,}` >6% under cost (BE `{be:,}`)"
                            is_action = True
                        else:
                            act = f"⚠️ **HOLD** — undercut @ IB `{l_ib:,}` (chasing drops <4% ROI or <BE `{be:,}`)"
                    else:
                        act = f"⬇️ **LOWER SELL → `{new_sell:,}`** — undercut @ IB `{l_ib:,}`"
                        is_action = True
                elif (not is_patient_gwd_set) and (not any(k in nm.lower() for k in ("santa hat", "partyhat", "h'ween", "halloween", "pumpkin", "dye", "bond", "black nails"))) and age_h >= stale_sell_h and (l_ib < op or (ba > 0 and l_ib >= int(be * 1.02))):
                    step_p = max(1, l_ib - 1)
                    tax_st = rs3_ge_tax(step_p, sid) if sid else int(step_p * 0.02)
                    if ba > 0:
                        net_st = (step_p - tax_st - ba) * max(1, qty)
                        roi_st = (step_p - tax_st - ba) / float(ba)
                        act = f"⏱️ **>24h REPRICE TO IB ({age_h:.0f}h) → `{step_p:,}`** — recycle slot ({'+' if net_st >= 0 else ''}{fmt_gp(net_st)} / {roi_st*100:+.1f}%)"
                    else:
                        act = f"⏱️ **>24h REPRICE TO IB ({age_h:.0f}h) → `{step_p:,}`** — sitting above IB `{l_ib:,}`; recycle slot"
                    is_action = True
                else:
                    profit_s = f" (est +{fmt_gp(net_op)})" if (ba > 0 and net_op > 0) else ""
                    act = f"✅ **HOLD** — competitive vs IB `{l_ib:,}`{profit_s}"
            else:
                act = "✅ **HOLD** — awaiting fresh market tick"
            ln = f"• **{slot} SELL** `{qty:,}×` **{wiki_item_link(nm, sid)}** @ `{op:,}` ({age_s}) → {act}" + _slot_meta_line(sid, st, l_is, l_ib, lr, ba, op, age_h)
            out.append(ln)
            if is_action:
                action_lines.append(ln)
            else:
                ok_hold_count += 1

    # v5.0.0 Portfolio Concentration Guard (>30% bankroll in one item)
    conc_warns: List[str] = []
    if bankroll_gp > 0:
        for inm, cap_v in sorted(item_cap_map.items(), key=lambda x: -x[1]):
            pct = cap_v / float(bankroll_gp)
            if pct > max_conc_pct:
                conc_warns.append(f"⚠️ **CONCENTRATION:** **{inm}** is `{fmt_gp(cap_v)}` (**{pct*100:.0f}%** of bankroll > 30% cap — trim before adding)")
    if compact_action_only:
        res = list(action_lines)
        if ok_hold_count > 0:
            res.append(f"✅ **Other {ok_hold_count} slot(s) on track** — no action needed.")
        elif not res:
            res.append("✅ All slots on track — no action needed.")
        res.extend(conc_warns)
        return res
    out.extend(conc_warns)
    return out


def _optimize_held_potion_exit(
    item_name: str,
    qty: int,
    avg_cost: int,
    n2id: Dict[str, int],
    latest: Dict[str, Any],
    flask_cost_gp: int,
    volumes: Optional[Dict[str, int]] = None,
    h1: Optional[Dict[str, Any]] = None,
    now_ts: int = 0,
) -> Optional[Dict[str, Any]]:
    """Compare all tradeable exits for a held potion: As-Is vs Vial (3)/(4) vs Flask (6).
    Returns dict with best_name, best_id, best_sell, best_net_per_dose, as_is_net_per_dose,
    total_net_gp, total_gain_vs_asis, mode ('AS_IS' | 'VIAL_DECANT' | 'FLASK_DECANT'), out_qty, vol_d.
    """
    m_vial = re.match(r"^(.+?)\s*\(([1-4])\)$", item_name.strip())
    m_flask = re.match(r"^(.+?)\s+flask\s*\(([1-6])\)$", item_name.strip(), flags=re.IGNORECASE)
    if not m_vial and not m_flask:
        return None

    if m_vial:
        base = m_vial.group(1).strip()
        cur_doses = int(m_vial.group(2))
        is_currently_flask = False
    else:
        base = m_flask.group(1).strip()
        cur_doses = int(m_flask.group(2))
        is_currently_flask = True

    total_doses = qty * cur_doses
    if total_doses < 3:
        return None

    # Candidate target forms: always check as-is; if vial, check (3), (4), and flask (6)
    base_no_pot = re.sub(r"\s+potion$", "", base, flags=re.IGNORECASE).strip()
    cand_specs: List[Tuple[str, int, str]] = [(item_name.strip(), cur_doses, "AS_IS")]
    if not is_currently_flask:
        for d in (3, 4):
            if d != cur_doses:
                cand_specs.append((f"{base} ({d})", d, "VIAL_DECANT"))
        # Flask (6) candidates (Extreme potions have untradeable flasks, so n2id lookup naturally filters them)
        for f_name in (f"{base_no_pot} flask (6)", f"{base} flask (6)"):
            if f_name.lower() in n2id:
                cand_specs.append((f_name, 6, "FLASK_DECANT"))
                break

    cost_per_dose = (avg_cost / float(cur_doses)) if avg_cost > 0 else 0.0
    evaluated: List[Dict[str, Any]] = []
    seen_cands: set = set()

    for cname, cdoses, cmode in cand_specs:
        ckey = cname.lower()
        if ckey in seen_cands:
            continue
        seen_cands.add(ckey)
        cid = n2id.get(ckey, 0)
        if not cid:
            continue
        lr = latest.get(str(cid), {})
        hi = int(lr.get("high") or 0)
        lo = int(lr.get("low") or 0)
        if hi <= 0:
            continue
        sell_p = max(1, hi - 1)
        tax_u = rs3_ge_tax(sell_p, cid)
        net_u = sell_p - tax_u
        extra_cost_u = flask_cost_gp if cmode == "FLASK_DECANT" else 0
        net_after_flask = net_u - extra_cost_u
        net_per_dose = net_after_flask / float(cdoses)
        out_qty = total_doses // cdoses
        if out_qty <= 0:
            continue
        vol_d = resolve_daily_vol(cid, volumes or {}, None, h1 or {}) if (volumes or h1) else 0
        h1_row = (h1 or {}).get(str(cid), {}) if h1 else {}
        h1_tot_vol = int((h1_row.get("highPriceVolume") or 0) + (h1_row.get("lowPriceVolume") or 0))
        # v5.3.20: Strict liquidity & anti-trap gate for non-AS_IS decant targets
        # Never recommend burning Potion flasks or decanting into dead/thin order books (e.g., 209/d flasks)
        is_liquid_target = True
        if cmode != "AS_IS":
            min_vol = 1500 if cmode == "FLASK_DECANT" else 1000
            if vol_d < min_vol:
                is_liquid_target = False
            elif out_qty > max(1, int(vol_d * 0.25)):
                # Output stack exceeds 25% of daily volume -> guaranteed bag / book crash
                is_liquid_target = False
            elif lo <= 0 or hi > int(lo * 1.60):
                # Thin-book 1-off spiked IB or missing IS floor
                is_liquid_target = False
            elif h1 and h1_tot_vol < 15:
                # Dead 1h order book
                is_liquid_target = False
            elif now_ts > 0:
                ht_age = now_ts - int(lr.get("highTime") or 0)
                if int(lr.get("highTime") or 0) <= 0 or ht_age > 7200:
                    is_liquid_target = False
        # Profit over known cost basis (if known), else gross net value
        if cost_per_dose > 0:
            tot_net = int((net_per_dose - cost_per_dose) * out_qty * cdoses)
            tot_cost = int(cost_per_dose * out_qty * cdoses) + (extra_cost_u * out_qty)
            roi = tot_net / float(max(1, tot_cost))
        else:
            tot_net = int(net_after_flask * out_qty)
            roi = 0.0
        evaluated.append({
            "name": cname,
            "id": cid,
            "doses": cdoses,
            "mode": cmode,
            "sell": sell_p,
            "out_qty": out_qty,
            "net_per_dose": net_per_dose,
            "total_net_gp": tot_net,
            "roi": roi,
            "vol_d": vol_d,
            "is_liquid_target": is_liquid_target,
            "lr": lr,
        })

    if not evaluated:
        return None

    as_is = next((x for x in evaluated if x["mode"] == "AS_IS"), evaluated[0])
    # Only allow decant targets that pass strict daily volume, stack-ratio, spread, and freshness gates
    viable = [x for x in evaluated if x["mode"] == "AS_IS" or x["is_liquid_target"]]
    best = max(viable or [as_is], key=lambda x: x["net_per_dose"])
    gain_vs_asis = int((best["net_per_dose"] - as_is["net_per_dose"]) * total_doses)
    return {
        "best": best,
        "as_is": as_is,
        "gain_vs_asis": gain_vs_asis,
        "total_doses": total_doses,
    }


def build_bank_inventory_sell_lines(
    bank_rows: List[Dict[str, str]],
    mapping: Dict[int, Dict[str, Any]],
    latest: Dict[str, Any],
    now_ts: int,
    active_offer_names: Optional[set] = None,
    max_items: int = 8,
    active_offer_rows: Optional[List[Dict[str, str]]] = None,
    volumes: Optional[Dict[str, int]] = None,
    h1: Optional[Dict[str, Any]] = None,
    peak_timing_map: Optional[Dict[int, Dict[str, Any]]] = None,
) -> Tuple[List[str], List[str]]:
    """Scan Bank_Inventory AND active GE slots for optimal exit paths:
    - Regular items: sell as-is when above break-even.
    - Held potions (Bank/Backpack/GE): 3-way check (As-Is vs Vial (3)/(4) vs Flask (6)).
    - Alchemical hydrix (Bank/Backpack/GE): Whole vs 10x Alchemical hydrix dust.
    Returns (all_display_lines, profit_ready_lines).
    """
    if not bank_rows and not active_offer_rows:
        return (
            ["ℹ️ Set GitHub Secret `BANK_INVENTORY_CSV_URL` to track bank & backpack sell timing."],
            [],
        )
    active_set = active_offer_names or set()
    n2id = {str(info.get("name", "")).strip().lower(): iid for iid, info in mapping.items() if info.get("name")}
    profit_hits: List[Tuple[int, str]] = []
    seen_opt_keys: set = set()

    # Determine effective Potion flask cost (prefer Ammon's held Potion flask Avg_Cost_GP, fallback live IB)
    flask_id = n2id.get("potion flask", 23191)
    flask_cost_gp = int((latest.get(str(flask_id), {}) or {}).get("high") or 15000)
    for _r in bank_rows or []:
        if str(_r.get("Item_Name", "")).strip().lower() == "potion flask" and str(_r.get("Status", "")).strip().upper() != "SOLD":
            _fc = int(parse_num(_r.get("Avg_Cost_GP"), 0))
            if _fc > 0:
                flask_cost_gp = _fc
                break

    # 1. Scan Bank_Inventory rows (Sell_Eligible=YES, not SOLD)
    for row in bank_rows or []:
        elig = str(row.get("Sell_Eligible", "")).strip().upper()
        st = str(row.get("Status", "")).strip().upper()
        nm = str(row.get("Item_Name", "")).strip()
        tab = str(row.get("Tab", "Bank")).strip() or "Bank"
        if elig != "YES" or st == "SOLD" or not nm or nm.startswith("["):
            continue
        qty = int(parse_num(row.get("Qty"), 0))
        if qty <= 0:
            continue
        avg_cost = int(parse_num(row.get("Avg_Cost_GP"), 0))
        sid = n2id.get(nm.lower(), 0)
        if not sid:
            continue

        # Special Check A: Potion 3-way exit optimizer (runs even if cost is unknown when decant beats as-is)
        pot_opt = _optimize_held_potion_exit(nm, qty, avg_cost, n2id, latest, flask_cost_gp, volumes=volumes, h1=h1, now_ts=now_ts)
        if pot_opt is not None:
            best = pot_opt["best"]
            as_is = pot_opt["as_is"]
            gain = pot_opt["gain_vs_asis"]
            age_s = fmt_price_age(best["lr"], now_ts)
            ib_age_sec = price_age_seconds(best["lr"], now_ts)
            stale_warn = " ⚠️ *stale IB*" if ib_age_sec > 3600 else ""
            min_gain_req = 500_000 if best["mode"] == "FLASK_DECANT" else 250_000
            min_mult_req = 1.10 if best["mode"] == "FLASK_DECANT" else 1.05
            if best["mode"] != "AS_IS" and gain >= min_gain_req and best["net_per_dose"] > as_is["net_per_dose"] * min_mult_req:
                # Decanting beats selling as-is with verified liquidity!
                if avg_cost <= 0 or best["total_net_gp"] > 0:
                    tag = "🧪 **DECANT→FLASK**" if best["mode"] == "FLASK_DECANT" else "🧪 **DECANT→VIAL**"
                    extra = f" (Net **+{fmt_gp(best['total_net_gp'])}** · **+{fmt_gp(gain)}** vs as-is" if avg_cost > 0 else f" (**+{fmt_gp(gain)}** extra vs as-is"
                    vol_s = f" · Vol `{fmt_daily_vol(best['vol_d'])}`" if best.get("vol_d", 0) > 0 else ""
                    line = (
                        f"• {tag} ({tab}) `{qty:,}×` **{wiki_item_link(nm, sid)}** → `{best['out_qty']:,}×` "
                        f"**{wiki_item_link(best['name'], best['id'])}** @ `{best['sell']:,}`"
                        f"{extra}{vol_s} · {age_s}){stale_warn}"
                    )
                    profit_hits.append((max(gain, best["total_net_gp"] if avg_cost > 0 else gain), line))
                    seen_opt_keys.add(nm.lower())
                    continue

        if nm.lower() in active_set:
            continue

        lr = latest.get(str(sid), {})
        l_ib = int(lr.get("high") or 0)
        if l_ib <= 0:
            continue
        age_s = fmt_price_age(lr, now_ts)
        sell_target = max(1, l_ib - 1)
        tax_u = rs3_ge_tax(sell_target, sid)
        ib_age_sec = price_age_seconds(lr, now_ts)
        stale_warn = " ⚠️ *stale IB (>60m) — check 1 first*" if ib_age_sec > 3600 else ""

        if avg_cost > 0:
            be = rs3_breakeven_sell(avg_cost, sid)
            net_tot = (sell_target - tax_u - avg_cost) * qty
            roi = (sell_target - tax_u - avg_cost) / float(avg_cost)
            spike_raw = str(row.get("Alert_Spike_Pct", "") or "").strip()
            min_spike_roi = 0.0
            if spike_raw:
                try:
                    _sv = float(spike_raw.replace("%", "").strip())
                    min_spike_roi = (_sv / 100.0) if ("%" in spike_raw or _sv > 1.0) else _sv
                except Exception:
                    min_spike_roi = 0.0
            if min_spike_roi <= 0.0 and nm.lower() in GWD1_PATIENT_SETS:
                min_spike_roi = 0.15
            if min_spike_roi > 0.0:
                qualifies = sell_target >= be and roi >= min_spike_roi and net_tot >= 200_000
                tag_str = f"🔥 **SPIKE SELL (≥{min_spike_roi*100:.0f}%)**"
            else:
                qualifies = sell_target >= be and ((net_tot >= 500_000 and roi >= 0.02) or (net_tot >= 200_000 and roi >= 0.06))
                tag_str = "💰 **LIST NOW**"
            if qualifies:
                peak_inline = ""
                if _is_priority_peak_item(nm.lower()) and peak_timing_map and sid in peak_timing_map:
                    pt = peak_timing_map[sid]
                    d_lbl = pt.get("best_3h_lbl", "")
                    d_px = pt.get("best_3h_px", 0)
                    w_day = pt.get("best_day_name", "")
                    w_px = pt.get("best_day_px", 0)
                    p75_v = pt.get("p75_7d", 0)
                    p85_v = pt.get("p85_7d", 0)
                    parts_p = []
                    if d_lbl and d_px > 0:
                        parts_p.append(f"Daily: **{d_lbl}** (`~{fmt_gp(d_px)}`)")
                    if w_day and w_px > 0:
                        parts_p.append(f"Weekly: **{w_day}** (`~{fmt_gp(w_px)}`)")
                    if p75_v > 0 and p85_v > 0:
                        parts_p.append(f"7d p75–p85: `{fmt_gp(p75_v)}–{fmt_gp(p85_v)}`")
                    if parts_p:
                        peak_inline = " · ⏰ " + " | ".join(parts_p)
                line = (
                    f"• {tag_str} ({tab}) `{qty:,}×` **{wiki_item_link(nm, sid)}** → Sell @ `{sell_target:,}` "
                    f"(Cost `{avg_cost:,}` · BE `{be:,}` · **+{fmt_gp(net_tot)}** / {roi*100:+.1f}% · {age_s}){peak_inline}{stale_warn}"
                )
                profit_hits.append((net_tot, line))

    # 2. Scan Active GE Offers for conversion/decant upgrades (e.g., Alchemical hydrix -> 10x dust, active potion buys)
    dust_id = n2id.get("alchemical hydrix dust", 50459)
    hydrix_id = n2id.get("alchemical hydrix", 50457)
    for ao in active_offer_rows or []:
        st = str(ao.get("Status", "")).strip().upper()
        nm = str(ao.get("Item_Name", "")).strip()
        slot = str(ao.get("Slot", "GE")).strip()
        if st not in ("OPEN_BUY", "OPEN_SELL") or not nm:
            continue
        qty = int(parse_num(ao.get("Qty"), 0))
        if qty <= 0:
            continue
        bought_at = int(parse_num(ao.get("Bought_At"), 0)) or int(parse_num(ao.get("Offer_Price"), 0))

        # Check Alchemical hydrix -> 10x dust conversion on open sells
        if nm.lower() == "alchemical hydrix" and st == "OPEN_SELL" and dust_id:
            dlr = latest.get(str(dust_id), {})
            hlr = latest.get(str(hydrix_id), {})
            d_hi = int(dlr.get("high") or 0)
            h_hi = int(hlr.get("high") or 0)
            if d_hi > 0 and h_hi > 0:
                d_sell = max(1, d_hi - 1)
                d_net_10 = (d_sell - rs3_ge_tax(d_sell, dust_id)) * 10
                h_sell = max(1, h_hi - 1)
                h_net_1 = h_sell - rs3_ge_tax(h_sell, hydrix_id)
                diff_ea = d_net_10 - h_net_1
                if diff_ea >= 500_000:
                    profit_ea = d_net_10 - bought_at if bought_at > 0 else diff_ea
                    line = (
                        f"• 💎 **GRIND→DUST** ({slot}) **{wiki_item_link(nm, hydrix_id)}** → `10×` "
                        f"**{wiki_item_link('Alchemical hydrix dust', dust_id)}** @ `{d_sell:,}` "
                        f"(Net `{fmt_gp(d_net_10)}`/ea vs whole `{fmt_gp(h_net_1)}` · **+{fmt_gp(diff_ea)}/ea** better)"
                    )
                    profit_hits.append((diff_ea * qty, line))

        # Check active potion slots for better decant exit
        if nm.lower() not in seen_opt_keys:
            pot_opt = _optimize_held_potion_exit(nm, qty, bought_at, n2id, latest, flask_cost_gp, volumes=volumes, h1=h1, now_ts=now_ts)
            if pot_opt is not None:
                best = pot_opt["best"]
                as_is = pot_opt["as_is"]
                gain = pot_opt["gain_vs_asis"]
                min_mult_ge = 1.10 if best["mode"] == "FLASK_DECANT" else 1.05
                if best["mode"] != "AS_IS" and gain >= 500_000 and best["net_per_dose"] > as_is["net_per_dose"] * min_mult_ge:
                    tag = "🧪 **PLAN→FLASK**" if best["mode"] == "FLASK_DECANT" else "🧪 **PLAN→VIAL**"
                    vol_s = f" · Vol `{fmt_daily_vol(best['vol_d'])}`" if best.get("vol_d", 0) > 0 else ""
                    line = (
                        f"• {tag} ({slot}) `{qty:,}×` **{wiki_item_link(nm, n2id.get(nm.lower(), 0))}** → "
                        f"`{best['out_qty']:,}×` **{wiki_item_link(best['name'], best['id'])}** @ `{best['sell']:,}` "
                        f"(Est **+{fmt_gp(best['total_net_gp'])}** · **+{fmt_gp(gain)}** vs as-is{vol_s})"
                    )
                    profit_hits.append((gain, line))
                    seen_opt_keys.add(nm.lower())

    profit_hits.sort(key=lambda x: x[0], reverse=True)
    profit_lines = [ln for _, ln in profit_hits[:max_items]]
    combined = list(profit_lines)
    if not combined:
        combined = ["✅ No bank/backpack bags or decant upgrades firing right now."]
    return combined, profit_lines


def _is_priority_peak_item(nm_lower: str) -> bool:
    """True for armour sets, Godswords, and Anima core items (annotated inline on Spike Sells too)."""
    if nm_lower in PEAK_SELL_PROFILES:
        return True
    return ("armour set" in nm_lower) or ("robes of subjugation set" in nm_lower) or ("godsword" in nm_lower) or ("anima core" in nm_lower)


def _hour_in_ranges(hr: int, ranges: List[Tuple[int, int]]) -> bool:
    return any(s <= hr < e for s, e in ranges)


def _fmt_peak_px(v: float) -> str:
    if v < 100_000:
        return f"{int(round(v)):,}"
    return fmt_gp(v)


def _fmt_3h_block_lbl(start_hr: int) -> str:
    end_hr = (start_hr + 3) % 24
    def _h(h: int) -> str:
        if h == 0: return "12AM"
        if h == 12: return "12PM"
        return f"{h}AM" if h < 12 else f"{h - 12}PM"
    return f"{_h(start_hr)}–{_h(end_hr)} CST"


def _pct_linear(vals: List[float], p: float) -> float:
    if not vals:
        return 0.0
    s = sorted(vals)
    k = (len(s) - 1) * p
    f = int(k)
    c = min(f + 1, len(s) - 1)
    return s[f] + (s[c] - s[f]) * (k - f)


def _analyze_item_peak_timing(iid: int) -> Dict[str, Any]:
    """Fetch 7d (1h) + 30d (6h) Wiki /timeseries and compute empirical CST daily & weekly peak sell times/prices."""
    try:
        cst_tz = ZoneInfo("America/Chicago")
    except Exception:
        cst_tz = dt.timezone(dt.timedelta(hours=-6))
    day_names = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]
    out: Dict[str, Any] = {}

    # 7d 1h candles -> Daily 3h CST block peak + 7d p75/p85
    try:
        resp7 = http_get_json(f"{WIKI_BASE}/timeseries?lookback=7d&id={iid}", timeout=8)
        pts7 = resp7.get("data", []) if isinstance(resp7, dict) else []
        ibs7 = [float(p["avgHighPrice"]) for p in pts7 if p.get("avgHighPrice")]
        if ibs7:
            med7 = float(statistics.median(ibs7))
            out["med_7d"] = med7
            out["p75_7d"] = _pct_linear(ibs7, 0.75)
            out["p85_7d"] = _pct_linear(ibs7, 0.85)
            out["max_7d"] = max(ibs7)
            blocks: Dict[int, List[float]] = {h: [] for h in range(0, 24, 3)}
            for p in pts7:
                v = p.get("avgHighPrice")
                if not v:
                    continue
                d_cst = dt.datetime.fromtimestamp(int(p["timestamp"]), tz=dt.timezone.utc).astimezone(cst_tz)
                b_start = (d_cst.hour // 3) * 3
                blocks[b_start].append(float(v))
            scored_b = []
            for b_start, vals in blocks.items():
                if vals:
                    bm = float(statistics.median(vals))
                    scored_b.append(((bm / med7 - 1.0) * 100.0 if med7 > 0 else 0.0, b_start, bm, len(vals)))
            if scored_b:
                robust_b = [x for x in scored_b if x[3] >= 3] or scored_b
                robust_b.sort(reverse=True)
                scored_b.sort(reverse=True)
                best_pct, best_s, best_px, _ = robust_b[0]
                worst_pct, worst_s, _, _ = scored_b[-1]
                out["best_3h_start"] = best_s
                out["best_3h_end"] = best_s + 3
                out["best_3h_lbl"] = _fmt_3h_block_lbl(best_s)
                out["best_3h_px"] = best_px
                out["best_3h_pct"] = best_pct
                out["worst_3h_start"] = worst_s
                out["worst_3h_lbl"] = _fmt_3h_block_lbl(worst_s)
                out["worst_3h_pct"] = worst_pct
    except Exception:
        pass

    # 30d 6h candles -> Weekly day-of-week peak + 30d med/p75/p85
    try:
        resp30 = http_get_json(f"{WIKI_BASE}/timeseries?lookback=30d&id={iid}", timeout=8)
        pts30 = resp30.get("data", []) if isinstance(resp30, dict) else []
        ibs30 = [float(p["avgHighPrice"]) for p in pts30 if p.get("avgHighPrice")]
        if ibs30:
            med30 = float(statistics.median(ibs30))
            out["med_30d"] = med30
            out["p75_30d"] = _pct_linear(ibs30, 0.75)
            out["p85_30d"] = _pct_linear(ibs30, 0.85)
            by_day: Dict[int, List[float]] = {d: [] for d in range(7)}
            for p in pts30:
                v = p.get("avgHighPrice")
                if not v:
                    continue
                d_cst = dt.datetime.fromtimestamp(int(p["timestamp"]), tz=dt.timezone.utc).astimezone(cst_tz)
                by_day[d_cst.weekday()].append(float(v))
            scored_d = []
            for d_idx, vals in by_day.items():
                if vals:
                    dm = float(statistics.median(vals))
                    scored_d.append(((dm / med30 - 1.0) * 100.0 if med30 > 0 else 0.0, d_idx, dm))
            if scored_d:
                scored_d.sort(reverse=True)
                bd_pct, bd_idx, bd_px = scored_d[0]
                wd_pct, wd_idx, _ = scored_d[-1]
                out["best_day_idx"] = bd_idx
                out["best_day_name"] = day_names[bd_idx]
                out["best_day_px"] = bd_px
                out["best_day_pct"] = bd_pct
                out["worst_day_idx"] = wd_idx
                out["worst_day_name"] = day_names[wd_idx]
                out["worst_day_pct"] = wd_pct
    except Exception:
        pass

    return out


def fetch_item_peak_timing_batch(
    item_ids: List[int],
    now_ts: int,
    ttl_sec: int = 7200,
) -> Dict[int, Dict[str, Any]]:
    """v5.3.25: Cached (2h TTL) concurrent 7d+30d peak sell-time & price fetcher for held items."""
    cache = load_json(PEAK_TIMING_CACHE_PATH, {}) or {}
    if not isinstance(cache, dict):
        cache = {}
    items_cache = cache.get("items", {})
    if not isinstance(items_cache, dict):
        items_cache = {}

    result: Dict[int, Dict[str, Any]] = {}
    to_fetch: List[int] = []
    seen = set()
    for iid in item_ids:
        if iid in seen or iid <= 0:
            continue
        seen.add(iid)
        entry = items_cache.get(str(iid))
        if isinstance(entry, dict) and (now_ts - int(entry.get("ts", 0))) < ttl_sec and entry.get("data"):
            result[iid] = entry["data"]
        else:
            to_fetch.append(iid)

    if to_fetch:
        with ThreadPoolExecutor(max_workers=8) as pool:
            futs = {pool.submit(_analyze_item_peak_timing, iid): iid for iid in to_fetch}
            for fut in as_completed(futs):
                iid = futs[fut]
                try:
                    data = fut.result()
                    if data:
                        result[iid] = data
                        items_cache[str(iid)] = {"ts": now_ts, "data": data}
                except Exception:
                    pass
        try:
            save_json(PEAK_TIMING_CACHE_PATH, {"updated_ts": now_ts, "items": items_cache})
        except Exception:
            pass
    return result


def collect_held_flip_items(
    bank_inv_rows: List[Dict[str, str]],
    mapping: Dict[int, Dict[str, Any]],
    latest: Dict[str, Any],
    active_offer_rows: Optional[List[Dict[str, Any]]] = None,
    max_items: int = 30,
    min_value_gp: int = 1_000_000,
) -> List[Dict[str, Any]]:
    """Collect active flipping holdings (Bank_Inventory Sell_Eligible=YES + active OPEN_SELL), top max_items."""
    n2id: Dict[str, int] = {}
    for iid, info in mapping.items():
        nm_l = str(info.get("name", "")).strip().lower()
        if nm_l:
            n2id[nm_l] = int(iid)

    tracked: Dict[str, Dict[str, Any]] = {}
    for row in bank_inv_rows or []:
        elig = str(row.get("Sell_Eligible", "")).strip().upper()
        st = str(row.get("Status", "")).strip().upper()
        if elig not in ("YES", "Y", "TRUE", "1") or st in ("SOLD", "HOLD", "LISTED"):
            continue
        nm = str(row.get("Item_Name", "")).strip()
        nm_l = nm.lower()
        sid = n2id.get(nm_l)
        if not sid:
            continue
        qty = int(parse_num(row.get("Qty"), 0))
        if qty <= 0:
            continue
        avg_cost = int(parse_num(row.get("Avg_Cost_GP"), 0))
        lr = latest.get(str(sid), {})
        l_ib = int(lr.get("high") or 0)
        est_val = max(l_ib, avg_cost) * qty
        # Keep priority items (sets/ZGS/Anima) always; otherwise require meaningful flip value (>= min_value_gp)
        if not _is_priority_peak_item(nm_l) and est_val < min_value_gp:
            continue
        tab = str(row.get("Tab", "Bank")).strip() or "Bank"
        if nm_l in tracked:
            prev = tracked[nm_l]
            tot_q = prev["qty"] + qty
            if prev["avg_cost"] > 0 and avg_cost > 0:
                prev["avg_cost"] = int((prev["avg_cost"] * prev["qty"] + avg_cost * qty) / tot_q)
            elif avg_cost > 0:
                prev["avg_cost"] = avg_cost
            prev["qty"] = tot_q
            prev["est_val"] = max(prev["l_ib"], prev["avg_cost"]) * tot_q
        else:
            tracked[nm_l] = {
                "sid": sid, "name": nm, "nm_l": nm_l, "qty": qty,
                "avg_cost": avg_cost, "l_ib": l_ib, "est_val": est_val, "loc": tab,
                "is_priority": _is_priority_peak_item(nm_l),
            }

    for ao in active_offer_rows or []:
        st = str(ao.get("Status", "")).strip().upper()
        nm = str(ao.get("Item_Name", "")).strip()
        nm_l = nm.lower()
        if st != "OPEN_SELL" or not nm:
            continue
        sid = n2id.get(nm_l)
        if not sid:
            continue
        qty = int(parse_num(ao.get("Qty"), 0))
        if qty <= 0:
            continue
        bought_at = int(parse_num(ao.get("Bought_At"), 0))
        lr = latest.get(str(sid), {})
        l_ib = int(lr.get("high") or 0)
        est_val = max(l_ib, bought_at) * qty
        slot = str(ao.get("Slot", "GE")).strip()
        if nm_l not in tracked and (est_val >= min_value_gp or _is_priority_peak_item(nm_l)):
            tracked[nm_l] = {
                "sid": sid, "name": nm, "nm_l": nm_l, "qty": qty,
                "avg_cost": bought_at, "l_ib": l_ib, "est_val": est_val, "loc": slot,
                "is_priority": _is_priority_peak_item(nm_l),
            }

    items = list(tracked.values())
    items.sort(key=lambda x: (0 if x["is_priority"] else 1, -x["est_val"]))
    return items[:max_items]


def _compute_peak_window_status(
    peak_hours: List[Tuple[int, int]],
    best_days: set,
    trough_days: set,
    trough_hours: List[Tuple[int, int]],
    now_cst_dt: dt.datetime,
) -> Dict[str, Any]:
    """Compute live CST peak sell-window state & exact countdown to next peak."""
    wd = now_cst_dt.weekday()
    hr = now_cst_dt.hour
    in_peak_hr = _hour_in_ranges(hr, peak_hours)
    is_trough_day = wd in trough_days
    is_trough_hr = _hour_in_ranges(hr, trough_hours)
    in_window_now = in_peak_hr and not is_trough_day
    is_trough_now = is_trough_day or is_trough_hr

    next_peak_dt = None
    day_names = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]
    cur_floor = now_cst_dt.replace(minute=0, second=0, microsecond=0)
    for step_h in range(1, 169):
        cand = cur_floor + dt.timedelta(hours=step_h)
        c_wd = cand.weekday()
        c_hr = cand.hour
        if c_wd in trough_days:
            continue
        if _hour_in_ranges(c_hr, peak_hours):
            if trough_days and best_days and c_wd not in best_days:
                continue
            next_peak_dt = cand
            break

    hrs_to_next = 0.0
    next_lbl = ""
    if next_peak_dt is not None:
        delta_sec = max(0.0, (next_peak_dt - now_cst_dt).total_seconds())
        hrs_to_next = delta_sec / 3600.0
        h_int = int(delta_sec // 3600)
        m_int = int((delta_sec % 3600) // 60)
        h12 = next_peak_dt.hour % 12 or 12
        ampm = "AM" if next_peak_dt.hour < 12 else "PM"
        day_s = "Today" if next_peak_dt.date() == now_cst_dt.date() else day_names[next_peak_dt.weekday()]
        next_lbl = f"{day_s} {h12}{ampm} ({h_int}h {m_int:02d}m)"

    return {
        "in_window_now": in_window_now,
        "is_trough_now": is_trough_now,
        "is_trough_day": is_trough_day,
        "hrs_to_next": hrs_to_next,
        "next_lbl": next_lbl,
    }


def build_peak_window_check_lines(
    held_items: List[Dict[str, Any]],
    peak_timing_map: Dict[int, Dict[str, Any]],
    now_ts: int,
) -> List[str]:
    """v5.3.25: Every-report Daily & Weekly Peak Sell Schedule for ALL held flipping items (up to 30)."""
    if not held_items:
        return []
    now_utc = dt.datetime.fromtimestamp(now_ts, tz=dt.timezone.utc)
    try:
        now_cst_dt = now_utc.astimezone(ZoneInfo("America/Chicago"))
    except Exception:
        now_cst_dt = now_utc - dt.timedelta(hours=6)

    scored_lines: List[Tuple[int, int, float, str]] = []
    for info in held_items:
        sid = info["sid"]
        l_ib = info["l_ib"]
        if l_ib <= 0:
            continue
        pt = peak_timing_map.get(sid, {})
        if not pt:
            continue
        nm_l = info["nm_l"]
        prof = PEAK_SELL_PROFILES.get(nm_l)

        if prof:
            peak_hours = prof["peak_hours"]
            best_days = prof["best_days"]
            trough_days = prof["trough_days"]
            trough_hours = prof["trough_hours"]
        else:
            b_s = pt.get("best_3h_start")
            peak_hours = [(b_s, b_s + 3)] if b_s is not None else []
            bd_i = pt.get("best_day_idx")
            best_days = {bd_i} if bd_i is not None else set()
            wd_i = pt.get("worst_day_idx")
            trough_days = {wd_i} if (wd_i is not None and pt.get("worst_day_pct", 0.0) <= -2.5) else set()
            w_s = pt.get("worst_3h_start")
            trough_hours = [(w_s, w_s + 3)] if (w_s is not None and pt.get("worst_3h_pct", 0.0) <= -2.0) else []

        wstat = _compute_peak_window_status(peak_hours, best_days, trough_days, trough_hours, now_cst_dt)

        p75_7d = pt.get("p75_7d", 0.0)
        p85_7d = pt.get("p85_7d", 0.0)
        d_lbl = pt.get("best_3h_lbl", "")
        d_px = pt.get("best_3h_px", 0.0)
        w_day = pt.get("best_day_name", "")
        w_px = pt.get("best_day_px", 0.0)

        at_p85 = p85_7d > 0 and l_ib >= p85_7d
        at_p75 = p75_7d > 0 and l_ib >= p75_7d
        near_peak = p75_7d > 0 and l_ib >= p75_7d * 0.97

        if wstat["in_window_now"] and (at_p75 or near_peak):
            rank = 0
            w_badge = "🔥🟢 **SELL NOW**"
        elif wstat["in_window_now"]:
            rank = 1
            w_badge = "🟢 **IN PEAK**"
        elif wstat["hrs_to_next"] <= 3.0 and not wstat["is_trough_day"] and wstat["next_lbl"]:
            rank = 2
            w_badge = f"🟡 **SOON: {wstat['next_lbl']}**"
        elif at_p85:
            rank = 2
            w_badge = "⚡ **AT 7d PEAK**"
        elif wstat["is_trough_now"]:
            rank = 4
            w_badge = f"⚠️ **TROUGH** (Next: {wstat['next_lbl']})" if wstat["next_lbl"] else "⚠️ **TROUGH**"
        else:
            rank = 3
            w_badge = f"⏳ **Next: {wstat['next_lbl']}**" if wstat["next_lbl"] else "⏳ **HOLD**"

        daily_s = f"Daily: **{d_lbl}** (`~{_fmt_peak_px(d_px)}`)" if (d_lbl and d_px > 0) else ""
        weekly_s = f"Weekly: **{w_day}** (`~{_fmt_peak_px(w_px)}`)" if (w_day and w_px > 0) else ""
        p75_s = f"7d p75–85 `{_fmt_peak_px(p75_7d)}–{_fmt_peak_px(p85_7d)}`" if (p75_7d > 0 and p85_7d > 0) else ""
        peak_bits = " · ".join(x for x in (daily_s, weekly_s, p75_s) if x)

        net_s = ""
        if info["avg_cost"] > 0:
            sell_t = max(1, l_ib - 1)
            tax_u = rs3_ge_tax(sell_t, sid)
            net_tot = (sell_t - tax_u - info["avg_cost"]) * info["qty"]
            roi = (sell_t - tax_u - info["avg_cost"]) / float(info["avg_cost"])
            net_s = f" ({'+' if net_tot >= 0 else ''}{fmt_gp(net_tot)} / `{roi*100:+.0f}%`)"

        line = (
            f"• {w_badge} | `{info['qty']:,}×` **{wiki_item_link(info['name'], sid)}** ({info['loc']}) · "
            f"IB `{_fmt_peak_px(l_ib)}`{net_s} · {peak_bits}"
        )
        scored_lines.append((rank, 0 if info["is_priority"] else 1, wstat["hrs_to_next"], line))

    scored_lines.sort(key=lambda x: (x[0], x[1], x[2]))
    return [ln for _, _, _, ln in scored_lines]


def build_bond_liquidation_alert(
    latest: Dict[str, Any],
    now_ts: int,
    cfg: Dict[str, Any],
) -> Optional[Dict[str, Any]]:
    """v5.3.6: Dedicated Bond liquidation target watcher (0% GE tax, already-tradeable Bonds).

    Keeps Bonds hard-excluded from flipping buy calls and Real_Trade_Log while alerting
    when live Bond IB/IS approaches or hits the user's liquidation target in Live_Config.
    Returns None when bond_sell_qty <= 0 or no live Bond quote exists.
    """
    qty = int(parse_num(cfg.get("bond_sell_qty"), 0))
    if qty <= 0:
        return None
    target_gp = int(parse_num(cfg.get("bond_sell_target_gp"), 140_000_000))
    near_gp = int(parse_num(cfg.get("bond_alert_near_gp"), max(1, int(target_gp * 0.985))))
    if near_gp > target_gp:
        near_gp = target_gp

    lr = latest.get(str(BOND_ITEM_ID), {})
    l_ib = int(lr.get("high") or 0)
    l_is = int(lr.get("low") or 0)
    if l_ib <= 0 and l_is <= 0:
        return None

    ref_price = max(l_ib, l_is)
    age_s = fmt_price_age(lr, now_ts)
    tot_payout = ref_price * qty
    bond_link = wiki_item_link("Bond", BOND_ITEM_ID)

    if ref_price >= target_gp:
        tier = "HIT"
        line = (
            f"• 🚨 **BOND TARGET HIT** `{qty}×` **{bond_link}** — Live IB `{l_ib:,}` / IS `{l_is:,}` "
            f"(Target `{fmt_gp(target_gp)}` · 0% tax payout `{fmt_gp(tot_payout)}` · {age_s})"
        )
        ping_msg = (
            f"🚨 **BOND LIQUIDATION TARGET HIT (`≥ {fmt_gp(target_gp)}`)**\n"
            f"• `{qty}×` **{bond_link}** — Live IB `{l_ib:,}` / IS `{l_is:,}` ({age_s})\n"
            f"• **0% GE Tax Total:** `{fmt_gp(tot_payout)}` — list now to lock in your target!"
        )
    elif ref_price >= near_gp:
        tier = "NEAR"
        gap_gp = max(0, target_gp - ref_price)
        line = (
            f"• 🔥 **BOND NEAR TARGET** `{qty}×` **{bond_link}** — Live IB `{l_ib:,}` / IS `{l_is:,}` "
            f"(`{fmt_gp(gap_gp)}` below `{fmt_gp(target_gp)}` · 0% tax `{fmt_gp(tot_payout)}` · {age_s})"
        )
        ping_msg = (
            f"🔥 **BOND APPROACHING TARGET (`{fmt_gp(near_gp)}+`)**\n"
            f"• `{qty}×` **{bond_link}** — Live IB `{l_ib:,}` / IS `{l_is:,}` (`{fmt_gp(gap_gp)}` from `{fmt_gp(target_gp)}` · {age_s})\n"
            f"• **0% GE Tax Total:** `{fmt_gp(tot_payout)}` — watch for a push to `{fmt_gp(target_gp)}`."
        )
    else:
        tier = "WATCHING"
        gap_gp = max(0, target_gp - ref_price)
        line = (
            f"• 🎟️ **BOND WATCH** `{qty}×` **{bond_link}** — Live IB `{l_ib:,}` / IS `{l_is:,}` "
            f"(`{fmt_gp(gap_gp)}` below `{fmt_gp(target_gp)}` target · alerts ≥ `{fmt_gp(near_gp)}` · {age_s})"
        )
        ping_msg = ""

    return {
        "tier": tier,
        "qty": qty,
        "ib": l_ib,
        "is": l_is,
        "target_gp": target_gp,
        "near_gp": near_gp,
        "line": line,
        "ping_msg": ping_msg,
    }


def _watchdog_action_signature(slot_lines: List[str]) -> Tuple[str, bool]:
    """Build a stable fingerprint of slot actions (ignoring price-age timers) and whether any real action is needed."""
    sig_parts: List[str] = []
    needs_action = False
    for ln in slot_lines:
        # Hash only primary action line & strip '(⏱️ ...)' so ticking telemetry doesn't cause false changes
        primary_ln = ln.splitlines()[0] if ln else ""
        cleaned = re.sub(r"\(⏱️[^)]*\)", "", primary_ln)
        # Keep slot + arrow action portion
        if "→" in cleaned:
            head, tail = cleaned.split("→", 1)
            slot_tok = head.split("|")[0].strip()
            act_tok = tail.strip()
            sig_parts.append(f"{slot_tok}=>{act_tok}")
            if any(k in act_tok for k in ("LOWER SELL", "RAISE BID", "STOP-LOSS", "PULL / HOLD", "CANCEL BUY")):
                needs_action = True
        else:
            sig_parts.append(cleaned.strip())
    return "|".join(sig_parts), needs_action


def run_watchdog_loop(duration_sec: int = 240, interval_sec: int = 60) -> None:
    """
    60-Second Outbid / Undercut Watchdog Loop (v4.1.5):
    - Maintains 1 self-updating sticky Watchdog Discord card (PATCHed silently in place every 60s)
      showing live CST timestamp + 'No new action needed since <time>' heartbeat and ALL evaluated slots.
    - Fires a separate buzzing @user ping ONLY when a real action (LOWER SELL / RAISE BID / STOP-LOSS / PULL) triggers.
    """
    cfg = load_config()
    webhook = os.environ.get("DISCORD_WEBHOOK_URL", "").strip()
    ping_uid = str(cfg.get("discord_ping_user_id", "") or "").strip()

    mapping_raw = http_get_json(f"{WIKI_BASE}/mapping")
    if not mapping_raw:
        print("[ERROR] Watchdog failed to load /mapping.")
        return
    mapping = {int(x["id"]): x for x in mapping_raw if "id" in x}
    volumes = fetch_daily_volumes()
    alert_state = load_json(ALERT_STATE_PATH, {})
    wd_state = load_json(WATCHDOG_STATE_PATH, {})

    start_ts = time.time()
    cycle = 0
    while True:
        cycle += 1
        now_utc = dt.datetime.now(tz=dt.timezone.utc)
        now_ts = int(now_utc.timestamp())
        now_str = now_utc.strftime("%Y-%m-%d %H:%M:%S UTC")
        now_cst_sec = fmt_texas_time(now_utc, include_seconds=True)
        now_cst_short = fmt_texas_time(now_utc)

        latest_raw = http_get_json(f"{WIKI_BASE}/latest")
        if latest_raw and isinstance(latest_raw, dict):
            latest = latest_raw.get("data", {})
            _, _, offer_discord = run_active_offer_watchdog(now_utc, now_str, cfg, mapping, latest, volumes=volumes)
            wd_offers = fetch_remote_csv_dicts(cfg.get("active_offers_csv_url", ""), header_marker="Slot")
            wd_active_nms = {
                str(_ao.get("Item_Name", "")).strip().lower()
                for _ao in wd_offers
                if str(_ao.get("Status", "")).strip().upper() in ("OPEN_BUY", "OPEN_SELL") and _ao.get("Item_Name")
            }
            all_wd_lines = build_all_slots_action_lines(wd_offers, mapping, latest, now_ts, cfg=cfg, volumes=volumes)
            wd_bank_rows = fetch_remote_csv_dicts(cfg.get("bank_inventory_csv_url", ""), header_marker="Item_Name")
            _, wd_bank_ready = build_bank_inventory_sell_lines(
                wd_bank_rows, mapping, latest, now_ts, active_offer_names=wd_active_nms, max_items=3
            )

            cur_sig, needs_action = _watchdog_action_signature(all_wd_lines)
            prev_sig = str(wd_state.get("last_action_sig", ""))
            state_dirty = False
            if cur_sig != prev_sig or not wd_state.get("last_change_cst"):
                wd_state["last_action_sig"] = cur_sig
                wd_state["last_change_ts"] = now_ts
                wd_state["last_change_cst"] = now_cst_short
                state_dirty = True

            last_chg_cst = str(wd_state.get("last_change_cst", now_cst_short))
            if needs_action:
                hb_line = f"🟡 **Checked:** `{now_cst_sec}` | **Status:** ⚡ Action Needed (changed `{last_chg_cst}`)"
                card_color = 0xE67E22
            else:
                hb_line = f"🟢 **Checked:** `{now_cst_sec}` | **Status:** No new action needed since `{last_chg_cst}`"
                card_color = 0x2ECC71

            # Pack all evaluated slots into <= 990-char Discord embed fields
            wd_fields: List[Dict[str, Any]] = []
            cur_f: List[str] = []
            blk = 1
            for sl in all_wd_lines:
                if cur_f and len("\n".join(cur_f + [sl])) > 990:
                    wd_fields.append({
                        "name": "📊 ALL GE SLOTS — Live 60s Check" if blk == 1 else f"📊 ALL GE SLOTS ({blk})",
                        "value": "\n".join(cur_f),
                        "inline": False,
                    })
                    cur_f = [sl]
                    blk += 1
                else:
                    cur_f.append(sl)
            if cur_f:
                wd_fields.append({
                    "name": "📊 ALL GE SLOTS — Live 60s Check" if blk == 1 else f"📊 ALL GE SLOTS ({blk})",
                    "value": "\n".join(cur_f),
                    "inline": False,
                })
            if wd_bank_ready:
                wd_fields.append({
                    "name": "🎒 BANK & BACKPACK — Profitable to List Now",
                    "value": "\n".join(wd_bank_ready)[:1015],
                    "inline": False,
                })

            wd_bond_info = build_bond_liquidation_alert(latest, now_ts, cfg)
            if wd_bond_info and wd_bond_info["tier"] in ("NEAR", "HIT"):
                wd_fields.append({
                    "name": "🎟️ BOND LIQUIDATION ALERT (0% Tax)",
                    "value": wd_bond_info["line"][:1015],
                    "inline": False,
                })
                _prev_bond_tier = str(wd_state.get("bond_alert_tier", ""))
                _prev_bond_ts = int(wd_state.get("bond_alert_last_ts", 0) or 0)
                _bond_cd_sec = 14400  # 4h cooldown per tier; immediate re-ping on NEAR -> HIT upgrade
                _should_ping_bond = (
                    (wd_bond_info["tier"] == "HIT" and _prev_bond_tier != "HIT")
                    or (now_ts - _prev_bond_ts >= _bond_cd_sec)
                )
                if webhook and _should_ping_bond and wd_bond_info["ping_msg"]:
                    _b_prefix = f"<@{ping_uid}> · `{now_cst_short}`\n" if ping_uid else f"`{now_cst_short}`\n"
                    post_discord(webhook, _b_prefix + wd_bond_info["ping_msg"])
                    wd_state["bond_alert_tier"] = wd_bond_info["tier"]
                    wd_state["bond_alert_last_ts"] = now_ts
                    state_dirty = True
            elif wd_bond_info and wd_bond_info["tier"] == "WATCHING" and wd_state.get("bond_alert_tier"):
                wd_state["bond_alert_tier"] = ""
                state_dirty = True

            # Single self-replacing Watchdog (v5.2.6): zero separate spam posts.
            # Delete + repost 1 fresh silent card when actions change; PATCH in place on unchanged heartbeats.
            action_changed = bool(cur_sig != prev_sig)
            if webhook:
                old_wd_mid = str(wd_state.get("watchdog_message_id", "") or "").strip() or None
                new_wd_mid = upsert_watchdog_sticky_embed(
                    webhook,
                    title=f"🛡️ LIVE GE SLOTS WATCHDOG — RS3 GE Engine v{VERSION}",
                    description=hb_line,
                    fields=wd_fields,
                    footer_text="Single self-replacing Watchdog (v5.2.9) | Dip-bid aware; replaces on change, silent PATCH when unchanged",
                    color=card_color,
                    existing_msg_id=old_wd_mid,
                    replace_message=bool(old_wd_mid and action_changed),
                )
                if new_wd_mid and new_wd_mid != old_wd_mid:
                    wd_state["watchdog_message_id"] = new_wd_mid
                    state_dirty = True

            if state_dirty:
                save_json(WATCHDOG_STATE_PATH, wd_state)
            print(f"[Watchdog cycle {cycle}] {now_str} | needs_action={needs_action} | replaced={bool(action_changed)} | sticky_id={wd_state.get('watchdog_message_id')}")
        else:
            print(f"[Watchdog cycle {cycle}] {now_str} | /latest fetch failed")

        elapsed = time.time() - start_ts
        if elapsed + interval_sec > duration_sec:
            break
        time.sleep(interval_sec)


def main() -> None:
    now_utc = dt.datetime.now(tz=dt.timezone.utc)
    now_ts = int(now_utc.timestamp())
    now_str = now_utc.strftime("%Y-%m-%d %H:%M UTC")
    now_cst = fmt_texas_time(now_utc)
    cfg = load_config()
    webhook = os.environ.get("DISCORD_WEBHOOK_URL", "").strip()

    print(f"[RS3 GE Engine v{VERSION}] Starting run at {now_str}")

    # 1. Fetch Wiki /mapping, /latest, /5m, /1h
    mapping_raw = http_get_json(f"{WIKI_BASE}/mapping")
    latest_raw = http_get_json(f"{WIKI_BASE}/latest")
    h5m_raw = http_get_json(f"{WIKI_BASE}/5m")
    h1_raw = http_get_json(f"{WIKI_BASE}/1h")
    if not mapping_raw or not latest_raw:
        print("[ERROR] Failed to fetch core Wiki API feeds; aborting cleanly.")
        if webhook:
            ping_uid = str(cfg.get("discord_ping_user_id", "") or "").strip()
            msg = f"🔧 **AUDIT WARNING ({now_cst})** — Core Wiki API feed (`/mapping` or `/latest`) failed! Engine aborted safely."
            post_discord(webhook, f"<@{ping_uid}>\n{msg}" if ping_uid else msg)
        return

    mapping = {int(x["id"]): x for x in mapping_raw if "id" in x}
    latest = latest_raw.get("data", {}) if isinstance(latest_raw, dict) else {}
    h5m = h5m_raw.get("data", {}) if isinstance(h5m_raw, dict) else {}
    h1 = h1_raw.get("data", {}) if isinstance(h1_raw, dict) else {}
    volumes = fetch_daily_volumes()
    global _VOL_WINDOWS_CACHE
    vol_windows = update_vol_history(now_ts, h5m, h1)
    _VOL_WINDOWS_CACHE = vol_windows
    fresh_2h_count = sum(1 for r in latest.values() if price_age_seconds(r, now_ts) <= 7200)
    print(f"[INFO] Loaded {len(mapping):,} items ({fresh_2h_count:,} fresh <2h), {len(volumes):,} daily vols, {len(vol_windows):,} rolling vol windows.")

    # Fast path: Single-item GE Check Shortcut (CHECK_ITEM) -> ONLY post this item & exit!
    check_item = os.environ.get("CHECK_ITEM", "").strip()
    if check_item:
        run_single_item_check(check_item, now_utc, now_str, cfg, webhook, mapping, latest, h1, volumes=volumes)
        return

    # 2. Resolve Core Roster + Stage-1 Full-Market Funnel (~5,000+ items -> top 120 dynamic finalists)
    roster = resolve_roster_ids(mapping)
    # v5.3.13: Always include every active GE slot item in roster so 30d timeseries/macro stats populate on all reports
    _ao_pre = fetch_remote_csv_dicts(cfg.get("active_offers_csv_url", ""), header_marker="Slot")
    _pre_n2id = {str(info.get("name", "")).strip().lower(): iid for iid, info in mapping.items() if info.get("name")}
    for _ao_r in _ao_pre:
        if str(_ao_r.get("Status", "")).strip().upper() in ("OPEN_BUY", "OPEN_SELL"):
            _ao_nm = str(_ao_r.get("Item_Name", "")).strip()
            _ao_id = _pre_n2id.get(_ao_nm.lower(), 0)
            if _ao_id and _ao_id not in roster:
                roster[_ao_id] = (_ao_nm, "ACTIVE_SLOT")
    dyn_cands = discover_full_market_candidates(mapping, latest, h5m, h1, volumes, now_ts, cfg, set(roster.keys()), max_dynamic=120)
    roster.update(dyn_cands)
    roster_ids = sorted(roster.keys())
    print(f"[INFO] Resolved {len(roster_ids)} total candidates ({len(dyn_cands)} dynamic from full-market scan).")

    append_local_ticks(now_ts, now_utc, roster, latest, h1)
    macro_cache = sync_weird_gloop_90d(roster_ids, now_ts)
    ts_cache = sync_wiki_timeseries(roster_ids, now_ts)
    regime_info = compute_market_regime(mapping, latest, h1, macro_cache, fresh_2h_count)
    news_tag = fetch_rs3_news_tag(now_utc, now_ts)
    reg_rows: List[List[Any]] = []
    if MARKET_REGIME_CSV.exists():
        with MARKET_REGIME_CSV.open("r", encoding="utf-8") as f:
            rdr = csv.reader(f)
            next(rdr, None)
            reg_rows = list(rdr)
    reg_rows.insert(0, [
        now_str, regime_info["regime"], regime_info["breadth_below_pct"],
        regime_info["median_spread_pct"], fresh_2h_count, news_tag,
        regime_info["top_sector"], regime_info["weak_sector"],
    ])
    write_csv(
        MARKET_REGIME_CSV,
        ["Run_UTC", "Regime", "Breadth_Below_Med_Pct", "Median_Spread_Pct", "Fresh_2h_Items", "News_Tag", "Top_Sector", "Weakest_Sector"],
        reg_rows[:500],
    )

    # 3. Run Active Offer Watchdog (15-min cadence)
    offer_brief_rows, offer_alerts, offer_discord = run_active_offer_watchdog(now_utc, now_str, cfg, mapping, latest, volumes=volumes)

    # 4. Run High-Ticket Dip Radar + Assembly/Conversion Arbitrage
    radar_rows, urgent_dips = build_high_ticket_radar(
        now_str, now_utc, cfg, mapping, roster, latest, h1, ts_cache, macro_cache, volumes=volumes
    )
    write_csv(
        HIGH_TICKET_RADAR_CSV,
        [
            "Updated_UTC", "Signal", "Bucket", "Item_Name", "Semi_Lowball_Bid",
            "Fast_Exit_Sell", "Greedy_Exit_Sell", "Qty", "Capital_GP",
            "Est_Net_GP_Fast", "Est_Net_ROI_Fast", "Est_Net_GP_Greedy",
            "Weekend_Disc_Pct", "Rebound_Rate_Pct", "Slope_30d_Pct", "Daily_Vol", "Notes"
        ],
        radar_rows,
    )

    # 5. Run Fast/Swing/Flash/Decant/Machine Scanners
    fast_rows, swing_rows, flash_alerts, cat_rows = scan_fast_and_swing(now_str, cfg, mapping, latest, h1, volumes=volumes)
    decant_rows = scan_decant_arb(now_str, mapping, latest, h1, volumes=volumes, cfg=cfg)
    machine_rows = scan_machine_arb(now_str, mapping, latest, h1)

    write_csv(CATEGORY_SCANNER_CSV, [
        "Updated_UTC", "Category", "Item_Name", "F2P", "Buy_Target", "Sell_Target",
        "Buy_Limit_4h", "Full_Limit_Cap", "Full_Limit_Net_GP", "Net_ROI", "Vol_1h", "Persistence"
    ], cat_rows)
    decant_csv_rows = [
        [
            r[0], r[1], r[2], r[3], r[4], r[5], r[6], r[7], r[8], r[9], r[10], r[11],
            r[12] if len(r) > 12 else "",
            str(r[13]).replace("\n", " | ") if len(r) > 13 else "",
            r[14] if len(r) > 14 else "",
        ]
        for r in decant_rows
    ]
    write_csv(DECANT_ARB_CSV, [
        "Updated_UTC", "Potion_Base", "Comp_IB", "Finished_IB", "Qty_In",
        "Qty_Out", "Capital_GP", "Net_GP_Limit", "Net_ROI", "Vol_1h_Min",
        "Finished_Spread", "Daily_Vol", "Flask_Note", "Step_Summary", "Est_Win_Pct"
    ], decant_csv_rows)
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

    _ensure_item_checks_csv_exists()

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
        if r[1].startswith(("🔥", "⚡", "🎯", "🧩", "📦", "📂", "🔷", "⚗️", "💎", "✨", "🛡️")):
            brief_all.append([now_str, "HIGH_TICKET", r[3], r[1], r[4], r[5], r[7], r[8], r[9], r[10], f"Vol:{r[15]} | {r[16]}"])
    for m in machine_rows[:2]:
        brief_all.append([now_str, "MACHINE_ARB", m[2], m[1], m[4], "", "", m[8], m[7], "", f"Net/Item: {m[5]} | Daily: +{fmt_gp(m[6])} | Weekly: +{fmt_gp(m[7])}"])

    write_csv(LATEST_BRIEF_CSV, [
        "Updated_UTC", "Section", "Item_Name", "Tags", "Buy_Target", "Sell_Target",
        "Qty", "Capital_GP", "Est_Net_GP", "Net_ROI", "Details"
    ], brief_all)

    dash_rows = [[now_str, "WINDOW", "SIGNAL", verdict, "", "", "", "", "", "", "", summary_row[10]]]
    for r in radar_rows[:8]:
        if r[1].startswith(("🔥", "⚡", "🎯", "🧩", "📦", "📂", "🔷", "⚗️", "💎", "✨", "🛡️")):
            dash_rows.append([now_str, "HT_RADAR", r[1], r[3], r[2], r[4], r[5], r[7], r[8], r[9], r[10], f"Vol:{r[15]} | {r[16]}"])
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

    dip_alerts = []
    for d in urgent_dips:
        if d.get("is_arb"):
            detail_s = (
                f"Comps IB {d['bid']:,} ({d.get('comp_ib_desc', '')}) -> Finished Spread {d.get('finished_spread', 'N/A')} | "
                f"Qty {d['qty']} | Net +{fmt_gp(d['net_fast'])} ({d['roi_fast']*100:.1f}%) | Vol {fmt_daily_vol(d.get('daily_vol', 0))}"
            )
            dip_alerts.append([now_ts, now_str, "ARB_ALERT", d["name"], "P2P", detail_s])
        else:
            detail_s = (
                f"Bid {d['bid']:,} -> Fast {d['fast_sell']:,} / Greedy {d['greedy_sell']:,} | "
                f"Qty {d['qty']} | Net +{fmt_gp(d['net_fast'])} ({d['roi_fast']*100:.1f}%) | Vol {fmt_daily_vol(d.get('daily_vol', 0))} | Reb {d['reb_rate']*100:.0f}%"
            )
            dip_alerts.append([now_ts, now_str, "HIGH_TICKET_DIP", d["name"], "P2P", detail_s])

    new_alerts = dip_alerts + flash_alerts + offer_alerts
    merged_alerts = (new_alerts + existing_alerts)[:100]
    write_csv(ALERTS_LOG_CSV, ["TS", "Time_UTC", "Alert_Type", "Item_Name", "F2P", "Details"], merged_alerts)

    # 9. v5.0.0 Disciplined Push Alerts (12h cooldown, re-ping only if >=5% better, hard max 5 pings/day)
    # ONLY true A+ triggers buzz: (1) ACTION_REQUIRED on active slot (>=4% ROI), (2) IS-SAFE Instant Arb >= 5M, (3) BAG_EXIT_READY
    alert_state = load_json(ALERT_STATE_PATH, {})
    push_cd = int(cfg.get("push_alert_cooldown_sec", 43200))
    push_cap = int(cfg.get("push_alert_daily_cap", 5))
    discord_chunks: List[str] = []

    actionable_offer_discord = [
        ln for ln in offer_discord
        if "HOLD — BELOW BREAK-EVEN" not in ln and "HOLD/CANCEL" not in ln and "HOLD — ROI < 4%" not in ln
    ]
    if actionable_offer_discord and not cfg.get("mute_stop_loss_alerts", False):
        _clean_off = [re.sub(r"⏱️[^)|]*", "", ln).strip() for ln in actionable_offer_discord]
        key = "offers:" + hashlib.md5("|".join(sorted(_clean_off)).encode("utf-8")).hexdigest()[:12]
        if can_send_push_alert(alert_state, now_ts, now_utc, key, metric_val=float(len(actionable_offer_discord)), cooldown_sec=push_cd, daily_cap=push_cap):
            discord_chunks.append("🔔 **ACTION REQUIRED — Your Active GE Slots**\n" + "\n".join(actionable_offer_discord))
            record_push_alert(alert_state, now_ts, now_utc, key, metric_val=float(len(actionable_offer_discord)))

    # Load active GE offers & bank inventory once for filtering, Action Desk, and Bag Exit pushes
    active_offer_rows = fetch_remote_csv_dicts(cfg.get("active_offers_csv_url", ""), header_marker="Slot")
    active_offer_names: set = set()
    for _ao in active_offer_rows:
        _st = str(_ao.get("Status", "")).strip().upper()
        _nm = str(_ao.get("Item_Name", "")).strip().lower()
        if _nm and _st in ("OPEN_BUY", "OPEN_SELL"):
            active_offer_names.add(_nm)
    buy_limit_locked_names = update_4h_buy_limit_locks(active_offer_rows, real_trades, mapping, alert_state, now_ts)
    blocked_buy_names = {_norm_ge_item_name(x) for x in active_offer_names} | buy_limit_locked_names

    # Stale-API Circuit Breaker: suppress new buy/arb push alerts if Wiki feed is frozen
    fresh_arbs = []
    for d in ([] if regime_info.get("feed_stale") else urgent_dips):
        if not d.get("is_arb") or d.get("is_slow_arb"):
            continue
        if int(d.get("net_fast", 0)) < 5_000_000:
            continue
        _d_nm = str(d.get("name", ""))
        _d_pb = _extract_potion_base(_d_nm)
        if _norm_ge_item_name(_d_nm) in blocked_buy_names or (_d_pb and _d_pb in blocked_buy_names):
            continue
        if len(fresh_arbs) >= 2:
            break
        key = f"arb:{d['id']}"
        net_v_p = float(d.get("net_fast", 0))
        if can_send_push_alert(alert_state, now_ts, now_utc, key, metric_val=net_v_p, cooldown_sec=push_cd, daily_cap=push_cap):
            _oat_badge = " · ⚠️ **1 at a time** (thin buy book)" if d.get("one_at_a_time") else ""
            fresh_arbs.append(
                f"• **{d['name']}** (`IS-SAFE INSTANT ARB`): Comps IB `{d['bid']:,}` → Finished `{d.get('finished_spread', 'N/A')}` "
                f"(×{d['qty']} | **+{fmt_gp(d['net_fast'])}** / {d['roi_fast']*100:.1f}% | Vol `{fmt_daily_vol(d.get('daily_vol', 0))}`{_oat_badge})\n"
                + format_components_multiline(d.get("comp_ib_desc", ""))
            )
            record_push_alert(alert_state, now_ts, now_utc, key, metric_val=net_v_p)
    if fresh_arbs:
        discord_chunks.append("⚡ **A+ INSTANT ARB (IS-Safe ≥5M)**\n" + "\n".join(fresh_arbs))

    # Full RS3 GE Brief posts silently on every run (auto-chunked, ALL qualifying plays — no [:6] cap);
    # 90-min deduplication cooldown applies only to urgent dip/arb & flash-dump pings above.
    if not cfg.get("mute_4h_discord_brief", False):
        set_asm_arb_buckets = {"ASSEMBLY_ARB", "SET_PACK", "SET_UNPACK"}
        recipe_craft_buckets = {
            "SHARD_COMBINE", "ALCH_CRAFT", "HYDRIX_CRAFT", "ALCH_JEWELRY",
            "T90_CRAFT", "DIVINE_CHARGE", "HERB_UNF", "DUST_CONVERT",
            "POTION_CRAFT", "SCROLL_CRAFT", "POUCH_CRAFT",
        }
        arb_buckets = set_asm_arb_buckets | recipe_craft_buckets
        min_brief_gp = int(cfg.get("high_ticket_min_net_gp", 5_000_000))
        min_inst_arb_gp = int(cfg.get("instant_arb_min_net_gp", 1_000_000))
        all_qual = [
            r for r in radar_rows
            if r[1].startswith(("🔥", "⚡", "🎯", "🧩", "📦", "📂", "🔷", "⚗️", "💎", "✨", "🛡️", "⚠️", "🧪", "📜", "🐺", "🌿", "🔋"))
            and int(parse_num(r[9], 0)) >= (min_inst_arb_gp if r[1].startswith("⚡") else min_brief_gp)
        ]
        def _parse_vol_num(vs: Any) -> float:
            s = str(vs or "").lower().replace("/d", "").replace("vol:", "").replace(",", "").strip()
            try:
                if s.endswith("m"):
                    return float(s[:-1]) * 1_000_000
                if s.endswith("k"):
                    return float(s[:-1]) * 1_000
                return float(s)
            except Exception:
                return 0.0

        def _best_odds_footer(items: List[Tuple[int, int, str, str]]) -> str:
            if not items:
                return ""
            best_idx, best_item = max(enumerate(items), key=lambda x: (x[1][0], x[1][1]))
            b_win, b_net, b_name, _ = best_item
            if best_idx == 0:
                return f"🎯 **Highest-Odds Pick:** #1 **{b_name}** (~{b_win}% Est. Success | +{fmt_gp(b_net)} — best balance of profit & reliability)"
            return f"🎯 **Highest-Odds Pick:** **{b_name}** (~{b_win}% Est. Success | +{fmt_gp(b_net)})"

        dip_items: List[Tuple[int, int, str, str]] = []
        ht_flip_items: List[Tuple[int, int, str, str]] = []
        arb_items: List[Tuple[int, int, str, str]] = []
        recipe_items: List[Tuple[int, int, str, str]] = []
        for r in all_qual:
            _r_nm = str(r[3])
            _r_pb = _extract_potion_base(_r_nm)
            if _norm_ge_item_name(_r_nm) in blocked_buy_names or (_r_pb and _r_pb in blocked_buy_names):
                continue
            dvol_n = _parse_vol_num(r[15])
            net_v = int(parse_num(r[9], 0))
            if r[2] in arb_buckets or r[1] == "⚡ INSTANT ARB":
                note_parts = [p.strip() for p in str(r[16]).split(" | ")]
                comp_ib_part = next((p for p in note_parts if p.startswith("Comps IB:")), "")
                spread_part = next((p.replace("Finished Spread:", "").strip() for p in note_parts if p.startswith("Finished Spread:")), f"IS N/A / IB {r[6]:,}")
                quick_part = next((p.replace("QuickSell:", "").strip() for p in note_parts if p.startswith("QuickSell:")), "")
                slow_part = next((p.replace("SlowSell:", "").strip() for p in note_parts if p.startswith("SlowSell:")), "")
                is_thin = "[THIN]" in spread_part or "THIN" in str(r[1])
                is_inst = "INSTANT" in str(r[1])
                # Check if finished IS after 2% tax beats component IB cost
                fin_is_val = 0
                if spread_part.startswith("IS ") and " / " in spread_part:
                    fin_is_str = spread_part.split(" / ")[0].replace("IS ", "").strip()
                    if fin_is_str != "N/A":
                        fin_is_val = int(parse_num(fin_is_str, 0))
                is_floor_ok = fin_is_val > 0 and int(fin_is_val * 0.98) > int(parse_num(r[4], 0))
                if is_thin:
                    win_pct = 25
                elif is_inst and is_floor_ok:
                    win_pct = 94 if dvol_n >= 20 else 88
                elif is_inst:
                    win_pct = 78 if dvol_n >= 20 else 70
                else:
                    win_pct = 64 if dvol_n >= 20 else 56
                play_part = next((p.replace("Play:", "").strip() for p in note_parts if p.startswith("Play:")), "")
                line = f"• **{r[3]}** (`{r[1]}` | **~{win_pct}% Win** | 4h Lim ×{r[7]} | Vol `{r[15]}`)"
                if quick_part:
                    line += f"\n  · Quick Sell ({quick_part})"
                if slow_part:
                    line += f"\n  · Slow Sell ({slow_part})"
                if play_part:
                    line += f"\n  · {play_part}"
                line += f"\n  · Finished Spread: `{spread_part}`"
                if comp_ib_part:
                    line += "\n" + format_components_multiline(comp_ib_part)
                # v5.2.2: Always report & rank non-decant ARBs by PER-1-ITEM/SET net profit (never multiplied by x5/x10)
                _qty_u = max(1, int(parse_num(r[7], 1)))
                disp_net_v = int(net_v // _qty_u)
                try:
                    _comp_cost_u = int(parse_num(r[4], 0))
                    _fin_ib_u = 0
                    if " / IB " in spread_part:
                        _ib_tok = spread_part.split(" / IB ")[1].split()[0].strip()
                        _fin_ib_u = int(parse_num(_ib_tok, 0))
                    if _fin_ib_u > 0 and _comp_cost_u > 0:
                        _s_net_u = _fin_ib_u - int(_fin_ib_u * 0.02) - _comp_cost_u
                        if _s_net_u > 0:
                            disp_net_v = _s_net_u
                    elif is_inst and is_floor_ok and fin_is_val > 0 and _comp_cost_u > 0:
                        _eff_is_u = min(fin_is_val, _fin_ib_u) if _fin_ib_u > 0 else fin_is_val
                        _q_net_u = _eff_is_u - int(_eff_is_u * 0.02) - _comp_cost_u
                        if _q_net_u > 0:
                            disp_net_v = _q_net_u
                except Exception:
                    pass
                if r[2] in recipe_craft_buckets:
                    recipe_items.append((win_pct, disp_net_v, str(r[3]), line))
                else:
                    arb_items.append((win_pct, disp_net_v, str(r[3]), line))
            else:
                reb_s = str(r[13] or "").replace("%", "").strip()
                base_w = float(parse_num(reb_s, 65.0)) if reb_s and reb_s != "N/A" else 65.0
                slope_v = float(parse_num(str(r[14] or "0").replace("%", "").replace("+", ""), 0.0))
                adj = 0.0
                if slope_v >= 0.0:
                    adj += 5.0
                elif slope_v < -5.0:
                    adj -= 10.0
                if dvol_n >= 20:
                    adj += 5.0
                elif dvol_n < 5:
                    adj -= 10.0
                # Parse avg rebound hours from Notes if present, e.g. "(27h)"
                note_s = str(r[16] or "")
                if "Reb " in note_s and "h)" in note_s:
                    try:
                        h_part = note_s.split("Reb ")[1].split("h)")[0].split("(")[-1]
                        h_val = float(h_part)
                        if h_val <= 24.0:
                            adj += 5.0
                        elif h_val > 48.0:
                            adj -= 5.0
                    except Exception:
                        pass
                win_pct = int(max(35, min(92, round(base_w + adj))))
                # Extract v4.0 telemetry tokens from Notes so they actually appear on Discord!
                n_toks = [t.strip() for t in note_s.split("|")]
                h_tag = next((t for t in n_toks if t.startswith(("⚡ ACTIVE", "🌙 OVERNIGHT", "🧪 PROBE"))), "")
                slot_hr_t = next((t for t in n_toks if "/slot-hr" in t), "")
                score_t = next((t for t in n_toks if t.startswith("Score ")), "")
                dep_t = next((t for t in n_toks if t.startswith("Dep ")), "")
                pos_t = next((t for t in n_toks if t.startswith("30dPos ")), "")
                age_t = next((t for t in n_toks if t.startswith("⏱️")), "")
                lim_t = next((t for t in n_toks if "lim/d" in t), "")
                meta_bits = " | ".join(x for x in [h_tag, slot_hr_t, score_t, dep_t, pos_t, age_t] if x)
                vol_display = f"Vol `{r[15]}`" + (f" ({lim_t})" if lim_t else "")
                _ht_qty = max(1, int(parse_num(r[7], 1)))
                _ht_bid = int(parse_num(r[4], 0))
                _ht_net_ea = int(net_v // _ht_qty)
                _low_vol_badge = " · 🐢 Low Vol" if dvol_n < 25 else ""
                line = (
                    f"• **{r[3]}** (`{r[1]}` | **~{win_pct}% Win**{_low_vol_badge}): Bid `{_ht_bid:,}` → Fast `{int(parse_num(r[5], 0)):,}` / Greedy `{int(parse_num(r[6], 0)):,}` | ×{_ht_qty} | **+{fmt_gp(_ht_net_ea)}/ea** (**+{fmt_gp(net_v)}** tot, {r[10]})\n"
                    f"  · {meta_bits} | {vol_display} | Reb {r[13]} | 30d {r[14]}"
                )
                if _ht_bid >= 50_000_000:
                    ht_flip_items.append((win_pct, _ht_net_ea, str(r[3]), line))
                if not str(r[1]).startswith("💎"):
                    dip_items.append((win_pct, net_v, str(r[3]), line))

        flip_items: List[Tuple[int, int, str, str]] = []
        seen_flip_names: set = set()
        _name_to_id_hot = {str(info.get("name", "")).strip().lower(): iid for iid, info in mapping.items() if info.get("name")}
        for fr in fast_rows + swing_rows:
            if fr[3] == "HOLD":
                continue
            fn_key = str(fr[2]).strip().lower()
            if fn_key in seen_flip_names or _norm_ge_item_name(fn_key) in blocked_buy_names:
                continue
            f_net = int(parse_num(fr[8], 0))
            if f_net >= min_brief_gp:
                tag_s = str(fr[3])
                det_s = str(fr[10])
                base_f = 72 if "BUY NOW" in tag_s and "Overnight" not in tag_s else (62 if "Overnight" in tag_s else 45)
                if "x" in tag_s:
                    try:
                        px = int(tag_s.split("|")[-1].replace("x", "").strip())
                        base_f += 6 if px >= 5 else (3 if px >= 3 else 0)
                    except Exception:
                        pass
                # v4.0.6: Check 30d trend on HOT candidates so falling knives are blocked from SWING and warned on FAST
                _f_iid = _name_to_id_hot.get(fn_key, 0)
                if _f_iid:
                    try:
                        _wg_hot = _fetch_weird_gloop_single_history(_f_iid)
                        _sl_hot = float(_wg_hot.get("slope_30d") or 0.0)
                        if _sl_hot <= -0.15:
                            if str(fr[1]).startswith("SWING"):
                                continue
                            tag_s = tag_s + " | ⚠️ 30d CRASH — SCALP ONLY"
                            base_f = max(40, base_f - 10)
                    except Exception:
                        pass
                seen_flip_names.add(fn_key)
                if "Flow:" in det_s:
                    try:
                        fl = float(det_s.split("Flow:")[1].split("x")[0].strip())
                        base_f += 5 if fl >= 1.0 else (-10 if fl < 0.5 else 0)
                    except Exception:
                        pass
                if "Vol:" in det_s:
                    v_str = det_s.split("Vol:")[1].split("|")[0].strip()
                    if _parse_vol_num(v_str) >= 1000:
                        base_f += 5
                win_pct = int(max(35, min(88, base_f)))
                line = (
                    f"• **{fr[2]}** (`{fr[1]}` | {tag_s} | **~{win_pct}% Win**): Buy `{int(parse_num(fr[4])):,}` → Sell `{int(parse_num(fr[5])):,}` | ×{int(parse_num(fr[6])):,} | **+{fmt_gp(f_net)}** ({fr[9]}) | {fr[10]}"
                )
                flip_items.append((win_pct, f_net, str(fr[2]), line))

        _dec_cooldown_map: Dict[str, int] = dict(alert_state.get("decant_cooldown_bases") or {})
        dec_items: List[Tuple[int, int, str, str]] = []
        _suppressed_dec_bases: Dict[str, int] = {}
        for dr in decant_rows:
            d_net = int(parse_num(dr[7], 0))
            if d_net >= 500_000:
                _d_base = _extract_potion_base(str(dr[1]))
                if _d_base and _d_base in _dec_cooldown_map and _dec_cooldown_map[_d_base] > now_ts:
                    _suppressed_dec_bases[_d_base] = _dec_cooldown_map[_d_base]
                    continue
                if _norm_ge_item_name(str(dr[1])) in buy_limit_locked_names:
                    continue
                d_vol = dr[11] if len(dr) > 11 else "N/A"
                step_desc = dr[13] if len(dr) > 13 and dr[13] else f"Buy `{int(parse_num(dr[2])):,}` ×{int(parse_num(dr[4], 0)):,} → `{dr[10]}`"
                win_pct = int(parse_num(dr[14], 75)) if len(dr) > 14 else 75
                line = (
                    f"• **{dr[1]}** (**~{win_pct}% Win** | Est Net **+{fmt_gp(d_net)}**, {dr[8]})\n"
                    f"{step_desc}"
                )
                dec_items.append((win_pct, d_net, str(dr[1]), line))

        sections = [
            f"📊 **RS3 GE Brief ({now_cst})**",
            f"**Window**: {verdict} | `{wknd_tag}` | `MondayGuard={monday_guard}` | **Proof Gate**: `{real_count}/20` ({real_wr*100:.0f}% WR, +{fmt_gp(real_net)})",
        ]
        if dip_items:
            top_d = dip_items[:5]
            sections.append(
                f"**🔥 High-Ticket Dips (Top {len(top_d)} of {len(dip_items)} | Ranked by Realistic Expected GP):**\n"
                + "\n".join(x[3] for x in top_d)
                + "\n" + _best_odds_footer(top_d)
            )
        if arb_items:
            top_a = arb_items[:5]
            sections.append(
                f"**⚡ Craft / Assembly / Set / Shard ARBs (Top {len(top_a)} of {len(arb_items)}):**\n"
                + "\n".join(x[3] for x in top_a)
                + "\n" + _best_odds_footer(top_a)
            )
        if flip_items:
            top_f = flip_items[:5]
            sections.append(
                f"**📈 Fast 4h & Swing Flips (Top {len(top_f)} of {len(flip_items)} ≥ {fmt_gp(min_brief_gp)}):**\n"
                + "\n".join(x[3] for x in top_f)
                + "\n" + _best_odds_footer(top_f)
            )
        if dec_items:
            top_dec = dec_items[:5]
            sections.append(
                f"**🧪 All-Dose Decant ARBs (Top {len(top_dec)} of {len(dec_items)} ≥ 500k | 25% Vol Cap):**\n"
                + "\n".join(x[3] for x in top_dec)
                + "\n" + _best_odds_footer(top_dec)
            )
        if not (dip_items or arb_items or flip_items or dec_items):
            sections.append("• No qualifying 3M+ plays right now — hold cash.")

        # v4.0: 6-Hour Automated Self-Grader + Thin-Book Tracker + 4 Self-Audit Safeguards
        name_to_id_m = {str(info.get("name", "")).strip().lower(): iid for iid, info in mapping.items() if info.get("name")}
        grade_recs: List[Dict[str, Any]] = []
        for fr in fast_rows + swing_rows:
            if fr[3] != "HOLD":
                fid = name_to_id_m.get(str(fr[2]).strip().lower(), 0)
                if fid:
                    grade_recs.append({"id": fid, "name": fr[2], "buy": int(parse_num(fr[4], 0)), "sell": int(parse_num(fr[5], 0))})
        for r in all_qual[:15]:
            rid = name_to_id_m.get(str(r[3]).strip().lower(), 0)
            if rid:
                grade_recs.append({"id": rid, "name": r[3], "buy": int(parse_num(r[4], 0)), "sell": int(parse_num(r[5], 0))})
        grade_summary = update_self_grade_ledger(now_ts, now_str, grade_recs, latest, h1)
        tot_g_wins = sum(v["wins"] for v in grade_summary.values())
        tot_g_all = sum(v["total"] for v in grade_summary.values())
        grade_wr_s = f"{(tot_g_wins / tot_g_all * 100):.0f}% ({tot_g_wins}/{tot_g_all})" if tot_g_all > 0 else "Calibrating (6h)"

        thin_tracked_cnt = update_thin_book_tracker(now_ts, now_str, mapping, latest, h1, volumes)

        # Stuck-Board / Frozen-Price Auto-Audit (check if >=3 items in Top-5 stayed identical for >=4h)
        prev_state = load_json(LAST_RUN_STATE_PATH, {})
        prev_sig_map = prev_state.get("top_price_sigs", {})
        cur_sig_map: Dict[str, Any] = {}
        frozen_count = 0
        turnover_count = 0
        for r in all_qual[:5]:
            nm_k = str(r[3])
            p_sig = f"{r[4]}:{r[5]}"
            prev_ent = prev_sig_map.get(nm_k)
            if prev_ent and prev_ent.get("sig") == p_sig:
                first_seen = int(prev_ent.get("since", now_ts))
                cur_sig_map[nm_k] = {"sig": p_sig, "since": first_seen}
                if (now_ts - first_seen) >= 14400:
                    frozen_count += 1
            else:
                cur_sig_map[nm_k] = {"sig": p_sig, "since": now_ts}
                turnover_count += 1

        if frozen_count >= 3:
            akey = f"audit_frozen:{now_ts // 14400}"
            if now_ts - int(alert_state.get(akey, 0)) >= 14400:
                discord_chunks.append(
                    f"🔧 **AUDIT WARNING (Stuck Board)** — {frozen_count}/5 Top items stayed at identical prices for ≥4h. "
                    f"Check Wiki `/latest` freshness or volume filters."
                )
                alert_state[akey] = now_ts

        # Append Engine Health Log CSV
        health_rows: List[List[Any]] = []
        if ENGINE_HEALTH_CSV.exists():
            with ENGINE_HEALTH_CSV.open("r", encoding="utf-8") as f:
                rdr = csv.reader(f)
                next(rdr, None)
                health_rows = list(rdr)
        health_rows.insert(0, [
            now_str, VERSION, len(mapping), fresh_2h_count, len(roster_ids),
            len(flip_items), len(dip_items), len(arb_items), len(dec_items),
            turnover_count, frozen_count, thin_tracked_cnt, grade_wr_s,
        ])
        write_csv(
            ENGINE_HEALTH_CSV,
            [
                "Run_UTC", "Version", "Catalog_Items", "Fresh_2h", "Enriched_Candidates",
                "Qual_Flips", "Qual_Dips", "Qual_ARBs", "Qual_Decants",
                "Top5_Turnover", "Top5_Frozen_4h", "Thin_Traps_Tracked", "SelfGrade_6h_WR",
            ],
            health_rows[:200],
        )

        # Daily 1-Card Audit Digest (~14:00 UTC / 8:00 AM CST)
        if now_utc.hour == 14 and now_utc.minute < 15:
            dkey = f"daily_audit:{now_utc.strftime('%Y-%m-%d')}"
            if not alert_state.get(dkey):
                discord_chunks.append(
                    f"🩺 **Daily Engine Audit Digest ({now_cst})**\n"
                    f"• **Catalog:** `{len(mapping):,}` items scanned (`{fresh_2h_count:,}` fresh <2h) | Enriched `{len(roster_ids)}`\n"
                    f"• **6h Pessimistic Self-Grade:** `{grade_wr_s}`\n"
                    f"• **Top-5 Frozen (≥4h):** `{frozen_count}/5` | **Thin-Book Traps Tracked:** `{thin_tracked_cnt}`"
                )
                alert_state[dkey] = now_ts

        # v5.0.0: Single Compact Mobile Action Desk (Replaces 4 Giant Boards — auto-deletes old boards 2-4!)
        bank_inv_rows = fetch_remote_csv_dicts(cfg.get("bank_inventory_csv_url", ""), header_marker="Item_Name")
        bag_stats = summarize_bank_bags(bank_inv_rows, mapping, latest)
        held_flip_items = collect_held_flip_items(
            bank_inv_rows, mapping, latest,
            active_offer_rows=active_offer_rows, max_items=30, min_value_gp=1_000_000,
        )
        peak_timing_map = fetch_item_peak_timing_batch(
            [it["sid"] for it in held_flip_items], now_ts, ttl_sec=7200,
        )
        bank_sell_lines, bank_profit_lines = build_bank_inventory_sell_lines(
            bank_inv_rows, mapping, latest, now_ts,
            active_offer_names=active_offer_names, max_items=10,
            active_offer_rows=active_offer_rows, volumes=volumes, h1=h1,
            peak_timing_map=peak_timing_map,
        )
        peak_window_lines = build_peak_window_check_lines(
            held_flip_items, peak_timing_map, now_ts,
        )
        # Push alert for fresh Bag Exit Ready triggers (IB < 60m old, >= 1M net)
        if bank_profit_lines:
            fresh_bag_pushes: List[str] = []
            for _bln in bank_profit_lines[:2]:
                if "stale IB (>60m)" in _bln:
                    continue
                _bkey = "bag:" + hashlib.md5(re.sub(r"⏱️[^)]*", "", _bln).encode("utf-8")).hexdigest()[:10]
                if can_send_push_alert(alert_state, now_ts, now_utc, _bkey, metric_val=1.0, cooldown_sec=push_cd, daily_cap=push_cap):
                    fresh_bag_pushes.append(_bln)
                    record_push_alert(alert_state, now_ts, now_utc, _bkey, metric_val=1.0)
            if fresh_bag_pushes:
                discord_chunks.append("🎒 **BAG EXIT READY — List From Bank/Backpack Now**\n" + "\n".join(fresh_bag_pushes))

        _board_n2id = {str(info.get("name", "")).strip().lower(): int(k_id) for k_id, info in mapping.items() if info.get("name")}

        # Lane 1: Best Tier-1 INSTANT ARB (IS-Safe, <15m) from arb_items + recipe_items + dec_items
        top3_lines: List[str] = []
        _main_recs: List[str] = []
        _f2p_recs: List[str] = []
        _all_arbs = sorted(
            [x for x in (arb_items + recipe_items) if _norm_ge_item_name(x[2]) not in buy_limit_locked_names] + dec_items,
            key=lambda x: (x[0], x[1]),
            reverse=True,
        )
        _inst_arbs = [x for x in _all_arbs if x[0] >= 85] or _all_arbs
        lane1_val = "None qualifying right now."
        if _inst_arbs:
            _w1, _n1, _nm1, _txt1 = _inst_arbs[0]
            lane1_val = _safe_truncate_md(_link_bold_items_in_text(_txt1, _board_n2id), 1000)
            _main_recs.append(f"**{_nm1}** (Instant Arb · +{fmt_gp(_n1)})")

        # Lane 2 (v5.3.2): Immediate ARB #2 (Zero-Wait) — NEVER multi-limit overnight swings!
        # Primary: #2 immediate non-cooldown ARB (preferring a different item/category from Lane 1).
        # Fallback ONLY if no #2 immediate ARB exists: strict <=1x 4h buy-limit fast_rows ONLY (never swing_rows).
        lane2_title = "2️⃣ ⚡ INSTANT ARB #2 (Immediate)"
        lane2_val = "None qualifying right now."
        _lane1_nm_low = _inst_arbs[0][2].strip().lower() if _inst_arbs else ""
        _lane1_is_decant = any(x[2].strip().lower() == _lane1_nm_low for x in dec_items) if _lane1_nm_low else False
        _lane2_arb_cands = [x for x in _inst_arbs[1:] if x[2].strip().lower() != _lane1_nm_low]
        _lane2_pick = None
        if _lane2_arb_cands:
            # Prefer cross-category diversity (e.g., Decant if Lane 1 is Set/Assembly, or Set/Assembly if Lane 1 is Decant)
            _dec_low_set = {x[2].strip().lower() for x in dec_items}
            _cross_cat = [
                x for x in _lane2_arb_cands
                if (x[2].strip().lower() in _dec_low_set) != _lane1_is_decant
            ]
            _lane2_pick = _cross_cat[0] if _cross_cat else _lane2_arb_cands[0]
        if _lane2_pick is not None:
            _w2, _n2, _nm2, _txt2 = _lane2_pick
            lane2_val = _safe_truncate_md(_link_bold_items_in_text(_txt2, _board_n2id), 1000)
            _main_recs.append(f"**{_nm2}** (Instant Arb #2 · +{fmt_gp(_n2)})")
        else:
            lane2_title = "2️⃣ 🔄 1-LIMIT FAST FLIP (≤1× Buy Limit)"
            _hv_flips: List[Tuple[int, int, str, str]] = []
            for _fr in fast_rows:  # v5.3.2: STRICTLY fast_rows ONLY — never swing_rows (>1x limit)
                _ftag_s = str(_fr[3])
                if _ftag_s == "HOLD" or "Overnight" in _ftag_s or "CAUTION" in _ftag_s or "WAIT" in _ftag_s:
                    continue
                _fnm = str(_fr[2]).strip()
                if _norm_ge_item_name(_fnm) in blocked_buy_names:
                    continue
                _fid = _board_n2id.get(_fnm.lower(), 0)
                _fvol = resolve_daily_vol(_fid, volumes, None, h1) if _fid else 0
                if _fvol < 100:
                    continue
                _raw_lim = int(mapping.get(_fid, {}).get("limit") or 100) if _fid else 100
                _max_1lim = effective_buy_limit(_raw_lim)
                _fqty = min(int(parse_num(_fr[6], 0)), _max_1lim)
                if _fqty <= 0:
                    continue
                _fbuy = int(parse_num(_fr[4], 0))
                _fsell = int(parse_num(_fr[5], 0))
                _fnet_ea = rs3_net_per_item(_fbuy, _fsell, _fid)
                if _fnet_ea <= 0:
                    continue
                _fnet = _fnet_ea * _fqty
                _froi = f"{rs3_net_roi(_fbuy, _fsell, _fid) * 100:.2f}%"
                _fln = (
                    f"• **{wiki_item_link(_fnm, _fid)}** (`{_fqty:,}×` ≤1× Lim `{_raw_lim:,}` · Vol `{fmt_daily_vol(_fvol)}`)\n"
                    f"  · Buy `{_fbuy:,}` → Sell `{_fsell:,}` | Est **+{fmt_gp(_fnet)}** ({_froi})"
                )
                _hv_flips.append((_fvol, _fnet, _fnm, _fln))
            _hv_flips.sort(key=lambda x: x[1], reverse=True)
            if _hv_flips:
                _, _n2, _nm2, _txt2 = _hv_flips[0]
                lane2_val = _safe_truncate_md(_txt2, 1000)
                _main_recs.append(f"**{_nm2}** (1-Lim Fast Flip · +{fmt_gp(_n2)})")
                _fid2 = _board_n2id.get(_nm2.lower(), 0)
                if _fid2 and mapping.get(_fid2, {}).get("members") is False:
                    _f2p_recs.append(f"**{_nm2}** (1-Lim Fast Flip · +{fmt_gp(_n2)})")

        # Lane 3: Best Clean DIP SWING + Best 50M+ HIGH-TICKET FLIP
        _clean_dips = sorted(dip_items, key=lambda x: (x[0], x[1]), reverse=True)
        _clean_ht = sorted(ht_flip_items, key=lambda x: (x[1], x[0]), reverse=True)
        _lane3_parts: List[str] = []
        _lane3_seen: set = set()
        if _clean_dips:
            _w3, _n3, _nm3, _txt3 = _clean_dips[0]
            _lane3_parts.append(_link_bold_items_in_text(_txt3, _board_n2id))
            _lane3_seen.add(_nm3.lower())
            _main_recs.append(f"**{_nm3}** (Dip Swing · +{fmt_gp(_n3)})")
        if _clean_ht:
            for _wh, _nh, _nmh, _txth in _clean_ht:
                if _nmh.lower() not in _lane3_seen:
                    _lane3_parts.append(_link_bold_items_in_text(_txth, _board_n2id))
                    _main_recs.append(f"**{_nmh}** (50M+ Flip · +{fmt_gp(_nh)}/ea)")
                    break
        lane3_val = _safe_truncate_md("\n".join(_lane3_parts), 1000) if _lane3_parts else "No clean non-falling-knife dip or 50M+ flip right now (hold cash)."

        # Dedicated Full-Market F2P Alt Lane (v5.2.5: also scans 10M+ big-margin F2P items down to 8/d vol)
        _f2p_seen = set(blocked_buy_names)
        _f2p_cands: List[Tuple[int, str, str]] = []
        _f2p_ht_seen = {x[2].lower() for x in ht_flip_items}
        _f2p_bl = load_self_grade_blacklist(min_samples=3, max_wr=0.35)
        for _fiid, _finfo in mapping.items():
            if _fiid == 29492 or _fiid in _f2p_bl or _finfo.get("members") is not False:
                continue
            _fnm = str(_finfo.get("name", "")).strip()
            if not _fnm or _fnm.lower() in _f2p_seen:
                continue
            _flr = latest.get(str(_fiid), {})
            _fhi = int(_flr.get("high") or 0)
            _flo = int(_flr.get("low") or 0)
            _fht = int(_flr.get("highTime") or 0)
            _flt = int(_flr.get("lowTime") or 0)
            if _fhi <= _flo or _flo < 50:
                continue
            _fage = max(now_ts - _fht, now_ts - _flt)
            _is_f2p_ht = (_flo >= 10_000_000)
            if _fage > (21600 if _is_f2p_ht else 7200):
                continue
            _fvol = resolve_daily_vol(_fiid, volumes, None, h1)
            if _fvol < (8 if _is_f2p_ht else 100):
                continue
            if is_single_print_spike(_flr, h1.get(str(_fiid), {})):
                continue
            _fbuy = _flo + 1
            _fsell = max(_fbuy + 1, _fhi - 1)
            _ftax = rs3_ge_tax(_fsell, _fiid)
            _fnet_ea = _fsell - _ftax - _fbuy
            if _fnet_ea <= 0:
                continue
            _froi = _fnet_ea / float(_fbuy)
            if _froi < (0.03 if _is_f2p_ht else 0.02) or _froi > 0.60:
                continue
            _flim = int(_finfo.get("limit") or 2)
            _fcap_qty = max(1, int(350_000_000 // max(1, _fbuy))) if _fbuy <= 350_000_000 else 0
            if _is_f2p_ht:
                if _fnet_ea >= 1_500_000 and _fnm.lower() not in _f2p_ht_seen:
                    _f2p_ht_seen.add(_fnm.lower())
                    _fht_cap_q = 1 if _fbuy >= 40_000_000 else max(1, int(100_000_000 // max(1, _fbuy)))
                    _fht_qty = max(1, min(effective_buy_limit(_flim), max(1, int(_fvol * 0.25)), _fht_cap_q))
                    _fht_tot = _fnet_ea * _fht_qty
                    _f_lv = " · 🐢 Low Vol" if _fvol < 25 else ""
                    _f_win = 74 if _fvol >= 25 else 64
                    _f_age_s = fmt_price_age(_flr, now_ts)
                    _f_line = (
                        f"• **{_fnm}** (`🆓 F2P HIGH-TICKET` | **~{_f_win}% Win**{_f_lv}): "
                        f"Bid `{_fbuy:,}` → Sell `{_fsell:,}` | ×{_fht_qty} | **+{fmt_gp(_fnet_ea)}/ea** (**+{fmt_gp(_fht_tot)}** tot, {_froi*100:.1f}%)\n"
                        f"  · ⏱️ {_f_age_s} | Vol `{fmt_daily_vol(_fvol)}` | Lim `{_flim}`"
                    )
                    ht_flip_items.append((_f_win, _fnet_ea, _fnm, _f_line))
                if _fcap_qty <= 0 or _fnet_ea < 1_500_000:
                    continue
                _fqty = min(effective_buy_limit(_flim), max(1, int(_fvol * 0.25)), _fcap_qty)
            else:
                if _fcap_qty <= 0:
                    continue
                _fh1 = h1.get(str(_fiid), {})
                _f_real_qty, _f_est_h = realistic_bulk_qty_cap(
                    effective_buy_limit(_flim), _fvol, _fh1, _fbuy,
                    vol_cap_pct=0.25, max_fill_hours=4.0,
                )
                _fqty = min(_f_real_qty, _fcap_qty)
                if _fqty <= 0:
                    continue
            _ftot_net = _fnet_ea * _fqty
            if _ftot_net < 200_000:
                continue
            _ftag = "🆓 F2P High-Ticket" if _is_f2p_ht else "F2P Flip"
            _fh1_v = int((h1.get(str(_fiid), {}).get("highPriceVolume") or 0) + (h1.get(str(_fiid), {}).get("lowPriceVolume") or 0))
            _f_vol_note = f" · 1hVol `{_fh1_v:,}`" if (not _is_f2p_ht and _fh1_v > 0) else ""
            _f2p_cands.append((
                _ftot_net,
                _fnm.lower(),
                f"**{_fnm}** ({_ftag} · `{_fqty:,}×` · Buy `{_fbuy:,}` → `{_fsell:,}` · +{fmt_gp(_ftot_net)} / {_froi*100:.1f}%{_f_vol_note})",
            ))
        _f2p_cands.sort(key=lambda x: x[0], reverse=True)
        if len(_f2p_recs) < 3:
            for _fnet_tot, _flk, _frec in _f2p_cands:
                if _flk not in _f2p_seen:
                    _f2p_seen.add(_flk)
                    _f2p_recs.append(_frec)
                    if len(_f2p_recs) >= 3:
                        break
        if len(_f2p_recs) < 3:
            for _cr in cat_rows:
                _cnm = str(_cr[2]).strip()
                if str(_cr[3]).strip().upper() == "F2P" and _cnm.lower() not in _f2p_seen:
                    _f2p_seen.add(_cnm.lower())
                    _f2p_recs.append(f"**{_cnm}** (F2P Flip · Buy `{int(parse_num(_cr[4],0)):,}` → `{int(parse_num(_cr[5],0)):,}` · +{fmt_gp(int(parse_num(_cr[8],0)))})")
                    if len(_f2p_recs) >= 3:
                        break

        slot_action_lines = build_all_slots_action_lines(
            active_offer_rows, mapping, latest, now_ts,
            main_recs=_main_recs, f2p_recs=_f2p_recs, cfg=cfg, compact_action_only=True,
            volumes=volumes, ts_items=ts_cache.get("items", {}), macro_items=macro_cache.get("items", {}),
        )
        full_slot_lines = build_all_slots_action_lines(
            active_offer_rows, mapping, latest, now_ts,
            main_recs=_main_recs, f2p_recs=_f2p_recs, cfg=cfg, compact_action_only=False,
            volumes=volumes, ts_items=ts_cache.get("items", {}), macro_items=macro_cache.get("items", {}),
        )

        # v5.3.5 Multi-Horizon Outcome Tracker + Shadow-Grader (includes top 40 active + up to 15 ⛔ blocked calls)
        _out_snaps: List[Dict[str, Any]] = []
        _radar_for_outcomes = list(radar_rows[:40])
        _seen_out_nms = {str(_r[3]).lower() for _r in _radar_for_outcomes}
        _shadow_added = 0
        for _rr_blk in radar_rows[40:]:
            if str(_rr_blk[1]).startswith("⛔") and str(_rr_blk[3]).lower() not in _seen_out_nms:
                _radar_for_outcomes.append(_rr_blk)
                _seen_out_nms.add(str(_rr_blk[3]).lower())
                _shadow_added += 1
                if _shadow_added >= 15:
                    break
        for _rr in _radar_for_outcomes:
            _r_sig = str(_rr[1])
            _r_nm = str(_rr[3])
            _r_id = _board_n2id.get(_r_nm.lower(), 0)
            if not _r_id:
                continue
            _is_blk = _r_sig.startswith("⛔")
            _lane = "INSTANT_ARB" if "ARB" in _r_sig else "DIP_SWING"
            _, _ofi1 = compute_ofi({}, h1.get(str(_r_id), {}))
            _out_snaps.append({
                "id": _r_id, "name": _r_nm, "lane": _lane,
                "sector": classify_rs3_sector(_r_nm, str(_rr[2])),
                "shadow": _is_blk, "block_reason": _r_sig if _is_blk else "",
                "bid": int(parse_num(_rr[4], 0)), "sell": int(parse_num(_rr[5], 0)),
                "vol": resolve_daily_vol(_r_id, volumes, None, h1),
                "slope_30d": float(parse_num(str(_rr[14]).replace("%", "").replace("+", ""), 0.0)) / 100.0,
                "ofi_1h": _ofi1, "est_net_gp": int(parse_num(_rr[9], 0)),
                "roi_pct": float(parse_num(str(_rr[10]).replace("%", ""), 0.0)) / 100.0,
            })
        for _lane_lbl, _rows_src in (("FAST_FLIP", fast_rows[:6]), ("OVERNIGHT_SWING", swing_rows[:4])):
          for _fr in _rows_src:
            if _fr[3] == "HOLD":
                continue
            _fid = _board_n2id.get(str(_fr[2]).strip().lower(), 0)
            if not _fid:
                continue
            _, _ofi1 = compute_ofi({}, h1.get(str(_fid), {}))
            _out_snaps.append({
                "id": _fid, "name": str(_fr[2]), "lane": _lane_lbl,
                "sector": classify_rs3_sector(str(_fr[2])),
                "shadow": False, "block_reason": "",
                "bid": int(parse_num(_fr[4], 0)), "sell": int(parse_num(_fr[5], 0)),
                "vol": resolve_daily_vol(_fid, volumes, None, h1),
                "slope_30d": 0.0, "ofi_1h": _ofi1,
                "est_net_gp": int(parse_num(_fr[8], 0)),
                "roi_pct": float(parse_num(str(_fr[9]).replace("%", ""), 0.0)) / 100.0,
            })
        _out_stats = update_call_outcomes(now_ts, now_utc, now_str, _out_snaps, latest, h1, regime_info, news_tag)
        _lr_stats = rebuild_live_scorecard_and_learning_report(now_str)
        _cst_hm = update_cst_2h_heatmap(now_ts, now_utc, latest, h1)

        # Weekly Sunday Learning Digest (Sunday ~8:00 PM CST / Monday 02:00 UTC, silent)
        if now_utc.weekday() == 0 and now_utc.hour == 2 and now_utc.minute < 15:
            _wkey = f"weekly_learn:{now_utc.strftime('%Y-%W')}"
            if not alert_state.get(_wkey):
                _bl_cnt = len(load_self_grade_blacklist(min_samples=3, max_wr=0.35))
                _wmsg = build_weekly_learning_digest(now_cst, regime_info, _bl_cnt)
                if _wmsg and webhook:
                    post_discord(webhook, _wmsg, silent=True)
                alert_state[_wkey] = now_ts

        bag_hdr = (
            f"🎒 **Unsold Bags:** `{bag_stats['bag_count']}` items (`~{fmt_gp(bag_stats['known_cost_gp'])}` known cost)"
            if bag_stats["bag_count"] > 0 else "🎒 **Unsold Bags:** `0` tracked"
        )
        reg_badge = (
            "⚠️ **FEED STALE — HOLD NEW BIDS**"
            if regime_info.get("feed_stale")
            else f"**Weather:** `{regime_info['regime']}` (`{regime_info['breadth_below_pct']:.0f}%` <30d med)"
        )
        _win_badge = f"{_cst_hm.get('current_window_badge', '⏱️ CALIBRATING')} (`{_cst_hm.get('current_block_2h_cst', '')} CST` · `{_cst_hm.get('current_activity_mult', 1.0):.2f}x`)"
        telemetry_desc = (
            f"🟢 **Updated:** `{now_cst}` | {reg_badge}\n"
            f"**Window:** {_win_badge} | {bag_hdr} | **Realized Net:** `{'+' if real_net >= 0 else ''}{fmt_gp(real_net)}`"
        )

        bond_liq_info = build_bond_liquidation_alert(latest, now_ts, cfg)
        desk_fields: List[Dict[str, Any]] = [
            {
                "name": "1️⃣ ⚡ INSTANT ARB (<15m)",
                "value": lane1_val,
                "inline": False,
            },
            {
                "name": lane2_title,
                "value": lane2_val,
                "inline": False,
            },
            {
                "name": "3️⃣ 🎯 DIP SWING & 50M+ FLIP",
                "value": lane3_val,
                "inline": False,
            },
            *build_timing_window_fields(now_utc, cfg, blocked_names=blocked_buy_names, name_to_id=_board_n2id, volumes=volumes),
        ]

        # v5.2.1: Build Always-On Full Arbitrage Menus (Board 2: Set/Assembly/Dust + Board 3: Decant)
        # Each ARB gets its own embed field with FULL component prices, Quick/Slow sell targets & spreads!
        _repeatable_priority = {
            "robes of subjugation set",
            "bandos armour set",
            "armadyl armour set",
            "zamorak godsword",
            "armadyl godsword",
            "saradomin godsword",
            "bandos godsword",
        }
        _unlock_ts_map = alert_state.get("buy_limit_unlock_ts") or {}

        def _pack_fields_into_boards(
            base_title: str,
            base_desc: str,
            fields_list: List[Dict[str, Any]],
            footer_txt: str,
            color_hex: int,
            max_embed_chars: int = 5400,
        ) -> List[Dict[str, Any]]:
            """Split fields safely across 1+ Discord embeds so total embed length never exceeds 6,000 chars."""
            if not fields_list:
                return [{
                    "title": base_title,
                    "description": base_desc,
                    "fields": [{"name": "Status", "value": "No qualifying plays right now.", "inline": False}],
                    "footer_text": footer_txt,
                    "color": color_hex,
                }]
            packed: List[List[Dict[str, Any]]] = []
            cur_batch: List[Dict[str, Any]] = []
            cur_len = len(base_title) + len(base_desc) + len(footer_txt) + 40
            for fld in fields_list:
                flen = len(fld["name"]) + len(fld["value"]) + 10
                if cur_batch and (cur_len + flen > max_embed_chars or len(cur_batch) >= 20):
                    packed.append(cur_batch)
                    cur_batch = []
                    cur_len = len(base_title) + len(footer_txt) + 60
                cur_batch.append(fld)
                cur_len += flen
            if cur_batch:
                packed.append(cur_batch)
            out_boards: List[Dict[str, Any]] = []
            tot_p = len(packed)
            for idx_p, fbatch in enumerate(packed, 1):
                t_str = base_title if tot_p == 1 else f"{base_title} ({idx_p}/{tot_p})"
                out_boards.append({
                    "title": t_str,
                    "description": base_desc if idx_p == 1 else "",
                    "fields": fbatch,
                    "footer_text": footer_txt,
                    "color": color_hex,
                })
            return out_boards

        # 1) Set / Assembly / Godsword / Dust ARBs — full details per item (suppress recently executed / 4h-locked ARBs)
        _arb_menu_cands: List[Tuple[int, int, int, str, str]] = []  # (is_prio_ready, win_pct, net_gp, field_name, field_val)
        _suppressed_arb_locks: Dict[str, int] = {}
        for _aw, _an, _anm, _atxt in (arb_items + recipe_items):
            _anorm = _norm_ge_item_name(_anm)
            _is_prio = any(_pk in _anorm for _pk in _repeatable_priority)
            _is_locked = _anorm in buy_limit_locked_names
            if _is_locked:
                _suppressed_arb_locks[_anorm] = int(_unlock_ts_map.get(_anorm, now_ts + 3600))
                continue
            _prefix = "🔥 READY · " if _is_prio else ""
            _fname = f"{_prefix}{_anm} (+{fmt_gp(_an)}/ea | ~{_aw}% Win)"[:250]
            _fval = _link_bold_items_in_text(_atxt, _board_n2id)
            _arb_menu_cands.append((1 if _is_prio else 0, _aw, _an, _fname, _fval))

        _arb_menu_cands.sort(key=lambda x: (x[0], x[2], x[1]), reverse=True)
        _arb_fields: List[Dict[str, Any]] = []
        _gs_cd_fld = build_godsword_cooldown_field(mapping, latest, volumes, h1, buy_limit_locked_names, now_ts)
        if _gs_cd_fld is not None:
            _arb_fields.append(_gs_cd_fld)
        _gwd_cd_fld = build_gwd1_sets_cooldown_field(
            mapping, latest, buy_limit_locked_names, macro_cache, now_ts,
            spike_roi_floor=float(cfg.get("gwd1_set_spike_roi", 0.15)),
        )
        if _gwd_cd_fld is not None:
            _arb_fields.append(_gwd_cd_fld)
        for _x in _arb_menu_cands[:10]:
            _af_name, _af_val = _x[3], _x[4]
            if len(_af_val) <= 990:
                _arb_fields.append({"name": _af_name, "value": _af_val, "inline": False})
            elif "↳ **Components" in _af_val:
                _top_part, _comp_part = _af_val.split("↳ **Components", 1)
                _arb_fields.append({"name": _af_name, "value": _safe_truncate_md(_top_part.strip(), 1000), "inline": False})
                _arb_fields.append({"name": f"↳ {_af_name.split(' (')[0]} — Components", "value": _safe_truncate_md("↳ **Components" + _comp_part, 1000), "inline": False})
            else:
                _arb_fields.append({"name": _af_name, "value": _safe_truncate_md(_af_val, 1000), "inline": False})

        # Append compact cooldown notice for any 4h-locked ARBs (repeatable priority + suppressed live ARBs)
        for _pk in sorted(_repeatable_priority):
            if _pk in buy_limit_locked_names and _pk not in _suppressed_arb_locks:
                _suppressed_arb_locks[_pk] = int(_unlock_ts_map.get(_pk, now_ts + 3600))
        _locked_notes: List[str] = []
        for _lk_nm, _lk_uts in sorted(_suppressed_arb_locks.items()):
            _rem_s = max(0, _lk_uts - now_ts)
            _locked_notes.append(f"• ⏳ **{_lk_nm.title()}** — resets in ~`{_rem_s // 3600}h {(_rem_s % 3600) // 60}m`")
        if _locked_notes:
            _arb_fields.append({
                "name": "⏳ Cooldown-Hidden (4h Buy Limit)",
                "value": _safe_truncate_md("\n".join(_locked_notes), 1000),
                "inline": False,
            })

        # 2) Potion & Flask Decant ARBs — full step-by-step details per item (excluding recently executed / IB-exhausted bases)
        _dec_sorted = sorted(dec_items, key=lambda x: x[1], reverse=True)
        _dec_fields: List[Dict[str, Any]] = []
        for _dw, _dn, _dnm, _dtxt in _dec_sorted[:10]:
            _dfname = f"🧪 {_dnm} (+{fmt_gp(_dn)} | ~{_dw}% Win)"[:250]
            _dfval = _safe_truncate_md(_link_bold_items_in_text(_dtxt, _board_n2id), 1000)
            _dec_fields.append({"name": _dfname, "value": _dfval, "inline": False})
        if _suppressed_dec_bases:
            _dec_cd_lines = []
            for _pb, _puts in sorted(_suppressed_dec_bases.items()):
                _rem_s = max(0, _puts - now_ts)
                _dec_cd_lines.append(f"• ⏳ **{_pb.title()}** — hidden ~`{_rem_s // 3600}h {(_rem_s % 3600) // 60}m` (recently executed / IB exhausted)")
            _dec_fields.append({
                "name": "⏳ Cooldown-Hidden Potion ARBs (4h Limit / Swept Book)",
                "value": _safe_truncate_md("\n".join(_dec_cd_lines), 1000),
                "inline": False,
            })

        # 3) High-Ticket 50M+ Spread Flips & Dips (non-falling-knife, vol >= 8/d)
        _ht_sorted = sorted(ht_flip_items, key=lambda x: (x[1], x[0]), reverse=True)
        _ht_fields: List[Dict[str, Any]] = []
        for _hw, _hn, _hnm, _htxt in _ht_sorted[:10]:
            _hfname = f"💎 {_hnm} (+{fmt_gp(_hn)}/ea | ~{_hw}% Win)"[:250]
            _hfval = _safe_truncate_md(_link_bold_items_in_text(_htxt, _board_n2id), 1000)
            _ht_fields.append({"name": _hfname, "value": _hfval, "inline": False})

        def _chunk_lines_to_fields(lines: List[str], base_name: str, empty_fallback: str) -> List[Dict[str, Any]]:
            if not lines:
                return [{"name": base_name, "value": empty_fallback, "inline": False}]
            chunks: List[List[str]] = []
            for _x in lines:
                if not chunks or sum(len(z) + 1 for z in chunks[-1]) + len(_x) > 960:
                    chunks.append([_x])
                else:
                    chunks[-1].append(_x)
            return [
                {
                    "name": base_name if _ci == 0 else f"{base_name} (Cont. {_ci + 1})",
                    "value": _safe_truncate_md("\n".join(_ch), 1000),
                    "inline": False,
                }
                for _ci, _ch in enumerate(chunks)
            ]

        # Build dedicated Active GE Offers breakdown fields (Main Slots, F2P Slots, Concentration Warnings)
        _main_slot_lns = [ln for ln in full_slot_lines if ln.startswith("• **Main ") or ln.startswith("• **Slot ")]
        _f2p_slot_lns = [ln for ln in full_slot_lines if ln.startswith("• **F2P ")]
        _other_slot_lns = [ln for ln in full_slot_lines if ln not in _main_slot_lns and ln not in _f2p_slot_lns]
        _offer_fields: List[Dict[str, Any]] = []
        if _main_slot_lns:
            _offer_fields.extend(_chunk_lines_to_fields(_main_slot_lns, "🖥️ Main GE Slots (1–8)", "No Main slots tracked."))
        if _f2p_slot_lns:
            _offer_fields.extend(_chunk_lines_to_fields(_f2p_slot_lns, "🆓 F2P Alt GE Slots (1–3)", "No F2P slots tracked."))
        if _other_slot_lns:
            _offer_fields.extend(_chunk_lines_to_fields(_other_slot_lns, "⚠️ Alerts & Notes", "None."))
        if not _offer_fields:
            _offer_fields = [{"name": "Status", "value": "No active GE offers tracked.", "inline": False}]

        # Build dedicated Bag Exit Triggers fields (very bottom board)
        _bag_exit_lines = (
            ([bond_liq_info["line"]] if bond_liq_info else [])
            + [ln for ln in bank_sell_lines if not (bond_liq_info and ln.startswith("✅ No bank/backpack"))]
        )
        _bag_fields = _chunk_lines_to_fields(
            _bag_exit_lines,
            "🎒 Sell / Exit Triggers",
            "✅ No bag exit triggers firing right now.",
        )
        if peak_window_lines:
            _bag_fields.extend(_chunk_lines_to_fields(
                peak_window_lines,
                "⏰ Daily & Weekly Peak Sell Schedule (Held Items)",
                "No peak-tracked holdings in bank.",
            ))

        # v5.3.20 Bottom-First Board Order (Top -> Bottom in Discord):
        # 1) High-Ticket Flip Menu  ->  2) Action Desk (Weather, Lanes, Timing)
        # 3) ARBs of All Kinds (Decant + Sets/Assembly/Dust)
        # 4) Active GE Offers (Full Slot-by-Slot Adjust vs Hold Breakdown)
        # 5) Bag Exit Triggers (Bank & Backpack) — VERY BOTTOM
        sticky_footer = f"v{VERSION} Bottom-First Stack: ARBs → Active Offers (Adjust/Hold) → Bag Exit Triggers | OFI+Z+Floor+EV"
        boards_to_post: List[Dict[str, Any]] = []
        boards_to_post.extend(_pack_fields_into_boards(
            base_title=f"💎 HIGH-TICKET FLIP MENU: 50M+ P2P & 10M+ 🆓 F2P ({len(_ht_sorted)} live | {now_cst})",
            base_desc="Non-falling-knife 50M+ P2P gear/codices & 10M+ **🆓 F2P** high-margin items (allows lower vol down to 8/d — flagged **🐢 Low Vol** when <25/d).",
            fields_list=_ht_fields,
            footer_txt="Auto-updated every run | 2% RS3 GE tax included",
            color_hex=0x3498DB,
        ))
        if not _arb_menu_cands and _locked_notes:
            for _df in desk_fields:
                if _df.get("name", "").startswith("1️⃣"):
                    _cd_compact = " · ".join(
                        ln.replace("• ⏳ **", "").replace("** — resets in ~", " ")
                        for ln in _locked_notes[:6]
                    )
                    _df["value"] = _safe_truncate_md(f"{_df['value']}\n⏳ **4h Cooldowns:** {_cd_compact}", 1000)
                    break
        boards_to_post.append({
            "title": f"📋 RS3 GE ACTION DESK — v{VERSION}",
            "description": telemetry_desc,
            "fields": desk_fields,
            "footer_text": "Auto-updated every run | 2% RS3 GE tax included",
            "color": 0x2ECC71,
        })
        if dec_items:
            boards_to_post.extend(_pack_fields_into_boards(
                base_title=f"🧪 ARB MENU: POTION & FLASK DECANTING ({len(dec_items)} live ≥ 500k | {now_cst})",
                base_desc="Instant-buy components only — step-by-step vial & flask decant plays ranked by net GP (≥1,500/d flasks, ≥1,000/d vials).",
                fields_list=_dec_fields,
                footer_txt="Auto-updated every run | 2% RS3 GE tax included",
                color_hex=0x9B59B6,
            ))
        if _arb_menu_cands:
            boards_to_post.extend(_pack_fields_into_boards(
                base_title=f"⚡ ARB MENU: SETS, ASSEMBLY & DUST ({len(_arb_menu_cands)} live | {now_cst})",
                base_desc="Instant-buy components only — ranked by **per-1-item/set** net GP with full component prices & spreads (repeatable GWD1 sets/godswords pinned **🔥 READY** when off 4h limit).",
                fields_list=_arb_fields,
                footer_txt="Auto-updated every run | 2% RS3 GE tax included",
                color_hex=0xF1C40F,
            ))
        boards_to_post.extend(_pack_fields_into_boards(
            base_title=f"📊 ACTIVE GE OFFERS — ADJUST vs HOLD ({now_cst})",
            base_desc="Full slot-by-slot status for every active Main & F2P offer (reprice, cancel, spike-sell, or hold).",
            fields_list=_offer_fields,
            footer_txt="Auto-updated every run | 2% RS3 GE tax included",
            color_hex=0x1ABC9C,
        ))
        boards_to_post.extend(_pack_fields_into_boards(
            base_title=f"🎒 BAG EXIT TRIGGERS (Bank & Backpack | {now_cst})",
            base_desc=f"{bag_hdr} — sell-ready holdings & verified-liquidity decant upgrades.",
            fields_list=_bag_fields,
            footer_txt=sticky_footer,
            color_hex=0xE67E22,
        ))
        old_board_ids = prev_state.get("live_board_message_ids") or []
        if not old_board_ids and prev_state.get("live_board_message_id"):
            old_board_ids = [prev_state.get("live_board_message_id")]
        live_board_ids = old_board_ids
        if webhook:
            live_board_ids = upsert_live_board_messages(webhook, boards_to_post, existing_msg_ids=old_board_ids)
        live_board_id = live_board_ids[-1] if live_board_ids else None
        alert_state["last_periodic_brief_ts"] = now_ts
        if slot_action_lines:
            for _ci, _ch in enumerate(discord_chunks):
                if _ch.startswith("🔔 **ACTION REQUIRED"):
                    discord_chunks[_ci] = "🔔 **ACTION REQUIRED — Your Active GE Slots**\n" + "\n".join(slot_action_lines)
    else:
        prev_state = load_json(LAST_RUN_STATE_PATH, {})
        live_board_id = prev_state.get("live_board_message_id")
        live_board_ids = prev_state.get("live_board_message_ids") or ([live_board_id] if live_board_id else [])
        cur_sig_map = prev_state.get("top_price_sigs", {})

    if webhook and discord_chunks:
        ping_uid = str(cfg.get("discord_ping_user_id", "") or "").strip()
        urgent_body = "\n\n".join(discord_chunks)
        if ping_uid:
            urgent_body = f"<@{ping_uid}> · `{now_cst}`\n{urgent_body}"
        post_discord(webhook, urgent_body)

    save_json(ALERT_STATE_PATH, alert_state)
    save_json(LAST_RUN_STATE_PATH, {
        "version": VERSION,
        "last_run_utc": now_str,
        "roster_count": len(roster_ids),
        "urgent_dips": dip_count,
        "live_board_message_id": live_board_id,
        "live_board_message_ids": live_board_ids,
        "top_price_sigs": cur_sig_map,
    })
    print(f"[DONE] v{VERSION} complete. Roster={len(roster_ids)}, UrgentDips={dip_count}, Alerts={len(new_alerts)}")


def cli() -> None:
    parser = argparse.ArgumentParser(description=f"RS3 GE Self-Learning Engine v{VERSION}")
    parser.add_argument("mode", nargs="?", default="auto", help="Optional run mode from run_engine.yml (auto, report_now, learn_now)")
    parser.add_argument("--watchdog-loop", action="store_true", help="Run 60-second Outbid/Undercut Watchdog loop")
    parser.add_argument("--duration", type=int, default=240, help="Watchdog loop total duration in seconds (default 240)")
    parser.add_argument("--interval", type=int, default=60, help="Watchdog poll interval in seconds (default 60)")
    parser.add_argument("--check-item", type=str, default="", help="Run single-item GE check for an item name")
    args = parser.parse_args()
    if args.check_item:
        os.environ["CHECK_ITEM"] = args.check_item
    if args.watchdog_loop:
        run_watchdog_loop(duration_sec=args.duration, interval_sec=args.interval)
    else:
        main()


if __name__ == "__main__":
    cli()