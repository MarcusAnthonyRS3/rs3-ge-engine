#!/usr/bin/env python3
"""
RS3 GE Self-Learning Engine (v3.5.1)
- Full-market scan via RuneScape Wiki RS3 Prices API v2 (/mapping, /latest, /5m, /1h)
- Strict RS3 2% uncapped GE tax (floor(sell * 0.02), exempt <50 gp & Bonds 29492, 0% on High Alch)
- Full-limit profit (Full_Limit_Net_GP) on every item across Brief, Dashboard, Alerts, and Categories
- Dedicated Category_Scanner (Pouches/Scrolls, Potions/Herb, Runes/Ammo, Skilling/Arch/Div, PvM Gear)
- Velocity (Est_GP_Per_Hr) & freshness (Age_Min)
- Bulk-only Alchemiser Mk. II sniper (min_alch_limit_gp filter + Mk2_Days)
- Potion decant (3->4 dose) arbitrage scanner
- Safe schema normalization for band_7d.json / macro_90d.json / alerts_log.json (dict or list)
"""

from __future__ import annotations

import csv
import datetime as dt
import json
import math
import os
import re
import urllib.request
import xml.etree.ElementTree as ET
from collections import defaultdict
from pathlib import Path
from typing import Any

API_BASE = "https://prices.runescape.wiki/api/v2/rs"
NEWS_RSS = "https://secure.runescape.com/m=news/latest_news.rss"
USER_AGENT = "rs3-ge-engine/3.5.1 (MarcusAnthonyRS3; GitHub Actions)"

BOND_ID = 29492
NATURE_RUNE_ID = 561
DIVINE_CHARGE_ID = 36390

DEFAULT_CONFIG: dict[str, Any] = {
    "bankroll_gp": 750_000_000,
    "cash_reserve_pct": 0.20,
    "ge_slots": 6,
    "max_liquid_slot_gp": 100_000_000,
    "max_swing_slot_gp": 85_000_000,
    "max_gear_slot_gp": 75_000_000,
    "liquid_min_net_roi": 0.012,
    "liquid_min_net_gp": 400_000,
    "swing_min_net_roi": 0.020,
    "swing_min_net_gp": 600_000,
    "gear_min_gross_roi": 0.045,
    "category_min_net_roi": 0.008,
    "category_min_full_limit_gp": 150_000,
    "max_gross_roi_auto": 0.25,
    "max_1h_avg_deviation": 0.15,
    "min_hourly_trades_gear": 2,
    "shadow_trades_per_hour": 30,
    "band_dip_max_shadow_per_hour": 8,
    "alch_max_buy_price": 500_000,
    "alch_min_1h_vol": 20,
    "alch_min_gp_per_alch": 1_000,
    "alch_alert_gp_per_alch": 3_500,
    "alch_alert_min_1h_vol": 50,
    "min_alch_limit_gp": 400_000,
    "alch_mk2_per_day": 1_200,
    "stop_loss_pct": 0.04,
    "mute_4h_discord_brief": True,
    "mute_stop_loss_alerts": False,
    "remote_config_csv_url": "",
    "discord_webhook_url": "",
}


def http_get_json(url: str, timeout: int = 25) -> Any:
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def http_get_text(url: str, timeout: int = 20) -> str:
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.read().decode("utf-8", errors="replace")


def rs3_tax(item_id: int, sell_price: int) -> int:
    if item_id == BOND_ID or sell_price < 50:
        return 0
    return int(math.floor(sell_price * 0.02))


def parse_number(raw: Any) -> float | None:
    if raw is None:
        return None
    s = str(raw).strip().replace(",", "").replace("%", "")
    if not s:
        return None
    try:
        val = float(s)
        if val > 1.0 and "%" in str(raw):
            val /= 100.0
        return val
    except ValueError:
        return None


def load_config(repo_root: Path) -> dict[str, Any]:
    cfg = dict(DEFAULT_CONFIG)
    cfg_path = repo_root / "config.json"
    if cfg_path.exists():
        with cfg_path.open("r", encoding="utf-8") as f:
            file_cfg = json.load(f)
        if isinstance(file_cfg, dict):
            for k, v in file_cfg.items():
                if v is not None:
                    cfg[k] = v

    env_webhook = os.environ.get("DISCORD_WEBHOOK_URL", "").strip()
    if env_webhook:
        cfg["discord_webhook_url"] = env_webhook

    remote_url = str(cfg.get("remote_config_csv_url") or "").strip()
    if remote_url.startswith("http"):
        try:
            csv_text = http_get_text(remote_url, timeout=15)
            reader = csv.DictReader(csv_text.splitlines())
            for row in reader:
                key = (row.get("Key") or "").strip()
                val = (row.get("Value") or "").strip()
                if not key or not val or key not in cfg:
                    continue
                if key in {"mute_4h_discord_brief", "mute_stop_loss_alerts"}:
                    cfg[key] = val.lower() in {"true", "1", "yes"}
                elif key in {
                    "ge_slots",
                    "shadow_trades_per_hour",
                    "band_dip_max_shadow_per_hour",
                    "alch_min_1h_vol",
                    "alch_alert_min_1h_vol",
                    "alch_mk2_per_day",
                }:
                    num = parse_number(val)
                    if num is not None:
                        cfg[key] = int(num)
                elif key in {"cash_reserve_pct", "liquid_min_net_roi", "swing_min_net_roi", "gear_min_gross_roi", "stop_loss_pct"}:
                    num = parse_number(val)
                    if num is not None:
                        cfg[key] = num / 100.0 if num > 1.0 else num
                elif key in {
                    "bankroll_gp",
                    "max_liquid_slot_gp",
                    "max_swing_slot_gp",
                    "max_gear_slot_gp",
                    "liquid_min_net_gp",
                    "swing_min_net_gp",
                    "min_alch_limit_gp",
                    "alch_max_buy_price",
                    "alch_min_gp_per_alch",
                    "alch_alert_gp_per_alch",
                }:
                    num = parse_number(val)
                    if num is not None:
                        cfg[key] = int(num)
        except Exception:
            pass
    return cfg


def is_excluded_item(name: str) -> bool:
    low = name.lower()
    if re.search(r"\+\s*[1-5]\b", low):
        return True
    blocked = [
        "furniture plan",
        "token",
        "override",
        "outfit",
        "scarf",
        "amulet of forsaking",
        "key to the crossing",
        "pet ",
        "scroll of ",
    ]
    return any(b in low for b in blocked)


def classify_category(name: str, limit: int, highalch: int) -> str:
    low = name.lower()
    if "pouch" in low or "scroll" in low:
        return "POUCHES_SCROLLS"
    if any(k in low for k in ["(4)", "(3)", "(2)", "(1)", "potion", "brew", "flask", "overload", "renewal", "bomb", "poultice", "incense"]):
        return "POTIONS_HERB"
    if any(k in low for k in ["rune", "bolt", "arrow", "cannonball", "dart", "javelin", "feather", "scale"]):
        return "RUNES_AMMO"
    if any(k in low for k in ["incandescent", "energy", "chronote", "log", "bar", "ore", "stone spirit", "hide", "leather", "plank", "ash", "bone", "herb", "seed", "necroplasm", "protoplasm", "charge"]):
        return "SKILLING_ARCH_INV"
    if highalch >= 50_000 or limit <= 25 or any(k in low for k in ["wand", "orb", "sword", "spear", "bow", "staff", "platebody", "platelegs", "helm", "gloves", "boots", "cape", "necklace", "ring", "guard", "tassets", "hauberk", "vestment", "anima core", "drygore", "seismic", "noxious", "cryptbloom", "sirenic", "tectonic"]):
        return "PVM_GEAR"
    return "SKILLING_ARCH_INV"


def fetch_news_flags() -> tuple[bool, bool]:
    monday_rss = False
    dxp_rss = False
    try:
        xml_text = http_get_text(NEWS_RSS, timeout=12)
        root = ET.fromstring(xml_text)
        now = dt.datetime.now(dt.timezone.utc)
        for item in root.findall(".//item")[:15]:
            title = (item.findtext("title") or "").lower()
            pub_raw = item.findtext("pubDate") or ""
            pub_dt = None
            for fmt in ("%a, %d %b %Y %H:%M:%S %z", "%a, %d %b %Y %H:%M:%S %Z"):
                try:
                    pub_dt = dt.datetime.strptime(pub_raw.strip(), fmt).astimezone(dt.timezone.utc)
                    break
                except ValueError:
                    continue
            age_h = ((now - pub_dt).total_seconds() / 3600.0) if pub_dt else 999.0
            if age_h <= 48 and any(k in title for k in ["update", "patch notes", "hotfix", "maintenance"]):
                monday_rss = True
            if age_h <= 168 and ("double xp" in title or "dxp" in title):
                dxp_rss = True
    except Exception:
        pass
    return monday_rss, dxp_rss


def load_json(path: Path, default: Any) -> Any:
    if not path.exists():
        return default
    try:
        with path.open("r", encoding="utf-8") as f:
            data = json.load(f)
        return data if data is not None else default
    except Exception:
        return default


def normalize_id_map(raw: Any) -> dict[str, dict[str, Any]]:
    """Accept dict keyed by item_id OR list of records containing item_id/id."""
    if isinstance(raw, dict):
        return {str(k): v for k, v in raw.items() if isinstance(v, dict)}
    out: dict[str, dict[str, Any]] = {}
    if isinstance(raw, list):
        for entry in raw:
            if not isinstance(entry, dict):
                continue
            iid = entry.get("item_id", entry.get("id"))
            if iid is not None:
                out[str(iid)] = entry
    return out


def save_json(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    with tmp.open("w", encoding="utf-8") as f:
        json.dump(payload, f, separators=(",", ":"))
    tmp.replace(path)


def write_csv(path: Path, headers: list[str], rows: list[list[Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    with tmp.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(headers)
        w.writerows(rows)
    tmp.replace(path)


def send_discord(webhook_url: str, content: str) -> None:
    if not webhook_url:
        return
    payload = json.dumps({"content": content[:1950]}).encode("utf-8")
    req = urllib.request.Request(
        webhook_url,
        data=payload,
        headers={"Content-Type": "application/json", "User-Agent": USER_AGENT},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=12):
            pass
    except Exception:
        pass


def main() -> None:
    repo_root = Path(__file__).resolve().parent
    data_dir = repo_root / "data"
    exports_dir = repo_root / "exports"

    cfg = load_config(repo_root)
    now = dt.datetime.now(dt.timezone.utc)
    now_ts = int(now.timestamp())
    utc_str = now.strftime("%Y-%m-%d %H:%M UTC")
    block_start = (now.hour // 4) * 4
    block_str = f"{block_start:02d}:00-{(block_start + 4) % 24:02d}:00 UTC"

    monday_window = (now.weekday() == 6 and now.hour >= 20) or (now.weekday() == 0 and now.hour < 14)
    monday_rss, dxp_rss = fetch_news_flags()
    monday_guard = monday_window or monday_rss

    mapping_raw = http_get_json(f"{API_BASE}/mapping")
    latest_raw = (http_get_json(f"{API_BASE}/latest") or {}).get("data") or {}
    m5_raw = (http_get_json(f"{API_BASE}/5m") or {}).get("data") or {}
    h1_raw = (http_get_json(f"{API_BASE}/1h") or {}).get("data") or {}

    mapping: dict[int, dict[str, Any]] = {}
    name_to_id: dict[str, int] = {}
    if isinstance(mapping_raw, list):
        for entry in mapping_raw:
            if not isinstance(entry, dict):
                continue
            try:
                iid = int(entry["id"])
            except Exception:
                continue
            name = str(entry.get("name") or "").strip()
            if not name:
                continue
            mapping[iid] = {
                "id": iid,
                "name": name,
                "limit": int(entry.get("limit") or 0),
                "highalch": int(entry.get("highalch") or 0),
                "members": bool(entry.get("members", True)),
            }
            name_to_id[name.lower()] = iid

    nat_low = int(((latest_raw.get(str(NATURE_RUNE_ID)) or {}).get("low")) or 400)
    chg_low = int(((latest_raw.get(str(DIVINE_CHARGE_ID)) or {}).get("low")) or 60_000)
    alch_overhead = nat_low + int(math.ceil(chg_low / 600.0))

    band_7d = normalize_id_map(load_json(data_dir / "band_7d.json", {}))
    _macro_90d = normalize_id_map(load_json(data_dir / "macro_90d.json", {}))
    raw_open = load_json(data_dir / "open_trades.json", [])
    open_trades: list[dict[str, Any]] = raw_open if isinstance(raw_open, list) else []
    raw_alerts = load_json(data_dir / "alerts_log.json", [])
    alerts_log: list[dict[str, Any]] = [a for a in raw_alerts if isinstance(a, dict)] if isinstance(raw_alerts, list) else []

    # 1. Sequential Shadow Fill Verification
    still_open: list[dict[str, Any]] = []
    closed_rows: list[list[Any]] = []
    scorecard_path = data_dir / "closed_trades.csv"
    existing_closed: list[list[str]] = []
    if scorecard_path.exists():
        with scorecard_path.open("r", encoding="utf-8") as f:
            r = list(csv.reader(f))
            if len(r) > 1:
                existing_closed = r[1:]

    for tr in open_trades:
        if not isinstance(tr, dict) or "item_id" not in tr:
            continue
        iid = int(tr["item_id"])
        sid = str(iid)
        lat = latest_raw.get(sid) or {}
        m5 = m5_raw.get(sid) or {}
        age_h = (now_ts - int(tr.get("opened_ts", now_ts))) / 3600.0
        buy_target = int(tr.get("buy_target") or 0)
        sell_target = int(tr.get("sell_target") or 0)
        qty = int(tr.get("qty") or 0)
        horizon_h = float(tr.get("horizon_h", 4.0))
        if buy_target <= 0 or sell_target <= 0 or qty <= 0:
            continue

        m5_low = m5.get("avgLowPrice")
        m5_sell_vol = int(m5.get("lowPriceVolume") or 0)
        lat_low = lat.get("low")

        if tr.get("state") == "OPEN":
            filled_now = False
            if m5_low is not None and float(m5_low) <= buy_target and m5_sell_vol > 0:
                filled_now = True
            elif lat_low is not None and int(lat_low) <= buy_target:
                filled_now = True
            if filled_now:
                tr["state"] = "BUY_FILLED"
                tr["filled_ts"] = now_ts
                still_open.append(tr)
            elif age_h >= horizon_h:
                closed_rows.append([
                    now_ts, iid, tr.get("name", str(iid)), tr.get("bucket", "GENERAL"), tr.get("trade_type", "SPREAD"),
                    buy_target, sell_target, qty, "NO_FILL", 0, 0.0, round(age_h, 2),
                ])
            else:
                still_open.append(tr)
        else:
            m5_high = m5.get("avgHighPrice")
            m5_buy_vol = int(m5.get("highPriceVolume") or 0)
            lat_high = lat.get("high")
            lat_low_now = lat.get("low")
            sold_now = False
            if int(tr.get("filled_ts", now_ts)) < now_ts:
                if m5_high is not None and float(m5_high) >= sell_target and m5_buy_vol > 0:
                    sold_now = True
                elif lat_high is not None and int(lat_high) >= sell_target:
                    sold_now = True
            if sold_now:
                tax = rs3_tax(iid, sell_target)
                net_gp = (sell_target - tax - buy_target) * qty
                roi = net_gp / max(1, buy_target * qty)
                closed_rows.append([
                    now_ts, iid, tr.get("name", str(iid)), tr.get("bucket", "GENERAL"), tr.get("trade_type", "SPREAD"),
                    buy_target, sell_target, qty, "WIN", net_gp, round(roi, 4), round(age_h, 2),
                ])
            elif age_h >= horizon_h * 1.5:
                exit_px = int(lat_low_now or buy_target)
                tax = rs3_tax(iid, exit_px)
                net_gp = (exit_px - tax - buy_target) * qty
                roi = net_gp / max(1, buy_target * qty)
                closed_rows.append([
                    now_ts, iid, tr.get("name", str(iid)), tr.get("bucket", "GENERAL"), tr.get("trade_type", "SPREAD"),
                    buy_target, exit_px, qty, "MISS_BAGHELD", net_gp, round(roi, 4), round(age_h, 2),
                ])
            else:
                still_open.append(tr)

    if closed_rows:
        all_closed = existing_closed + [[str(x) for x in r] for r in closed_rows]
        write_csv(
            scorecard_path,
            ["Closed_TS", "Item_ID", "Item_Name", "Bucket", "Trade_Type", "Buy_Target", "Exit_Price", "Qty", "Outcome", "Net_GP", "Net_ROI", "Age_H"],
            all_closed[-15000:],
        )

    # 2. Full-market scan & candidate scoring
    candidates: list[dict[str, Any]] = []
    alch_candidates: list[dict[str, Any]] = []
    category_buckets: dict[str, list[dict[str, Any]]] = defaultdict(list)
    floor_dumps_count = 0
    swing_qualifying_count = 0
    total_buy_vol_1h = 0
    total_sell_vol_1h = 0

    liq_min_roi = float(cfg["liquid_min_net_roi"])
    liq_min_gp = int(cfg["liquid_min_net_gp"])
    swing_min_roi = float(cfg["swing_min_net_roi"])
    swing_min_gp = int(cfg["swing_min_net_gp"])
    gear_min_gross = float(cfg["gear_min_gross_roi"])
    cat_min_roi = float(cfg["category_min_net_roi"])
    cat_min_full_gp = int(cfg["category_min_full_limit_gp"])

    for iid, meta in mapping.items():
        sid = str(iid)
        name = meta["name"]
        limit = meta["limit"]
        highalch = meta["highalch"]
        if limit <= 0 or is_excluded_item(name):
            continue

        lat = latest_raw.get(sid)
        h1 = h1_raw.get(sid)
        if not isinstance(lat, dict) or not isinstance(h1, dict):
            continue

        ib = lat.get("high")
        is_px = lat.get("low")
        if ib is None or is_px is None:
            continue
        ib = int(ib)
        is_px = int(is_px)
        if is_px <= 0 or ib <= is_px:
            continue

        h1_buy_vol = int(h1.get("highPriceVolume") or 0)
        h1_sell_vol = int(h1.get("lowPriceVolume") or 0)
        h1_vol = h1_buy_vol + h1_sell_vol
        total_buy_vol_1h += h1_buy_vol
        total_sell_vol_1h += h1_sell_vol

        h1_avg_high = h1.get("avgHighPrice")
        h1_avg_low = h1.get("avgLowPrice")
        if h1_avg_high and h1_avg_low and float(h1_avg_low) > 0:
            dev = abs(ib - float(h1_avg_high)) / float(h1_avg_high)
            if dev > float(cfg["max_1h_avg_deviation"]):
                continue

        gross_roi = (ib - is_px) / max(1, is_px)
        if gross_roi > float(cfg["max_gross_roi_auto"]):
            continue

        high_t = int(lat.get("highTime") or 0)
        low_t = int(lat.get("lowTime") or 0)
        last_t = max(high_t, low_t)
        age_min = round((now_ts - last_t) / 60.0, 1) if last_t > 0 else 999.0

        flow = round(h1_buy_vol / max(1, h1_sell_vol), 2)
        flow_tag = "F_BUYING" if flow >= 1.35 else ("F_DUMPING" if flow <= 0.70 else "F_BALANCED")

        spread = ib - is_px
        buy_target = int(round(is_px + spread * 0.10))
        sell_target = int(round(ib - spread * 0.10))
        if sell_target <= buy_target:
            continue

        tax = rs3_tax(iid, sell_target)
        net_per_item = sell_target - tax - buy_target
        if net_per_item <= 0:
            continue
        net_roi = net_per_item / max(1, buy_target)
        full_limit_net_gp = net_per_item * limit

        thinner = min(h1_buy_vol, h1_sell_vol)
        vol_cap = max(1, int(math.floor(thinner * 0.15))) if thinner > 0 else 1
        qty = min(limit, vol_cap)
        capital_gp = buy_target * qty
        est_net_gp = net_per_item * qty

        est_fill_h = round(min(12.0, max(0.5, qty / max(1.0, thinner * 0.25))), 1)
        gp_per_hr = int(round(est_net_gp / max(0.5, est_fill_h)))

        category = classify_category(name, limit, highalch)
        is_gear = category == "PVM_GEAR" and (ib >= 5_000_000 or limit <= 10)
        is_swing = (est_fill_h >= 4.0) or (category in {"POUCHES_SCROLLS", "PVM_GEAR"})

        band_entry = band_7d.get(sid)
        med_7d = float(band_entry.get("median_7d") or 0.0) if isinstance(band_entry, dict) else 0.0
        is_rebound = False
        if med_7d > 0 and is_px <= med_7d * 0.85:
            rebound_sell = int(round(med_7d * 0.90))
            r_tax = rs3_tax(iid, rebound_sell)
            r_net_item = rebound_sell - r_tax - is_px
            r_roi = r_net_item / max(1, is_px)
            if r_roi >= 0.08 and (r_net_item * limit) >= 500_000:
                is_rebound = True
                floor_dumps_count += 1
                buy_target = is_px
                sell_target = rebound_sell
                net_per_item = r_net_item
                net_roi = r_roi
                full_limit_net_gp = net_per_item * limit
                qty = min(limit, max(1, int(capital_gp // max(1, buy_target))))
                est_net_gp = net_per_item * qty

        if highalch > 0 and ib <= int(cfg["alch_max_buy_price"]) and h1_vol >= int(cfg["alch_min_1h_vol"]):
            gp_per_alch = highalch - alch_overhead - ib
            full_alch_limit_gp = gp_per_alch * limit
            if gp_per_alch >= int(cfg["alch_min_gp_per_alch"]) and full_alch_limit_gp >= int(cfg["min_alch_limit_gp"]):
                mk2_days = round(limit / max(1.0, float(cfg["alch_mk2_per_day"])), 1)
                alch_candidates.append({
                    "id": iid,
                    "name": name,
                    "f2p": "F2P" if not meta["members"] else "P2P",
                    "buy": ib,
                    "alch": highalch,
                    "limit": limit,
                    "qty": min(limit, max(1, int(60_000_000 // max(1, ib)))),
                    "gp_per_alch": gp_per_alch,
                    "full_limit_gp": full_alch_limit_gp,
                    "roi": round(gp_per_alch / max(1, ib), 4),
                    "h1_vol": h1_vol,
                    "low": is_px,
                    "mk2_days": mk2_days,
                    "age_min": age_min,
                })
                if gp_per_alch >= int(cfg["alch_alert_gp_per_alch"]) and h1_vol >= int(cfg["alch_alert_min_1h_vol"]):
                    alerts_log.append({
                        "ts": now_ts,
                        "time_utc": utc_str,
                        "type": "ALCH_SNIPER",
                        "item": name,
                        "f2p": "F2P" if not meta["members"] else "P2P",
                        "details": f"IB {ib:,} vs Alch {highalch:,} = +{gp_per_alch:,}/alch (0% tax) | Lim {limit:,} = +{full_alch_limit_gp:,} | {mk2_days}d Mk2",
                    })

        if h1_avg_high and float(h1_avg_high) > 0:
            drop_pct = (float(h1_avg_high) - is_px) / float(h1_avg_high)
            if drop_pct >= 0.45 and limit >= 500 and h1_vol >= 20:
                alerts_log.append({
                    "ts": now_ts,
                    "time_utc": utc_str,
                    "type": "FLASH_DUMP",
                    "item": name,
                    "f2p": "F2P" if not meta["members"] else "P2P",
                    "details": f"Dropped -{drop_pct*100:.1f}% vs 1h avg | IB {ib:,} | Low {is_px:,} | Lim {limit:,} = +{full_limit_net_gp:,}",
                })

        rec = {
            "id": iid,
            "name": name,
            "category": category,
            "f2p": not meta["members"],
            "limit": limit,
            "buy": buy_target,
            "sell": sell_target,
            "qty": qty,
            "capital_gp": qty * buy_target,
            "est_net_gp": net_per_item * qty,
            "full_limit_net_gp": full_limit_net_gp,
            "net_roi": round(net_roi, 4),
            "gross_roi": round(gross_roi, 4),
            "flow": flow,
            "flow_tag": flow_tag,
            "est_fill_h": est_fill_h,
            "gp_per_hr": gp_per_hr,
            "age_min": age_min,
            "is_gear": is_gear,
            "is_swing": is_swing,
            "is_rebound": is_rebound,
            "h1_vol": h1_vol,
        }

        if net_roi >= cat_min_roi and full_limit_net_gp >= cat_min_full_gp and age_min <= 120:
            category_buckets[category].append(rec)

        if is_gear and not monday_guard and gross_roi >= gear_min_gross and h1_vol >= int(cfg["min_hourly_trades_gear"]):
            candidates.append(rec)
        elif is_swing and net_roi >= swing_min_roi and (est_net_gp >= swing_min_gp or full_limit_net_gp >= swing_min_gp):
            swing_qualifying_count += 1
            candidates.append(rec)
        elif net_roi >= liq_min_roi and (est_net_gp >= liq_min_gp or full_limit_net_gp >= liq_min_gp):
            candidates.append(rec)

    gear_checks = sorted([c for c in candidates if c["is_gear"]], key=lambda x: x["full_limit_net_gp"], reverse=True)[:3]
    swing_picks = sorted([c for c in candidates if c["is_swing"] and not c["is_gear"]], key=lambda x: x["gp_per_hr"], reverse=True)[:3]
    featured_picks = sorted([c for c in candidates if not c["is_gear"]], key=lambda x: x["gp_per_hr"], reverse=True)[:5]

    alch_candidates.sort(key=lambda x: x["gp_per_alch"], reverse=True)
    top_alch = alch_candidates[:8]

    market_flow = round(total_buy_vol_1h / max(1, total_sell_vol_1h), 2)
    if floor_dumps_count >= 3 and 0.65 <= market_flow <= 1.45:
        window_signal = "🟢 GOOD TIME"
    elif swing_qualifying_count >= 1:
        window_signal = "🟡 SELECTIVE"
    else:
        window_signal = "🔴 HOLD OFF"

    # 3. Export latest_brief.csv & dashboard.csv
    brief_headers = [
        "Updated_UTC", "Section", "Item_Name", "Tags", "Buy_Target", "Sell_Target",
        "Qty", "Buy_Limit_4h", "Capital_GP", "Est_Net_GP", "Full_Limit_Net_GP",
        "Net_ROI", "GP_Per_Hr", "Age_Min", "Details",
    ]
    brief_rows: list[list[Any]] = []
    dash_headers = [
        "Updated_UTC", "Slot", "Tag", "Item_Name", "Bucket", "Buy_Target", "Sell_Target",
        "Qty", "Buy_Limit_4h", "Capital_GP", "Est_Net_GP", "Full_Limit_Net_GP",
        "Est_Net_ROI", "GP_Per_Hr", "Notes",
    ]
    dash_rows: list[list[Any]] = []

    total_cap = sum(c["capital_gp"] for c in featured_picks)
    total_est_gp = sum(c["est_net_gp"] for c in featured_picks)
    total_full_gp = sum(c["full_limit_net_gp"] for c in featured_picks)

    summary_detail = (
        f"8-12h Window: {window_signal} ({floor_dumps_count} floor dumps | {swing_qualifying_count} swings | flow {market_flow}x)"
    )
    brief_rows.append([
        utc_str, "SUMMARY", block_str, f"MondayGuard={'ON' if monday_guard else 'OFF'} | DXP={'RSS' if dxp_rss else 'CLEAR'}",
        "", "", "", "", total_cap, total_est_gp, total_full_gp, "", "", "", summary_detail,
    ])
    dash_rows.append([
        utc_str, "WINDOW", "8-12H SIGNAL", window_signal, "", "", "", "", "", total_cap, total_est_gp, total_full_gp, "", "", summary_detail,
    ])

    for idx, c in enumerate(featured_picks, 1):
        horizon = "12h" if c["is_swing"] else "4h"
        tag = f"{horizon} | {'REBOUND' if c['is_rebound'] else 'NEW'}{' | F2P' if c['f2p'] else ''}"
        details = f"Flow:{c['flow']}x ({c['flow_tag']}) | EstFill:{c['est_fill_h']}h"
        brief_rows.append([
            utc_str, f"TOP_{idx}", c["name"], tag, c["buy"], c["sell"],
            c["qty"], c["limit"], c["capital_gp"], c["est_net_gp"], c["full_limit_net_gp"],
            c["net_roi"], c["gp_per_hr"], c["age_min"], details,
        ])
        dash_rows.append([
            utc_str, f"SLOT {idx}", tag, c["name"], c["category"], c["buy"], c["sell"],
            c["qty"], c["limit"], c["capital_gp"], c["est_net_gp"], c["full_limit_net_gp"],
            c["net_roi"], c["gp_per_hr"], details,
        ])

    for c in top_alch:
        tag = f"ALCH_MK2{' | F2P' if c['f2p'] == 'F2P' else ''}"
        details = f"+{c['gp_per_alch']:,}/alch (0% tax, ovh {alch_overhead}) | {c['mk2_days']}d Mk2 | 1hVol {c['h1_vol']:,}"
        brief_rows.append([
            utc_str, "ALCH_SNIPER", c["name"], tag, c["buy"], c["alch"],
            c["qty"], c["limit"], c["buy"] * c["qty"], c["gp_per_alch"] * c["qty"], c["full_limit_gp"],
            c["roi"], "", c["age_min"], details,
        ])
        dash_rows.append([
            utc_str, "ALCH_SNIPER", tag, c["name"], "ALCH_PROFIT", c["buy"], c["alch"],
            c["qty"], c["limit"], c["buy"] * c["qty"], c["gp_per_alch"] * c["qty"], c["full_limit_gp"],
            c["roi"], "", details,
        ])

    for c in swing_picks:
        brief_rows.append([
            utc_str, "SWING", c["name"], "SWING_8_12H", c["buy"], c["sell"],
            c["qty"], c["limit"], c["capital_gp"], c["est_net_gp"], c["full_limit_net_gp"],
            c["net_roi"], c["gp_per_hr"], c["age_min"], f"Flow:{c['flow']}x",
        ])

    for c in gear_checks:
        brief_rows.append([
            utc_str, "CHECK_MARGIN", c["name"], "EXPENSIVE_GEAR", c["buy"], c["sell"],
            c["qty"], c["limit"], c["capital_gp"], c["est_net_gp"], c["full_limit_net_gp"],
            c["net_roi"], c["gp_per_hr"], c["age_min"], "Manual 1-item IB/IS check",
        ])
        dash_rows.append([
            utc_str, "CHECK", "[CHECK MARGIN]", c["name"], "EXPENSIVE_GEAR", c["buy"], c["sell"],
            c["qty"], c["limit"], c["capital_gp"], c["est_net_gp"], c["full_limit_net_gp"],
            c["net_roi"], c["gp_per_hr"], "Manual 1-item IB/IS check",
        ])

    write_csv(exports_dir / "latest_brief.csv", brief_headers, brief_rows)
    write_csv(exports_dir / "dashboard.csv", dash_headers, dash_rows)

    # 4. Export category_scanner.csv
    cat_headers = [
        "Updated_UTC", "Category", "Item_Name", "F2P", "Buy_Target", "Sell_Target",
        "Buy_Limit_4h", "Full_Limit_Net_GP", "Net_ROI", "GP_Per_Hr", "Age_Min", "1h_Vol",
    ]
    cat_rows: list[list[Any]] = []
    for cat_name in ["POUCHES_SCROLLS", "POTIONS_HERB", "RUNES_AMMO", "SKILLING_ARCH_INV", "PVM_GEAR"]:
        items = sorted(category_buckets.get(cat_name, []), key=lambda x: x["full_limit_net_gp"], reverse=True)[:5]
        for it in items:
            cat_rows.append([
                utc_str, cat_name, it["name"], "F2P" if it["f2p"] else "P2P",
                it["buy"], it["sell"], it["limit"], it["full_limit_net_gp"],
                it["net_roi"], it["gp_per_hr"], it["age_min"], it["h1_vol"],
            ])
    write_csv(exports_dir / "category_scanner.csv", cat_headers, cat_rows)

    # 5. Potion Decant (3->4 dose) Arbitrage Scanner
    decant_rows: list[list[Any]] = []
    for lower_name, iid3 in name_to_id.items():
        if not lower_name.endswith("(3)"):
            continue
        base = lower_name[:-3].strip()
        iid4 = name_to_id.get(f"{base} (4)")
        if not iid4:
            continue
        lim3 = mapping[iid3]["limit"]
        if lim3 <= 0:
            continue
        lat3 = latest_raw.get(str(iid3)) or {}
        lat4 = latest_raw.get(str(iid4)) or {}
        ib3 = lat3.get("high")
        is4 = lat4.get("low")
        if not ib3 or not is4:
            continue
        ib3 = int(ib3)
        is4 = int(is4)
        cost_4_doses = ib3 * 4
        rev_3_pots = is4 * 3
        tax_3_pots = rs3_tax(iid4, is4) * 3
        net_per_4d_bundle = rev_3_pots - tax_3_pots - cost_4_doses
        if net_per_4d_bundle > 0:
            bundles_per_limit = max(1, lim3 // 4)
            full_limit_gp = net_per_4d_bundle * bundles_per_limit
            roi = net_per_4d_bundle / max(1, cost_4_doses)
            decant_rows.append([
                utc_str, f"{mapping[iid3]['name']} -> (4)", ib3, is4, lim3,
                net_per_4d_bundle, full_limit_gp, round(roi, 4),
            ])
    decant_rows.sort(key=lambda r: r[6], reverse=True)
    write_csv(
        exports_dir / "decant_arb.csv",
        ["Updated_UTC", "Potion", "Buy_3Dose_IB", "Sell_4Dose_IS", "Limit_3Dose_4h", "Net_Per_4D_Bundle", "Full_Limit_Net_GP", "Net_ROI"],
        decant_rows[:25],
    )

    # 6. Deduplicated alerts_log.csv
    seen_alerts: set[tuple[str, str, str]] = set()
    dedup_alerts: list[dict[str, Any]] = []
    for a in sorted(alerts_log, key=lambda x: int(x.get("ts") or 0), reverse=True):
        key = (str(a.get("time_utc", "")), str(a.get("type", "")), str(a.get("item", "")))
        if key in seen_alerts:
            continue
        seen_alerts.add(key)
        dedup_alerts.append(a)
        if len(dedup_alerts) >= 200:
            break
    save_json(data_dir / "alerts_log.json", dedup_alerts)
    write_csv(
        exports_dir / "alerts_log.csv",
        ["TS", "Time_UTC", "Alert_Type", "Item_Name", "F2P", "Details"],
        [[a.get("ts", 0), a.get("time_utc", ""), a.get("type", ""), a.get("item", ""), a.get("f2p", "P2P"), a.get("details", "")] for a in dedup_alerts],
    )

    # 7. Seed shadow trades
    shadow_target = int(cfg["shadow_trades_per_hour"])
    existing_ids = {int(t["item_id"]) for t in still_open if isinstance(t, dict) and "item_id" in t}
    seeded = 0
    for c in sorted(candidates, key=lambda x: x["gp_per_hr"], reverse=True):
        if seeded >= shadow_target:
            break
        if c["id"] in existing_ids:
            continue
        if c["is_rebound"] and seeded >= int(cfg["band_dip_max_shadow_per_hour"]):
            continue
        still_open.append({
            "item_id": c["id"],
            "name": c["name"],
            "bucket": c["category"],
            "trade_type": "REBOUND" if c["is_rebound"] else "SPREAD",
            "buy_target": c["buy"],
            "sell_target": c["sell"],
            "qty": c["qty"],
            "horizon_h": 12.0 if c["is_swing"] else 4.0,
            "opened_ts": now_ts,
            "state": "OPEN",
        })
        existing_ids.add(c["id"])
        seeded += 1
    save_json(data_dir / "open_trades.json", still_open[-400:])

    # 8. Urgent-only Discord alerts
    webhook = str(cfg.get("discord_webhook_url") or "").strip()
    if webhook and not cfg.get("mute_4h_discord_brief", True):
        lines = [f"**RS3 GE Brief ({utc_str})** — {window_signal}"]
        for c in featured_picks[:3]:
            lines.append(f"• {c['name']}: Buy {c['buy']:,} / Sell {c['sell']:,} | Lim {c['limit']:,} = **+{c['full_limit_net_gp']:,}** ({c['gp_per_hr']:,}/hr)")
        send_discord(webhook, "\n".join(lines))


if __name__ == "__main__":
    main()
