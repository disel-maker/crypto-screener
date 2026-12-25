#!/usr/bin/env python3
"""
Squeeze Regime Scorecard — background scraper.
Логика идентична index.html v7.5 + Telegram + config.json.
"""

import json
import math
import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path

import requests

ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = ROOT / "data"
DATA_DIR.mkdir(exist_ok=True)
F_CONFIG   = ROOT / "config.json"
F_LATEST   = DATA_DIR / "latest.json"
F_PUMPMEM  = DATA_DIR / "pumpmemory.json"
F_HISTORY  = DATA_DIR / "history.json"
F_PROBHIST = DATA_DIR / "probhist.json"
F_MARKETS  = DATA_DIR / "markets_cache.json"
F_TELEGRAM = DATA_DIR / "telegram_state.json"

HL_URL = "https://api.hyperliquid.xyz/info"
BN_FAPI = "https://fapi.binance.com/fapi/v1"
CG_BASE = "https://api.coingecko.com/api/v3"

NOW_MS = int(time.time() * 1000)
NOW_S = NOW_MS // 1000

BN_HEADERS = {
    "User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0 Safari/537.36",
    "Accept": "application/json",
}

BN_TIMEOUT = 15
BN_PROXY = os.environ.get("PROXY_URL", "").strip() or None
BN_PROXIES = {"http": BN_PROXY, "https": BN_PROXY} if BN_PROXY else None


def load_json(path, default):
    if not path.exists():
        return default
    try:
        with path.open("r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return default


def save_json(path, data):
    tmp = path.with_suffix(path.suffix + ".tmp")
    with tmp.open("w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, separators=(",", ":"))
    tmp.replace(path)


CFG = load_json(F_CONFIG, {})
PUMP_THRESHOLD     = float(CFG.get("pumpThreshold", 0.40))
MIN_OI             = float(CFG.get("minOi", 1_000_000))
MIN_VOL            = float(CFG.get("minVol", 2_000_000))
PUMP_MEMORY_DAYS   = int(CFG.get("pumpMemoryDays", 7))
HISTORY_HOURS      = int(CFG.get("historyHours", 168))
PROB_HIST_CAP      = int(CFG.get("probHistCap", 300))
MARKETS_TTL        = int(CFG.get("marketsTtlSec", 3600))
FUND_NEG_THRESHOLD = float(CFG.get("fundNegThreshold", -0.0001))
FUND_WINDOW_BEFORE_PUMP = int(CFG.get("fundWindowBeforePump", 172800))
PROB_CHANGE_THRESHOLD = float(CFG.get("probChangeThreshold", 3))
TELEGRAM_CFG = CFG.get("telegram", {})
TG_ENABLED = bool(TELEGRAM_CFG.get("enabled", False))
TG_MIN_FRESH = float(TELEGRAM_CFG.get("minProbFresh", 90))
TG_MIN_AGED  = float(TELEGRAM_CFG.get("minProbAged", 90))
TG_COOLDOWN_H = float(TELEGRAM_CFG.get("cooldownHours", 12))
TG_ONLY_NEW  = bool(TELEGRAM_CFG.get("onlyNewSignals", True))


def tg_send(text):
    if not TG_ENABLED:
        return
    token = os.environ.get("TELEGRAM_BOT_TOKEN")
    chat_id = os.environ.get("TELEGRAM_CHAT_ID")
    if not token or not chat_id:
        print("TG: no token/chat_id in env", file=sys.stderr)
        return
    try:
        r = requests.post(
            f"https://api.telegram.org/bot{token}/sendMessage",
            json={"chat_id": chat_id, "text": text,
                  "parse_mode": "HTML", "disable_web_page_preview": True},
            timeout=15,
        )
        if not r.ok:
            print(f"TG send failed: {r.status_code} {r.text[:200]}", file=sys.stderr)
    except Exception as e:
        print(f"TG send error: {e}", file=sys.stderr)


def tg_process_signals(rows, tg_state):
    if not TG_ENABLED:
        return tg_state
    sent = []
    for r in rows:
        status = r.get("displayStatus")
        prob = r.get("displayProb")
        if status not in ("fresh", "aged") or prob is None:
            continue
        min_prob = TG_MIN_FRESH if status == "fresh" else TG_MIN_AGED
        if prob < min_prob:
            continue
        key = f"{r['exchange']}:{r['symbolRaw']}"
        last = tg_state.get(key, {})
        last_ts = last.get("ts", 0)
        last_prob = last.get("prob", None)
        if NOW_MS - last_ts < TG_COOLDOWN_H * 3600 * 1000:
            continue
        if TG_ONLY_NEW and last_prob is not None and prob - last_prob < 5:
            continue
        signals = r.get("displaySignals", [])
        flags_str = ", ".join(s["key"] for s in signals[:5]) or "—"
        icon = "🔥" if status == "fresh" else "🕐"
        lines = [
            f"{icon} <b>{r['coin']}</b> ({r['exchange']}) — <b>{prob:.0f}%</b>",
            f"24ч: {(r.get('change24') or 0)*100:+.1f}%  ·  OI/MC: {r.get('oiMc') or 0:.2f}",
            f"Funding: {(r.get('funding') or 0)*100:+.4f}%  ·  Float: {(r.get('floatPct') or 0)*100:.1f}%",
            f"Флаги: {flags_str}",
        ]
        if status == "aged":
            ap = r.get("agedPump") or {}
            peak = (ap.get("peakChange24") or 0) * 100
            hours = ap.get("hoursSincePeak") or 0
            lines.append(f"Пик: +{peak:.0f}% ({hours:.0f}ч назад)")
        sent.append("\n".join(lines))
        tg_state[key] = {"ts": NOW_MS, "prob": prob}
    if sent:
        for msg in sent[:5]:
            tg_send(msg)
            time.sleep(0.5)
    return tg_state


def fetch_hyperliquid():
    r = requests.post(HL_URL, json={"type": "metaAndAssetCtxs"}, timeout=30)
    r.raise_for_status()
    data = r.json()
    meta, ctxs = data[0], data[1]
    out = []
    for i, u in enumerate(meta.get("universe", [])):
        c = ctxs[i] if i < len(ctxs) else None
        if not c or u.get("isDelisted"):
            continue
        try:
            mark_px = float(c.get("markPx", 0))
        except (TypeError, ValueError):
            continue
        if mark_px <= 0:
            continue
        try:
            prev_day = float(c.get("prevDayPx", 0))
        except (TypeError, ValueError):
            prev_day = 0
        out.append({
            "exchange": "HL", "coin": u["name"], "symbolRaw": u["name"],
            "oiUsd": float(c.get("openInterest", 0) or 0),
            "funding": float(c.get("funding", 0) or 0),
            "markPx": mark_px,
            "vol24h": float(c.get("dayNtlVlm", 0) or 0),
            "prevDayPx": prev_day if prev_day > 0 else None,
        })
    return out


def _bn_get(path, params=None, retries=1):
    """Get JSON from Binance Futures API via proxy (if PROXY_URL set)."""
    for attempt in range(retries + 1):
        try:
            r = requests.get(
                f"{BN_FAPI}{path}",
                params=params or {},
                timeout=BN_TIMEOUT,
                headers=BN_HEADERS,
                proxies=BN_PROXIES,
            )
            if r.status_code == 451:
                print(f"BN {path}: HTTP 451 (geo block) — proxy required", file=sys.stderr)
                return None
            if r.status_code == 418:
                print(f"BN {path}: IP ban (418)", file=sys.stderr)
                return None
            if r.status_code == 429:
                print(f"BN {path}: rate limit (429)", file=sys.stderr)
                if attempt < retries:
                    time.sleep(2)
                    continue
                return None
            if not r.ok:
                print(f"BN {path}: HTTP {r.status_code} — {r.text[:200]}", file=sys.stderr)
                return None
            try:
                return r.json()
            except Exception:
                print(f"BN {path}: not JSON — {r.text[:200]}", file=sys.stderr)
                return None
        except requests.exceptions.Timeout:
            print(f"BN {path}: timeout ({BN_TIMEOUT}s)", file=sys.stderr)
        except Exception as e:
            print(f"BN {path}: exc {e}", file=sys.stderr)
        if attempt < retries:
            time.sleep(1)
    return None


def _fetch_oi(item):
    sym = item["symbolRaw"]
    j = _bn_get("/openInterest", params={"symbol": sym}, retries=0)
    if isinstance(j, dict):
        try:
            oi = float(j.get("openInterest", 0) or 0)
            if oi > 0:
                item["oiUsd"] = oi * item["markPx"]
        except (TypeError, ValueError):
            pass
    return item


def fetch_binance(threshold, min_vol, pump_memory):
    if not BN_PROXIES:
        print("BN: PROXY_URL not set — skipping Binance", file=sys.stderr)
        return []

    tickers_raw = _bn_get("/ticker/24hr")
    funding_raw = _bn_get("/premiumIndex")

    if not isinstance(tickers_raw, list):
        print(f"BN tickers: unexpected type {type(tickers_raw).__name__}", file=sys.stderr)
        return []
    if not isinstance(funding_raw, list):
        print(f"BN funding: unexpected type {type(funding_raw).__name__}", file=sys.stderr)
        funding_raw = []

    fmap = {}
    for f in funding_raw:
        if isinstance(f, dict) and isinstance(f.get("symbol"), str):
            try:
                fmap[f["symbol"]] = float(f.get("lastFundingRate", 0) or 0)
            except (TypeError, ValueError):
                pass

    candidates = []
    for t in tickers_raw:
        if not isinstance(t, dict):
            continue
        sym = t.get("symbol")
        if not isinstance(sym, str) or not sym.endswith("USDT"):
            continue
        try:
            change = float(t.get("priceChangePercent", 0) or 0) / 100.0
            vol = float(t.get("quoteVolume", 0) or 0)
            mark_px = float(t.get("lastPrice", 0) or 0)
        except (TypeError, ValueError):
            continue
        if mark_px <= 0:
            continue
        is_pump = change >= threshold
        key = f"BN:{sym}"
        has_mem = key in pump_memory
        if not is_pump and vol < min_vol and not has_mem:
            continue
        candidates.append({
            "exchange": "BN", "coin": sym[:-4], "symbolRaw": sym,
            "markPx": mark_px, "funding": fmap.get(sym),
            "vol24h": vol, "change24": change,
        })

    if not candidates:
        return []

    # параллельно OI-запросы
    max_workers = min(12, len(candidates))
    with ThreadPoolExecutor(max_workers=max_workers) as ex:
        futures = [ex.submit(_fetch_oi, a) for a in candidates]
        for _ in as_completed(futures):
            pass

    return [a for a in candidates if a.get("oiUsd")]


_cg_list_cache = None


def get_coin_list():
    global _cg_list_cache
    if _cg_list_cache is not None:
        return _cg_list_cache
    r = requests.get(f"{CG_BASE}/coins/list", timeout=30)
    r.raise_for_status()
    _cg_list_cache = r.json()
    return _cg_list_cache


def build_symbol_map(coin_list):
    m = {}
    for c in coin_list:
        if not isinstance(c, dict):
            continue
        s = (c.get("symbol") or "").lower()
        if not s:
            continue
        cid = c.get("id")
        if not cid:
            continue
        if s not in m or len(cid) < len(m[s]):
            m[s] = cid
    return m


def lookup_id(sym_map, sym):
    s = sym.lower()
    if s in sym_map:
        return sym_map[s]
    for prefix in ("k", "1000", "1m"):
        if s.startswith(prefix):
            if s[len(prefix):] in sym_map:
                return sym_map[s[len(prefix):]]
    return None


def fetch_markets_cached(ids, markets_cache):
    now = int(time.time())
    out = {}
    to_fetch = []
    for cid in ids:
        c = markets_cache.get(cid)
        if c and now - c.get("ts", 0) < MARKETS_TTL:
            out[cid] = c.get("data")
        else:
            to_fetch.append(cid)
    if not to_fetch:
        return out
    B = 200
    for i in range(0, len(to_fetch), B):
        batch = to_fetch[i:i + B]
        try:
            r = requests.get(
                f"{CG_BASE}/coins/markets",
                params={"vs_currency": "usd", "ids": ",".join(batch), "per_page": 250},
                timeout=30,
            )
            if r.status_code == 429:
                time.sleep(2)
                r = requests.get(
                    f"{CG_BASE}/coins/markets",
                    params={"vs_currency": "usd", "ids": ",".join(batch), "per_page": 250},
                    timeout=30,
                )
            if not r.ok:
                continue
            rows = r.json()
            if isinstance(rows, list):
                for row in rows:
                    if not isinstance(row, dict):
                        continue
                    cid = row.get("id")
                    if cid:
                        markets_cache[cid] = {"ts": now, "data": row}
                        out[cid] = row
        except Exception as e:
            print(f"CG batch error: {e}", file=sys.stderr)
        if i + B < len(to_fetch):
            time.sleep(0.3)
    return out


def base_scores(a, m):
    oi_mc = None
    float_pct = None
    if m and m.get("market_cap"):
        oi_mc = a["oiUsd"] / m["market_cap"]
    if m and m.get("max_supply") and m.get("circulating_supply") is not None:
        float_pct = m["circulating_supply"] / m["max_supply"]
    return {"oiMc": oi_mc, "floatPct": float_pct}


def reversal_prob(a, base, change24, threshold, history):
    signals = []
    s = 15
    if base.get("oiMc") is not None and base["oiMc"] > 1.0:
        s += 10
        signals.append({"key": "OI_MC>1", "cls": "warn", "desc": "OI/MC > 1.0"})
    is_pump = change24 is not None and change24 >= threshold
    if not is_pump:
        return {"prob": None, "signals": signals, "isPumping": False, "maxG": change24 or 0}
    if a.get("funding") is not None and math.isfinite(a["funding"]) and a["funding"] >= 0 and change24 >= 0.30:
        s += 15
        signals.append({"key": "FUND_NORM", "cls": "warn", "desc": "funding ≥ 0 после роста"})
    key = f"{a['exchange']}:{a['symbolRaw']}"
    hist = history.get(key, [])
    if len(hist) >= 2:
        last1h  = [h for h in hist if NOW_MS - h["ts"] < 3600 * 1000]
        last24h = [h for h in hist if NOW_MS - h["ts"] < 24 * 3600 * 1000]
        if last1h and any(h.get("funding", 0) < FUND_NEG_THRESHOLD for h in last1h) and a["funding"] >= 0:
            s += 30
            signals.append({"key": "FUND_FLIP", "cls": "danger", "desc": "funding: − → ≥0"})
        if len(last24h) >= 3:
            peak_oi = max(h["oiUsd"] for h in last24h)
            if peak_oi > 0 and a["oiUsd"] < peak_oi * 0.90 and change24 > 0.05:
                s += 25
                d = round((peak_oi - a["oiUsd"]) / peak_oi * 100)
                signals.append({"key": "OI_DIV", "cls": "danger", "desc": f"OI −{d}% от 24ч-пика"})
        if len(last24h) >= 3:
            pv = max(h["vol24h"] for h in last24h)
            if pv > 0 and a["vol24h"] / pv < 0.5:
                s += 20
                r = round(a["vol24h"] / pv * 100)
                signals.append({"key": "VOL_COLL", "cls": "danger", "desc": f"объём {r}% от пика"})
    return {"prob": min(100, s), "signals": signals, "isPumping": True, "maxG": change24}


def aged_reversal_prob(row, mem, history, threshold):
    signals = []
    s = 25
    hist = history.get(f"{row['exchange']}:{row['symbolRaw']}", [])
    last48h = [h for h in hist if NOW_MS - h["ts"] < 48 * 3600 * 1000]
    if mem.get("peakOi", 0) > 0 and len(last48h) >= 2:
        peak_oi_hist = max([h["oiUsd"] for h in last48h] + [mem["peakOi"]])
        oi_drop = (peak_oi_hist - row["oiUsd"]) / peak_oi_hist if peak_oi_hist else 0
        price_hold = mem.get("peakPrice", 0) > 0 and abs(row["markPx"] - mem["peakPrice"]) / mem["peakPrice"] < 0.15
        if oi_drop > 0.15 and price_hold:
            s += 25
            signals.append({"key": "OI_FLUSH", "cls": "danger",
                            "desc": f"OI −{round(oi_drop*100)}% от пика, цена держится"})
    if row.get("funding") is not None and math.isfinite(row["funding"]) and row["funding"] >= 0:
        had_neg = False
        if mem.get("minFunding") is not None and mem["minFunding"] < FUND_NEG_THRESHOLD:
            had_neg = True
        if not had_neg and mem.get("peakFunding") is not None and mem["peakFunding"] < FUND_NEG_THRESHOLD:
            had_neg = True
        if not had_neg and hist:
            first_ts = mem.get("firstPumpTs") or mem.get("peakTs")
            if first_ts:
                windowed = [h for h in hist if first_ts - FUND_WINDOW_BEFORE_PUMP <= h["ts"] <= NOW_MS]
                if any(h.get("funding", 0) < FUND_NEG_THRESHOLD for h in windowed):
                    had_neg = True
        if had_neg:
            s += 20
            signals.append({"key": "FUND_RESET", "cls": "danger",
                            "desc": f"funding: было − → сейчас {row['funding']*100:.4f}%"})
    if mem.get("peakChange24", 0) > 0 and row.get("change24") is not None and row["change24"] < mem["peakChange24"]:
        drawdown = (mem["peakChange24"] - row["change24"]) / mem["peakChange24"]
        if drawdown > 0.5:
            s += 20
            signals.append({"key": "PRICE_ROLLBACK", "cls": "danger",
                            "desc": f"рост {row['change24']*100:.0f}% против пика {mem['peakChange24']*100:.0f}%"})
        elif drawdown > 0.3:
            s += 10
            signals.append({"key": "PRICE_ROLLBACK", "cls": "warn",
                            "desc": f"откат {drawdown*100:.0f}% от пикового роста"})
    if mem.get("peakPrice", 0) > 0:
        after_peak = [h for h in hist if h["ts"] > mem["peakTs"] and h.get("markPx", 0) > 0]
        if after_peak and max(h["markPx"] for h in after_peak) < mem["peakPrice"] * 0.98:
            s += 15
            signals.append({"key": "NO_NEW_HIGH", "cls": "warn",
                            "desc": "нет новых максимумов после пика"})
    if mem.get("peakOi", 0) > 0 and mem["peakOi"] > row["oiUsd"] * 1.02:
        oi_change = (row["oiUsd"] - mem["peakOi"]) / mem["peakOi"]
        if -0.15 < oi_change < 0:
            s += 10
            signals.append({"key": "OI_DECLINE", "cls": "warn",
                            "desc": f"OI −{round(-oi_change*100)}% от пика"})
    if mem.get("peakVol24h", 0) > 0 and row["vol24h"] / mem["peakVol24h"] < 0.4:
        s += 20
        ratio = round(row["vol24h"] / mem["peakVol24h"] * 100)
        signals.append({"key": "VOL_FADE_7D", "cls": "danger",
                        "desc": f"объём {ratio}% от пика"})
    if row.get("oiMc") is not None and row["oiMc"] > 1.0:
        s += 10
        signals.append({"key": "OI_MC>1", "cls": "warn", "desc": "OI/MC > 1.0"})
    return {"prob": min(100, s), "signals": signals}


def detect_aged_pumps(rows, pump_memory, history, threshold, mem_days):
    ttl_ms = mem_days * 24 * 3600 * 1000
    for key in list(pump_memory.keys()):
        if NOW_MS - pump_memory[key].get("peakTs", 0) > ttl_ms:
            del pump_memory[key]
    for r in rows:
        key = f"{r['exchange']}:{r['symbolRaw']}"
        pump = r.get("pump")
        is_pumping = bool(pump and pump.get("isPumping"))
        if is_pumping:
            funding_now = r.get("funding")
            existing = pump_memory.get(key)
            new_min = existing.get("minFunding") if existing else None
            if funding_now is not None and math.isfinite(funding_now):
                if new_min is None or funding_now < new_min:
                    new_min = funding_now
            should_update = (not existing
                             or r["change24"] > existing.get("peakChange24", 0)
                             or NOW_MS - existing.get("peakTs", 0) > 24 * 3600 * 1000)
            if not existing:
                pump_memory[key] = {
                    "firstPumpTs": NOW_MS, "peakTs": NOW_MS,
                    "peakChange24": r["change24"], "peakPrice": r["markPx"],
                    "peakOi": r["oiUsd"], "peakFunding": r.get("funding"),
                    "minFunding": new_min, "peakVol24h": r["vol24h"],
                }
            else:
                if not existing.get("firstPumpTs"):
                    existing["firstPumpTs"] = existing.get("peakTs") or NOW_MS
                if should_update:
                    existing["peakTs"] = NOW_MS
                    existing["peakChange24"] = r["change24"]
                    existing["peakPrice"] = r["markPx"]
                    existing["peakOi"] = r["oiUsd"]
                    existing["peakFunding"] = r.get("funding")
                    existing["peakVol24h"] = r["vol24h"]
                if new_min is not None and (existing.get("minFunding") is None or new_min < existing["minFunding"]):
                    existing["minFunding"] = new_min
        if not is_pumping and key in pump_memory:
            f = r.get("funding")
            if f is not None and math.isfinite(f):
                ex = pump_memory[key]
                if ex.get("minFunding") is None or f < ex["minFunding"]:
                    ex["minFunding"] = f
        mem = pump_memory.get(key)
        has_mem = mem and NOW_MS - mem.get("peakTs", 0) < ttl_ms
        if is_pumping:
            r["displayStatus"] = "fresh"
            r["displayProb"] = pump["prob"]
            r["displaySignals"] = pump["signals"]
            r["agedPump"] = ({"active": True, "isAged": False, "peakTs": mem["peakTs"],
                              "peakChange24": mem["peakChange24"],
                              "hoursSincePeak": (NOW_MS - mem["peakTs"]) / 3600000}
                             if has_mem else {"active": False})
        elif has_mem:
            aged = aged_reversal_prob(r, mem, history, threshold)
            r["displayStatus"] = "aged"
            r["displayProb"] = aged["prob"]
            r["displaySignals"] = aged["signals"]
            r["agedPump"] = {
                "active": True, "isAged": True, "peakTs": mem["peakTs"],
                "peakChange24": mem["peakChange24"],
                "peakPrice": mem.get("peakPrice"), "peakOi": mem.get("peakOi"),
                "peakVol24h": mem.get("peakVol24h"), "minFunding": mem.get("minFunding"),
                "firstPumpTs": mem.get("firstPumpTs"),
                "hoursSincePeak": (NOW_MS - mem["peakTs"]) / 3600000,
                "prob": aged["prob"], "signals": aged["signals"],
            }
        else:
            r["displayStatus"] = "none"
            r["displayProb"] = None
            r["displaySignals"] = []
            r["agedPump"] = {"active": False}


def record_history(a, history):
    key = f"{a['exchange']}:{a['symbolRaw']}"
    arr = history.setdefault(key, [])
    last = arr[-1] if arr else None
    if not last or NOW_MS - last["ts"] >= 3600 * 1000:
        arr.append({"ts": NOW_MS, "oiUsd": a["oiUsd"],
                    "funding": a.get("funding"), "vol24h": a["vol24h"], "markPx": a["markPx"]})
        while len(arr) > HISTORY_HOURS:
            arr.pop(0)


def record_prob_history(r, prob_history):
    if r.get("displayProb") is None:
        return
    key = f"{r['exchange']}:{r['symbolRaw']}"
    arr = prob_history.setdefault(key, [])
    last = arr[-1] if arr else None
    prob = round(r["displayProb"])
    last_prob = last["prob"] if last else None
    hour_due = (not last) or (NOW_MS - last["ts"] >= 3600 * 1000)
    prob_sig = (last_prob is None) or (abs(prob - last_prob) >= PROB_CHANGE_THRESHOLD)
    if hour_due or prob_sig:
        arr.append({"ts": NOW_MS, "prob": prob, "status": r["displayStatus"]})
        cutoff = NOW_MS - 7 * 24 * 3600 * 1000
        arr[:] = [p for p in arr if p["ts"] >= cutoff]
        while len(arr) > PROB_HIST_CAP:
            arr.pop(0)


def prune_old_history(history, prob_history):
    cutoff_ms = NOW_MS - HISTORY_HOURS * 3600 * 1000
    for key in list(history.keys()):
        history[key] = [p for p in history[key] if p["ts"] >= cutoff_ms]
        if not history[key]:
            del history[key]
    cutoff7 = NOW_MS - 7 * 24 * 3600 * 1000
    for key in list(prob_history.keys()):
        prob_history[key] = [p for p in prob_history[key] if p["ts"] >= cutoff7]
        if not prob_history[key]:
            del prob_history[key]


def prune_markets_cache(markets_cache):
    cutoff_s = NOW_S - 24 * 3600
    for cid in list(markets_cache.keys()):
        if markets_cache[cid].get("ts", 0) < cutoff_s:
            del markets_cache[cid]


def main():
    print(f"[{datetime.now(timezone.utc).isoformat()}] scraper start")
    print(f"BN proxy: {'set' if BN_PROXIES else 'NOT SET'}")
    pump_memory = load_json(F_PUMPMEM, {})
    history     = load_json(F_HISTORY, {})
    prob_hist   = load_json(F_PROBHIST, {})
    markets_c   = load_json(F_MARKETS, {})
    tg_state    = load_json(F_TELEGRAM, {})
    error_msg = None
    hl, bn = [], []
    try:
        hl = fetch_hyperliquid()
    except Exception as e:
        error_msg = f"HL: {e}"
        print(error_msg, file=sys.stderr)
    try:
        bn = fetch_binance(PUMP_THRESHOLD, MIN_VOL, pump_memory)
    except Exception as e:
        error_msg = (error_msg + "; " if error_msg else "") + f"BN: {e}"
        print(error_msg, file=sys.stderr)
    all_assets = hl + bn
    if not all_assets:
        latest = {"ts": NOW_MS, "error": error_msg or "no assets", "rows": [], "stats": {}}
        save_json(F_LATEST, latest)
        sys.exit(0)
    filtered = []
    for a in all_assets:
        ch = a.get("change24")
        if ch is None and a.get("prevDayPx"):
            ch = (a["markPx"] - a["prevDayPx"]) / a["prevDayPx"]
        a["change24"] = ch
        key = f"{a['exchange']}:{a['symbolRaw']}"
        if ch is not None and ch >= PUMP_THRESHOLD:
            filtered.append(a)
            continue
        mem = pump_memory.get(key)
        if mem and NOW_MS - mem.get("peakTs", 0) < PUMP_MEMORY_DAYS * 24 * 3600 * 1000:
            filtered.append(a)
            continue
        if a.get("oiUsd", 0) >= MIN_OI and a.get("vol24h", 0) >= MIN_VOL:
            filtered.append(a)
    try:
        sym_map = build_symbol_map(get_coin_list())
    except Exception as e:
        print(f"CG list failed: {e}", file=sys.stderr)
        sym_map = {}
    ids = {lookup_id(sym_map, a["coin"]) for a in filtered} - {None}
    markets = fetch_markets_cached(list(ids), markets_c) if ids else {}
    prune_markets_cache(markets_c)
    save_json(F_MARKETS, markets_c)
    rows = []
    for a in filtered:
        cid = lookup_id(sym_map, a["coin"])
        m = markets.get(cid) if cid else None
        base = base_scores(a, m)
        pump = reversal_prob(a, base, a["change24"], PUMP_THRESHOLD, history)
        record_history(a, history)
        rows.append({**a, **base, "pump": pump})
    detect_aged_pumps(rows, pump_memory, history, PUMP_THRESHOLD, PUMP_MEMORY_DAYS)
    for r in rows:
        record_prob_history(r, prob_hist)
    prune_old_history(history, prob_hist)
    save_json(F_HISTORY, history)
    save_json(F_PROBHIST, prob_hist)
    save_json(F_PUMPMEM, pump_memory)
    tg_state = tg_process_signals(rows, tg_state)
    save_json(F_TELEGRAM, tg_state)
    fresh = sum(1 for r in rows if r["displayStatus"] == "fresh")
    aged  = sum(1 for r in rows if r["displayStatus"] == "aged")
    latest = {
        "ts": NOW_MS, "threshold": PUMP_THRESHOLD, "error": error_msg,
        "stats": {"total": len(rows), "fresh": fresh, "aged": aged},
        "rows": rows,
    }
    save_json(F_LATEST, latest)
    print(f"done: rows={len(rows)} fresh={fresh} aged={aged} error={error_msg}")


if __name__ == "__main__":
    main()
