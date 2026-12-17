import time
import json
import os
import sqlite3
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
import requests

IST = ZoneInfo("Asia/Kolkata")
DHAN_BASE = "https://api.dhan.co/v2"


def load_config(path: str = "config.json") -> dict:
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)



def _safe_post(url, *args, **kwargs):
    kwargs.setdefault("timeout", 15)
    for attempt in range(5):
        time.sleep(1.15)
        r = requests.post(url, *args, **kwargs)
        if r.status_code != 429:
            return r
        time.sleep(2.5 * (attempt + 1))
    return r

def get_headers(cfg: dict) -> dict:
    return {
        "access-token": cfg["dhan_access_token"],
        "client-id": str(cfg["dhan_client_id"]),
        "Content-Type": "application/json",
    }


def init_db(db_path: str):
    os.makedirs(os.path.dirname(db_path), exist_ok=True)
    conn = sqlite3.connect(db_path)
    cur = conn.cursor()
    cur.execute("""
        CREATE TABLE IF NOT EXISTS daily_levels (
            trade_date TEXT PRIMARY KEY,
            expiry TEXT,
            atm_strike INTEGER,
            strike_gap REAL,
            synthetic_future REAL,
            bep_points REAL,
            bep_upper REAL,
            bep_lower REAL,
            straddle_mid REAL,
            atm_ce_iv REAL,
            atm_pe_iv REAL,
            erz_ce_strike INTEGER,
            erz_pe_strike INTEGER,
            erz_ce_iv REAL,
            erz_pe_iv REAL,
            wzr_ce_strike INTEGER,
            wzr_pe_strike INTEGER,
            wzr_ce_iv REAL,
            wzr_pe_iv REAL,
            instruments_json TEXT,
            created_at TEXT
        )
    """)
    cur.execute("""
        CREATE TABLE IF NOT EXISTS paper_trades (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            trade_date TEXT,
            signal_type TEXT,
            option_type TEXT,
            strike INTEGER,
            security_id TEXT,
            qty INTEGER,
            entry_time TEXT,
            entry_price REAL,
            sl_price REAL,
            target_price REAL,
            breakeven_moved INTEGER DEFAULT 0,
            status TEXT,
            exit_time TEXT,
            exit_price REAL,
            exit_reason TEXT,
            pnl REAL DEFAULT 0.0
        )
    """)
    cur.execute("""
        CREATE TABLE IF NOT EXISTS signal_logs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            ts TEXT,
            level TEXT,
            message TEXT
        )
    """)
    cur.execute("""
        CREATE TABLE IF NOT EXISTS oi_snapshots (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            trade_date TEXT,
            ts TEXT,
            spot REAL DEFAULT 0.0,
            synth_fut REAL DEFAULT 0.0,
            pcr REAL DEFAULT 0.0,
            chg_pcr REAL DEFAULT 0.0,
            pcr_trend TEXT DEFAULT 'FLAT',
            call_wall INTEGER DEFAULT 0,
            put_wall INTEGER DEFAULT 0,
            max_pain INTEGER DEFAULT 0,
            ce_chg_cr REAL DEFAULT 0.0,
            pe_chg_cr REAL DEFAULT 0.0,
            straddle_sum REAL DEFAULT 0.0
        )
    """)
    for col_def in ("prev_day_mid REAL DEFAULT 0.0", "straddle_sum REAL DEFAULT 0.0", "prev_erz_ce_iv REAL DEFAULT 0.0", "prev_erz_pe_iv REAL DEFAULT 0.0", "today_erz_ce_iv REAL DEFAULT 0.0", "today_erz_pe_iv REAL DEFAULT 0.0", "erz_total_range REAL DEFAULT 0.0", "tz_mid REAL DEFAULT 0.0", "tz_low REAL DEFAULT 0.0", "tz_high REAL DEFAULT 0.0", "opt_r1 REAL DEFAULT 0.0", "opt_s1 REAL DEFAULT 0.0"):
        try:
            cur.execute(f"ALTER TABLE daily_levels ADD COLUMN {col_def}")
        except sqlite3.OperationalError:
            pass
    for col_def in (
        "setup_reason TEXT DEFAULT ''",
        "spot_pattern TEXT DEFAULT 'NONE'",
        "entry_spot REAL DEFAULT 0.0",
        "entry_synth_fut REAL DEFAULT 0.0",
        "entry_straddle_sum REAL DEFAULT 0.0",
        "secs_since_last_exit INTEGER DEFAULT -1",
        "last_exit_reason TEXT DEFAULT 'NONE'",
        "mfe_pts REAL DEFAULT 0.0",
        "mae_pts REAL DEFAULT 0.0",
        "market_sentiment TEXT DEFAULT 'NEUTRAL'",
    ):
        try:
            cur.execute(f"ALTER TABLE paper_trades ADD COLUMN {col_def}")
        except sqlite3.OperationalError:
            pass
    conn.commit()
    conn.close()


def _intraday_session_ohlc(headers: dict, security_id: str, segment: str, instrument: str, session_date: str):
    payload = {
        "securityId": str(security_id),
        "exchangeSegment": segment,
        "instrument": instrument,
        "interval": "5",
        "oi": False,
        "fromDate": f"{session_date} 09:15:00",
        "toDate": f"{session_date} 15:30:00",
    }
    resp = _safe_post(f"{DHAN_BASE}/charts/intraday", headers=headers, json=payload, timeout=15)
    if resp.status_code != 200:
        return None
    d = resp.json()
    closes = d.get("close") or []
    if not closes:
        return None
    opens = d.get("open") or closes
    highs = d.get("high") or closes
    lows = d.get("low") or closes
    return {
        "open": float(opens[0]),
        "high": float(max(highs)),
        "low": float(min(lows)),
        "close": float(closes[-1]),
    }


def fetch_prev_ohlc(headers: dict, security_id: str) -> dict:
    today = datetime.now(IST).date()
    from_date = (today - timedelta(days=10)).strftime("%Y-%m-%d")
    to_date = (today - timedelta(days=1)).strftime("%Y-%m-%d")
    payload = {
        "securityId": str(security_id),
        "exchangeSegment": "NSE_FNO",
        "instrument": "OPTIDX",
        "expiryCode": 0,
        "oi": False,
        "fromDate": from_date,
        "toDate": to_date,
    }
    resp = _safe_post(f"{DHAN_BASE}/charts/historical", headers=headers, json=payload, timeout=15)
    resp.raise_for_status()
    data = resp.json()
    ts_list = data.get("timestamp") or []
    last_bar_date = datetime.fromtimestamp(ts_list[-1], IST).strftime("%Y-%m-%d") if ts_list else ""
    if last_bar_date < to_date:
        intra = _intraday_session_ohlc(headers, security_id, "NSE_FNO", "OPTIDX", to_date)
        if intra:
            return intra
    return {
        "open": float(data["open"][-1]),
        "high": float(data["high"][-1]),
        "low": float(data["low"][-1]),
        "close": float(data["close"][-1]),
    }


def fetch_spot_prev_ohlc(headers: dict) -> dict:
    today = datetime.now(IST).date()
    from_date = (today - timedelta(days=10)).strftime("%Y-%m-%d")
    to_date = (today - timedelta(days=1)).strftime("%Y-%m-%d")
    payload = {
        "securityId": "13",
        "exchangeSegment": "IDX_I",
        "instrument": "INDEX",
        "expiryCode": 0,
        "oi": False,
        "fromDate": from_date,
        "toDate": to_date,
    }
    resp = _safe_post(f"{DHAN_BASE}/charts/historical", headers=headers, json=payload, timeout=15)
    resp.raise_for_status()
    data = resp.json()
    ts_list = data.get("timestamp") or []
    last_bar_date = datetime.fromtimestamp(ts_list[-1], IST).strftime("%Y-%m-%d") if ts_list else ""
    if last_bar_date < to_date:
        intra = _intraday_session_ohlc(headers, "13", "IDX_I", "INDEX", to_date)
        if intra:
            return intra
    return {
        "open": float(data["open"][-1]),
        "high": float(data["high"][-1]),
        "low": float(data["low"][-1]),
        "close": float(data["close"][-1]),
    }


def compute_and_store_levels(cfg: dict) -> dict:
    init_db(cfg["db_path"])
    headers = get_headers(cfg)
    today_str = datetime.now(IST).strftime("%Y-%m-%d")

    exp_resp = _safe_post(
        f"{DHAN_BASE}/optionchain/expirylist",
        headers=headers,
        json={"UnderlyingScrip": 13, "UnderlyingSeg": "IDX_I"},
        timeout=15,
    )
    exp_resp.raise_for_status()
    expiries = exp_resp.json().get("data", [])
    if not expiries:
        raise RuntimeError("No NIFTY expiries returned by Dhan API")
    valid_expiries = [e for e in sorted(expiries) if e >= today_str]
    nearest_expiry = valid_expiries[0] if valid_expiries else sorted(expiries)[0]

    oc_resp = _safe_post(
        f"{DHAN_BASE}/optionchain",
        headers=headers,
        json={"UnderlyingScrip": 13, "UnderlyingSeg": "IDX_I", "Expiry": nearest_expiry},
        timeout=15,
    )
    oc_resp.raise_for_status()
    oc_data = oc_resp.json().get("data", {})
    oc_map = oc_data.get("oc", {})
    try:
        spot_ohlc_pre = fetch_spot_prev_ohlc(headers)
        spot_ref = float(spot_ohlc_pre["close"])
    except Exception:
        spot_ref = float(oc_data.get("last_price") or 0)

    pre_open = datetime.now(IST).strftime("%H:%M") < "09:15"
    strikes = {}
    for k, legs in oc_map.items():
        s = int(round(float(k)))
        ce, pe = legs.get("ce") or {}, legs.get("pe") or {}
        if ce.get("security_id") and pe.get("security_id"):
            if pre_open:
                cp = float(ce.get("last_price") or ce.get("previous_close_price") or 0)
                pp = float(pe.get("last_price") or pe.get("previous_close_price") or 0)
            else:
                cp = float(ce.get("previous_close_price") or ce.get("last_price") or 0)
                pp = float(pe.get("previous_close_price") or pe.get("last_price") or 0)
            strikes[s] = {
                "ce_id": str(ce["security_id"]),
                "pe_id": str(pe["security_id"]),
                "ce_prev": cp,
                "pe_prev": pp,
                "gap": round(abs(cp - pp), 2) if (cp > 0 and pp > 0) else 999999.0,
            }
    if not strikes:
        raise RuntimeError("Empty option chain strikes from Dhan API")
    near = {s: d for s, d in strikes.items() if abs(s - spot_ref) <= 200} if spot_ref > 0 else strikes
    pool = near or strikes
    for s, d in sorted(pool.items()):
        try:
            co = fetch_prev_ohlc(headers, d["ce_id"])
            po = fetch_prev_ohlc(headers, d["pe_id"])
            d["ce_prev"], d["pe_prev"] = co["close"], po["close"]
            d["gap"] = round(abs(co["close"] - po["close"]), 2)
            time.sleep(0.25)
        except Exception:
            pass
    atm_strike, atm_info = min(pool.items(), key=lambda x: x[1]["gap"])

    ce_ohlc = fetch_prev_ohlc(headers, atm_info["ce_id"])
    pe_ohlc = fetch_prev_ohlc(headers, atm_info["pe_id"])
    prelim_fut = atm_strike + (ce_ohlc["close"] - pe_ohlc["close"])
    if abs(atm_strike - prelim_fut) > 100:
        re_pool = {s: d for s, d in strikes.items() if abs(s - prelim_fut) <= 150} or strikes
        atm_strike, atm_info = min(re_pool.items(), key=lambda x: x[1]["gap"])
        ce_ohlc = fetch_prev_ohlc(headers, atm_info["ce_id"])
        pe_ohlc = fetch_prev_ohlc(headers, atm_info["pe_id"])

    all_8 = [
        ce_ohlc["open"], ce_ohlc["high"], ce_ohlc["low"], ce_ohlc["close"],
        pe_ohlc["open"], pe_ohlc["high"], pe_ohlc["low"], pe_ohlc["close"],
    ]
    bep_points = round((max(all_8) + min(all_8)) / 2.0, 2)
    synth_fut = round(atm_strike + (ce_ohlc["close"] - pe_ohlc["close"]), 2)
    straddle_sum = round(ce_ohlc["close"] + pe_ohlc["close"], 2)
    straddle_mid = round(straddle_sum / 2.0, 2)
    spot_cpr = {}
    try:
        spot_ohlc = fetch_spot_prev_ohlc(headers)
        sh, sl, sc = float(spot_ohlc["high"]), float(spot_ohlc["low"]), float(spot_ohlc["close"])
        prev_day_mid = round((sh + sl) / 2.0, 2)
        piv = (sh + sl + sc) / 3.0
        bc = (sh + sl) / 2.0
        tc = (piv - bc) + piv
        rng = sh - sl
        spot_cpr = {
            "tc": round(max(tc, bc), 2),
            "p": round(piv, 2),
            "bc": round(min(tc, bc), 2),
            "r1": round(sc + rng * 1.1 / 12.0, 2),
            "r2": round(sc + rng * 1.1 / 6.0, 2),
            "r3": round(sc + rng * 1.1 / 4.0, 2),
            "r4": round(sc + rng * 1.1 / 2.0, 2),
            "s1": round(sc - rng * 1.1 / 12.0, 2),
            "s2": round(sc - rng * 1.1 / 6.0, 2),
            "s3": round(sc - rng * 1.1 / 4.0, 2),
            "s4": round(sc - rng * 1.1 / 2.0, 2),
        }
    except Exception:
        prev_day_mid = round(synth_fut, 2)

    if cfg.get("dynamic_triangle_width", True):
        erz_off = max(100, int(round(straddle_mid / 50.0) * 50))
        wzr_off = max(200, int(round(straddle_sum / 50.0) * 50))
    else:
        erz_off = int(cfg.get("erz_offset", 150))
        wzr_off = int(cfg.get("wzr_offset", 300))

    erz_ce_strike = atm_strike - erz_off
    erz_pe_strike = atm_strike + erz_off
    wzr_ce_strike = atm_strike - wzr_off
    wzr_pe_strike = atm_strike + wzr_off

    atm_ce_iv = float(round(max(0.0, synth_fut - atm_strike)))
    atm_pe_iv = float(round(max(0.0, atm_strike - synth_fut)))
    erz_ce_iv = float(round(max(0.0, synth_fut - erz_ce_strike)))
    erz_pe_iv = float(round(max(0.0, erz_pe_strike - synth_fut)))
    prev_erz_ce_iv, prev_erz_pe_iv = erz_ce_iv, erz_pe_iv
    today_erz_ce_iv, today_erz_pe_iv = erz_ce_iv, erz_pe_iv
    erz_total_range = float(round(erz_off * 2))
    straddle_mid = float(round(straddle_mid))
    straddle_sum = float(round(straddle_sum))
    bep_points = float(round(bep_points))
    bep_upper = float(round(atm_strike + bep_points))
    bep_lower = float(round(atm_strike - bep_points))
    synthetic_future = float(round(atm_strike + (round(ce_ohlc["close"]) - round(pe_ohlc["close"]))))
    prev_erz_ce_iv = float(round(prev_erz_ce_iv))
    prev_erz_pe_iv = float(round(prev_erz_pe_iv))
    from decimal import Decimal, ROUND_HALF_UP
    def _round10(v: float) -> float:
        return float((Decimal(str(v)) / Decimal("10")).quantize(Decimal("1"), rounding=ROUND_HALF_UP) * 10)
    tz_high = _round10(atm_strike + ce_ohlc["low"])
    tz_low = _round10(atm_strike - pe_ohlc["low"])
    tz_mid = float(round((tz_high + tz_low) / 2.0, 2))
    opt_r1 = float(round(atm_strike + round(ce_ohlc["low"])))
    opt_s1 = float(round(atm_strike - round(pe_ohlc["low"])))
    wzr_ce_iv = float(round(max(0.0, synth_fut - wzr_ce_strike)))
    wzr_pe_iv = float(round(max(0.0, wzr_pe_strike - synth_fut)))

    ce_cands, pe_cands = [], []
    for k, legs in oc_map.items():
        st = int(round(float(k)))
        if abs(st - atm_strike) > 150:
            continue
        ce_l, pe_l = legs.get("ce") or {}, legs.get("pe") or {}
        if pre_open:
            c_vol = int(ce_l.get("previous_volume") or ce_l.get("volume") or 0)
            p_vol = int(pe_l.get("previous_volume") or pe_l.get("volume") or 0)
            c_px = float(ce_l.get("last_price") or ce_l.get("previous_close_price") or 0.0)
            p_px = float(pe_l.get("last_price") or pe_l.get("previous_close_price") or 0.0)
        else:
            c_vol = int(ce_l.get("volume") or ce_l.get("previous_volume") or 0)
            p_vol = int(pe_l.get("volume") or pe_l.get("previous_volume") or 0)
            c_px = float(ce_l.get("previous_close_price") or ce_l.get("last_price") or 0.0)
            p_px = float(pe_l.get("previous_close_price") or pe_l.get("last_price") or 0.0)
        if st in strikes:
            if strikes[st]["ce_prev"] > 0:
                c_px = float(strikes[st]["ce_prev"])
            if strikes[st]["pe_prev"] > 0:
                p_px = float(strikes[st]["pe_prev"])
        if c_px > 0:
            ce_cands.append((c_vol, -abs(st - atm_strike), st, float(round(st + c_px))))
        if p_px > 0:
            pe_cands.append((p_vol, -abs(st - atm_strike), st, float(round(st - p_px))))
    ce_cands.sort(reverse=True)
    pe_cands.sort(reverse=True)
    res_sorted = sorted(ce_cands[:3], key=lambda x: x[3])
    sup_sorted = sorted(pe_cands[:3], key=lambda x: x[3], reverse=True)
    active_levels = {
        "res": [{"label": f"AC R{i+1}", "strike": x[2], "level": x[3], "vol": x[0]} for i, x in enumerate(res_sorted)],
        "sup": [{"label": f"AC S{i+1}", "strike": x[2], "level": x[3], "vol": x[0]} for i, x in enumerate(sup_sorted)],
    }

    instruments = {
        "NIFTY_SPOT": {"security_id": "13", "segment": "IDX_I", "label": "NIFTY 50", "cpr": spot_cpr, "active_levels": active_levels},
        "ATM_CE": {"security_id": atm_info["ce_id"], "segment": "NSE_FNO", "strike": atm_strike, "type": "CE", "iv": atm_ce_iv, "prev_high": float(round(ce_ohlc["high"])), "prev_low": float(round(ce_ohlc["low"])), "prev_close": ce_ohlc["close"]},
        "ATM_PE": {"security_id": atm_info["pe_id"], "segment": "NSE_FNO", "strike": atm_strike, "type": "PE", "iv": atm_pe_iv, "prev_high": float(round(pe_ohlc["high"])), "prev_low": float(round(pe_ohlc["low"])), "prev_close": pe_ohlc["close"]},
        "ERZ_CE": {**{"security_id": strikes[erz_ce_strike]["ce_id"], "segment": "NSE_FNO", "strike": erz_ce_strike, "type": "CE", "iv": erz_ce_iv}, **{f"prev_{k}": float(round(v)) for k, v in fetch_prev_ohlc(headers, strikes[erz_ce_strike]["ce_id"]).items() if k in ("high", "low")}},
        "ERZ_PE": {**{"security_id": strikes[erz_pe_strike]["pe_id"], "segment": "NSE_FNO", "strike": erz_pe_strike, "type": "PE", "iv": erz_pe_iv}, **{f"prev_{k}": float(round(v)) for k, v in fetch_prev_ohlc(headers, strikes[erz_pe_strike]["pe_id"]).items() if k in ("high", "low")}},

        "ERZ_OTM_PE": {
            "security_id": str((strikes.get(erz_ce_strike) or {}).get("pe_sec_id") or (strikes.get(erz_ce_strike) or {}).get("pe_id") or ""),
            "segment": "NSE_FNO",
            "strike": erz_ce_strike,
            "type": "PE",
            "prev_close": round(float((strikes.get(erz_ce_strike) or {}).get("pe_prev") or 0.0)),
            "prev_high": round(float((strikes.get(erz_ce_strike) or {}).get("pe_prev_high") or 0.0)),
            "prev_low": round(float((strikes.get(erz_ce_strike) or {}).get("pe_prev_low") or 0.0)),
            "iv": 0.0,
        },
        "ERZ_OTM_CE": {
            "security_id": str((strikes.get(erz_pe_strike) or {}).get("ce_sec_id") or (strikes.get(erz_pe_strike) or {}).get("ce_id") or ""),
            "segment": "NSE_FNO",
            "strike": erz_pe_strike,
            "type": "CE",
            "prev_close": round(float((strikes.get(erz_pe_strike) or {}).get("ce_prev") or 0.0)),
            "prev_high": round(float((strikes.get(erz_pe_strike) or {}).get("ce_prev_high") or 0.0)),
            "prev_low": round(float((strikes.get(erz_pe_strike) or {}).get("ce_prev_low") or 0.0)),
            "iv": 0.0,
        },        "WZR_CE": {"security_id": strikes[wzr_ce_strike]["ce_id"], "segment": "NSE_FNO", "strike": wzr_ce_strike, "type": "CE", "iv": wzr_ce_iv},
        "WZR_PE": {"security_id": strikes[wzr_pe_strike]["pe_id"], "segment": "NSE_FNO", "strike": wzr_pe_strike, "type": "PE", "iv": wzr_pe_iv},
    }

    # --- AUTO-FETCH ERZ OTM PREV OHLC ---
    for _ok in ("ERZ_OTM_PE", "ERZ_OTM_CE"):
        _oi = instruments.get(_ok)
        if isinstance(_oi, dict) and str(_oi.get("security_id") or "").strip().isdigit():
            if float(_oi.get("prev_high") or 0) <= 0 or float(_oi.get("prev_low") or 0) <= 0:
                try:
                    _oh = fetch_prev_ohlc(headers, str(_oi["security_id"]).strip())
                    _oi["prev_high"] = float(round(_oh["high"], 2))
                    _oi["prev_low"] = float(round(_oh["low"], 2))
                    _oi["prev_close"] = float(round(_oh["close"], 2))
                except Exception:
                    pass

    result = {
        "trade_date": today_str,
        "expiry": nearest_expiry,
        "atm_strike": atm_strike,
        "strike_gap": atm_info["gap"],
        "synthetic_future": synth_fut,
        "bep_points": bep_points,
        "bep_upper": float(round(atm_strike + bep_points)),
        "bep_lower": float(round(atm_strike - bep_points)),
        "straddle_mid": straddle_mid,
        "straddle_sum": straddle_sum,
        "prev_day_mid": prev_day_mid,
        "atm_ce_iv": atm_ce_iv,
        "atm_pe_iv": atm_pe_iv,
        "erz_ce_strike": erz_ce_strike,
        "erz_pe_strike": erz_pe_strike,
        "erz_ce_iv": erz_ce_iv,
        "erz_pe_iv": erz_pe_iv,
        "prev_erz_ce_iv": prev_erz_ce_iv,
        "prev_erz_pe_iv": prev_erz_pe_iv,
        "today_erz_ce_iv": today_erz_ce_iv,
        "today_erz_pe_iv": today_erz_pe_iv,
        "erz_total_range": erz_total_range, "tz_mid": tz_mid, "tz_low": tz_low, "tz_high": tz_high, "opt_r1": opt_r1, "opt_s1": opt_s1,
        "wzr_ce_strike": wzr_ce_strike,
        "wzr_pe_strike": wzr_pe_strike,
        "wzr_ce_iv": wzr_ce_iv,
        "wzr_pe_iv": wzr_pe_iv,
        "instruments": instruments,
    }

    conn = sqlite3.connect(cfg["db_path"])
    cur = conn.cursor()
    cur.execute("""
        INSERT OR REPLACE INTO daily_levels (
            trade_date, expiry, atm_strike, strike_gap,
            synthetic_future, bep_points, bep_upper, bep_lower,
            straddle_mid, atm_ce_iv, atm_pe_iv,
            erz_ce_strike, erz_pe_strike, erz_ce_iv, erz_pe_iv,
            wzr_ce_strike, wzr_pe_strike, wzr_ce_iv, wzr_pe_iv,
            instruments_json, created_at, prev_day_mid, straddle_sum, prev_erz_ce_iv, prev_erz_pe_iv, today_erz_ce_iv, today_erz_pe_iv, erz_total_range, tz_mid, tz_low, tz_high, opt_r1, opt_s1
        ) VALUES (
            ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
        )
    """, (
        result["trade_date"], result["expiry"], result["atm_strike"], result["strike_gap"],
        result["synthetic_future"], result["bep_points"], result["bep_upper"], result["bep_lower"],
        result["straddle_mid"], result["atm_ce_iv"], result["atm_pe_iv"],
        result["erz_ce_strike"], result["erz_pe_strike"], result["erz_ce_iv"], result["erz_pe_iv"],
        result["wzr_ce_strike"], result["wzr_pe_strike"], result["wzr_ce_iv"], result["wzr_pe_iv"],
        json.dumps(instruments), datetime.now(IST).isoformat(),
        result["prev_day_mid"], result["straddle_sum"], result["prev_erz_ce_iv"], result["prev_erz_pe_iv"], result["today_erz_ce_iv"], result["today_erz_pe_iv"], result["erz_total_range"], result["tz_mid"], result["tz_low"], result["tz_high"], result["opt_r1"], result["opt_s1"],
    ))
    conn.commit()
    conn.close()
    return result


def get_today_levels(cfg: dict) -> dict:
    init_db(cfg["db_path"])
    today_str = datetime.now(IST).strftime("%Y-%m-%d")
    conn = sqlite3.connect(cfg["db_path"])
    conn.row_factory = sqlite3.Row
    row = conn.execute("SELECT * FROM daily_levels WHERE trade_date = ?", (today_str,)).fetchone()
    conn.close()
    if row:
        d = dict(row)
        d["instruments"] = json.loads(d["instruments_json"])
        return d
    try:
        return compute_and_store_levels(cfg)
    except Exception as exc:
        conn = sqlite3.connect(cfg["db_path"])
        conn.row_factory = sqlite3.Row
        fb = conn.execute("SELECT * FROM daily_levels ORDER BY trade_date DESC LIMIT 1").fetchone()
        conn.close()
        if fb:
            print(f"[levels_engine] Dhan fetch failed ({exc}); falling back to stored levels for {fb['trade_date']}")
            d = dict(fb)
            d["instruments"] = json.loads(d["instruments_json"])
            return d
        raise
