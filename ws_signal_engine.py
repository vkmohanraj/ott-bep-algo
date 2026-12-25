import asyncio
import json
import struct
from collections import deque
from datetime import datetime
from zoneinfo import ZoneInfo
import requests
import websockets
from levels_engine import get_headers
from open_drive_watch import OpenDriveWatch
from nifty_brain import NiftyBrain
from short_covering_radar import ShortCoveringRadar
from dhan_error_handler import DhanErrorGuard, DhanDisconnectError
from spot_candle_patterns import classify_spot_3m, classify_market_sentiment

IST = ZoneInfo("Asia/Kolkata")


class Candle3M:
    def __init__(self, bucket: int, ts_epoch: int, price: float, cum_vol: int = 0):
        self.bucket = bucket
        self.time = ts_epoch
        self.open = price
        self.high = price
        self.low = price
        self.close = price
        self.start_vol = cum_vol
        self.end_vol = cum_vol

    def update(self, price: float, cum_vol: int = 0):
        self.high = max(self.high, price)
        self.low = min(self.low, price)
        self.close = price
        if cum_vol > 0:
            if self.start_vol == 0:
                self.start_vol = cum_vol
            self.end_vol = max(self.end_vol, cum_vol)

    @property
    def volume(self) -> int:
        return max(0, self.end_vol - self.start_vol)

    def to_dict(self) -> dict:
        return {
            "time": self.time,
            "open": self.open,
            "high": self.high,
            "low": self.low,
            "close": self.close,
            "volume": self.volume,
        }


class SignalEngine:
    def __init__(self, cfg: dict, levels: dict, trader, notifier=None):
        self.cfg = cfg
        self.levels = levels
        self._ensure_erz_otm_instruments()
        self.trader = trader
        self.notifier = notifier
        self.prices = {k: 0.0 for k in levels["instruments"]}
        self.cum_vols = {k: 0 for k in levels["instruments"]}
        self.sec_to_key = {v["security_id"]: k for k, v in levels["instruments"].items()}

        self.ce_state = "IDLE"
        self.pe_state = "IDLE"
        self.active_signal = "WAITING"
        self.ws_connected = False
        self.last_tick_time = "--:--:--"
        self._running = False
        self.brain = NiftyBrain(cfg)
        self.sc_radar = ShortCoveringRadar(cfg, trader=trader, notifier=notifier)
        self.dhan_guard = DhanErrorGuard(cfg, trader=trader, notifier=notifier)

        tracked = ("NIFTY_SPOT", "ATM_CE", "ATM_PE", "ERZ_CE", "ERZ_PE", "ERZ_OTM_PE", "ERZ_OTM_CE")
        self.cur_candles = {}
        self.hist_candles = {k: deque(maxlen=150) for k in tracked}
        self.upper_bep_absorbed = False
        self.lower_bep_absorbed = False
        self.sweep_atm_pe_low = None
        self.sweep_atm_ce_low = None
        self.atm_ce_session_high = 0.0
        self.atm_pe_session_high = 0.0
        self._force_resubscribe = False
        self._rolling_atm = False
        self._reject_until = {}
        self._exec_leg_cache = {}
        self._day_tracker_date = ""
        self.day_open_spot = 0.0
        self.day_high_spot = 0.0
        self.day_low_spot = 0.0
        self.open_put_wall = 0
        self.open_call_wall = 0
        self._started_ts = datetime.now(IST).timestamp()

    def _roll_intraday_atm(self, new_atm: int, live_fut: float):
        try:
            headers = get_headers(self.cfg)
            r = requests.post(
                "https://api.dhan.co/v2/optionchain",
                headers=headers,
                json={"UnderlyingScrip": 13, "UnderlyingSeg": "IDX_I", "Expiry": self.levels["expiry"]},
                timeout=10,
            )
            r.raise_for_status()
            oc = r.json().get("data", {}).get("oc", {})
            smap = {}
            for k, legs in oc.items():
                s = int(round(float(k)))
                ce, pe = legs.get("ce") or {}, legs.get("pe") or {}
                if ce.get("security_id") and pe.get("security_id"):
                    smap[s] = {"ce_id": str(ce["security_id"]), "pe_id": str(pe["security_id"])}
            erz_off = int(self.cfg.get("erz_offset", 100))
            if not all(s in smap for s in (new_atm, new_atm - erz_off, new_atm + erz_off)):
                return
            old_atm = self.levels["atm_strike"]
            inst = self.levels["instruments"]
            inst["ATM_CE"].update({"security_id": smap[new_atm]["ce_id"], "strike": new_atm})
            inst["ATM_PE"].update({"security_id": smap[new_atm]["pe_id"], "strike": new_atm})
            inst["ERZ_CE"].update({"security_id": smap[new_atm - erz_off]["ce_id"], "strike": new_atm - erz_off})
            inst["ERZ_PE"].update({"security_id": smap[new_atm + erz_off]["pe_id"], "strike": new_atm + erz_off})
            self.levels["atm_strike"] = new_atm
            self.levels["erz_ce_strike"] = new_atm - erz_off
            self.levels["erz_pe_strike"] = new_atm + erz_off
            self.sec_to_key = {v["security_id"]: k for k, v in inst.items()}
            for k in ("ATM_CE", "ATM_PE", "ERZ_CE", "ERZ_PE", "ERZ_OTM_PE", "ERZ_OTM_CE"):
                self.prices[k] = 0.0
                self.cum_vols[k] = 0
                self.cur_candles.pop(k, None)
                self.hist_candles[k].clear()
            self.ce_state = "IDLE"
            self.pe_state = "IDLE"
            self.sweep_atm_pe_low = None
            self.sweep_atm_ce_low = None
            self.atm_ce_session_high = 0.0
            self.atm_pe_session_high = 0.0
            self._force_resubscribe = True
            self.trader.log_event("SYS", f"Intraday ATM Roll: {old_atm} -> {new_atm} (Synth Fut {live_fut:.2f})")
        except Exception as e:
            self.trader.log_event("WARN", f"ATM Roll failed: {e}")
        finally:
            self._rolling_atm = False

    def _in_trade_window(self) -> bool:
        now = datetime.now(IST)
        if now.weekday() >= 5:
            return False
        now_hm = now.strftime("%H:%M")
        return self.cfg.get("trade_start", "09:20") <= now_hm <= self.cfg.get("trade_end", "14:45")

    def _update_3m_candles(self, key: str, price: float, cum_vol: int):
        if key not in self.hist_candles or price <= 0:
            return
        now = datetime.now(IST)
        hm = now.strftime("%H:%M")
        if hm < "09:15" or hm > "15:30":
            return
        if key == "ATM_CE":
            self.atm_ce_session_high = max(self.atm_ce_session_high, price)
        elif key == "ATM_PE":
            self.atm_pe_session_high = max(self.atm_pe_session_high, price)
        bucket = (now.hour * 60 + now.minute) // 3
        floored = now.replace(minute=(now.minute // 3) * 3, second=0, microsecond=0)
        ts_ist = int(floored.timestamp()) + 19800

        c = self.cur_candles.get(key)
        if c is None:
            self.cur_candles[key] = Candle3M(bucket, ts_ist, price, cum_vol)
            return
        if c.bucket == bucket:
            c.update(price, cum_vol)
        else:
            self.hist_candles[key].append(c)
            self.cur_candles[key] = Candle3M(bucket, ts_ist, price, cum_vol)
            if key == "NIFTY_SPOT":
                self._on_3m_spot_close(c)

    def _on_3m_spot_close(self, spot_c: Candle3M):
        bar_hm = datetime.fromtimestamp(spot_c.time - 19800, tz=IST).strftime("%H:%M")
        if "09:15" <= bar_hm < "09:30":
            oh, ol = getattr(self, "orb_high", None), getattr(self, "orb_low", None)
            self.orb_high = spot_c.high if oh is None else max(oh, spot_c.high)
            self.orb_low = spot_c.low if ol is None else min(ol, spot_c.low)
            return

        oh, ol = getattr(self, "orb_high", None), getattr(self, "orb_low", None)
        if (int(bar_hm.split(":")[1]) + 3) % 15 != 0:
            return
        if oh and spot_c.close > oh and spot_c.open <= oh:
            self.lower_bep_absorbed, self.upper_bep_absorbed = True, False
            self.trader.log_event("ABSORB", f"15m ORB High Breakout ({spot_c.close:.1f} > {oh:.1f})")
        elif ol and spot_c.close < ol and spot_c.open >= ol:
            self.upper_bep_absorbed, self.lower_bep_absorbed = True, False
            self.trader.log_event("ABSORB", f"15m ORB Low Breakdown ({spot_c.close:.1f} < {ol:.1f})")

    def _resolve_live_exec_leg(self, opt_type: str, spot: float) -> dict:
        itm_steps = int(self.cfg.get("order_itm_steps", 0))
        live_atm = int(round(spot / 50.0) * 50)
        target_strike = live_atm - (itm_steps * 50) if opt_type == "CE" else live_atm + (itm_steps * 50)
        exec_key = f"EXEC_{opt_type}"
        fallback_leg = self.levels["instruments"][f"ATM_{opt_type}"]
        fallback_ltp = float(self.prices.get(f"ATM_{opt_type}", 0.0))
        if int(fallback_leg.get("strike") or 0) == target_strike and fallback_ltp > 0:
            return {"strike": target_strike, "security_id": fallback_leg["security_id"], "ltp": fallback_ltp}

        # Fast path: zero HTTP calls when target strike matches already-subscribed ATM leg
        if int(fallback_leg.get("strike") or 0) == target_strike and fallback_ltp > 0:
            return {"strike": target_strike, "security_id": fallback_leg["security_id"], "ltp": fallback_ltp}

        # Fast path: if EXEC leg already subscribed for target_strike with live price
        cur_exec = self.levels["instruments"].get(exec_key)
        cur_exec_ltp = float(self.prices.get(exec_key, 0.0))
        if cur_exec and int(cur_exec.get("strike") or 0) == target_strike and cur_exec_ltp > 0:
            return {"strike": target_strike, "security_id": cur_exec["security_id"], "ltp": cur_exec_ltp}

        now_ts = datetime.now(IST).timestamp()
        ckey = (opt_type, target_strike)
        cached = self._exec_leg_cache.get(ckey)
        if cached and (now_ts - cached[0]) < 10.0:
            return dict(cached[1])

        try:
            headers = get_headers(self.cfg)
            r = requests.post(
                "https://api.dhan.co/v2/optionchain",
                headers=headers,
                json={"UnderlyingScrip": 13, "UnderlyingSeg": "IDX_I", "Expiry": self.levels["expiry"]},
                timeout=4,
            )
            if r.status_code == 200:
                oc = r.json().get("data", {}).get("oc", {})
                leg_data = None
                for k, legs in oc.items():
                    if int(round(float(k))) == target_strike:
                        leg_data = legs.get(opt_type.lower()) or {}
                        break
                if leg_data and leg_data.get("security_id"):
                    sec_id = str(leg_data["security_id"])
                    ltp = float(leg_data.get("last_price") or 0.0)
                    if ltp <= 0:
                        lr = requests.post(
                            "https://api.dhan.co/v2/marketfeed/ltp",
                            headers=headers,
                            json={"NSE_FNO": [int(sec_id)]},
                            timeout=3,
                        )
                        if lr.status_code == 200:
                            ltp = float(lr.json().get("data", {}).get("NSE_FNO", {}).get(sec_id, {}).get("last_price") or 0.0)
                    if ltp > 0:
                        leg_info = {
                            "security_id": sec_id,
                            "segment": "NSE_FNO",
                            "strike": target_strike,
                            "type": opt_type,
                        }
                        self.levels["instruments"][exec_key] = leg_info
                        self.sec_to_key = {v["security_id"]: k for k, v in self.levels["instruments"].items()}
                        self.prices[exec_key] = ltp
                        self._force_resubscribe = True
                        res = {"strike": target_strike, "security_id": sec_id, "ltp": ltp}
                        self._exec_leg_cache[ckey] = (now_ts, res)
                        return dict(res)
        except Exception as e:
            self.trader.log_event("WARN", f"Live strike lookup fallback ({target_strike} {opt_type}): {e}")

        res = {"strike": fallback_leg["strike"], "security_id": fallback_leg["security_id"], "ltp": fallback_ltp}
        self._exec_leg_cache[ckey] = (now_ts, res)
        return res

    def _poll_option_chain_oi(self, force: bool = False):
        if getattr(self, "dhan_guard", None) and self.dhan_guard.should_pause_rest():
            return
        now_ts = datetime.now(IST).timestamp()
        if not force and (now_ts - getattr(self, "_last_oi_poll_ts", 0.0)) < 60.0:
            return
        self._last_oi_poll_ts = now_ts
        try:
            headers = get_headers(self.cfg)
            r = requests.post(
                "https://api.dhan.co/v2/optionchain",
                headers=headers,
                json={"UnderlyingScrip": 13, "UnderlyingSeg": "IDX_I", "Expiry": self.levels["expiry"]},
                timeout=6,
            )
            if r.status_code != 200:
                if getattr(self, "dhan_guard", None):
                    self.dhan_guard.handle_rest_response(r, source="REST OI")
                return
            oc = r.json().get("data", {}).get("oc", {})
            if not oc:
                return
            tot_ce_oi = tot_pe_oi = 0
            chg_ce_oi = chg_pe_oi = 0
            max_ce_oi = (-1, 0)
            max_pe_oi = (-1, 0)
            strikes_oi = {}
            for k, legs in oc.items():
                st = int(round(float(k)))
                ce = legs.get("ce") or {}
                pe = legs.get("pe") or {}
                c_oi = int(ce.get("oi") or 0)
                p_oi = int(pe.get("oi") or 0)
                c_prev = int(ce.get("previous_oi") or 0)
                p_prev = int(pe.get("previous_oi") or 0)
                tot_ce_oi += c_oi
                tot_pe_oi += p_oi
                chg_ce_oi += (c_oi - c_prev) if c_prev > 0 else 0
                chg_pe_oi += (p_oi - p_prev) if p_prev > 0 else 0
                ref_atm = int(round((self.prices.get("NIFTY_SPOT") or self.levels.get("atm_strike") or 0) / 50.0) * 50)
                if ref_atm <= 0 or abs(st - ref_atm) <= 500:
                    if c_oi > max_ce_oi[0]:
                        max_ce_oi = (c_oi, st)
                    if p_oi > max_pe_oi[0]:
                        max_pe_oi = (p_oi, st)
                    strikes_oi[st] = (c_oi, p_oi)

            pcr = round(tot_pe_oi / tot_ce_oi, 2) if tot_ce_oi > 0 else 0.0
            chg_pcr = round(chg_pe_oi / chg_ce_oi, 2) if chg_ce_oi > 0 else (5.0 if chg_pe_oi > 0 else 0.0)

            hist = getattr(self, "_chg_pcr_hist", [])
            hist.append(chg_pcr)
            if len(hist) > 6:
                hist = hist[-6:]
            self._chg_pcr_hist = hist
            if len(hist) >= 3:
                diff = round(hist[-1] - hist[0], 3)
                pcr_trend = "UNWINDING_UP" if diff >= 0.03 else ("FALLING_BEAR" if diff <= -0.03 else "FLAT")
            else:
                pcr_trend = "FLAT"

            best_pain = None
            max_pain_strike = int(self.levels.get("atm_strike") or 0)
            sorted_st = sorted(strikes_oi.keys())
            for cand in sorted_st:
                pain = 0
                for st, (c_oi, p_oi) in strikes_oi.items():
                    if cand > st:
                        pain += (cand - st) * c_oi
                    elif cand < st:
                        pain += (st - cand) * p_oi
                if best_pain is None or pain < best_pain:
                    best_pain = pain
                    max_pain_strike = cand

            self.levels["oi_pcr"] = pcr
            self.levels["oi_chg_pcr"] = chg_pcr
            self.levels["oi_pcr_trend"] = pcr_trend
            self.levels["oi_call_wall"] = max_ce_oi[1]
            self.levels["oi_put_wall"] = max_pe_oi[1]
            # v2.4: Track nearest intraday Chg-OI Put/Call walls & broken/flipped strikes (0 extra API calls)
            if getattr(self, "brain", None) is not None and hasattr(self.brain, "update_chg_oi_walls"):
                try:
                    _spot_oc = float(self.prices.get("NIFTY_SPOT") or self.levels.get("atm_strike") or 0.0)
                    _now_oc = datetime.now(IST)
                    _cw_res = self.brain.update_chg_oi_walls(
                        oc, _spot_oc, _now_oc.strftime("%H:%M"), _now_oc.strftime("%Y-%m-%d"), now_ts=now_ts
                    )
                    self.levels["oi_chg_walls"] = _cw_res
                    self.levels["oi_chg_call_wall"] = int((_cw_res.get("nearest_res") or {}).get("strike") or (_cw_res.get("chg_call_wall") or {}).get("strike") or 0)
                    self.levels["oi_chg_put_wall"] = int((_cw_res.get("nearest_sup") or {}).get("strike") or (_cw_res.get("chg_put_wall") or {}).get("strike") or 0)
                    for _brk in (_cw_res.get("new_breaks") or []):
                        self.trader.log_event("WALL-BRK", _brk["msg"])
                        if self.notifier and bool(self.cfg.get("brain_wall_break_tg_alert", True)) and hasattr(self.notifier, "send_async"):
                            self.notifier.send_async(_brk["tg_msg"])
                except Exception:
                    pass
            self.levels["oi_max_pain"] = max_pain_strike
            self.levels["oi_ce_chg_cr"] = round(chg_ce_oi / 1e7, 2)
            self.levels["oi_pe_chg_cr"] = round(chg_pe_oi / 1e7, 2)
            try:
                _sc_dt = datetime.now(IST)
                _sc_td = _sc_dt.strftime("%Y-%m-%d")
                _sc_spot = float(self.prices.get("NIFTY_SPOT") or (r.json().get("data", {}) or {}).get("last_price") or 0.0)
                _sc_exp = (str(self.levels.get("expiry") or "") == _sc_td)
                if hasattr(self, "sc_radar") and _sc_spot > 0:
                    self.levels["short_covering"] = self.sc_radar.update(oc, _sc_spot, now_ts=_sc_dt.timestamp(), now_hm=_sc_dt.strftime("%H:%M"), trade_date=_sc_td, is_expiry=_sc_exp, is_weekday=(_sc_dt.weekday() < 5))
            except Exception:
                pass
            self.levels["oi_net_diff_cr"] = round((chg_pe_oi - chg_ce_oi) / 1e7, 2)
            td_oi = datetime.now(IST).strftime("%Y-%m-%d")
            if getattr(self, "_day_tracker_date", "") != td_oi:
                self._day_tracker_date = td_oi
                self.day_open_spot = self.day_high_spot = self.day_low_spot = 0.0
                self.open_put_wall = self.open_call_wall = 0
            pw_now, cw_now = int(max_pe_oi[1] or 0), int(max_ce_oi[1] or 0)
            if self.open_put_wall == 0 and pw_now > 0:
                self.open_put_wall = pw_now
            if self.open_call_wall == 0 and cw_now > 0:
                self.open_call_wall = cw_now
            w_shift = "STEADY"
            if self.open_put_wall > 0 and pw_now > self.open_put_wall:
                w_shift = f"PUT WALL UP ({self.open_put_wall}->{pw_now})"
            elif self.open_call_wall > 0 and 0 < cw_now < self.open_call_wall:
                w_shift = f"CALL WALL DN ({self.open_call_wall}->{cw_now})"
            elif self.open_put_wall > 0 and 0 < pw_now < self.open_put_wall:
                w_shift = f"PUT WALL DN ({self.open_put_wall}->{pw_now})"
            elif self.open_call_wall > 0 and cw_now > self.open_call_wall:
                w_shift = f"CALL WALL UP ({self.open_call_wall}->{cw_now})"
            self.levels["oi_wall_shift"] = w_shift
            now_ist = datetime.now(IST)
            hhmm = now_ist.strftime("%H:%M")
            if "09:15" <= hhmm <= "15:30" and self.cfg.get("db_path"):
                import sqlite3
                sp = float(self.prices.get("NIFTY_SPOT") or 0.0)
                ce_p = float(self.prices.get("ATM_CE") or 0.0)
                pe_p = float(self.prices.get("ATM_PE") or 0.0)
                atm_st = float(self.levels.get("atm_strike") or 0.0)
                sf = round(atm_st + (ce_p - pe_p), 2) if (atm_st > 0 and ce_p > 0 and pe_p > 0) else float(self.levels.get("synthetic_future") or 0.0)
                conn = sqlite3.connect(self.cfg["db_path"])
                conn.execute(
                    """INSERT INTO oi_snapshots (
                        trade_date, ts, spot, synth_fut, pcr, chg_pcr, pcr_trend,
                        call_wall, put_wall, max_pain, ce_chg_cr, pe_chg_cr, straddle_sum
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                    (
                        now_ist.strftime("%Y-%m-%d"),
                        now_ist.strftime("%H:%M:%S"),
                        round(sp, 2),
                        sf,
                        float(pcr),
                        float(chg_pcr),
                        str(pcr_trend),
                        int(max_ce_oi[1]),
                        int(max_pe_oi[1]),
                        int(max_pain_strike),
                        round(chg_ce_oi / 1e7, 2),
                        round(chg_pe_oi / 1e7, 2),
                        round(ce_p + pe_p, 2),
                    ),
                )
                conn.commit()
                conn.close()
        except Exception:
            pass

    def _erz_mid_confirmation(self, side: str):
        ac_p = float(self.prices.get("ATM_CE") or 0.0)
        ap_p = float(self.prices.get("ATM_PE") or 0.0)
        ec_p = float(self.prices.get("ERZ_CE") or 0.0)
        ep_p = float(self.prices.get("ERZ_PE") or 0.0)
        mid_p = float(self.levels.get("straddle_mid") or 0.0)
        if mid_p <= 0 and ac_p > 0 and ap_p > 0:
            mid_p = round((ac_p + ap_p) / 2.0, 2)
        if mid_p <= 0 or ac_p <= 0 or ap_p <= 0:
            return True, "OK"
        if ac_p > mid_p and ap_p > mid_p:
            return False, f"MidStalemate: Both CE({ac_p:.1f}) & PE({ap_p:.1f}) > Mid({mid_p:.1f})"
        inst_map = self.levels.get("instruments") or {}
        ec_lo = float((inst_map.get("ERZ_CE") or {}).get("prev_low") or 0.0)
        ep_lo = float((inst_map.get("ERZ_PE") or {}).get("prev_low") or 0.0)
        ec_ref = max(float(self.levels.get("today_erz_ce_iv") or 0.0), float(self.levels.get("prev_erz_ce_iv") or 0.0), ec_lo)
        ep_ref = max(float(self.levels.get("today_erz_pe_iv") or 0.0), float(self.levels.get("prev_erz_pe_iv") or 0.0), ep_lo)
        if side == "BUY PE":
            if ap_p < mid_p:
                return False, f"MidConfirm: PE({ap_p:.1f}) < Mid({mid_p:.1f})"
            if ac_p > mid_p:
                return False, f"MidConfirm: CE({ac_p:.1f}) > Mid({mid_p:.1f}) not losing"
            if ep_p > 0 and ep_ref > 0 and ep_p < ep_ref:
                return False, f"ERZ+Mid: ERZ_PE({ep_p:.1f}) < EdgeRef({ep_ref:.1f})"
        elif side == "BUY CE":
            if ac_p < mid_p:
                return False, f"MidConfirm: CE({ac_p:.1f}) < Mid({mid_p:.1f})"
            if ap_p > mid_p:
                return False, f"MidConfirm: PE({ap_p:.1f}) > Mid({mid_p:.1f}) not losing"
            if ec_p > 0 and ec_ref > 0 and ec_p < ec_ref:
                return False, f"ERZ+Mid: ERZ_CE({ec_p:.1f}) < EdgeRef({ec_ref:.1f})"
        return True, "OK"

    def _passes_7_rules(self, side: str, reason: str, spot: float, live_fut: float, exec_leg: dict):
        r_cfg = self.cfg.get("rules", {}) if isinstance(self.cfg, dict) else {}
        if bool(self.cfg.get("sniper_mode", False)):
            now_sn = datetime.now(IST)
            hm_sn = now_sn.strftime("%H:%M")
            td_sn = now_sn.strftime("%Y-%m-%d")
            is_exp_sn = (str(self.levels.get("expiry") or "") == td_sn)
            sn_end = "12:15" if is_exp_sn else "13:15"
            if hm_sn < "09:35":
                return False, f"Sniper: Pre-09:35 opening filter ({hm_sn})"
            if hm_sn > sn_end:
                return False, f"Sniper: Past {sn_end} momentum window"

            sniper_setups = {
                "15m ORB Breakout", "15m ORB Breakdown",
                "TZ Breakout", "TZ Breakdown",
                "TZ Retest Breakout", "TZ Retest Breakdown",
                "ERZ CE Breakout", "ERZ PE Breakout",
            }
            if reason not in sniper_setups:
                return False, f"Sniper: Reversal setup blocked ({reason})"

            closed_sn = [t for t in self.trader.get_today_trades() if t.get("status") == "CLOSED"]
            if len(closed_sn) >= 2:
                return False, "Sniper: Daily max 2 trades reached"
            if len(closed_sn) == 1:
                t1 = closed_sn[0]
                t1_pts = float(t1.get("exit_price") or 0.0) - float(t1.get("entry_price") or 0.0)
                if t1_pts < 25.0:
                    return False, f"Sniper: 1-Trade cap reached (Trade #1 {t1_pts:+.1f} pts < +25)"
                if reason not in ("TZ Breakout", "TZ Breakdown", "TZ Retest Breakout", "TZ Retest Breakdown"):
                    return False, f"Sniper: Bonus trade restricted to TZ Break/Retest ({reason})"

            cpcr_sn = float(self.levels.get("oi_chg_pcr") or 0.0)
            net_oi_sn = float(self.levels.get("oi_net_diff_cr") or 0.0)
            ac_sn = float(self.prices.get("ATM_CE") or 0.0)
            ap_sn = float(self.prices.get("ATM_PE") or 0.0)
            mid_sn = float(self.levels.get("straddle_mid") or 0.0)
            if side == "BUY CE":
                if cpcr_sn < 1.30 or net_oi_sn < 1.5:
                    return False, f"Sniper: Weak Bull OI (ChgPCR {cpcr_sn:.2f}, Net {net_oi_sn:+.1f}Cr)"
                if mid_sn > 0 and ac_sn > 0 and ap_sn > 0 and not (ac_sn > mid_sn and ap_sn < mid_sn):
                    return False, f"Sniper: CE({ac_sn:.1f})/PE({ap_sn:.1f}) lacks Mid({mid_sn:.1f}) split"
            elif side == "BUY PE":
                if not ((cpcr_sn != 0 and cpcr_sn <= 0.70)) or net_oi_sn > -1.5:
                    return False, f"Sniper: Weak Bear OI (ChgPCR {cpcr_sn:.2f}, Net {net_oi_sn:+.1f}Cr)"
                if mid_sn > 0 and ac_sn > 0 and ap_sn > 0 and not (ap_sn > mid_sn and ac_sn < mid_sn):
                    return False, f"Sniper: PE({ap_sn:.1f})/CE({ac_sn:.1f}) lacks Mid({mid_sn:.1f}) split"

            tz_hi_sn = float(self.levels.get("tz_high") or 0.0)
            tz_lo_sn = float(self.levels.get("tz_low") or 0.0)
            bep_hi_sn = float(self.levels.get("bep_upper") or 0.0)
            bep_lo_sn = float(self.levels.get("bep_lower") or 0.0)
            tot_rng_sn = float(self.levels.get("erz_total_range") or 0.0)
            if side == "BUY CE":
                if bep_hi_sn > 0 and (bep_hi_sn - spot) < 25.0:
                    return False, f"Sniper: <25pts below BEP Upper {bep_hi_sn:.0f}"
                if reason in ("15m ORB Breakout", "ERZ CE Breakout") and tz_hi_sn > 0 and 0 < (tz_hi_sn - spot) < 20.0:
                    return False, f"Sniper: <20pts below TZ High {tz_hi_sn:.0f}"
                if tot_rng_sn > 0 and float(self.prices.get("ERZ_CE") or 0.0) >= (tot_rng_sn - 25.0):
                    return False, f"Sniper: ERZ CE near Total Range {tot_rng_sn:.0f}"
            elif side == "BUY PE":
                if bep_lo_sn > 0 and (spot - bep_lo_sn) < 25.0:
                    return False, f"Sniper: <25pts above BEP Lower {bep_lo_sn:.0f}"
                if reason in ("15m ORB Breakdown", "ERZ PE Breakout") and tz_lo_sn > 0 and 0 < (spot - tz_lo_sn) < 20.0:
                    return False, f"Sniper: <20pts above TZ Low {tz_lo_sn:.0f}"
                if tot_rng_sn > 0 and float(self.prices.get("ERZ_PE") or 0.0) >= (tot_rng_sn - 25.0):
                    return False, f"Sniper: ERZ PE near Total Range {tot_rng_sn:.0f}"
        if r_cfg.get("trim_noisy_reversals", True):
            rev_setups = {
                "BEP Low Reversal", "TZ Low Reversal", "Pivot S1 Reversal",
                "Pivot S2 Reversal", "Pivot S3 Reversal", "Pivot S4 Reversal",
                "ERZ CE Prev Low Reclaim", "ATM CE Support Reversal",
                "BEP High Reversal", "Pivot R1 Rejection", "Pivot R2 Rejection",
                "Pivot R3 Rejection", "Pivot R4 Rejection", "ERZ PE Prev Low Reclaim",
                "ATM PE Support Reversal"
            }
            if reason in rev_setups:
                pcr_v = float(self.levels.get("oi_pcr") or 0.0)
                bep_v = float(self.levels.get("bep_points") or 0.0)
                ac_v = float(self.prices.get("ATM_CE") or 0.0)
                ap_v = float(self.prices.get("ATM_PE") or 0.0)
                if side == "BUY CE" and ((0 < pcr_v < 0.85) or (bep_v > 0 and ap_v > bep_v)):
                    return False, f"CoreTrim: Block {reason} against bear/PE pressure (PCR={pcr_v:.2f}, PE={ap_v:.1f})"
                if side == "BUY PE" and ((pcr_v > 1.15) or (bep_v > 0 and ac_v > bep_v)):
                    return False, f"CoreTrim: Block {reason} against bull/CE pressure (PCR={pcr_v:.2f}, CE={ac_v:.1f})"

        r = self.cfg.get("rules") or {}
        now = datetime.now(IST); hhmm = now.strftime("%H:%M"); td = now.strftime("%Y-%m-%d")
        ltp = float(exec_leg.get("ltp") or 0.0); ot = "PE" if side == "BUY PE" else "CE"
        if r.get("drop_opt_reversal_noise", True) and reason in ("ATM PE Support Reversal", "ATM CE Support Reversal", "Straddle Sum Rejection"):
            return False, "Rule1: Reversal noise"
        tmap = {"15m ORB Breakout": "orb_3m", "15m ORB Breakdown": "orb_3m", "TZ Breakout": "tz_break", "TZ Breakdown": "tz_break", "TZ Retest Breakout": "tz_retest", "TZ Retest Breakdown": "tz_retest", "TZ Low Reversal": "tz_rev", "TZ High Reversal": "tz_rev", "ERZ CE Breakout": "erz_break", "ERZ PE Breakout": "erz_break", "ERZ PE Prev High Rejection": "erz_prev_high_rej", "ERZ CE PrevHigh Rejection": "erz_prev_high_rej", "ERZ CE Prev Low Reclaim": "erz_prev_low_rec", "ERZ PE Prev Low Reclaim": "erz_prev_low_rec", "BEP Low Reversal": "bep_rev", "BEP High Reversal": "bep_rev", "WZR Support Reversal": "wzr_rev", "WZR Resistance Reversal": "wzr_rev", "Pivot R1 Rejection": "cpr_pivot_rev", "Pivot R2 Rejection": "cpr_pivot_rev", "Pivot R3 Rejection": "cpr_pivot_rev", "Pivot R4 Rejection": "cpr_pivot_rev", "Pivot S1 Reversal": "cpr_pivot_rev", "Pivot S2 Reversal": "cpr_pivot_rev", "Pivot S3 Reversal": "cpr_pivot_rev", "Pivot S4 Reversal": "cpr_pivot_rev", "ATM CE Support Reversal": "atm_sup_rev", "ATM PE Support Reversal": "atm_sup_rev", "Straddle Sum Rejection": "straddle_rej"}
        tk = tmap.get(reason)
        if tk and not (self.cfg.get("triggers") or {}).get(tk, True):
            return False, f"Trigger OFF ({tk})"
        if r.get("smart_cooldown_bep_cap", True):
            blo, bhi = float(self.levels.get("bep_lower") or 0), float(self.levels.get("bep_upper") or 0)
            if blo > 0 and bhi > 0 and not (blo <= spot <= bhi):
                return False, "Rule2: Outside BEP"
            ts = self.trader.get_today_trades()
            if ts and ts[0].get("status") == "CLOSED" and ts[0].get("exit_time"):
                try:
                    gs = (now - datetime.strptime(f"{td} {ts[0]['exit_time']}", "%Y-%m-%d %H:%M:%S").replace(tzinfo=IST)).total_seconds()
                    if gs < 180 and (ts[0].get("exit_reason") == "TARGET_HIT" or ts[0].get("signal_type") == side):
                        return False, f"Rule2: Cooldown {int(gs)}s"
                except Exception:
                    pass
        if r.get("oi_basis_gate", True):
            pcr = float(self.levels.get("oi_pcr") or 0); pt = str(self.levels.get("oi_pcr_trend") or "FLAT")
            cpcr = float(self.levels.get("oi_chg_pcr") or 0)
            if side == "BUY PE" and (pcr >= 1.0 or (live_fut - spot) > 75.0 or (cpcr >= 1.5 and pt == "UNWINDING_UP")):
                return False, "Rule4: OI/Basis block PE"
            net_oi_cr = float(self.levels.get("oi_net_diff_cr") or 0.0)
            w_shift_r4 = str(self.levels.get("oi_wall_shift") or "STEADY")
            cpcr_r4 = float(self.levels.get("oi_chg_pcr") or 0.0)
            if side == "BUY PE" and (net_oi_cr >= 3.0 or ("PUT WALL UP" in w_shift_r4 and net_oi_cr >= 0 and cpcr_r4 >= 1.0)):
                return False, f"Rule4: Put floor blocks PE (Net {net_oi_cr:+.1f}Cr | {w_shift_r4})"
            if side == "BUY CE" and (net_oi_cr <= -3.0 or ("CALL WALL DN" in w_shift_r4 and net_oi_cr <= 0 and 0 < cpcr_r4 <= 1.0)):
                return False, f"Rule4: Call ceiling blocks CE (Net {net_oi_cr:+.1f}Cr | {w_shift_r4})"
            if side == "BUY CE" and (0 < pcr < 0.72 and pt == "FALLING_BEAR"):
                return False, "Rule4: OI block CE"
            bep_pts = float(self.levels.get("bep_points") or 0)
            s_mid = float(self.levels.get("straddle_mid") or 0)
            ac_p = float(self.prices.get("ATM_CE") or 0)
            ap_p = float(self.prices.get("ATM_PE") or 0)
            if side == "BUY CE" and bep_pts > 0 and ap_p > bep_pts and ac_p < s_mid:
                return False, f"Rule4: CE {ac_p:.1f} < Mid {s_mid:.1f} while PE {ap_p:.1f} > BEP {bep_pts:.0f}"
            if side == "BUY PE" and bep_pts > 0 and ac_p > bep_pts and ap_p < s_mid:
                return False, f"Rule4: PE {ap_p:.1f} < Mid {s_mid:.1f} while CE {ac_p:.1f} > BEP {bep_pts:.0f}"
            cw = float(self.levels.get("oi_call_wall") or 0); pw = float(self.levels.get("oi_put_wall") or 0)
            brk_r = ("15m ORB Breakout", "15m ORB Breakdown", "TZ Breakout", "TZ Breakdown", "TZ Retest Breakout", "TZ Retest Breakdown", "ERZ CE Breakout", "ERZ PE Breakout")
            if reason in brk_r:
                if side == "BUY CE" and cw > 0 and 0 < (cw - spot) <= 15.0:
                    return False, f"Rule4: CE near CallWall {cw:.0f}"
                if side == "BUY PE" and pw > 0 and 0 < (spot - pw) <= 15.0:
                    return False, f"Rule4: PE near PutWall {pw:.0f}"
            sp_pat = classify_spot_3m(self.hist_candles.get("NIFTY_SPOT"))
            brk_reasons = ("15m ORB Breakout", "15m ORB Breakdown", "TZ Breakout", "TZ Breakdown", "TZ Retest Breakout", "TZ Retest Breakdown", "ERZ CE Breakout", "ERZ PE Breakout")
            bear_pats = ("BEAR_MARUBOZU", "BEAR_BAR", "BEAR_ENGULF", "SHOOTING_STAR")
            bull_pats = ("BULL_MARUBOZU", "BULL_BAR", "BULL_ENGULF", "HAMMER")
            if side == "BUY PE" and reason in brk_reasons and sp_pat in bull_pats:
                return False, f"Rule4: PE breakout on {sp_pat}"
            if side == "BUY PE" and reason in ("Pivot R1 Rejection", "Pivot R2 Rejection", "Pivot R3 Rejection", "Pivot R4 Rejection") and pt == "UNWINDING_UP":
                return False, "Rule4: Pivot PE vs UNWINDING_UP"
            if side == "BUY CE" and reason in brk_reasons and sp_pat in bear_pats:
                return False, f"Rule4: CE breakout on {sp_pat}"
            if side == "BUY CE" and hhmm >= "11:30" and (pt == "FALLING_BEAR" or sp_pat in bear_pats):
                return False, f"Rule4: PM CE block ({pt}/{sp_pat})"
        if r.get("option_prev_close_gate", True):
            li = (self.levels.get("instruments") or {}).get(f"ATM_{ot}") or {}
            pc = float(li.get("prev_close") or 0)
            if pc > 0 and int(li.get("strike") or 0) == int(exec_leg.get("strike") or 0) and ltp <= pc:
                return False, f"Rule5: {ot} <= PrevClose {pc:.1f}"
        if r.get("time_cutoff_min_premium", True):
            is_exp = (str(self.levels.get("expiry") or "") == td)
            cut = "12:15" if is_exp else "13:45"
            min_prem = 55.0 if is_exp else 85.0
            if hhmm > cut:
                return False, f"Rule6: Past {cut}"
            if ltp < min_prem:
                return False, f"Rule6: LTP {ltp:.1f} < {min_prem:.0f}"
        if r.get("daily_circuit_breaker", True):
            cl = [t for t in reversed(self.trader.get_today_trades()) if t.get("status") == "CLOSED"]
            cum = pk = 0.0
            for t in cl:
                cum += float(t.get("pnl") or 0); pk = max(pk, cum)
            if pk >= 6000.0 and (pk - cum) >= 2500.0:
                return False, f"Rule7: Peak lock (peak {pk:.0f}, net {cum:.0f})"
            if len(cl) >= 3 and all(float(t.get("pnl") or 0) <= -300.0 for t in cl[-3:]):
                return False, "Rule7: 3-SL halt"
        if r.get("sideways_bep_decay_gate", True):
            brk_reasons = ("15m ORB Breakout", "15m ORB Breakdown", "TZ Breakout", "TZ Breakdown", "TZ Retest Breakout", "TZ Retest Breakdown", "ERZ CE Breakout", "ERZ PE Breakout")
            bep_pts = float(self.levels.get("bep_points") or 0)
            ac_p = float(self.prices.get("ATM_CE") or 0)
            ap_p = float(self.prices.get("ATM_PE") or 0)
            s_mid = float(self.levels.get("live_straddle_mid") or self.levels.get("straddle_mid") or 0)
            if reason in brk_reasons and bep_pts > 0 and ac_p > 0 and ap_p > 0:
                if ac_p < bep_pts and ap_p < bep_pts and (s_mid <= 0 or s_mid < 95.0):
                    return False, f"Rule8: Sideways decay (ATM {ac_p:.0f}/{ap_p:.0f} < BEP {bep_pts:.0f})"
        if r.get("erz_opponent_weakness_gate", True):
            if reason == "ERZ CE Breakout":
                ep_p = float(self.prices.get("ERZ_PE") or 0)
                pe_c = max(float(self.levels.get("prev_erz_pe_iv") or 0), float(self.levels.get("today_erz_pe_iv") or 0))
                if pe_c > 0 and ep_p >= pe_c:
                    return False, f"Rule9: ERZ PE {ep_p:.1f} >= Combo {pe_c:.1f}"
            elif reason == "ERZ PE Breakout":
                ec_p = float(self.prices.get("ERZ_CE") or 0)
                ce_c = max(float(self.levels.get("prev_erz_ce_iv") or 0), float(self.levels.get("today_erz_ce_iv") or 0))
                if ce_c > 0 and ec_p >= ce_c:
                    return False, f"Rule9: ERZ CE {ec_p:.1f} >= Combo {ce_c:.1f}"
        if r.get("same_strike_opp_high_gate", True):
            brk_reasons = ("15m ORB Breakout", "15m ORB Breakdown", "TZ Breakout", "TZ Breakdown", "TZ Retest Breakout", "TZ Retest Breakdown", "ERZ CE Breakout", "ERZ PE Breakout")
            if reason in brk_reasons:
                ac_p = float(self.prices.get("ATM_CE") or 0)
                ap_p = float(self.prices.get("ATM_PE") or 0)
                ce_hi = max(self.atm_ce_session_high, max((c.high for c in self.hist_candles.get("ATM_CE", [])), default=0.0))
                pe_hi = max(self.atm_pe_session_high, max((c.high for c in self.hist_candles.get("ATM_PE", [])), default=0.0))
                if side == "BUY CE" and pe_hi > 0 and ac_p <= pe_hi:
                    return False, f"Rule10: ATM CE {ac_p:.1f} <= Opp PE High {pe_hi:.1f}"
                if side == "BUY PE" and ce_hi > 0 and ap_p <= ce_hi:
                    return False, f"Rule10: ATM PE {ap_p:.1f} <= Opp CE High {ce_hi:.1f}"
        if r.get("erz_mid_confirm_gate", True):
            ok_em, w_em = self._erz_mid_confirmation(side)
            if not ok_em:
                return False, f"Rule11: {w_em}"
        return True, "OK"

    def _ensure_erz_otm_instruments(self):
        lv = getattr(self, "levels", None) or {}
        insts = lv.setdefault("instruments", {})
        sts = lv.get("strikes") or {}
        ec_st = int(lv.get("erz_ce_strike") or 0)
        ep_st = int(lv.get("erz_pe_strike") or 0)
        if ec_st > 0 and "ERZ_OTM_PE" not in insts:
            info = sts.get(ec_st) or sts.get(str(ec_st)) or {}
            sid = str(info.get("pe_sec_id") or "")
            if sid:
                insts["ERZ_OTM_PE"] = {
                    "security_id": sid, "segment": "NSE_FNO", "strike": ec_st, "type": "PE",
                    "prev_close": round(float(info.get("pe_prev") or 0.0)),
                    "prev_high": round(float(info.get("pe_prev_high") or 0.0)),
                    "prev_low": round(float(info.get("pe_prev_low") or 0.0)),
                    "iv": 0.0,
                }
        if ep_st > 0 and "ERZ_OTM_CE" not in insts:
            info = sts.get(ep_st) or sts.get(str(ep_st)) or {}
            sid = str(info.get("ce_sec_id") or "")
            if sid:
                insts["ERZ_OTM_CE"] = {
                    "security_id": sid, "segment": "NSE_FNO", "strike": ep_st, "type": "CE",
                    "prev_close": round(float(info.get("ce_prev") or 0.0)),
                    "prev_high": round(float(info.get("ce_prev_high") or 0.0)),
                    "prev_low": round(float(info.get("ce_prev_low") or 0.0)),
                    "iv": 0.0,
                }

        if (not (insts.get("ERZ_OTM_PE") or {}).get("security_id") or not (insts.get("ERZ_OTM_CE") or {}).get("security_id")) and ec_st > 0 and ep_st > 0:
            import csv as _csv, glob as _glob
            exp = str(lv.get("expiry") or "")
            for cpath in _glob.glob("*.csv") + _glob.glob("/tmp/*.csv"):
                try:
                    with open(cpath, "r", encoding="utf-8", errors="ignore") as _f:
                        for row in _csv.DictReader(_f):
                            sym = (row.get("SEM_TRADING_SYMBOL") or row.get("SM_SYMBOL_NAME") or "").upper()
                            if not sym.startswith("NIFTY") or sym.startswith("NIFTYNXT") or sym.startswith("NIFTYIT"):
                                continue
                            if exp and exp not in str(row.get("SEM_EXPIRY_DATE") or ""):
                                continue
                            st_val = int(float(row.get("SEM_STRIKE_PRICE") or 0))
                            opt_t = (row.get("SEM_OPTION_TYPE") or "").upper()
                            sid = str(row.get("SEM_SMST_SECURITY_ID") or "").strip()
                            if st_val == ec_st and opt_t == "PE" and sid and "ERZ_OTM_PE" not in insts:
                                insts["ERZ_OTM_PE"] = {"security_id": sid, "segment": "NSE_FNO", "strike": ec_st, "type": "PE", "prev_close": 0.0, "prev_high": 0.0, "prev_low": 0.0, "iv": 0.0}
                            elif st_val == ep_st and opt_t == "CE" and sid and "ERZ_OTM_CE" not in insts:
                                insts["ERZ_OTM_CE"] = {"security_id": sid, "segment": "NSE_FNO", "strike": ep_st, "type": "CE", "prev_close": 0.0, "prev_high": 0.0, "prev_low": 0.0, "iv": 0.0}
                    if "ERZ_OTM_PE" in insts and "ERZ_OTM_CE" in insts:
                        break
                except Exception:
                    pass

    def _evaluate_erz_edge_only(self, spot: float, live_fut: float, atm_ce: float, atm_pe: float, erz_ce: float, erz_pe: float, open_trade):
        import sqlite3 as _sq
        now = datetime.now(IST)
        hm = now.strftime("%H:%M")
        td = now.strftime("%Y-%m-%d")

        if getattr(self, "_erz_track_date", "") != td:
            self._erz_track_date = td
            self._erz_ce_below_seen = False
            self._erz_pe_below_seen = False
            self._erz_ce_above_seen = False
            self._erz_pe_above_seen = False

        ce_edge = float(self.levels.get("prev_erz_ce_iv") or self.levels.get("erz_ce_iv") or 0.0)
        pe_edge = float(self.levels.get("prev_erz_pe_iv") or self.levels.get("erz_pe_iv") or 0.0)
        tot_rng = float(self.levels.get("erz_total_range") or 0.0)

        # Track whether ERZ CE / ERZ PE traded above or below their IV line
        if now.weekday() < 5 and "09:15" <= hm <= "15:30":
            if ce_edge > 0 and erz_ce > 0:
                if erz_ce <= (ce_edge + 5.0):
                    self._erz_ce_below_seen = True
                if erz_ce >= (ce_edge - 5.0):
                    self._erz_ce_above_seen = True
            if pe_edge > 0 and erz_pe > 0:
                if erz_pe <= (pe_edge + 5.0):
                    self._erz_pe_below_seen = True
                if erz_pe >= (pe_edge - 5.0):
                    self._erz_pe_above_seen = True

        # Manage active ERZ trade with -28 SL & 4-Stage Ratchet Trail
        if open_trade:
            ot = open_trade.get("option_type")
            cur_ltp = float(self.prices.get(f"EXEC_{ot}") or self.prices.get(f"ERZ_{ot}") or self.prices.get(f"ATM_{ot}") or 0.0)
            ent = float(open_trade.get("entry_price") or 0.0)
            sl = float(open_trade.get("sl_price") or 0.0)
            if cur_ltp > 0 and ent > 0:
                dyn_tgt = round(max(tot_rng + 15.0, ent + 80.0), 2) if tot_rng > 0 else round(ent + 80.0, 2)
                if cur_ltp >= dyn_tgt:
                    self.trader.close_trade(open_trade["id"], cur_ltp, "TOTAL_RANGE_TARGET")
                    return
                gain = round(cur_ltp - ent, 2)
                new_sl = sl
                be_flag = int(open_trade.get("breakeven_moved") or 0)
                if gain >= 15.0:
                    new_sl = max(new_sl, round(ent + 2.0, 2))
                    be_flag = 1
                if gain >= 25.0:
                    new_sl = max(new_sl, round(ent + 20.0, 2))
                if gain >= 40.0:
                    new_sl = max(new_sl, round(max(ent + 32.0, cur_ltp - 10.0), 2))
                if cur_ltp >= (dyn_tgt - 20.0):
                    new_sl = max(new_sl, round(cur_ltp - 5.0, 2))
                if new_sl > sl:
                    open_trade["sl_price"] = new_sl
                    open_trade["breakeven_moved"] = be_flag
                    if isinstance(getattr(self.trader, "open_trade", None), dict):
                        self.trader.open_trade["sl_price"] = new_sl
                        self.trader.open_trade["breakeven_moved"] = be_flag
                    if self.cfg.get("db_path"):
                        _c = _sq.connect(self.cfg["db_path"], timeout=10.0)
                        _c.execute("UPDATE paper_trades SET sl_price = ?, breakeven_moved = ? WHERE id = ?", (new_sl, be_flag, open_trade["id"]))
                        _c.commit()
                        _c.close()
                    self.trader.log_event("TRAIL", f"ERZ Ratchet Lock: SL -> {new_sl:.2f} (LTP {cur_ltp:.2f}, Gain {gain:+.1f} pts)")
            self.trader.on_tick(self.prices)
            return

        # Hard 1-Trade daily cap
        today_trades = self.trader.get_today_trades()
        max_auto = int(self.cfg.get("erz_edge_max_trades", 10))
        if len(today_trades) >= max_auto:
            self.active_signal = "DONE FOR DAY"
            self.trader.on_tick(self.prices)
            return

        erz_end = str(self.cfg.get("erz_edge_trade_end", "15:00"))
        if now.weekday() >= 5 or not ("09:18" <= hm <= erz_end):
            self.trader.on_tick(self.prices)
            return

        ec_hist = list(self.hist_candles.get("ERZ_CE") or [])
        ep_hist = list(self.hist_candles.get("ERZ_PE") or [])
        for b in ec_hist:
            if ce_edge > 0:
                if float(b.low) <= (ce_edge + 5.0):
                    self._erz_ce_below_seen = True
                if float(b.high) >= (ce_edge - 5.0):
                    self._erz_ce_above_seen = True
        for b in ep_hist:
            if pe_edge > 0:
                if float(b.low) <= (pe_edge + 5.0):
                    self._erz_pe_below_seen = True
                if float(b.high) >= (pe_edge - 5.0):
                    self._erz_pe_above_seen = True

        inst_ce = (self.levels.get("instruments") or {}).get("ERZ_CE") or {}
        inst_pe = (self.levels.get("instruments") or {}).get("ERZ_PE") or {}

        # Check closed 3m ERZ_CE candle crossing IV (UP -> Buy ERZ CE, DOWN -> Buy ERZ PE)
        if ec_hist and ce_edge > 0 and id(ec_hist[-1]) != getattr(self, "_last_erz_ce_bar_id", None):
            bar = ec_hist[-1]
            self._last_erz_ce_bar_id = id(bar)
            if (
                getattr(self, "_erz_ce_below_seen", False)
                and bar.close > bar.open
                and bar.close > ce_edge
                and erz_ce > ce_edge
                and min(float(bar.open), float(bar.low)) <= (ce_edge + 10.0)
            ):
                self._fire_erz_edge_trade("BUY CE", "CE", inst_ce, erz_ce, ce_edge, spot, live_fut, atm_ce, atm_pe, setup_name="ERZ CE IV Cross UP", trig_ltp=erz_ce)
                return
            if (
                getattr(self, "_erz_ce_above_seen", False)
                and bar.close < bar.open
                and bar.close < ce_edge
                and erz_ce < ce_edge
                and max(float(bar.open), float(bar.high)) >= (ce_edge - 10.0)
            ):
                self._fire_erz_edge_trade("BUY PE", "PE", inst_pe, erz_pe, ce_edge, spot, live_fut, atm_ce, atm_pe, setup_name="ERZ CE IV Break DOWN -> ERZ PE", trig_ltp=erz_ce)
                return

        # Check closed 3m ERZ_PE candle crossing IV (UP -> Buy ERZ PE, DOWN -> Buy ERZ CE)
        if ep_hist and pe_edge > 0 and id(ep_hist[-1]) != getattr(self, "_last_erz_pe_bar_id", None):
            bar = ep_hist[-1]
            self._last_erz_pe_bar_id = id(bar)
            if (
                getattr(self, "_erz_pe_below_seen", False)
                and bar.close > bar.open
                and bar.close > pe_edge
                and erz_pe > pe_edge
                and min(float(bar.open), float(bar.low)) <= (pe_edge + 10.0)
            ):
                self._fire_erz_edge_trade("BUY PE", "PE", inst_pe, erz_pe, pe_edge, spot, live_fut, atm_ce, atm_pe, setup_name="ERZ PE IV Cross UP", trig_ltp=erz_pe)
                return
            if (
                getattr(self, "_erz_pe_above_seen", False)
                and bar.close < bar.open
                and bar.close < pe_edge
                and erz_pe < pe_edge
                and max(float(bar.open), float(bar.high)) >= (pe_edge - 10.0)
            ):
                self._fire_erz_edge_trade("BUY CE", "CE", inst_ce, erz_ce, pe_edge, spot, live_fut, atm_ce, atm_pe, setup_name="ERZ PE IV Break DOWN -> ERZ CE", trig_ltp=erz_pe)
                return

        self.trader.on_tick(self.prices)

    def _fire_erz_edge_trade(self, side: str, opt_type: str, inst: dict, ltp: float, edge_lvl: float, spot: float, live_fut: float, atm_ce: float, atm_pe: float, setup_name: str = "", trig_ltp: float = 0.0):
        import sqlite3 as _sq
        strike = int(inst.get("strike") or 0)
        sec_id = str(inst.get("security_id") or "")
        if strike <= 0 or not sec_id or ltp <= 0:
            return
        self.levels["instruments"][f"EXEC_{opt_type}"] = {"security_id": sec_id, "segment": "NSE_FNO", "strike": strike, "type": opt_type}
        self.prices[f"EXEC_{opt_type}"] = ltp
        self.active_signal = side
        if opt_type == "CE":
            self.ce_state = "TRIGGERED"
        else:
            self.pe_state = "TRIGGERED"
        reason = setup_name or f"ERZ {opt_type} Edge IV Breakout"
        t_val = trig_ltp if trig_ltp > 0 else ltp
        spot_pat = classify_spot_3m(self.hist_candles.get("NIFTY_SPOT"))
        ms = str(self.levels.get("market_sentiment") or "")
        tot_rng = float(self.levels.get("erz_total_range") or 0.0)
        custom_sl = round(max(1.0, ltp - 28.0), 2)
        run_tgt = round(max(ltp + 100.0, (max(tot_rng + 15.0, ltp + 80.0)) if tot_rng > 0 else ltp + 100.0), 2)
        if hasattr(self.trader, "can_open_trade") and not self.trader.can_open_trade(side, reason):
            return None
        self.trader.log_event("SIGNAL", f"{side}! {reason} ({t_val:.1f} > {edge_lvl:.1f}) | Exec {strike} @ {ltp:.1f} | Spot {spot:.2f}")
        trade = self.trader.open_trade(
            side, opt_type, strike, sec_id, ltp, custom_sl=custom_sl,
            meta={
                "setup_reason": reason,
                "spot_pattern": spot_pat,
                "entry_spot": spot,
                "entry_synth_fut": live_fut,
                "entry_straddle_sum": round(atm_ce + atm_pe, 2),
                "market_sentiment": ms,
                "entry_pcr": float(self.levels.get("oi_pcr") or 0.0),
                "entry_chg_pcr": float(self.levels.get("oi_chg_pcr") or 0.0),
                "entry_pcr_trend": str(self.levels.get("oi_pcr_trend") or "FLAT"),
                "entry_max_pain": int(self.levels.get("oi_max_pain") or 0),
            },
        )
        if trade:
            trade["sl_price"] = custom_sl
            trade["target_price"] = run_tgt
            if isinstance(getattr(self.trader, "open_trade", None), dict):
                self.trader.open_trade["sl_price"] = custom_sl
                self.trader.open_trade["target_price"] = run_tgt
            if self.cfg.get("db_path"):
                _c = _sq.connect(self.cfg["db_path"], timeout=10.0)
                _c.execute("UPDATE paper_trades SET sl_price = ?, target_price = ? WHERE id = ?", (custom_sl, run_tgt, trade["id"]))
                _c.commit()
                _c.close()
        if self.notifier:
            qty = int(self.cfg.get("lot_size", 65)) * int(self.cfg.get("lots", 1))
            sl_p = trade["sl_price"] if trade else custom_sl
            tgt_p = trade["target_price"] if trade else run_tgt
            import threading as _th
            _th.Thread(target=self.notifier.alert_signal, args=(side, strike, opt_type, ltp, sl_p, tgt_p, qty, strike, t_val, edge_lvl, spot, bool(trade)), daemon=True).start()


    # ---------------- Isolated Manual Paper Trade Controls ----------------
    _MANUAL_ALLOWED_LEGS = ("ERZ_PE", "ERZ_CE", "ATM_PE", "ATM_CE", "ERZ_OTM_PE", "ERZ_OTM_CE")

    def _get_manual_total_range(self, fallback_tr: float = 0.0) -> float:
        tot_rng = float(self.levels.get("erz_total_range") or 0.0)
        if tot_rng <= 0:
            ec_s = float(self.levels.get("erz_ce_strike") or 0.0)
            ep_s = float(self.levels.get("erz_pe_strike") or 0.0)
            if ec_s > 0 and ep_s > 0:
                tot_rng = abs(ep_s - ec_s)
        if tot_rng <= 0 and fallback_tr > 0:
            tot_rng = float(fallback_tr)
        return tot_rng

    def _get_manual_live_ltp(self, trade: dict) -> float:
        if not trade:
            return 0.0
        leg_key = str(trade.get("leg_key") or "")
        sec_id = str(trade.get("security_id") or "")
        insts = self.levels.get("instruments") or {}
        if leg_key and str((insts.get(leg_key) or {}).get("security_id") or "") == sec_id:
            p = float(self.prices.get(leg_key) or 0.0)
            if p > 0:
                return p
        if sec_id:
            for k, v in list(insts.items()):
                if str((v or {}).get("security_id") or "") == sec_id:
                    p = float(self.prices.get(k) or 0.0)
                    if p > 0:
                        return p
        return float(self.prices.get(leg_key) or 0.0)

    def manual_enter(self, leg_key: str) -> dict:
        leg_key = str(leg_key or "").strip().upper()
        if leg_key not in self._MANUAL_ALLOWED_LEGS:
            return {"ok": False, "msg": f"Invalid leg: {leg_key}"}
        if self.trader.get_open_manual_trade():
            return {"ok": False, "msg": "Close the open manual trade first"}
        inst = (self.levels.get("instruments") or {}).get(leg_key) or {}
        strike = int(inst.get("strike") or 0)
        sec_id = str(inst.get("security_id") or "").strip()
        opt_type = str(inst.get("type") or ("PE" if leg_key.endswith("_PE") else "CE")).upper()
        if strike <= 0 or not sec_id:
            return {"ok": False, "msg": f"{leg_key} contract not hydrated yet"}
        ltp = float(self.prices.get(leg_key) or 0.0)
        if ltp <= 0:
            return {"ok": False, "msg": f"No live LTP for {strike} {opt_type} yet"}
        tot_rng = self._get_manual_total_range()
        spot = float(self.prices.get("NIFTY_SPOT") or 0.0)
        trade = self.trader.open_manual_trade(leg_key, opt_type, strike, sec_id, ltp, tot_rng=tot_rng, entry_spot=spot)
        if not trade:
            return {"ok": False, "msg": "Manual trade could not be opened (one already open)"}
        return {"ok": True, "msg": f"Manual BUY {strike} {opt_type} @ ₹{trade['entry_price']:.2f}", "trade": trade}

    def manual_exit(self, trade_id=None) -> dict:
        trade = self.trader.get_open_manual_trade()
        if not trade:
            return {"ok": False, "msg": "No open manual trade"}
        if trade_id is not None:
            try:
                if int(trade_id) != int(trade["id"]):
                    return {"ok": False, "msg": "Manual trade already changed/closed"}
            except Exception:
                return {"ok": False, "msg": "Invalid trade_id"}
        cur_ltp = self._get_manual_live_ltp(trade)
        exit_p = cur_ltp if cur_ltp > 0 else float(trade["entry_price"])
        closed = self.trader.close_manual_trade(trade["id"], exit_p, "MANUAL_EXIT")
        if not closed:
            return {"ok": False, "msg": "Manual trade already closed"}
        return {"ok": True, "msg": f"Exited {closed['strike']} {closed['option_type']} @ ₹{closed['exit_price']:.2f} (₹{closed['pnl']:+.2f})", "trade": closed}

    def _manage_manual_trades(self):
        t = self.trader.get_open_manual_trade()
        if not t:
            return
        cur_ltp = self._get_manual_live_ltp(t)
        ent = float(t.get("entry_price") or 0.0)
        sl = float(t.get("sl_price") or 0.0)
        if cur_ltp <= 0 or ent <= 0:
            return

        sq_hm = str(self.cfg.get("squareoff_time", "15:15"))
        now_hm = datetime.now(IST).strftime("%H:%M")
        entry_hm = str(t.get("entry_time") or "")[:5]
        # Auto square-off at 15:15 IST only for trades entered before squareoff_time
        # (so after-hours test trades remain open until manual exit / SL / TGT)
        if entry_hm and entry_hm < sq_hm and now_hm >= sq_hm:
            self.trader.close_manual_trade(t["id"], cur_ltp, "EOD_SQUAREOFF")
            return

        tot_rng = self._get_manual_total_range(fallback_tr=float(t.get("entry_tr") or 0.0))
        dyn_tgt = round(max(tot_rng + 15.0, ent + 80.0), 2) if tot_rng > 0 else round(ent + 80.0, 2)
        if cur_ltp >= dyn_tgt:
            self.trader.close_manual_trade(t["id"], cur_ltp, "TOTAL_RANGE_TARGET")
            return

        gain = round(cur_ltp - ent, 2)
        new_sl = sl
        be_flag = int(t.get("breakeven_moved") or 0)
        if gain >= 15.0:
            new_sl = max(new_sl, round(ent + 2.0, 2))
            be_flag = 1
        if gain >= 25.0:
            new_sl = max(new_sl, round(ent + 20.0, 2))
        if gain >= 40.0:
            new_sl = max(new_sl, round(max(ent + 32.0, cur_ltp - 10.0), 2))
        if cur_ltp >= (dyn_tgt - 20.0):
            new_sl = max(new_sl, round(cur_ltp - 5.0, 2))

        cur_mfe = float(t.get("mfe_pts") or 0.0)
        cur_mae = float(t.get("mae_pts") or 0.0)
        new_mfe = max(cur_mfe, round(max(0.0, cur_ltp - ent), 2))
        new_mae = max(cur_mae, round(max(0.0, ent - cur_ltp), 2))
        sl_raised = new_sl > sl
        if sl_raised or new_mfe > cur_mfe or new_mae > cur_mae:
            self.trader.update_manual_trade_risk(
                t["id"], new_sl, be_flag, new_mfe, new_mae,
                sl_raised=sl_raised, ltp=cur_ltp, gain_pts=gain,
            )

        if cur_ltp <= new_sl:
            self.trader.close_manual_trade(t["id"], cur_ltp, "SL_HIT")

    def _brain_copilot_allows(self, side: str, reason: str = ""):
        brain = getattr(self, "brain", None)
        if brain is None or not hasattr(brain, "check_copilot_veto"):
            return True, "OK"
        return brain.check_copilot_veto(side, reason)

    def evaluate_strategy(self):
        if getattr(self, "trader", None) is not None:
            self.trader.brain_veto_fn = self._brain_copilot_allows
        import threading
        try:
            self._manage_manual_trades()
        except Exception as _me:
            self.trader.log_event("WARN", f"Manual monitor error: {_me}")
        spot = self.prices.get("NIFTY_SPOT", 0.0)
        atm_ce, atm_pe = self.prices.get("ATM_CE", 0.0), self.prices.get("ATM_PE", 0.0)
        erz_ce, erz_pe = self.prices.get("ERZ_CE", 0.0), self.prices.get("ERZ_PE", 0.0)
        if spot <= 0:
            return

        open_trade = self.trader.get_open_trade()
        if getattr(self, "_had_open_trade", False) and not open_trade:
            self.ce_state, self.pe_state, self.active_signal = "IDLE", "IDLE", "WAITING"
            self._cooldown_until = datetime.now(IST).timestamp() + float(self.cfg.get("reentry_cooldown_sec", 5))
        self._had_open_trade = bool(open_trade)

        atm_strike = float(self.levels["atm_strike"])
        live_fut = float(round(atm_strike + (round(atm_ce) - round(atm_pe)))) if (atm_ce > 0 and atm_pe > 0) else float(round(spot))
        now_hm = datetime.now(IST).strftime("%H:%M")

        if min(spot, atm_ce, atm_pe, erz_ce, erz_pe) <= 0:
            return

        self.levels["synthetic_future"] = live_fut
        if not getattr(self, "_open_fut_locked", False) and "09:15" <= now_hm <= "15:30":
            self._open_fut_locked = True
            if "09:15" <= now_hm <= "09:18" or float(self.levels.get("today_erz_ce_iv") or 0.0) <= 0:
                self.levels["today_erz_ce_iv"] = float(round(max(10.0, live_fut - float(self.levels["erz_ce_strike"]))))
            if "09:15" <= now_hm <= "09:18" or float(self.levels.get("today_erz_pe_iv") or 0.0) <= 0:
                self.levels["today_erz_pe_iv"] = float(round(max(10.0, float(self.levels["erz_pe_strike"]) - live_fut)))
        self.levels["live_straddle_mid"] = round((atm_ce + atm_pe) / 2.0, 2)
        # v2.5: Watch-Only OPEN-DRIVE (09:16:30–09:28:00) shadow logger (zero impact on active ERZ engine)
        if bool(self.cfg.get("open_drive_watch_only", True)):
            try:
                if getattr(self, "open_drive", None) is None:
                    self.open_drive = OpenDriveWatch(self.cfg)
                _od_events = self.open_drive.on_tick(spot, live_fut, atm_ce, atm_pe, erz_ce, erz_pe, self.levels)
                self.levels["open_drive"] = self.open_drive.to_dict()
                for _odev in _od_events:
                    self.trader.log_event(_odev["level"], _odev["msg"])
                    if _odev.get("tg_msg") and self.notifier and bool(self.cfg.get("open_drive_tg_alert", True)) and hasattr(self.notifier, "send_async"):
                        self.notifier.send_async(_odev["tg_msg"])
            except Exception:
                pass
        if not float(self.levels.get("straddle_mid") or 0) and float(self.levels.get("straddle_sum") or 0) > 0:
            self.levels["straddle_mid"] = float(round(float(self.levels["straddle_sum"]) / 2.0))
        self.levels["live_straddle_sum"] = round(atm_ce + atm_pe, 2)
        tz_hi_tmp, tz_lo_tmp = float(self.levels.get("tz_high") or 0), float(self.levels.get("tz_low") or 0)
        market_sentiment = classify_market_sentiment(
            spot, live_fut, atm_strike, tz_hi_tmp, tz_lo_tmp, atm_ce, atm_pe, self.hist_candles.get("NIFTY_SPOT")
        )
        self.levels["market_sentiment"] = market_sentiment
        now_dt = datetime.now(IST)
        td_ev = now_dt.strftime("%Y-%m-%d")
        if getattr(self, "_day_tracker_date", "") != td_ev:
            self._day_tracker_date = td_ev
            self.day_open_spot = self.day_high_spot = self.day_low_spot = 0.0
            self.open_put_wall = self.open_call_wall = 0
        if now_dt.weekday() < 5 and "09:15" <= now_hm <= "15:30":
            if self.day_open_spot <= 0:
                self.day_open_spot = spot
            self.day_high_spot = max(self.day_high_spot, spot) if self.day_high_spot > 0 else spot
            self.day_low_spot = min(self.day_low_spot, spot) if self.day_low_spot > 0 else spot
        day_rng = round(self.day_high_spot - self.day_low_spot, 1) if (self.day_high_spot > 0 and self.day_low_spot > 0) else 0.0
        exp_mv = float(self.levels.get("straddle_sum") or self.levels.get("erz_total_range") or 300.0)
        fuel_pct = round((day_rng / exp_mv) * 100.0, 1) if exp_mv > 0 else 0.0
        net_oi = float(self.levels.get("oi_net_diff_cr") or 0.0)
        cpcr_v = float(self.levels.get("oi_chg_pcr") or 0.0)
        pcr_v = float(self.levels.get("oi_pcr") or 0.0)
        wshift = str(self.levels.get("oi_wall_shift") or "STEADY")
        oi_bull = (cpcr_v >= 1.35) or (net_oi >= 3.0) or (("PUT WALL UP" in wshift or "CALL WALL UP" in wshift) and net_oi >= 0 and cpcr_v >= 1.0)
        oi_bear = ((cpcr_v != 0 and cpcr_v <= 0.70)) or (net_oi <= -3.0) or (("CALL WALL DN" in wshift or "PUT WALL DN" in wshift) and net_oi <= 0 and (cpcr_v == 0 or cpcr_v <= 1.0))
        sp_vs_atm = round(spot - atm_strike, 1)
        sp_up = (spot > atm_strike) or (self.day_open_spot > 0 and (spot - self.day_open_spot) >= 25.0)
        sp_dn = (spot < atm_strike) or (self.day_open_spot > 0 and (spot - self.day_open_spot) <= -25.0)
        if pcr_v == 0 and cpcr_v == 0 and net_oi == 0:
            t_lbl, t_tone = "WAITING FOR OI FLOW", "amber"
            t_rsn = "Waiting for Option Chain OI snapshot..."
        elif oi_bull and sp_up:
            t_lbl, t_tone = "STRONG BULLISH TREND", "green"
            t_rsn = f"Spot & OI aligned UP | Puts ahead {net_oi:+.2f}Cr | Chg-PCR {cpcr_v:.2f} | {wshift}"
        elif oi_bull and sp_dn:
            t_lbl, t_tone = "BULLISH DIVERGENCE (OI UP)", "green"
            t_rsn = f"Spot down ({sp_vs_atm:+.0f} vs ATM), but Put writers defending ({net_oi:+.2f}Cr, Chg-PCR {cpcr_v:.2f}) — avoid PE, watch CE"
        elif oi_bear and sp_dn:
            t_lbl, t_tone = "STRONG BEARISH TREND", "red"
            t_rsn = f"Spot & OI aligned DOWN | Calls ahead {abs(net_oi):.2f}Cr | Chg-PCR {cpcr_v:.2f} | {wshift}"
        elif oi_bear and sp_up:
            t_lbl, t_tone = "BEARISH DIVERGENCE (OI DN)", "red"
            t_rsn = f"Spot up ({sp_vs_atm:+.0f} vs ATM), but Call writers capping ({net_oi:+.2f}Cr, Chg-PCR {cpcr_v:.2f}) — avoid chasing CE"
        else:
            t_lbl, t_tone = "SIDEWAYS / CHOPPY", "amber"
            t_rsn = f"Mixed Spot & OI | Net OI {net_oi:+.2f}Cr | Chg-PCR {cpcr_v:.2f} | {wshift}"
        self.levels["day_range_pts"] = day_rng
        self.levels["day_expected_pts"] = round(exp_mv, 1)
        self.levels["day_fuel_pct"] = fuel_pct
        self.levels["day_trend_label"] = t_lbl
        self.levels["day_trend_tone"] = t_tone
        self.levels["day_trend_reason"] = t_rsn
        if (datetime.now(IST).timestamp() - getattr(self, "_last_oi_poll_ts", 0.0)) >= 60.0:
            threading.Thread(target=self._poll_option_chain_oi, daemon=True).start()
        try:
            if hasattr(self, "brain") and (bool(self.cfg.get("brain_watch_only", True)) or bool(self.cfg.get("auto_brain_mode", False))):
                if self.cfg.get("db_path"):
                    self.brain.hydrate_from_db(self.cfg["db_path"], td_ev, self.levels)
                brain_snap = self.brain.update(spot, live_fut, self.levels, now_hm, td_ev, is_weekday=(now_dt.weekday() < 5))
                self.levels["brain"] = brain_snap
                self.levels["day_range_pts"] = brain_snap["day_range"]
                self.levels["day_expected_pts"] = brain_snap["exp_range"]
                self.levels["day_fuel_pct"] = brain_snap["fuel_pct"]
                self.levels["day_trend_label"] = brain_snap["bias"] + " · " + brain_snap["action"]
                self.levels["day_trend_tone"] = brain_snap["tone"]
                self.levels["day_trend_reason"] = brain_snap["story"]
                _watch_only = bool(self.cfg.get("brain_watch_only", True)) and not bool(self.cfg.get("auto_brain_mode", False))
                if now_dt.weekday() < 5 and "09:15" <= now_hm <= "15:30":
                    if self.brain.should_alert_shift():
                        self.trader.log_event("BRAIN", f"[{'WATCH' if _watch_only else 'AUTO'}] {brain_snap['bias']} | {brain_snap['action']} @ {spot:.1f} — {brain_snap['story']}")
                        if self.notifier and hasattr(self.notifier, "alert_brain_shift"):
                            self.notifier.alert_brain_shift(
                                brain_snap["bias"], brain_snap["action"], spot, brain_snap["story"],
                                brain_snap["fuel_pct"], brain_snap["room_up"], brain_snap["room_dn"],
                                brain_snap["next_res"], brain_snap["next_sup"],
                                co_pilot=bool(self.cfg.get("brain_co_pilot_only", True)),
                                watch_only=_watch_only,
                            )
                    if _watch_only:
                        _sp_hist = list(self.hist_candles.get("NIFTY_SPOT") or [])
                        _wsig = self.brain.check_entry_signal(spot, live_fut, atm_ce, atm_pe, erz_ce, erz_pe, self.levels, _sp_hist, now_hm)
                        if _wsig:
                            _wside, _wot, _wsetup = _wsig
                            _inst_map = self.levels.get("instruments") or {}
                            _wkey = f"{str(self.cfg.get('brain_exec_leg', 'ERZ')).upper()}_{_wot}"
                            _winst = _inst_map.get(_wkey) or _inst_map.get(f"ATM_{_wot}") or {}
                            _wltp = float(self.prices.get(_wkey) or self.prices.get(f"ATM_{_wot}") or 0.0)
                            _wstrike = int(_winst.get("strike") or 0)
                            if _wstrike > 0 and _wltp > 0:
                                _srec = self.brain.record_shadow_call(
                                    _wside, _wot, _wstrike, _wltp, spot, _wsetup,
                                    now_dt.timestamp(), now_dt.strftime("%H:%M:%S"),
                                )
                                if _srec:
                                    self.levels["brain"] = self.brain.to_dict()
                                    self.trader.log_event(
                                        "BRAIN-WATCH",
                                        f"[WATCH ONLY] Would {_wside} {_wstrike} {_wot} @ {_wltp:.2f} | {_wsetup} | Spot {spot:.1f} | Fuel {_srec['fuel_pct']:.0f}% | Room {_srec['room_pts']:.0f}pt",
                                    )
                                    if self.notifier and hasattr(self.notifier, "alert_brain_watch_call"):
                                        self.notifier.alert_brain_watch_call(
                                            _wside, _wstrike, _wot, _wltp, spot, _wsetup,
                                            _srec["fuel_pct"], _srec["room_pts"], _srec["wall"],
                                        )
        except Exception as _be:
            self.trader.log_event("WARN", f"NiftyBrain watch error: {_be}")
        if bool(self.cfg.get("erz_edge_only_mode", True)):
            self._evaluate_erz_edge_only(spot, live_fut, atm_ce, atm_pe, erz_ce, erz_pe, open_trade)
            return

        qty = int(self.cfg.get("lot_size", 65)) * int(self.cfg.get("lots", 1))
        ep_hist, ec_hist = list(self.hist_candles["ERZ_PE"]), list(self.hist_candles["ERZ_CE"])
        tz_hi, tz_lo = float(self.levels.get("tz_high") or 0), float(self.levels.get("tz_low") or 0)

        if tz_hi > 0 and spot > tz_hi:
            self._tz_up_broken = True
        if tz_lo > 0 and spot < tz_lo:
            self._tz_dn_broken = True
        if getattr(self, "_tz_up_broken", False) and tz_lo <= spot <= tz_hi:
            self._tz_up_retest = True
        if getattr(self, "_tz_dn_broken", False) and tz_lo <= spot <= tz_hi:
            self._tz_dn_retest = True

        in_window = self._in_trade_window()
        now_ts = datetime.now(IST).timestamp()
        warmup_ok = (now_ts - getattr(self, "_started_ts", 0.0)) >= 30.0 or float(self.levels.get("oi_pcr") or 0.0) > 0
        cooldown_ok = warmup_ok and (now_ts >= getattr(self, "_cooldown_until", 0))

        pe_combo = max(float(self.levels.get("prev_erz_pe_iv") or 0), float(self.levels.get("today_erz_pe_iv") or 0))
        ce_combo = max(float(self.levels.get("prev_erz_ce_iv") or 0), float(self.levels.get("today_erz_ce_iv") or 0))

        tz_pe_break = (not getattr(self, "_tz_dn_traded", False)) and tz_lo > 0 and spot < tz_lo and live_fut < tz_lo
        tz_ce_break = (not getattr(self, "_tz_up_traded", False)) and tz_hi > 0 and spot > tz_hi and live_fut > tz_hi

        tz_pe_bounce = getattr(self, "_tz_dn_retest", False) and tz_lo > 0 and spot < tz_lo and live_fut < tz_lo
        tz_ce_bounce = getattr(self, "_tz_up_retest", False) and tz_hi > 0 and spot > tz_hi and live_fut > tz_hi

        bep_hi, bep_lo = float(self.levels.get("bep_upper") or 0), float(self.levels.get("bep_lower") or 0)
        if getattr(self, "_bep_hi_rev_traded", False) and bep_hi > 0 and spot < (bep_hi - 60.0):
            self._bep_hi_rev_traded = False
            self._bep_hi_touched = False
        if getattr(self, "_bep_lo_rev_traded", False) and bep_lo > 0 and spot > (bep_lo + 60.0):
            self._bep_lo_rev_traded = False
            self._bep_lo_touched = False

        if bep_hi > 0 and spot >= (bep_hi - 15.0):
            self._bep_hi_touched = True
        if bep_lo > 0 and spot <= (bep_lo + 15.0):
            self._bep_lo_touched = True

        bep_hi_rev = getattr(self, "_bep_hi_touched", False) and (not getattr(self, "_bep_hi_rev_traded", False)) and bep_hi > 0 and spot < (bep_hi - 20.0) and live_fut <= (spot + 10.0)
        bep_lo_rev = getattr(self, "_bep_lo_touched", False) and (not getattr(self, "_bep_lo_rev_traded", False)) and bep_lo > 0 and spot > (bep_lo + 20.0) and live_fut >= (spot - 10.0)

        bep_pts = float(self.levels.get("bep_points") or 0)
        s_mid = float(self.levels.get("straddle_mid") or 0)
        s_sum = float(self.levels.get("straddle_sum") or 0)
        inst_map = self.levels.get("instruments") or {}
        ce_inst = inst_map.get("ATM_CE") or {}
        pe_inst = inst_map.get("ATM_PE") or {}
        ce_sup_lvls = [v for v in (bep_pts, s_mid, float(ce_inst.get("prev_low") or 0), float(ce_inst.get("prev_high") or 0)) if v > 0]
        pe_sup_lvls = [v for v in (bep_pts, s_mid, float(pe_inst.get("prev_low") or 0), float(pe_inst.get("prev_high") or 0)) if v > 0]
        ce_res_lvls = [v for v in (bep_pts, s_sum, float(ce_inst.get("prev_high") or 0), float(ce_inst.get("prev_low") or 0)) if v > 0]
        pe_res_lvls = [v for v in (bep_pts, s_sum, float(pe_inst.get("prev_high") or 0), float(pe_inst.get("prev_low") or 0)) if v > 0]

        opt_ce_sup_rev = False
        opt_ce_rej_rev = False
        ac_hist = list(self.hist_candles.get("ATM_CE") or [])
        if ac_hist:
            ac_c = ac_hist[-1]
            if id(ac_c) != getattr(self, "_last_ac_rev_id", None):
                if ac_c.close > ac_c.open and any(ac_c.low <= lv * 1.01 and ac_c.close > lv for lv in ce_sup_lvls):
                    opt_ce_sup_rev = True
                    self._last_ac_rev_id = id(ac_c)
                elif ac_c.close < ac_c.open and any(ac_c.high >= lv * 0.99 and ac_c.close < lv for lv in ce_res_lvls):
                    opt_ce_rej_rev = True
                    self._last_ac_rev_id = id(ac_c)

        opt_pe_sup_rev = False
        opt_pe_rej_rev = False
        ap_hist = list(self.hist_candles.get("ATM_PE") or [])
        if ap_hist:
            ap_c = ap_hist[-1]
            if id(ap_c) != getattr(self, "_last_ap_rev_id", None):
                if ap_c.close > ap_c.open and any(ap_c.low <= lv * 1.01 and ap_c.close > lv for lv in pe_sup_lvls):
                    opt_pe_sup_rev = True
                    self._last_ap_rev_id = id(ap_c)
                elif ap_c.close < ap_c.open and any(ap_c.high >= lv * 0.99 and ap_c.close < lv for lv in pe_res_lvls):
                    opt_pe_rej_rev = True
                    self._last_ap_rev_id = id(ap_c)

        spot_pat = classify_spot_3m(self.hist_candles.get("NIFTY_SPOT"))
        wzr_ce = float(self.levels.get("wzr_ce_strike") or 0)
        wzr_pe = float(self.levels.get("wzr_pe_strike") or 0)

        if getattr(self, "_wzr_lo_rev_traded", False) and wzr_ce > 0 and spot > (wzr_ce + 60.0):
            self._wzr_lo_rev_traded = False
            self._wzr_lo_touched = False
        if getattr(self, "_wzr_hi_rev_traded", False) and wzr_pe > 0 and spot < (wzr_pe - 60.0):
            self._wzr_hi_rev_traded = False
            self._wzr_hi_touched = False

        if wzr_ce > 0 and spot <= (wzr_ce + 15.0):
            self._wzr_lo_touched = True
        if wzr_pe > 0 and spot >= (wzr_pe - 15.0):
            self._wzr_hi_touched = True

        wzr_lo_rev = (
            getattr(self, "_wzr_lo_touched", False)
            and (not getattr(self, "_wzr_lo_rev_traded", False))
            and wzr_ce > 0
            and wzr_ce < spot <= (wzr_ce + 45.0)
            and spot_pat in ("BULL_MARUBOZU", "BULL_ENGULF", "HAMMER")
            and live_fut > (spot + 10.0)
        )
        wzr_hi_rev = (
            getattr(self, "_wzr_hi_touched", False)
            and (not getattr(self, "_wzr_hi_rev_traded", False))
            and wzr_pe > 0
            and (wzr_pe - 45.0) <= spot < wzr_pe
            and spot_pat in ("BEAR_MARUBOZU", "BEAR_ENGULF", "SHOOTING_STAR")
            and live_fut < (spot - 10.0)
        )

        wzr_lo_floor_mute = (wzr_ce > 0 and wzr_ce <= spot <= (wzr_ce + 25.0))
        wzr_hi_ceil_mute = (wzr_pe > 0 and (wzr_pe - 25.0) <= spot <= wzr_pe)

        pe_edge_low = min([v for v in (float(self.levels.get("prev_erz_pe_iv") or 0), float(self.levels.get("today_erz_pe_iv") or 0), float(self.levels.get("erz_pe_iv") or 0)) if v > 0], default=0.0)
        ce_edge_low = min([v for v in (float(self.levels.get("prev_erz_ce_iv") or 0), float(self.levels.get("today_erz_ce_iv") or 0), float(self.levels.get("erz_ce_iv") or 0)) if v > 0], default=0.0)
        pe_erz_break = (pe_combo > 0 and erz_pe > pe_combo and live_fut < atm_strike and (tz_lo <= 0 or spot < tz_lo or (ce_edge_low > 0 and erz_ce < ce_edge_low)))
        ce_erz_break = (ce_combo > 0 and erz_ce > ce_combo and live_fut > atm_strike and (tz_hi <= 0 or spot > tz_hi or (pe_edge_low > 0 and erz_pe < pe_edge_low)))
        if getattr(self, "_tz_lo_rev_traded", False) and tz_lo > 0 and spot > (tz_lo + 60):
            self._tz_lo_rev_traded = self._tz_lo_touched = False
        if getattr(self, "_tz_hi_rev_traded", False) and tz_hi > 0 and spot < (tz_hi - 60):
            self._tz_hi_rev_traded = self._tz_hi_touched = False
        if tz_lo > 0 and tz_lo - 15 <= spot <= tz_lo + 20:
            self._tz_lo_touched = True
        if tz_hi > 0 and tz_hi - 20 <= spot <= tz_hi + 15:
            self._tz_hi_touched = True
        tz_lo_rev = getattr(self, "_tz_lo_touched", False) and not getattr(self, "_tz_lo_rev_traded", False) and tz_lo > 0 and tz_lo < spot <= (tz_lo + 40) and spot_pat in ("BULL_MARUBOZU", "BULL_ENGULF", "HAMMER", "BULL_BAR")
        tz_hi_rev = getattr(self, "_tz_hi_touched", False) and not getattr(self, "_tz_hi_rev_traded", False) and tz_hi > 0 and (tz_hi - 40) <= spot < tz_hi and spot_pat in ("BEAR_MARUBOZU", "BEAR_ENGULF", "SHOOTING_STAR", "BEAR_BAR")
        ep_hi = float((inst_map.get("ERZ_PE") or {}).get("prev_high") or 0)
        ec_hi = float((inst_map.get("ERZ_CE") or {}).get("prev_high") or 0)
        erz_pe_hi_rej = bool(ep_hist and ep_hi > 0 and id(ep_hist[-1]) != getattr(self, "_last_ep_rej_id", None) and ep_hist[-1].close < ep_hist[-1].open and ep_hist[-1].high >= ep_hi - 5 and ep_hist[-1].close < ep_hi and spot_pat in ("BULL_MARUBOZU", "BULL_ENGULF", "HAMMER", "BULL_BAR"))
        if erz_pe_hi_rej:
            self._last_ep_rej_id = id(ep_hist[-1])
        erz_ce_hi_rej = bool(ec_hist and ec_hi > 0 and id(ec_hist[-1]) != getattr(self, "_last_ec_rej_id", None) and ec_hist[-1].close < ec_hist[-1].open and ec_hist[-1].high >= ec_hi - 5 and ec_hist[-1].close < ec_hi and spot_pat in ("BEAR_MARUBOZU", "BEAR_ENGULF", "SHOOTING_STAR", "BEAR_BAR"))
        if erz_ce_hi_rej:
            self._last_ec_rej_id = id(ec_hist[-1])
        ep_lo = float((inst_map.get("ERZ_PE") or {}).get("prev_low") or 0)
        ec_lo = float((inst_map.get("ERZ_CE") or {}).get("prev_low") or 0)
        erz_ce_lo_rec = bool(ec_hist and ec_lo > 0 and id(ec_hist[-1]) != getattr(self, "_last_ec_rec_id", None) and ec_hist[-1].close > ec_hist[-1].open and ec_hist[-1].low <= ec_lo + 5 and ec_hist[-1].close > ec_lo and spot_pat in ("BULL_MARUBOZU", "BULL_ENGULF", "HAMMER", "BULL_BAR"))
        if erz_ce_lo_rec:
            self._last_ec_rec_id = id(ec_hist[-1])
        erz_pe_lo_rec = bool(ep_hist and ep_lo > 0 and id(ep_hist[-1]) != getattr(self, "_last_ep_rec_id", None) and ep_hist[-1].close > ep_hist[-1].open and ep_hist[-1].low <= ep_lo + 5 and ep_hist[-1].close > ep_lo and spot_pat in ("BEAR_MARUBOZU", "BEAR_ENGULF", "SHOOTING_STAR", "BEAR_BAR"))
        if erz_pe_lo_rec:
            self._last_ep_rec_id = id(ep_hist[-1])

        piv_pe_reason = ""
        piv_ce_reason = ""
        cpr_map = ((inst_map.get("NIFTY_SPOT") or {}).get("cpr") or {})
        sp_hist = list(self.hist_candles.get("NIFTY_SPOT") or [])
        if sp_hist and cpr_map:
            sc = sp_hist[-1]
            piv_pe_used = getattr(self, "_piv_pe_used", {})
            piv_ce_used = getattr(self, "_piv_ce_used", {})
            for plbl, pkey in (("R4", "r4"), ("R3", "r3"), ("R2", "r2"), ("R1", "r1")):
                plvl = float(cpr_map.get(pkey) or 0)
                if plvl > 0 and plbl in piv_pe_used and spot < (plvl - 60.0):
                    del piv_pe_used[plbl]
            for plbl, pkey in (("S4", "s4"), ("S3", "s3"), ("S2", "s2"), ("S1", "s1")):
                plvl = float(cpr_map.get(pkey) or 0)
                if plvl > 0 and plbl in piv_ce_used and spot > (plvl + 60.0):
                    del piv_ce_used[plbl]
            if id(sc) != getattr(self, "_last_piv_bar_id", None):
                self._last_piv_bar_id = id(sc)
                if sc.close < sc.open and spot_pat in ("BEAR_MARUBOZU", "BEAR_ENGULF", "SHOOTING_STAR", "BEAR_BAR"):
                    for plbl, pkey in (("R4", "r4"), ("R3", "r3"), ("R2", "r2"), ("R1", "r1")):
                        plvl = float(cpr_map.get(pkey) or 0)
                        if plvl > 0 and plbl not in piv_pe_used and sc.high >= (plvl - 4.0) and sc.close < plvl and sc.open <= (plvl + 6.0):
                            piv_pe_reason = f"Pivot {plbl} Rejection"
                            self._piv_pe_hit_lbl = plbl
                            break
                elif sc.close > sc.open and spot_pat in ("BULL_MARUBOZU", "BULL_ENGULF", "HAMMER", "BULL_BAR"):
                    for plbl, pkey in (("S4", "s4"), ("S3", "s3"), ("S2", "s2"), ("S1", "s1")):
                        plvl = float(cpr_map.get(pkey) or 0)
                        if plvl > 0 and plbl not in piv_ce_used and sc.low <= (plvl + 4.0) and sc.close > plvl and sc.open >= (plvl - 6.0):
                            piv_ce_reason = f"Pivot {plbl} Reversal"
                            self._piv_ce_hit_lbl = plbl
                            break

        if in_window and not open_trade and cooldown_ok and (not wzr_lo_floor_mute) and (self.upper_bep_absorbed or pe_erz_break or tz_pe_break or tz_pe_bounce or bep_hi_rev or wzr_hi_rev or opt_pe_sup_rev or opt_ce_rej_rev or tz_hi_rev or erz_ce_hi_rej or erz_pe_lo_rec or bool(piv_pe_reason)) and self.pe_state != "TRIGGERED":
            reason = (piv_pe_reason if piv_pe_reason else "WZR Resistance Reversal" if wzr_hi_rev else "ERZ CE PrevHigh Rejection" if erz_ce_hi_rej else "ERZ PE Prev Low Reclaim" if erz_pe_lo_rec else "TZ High Reversal" if tz_hi_rev else "Straddle Sum Rejection" if opt_ce_rej_rev else "ATM PE Support Reversal" if opt_pe_sup_rev else "BEP High Reversal" if bep_hi_rev else "TZ Retest Breakdown" if tz_pe_bounce else "TZ Breakdown" if tz_pe_break else "15m ORB Breakdown" if self.upper_bep_absorbed else "ERZ PE Breakout")
            if now_ts < self._reject_until.get(("BUY PE", reason), 0.0):
                self.trader.on_tick(self.prices)
                return
            exec_leg = self._resolve_live_exec_leg("PE", spot)
            exec_ltp = exec_leg["ltp"]
            ok7, w7 = self._passes_7_rules("BUY PE", reason, spot, live_fut, exec_leg)
            if not ok7:
                self.pe_state = "IDLE"
                self._reject_until[("BUY PE", reason)] = now_ts + 15.0
                self.trader.log_event("FILTER", f"Blocked PE ({reason}): {w7}")
                self.trader.on_tick(self.prices)
                return
            if datetime.now(IST).timestamp() < getattr(self, "_reject_until", {}).get(("BUY PE", reason), 0.0):
                self.trader.on_tick(self.prices); return
            pe_brk = round(ep_hist[-1].high, 2) if ep_hist else erz_pe
            if hasattr(self.trader, "can_open_trade") and not self.trader.can_open_trade('BUY PE', reason):
                self.trader.on_tick(self.prices)
                return
            self.pe_state, self.upper_bep_absorbed, self.active_signal = "TRIGGERED", False, "BUY PE"
            if piv_pe_reason:
                self._piv_pe_used = getattr(self, "_piv_pe_used", {})
                self._piv_pe_used[getattr(self, "_piv_pe_hit_lbl", "R1")] = True
            elif wzr_hi_rev:
                self._wzr_hi_rev_traded = True
            elif tz_hi_rev:
                self._tz_hi_rev_traded = True
            elif bep_hi_rev:
                self._bep_hi_rev_traded = True
            else:
                self._tz_dn_traded = True
            if tz_pe_bounce:
                self._tz_dn_retest = False
            self.trader.log_event("SIGNAL", f"BUY PE! {reason} | {market_sentiment} | Spot {spot:.2f} ({spot_pat}) | ERZ PE {erz_pe:.2f}")
            trade = self.trader.open_trade(
                "BUY PE", "PE", exec_leg["strike"], exec_leg["security_id"], exec_ltp,
                meta={
                    "setup_reason": reason,
                    "spot_pattern": spot_pat,
                    "entry_spot": spot,
                    "entry_synth_fut": live_fut,
                    "entry_straddle_sum": round(atm_ce + atm_pe, 2),
                    "market_sentiment": market_sentiment,
                    "entry_pcr": float(self.levels.get("oi_pcr") or 0.0),
                    "entry_chg_pcr": float(self.levels.get("oi_chg_pcr") or 0.0),
                    "entry_pcr_trend": str(self.levels.get("oi_pcr_trend") or "FLAT"),
                    "entry_max_pain": int(self.levels.get("oi_max_pain") or 0),
                },
            )
            if self.notifier and not getattr(self.trader, "last_open_blocked", False):
                sl_p = trade["sl_price"] if trade else round(max(1.0, exec_ltp - float(self.cfg.get("sl_points", 20.0))), 2)
                tgt_p = trade["target_price"] if trade else round(exec_ltp + float(self.cfg.get("target_points", 60.0)), 2)
                self.notifier.alert_signal("BUY PE", exec_leg["strike"], "PE", exec_ltp, sl_p, tgt_p, qty, self.levels["erz_pe_strike"], erz_pe, pe_brk, spot, bool(trade))

        if in_window and not open_trade and cooldown_ok and (not wzr_hi_ceil_mute) and (self.lower_bep_absorbed or ce_erz_break or tz_ce_break or tz_ce_bounce or bep_lo_rev or wzr_lo_rev or opt_ce_sup_rev or opt_pe_rej_rev or tz_lo_rev or erz_pe_hi_rej or erz_ce_lo_rec or bool(piv_ce_reason)) and self.ce_state != "TRIGGERED":
            reason = (piv_ce_reason if piv_ce_reason else "WZR Support Reversal" if wzr_lo_rev else "ERZ PE Prev High Rejection" if erz_pe_hi_rej else "ERZ CE Prev Low Reclaim" if erz_ce_lo_rec else "TZ Low Reversal" if tz_lo_rev else "Straddle Sum Rejection" if opt_pe_rej_rev else "ATM CE Support Reversal" if opt_ce_sup_rev else "BEP Low Reversal" if bep_lo_rev else "TZ Retest Breakout" if tz_ce_bounce else "TZ Breakout" if tz_ce_break else "15m ORB Breakout" if self.lower_bep_absorbed else "ERZ CE Breakout")
            if now_ts < self._reject_until.get(("BUY CE", reason), 0.0):
                self.trader.on_tick(self.prices)
                return
            exec_leg = self._resolve_live_exec_leg("CE", spot)
            exec_ltp = exec_leg["ltp"]
            ok7, w7 = self._passes_7_rules("BUY CE", reason, spot, live_fut, exec_leg)
            if not ok7:
                self.ce_state = "IDLE"
                self._reject_until[("BUY CE", reason)] = now_ts + 15.0
                self.trader.log_event("FILTER", f"Blocked CE ({reason}): {w7}")
                self.trader.on_tick(self.prices)
                return
            if datetime.now(IST).timestamp() < getattr(self, "_reject_until", {}).get(("BUY CE", reason), 0.0):
                self.trader.on_tick(self.prices); return
            ce_brk = round(ec_hist[-1].high, 2) if ec_hist else erz_ce
            if hasattr(self.trader, "can_open_trade") and not self.trader.can_open_trade('BUY CE', reason):
                self.trader.on_tick(self.prices)
                return
            self.ce_state, self.lower_bep_absorbed, self.active_signal = "TRIGGERED", False, "BUY CE"
            if piv_ce_reason:
                self._piv_ce_used = getattr(self, "_piv_ce_used", {})
                self._piv_ce_used[getattr(self, "_piv_ce_hit_lbl", "S1")] = True
            elif wzr_lo_rev:
                self._wzr_lo_rev_traded = True
            elif tz_lo_rev:
                self._tz_lo_rev_traded = True
            elif bep_lo_rev:
                self._bep_lo_rev_traded = True
            else:
                self._tz_up_traded = True
            if tz_ce_bounce:
                self._tz_up_retest = False
            self.trader.log_event("SIGNAL", f"BUY CE! {reason} | {market_sentiment} | Spot {spot:.2f} ({spot_pat}) | ERZ CE {erz_ce:.2f}")
            trade = self.trader.open_trade(
                "BUY CE", "CE", exec_leg["strike"], exec_leg["security_id"], exec_ltp,
                meta={
                    "setup_reason": reason,
                    "spot_pattern": spot_pat,
                    "entry_spot": spot,
                    "entry_synth_fut": live_fut,
                    "entry_straddle_sum": round(atm_ce + atm_pe, 2),
                    "market_sentiment": market_sentiment,
                    "entry_pcr": float(self.levels.get("oi_pcr") or 0.0),
                    "entry_chg_pcr": float(self.levels.get("oi_chg_pcr") or 0.0),
                    "entry_pcr_trend": str(self.levels.get("oi_pcr_trend") or "FLAT"),
                    "entry_max_pain": int(self.levels.get("oi_max_pain") or 0),
                },
            )
            if self.notifier and not getattr(self.trader, "last_open_blocked", False):
                sl_p = trade["sl_price"] if trade else round(max(1.0, exec_ltp - float(self.cfg.get("sl_points", 20.0))), 2)
                tgt_p = trade["target_price"] if trade else round(exec_ltp + float(self.cfg.get("target_points", 60.0)), 2)
                self.notifier.alert_signal("BUY CE", exec_leg["strike"], "CE", exec_ltp, sl_p, tgt_p, qty, self.levels["erz_ce_strike"], erz_ce, ce_brk, spot, bool(trade))

        if open_trade and bool(self.cfg.get("sniper_mode", False)):
            ot_w = open_trade.get("option_type")
            ltp_w = float(self.prices.get(f"EXEC_{ot_w}") or self.prices.get(f"ATM_{ot_w}") or 0.0)
            ent_w = float(open_trade.get("entry_price") or 0.0)
            sl_w = float(open_trade.get("sl_price") or 0.0)
            tot_rng_w = float(self.levels.get("erz_total_range") or 0.0)
            if ltp_w > 0 and ent_w > 0 and (ltp_w - ent_w) >= 20.0:
                wall_hit = False
                if ot_w == "PE":
                    wall_hit = (tz_lo > 0 and spot <= tz_lo + 5.0) or (bep_lo > 0 and spot <= bep_lo + 10.0) or (tot_rng_w > 0 and erz_pe >= tot_rng_w - 5.0) or (bep_pts > 0 and ltp_w >= bep_pts - 8.0)
                elif ot_w == "CE":
                    wall_hit = (tz_hi > 0 and spot >= tz_hi - 5.0) or (bep_hi > 0 and spot >= bep_hi - 10.0) or (tot_rng_w > 0 and erz_ce >= tot_rng_w - 5.0) or (bep_pts > 0 and ltp_w >= bep_pts - 8.0)
                new_sl_w = round(ltp_w - 6.0, 2)
                if wall_hit and new_sl_w > sl_w:
                    if isinstance(getattr(self.trader, "open_trade", None), dict):
                        self.trader.open_trade["sl_price"] = new_sl_w
                        self.trader.open_trade["breakeven_moved"] = 1
                    open_trade["sl_price"] = new_sl_w
                    if self.cfg.get("db_path"):
                        import sqlite3 as _sq
                        _c = _sq.connect(self.cfg["db_path"], timeout=10.0)
                        _c.execute("UPDATE paper_trades SET sl_price = ?, breakeven_moved = 1 WHERE id = ?", (new_sl_w, open_trade["id"]))
                        _c.commit()
                        _c.close()
                    self.trader.log_event("TRAIL", f"Sniper Wall-Touch Lock: SL tightened to {new_sl_w:.2f} (LTP {ltp_w:.2f}, Spot {spot:.1f})")

        self.trader.on_tick(self.prices)

    def _parse_binary_packet(self, data: bytes):
        if not data or len(data) < 8:
            return
        feed_code = data[0]
        if feed_code == 50:
            res = self.dhan_guard.handle_ws_disconnect(data)
            raise DhanDisconnectError((res or {}).get("code", "50"))
        if len(data) < 12:
            return
        if feed_code in (2, 4, 8):
            sec_id = str(struct.unpack("<i", data[4:8])[0])
            ltp = round(struct.unpack("<f", data[8:12])[0], 2)
            cum_vol = struct.unpack("<i", data[22:26])[0] if (feed_code in (4, 8) and len(data) >= 26) else 0
            matched_keys = [k for k, v in (self.levels.get("instruments") or {}).items() if str(v.get("security_id")) == sec_id]
            if matched_keys and ltp > 0:
                self.last_tick_time = datetime.now(IST).strftime("%H:%M:%S")
                self.dhan_guard.record_ok("WebSocket")
                for key in matched_keys:
                    self.prices[key] = ltp
                    if cum_vol > 0:
                        self.cum_vols[key] = cum_vol
                    self._update_3m_candles(key, ltp, self.cum_vols.get(key, 0))
                self.evaluate_strategy()

    def _poll_rest_fallback(self):
        if getattr(self, "dhan_guard", None) and self.dhan_guard.should_pause_rest():
            return
        try:
            headers = get_headers(self.cfg)
            payload = {"IDX_I": [13], "NSE_FNO": []}
            for info in self.levels["instruments"].values():
                sid_s = str(info.get("security_id") or "").strip()
                if info["segment"] == "NSE_FNO" and sid_s.isdigit():
                    payload["NSE_FNO"].append(int(sid_s))
            r = requests.post("https://api.dhan.co/v2/marketfeed/ltp", headers=headers, json=payload, timeout=5)
            if r.status_code != 200:
                if getattr(self, "dhan_guard", None):
                    self.dhan_guard.handle_rest_response(r, source="REST LTP")
                return
            if getattr(self, "dhan_guard", None):
                self.dhan_guard.record_ok("REST LTP")
            if r.status_code == 200:
                d = r.json().get("data", {})
                for seg in ("IDX_I", "NSE_FNO"):
                    for sid, val in d.get(seg, {}).items():
                        matched_keys = [k for k, v in (self.levels.get("instruments") or {}).items() if str(v.get("security_id")) == str(sid)]
                        if matched_keys and val.get("last_price", 0) > 0:
                            ltp = float(val["last_price"])
                            self.last_tick_time = datetime.now(IST).strftime("%H:%M:%S")
                            for key in matched_keys:
                                self.prices[key] = ltp
                                self._update_3m_candles(key, ltp, self.cum_vols.get(key, 0))
                            self.evaluate_strategy()
        except Exception:
            pass

    def fetch_intraday_candles(self, leg_key: str) -> list:
        info = self.levels["instruments"].get(leg_key)
        if not info:
            return []
        if not hasattr(self, "_candle_cache"):
            self._candle_cache = {}
        from datetime import timedelta
        import sqlite3

        now_dt = datetime.now(IST)
        now_ts = now_dt.timestamp()
        today_str = now_dt.strftime("%Y-%m-%d")
        now_hm = now_dt.strftime("%H:%M")
        ckey = f"{leg_key}:{info['security_id']}"
        cached = self._candle_cache.get(ckey)
        merged = dict(cached[1]) if (cached and now_ts - cached[0] < 30.0) else {}

        # Respect DhanErrorGuard if present (never fire REST calls while AUTH_PAUSED / RATE_LIMITED)
        eg = getattr(self, "err_guard", None)
        rest_allowed = True
        if eg is not None:
            try:
                if hasattr(eg, "is_auth_paused") and eg.is_auth_paused():
                    rest_allowed = False
                elif hasattr(eg, "can_call_rest") and not eg.can_call_rest():
                    rest_allowed = False
            except Exception:
                pass

        def _parse_dhan_bars(d: dict, resample_3m: bool = False):
            ts_l = d.get("timestamp") or []
            op_l, hi_l = d.get("open") or [], d.get("high") or []
            lo_l, cl_l = d.get("low") or [], d.get("close") or []
            raw = []
            for i in range(min(len(ts_l), len(op_l), len(hi_l), len(lo_l), len(cl_l))):
                if None in (ts_l[i], op_l[i], hi_l[i], lo_l[i], cl_l[i]):
                    continue
                o, h, l, c = float(op_l[i]), float(hi_l[i]), float(lo_l[i]), float(cl_l[i])
                if min(o, h, l, c) <= 0:
                    continue
                raw.append((int(ts_l[i]), o, h, l, c))
            raw.sort(key=lambda x: x[0])
            by_date = {}
            for t_raw, o, h, l, c in raw:
                dt = datetime.fromtimestamp(t_raw, tz=IST)
                hm = dt.strftime("%H:%M")
                if not ("09:15" <= hm <= "15:30"):
                    continue
                d_str = dt.strftime("%Y-%m-%d")
                if resample_3m:
                    fl = dt.replace(minute=(dt.minute // 3) * 3, second=0, microsecond=0)
                    t_key = int(fl.timestamp()) + 19800
                else:
                    t_key = t_raw + 19800
                day_map = by_date.setdefault(d_str, {})
                if t_key not in day_map:
                    day_map[t_key] = {"time": t_key, "open": o, "high": h, "low": l, "close": c}
                else:
                    b = day_map[t_key]
                    b["high"] = max(b["high"], h)
                    b["low"] = min(b["low"], l)
                    b["close"] = c
            return by_date

        # 1) Today intraday candles: official interval "1" resampled locally to 3m (skip before 09:15 or weekends)
        if not merged and rest_allowed and now_dt.weekday() < 5 and now_hm >= "09:15":
            try:
                headers = get_headers(self.cfg)
                payload = {
                    "securityId": str(info["security_id"]),
                    "exchangeSegment": info["segment"],
                    "instrument": "INDEX" if info["segment"] == "IDX_I" else "OPTIDX",
                    "interval": "1",
                    "oi": False,
                    "fromDate": f"{today_str} 09:15:00",
                    "toDate": f"{today_str} 15:30:00",
                }
                r = requests.post("https://api.dhan.co/v2/charts/intraday", headers=headers, json=payload, timeout=5)
                if r.status_code == 200:
                    by_d = _parse_dhan_bars(r.json(), resample_3m=True)
                    if today_str in by_d and by_d[today_str]:
                        merged = dict(by_d[today_str])
                        self._candle_cache[ckey] = (now_ts, dict(merged))
            except Exception:
                if cached:
                    merged = dict(cached[1])

        # 2) Overlay live in-memory WebSocket 3m candles
        for c in list(self.hist_candles.get(leg_key, [])):
            if c.open > 0 and c.close > 0:
                merged[c.time] = c.to_dict()
        cur = self.cur_candles.get(leg_key)
        if cur and cur.open > 0 and cur.close > 0:
            merged[cur.time] = cur.to_dict()

        # 3) Pre-open / Holiday fallback: ONE 7-day interval="5" call -> strictly pick max(trading_date)
        if not merged:
            pre_key = f"{ckey}:preopen_v2"
            pre_cached = self._candle_cache.get(pre_key)
            if pre_cached and now_ts - pre_cached[0] < 300.0:
                return list(pre_cached[1])

            best_date = ""
            out_prev = []

            if rest_allowed:
                try:
                    headers = get_headers(self.cfg)
                    from_str = (now_dt - timedelta(days=7)).strftime("%Y-%m-%d")
                    r_prev = requests.post(
                        "https://api.dhan.co/v2/charts/intraday",
                        headers=headers,
                        json={
                            "securityId": str(info["security_id"]),
                            "exchangeSegment": info["segment"],
                            "instrument": "INDEX" if info["segment"] == "IDX_I" else "OPTIDX",
                            "interval": "5",
                            "oi": False,
                            "fromDate": f"{from_str} 09:15:00",
                            "toDate": f"{today_str} 15:30:00",
                        },
                        timeout=5,
                    )
                    if r_prev.status_code == 200:
                        by_d = _parse_dhan_bars(r_prev.json(), resample_3m=False)
                        if by_d:
                            best_date = max(by_d.keys())
                            day_bars = [by_d[best_date][k] for k in sorted(by_d[best_date].keys())]
                            close_bars = [
                                b for b in day_bars
                                if "15:15" <= datetime.fromtimestamp(b["time"] - 19800, tz=IST).strftime("%H:%M") <= "15:30"
                            ]
                            out_prev = close_bars[-3:] if close_bars else day_bars[-5:]
                except Exception:
                    pass

            # Safety net for NIFTY_SPOT: if DhanHQ lagged behind local oi_snapshots, build closing 3m bars from DB
            if leg_key == "NIFTY_SPOT" and self.cfg.get("db_path"):
                try:
                    conn = sqlite3.connect(self.cfg["db_path"], timeout=3.0)
                    row = conn.execute("SELECT MAX(trade_date) FROM oi_snapshots WHERE spot > 0").fetchone()
                    db_date = str(row[0] or "") if row else ""
                    if db_date and (not best_date or db_date > best_date):
                        srows = conn.execute(
                            "SELECT ts, spot FROM oi_snapshots WHERE trade_date = ? AND spot > 0 ORDER BY id ASC",
                            (db_date,),
                        ).fetchall()
                        db_bars = {}
                        for ts_s, sp_v in srows:
                            hm_s = str(ts_s or "")[:5]
                            if not ("15:15" <= hm_s <= "15:30"):
                                continue
                            dt_s = datetime.strptime(f"{db_date} {hm_s}", "%Y-%m-%d %H:%M").replace(tzinfo=IST)
                            fl = dt_s.replace(minute=(dt_s.minute // 3) * 3, second=0, microsecond=0)
                            tk = int(fl.timestamp()) + 19800
                            sp_f = float(sp_v)
                            if tk not in db_bars:
                                db_bars[tk] = {"time": tk, "open": sp_f, "high": sp_f, "low": sp_f, "close": sp_f}
                            else:
                                db_bars[tk]["high"] = max(db_bars[tk]["high"], sp_f)
                                db_bars[tk]["low"] = min(db_bars[tk]["low"], sp_f)
                                db_bars[tk]["close"] = sp_f
                        if db_bars:
                            out_prev = [db_bars[k] for k in sorted(db_bars.keys())][-5:]
                    conn.close()
                except Exception:
                    pass

            if out_prev:
                self._candle_cache[pre_key] = (now_ts, out_prev)
                return out_prev

        return [merged[k] for k in sorted(merged.keys())]

    def _is_dhan_market_session(self) -> bool:
        """Return whether the NSE cash/F&O session is normally open (IST).

        Exchange holidays are not available in this local check; on a weekday
        holiday the connection may still be attempted during these hours.
        """
        now = datetime.now(IST)
        if now.weekday() >= 5:
            return False
        hm = now.strftime("%H:%M")
        return "09:15" <= hm <= "15:30"

    def notify_token_refreshed(self):
        if hasattr(self, "dhan_guard"):
            self.dhan_guard.notify_token_updated()
        self._force_reconnect = True
        self._force_resubscribe = True

    async def run(self):
        self._running = True
        self._force_reconnect = False
        while self._running:
            guard = getattr(self, "dhan_guard", None)
            if guard:
                guard.check_token_changed(self.cfg)
                if guard.auth_paused:
                    self.ws_connected = False
                    await asyncio.sleep(2)
                    continue
                rem = guard.backoff_remaining_sec()
                if rem > 0:
                    self.ws_connected = False
                    await asyncio.sleep(min(5, rem))
                    continue

            ws_url = (
                f"wss://api-feed.dhan.co?version=2"
                f"&token={self.cfg['dhan_access_token']}"
                f"&clientId={self.cfg['dhan_client_id']}&authType=2"
            )
            try:
                sub_list = [
                    {"ExchangeSegment": info["segment"], "SecurityId": str(info["security_id"]).strip()}
                    for info in self.levels["instruments"].values()
                    if str(info.get("security_id") or "").strip().isdigit()
                ]
                sub_msg = json.dumps({"RequestCode": 17, "InstrumentCount": len(sub_list), "InstrumentList": sub_list})
                async with websockets.connect(ws_url, ping_interval=20, ping_timeout=10) as ws:
                    self.ws_connected = True
                    self._force_resubscribe = False
                    self._force_reconnect = False
                    self._ws_backoff = 3
                    await ws.send(sub_msg)
                    self.trader.log_event("SYS", "DhanHQ v2 Quote WebSocket connected (3m Absorption Filter ON)")
                    await asyncio.to_thread(self._poll_rest_fallback)
                    if hasattr(self, "_poll_option_chain_oi"):
                        await asyncio.sleep(4)
                        await asyncio.to_thread(self._poll_option_chain_oi, True)
                    while self._running:
                        if getattr(self, "_force_reconnect", False):
                            self._force_reconnect = False
                            break
                        if self._force_resubscribe:
                            self._force_resubscribe = False
                            sub_list = [
                                {"ExchangeSegment": info["segment"], "SecurityId": str(info["security_id"]).strip()}
                                for info in self.levels["instruments"].values()
                                if str(info.get("security_id") or "").strip().isdigit()
                            ]
                            await ws.send(json.dumps({"RequestCode": 17, "InstrumentCount": len(sub_list), "InstrumentList": sub_list}))
                            await asyncio.to_thread(self._poll_rest_fallback)
                        try:
                            msg = await asyncio.wait_for(ws.recv(), timeout=25)
                            if isinstance(msg, bytes):
                                self._parse_binary_packet(msg)
                        except asyncio.TimeoutError:
                            if not (guard and guard.should_pause_rest()):
                                await asyncio.to_thread(self._poll_rest_fallback)
            except DhanDisconnectError:
                self.ws_connected = False
                if guard and guard.auth_paused:
                    await asyncio.sleep(2)
                else:
                    rem = guard.backoff_remaining_sec() if guard else 5
                    await asyncio.sleep(min(5, max(2, rem)))
            except Exception as e:
                self.ws_connected = False
                res = guard.handle_ws_exception(e) if guard else {"action": "TRANSIENT"}
                act = (res or {}).get("action", "TRANSIENT")
                if act == "PAUSE_AUTH":
                    await asyncio.sleep(2)
                elif act == "BACKOFF":
                    rem = guard.backoff_remaining_sec() if guard else 15
                    await asyncio.sleep(min(5, max(2, rem)))
                else:
                    err_txt = str(e) or type(e).__name__
                    self.trader.log_event("WARN", f"WS reconnecting ({err_txt}); running REST LTP sync")
                    if not (guard and guard.should_pause_rest()):
                        await asyncio.to_thread(self._poll_rest_fallback)
                    is_mkt = (datetime.now(IST).weekday() < 5 and "09:00" <= datetime.now(IST).strftime("%H:%M") <= "15:35")
                    self._ws_backoff = 5 if is_mkt else min(60, getattr(self, "_ws_backoff", 3) * 2)
                    await asyncio.sleep(self._ws_backoff)


    def get_snapshot(self) -> dict:
        open_trade = self.trader.get_open_trade()
        trades = self.trader.get_today_trades()
        realized_pnl = sum(t["pnl"] for t in trades if t["status"] == "CLOSED")
        unrealized_pnl = 0.0
        if open_trade:
            cur_ltp = self.prices.get(f"EXEC_{open_trade['option_type']}") or self.prices.get(f"ATM_{open_trade['option_type']}", open_trade["entry_price"])
            unrealized_pnl = round((cur_ltp - open_trade["entry_price"]) * open_trade["qty"], 2)
        for t in trades:
            if open_trade and t["id"] == open_trade["id"] and t["status"] == "OPEN":
                t["pnl"] = unrealized_pnl
                t["live_ltp"] = cur_ltp
        manual_open = None
        manual_trades = []
        manual_realized = 0.0
        manual_unrealized = 0.0
        try:
            manual_open = self.trader.get_open_manual_trade()
            manual_trades = self.trader.get_today_manual_trades()
            manual_realized = sum(float(t.get("pnl") or 0.0) for t in manual_trades if t.get("status") == "CLOSED")
            if manual_open:
                m_ltp = self._get_manual_live_ltp(manual_open)
                if m_ltp <= 0:
                    m_ltp = float(manual_open["entry_price"])
                manual_unrealized = round((m_ltp - float(manual_open["entry_price"])) * int(manual_open["qty"]), 2)
                manual_open["live_ltp"] = round(m_ltp, 2)
                manual_open["pnl"] = manual_unrealized
                for mt in manual_trades:
                    if mt["id"] == manual_open["id"] and mt["status"] == "OPEN":
                        mt["pnl"] = manual_unrealized
                        mt["live_ltp"] = round(m_ltp, 2)
        except Exception:
            pass
        live_bars = {k: c.to_dict() for k, c in self.cur_candles.items()}
        return {
            "time": datetime.now(IST).strftime("%H:%M:%S"),
            "ws_connected": self.ws_connected,
            "ws_status": getattr(self, "ws_status", "STARTING"),
            "last_tick": self.last_tick_time,
            "active_signal": self.active_signal,
            "ce_state": f"{self.ce_state}{'[ABS]' if self.lower_bep_absorbed else ''}",
            "pe_state": f"{self.pe_state}{'[ABS]' if self.upper_bep_absorbed else ''}",
            "levels": self.levels,
            "prices": self.prices,
            "live_bars": live_bars,
            "open_trade": open_trade,
            "trades": trades,
            "realized_pnl": round(realized_pnl, 2),
            "unrealized_pnl": unrealized_pnl,
            "net_pnl": round(realized_pnl + unrealized_pnl, 2),
            "capital": round(float(self.cfg["initial_capital"]) + realized_pnl + unrealized_pnl, 2),
            "manual_open": manual_open,
            "manual_trades": manual_trades,
            "manual_realized_pnl": round(manual_realized, 2),
            "manual_unrealized_pnl": manual_unrealized,
            "manual_net_pnl": round(manual_realized + manual_unrealized, 2),
            "dhan_health": self.dhan_guard.to_dict() if hasattr(self, "dhan_guard") else {"state": "OK"},
            "short_covering": self.sc_radar.to_dict() if hasattr(self, "sc_radar") else None,
            "brain": self.brain.to_dict() if hasattr(self, "brain") else None,
            "logs": self.trader.get_recent_logs(25),
        }
