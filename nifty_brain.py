import sqlite3
from datetime import datetime
from zoneinfo import ZoneInfo

IST = ZoneInfo("Asia/Kolkata")


class NiftyBrain:
    """
    Stateful day-narrative engine for NIFTY 50 options trading.
    Tracks four human-style checks using only existing app data:
      1. Daily Fuel Tank (intraday spot range vs expected straddle_sum)
      2. Opening Memory & Latched Day Thesis (TZ-/TZ+ bounces, OI turns, wall shifts)
      3. Nearest Structural Walls (TZ, CPR R4/S4, BEP, Active Contract S&R)
      4. Watch-Only Shadow Calls (read-only observation mode with zero trade impact)
    """

    def __init__(self, cfg: dict):
        self.cfg = cfg
        self.trade_date = ""
        self._reset_day("")

    def _reset_day(self, td: str):
        self.trade_date = td
        self.hydrated = False
        self.day_open = 0.0
        self.day_high = 0.0
        self.day_low = 0.0
        self.open_put_wall = 0
        self.open_call_wall = 0
        self.ce_peak = 0.0
        self.pe_peak = 0.0
        self.touched_tz_lo = False
        self.touched_tz_hi = False
        self.day_bias = "NEUTRAL"  # NEUTRAL | BEAR_OPEN | BULL_OPEN | BULL_REVERSAL | BEAR_REVERSAL | BULL_TREND | BEAR_TREND
        self.action = "WATCH_OPEN"
        self.tone = "amber"
        self.story = "Waiting for opening market structure & OI flow..."
        self.room_up = 0.0
        self.room_dn = 0.0
        self.next_res = 0.0
        self.next_sup = 0.0
        self.fuel_pct = 0.0
        self.day_range = 0.0
        self.exp_range = 200.0
        self.allow_ce = False
        self.allow_pe = False
        self.last_alert_key = ""
        self.last_bar_id = None
        self.last_shadow = None
        self.last_shadow_ts = 0.0
        self.shadow_count = 0
        self.phase_history = []
        self.ce_hist = []
        self.pe_hist = []
        self._last_oi_sig = None

    def _extract_walls(self, levels: dict):
        tz_lo = float(levels.get("tz_low") or 0.0)
        tz_hi = float(levels.get("tz_high") or 0.0)
        bep_lo = float(levels.get("bep_lower") or 0.0)
        bep_hi = float(levels.get("bep_upper") or 0.0)
        insts = levels.get("instruments") or {}
        spot_meta = insts.get("NIFTY_SPOT") or {}
        cpr = spot_meta.get("cpr") or {}
        act = spot_meta.get("active_levels") or {}

        res_lvls = [tz_hi, float(cpr.get("r4") or 0.0), bep_hi]
        for item in (act.get("res") or [])[:2]:
            lv = float((item or {}).get("level") or 0.0)
            if lv > 0:
                res_lvls.append(lv)

        sup_lvls = [tz_lo, float(cpr.get("s4") or 0.0), bep_lo]
        for item in (act.get("sup") or [])[:2]:
            lv = float((item or {}).get("level") or 0.0)
            if lv > 0:
                sup_lvls.append(lv)

        ceilings = sorted({round(v, 2) for v in res_lvls if v > 0})
        floors = sorted({round(v, 2) for v in sup_lvls if v > 0}, reverse=True)
        return tz_lo, tz_hi, bep_lo, bep_hi, ceilings, floors

    def hydrate_from_db(self, db_path: str, trade_date: str, levels: dict):
        if self.trade_date != trade_date:
            self._reset_day(trade_date)
        if self.hydrated or not db_path:
            return
        self.hydrated = True
        try:
            conn = sqlite3.connect(db_path, timeout=5.0)
            conn.row_factory = sqlite3.Row
            rows = conn.execute(
                "SELECT ts, spot, synth_fut, pcr, chg_pcr, pcr_trend, call_wall, put_wall, ce_chg_cr, pe_chg_cr "
                "FROM oi_snapshots WHERE trade_date = ? ORDER BY id ASC",
                (trade_date,),
            ).fetchall()
            conn.close()
        except Exception:
            return
        for r in rows:
            sp = float(r["spot"] or 0.0)
            if sp <= 0:
                continue
            oi_override = {
                "oi_pcr": float(r["pcr"] or 0.0),
                "oi_chg_pcr": float(r["chg_pcr"] or 0.0),
                "oi_pcr_trend": str(r["pcr_trend"] or "FLAT"),
                "oi_call_wall": int(r["call_wall"] or 0),
                "oi_put_wall": int(r["put_wall"] or 0),
                "oi_ce_chg_cr": float(r["ce_chg_cr"] or 0.0),
                "oi_pe_chg_cr": float(r["pe_chg_cr"] or 0.0),
                "oi_net_diff_cr": round(float(r["pe_chg_cr"] or 0.0) - float(r["ce_chg_cr"] or 0.0), 2),
            }
            self.update(
                spot=sp,
                live_fut=float(r["synth_fut"] or sp),
                levels=levels,
                now_hm=str(r["ts"] or "09:15")[:5],
                trade_date=trade_date,
                oi_override=oi_override,
                record_history=True,
                is_weekday=True,
            )

    def update(
        self,
        spot: float,
        live_fut: float,
        levels: dict,
        now_hm: str,
        trade_date: str,
        oi_override: dict = None,
        record_history: bool = True,
        is_weekday: bool = True,
    ) -> dict:
        if self.trade_date != trade_date:
            self._reset_day(trade_date)

        if spot <= 0:
            return self.to_dict()

        tz_lo, tz_hi, bep_lo, bep_hi, ceilings, floors = self._extract_walls(levels)
        atm = float(levels.get("atm_strike") or 0.0)
        is_expiry = (str(levels.get("expiry") or "") == trade_date)
        exp_rng = max(180.0, float(levels.get("straddle_sum") or levels.get("erz_total_range") or 240.0))
        self.exp_range = round(exp_rng, 1)

        src = oi_override if oi_override is not None else levels
        pcr = float(src.get("oi_pcr") or 0.0)
        cpcr = float(src.get("oi_chg_pcr") or 0.0)
        ce_cr = float(src.get("oi_ce_chg_cr") or 0.0)
        pe_cr = float(src.get("oi_pe_chg_cr") or 0.0)
        net_oi = float(src.get("oi_net_diff_cr") if src.get("oi_net_diff_cr") is not None else round(pe_cr - ce_cr, 2))
        cw = int(src.get("oi_call_wall") or 0)
        pw = int(src.get("oi_put_wall") or 0)

        # Update intraday range & boundary memory during market hours
        if is_weekday and "09:15" <= now_hm <= "15:30":
            if self.day_open <= 0:
                self.day_open = spot
            self.day_high = max(self.day_high, spot) if self.day_high > 0 else spot
            self.day_low = min(self.day_low, spot) if self.day_low > 0 else spot

            if tz_lo > 0 and spot <= tz_lo + 15.0:
                self.touched_tz_lo = True
            if tz_hi > 0 and spot >= tz_hi - 15.0:
                self.touched_tz_hi = True

            if self.open_put_wall == 0 and pw > 0:
                self.open_put_wall = pw
            if self.open_call_wall == 0 and cw > 0:
                self.open_call_wall = cw

            oi_sig = (round(ce_cr, 2), round(pe_cr, 2), round(cpcr, 2))
            if oi_sig != self._last_oi_sig and (ce_cr != 0.0 or pe_cr != 0.0 or cpcr != 0.0):
                self._last_oi_sig = oi_sig
                self.ce_peak = max(self.ce_peak, ce_cr)
                self.pe_peak = max(self.pe_peak, pe_cr)
                self.ce_hist.append(ce_cr)
                self.pe_hist.append(pe_cr)
                if len(self.ce_hist) > 60:
                    self.ce_hist = self.ce_hist[-60:]
                    self.pe_hist = self.pe_hist[-60:]

        # 1. Fuel & extension
        self.day_range = round(self.day_high - self.day_low, 1) if (self.day_high > 0 and self.day_low > 0) else 0.0
        self.fuel_pct = round((self.day_range / exp_rng) * 100.0, 1) if exp_rng > 0 else 0.0
        from_low = round(spot - self.day_low, 1) if self.day_low > 0 else 0.0
        from_high = round(self.day_high - spot, 1) if self.day_high > 0 else 0.0

        # 2. Nearest structural ceiling / floor
        self.next_res = next((lv for lv in ceilings if lv > spot + 5.0), bep_hi if bep_hi > spot else round(spot + 100.0, 1))
        self.next_sup = next((lv for lv in floors if lv < spot - 5.0), bep_lo if 0 < bep_lo < spot else round(spot - 100.0, 1))
        self.room_up = round(max(0.0, self.next_res - spot), 1)
        self.room_dn = round(max(0.0, spot - self.next_sup), 1)

        # 3. Latched Day Thesis (symmetric Bull & Bear, with hysteresis)
        has_oi = (pcr != 0.0 or cpcr != 0.0 or ce_cr != 0.0 or pe_cr != 0.0)
        ce_unwound = (self.ce_peak >= 2.5 and (self.ce_peak - ce_cr) >= 0.40)
        pe_unwound = (self.pe_peak >= 2.5 and (self.pe_peak - pe_cr) >= 0.40)
        pw_up = (self.open_put_wall > 0 and pw > self.open_put_wall)
        cw_dn = (self.open_call_wall > 0 and 0 < cw < self.open_call_wall)

        if now_hm >= "09:18" and has_oi:
            # 1) Structural invalidation of existing latched thesis
            if self.day_bias == "BULL_TREND":
                if (atm > 0 and spot < atm - 25.0) and cpcr < 0.90:
                    self.day_bias = "NEUTRAL"
            elif self.day_bias == "BEAR_TREND":
                if (atm > 0 and spot > atm + 25.0) and cpcr > 1.15:
                    self.day_bias = "NEUTRAL"
            elif self.day_bias == "BULL_REVERSAL":
                if tz_lo > 0 and spot < tz_lo - 15.0 and cpcr < 0.60 and not ce_unwound:
                    self.day_bias = "BEAR_OPEN"
            elif self.day_bias == "BEAR_REVERSAL":
                if tz_hi > 0 and spot > tz_hi + 15.0 and cpcr > 1.45 and not pe_unwound:
                    self.day_bias = "BULL_OPEN"

            # 2) Structural TZ-/TZ+ Reversal Turn (requires opposite writers unwinding + not fighting extreme PCR)
            ce_rising = (len(self.ce_hist) >= 4 and (ce_cr - min(self.ce_hist[-4:])) >= 0.25)
            pe_rising = (len(self.pe_hist) >= 4 and (pe_cr - min(self.pe_hist[-4:])) >= 0.25)
            rev_buf = 20.0 if is_expiry else 30.0
            rev_ext = 35.0 if is_expiry else 45.0
            if self.day_bias in ("NEUTRAL", "BEAR_OPEN", "BEAR_TREND"):
                if self.touched_tz_lo and tz_lo > 0 and spot >= tz_lo + rev_buf and from_low >= rev_ext and ce_unwound and (pw_up or (pe_cr >= 2.5 and pe_rising)):
                    self.day_bias = "BULL_REVERSAL"
            if self.day_bias in ("NEUTRAL", "BULL_OPEN", "BULL_TREND"):
                not_extreme_bull = (cpcr < 1.50 or cw_dn)
                if self.touched_tz_hi and tz_hi > 0 and spot <= tz_hi - rev_buf and from_high >= rev_ext and pe_unwound and not_extreme_bull and (cw_dn or (ce_cr >= 2.5 and ce_rising)):
                    self.day_bias = "BEAR_REVERSAL"

            # 3) Confirmed Trend Continuation
            if cpcr >= 1.35 and pe_cr > ce_cr and (atm <= 0 or spot > atm) and not pe_unwound and self.day_bias != "BEAR_REVERSAL":
                self.day_bias = "BULL_TREND"
            elif 0 < cpcr <= 0.70 and ce_cr > pe_cr and (atm <= 0 or spot < atm) and not ce_unwound and self.day_bias != "BULL_REVERSAL":
                self.day_bias = "BEAR_TREND"

            # 4) Early opening directional latch
            if self.day_bias == "NEUTRAL" and self.day_open > 0:
                if 0 < cpcr <= 0.65 and ce_cr >= pe_cr + 1.5 and spot <= self.day_open - 35.0 and not ce_unwound:
                    self.day_bias = "BEAR_OPEN"
                elif cpcr >= 1.45 and pe_cr >= ce_cr + 1.5 and spot >= self.day_open + 35.0 and not pe_unwound:
                    self.day_bias = "BULL_OPEN"

        # 4. Location, Fuel & Action Verdict
        max_fuel = float(self.cfg.get("brain_max_fuel_pct", 72.0))
        default_room = 30.0 if is_expiry else 40.0
        min_room = float(self.cfg.get("brain_min_room_pts", default_room))
        roof_band = 25.0 if is_expiry else 35.0

        self.allow_ce = False
        self.allow_pe = False

        if not has_oi:
            self.action = "WAITING_OI"
            self.tone = "amber"
            self.story = "Waiting for Option Chain OI snapshot..."
        elif now_hm < "09:20":
            self.action = "WATCH_OPEN"
            self.tone = "amber"
            self.story = f"Opening 5m discovery (Spot {spot:.0f} | TZ {tz_lo:.0f}–{tz_hi:.0f}). Observing where early range sets."
        elif self.day_bias == "BULL_REVERSAL":
            self.tone = "green"
            if self.room_up >= min_room and self.fuel_pct < max_fuel:
                self.action = "PRIME_CE_ZONE"
                self.allow_ce = True
                self.story = (
                    f"TZ- ({self.day_low:.0f}) held! Calls unwinding ({self.ce_peak:.2f}→{ce_cr:.2f}Cr)"
                    f"{f', PW ↑{pw}' if pw_up else ''}. {self.room_up:.0f}pts open road to {self.next_res:.0f} (Fuel {self.fuel_pct:.0f}%)."
                )
            else:
                self.action = "NO_CHASE_ROOF"
                self.story = (
                    f"Bull reversal nearing {self.next_res:.0f} wall (room {self.room_up:.0f}pts, Fuel {self.fuel_pct:.0f}%). "
                    f"Hold/trail CE; PE blocked."
                )
        elif self.day_bias == "BEAR_REVERSAL":
            self.tone = "red"
            if self.room_dn >= min_room and self.fuel_pct < max_fuel:
                self.action = "PRIME_PE_ZONE"
                self.allow_pe = True
                self.story = (
                    f"TZ+ ({self.day_high:.0f}) rejected! Puts unwinding ({self.pe_peak:.2f}→{pe_cr:.2f}Cr)"
                    f"{f', CW ↓{cw}' if cw_dn else ''}. {self.room_dn:.0f}pts open road to {self.next_sup:.0f} (Fuel {self.fuel_pct:.0f}%)."
                )
            else:
                self.action = "NO_CHASE_FLOOR"
                self.story = (
                    f"Bear reversal nearing {self.next_sup:.0f} floor (room {self.room_dn:.0f}pts, Fuel {self.fuel_pct:.0f}%). "
                    f"Hold/trail PE; CE blocked."
                )
        elif self.day_bias in ("BULL_TREND", "BULL_OPEN"):
            self.tone = "green"
            at_roof = (tz_hi > 0 and (tz_hi - roof_band) <= spot <= (tz_hi + 12.0))
            if self.fuel_pct >= max_fuel:
                self.action = "FUEL_SPENT_TRAIL_ONLY"
                self.story = (
                    f"Bull trend (Chg-PCR {cpcr:.2f}, Puts {net_oi:+.2f}Cr), but {self.fuel_pct:.0f}% daily fuel spent "
                    f"({from_low:.0f}pts off low). Trail CE only; PE blocked."
                )
            elif at_roof or self.room_up < min_room:
                self.action = "NO_CHASE_ROOF"
                self.story = (
                    f"Bull trend (Chg-PCR {cpcr:.2f}), BUT {from_low:.0f}pts off low & only {self.room_up:.0f}pts below "
                    f"{self.next_res:.0f} roof. Wait for dip or clean breakout; PE blocked."
                )
            else:
                self.action = "CE_DIP_ZONE" if self.day_bias == "BULL_TREND" else "PRIME_CE_ZONE"
                self.allow_ce = True
                self.story = (
                    f"Bullish alignment (Chg-PCR {cpcr:.2f}, Puts {net_oi:+.2f}Cr) with {self.room_up:.0f}pts room to "
                    f"{self.next_res:.0f} (Fuel {self.fuel_pct:.0f}%). CE allowed; PE blocked."
                )
        elif self.day_bias in ("BEAR_TREND", "BEAR_OPEN"):
            self.tone = "red"
            at_floor = (tz_lo > 0 and (tz_lo - 12.0) <= spot <= (tz_lo + roof_band))
            if self.fuel_pct >= max_fuel:
                self.action = "FUEL_SPENT_TRAIL_ONLY"
                self.story = (
                    f"Bear trend (Chg-PCR {cpcr:.2f}, Calls {abs(net_oi):.2f}Cr ahead), but {self.fuel_pct:.0f}% daily fuel spent "
                    f"({from_high:.0f}pts off high). Trail PE only; CE blocked."
                )
            elif at_floor or self.room_dn < min_room:
                self.action = "NO_CHASE_FLOOR"
                self.story = (
                    f"Bearish flow (Chg-PCR {cpcr:.2f}), BUT {from_high:.0f}pts off high & sitting near {self.next_sup:.0f} floor "
                    f"(room {self.room_dn:.0f}pts). Don't chase PE into support; watch for bounce."
                )
            else:
                self.action = "PE_RALLY_ZONE" if self.day_bias == "BEAR_TREND" else "PRIME_PE_ZONE"
                self.allow_pe = True
                self.story = (
                    f"Bearish alignment (Chg-PCR {cpcr:.2f}, Calls {abs(net_oi):.2f}Cr ahead) with {self.room_dn:.0f}pts room to "
                    f"{self.next_sup:.0f} (Fuel {self.fuel_pct:.0f}%). PE allowed; CE blocked."
                )
        else:
            self.tone = "amber"
            self.action = "WAIT_STRUCTURE"
            self.story = (
                f"Sideways / developing structure (Spot {spot:.0f}, Chg-PCR {cpcr:.2f}, Net OI {net_oi:+.2f}Cr, "
                f"Fuel {self.fuel_pct:.0f}%). Waiting for clean TZ reaction or OI shift."
            )

        if record_history:
            key = f"{self.day_bias}|{self.action}"
            if not self.phase_history or self.phase_history[-1]["key"] != key:
                self.phase_history.append({
                    "ts": now_hm,
                    "key": key,
                    "bias": self.day_bias,
                    "action": self.action,
                    "spot": round(spot, 1),
                    "story": self.story,
                })
                if len(self.phase_history) > 15:
                    self.phase_history = self.phase_history[-15:]

        return self.to_dict()

    def should_alert_shift(self) -> bool:
        if self.action in ("WAITING_OI", "WATCH_OPEN", "WAIT_STRUCTURE"):
            return False
        key = f"{self.day_bias}|{self.action}"
        if key == self.last_alert_key:
            return False
        self.last_alert_key = key
        return True

    def check_entry_signal(
        self,
        spot: float,
        live_fut: float,
        atm_ce: float,
        atm_pe: float,
        erz_ce: float,
        erz_pe: float,
        levels: dict,
        spot_hist: list,
        now_hm: str,
    ):
        """
        Evaluates whether a clean closed 3-minute NIFTY Spot candle confirms
        a directional setup inside an active Brain zone.
        Returns (side, opt_type, setup_reason) or None.
        """
        start_hm = str(self.cfg.get("brain_trade_start", "09:20"))
        end_hm = str(self.cfg.get("brain_trade_end", "14:15"))
        if not (start_hm <= now_hm <= end_hm):
            return None
        if not (self.allow_ce or self.allow_pe):
            return None
        if not spot_hist:
            return None

        bar = spot_hist[-1]
        bid = id(bar)
        if bid == self.last_bar_id:
            return None
        self.last_bar_id = bid

        o = float(bar.open)
        h = float(bar.high)
        l = float(bar.low)
        c = float(bar.close)
        bar_rng = max(0.5, h - l)
        body = abs(c - o)
        strong_green = (c > o) and (body >= 4.0) and ((c - l) / bar_rng >= 0.55)
        strong_red = (c < o) and (body >= 4.0) and ((h - c) / bar_rng >= 0.55)

        mid_p = float(levels.get("straddle_mid") or 0.0)
        ce_iv = float(levels.get("prev_erz_ce_iv") or levels.get("erz_ce_iv") or 0.0)
        pe_iv = float(levels.get("prev_erz_pe_iv") or levels.get("erz_pe_iv") or 0.0)

        if self.allow_ce and strong_green and spot >= c - 6.0:
            opt_ok = (mid_p <= 0 or atm_ce >= mid_p * 0.85) or (ce_iv > 0 and erz_ce > ce_iv)
            basis_ok = (live_fut >= spot - 5.0)
            if opt_ok and basis_ok:
                tag = "Brain TZ- Bull Reversal" if self.day_bias == "BULL_REVERSAL" else (
                    "Brain Bull Trend Dip" if self.action == "CE_DIP_ZONE" else "Brain Bull Open Momentum"
                )
                return ("BUY CE", "CE", tag)

        if self.allow_pe and strong_red and spot <= c + 6.0:
            opt_ok = (mid_p <= 0 or atm_pe >= mid_p * 0.85) or (pe_iv > 0 and erz_pe > pe_iv)
            basis_ok = (live_fut <= spot + 25.0)
            if opt_ok and basis_ok:
                tag = "Brain TZ+ Bear Reversal" if self.day_bias == "BEAR_REVERSAL" else (
                    "Brain Bear Trend Rally" if self.action == "PE_RALLY_ZONE" else "Brain Bear Open Momentum"
                )
                return ("BUY PE", "PE", tag)

        return None

    def record_shadow_call(
        self,
        side: str,
        opt_type: str,
        strike: int,
        ltp: float,
        spot: float,
        setup_name: str,
        now_ts: float,
        now_hms: str,
    ):
        """Record a read-only hypothetical Brain call (never opens any trade)."""
        cooldown = float(self.cfg.get("brain_watch_call_cooldown_sec", 600.0))
        if (now_ts - self.last_shadow_ts) < cooldown:
            return None
        self.last_shadow_ts = now_ts
        self.shadow_count += 1
        room = self.room_up if opt_type == "CE" else self.room_dn
        wall = self.next_res if opt_type == "CE" else self.next_sup
        rec = {
            "ts": now_hms,
            "side": side,
            "opt_type": opt_type,
            "strike": int(strike),
            "ltp": round(float(ltp), 2),
            "spot": round(float(spot), 1),
            "setup": setup_name,
            "fuel_pct": self.fuel_pct,
            "room_pts": room,
            "wall": wall,
            "count": self.shadow_count,
        }
        self.last_shadow = rec
        return rec

    def to_dict(self) -> dict:
        watch_only = bool(self.cfg.get("brain_watch_only", True)) and not bool(self.cfg.get("auto_brain_mode", False))
        return {
            "bias": self.day_bias,
            "action": self.action,
            "tone": self.tone,
            "story": self.story,
            "day_open": round(self.day_open, 1),
            "day_high": round(self.day_high, 1),
            "day_low": round(self.day_low, 1),
            "day_range": self.day_range,
            "exp_range": self.exp_range,
            "fuel_pct": self.fuel_pct,
            "next_res": self.next_res,
            "next_sup": self.next_sup,
            "room_up": self.room_up,
            "room_dn": self.room_dn,
            "allow_ce": self.allow_ce,
            "allow_pe": self.allow_pe,
            "ce_peak": round(self.ce_peak, 2),
            "pe_peak": round(self.pe_peak, 2),
            "watch_only": watch_only,
            "co_pilot_only": bool(self.cfg.get("brain_co_pilot_only", True)),
            "last_shadow": self.last_shadow,
            "shadow_count": self.shadow_count,
            "history": self.phase_history[-6:],
        }
