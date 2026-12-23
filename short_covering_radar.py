from collections import deque
from datetime import datetime
from zoneinfo import ZoneInfo

IST = ZoneInfo("Asia/Kolkata")


class ShortCoveringRadar:
    """
    Live per-strike OI unwinding, short-covering, and Top-OI Half-Straddle detector (v2.2).
    Piggybacks on the existing 60-second DhanHQ v2 /v2/optionchain poll (0 extra API calls).
    v2.2 Additions:
      - Computes Live Top-OI Half-Straddle RES/SUP (K +/- (CE+PE)/2) dynamically every 60s
        for the #1 Highest-Total-OI strike (entry wall) and Top-3 OI strikes (trail/profit-book zones).
      - Separate non-expiry CLIMAX calibration (|Spot 15m| >= 55 pts & OI <= -28%) vs
        expiry day (|Spot 15m| >= 65 pts & OI <= -35%).
    """

    def __init__(self, cfg: dict, trader=None, notifier=None):
        self.cfg = cfg
        self.trader = trader
        self.notifier = notifier
        self.trade_date = ""
        self._reset_day("")

    def _reset_day(self, td: str):
        self.trade_date = td
        self.history = deque(maxlen=35)  # ~35 mins of 60s snapshots
        self.state = "WARMING_UP"  # WARMING_UP | NEUTRAL | WATCH_CE_SQUEEZE | WATCH_PE_SQUEEZE | CE_SQUEEZE | PE_SQUEEZE
        self.tone = "amber"
        self.strength = "NONE"  # NONE | WATCH | MODERATE | HIGH | CLIMAX
        self.is_climax = False
        self.summary = "Collecting 5m / 15m strike OI history around ATM..."
        self.live_atm = 0
        self.spot_5m_chg = 0.0
        self.spot_15m_chg = 0.0
        self.window_label = "15m"
        self.updated_at = "--:--:--"
        self.strikes = []
        self.top_oi_straddle = {}
        self.top_oi_levels = []
        self.trigger_strike = 0
        self.trigger_side = ""
        self.last_alert_ts = {
            "CE_SQUEEZE": 0.0,
            "PE_SQUEEZE": 0.0,
            "CE_CLIMAX": 0.0,
            "PE_CLIMAX": 0.0,
        }
        self.samples = 0

    def _pick_baseline(self, now_ts: float, target_sec: float, min_sec: float, max_sec: float):
        best = None
        best_diff = 1e9
        for item in self.history:
            age = now_ts - item["ts"]
            if min_sec <= age <= max_sec:
                d = abs(age - target_sec)
                if d < best_diff:
                    best_diff = d
                    best = item
        return best

    def _pct_change(self, cur: int, base: int, min_base: int = 100000):
        if base < min_base or cur <= 0:
            return None
        return round(((cur - base) / float(base)) * 100.0, 2)

    def _compute_top_oi_half_straddles(self, parsed: dict, live_atm: int):
        """
        From existing 60s option chain snapshot (0 extra API calls), compute
        Half-Straddle Breakevens K +/- (CE_LTP + PE_LTP)/2 for the Top-3 Highest Total OI strikes
        within +/- 250 pts of live ATM.
        - #1 strike feeds NiftyBrain's dynamic structural RES/SUP walls.
        - Top-3 strikes provide live profit-book / trail warning zones (never block entries).
        """
        min_tot_oi = int(self.cfg.get("hs_min_total_oi", 200000))
        cands = []
        for st, d in parsed.items():
            if abs(st - live_atm) > 250:
                continue
            ce_ltp = float(d.get("ce_ltp") or 0.0)
            pe_ltp = float(d.get("pe_ltp") or 0.0)
            tot_oi = int(d.get("ce_oi") or 0) + int(d.get("pe_oi") or 0)
            if ce_ltp <= 0.0 or pe_ltp <= 0.0 or tot_oi < min_tot_oi:
                continue
            straddle = round(ce_ltp + pe_ltp, 2)
            half_s = round(straddle / 2.0, 2)
            cands.append({
                "strike": int(st),
                "total_oi": tot_oi,
                "total_oi_lakh": round(tot_oi / 1e5, 1),
                "ce_oi_lakh": round(int(d.get("ce_oi") or 0) / 1e5, 1),
                "pe_oi_lakh": round(int(d.get("pe_oi") or 0) / 1e5, 1),
                "straddle": straddle,
                "half_straddle": half_s,
                "res": round(st + half_s, 2),
                "sup": round(st - half_s, 2),
            })
        if not cands:
            return {}, []
        cands.sort(key=lambda x: x["total_oi"], reverse=True)
        top3 = cands[:3]
        return top3[0], top3

    def update(
        self,
        oc: dict,
        spot: float,
        now_ts: float = None,
        now_hm: str = None,
        trade_date: str = None,
        is_expiry: bool = False,
        is_weekday: bool = True,
    ) -> dict:
        now_dt = datetime.fromtimestamp(now_ts, tz=IST) if now_ts else datetime.now(IST)
        now_ts = float(now_ts if now_ts is not None else now_dt.timestamp())
        now_hm = now_hm or now_dt.strftime("%H:%M")
        td = trade_date or now_dt.strftime("%Y-%m-%d")

        if self.trade_date != td:
            self._reset_day(td)

        if not oc or spot <= 0:
            return self.to_dict()

        live_atm = int(round(spot / 50.0) * 50)
        self.live_atm = live_atm
        self.updated_at = now_dt.strftime("%H:%M:%S")

        # Parse all strikes within +/- 300 pts of live ATM so ATM shifts still have baseline history
        parsed = {}
        for k, legs in oc.items():
            try:
                st = int(round(float(k)))
            except Exception:
                continue
            if abs(st - live_atm) > 300:
                continue
            ce = (legs or {}).get("ce") or {}
            pe = (legs or {}).get("pe") or {}
            parsed[st] = {
                "ce_oi": int(ce.get("oi") or 0),
                "pe_oi": int(pe.get("oi") or 0),
                "ce_prev_oi": int(ce.get("previous_oi") or 0),
                "pe_prev_oi": int(pe.get("previous_oi") or 0),
                "ce_ltp": round(float(ce.get("last_price") or 0.0), 2),
                "pe_ltp": round(float(pe.get("last_price") or 0.0), 2),
                "ce_vol": int(ce.get("volume") or 0),
                "pe_vol": int(pe.get("volume") or 0),
            }

        if not parsed:
            return self.to_dict()

        # Always refresh Live Top-OI Half-Straddle RES/SUP even during warmup (0 extra API calls)
        self.top_oi_straddle, self.top_oi_levels = self._compute_top_oi_half_straddles(parsed, live_atm)

        if not self.history or (now_ts - self.history[-1]["ts"]) >= 30.0:
            self.history.append({"ts": now_ts, "hm": now_hm, "spot": round(spot, 2), "strikes": parsed})
        else:
            self.history[-1] = {"ts": now_ts, "hm": now_hm, "spot": round(spot, 2), "strikes": parsed}

        self.samples = len(self.history)
        base_5m = self._pick_baseline(now_ts, target_sec=300.0, min_sec=180.0, max_sec=450.0)
        base_15m = self._pick_baseline(now_ts, target_sec=900.0, min_sec=540.0, max_sec=1260.0)

        primary_base = base_15m or base_5m
        self.window_label = "15m" if base_15m else ("5m" if base_5m else "0m")

        self.spot_5m_chg = round(spot - base_5m["spot"], 1) if base_5m else 0.0
        self.spot_15m_chg = round(spot - base_15m["spot"], 1) if base_15m else self.spot_5m_chg

        focus_strikes = [live_atm - 100, live_atm - 50, live_atm, live_atm + 50, live_atm + 100]
        min_oi_base = int(self.cfg.get("sc_min_strike_oi", 150000))
        unwind_15m_pct = float(self.cfg.get("sc_unwind_15m_pct", -3.0 if is_expiry else -3.5))
        unwind_5m_pct = float(self.cfg.get("sc_unwind_5m_pct", -2.0 if is_expiry else -2.5))
        build_pct = float(self.cfg.get("sc_opp_build_pct", 2.0))
        spot_15m_min = float(self.cfg.get("sc_spot_15m_pts", 14.0 if is_expiry else 18.0))
        spot_5m_min = float(self.cfg.get("sc_spot_5m_pts", 9.0 if is_expiry else 12.0))

        # Separate Expiry vs Non-Expiry CLIMAX calibration (Dec 22 vs Dec 23)
        if is_expiry:
            climax_spot_pts = float(self.cfg.get("sc_climax_spot_15m_pts", 65.0))
            climax_unwind_pct = float(self.cfg.get("sc_climax_unwind_pct", -35.0))
        else:
            climax_spot_pts = float(self.cfg.get("sc_climax_non_exp_spot_15m_pts", 55.0))
            climax_unwind_pct = float(self.cfg.get("sc_climax_non_exp_unwind_pct", -28.0))

        rows = []
        ce_unwinds = []
        pe_unwinds = []
        net_pe_delta = 0
        net_ce_delta = 0
        pe_build_hit = False
        ce_build_hit = False

        for st in focus_strikes:
            cur = parsed.get(st)
            if not cur:
                continue
            b5 = (base_5m["strikes"].get(st) if base_5m else None) or {}
            b15 = (primary_base["strikes"].get(st) if primary_base else None) or {}

            ce_5m_pct = self._pct_change(cur["ce_oi"], int(b5.get("ce_oi") or 0), min_base=min_oi_base)
            pe_5m_pct = self._pct_change(cur["pe_oi"], int(b5.get("pe_oi") or 0), min_base=min_oi_base)
            ce_15m_pct = self._pct_change(cur["ce_oi"], int(b15.get("ce_oi") or 0), min_base=min_oi_base)
            pe_15m_pct = self._pct_change(cur["pe_oi"], int(b15.get("pe_oi") or 0), min_base=min_oi_base)

            ce_delta = (cur["ce_oi"] - int(b15.get("ce_oi") or 0)) if b15.get("ce_oi") else 0
            pe_delta = (cur["pe_oi"] - int(b15.get("pe_oi") or 0)) if b15.get("pe_oi") else 0
            ce_ltp_chg = round(cur["ce_ltp"] - float(b15.get("ce_ltp") or cur["ce_ltp"]), 2) if b15 else 0.0
            pe_ltp_chg = round(cur["pe_ltp"] - float(b15.get("pe_ltp") or cur["pe_ltp"]), 2) if b15 else 0.0

            ce_day_lakh = round((cur["ce_oi"] - cur["ce_prev_oi"]) / 1e5, 1) if cur["ce_prev_oi"] > 0 else 0.0
            pe_day_lakh = round((cur["pe_oi"] - cur["pe_prev_oi"]) / 1e5, 1) if cur["pe_prev_oi"] > 0 else 0.0

            is_core = abs(st - live_atm) <= 50
            if is_core:
                net_ce_delta += ce_delta
                net_pe_delta += pe_delta

            ce_15m_neg_ok = (ce_15m_pct is not None and ce_15m_pct <= unwind_15m_pct)
            ce_5m_neg_ok = (
                ce_5m_pct is not None and ce_5m_pct <= unwind_5m_pct
                and (ce_15m_pct is None or ce_15m_pct <= -0.5)
            )
            ce_unwinding = (ce_15m_neg_ok or ce_5m_neg_ok) and (ce_delta < 0) and (ce_ltp_chg > 0.0)

            pe_15m_neg_ok = (pe_15m_pct is not None and pe_15m_pct <= unwind_15m_pct)
            pe_5m_neg_ok = (
                pe_5m_pct is not None and pe_5m_pct <= unwind_5m_pct
                and (pe_15m_pct is None or pe_15m_pct <= -0.5)
            )
            pe_unwinding = (pe_15m_neg_ok or pe_5m_neg_ok) and (pe_delta < 0) and (pe_ltp_chg > 0.0)

            pe_building = (
                (pe_15m_pct is not None and pe_15m_pct >= build_pct)
                or (pe_5m_pct is not None and pe_5m_pct >= build_pct and (pe_15m_pct is None or pe_15m_pct > 0.0))
            )
            ce_building = (
                (ce_15m_pct is not None and ce_15m_pct >= build_pct)
                or (ce_5m_pct is not None and ce_5m_pct >= build_pct and (ce_15m_pct is None or ce_15m_pct > 0.0))
            )

            tag = "QUIET"
            if ce_unwinding and pe_building:
                tag = "CE_COVER+PE_ADD"
            elif pe_unwinding and ce_building:
                tag = "PE_COVER+CE_ADD"
            elif ce_unwinding:
                tag = "CE_COVER"
            elif pe_unwinding:
                tag = "PE_COVER"
            elif pe_building and not ce_building:
                tag = "PE_WRITE"
            elif ce_building and not pe_building:
                tag = "CE_WRITE"

            row = {
                "strike": st,
                "is_atm": (st == live_atm),
                "ce_oi_lakh": round(cur["ce_oi"] / 1e5, 1),
                "pe_oi_lakh": round(cur["pe_oi"] / 1e5, 1),
                "ce_day_lakh": ce_day_lakh,
                "pe_day_lakh": pe_day_lakh,
                "ce_5m_pct": ce_5m_pct,
                "pe_5m_pct": pe_5m_pct,
                "ce_15m_pct": ce_15m_pct,
                "pe_15m_pct": pe_15m_pct,
                "ce_delta_lakh": round(ce_delta / 1e5, 1),
                "pe_delta_lakh": round(pe_delta / 1e5, 1),
                "ce_ltp": cur["ce_ltp"],
                "pe_ltp": cur["pe_ltp"],
                "ce_ltp_chg": ce_ltp_chg,
                "pe_ltp_chg": pe_ltp_chg,
                "tag": tag,
            }
            rows.append(row)

            if is_core:
                if ce_unwinding:
                    ce_unwinds.append(row)
                if pe_unwinding:
                    pe_unwinds.append(row)
                if pe_building and st <= live_atm:
                    pe_build_hit = True
                if ce_building and st >= live_atm:
                    ce_build_hit = True

        self.strikes = rows
        self.is_climax = False

        if primary_base is None:
            self.state = "WARMING_UP"
            self.tone = "amber"
            self.strength = "NONE"
            self.trigger_strike = 0
            self.trigger_side = ""
            mins_have = max(1, int((now_ts - self.history[0]["ts"]) // 60) + 1)
            self.summary = f"Warming up strike OI radar ({mins_have}/4 min collected around ATM {live_atm})..."
            return self.to_dict()

        spot_up_ok = (self.spot_15m_chg >= spot_15m_min) or (self.spot_5m_chg >= spot_5m_min and self.spot_15m_chg >= 5.0)
        spot_dn_ok = (self.spot_15m_chg <= -spot_15m_min) or (self.spot_5m_chg <= -spot_5m_min and self.spot_15m_chg <= -5.0)
        min_net_opp = int(self.cfg.get("sc_min_net_opp_oi", 200000))
        pe_support_ok = (net_pe_delta >= min_net_opp) and (pe_build_hit or net_pe_delta >= 500000)
        ce_resist_ok = (net_ce_delta >= min_net_opp) and (ce_build_hit or net_ce_delta >= 500000)

        ce_best = min(ce_unwinds, key=lambda r: (r["ce_15m_pct"] if r["ce_15m_pct"] is not None else 0.0)) if ce_unwinds else None
        pe_best = min(pe_unwinds, key=lambda r: (r["pe_15m_pct"] if r["pe_15m_pct"] is not None else 0.0)) if pe_unwinds else None

        if ce_best and spot_up_ok and pe_support_ok:
            self.state = "CE_SQUEEZE"
            self.trigger_strike = ce_best["strike"]
            self.trigger_side = "CE"
            drop_pct = ce_best["ce_15m_pct"] if ce_best["ce_15m_pct"] is not None else (ce_best["ce_5m_pct"] or 0.0)
            is_climax = (abs(self.spot_15m_chg) >= climax_spot_pts) and (drop_pct <= climax_unwind_pct)
            self.is_climax = is_climax
            if is_climax:
                self.tone = "amber"
                self.strength = "CLIMAX"
                self.summary = (
                    f"⚠️ CALL CLIMAX / EXHAUSTION (TRAIL PROFITS — NO CHASE): {ce_best['strike']} CE OI {drop_pct:+.1f}% "
                    f"({ce_best['ce_delta_lakh']:+.1f}L, LTP ₹{ce_best['ce_ltp']} {ce_best['ce_ltp_chg']:+.1f}) | "
                    f"PE adding ({net_pe_delta/1e5:+.1f}L) | Spot {self.spot_15m_chg:+.1f} pts ({self.window_label}) — blow-off cover!"
                )
            else:
                self.tone = "green"
                high_conf = (len(ce_unwinds) >= 2) or (drop_pct <= -5.0 and self.spot_15m_chg >= 22.0)
                self.strength = "HIGH" if high_conf else "MODERATE"
                self.summary = (
                    f"🔥 CALL SHORT COVERING ({self.strength}): {ce_best['strike']} CE OI {drop_pct:+.1f}% "
                    f"({ce_best['ce_delta_lakh']:+.1f}L, LTP ₹{ce_best['ce_ltp']} {ce_best['ce_ltp_chg']:+.1f}) | "
                    f"PE writers adding ({net_pe_delta/1e5:+.1f}L) | Spot {self.spot_15m_chg:+.1f} pts ({self.window_label})"
                )
            self._maybe_alert("CE_SQUEEZE", ce_best, spot, drop_pct, spot_15m_min, now_ts, now_hm, is_weekday, is_climax=is_climax)
        elif pe_best and spot_dn_ok and ce_resist_ok:
            self.state = "PE_SQUEEZE"
            self.trigger_strike = pe_best["strike"]
            self.trigger_side = "PE"
            drop_pct = pe_best["pe_15m_pct"] if pe_best["pe_15m_pct"] is not None else (pe_best["pe_5m_pct"] or 0.0)
            is_climax = (abs(self.spot_15m_chg) >= climax_spot_pts) and (drop_pct <= climax_unwind_pct)
            self.is_climax = is_climax
            if is_climax:
                self.tone = "amber"
                self.strength = "CLIMAX"
                self.summary = (
                    f"⚠️ PUT CLIMAX / EXHAUSTION (TRAIL PROFITS — NO CHASE): {pe_best['strike']} PE OI {drop_pct:+.1f}% "
                    f"({pe_best['pe_delta_lakh']:+.1f}L, LTP ₹{pe_best['pe_ltp']} {pe_best['pe_ltp_chg']:+.1f}) | "
                    f"CE adding ({net_ce_delta/1e5:+.1f}L) | Spot {self.spot_15m_chg:+.1f} pts ({self.window_label}) — blow-off cover!"
                )
            else:
                self.tone = "red"
                high_conf = (len(pe_unwinds) >= 2) or (drop_pct <= -5.0 and self.spot_15m_chg <= -22.0)
                self.strength = "HIGH" if high_conf else "MODERATE"
                self.summary = (
                    f"🔥 PUT SHORT COVERING ({self.strength}): {pe_best['strike']} PE OI {drop_pct:+.1f}% "
                    f"({pe_best['pe_delta_lakh']:+.1f}L, LTP ₹{pe_best['pe_ltp']} {pe_best['pe_ltp_chg']:+.1f}) | "
                    f"CE writers adding ({net_ce_delta/1e5:+.1f}L) | Spot {self.spot_15m_chg:+.1f} pts ({self.window_label})"
                )
            self._maybe_alert("PE_SQUEEZE", pe_best, spot, drop_pct, spot_15m_min, now_ts, now_hm, is_weekday, is_climax=is_climax)
        elif ce_best:
            self.state = "WATCH_CE_SQUEEZE"
            self.tone = "green"
            self.strength = "WATCH"
            self.trigger_strike = ce_best["strike"]
            self.trigger_side = "CE"
            drop_pct = ce_best["ce_15m_pct"] if ce_best["ce_15m_pct"] is not None else (ce_best["ce_5m_pct"] or 0.0)
            self.summary = (
                f"Early CE unwinding at {ce_best['strike']} CE ({drop_pct:+.1f}% in {self.window_label}); "
                f"waiting for stronger Spot ({self.spot_15m_chg:+.1f}pt) + Put writing confirmation ({net_pe_delta/1e5:+.1f}L)."
            )
        elif pe_best:
            self.state = "WATCH_PE_SQUEEZE"
            self.tone = "red"
            self.strength = "WATCH"
            self.trigger_strike = pe_best["strike"]
            self.trigger_side = "PE"
            drop_pct = pe_best["pe_15m_pct"] if pe_best["pe_15m_pct"] is not None else (pe_best["pe_5m_pct"] or 0.0)
            self.summary = (
                f"Early PE unwinding at {pe_best['strike']} PE ({drop_pct:+.1f}% in {self.window_label}); "
                f"waiting for stronger Spot ({self.spot_15m_chg:+.1f}pt) + Call writing confirmation ({net_ce_delta/1e5:+.1f}L)."
            )
        else:
            self.state = "NEUTRAL"
            self.tone = "amber"
            self.strength = "NONE"
            self.trigger_strike = 0
            self.trigger_side = ""
            self.summary = (
                f"No active short squeeze around ATM {live_atm} "
                f"(Spot {self.window_label}: {self.spot_15m_chg:+.1f}pt | Core OI Δ: CE {net_ce_delta/1e5:+.1f}L, PE {net_pe_delta/1e5:+.1f}L)."
            )

        return self.to_dict()

    def _maybe_alert(
        self,
        kind: str,
        row: dict,
        spot: float,
        drop_pct: float,
        spot_15m_min: float,
        now_ts: float,
        now_hm: str,
        is_weekday: bool,
        is_climax: bool = False,
    ):
        if not is_weekday or not ("09:20" <= now_hm <= "15:15"):
            return
        tg_high_only = bool(self.cfg.get("sc_tg_high_only", False))
        strong_mod = (drop_pct <= -5.0 and abs(self.spot_15m_chg) >= spot_15m_min)
        if not is_climax:
            if tg_high_only and self.strength != "HIGH":
                return
            if self.strength != "HIGH" and not strong_mod:
                return
        cd_key = ("CE_CLIMAX" if kind == "CE_SQUEEZE" else "PE_CLIMAX") if is_climax else kind
        cooldown_sec = float(self.cfg.get("sc_alert_cooldown_sec", 600.0))
        if (now_ts - self.last_alert_ts.get(cd_key, 0.0)) < cooldown_sec:
            return
        self.last_alert_ts[cd_key] = now_ts
        if self.trader and hasattr(self.trader, "log_event"):
            try:
                self.trader.log_event("SQUEEZE", self.summary)
            except Exception:
                pass
        if self.notifier:
            try:
                if hasattr(self.notifier, "alert_short_covering"):
                    self.notifier.alert_short_covering(
                        kind=kind,
                        strength="CLIMAX · EXHAUSTION" if is_climax else self.strength,
                        strike=row["strike"],
                        spot=spot,
                        spot_chg=self.spot_15m_chg,
                        window=self.window_label,
                        summary=self.summary,
                    )
                elif hasattr(self.notifier, "send_async"):
                    self.notifier.send_async(f"<b>[SHORT COVERING]</b>\n{self.summary}")
            except Exception:
                pass

    def to_dict(self) -> dict:
        return {
            "state": self.state,
            "tone": self.tone,
            "strength": self.strength,
            "is_climax": self.is_climax,
            "summary": self.summary,
            "live_atm": self.live_atm,
            "spot_5m_chg": self.spot_5m_chg,
            "spot_15m_chg": self.spot_15m_chg,
            "window": self.window_label,
            "updated_at": self.updated_at,
            "samples": self.samples,
            "trigger_strike": self.trigger_strike,
            "trigger_side": self.trigger_side,
            "top_oi_straddle": self.top_oi_straddle,
            "top_oi_levels": self.top_oi_levels,
            "strikes": self.strikes,
        }
