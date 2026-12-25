import sqlite3
import time
from datetime import datetime
from zoneinfo import ZoneInfo

IST = ZoneInfo("Asia/Kolkata")


class NiftyBrain:
    """
    Stateful day-narrative engine for NIFTY 50 options trading (v2.4 — Intraday Chg-OI Walls + Broken-Strike Tracker).
    Tracks five human-style checks using only existing app data (zero extra API calls):
      1. Daily & Active-Leg Fuel Tank (prevents permanent 72% freeze on trend/expiry & reversal legs)
      2. Opening Memory & Latched Day Thesis (TZ-/TZ+ bounces + intraday short-covering reversals)
      3. Complete Structural Walls (TZ, CPR R4/S4, BEP, ALL AC S1-S3/R1-R3, Total OI walls,
         Live Top-OI Half-Straddle RES/SUP, AND Nearest Intraday Chg-OI Support/Resistance)
         with 15pt decisive wall-clearance (fixes 3pt ping-pong) + Top-3 HS profit-book/trail warning
      4. Live Broken/Flipped Strike Detector (tracks per-strike intraday Chg-OI peaks & immediately
         flags 25,450 / 25,400 Put or Call walls breaking & flipping, hours before total-OI walls snap)
      5. Brain Co-Pilot Veto (blocks counter-trend & NO_CHASE_FLOOR/ROOF ERZ trades without opening
         autonomous trades) + 300s same-bias alert cooldown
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
        self.cpcr_min = 99.0
        self.cpcr_max = 0.0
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
        self.top_oi_hs = {}
        self.hs_trail_note = ""
        self.fuel_pct = 0.0
        self.leg_fuel_pct = 0.0
        self.day_range = 0.0
        self.exp_range = 200.0
        self.allow_ce = False
        self.allow_pe = False
        self.last_alert_key = ""
        self.last_alert_bias = ""
        self.last_alert_ts = 0.0
        self.last_bar_id = None
        self.last_shadow = None
        self.last_shadow_ts = 0.0
        self.shadow_count = 0
        self.phase_history = []
        self.ce_hist = []
        self.pe_hist = []
        self.spot_hist = []  # (hm, spot) for consolidation-base detection
        self.rev_anchor_low = 0.0
        self.rev_anchor_high = 0.0
        self.leg_anchor_spot = 0.0
        self._last_oi_sig = None
        # v2.4: Intraday Chg-OI Strike Walls & Broken/Flipped Strike Memory
        self.strike_ce_chg_peak = {}
        self.strike_pe_chg_peak = {}
        self.chg_oi_walls = {}
        self.wall_break_alert_ts = {}
        self.wall_break_history = []

    def update_chg_oi_walls(
        self,
        oc: dict,
        spot: float,
        now_hm: str,
        trade_date: str,
        now_ts: float = None,
    ) -> dict:
        """
        Analyze live per-strike Intraday Change-in-OI (oi - previous_oi) directly from the
        already-fetched DhanHQ option chain dict (zero extra API calls).
        Detects:
          - Nearest active intraday Put Support & Call Resistance strikes
          - Strongest intraday Chg-OI Put Wall & Call Wall
          - Broken / flipped Put supports (SUP -> RES) and Call resistances (RES -> SUP),
            catching both net-negative unwinding AND sharp drops from today's intraday OI peak.
        """
        if trade_date and self.trade_date != trade_date:
            self._reset_day(trade_date)

        if not oc or spot <= 0:
            return dict(self.chg_oi_walls)

        now = float(now_ts if now_ts is not None else time.time())
        max_dist = float(self.cfg.get("brain_chg_wall_range_pts", 400.0))
        min_defend = int(self.cfg.get("brain_chg_min_defend_oi", 300000))
        min_unwind = int(self.cfg.get("brain_chg_min_unwind_oi", 200000))
        peak_unwind = int(self.cfg.get("brain_chg_peak_unwind_oi", 300000))
        min_flip = int(self.cfg.get("brain_chg_min_flip_oi", 300000))
        brk_cd = float(self.cfg.get("brain_wall_break_cooldown_sec", 900.0))

        parsed = []
        for k, legs in oc.items():
            try:
                st = int(round(float(k)))
            except Exception:
                continue
            if abs(st - spot) > max_dist:
                continue
            ce = (legs or {}).get("ce") or {}
            pe = (legs or {}).get("pe") or {}
            c_oi = int(ce.get("oi") or 0)
            p_oi = int(pe.get("oi") or 0)
            c_prev = int(ce.get("previous_oi") or 0)
            p_prev = int(pe.get("previous_oi") or 0)
            ce_chg = (c_oi - c_prev) if c_prev > 0 else 0
            pe_chg = (p_oi - p_prev) if p_prev > 0 else 0

            # Track intraday per-strike positive OI build peaks (catches intraday reversals even while net Chg-OI > 0)
            if ce_chg > self.strike_ce_chg_peak.get(st, 0):
                self.strike_ce_chg_peak[st] = ce_chg
            if pe_chg > self.strike_pe_chg_peak.get(st, 0):
                self.strike_pe_chg_peak[st] = pe_chg

            ce_drop = max(0, self.strike_ce_chg_peak.get(st, 0) - ce_chg)
            pe_drop = max(0, self.strike_pe_chg_peak.get(st, 0) - pe_chg)
            parsed.append({
                "strike": st,
                "ce_oi": c_oi,
                "pe_oi": p_oi,
                "ce_chg": ce_chg,
                "pe_chg": pe_chg,
                "ce_drop": ce_drop,
                "pe_drop": pe_drop,
            })

        if not parsed:
            return dict(self.chg_oi_walls)

        # 1. Detect Broken / Flipped Strikes
        broken_sups = []  # Put support broken -> flipped to Call resistance (spot at or below strike)
        broken_ress = []  # Call resistance broken -> flipped to Put support (spot at or above strike)
        broken_sup_set = set()
        broken_res_set = set()

        for row in parsed:
            st = row["strike"]
            ce_chg, pe_chg = row["ce_chg"], row["pe_chg"]
            ce_drop, pe_drop = row["ce_drop"], row["pe_drop"]

            # Put support breaking right at/above Spot (e.g. 25,450 / 25,400 cracking on the way down)
            if (spot - 10.0) <= st <= (spot + 250.0):
                pe_unwinding = (pe_chg <= -min_unwind) or (pe_drop >= peak_unwind)
                ce_piling = (ce_chg >= min_flip) and (ce_chg > pe_chg)
                if pe_unwinding and ce_piling:
                    broken_sup_set.add(st)
                    broken_sups.append({
                        "strike": st,
                        "pe_chg": pe_chg,
                        "ce_chg": ce_chg,
                        "pe_chg_l": round(pe_chg / 1e5, 1),
                        "ce_chg_l": round(ce_chg / 1e5, 1),
                        "pe_drop_l": round(pe_drop / 1e5, 1),
                    })

            # Call resistance breaking right at/below Spot (e.g. 25,400 / 25,450 cracking on a rally)
            if (spot - 250.0) <= st <= (spot + 10.0):
                ce_unwinding = (ce_chg <= -min_unwind) or (ce_drop >= peak_unwind)
                pe_piling = (pe_chg >= min_flip) and (pe_chg > ce_chg)
                if ce_unwinding and pe_piling:
                    broken_res_set.add(st)
                    broken_ress.append({
                        "strike": st,
                        "ce_chg": ce_chg,
                        "pe_chg": pe_chg,
                        "ce_chg_l": round(ce_chg / 1e5, 1),
                        "pe_chg_l": round(pe_chg / 1e5, 1),
                        "ce_drop_l": round(ce_drop / 1e5, 1),
                    })

        # Sort broken strikes nearest to Spot first
        broken_sups.sort(key=lambda x: abs(x["strike"] - spot))
        broken_ress.sort(key=lambda x: abs(x["strike"] - spot))

        # 2. Nearest Active Intraday Put Support & Call Resistance
        sup_cands = [
            r for r in parsed
            if r["strike"] <= spot + 15.0
            and r["strike"] not in broken_sup_set
            and r["pe_chg"] >= min_defend
            and r["pe_chg"] > r["ce_chg"]
            and r["pe_drop"] < peak_unwind
        ]
        res_cands = [
            r for r in parsed
            if r["strike"] >= spot - 15.0
            and r["strike"] not in broken_res_set
            and r["ce_chg"] >= min_defend
            and r["ce_chg"] > r["pe_chg"]
            and r["ce_drop"] < peak_unwind
        ]

        nearest_sup_row = max(sup_cands, key=lambda x: x["strike"]) if sup_cands else None
        nearest_res_row = min(res_cands, key=lambda x: x["strike"]) if res_cands else None

        # Strongest intraday Chg-OI Put & Call walls (within max_dist on their respective sides)
        pe_wall_cands = [
            r for r in parsed
            if r["strike"] <= spot + 25.0 and r["strike"] not in broken_sup_set and r["pe_chg"] >= min_defend
        ]
        ce_wall_cands = [
            r for r in parsed
            if r["strike"] >= spot - 25.0 and r["strike"] not in broken_res_set and r["ce_chg"] >= min_defend
        ]
        top_pe_row = max(pe_wall_cands, key=lambda x: x["pe_chg"]) if pe_wall_cands else None
        top_ce_row = max(ce_wall_cands, key=lambda x: x["ce_chg"]) if ce_wall_cands else None

        def _fmt_wall(r, side_key):
            if not r:
                return {}
            val = r["pe_chg"] if side_key == "pe" else r["ce_chg"]
            opp = r["ce_chg"] if side_key == "pe" else r["pe_chg"]
            return {
                "strike": r["strike"],
                "chg": val,
                "chg_l": round(val / 1e5, 1),
                "opp_chg_l": round(opp / 1e5, 1),
            }

        nearest_sup = _fmt_wall(nearest_sup_row, "pe")
        nearest_res = _fmt_wall(nearest_res_row, "ce")
        chg_put_wall = _fmt_wall(top_pe_row, "pe")
        chg_call_wall = _fmt_wall(top_ce_row, "ce")

        # 3. Emit deduplicated new break events (15-min per-strike cooldown; near-spot active market hours only)
        new_breaks = []
        alert_dist = float(self.cfg.get("brain_wall_break_alert_dist_pts", 125.0))
        in_mkt = ("09:20" <= now_hm <= "15:25")
        if in_mkt:
            for item in broken_sups[:3]:
                st = item["strike"]
                if abs(st - spot) > alert_dist:
                    continue
                akey = ("SUP_BROKEN", st)
                if (now - self.wall_break_alert_ts.get(akey, 0.0)) >= brk_cd:
                    self.wall_break_alert_ts[akey] = now
                    drop_note = f" (peak -{item['pe_drop_l']:.1f}L)" if item["pe_chg_l"] > -2.0 and item["pe_drop_l"] > 0 else ""
                    nxt_s = nearest_sup.get("strike") or chg_put_wall.get("strike") or 0
                    nxt_txt = f" | Next Chg-SUP: {nxt_s}" if nxt_s else " | No near Chg-SUP"
                    msg = (
                        f"SUP BROKEN -> RES: {st} (PE {item['pe_chg_l']:+.1f}L{drop_note}, "
                        f"CE {item['ce_chg_l']:+.1f}L) @ Spot {spot:.1f}{nxt_txt}"
                    )
                    tg_msg = (
                        f"🧱 <b>INTRA CHG-OI SUPPORT BROKEN</b>\n"
                        f"<b>{st} SUP → RES</b> @ Spot {spot:.1f}\n"
                        f"PE Chg: <b>{item['pe_chg_l']:+.1f}L</b>{drop_note} | CE Writers: <b>{item['ce_chg_l']:+.1f}L</b>"
                        f"{nxt_txt}\n"
                        f"🕒 <i>{now_hm} IST</i>"
                    )
                    ev = {"ts": now_hm, "kind": "SUP_BROKEN", "strike": st, "msg": msg, "tg_msg": tg_msg}
                    new_breaks.append(ev)
                    self.wall_break_history.append({"ts": now_hm, "kind": "SUP_BROKEN", "strike": st, "label": f"{st} SUP→RES"})

            for item in broken_ress[:3]:
                st = item["strike"]
                if abs(st - spot) > alert_dist:
                    continue
                akey = ("RES_BROKEN", st)
                if (now - self.wall_break_alert_ts.get(akey, 0.0)) >= brk_cd:
                    self.wall_break_alert_ts[akey] = now
                    drop_note = f" (peak -{item['ce_drop_l']:.1f}L)" if item["ce_chg_l"] > -2.0 and item["ce_drop_l"] > 0 else ""
                    nxt_r = nearest_res.get("strike") or chg_call_wall.get("strike") or 0
                    nxt_txt = f" | Next Chg-RES: {nxt_r}" if nxt_r else " | No near Chg-RES"
                    msg = (
                        f"RES BROKEN -> SUP: {st} (CE {item['ce_chg_l']:+.1f}L{drop_note}, "
                        f"PE {item['pe_chg_l']:+.1f}L) @ Spot {spot:.1f}{nxt_txt}"
                    )
                    tg_msg = (
                        f"🚀 <b>INTRA CHG-OI RESISTANCE BROKEN</b>\n"
                        f"<b>{st} RES → SUP</b> @ Spot {spot:.1f}\n"
                        f"CE Chg: <b>{item['ce_chg_l']:+.1f}L</b>{drop_note} | PE Writers: <b>{item['pe_chg_l']:+.1f}L</b>"
                        f"{nxt_txt}\n"
                        f"🕒 <i>{now_hm} IST</i>"
                    )
                    ev = {"ts": now_hm, "kind": "RES_BROKEN", "strike": st, "msg": msg, "tg_msg": tg_msg}
                    new_breaks.append(ev)
                    self.wall_break_history.append({"ts": now_hm, "kind": "RES_BROKEN", "strike": st, "label": f"{st} RES→SUP"})

            if len(self.wall_break_history) > 12:
                self.wall_break_history = self.wall_break_history[-12:]

        # Build concise dashboard summary
        sup_lbl = f"S:{nearest_sup['strike']}({nearest_sup['chg_l']:+.1f}L)" if nearest_sup else "S:None"
        res_lbl = f"R:{nearest_res['strike']}({nearest_res['chg_l']:+.1f}L)" if nearest_res else "R:None"
        parts = [sup_lbl, res_lbl]
        if broken_sups:
            parts.append("BrkSUP:" + ",".join(str(x["strike"]) for x in broken_sups[:3]))
        if broken_ress:
            parts.append("BrkRES:" + ",".join(str(x["strike"]) for x in broken_ress[:3]))

        self.chg_oi_walls = {
            "ts": now_hm,
            "spot": round(spot, 1),
            "nearest_sup": nearest_sup,
            "nearest_res": nearest_res,
            "chg_put_wall": chg_put_wall,
            "chg_call_wall": chg_call_wall,
            "broken_sups": broken_sups[:4],
            "broken_ress": broken_ress[:4],
            "summary": " | ".join(parts),
            "history": self.wall_break_history[-6:],
        }
        out = dict(self.chg_oi_walls)
        out["new_breaks"] = new_breaks
        return out

    def _extract_walls(self, levels: dict, src: dict = None, spot: float = 0.0):
        tz_lo = float(levels.get("tz_low") or 0.0)
        tz_hi = float(levels.get("tz_high") or 0.0)
        bep_lo = float(levels.get("bep_lower") or 0.0)
        bep_hi = float(levels.get("bep_upper") or 0.0)
        insts = levels.get("instruments") or {}
        spot_meta = insts.get("NIFTY_SPOT") or {}
        cpr = spot_meta.get("cpr") or {}
        act = spot_meta.get("active_levels") or {}

        s_oi = src if src is not None else levels
        cw = float(s_oi.get("oi_call_wall") or 0.0)
        pw = float(s_oi.get("oi_put_wall") or 0.0)

        # Include ONLY the #1 Highest-Total-OI strike's Live Half-Straddle RES/SUP in entry walls
        # (other Top-3 Half-Straddle levels are used strictly as trail/profit-book hints, never entry blockers)
        sc = levels.get("short_covering") or {}
        top_hs = sc.get("top_oi_straddle") or {}
        hs_res = float(top_hs.get("res") or 0.0)
        hs_sup = float(top_hs.get("sup") or 0.0)

        # v2.4: Integrate Intraday Chg-OI Walls & Flipped Broken Strikes
        # (Only during live updates, not DB replay where oi_override lacks per-strike chain)
        cw_data = (levels.get("oi_chg_walls") or self.chg_oi_walls) if src is None else {}
        min_wall_oi = int(self.cfg.get("brain_chg_wall_min_oi", 500000))
        brk_sup_strikes = {int(x["strike"]) for x in (cw_data.get("broken_sups") or []) if x.get("strike")}
        brk_res_strikes = {int(x["strike"]) for x in (cw_data.get("broken_ress") or []) if x.get("strike")}

        # Strip stale total-OI walls that have already broken intraday!
        if pw > 0 and int(round(pw)) in brk_sup_strikes:
            pw = 0.0
        if cw > 0 and int(round(cw)) in brk_res_strikes:
            cw = 0.0

        res_lvls = [tz_hi, float(cpr.get("r4") or 0.0), bep_hi, cw, hs_res]
        for item in (act.get("res") or []):
            lv = float((item or {}).get("level") or 0.0)
            if lv > 0:
                res_lvls.append(lv)

        sup_lvls = [tz_lo, float(cpr.get("s4") or 0.0), bep_lo, pw, hs_sup]
        for item in (act.get("sup") or []):
            lv = float((item or {}).get("level") or 0.0)
            if lv > 0:
                sup_lvls.append(lv)

        # Add high-conviction active Intraday Chg-OI walls (>= 5L default) + flipped broken strikes
        for key in ("nearest_res", "chg_call_wall"):
            w = cw_data.get(key) or {}
            if int(w.get("chg") or 0) >= min_wall_oi and float(w.get("strike") or 0) > 0:
                res_lvls.append(float(w["strike"]))
        for key in ("nearest_sup", "chg_put_wall"):
            w = cw_data.get(key) or {}
            if int(w.get("chg") or 0) >= min_wall_oi and float(w.get("strike") or 0) > 0:
                sup_lvls.append(float(w["strike"]))

        for st in brk_sup_strikes:
            if spot <= 0 or st <= spot + 200.0:
                res_lvls.append(float(st))
        for st in brk_res_strikes:
            if spot <= 0 or st >= spot - 200.0:
                sup_lvls.append(float(st))

        ceilings = sorted({round(v, 2) for v in res_lvls if v > 0})
        floors = sorted({round(v, 2) for v in sup_lvls if v > 0}, reverse=True)
        return tz_lo, tz_hi, bep_lo, bep_hi, ceilings, floors

    def _compute_hs_trail_note(self, spot: float, levels: dict) -> str:
        """Non-blocking profit-book / trail warning when Spot approaches a Top-3 OI Half-Straddle level."""
        sc = levels.get("short_covering") or {}
        top3 = sc.get("top_oi_levels") or []
        if not top3 or spot <= 0:
            return ""
        band = float(self.cfg.get("hs_trail_warn_pts", 15.0))
        hits = []
        for item in top3:
            st = int(item.get("strike") or 0)
            res = float(item.get("res") or 0.0)
            sup = float(item.get("sup") or 0.0)
            if res > 0 and abs(spot - res) <= band:
                hits.append((abs(spot - res), f"{st} HS-RES {res:.0f}"))
            if sup > 0 and abs(spot - sup) <= band:
                hits.append((abs(spot - sup), f"{st} HS-SUP {sup:.0f}"))
        if not hits:
            return ""
        hits.sort(key=lambda x: x[0])
        return "Trail/Book near " + " & ".join(lbl for _, lbl in hits[:2])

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

        src = oi_override if oi_override is not None else levels
        tz_lo, tz_hi, bep_lo, bep_hi, ceilings, floors = self._extract_walls(levels, src=src, spot=spot)
        atm = float(levels.get("atm_strike") or 0.0)
        is_expiry = (str(levels.get("expiry") or "") == trade_date)
        exp_rng = max(180.0, float(levels.get("straddle_sum") or levels.get("erz_total_range") or 240.0))
        self.exp_range = round(exp_rng, 1)

        pcr = float(src.get("oi_pcr") or 0.0)
        cpcr = float(src.get("oi_chg_pcr") or 0.0)
        ce_cr = float(src.get("oi_ce_chg_cr") or 0.0)
        pe_cr = float(src.get("oi_pe_chg_cr") or 0.0)
        net_oi = float(src.get("oi_net_diff_cr") if src.get("oi_net_diff_cr") is not None else round(pe_cr - ce_cr, 2))
        cw = int(src.get("oi_call_wall") or 0)
        pw = int(src.get("oi_put_wall") or 0)

        sc = levels.get("short_covering") or {}
        sc_state = str(sc.get("state") or "")
        sc_strength = str(sc.get("strength") or "")
        sc_ce_squeeze = (sc_state == "CE_SQUEEZE")
        sc_pe_squeeze = (sc_state == "PE_SQUEEZE")
        sc_ce_high = (sc_ce_squeeze and sc_strength == "HIGH")
        sc_pe_high = (sc_pe_squeeze and sc_strength == "HIGH")

        self.top_oi_hs = dict(sc.get("top_oi_straddle") or {})
        self.hs_trail_note = self._compute_hs_trail_note(spot, levels)

        prev_action = self.action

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

            if not self.spot_hist or self.spot_hist[-1][0] != now_hm:
                self.spot_hist.append((now_hm, round(spot, 2)))
                if len(self.spot_hist) > 90:
                    self.spot_hist = self.spot_hist[-90:]

            oi_sig = (round(ce_cr, 2), round(pe_cr, 2), round(cpcr, 2))
            if oi_sig != self._last_oi_sig and (ce_cr != 0.0 or pe_cr != 0.0 or cpcr != 0.0):
                self._last_oi_sig = oi_sig
                self.ce_peak = max(self.ce_peak, ce_cr)
                self.pe_peak = max(self.pe_peak, pe_cr)
                if cpcr > 0:
                    self.cpcr_min = min(self.cpcr_min, cpcr)
                    self.cpcr_max = max(self.cpcr_max, cpcr)
                self.ce_hist.append(ce_cr)
                self.pe_hist.append(pe_cr)
                if len(self.ce_hist) > 60:
                    self.ce_hist = self.ce_hist[-60:]
                    self.pe_hist = self.pe_hist[-60:]

        # 1. Fuel & extension (day total + active-leg tracking)
        self.day_range = round(self.day_high - self.day_low, 1) if (self.day_high > 0 and self.day_low > 0) else 0.0
        self.fuel_pct = round((self.day_range / exp_rng) * 100.0, 1) if exp_rng > 0 else 0.0
        from_low = round(spot - self.day_low, 1) if self.day_low > 0 else 0.0
        from_high = round(self.day_high - spot, 1) if self.day_high > 0 else 0.0

        # Detect 45-min consolidation base (resets trend-leg exhaustion after sideways digestion)
        if len(self.spot_hist) >= 35:
            win_spots = [p for _, p in self.spot_hist[-40:]]
            if (max(win_spots) - min(win_spots)) <= 50.0:
                self.leg_anchor_spot = round(sum(win_spots[-10:]) / len(win_spots[-10:]), 1)

        # 2. Nearest structural ceiling / floor (includes Live Top-OI HS + Intraday Chg-OI walls)
        # Keep an active wall in view until Spot decisively clears it by wall_clear (default 15 pts),
        # preventing 3pt boundary ping-pong (e.g. 25,276 <-> 25,000) while allowing clean post-break retests.
        wall_clear = float(self.cfg.get("brain_wall_clear_pts", 15.0))

        def _res_active(lv: float) -> bool:
            if lv >= spot:
                return True
            return (spot - wall_clear <= lv < spot) and (self.day_high <= 0 or self.day_high <= lv + wall_clear)

        def _sup_active(lv: float) -> bool:
            if lv <= spot:
                return True
            return (spot < lv <= spot + wall_clear) and (self.day_low <= 0 or self.day_low >= lv - wall_clear)

        cand_res = next((lv for lv in ceilings if _res_active(lv)), None)
        cand_sup = next((lv for lv in floors if _sup_active(lv)), None)
        self.next_res = cand_res if cand_res is not None else (bep_hi if bep_hi > spot else round(spot + 100.0, 1))
        self.next_sup = cand_sup if cand_sup is not None else (bep_lo if 0 < bep_lo < spot else round(spot - 100.0, 1))
        self.room_up = round(max(0.0, self.next_res - spot), 1)
        self.room_dn = round(max(0.0, spot - self.next_sup), 1)

        # 3. Latched Day Thesis (symmetric Bull & Bear, with intraday short-covering reversal)
        has_oi = (pcr != 0.0 or cpcr != 0.0 or ce_cr != 0.0 or pe_cr != 0.0)
        ce_unwind_amt = round(self.ce_peak - ce_cr, 2)
        pe_unwind_amt = round(self.pe_peak - pe_cr, 2)
        ce_unwound = (self.ce_peak >= 2.5 and ce_unwind_amt >= 0.40)
        pe_unwound = (self.pe_peak >= 2.5 and pe_unwind_amt >= 0.40)
        heavy_ce_unwind = (ce_unwind_amt >= 1.50) or (self.ce_peak >= 2.5 and (ce_unwind_amt / max(0.1, self.ce_peak)) >= 0.12)
        heavy_pe_unwind = (pe_unwind_amt >= 1.50) or (self.pe_peak >= 2.5 and (pe_unwind_amt / max(0.1, self.pe_peak)) >= 0.12)
        pw_up = (self.open_put_wall > 0 and pw > self.open_put_wall)
        cw_dn = (self.open_call_wall > 0 and 0 < cw < self.open_call_wall)

        if now_hm >= "09:18" and has_oi:
            ce_rising = (len(self.ce_hist) >= 4 and (ce_cr - min(self.ce_hist[-4:])) >= 0.25)
            pe_rising = (len(self.pe_hist) >= 4 and (pe_cr - min(self.pe_hist[-4:])) >= 0.25)
            cpcr_turned_up = (self.cpcr_min < 90.0 and cpcr >= self.cpcr_min + 0.25)
            cpcr_turned_dn = (self.cpcr_max > 0.0 and cpcr > 0 and cpcr <= self.cpcr_max - 0.25)

            # 1) Structural invalidation of existing latched thesis
            if self.day_bias == "BULL_TREND":
                if ((atm > 0 and spot < atm - 25.0) and cpcr < 0.90) or (from_high >= 55.0 and heavy_pe_unwind and cpcr <= 0.95):
                    self.day_bias = "NEUTRAL"
            elif self.day_bias == "BEAR_TREND":
                if ((atm > 0 and spot > atm + 25.0) and cpcr > 1.15) or (from_low >= 55.0 and heavy_ce_unwind and cpcr >= 1.05):
                    self.day_bias = "NEUTRAL"
            elif self.day_bias == "BULL_REVERSAL":
                broke_rev_low = (self.rev_anchor_low > 0 and spot < self.rev_anchor_low - 15.0)
                if (broke_rev_low or (self.rev_anchor_low <= 0 and tz_lo > 0 and spot < tz_lo - 15.0)) and cpcr < 0.60 and not ce_unwound:
                    self.day_bias = "BEAR_OPEN"
            elif self.day_bias == "BEAR_REVERSAL":
                broke_rev_hi = (self.rev_anchor_high > 0 and spot > self.rev_anchor_high + 15.0)
                if (broke_rev_hi or (self.rev_anchor_high <= 0 and tz_hi > 0 and spot > tz_hi + 15.0)) and cpcr > 1.45 and not pe_unwound:
                    self.day_bias = "BULL_OPEN"

            # 2a) Morning TZ-/TZ+ Reversal Turn + 2b) Intraday Short-Covering Reversal
            rev_buf = 20.0 if is_expiry else 30.0
            rev_ext = 35.0 if is_expiry else 45.0
            if self.day_bias in ("NEUTRAL", "BEAR_OPEN", "BEAR_TREND"):
                tz_bull_rev = (
                    self.touched_tz_lo and tz_lo > 0 and spot >= tz_lo + rev_buf
                    and from_low >= rev_ext and ce_unwound and (pw_up or (pe_cr >= 2.5 and pe_rising))
                )
                intraday_bull_rev = (
                    from_low >= (40.0 if is_expiry else 50.0)
                    and heavy_ce_unwind
                    and (sc_ce_squeeze or (cpcr_turned_up and (pe_rising or pw_up)) or (cpcr >= 1.05 and pe_cr > ce_cr))
                )
                if tz_bull_rev or intraday_bull_rev:
                    self.day_bias = "BULL_REVERSAL"
                    self.rev_anchor_low = self.day_low

            if self.day_bias in ("NEUTRAL", "BULL_OPEN", "BULL_TREND"):
                not_extreme_bull = (cpcr < 1.50 or cw_dn)
                tz_bear_rev = (
                    self.touched_tz_hi and tz_hi > 0 and spot <= tz_hi - rev_buf
                    and from_high >= rev_ext and pe_unwound and not_extreme_bull and (cw_dn or (ce_cr >= 2.5 and ce_rising))
                )
                intraday_bear_rev = (
                    from_high >= (40.0 if is_expiry else 50.0)
                    and heavy_pe_unwind
                    and (sc_pe_squeeze or (cpcr_turned_dn and (ce_rising or cw_dn)) or (0 < cpcr <= 0.95 and ce_cr > pe_cr))
                )
                if tz_bear_rev or intraday_bear_rev:
                    self.day_bias = "BEAR_REVERSAL"
                    self.rev_anchor_high = self.day_high

            # 3) Confirmed Trend Continuation
            if cpcr >= 1.35 and pe_cr > ce_cr and not pe_unwound and self.day_bias != "BEAR_REVERSAL":
                if (atm <= 0 or spot > atm) or (self.day_bias == "BULL_REVERSAL" and from_low >= 80.0):
                    self.day_bias = "BULL_TREND"
            elif 0 < cpcr <= 0.70 and ce_cr > pe_cr and not ce_unwound and self.day_bias != "BULL_REVERSAL":
                if (atm <= 0 or spot < atm) or (self.day_bias == "BEAR_REVERSAL" and from_high >= 80.0):
                    self.day_bias = "BEAR_TREND"

            # 4) Early opening directional latch
            if self.day_bias == "NEUTRAL" and self.day_open > 0:
                if 0 < cpcr <= 0.65 and ce_cr >= pe_cr + 1.5 and spot <= self.day_open - 35.0 and not ce_unwound:
                    self.day_bias = "BEAR_OPEN"
                elif cpcr >= 1.45 and pe_cr >= ce_cr + 1.5 and spot >= self.day_open + 35.0 and not pe_unwound:
                    self.day_bias = "BULL_OPEN"

        # 4. Location, Dynamic Fuel & Action Verdict (with 10pt hysteresis around walls)
        base_max_fuel = float(self.cfg.get("brain_max_fuel_pct", 72.0))
        trend_max_fuel = float(self.cfg.get("brain_trend_max_fuel_pct", 135.0))
        default_room = 30.0 if is_expiry else 40.0
        min_room = float(self.cfg.get("brain_min_room_pts", default_room))
        hyst = float(self.cfg.get("brain_wall_hysteresis_pts", 10.0))
        roof_band = 25.0 if is_expiry else 35.0

        if self.day_bias == "BULL_REVERSAL":
            self.leg_fuel_pct = round((from_low / exp_rng) * 100.0, 1) if exp_rng > 0 else self.fuel_pct
        elif self.day_bias == "BEAR_REVERSAL":
            self.leg_fuel_pct = round((from_high / exp_rng) * 100.0, 1) if exp_rng > 0 else self.fuel_pct
        elif self.leg_anchor_spot > 0:
            self.leg_fuel_pct = round((abs(spot - self.leg_anchor_spot) / exp_rng) * 100.0, 1) if exp_rng > 0 else self.fuel_pct
        else:
            self.leg_fuel_pct = self.fuel_pct

        bull_momentum_override = (cpcr >= 1.65 and net_oi >= 3.0) or sc_ce_high
        bear_momentum_override = (0 < cpcr <= 0.45 and net_oi <= -3.0) or sc_pe_high
        eff_bull_fuel_cap = trend_max_fuel if bull_momentum_override else base_max_fuel
        eff_bear_fuel_cap = trend_max_fuel if bear_momentum_override else base_max_fuel

        req_room_up = (min_room + hyst) if prev_action == "NO_CHASE_ROOF" else min_room
        req_room_dn = (min_room + hyst) if prev_action == "NO_CHASE_FLOOR" else min_room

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
            fuel_ok = (self.leg_fuel_pct < eff_bull_fuel_cap)
            if self.room_up >= req_room_up and fuel_ok:
                self.action = "PRIME_CE_ZONE"
                self.allow_ce = True
                sq_note = " + CE Squeeze" if sc_ce_squeeze else ""
                self.story = (
                    f"Low ({self.day_low:.0f}) held! Calls unwinding ({self.ce_peak:.2f}→{ce_cr:.2f}Cr)"
                    f"{f', PW ↑{pw}' if pw_up else ''}{sq_note}. {self.room_up:.0f}pts road to {self.next_res:.0f} "
                    f"(Leg Fuel {self.leg_fuel_pct:.0f}% | Day {self.fuel_pct:.0f}%)."
                )
            else:
                self.action = "NO_CHASE_ROOF" if self.room_up < req_room_up else "FUEL_SPENT_TRAIL_ONLY"
                self.story = (
                    f"Bull reversal nearing {self.next_res:.0f} wall (room {self.room_up:.0f}pts, Leg Fuel {self.leg_fuel_pct:.0f}%). "
                    f"Hold/trail CE; PE blocked."
                )
        elif self.day_bias == "BEAR_REVERSAL":
            self.tone = "red"
            fuel_ok = (self.leg_fuel_pct < eff_bear_fuel_cap)
            if self.room_dn >= req_room_dn and fuel_ok:
                self.action = "PRIME_PE_ZONE"
                self.allow_pe = True
                sq_note = " + PE Squeeze" if sc_pe_squeeze else ""
                self.story = (
                    f"High ({self.day_high:.0f}) rejected! Puts unwinding ({self.pe_peak:.2f}→{pe_cr:.2f}Cr)"
                    f"{f', CW ↓{cw}' if cw_dn else ''}{sq_note}. {self.room_dn:.0f}pts road to {self.next_sup:.0f} "
                    f"(Leg Fuel {self.leg_fuel_pct:.0f}% | Day {self.fuel_pct:.0f}%)."
                )
            else:
                self.action = "NO_CHASE_FLOOR" if self.room_dn < req_room_dn else "FUEL_SPENT_TRAIL_ONLY"
                self.story = (
                    f"Bear reversal nearing {self.next_sup:.0f} floor (room {self.room_dn:.0f}pts, Leg Fuel {self.leg_fuel_pct:.0f}%). "
                    f"Hold/trail PE; CE blocked."
                )
        elif self.day_bias in ("BULL_TREND", "BULL_OPEN"):
            self.tone = "green"
            at_roof = (tz_hi > 0 and (tz_hi - roof_band) <= spot <= (tz_hi + 12.0))
            active_fuel = min(self.fuel_pct, self.leg_fuel_pct) if self.leg_anchor_spot > 0 else self.fuel_pct
            if active_fuel >= eff_bull_fuel_cap:
                self.action = "FUEL_SPENT_TRAIL_ONLY"
                self.story = (
                    f"Bull trend (Chg-PCR {cpcr:.2f}, Puts {net_oi:+.2f}Cr), but {active_fuel:.0f}% fuel spent "
                    f"({from_low:.0f}pts off low). Trail CE only; PE blocked."
                )
            elif at_roof or self.room_up < req_room_up:
                self.action = "NO_CHASE_ROOF"
                self.story = (
                    f"Bull trend (Chg-PCR {cpcr:.2f}), BUT {from_low:.0f}pts off low & only {self.room_up:.0f}pts below "
                    f"{self.next_res:.0f} roof. Wait for dip or clean breakout; PE blocked."
                )
            else:
                self.action = "CE_DIP_ZONE" if self.day_bias == "BULL_TREND" else "PRIME_CE_ZONE"
                self.allow_ce = True
                ov_note = " [Trend Override]" if (self.fuel_pct >= base_max_fuel and bull_momentum_override) else ""
                self.story = (
                    f"Bullish alignment (Chg-PCR {cpcr:.2f}, Puts {net_oi:+.2f}Cr){ov_note} with {self.room_up:.0f}pts room to "
                    f"{self.next_res:.0f} (Fuel {active_fuel:.0f}%). CE allowed; PE blocked."
                )
        elif self.day_bias in ("BEAR_TREND", "BEAR_OPEN"):
            self.tone = "red"
            at_floor = (tz_lo > 0 and (tz_lo - 12.0) <= spot <= (tz_lo + roof_band))
            active_fuel = min(self.fuel_pct, self.leg_fuel_pct) if self.leg_anchor_spot > 0 else self.fuel_pct
            if active_fuel >= eff_bear_fuel_cap:
                self.action = "FUEL_SPENT_TRAIL_ONLY"
                self.story = (
                    f"Bear trend (Chg-PCR {cpcr:.2f}, Calls {abs(net_oi):.2f}Cr ahead), but {active_fuel:.0f}% fuel spent "
                    f"({from_high:.0f}pts off high). Trail PE only; CE blocked."
                )
            elif at_floor or self.room_dn < req_room_dn:
                self.action = "NO_CHASE_FLOOR"
                self.story = (
                    f"Bearish flow (Chg-PCR {cpcr:.2f}), BUT {from_high:.0f}pts off high & sitting near {self.next_sup:.0f} floor "
                    f"(room {self.room_dn:.0f}pts). Don't chase PE into support; watch for bounce."
                )
            else:
                self.action = "PE_RALLY_ZONE" if self.day_bias == "BEAR_TREND" else "PRIME_PE_ZONE"
                self.allow_pe = True
                ov_note = " [Trend Override]" if (self.fuel_pct >= base_max_fuel and bear_momentum_override) else ""
                self.story = (
                    f"Bearish alignment (Chg-PCR {cpcr:.2f}, Calls {abs(net_oi):.2f}Cr ahead){ov_note} with {self.room_dn:.0f}pts room to "
                    f"{self.next_sup:.0f} (Fuel {active_fuel:.0f}%). PE allowed; CE blocked."
                )
        else:
            self.tone = "amber"
            self.action = "WAIT_STRUCTURE"
            self.story = (
                f"Sideways / developing structure (Spot {spot:.0f}, Chg-PCR {cpcr:.2f}, Net OI {net_oi:+.2f}Cr, "
                f"Fuel {self.fuel_pct:.0f}%). Waiting for clean TZ reaction or OI shift."
            )

        if self.hs_trail_note and self.action not in ("WAITING_OI", "WATCH_OPEN"):
            self.story = f"{self.story} [{self.hs_trail_note}]"

        # Append active broken-strike summary note (if any near Spot)
        cw_now = (levels.get("oi_chg_walls") or self.chg_oi_walls) if oi_override is None else {}
        if cw_now and self.action not in ("WAITING_OI", "WATCH_OPEN"):
            bs_list = [str(x["strike"]) for x in (cw_now.get("broken_sups") or [])[:2]]
            br_list = [str(x["strike"]) for x in (cw_now.get("broken_ress") or [])[:2]]
            if bs_list:
                self.story = f"{self.story} [Brk SUP→RES: {','.join(bs_list)}]"
            elif br_list:
                self.story = f"{self.story} [Brk RES→SUP: {','.join(br_list)}]"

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

    def should_alert_shift(self, now_ts: float = None) -> bool:
        if self.action in ("WAITING_OI", "WATCH_OPEN", "WAIT_STRUCTURE"):
            return False
        key = f"{self.day_bias}|{self.action}"
        if key == self.last_alert_key:
            return False
        now = float(now_ts if now_ts is not None else time.time())
        cooldown = float(self.cfg.get("brain_alert_cooldown_sec", 300.0))
        bias_changed = (self.day_bias != self.last_alert_bias)
        if not bias_changed and (now - self.last_alert_ts) < cooldown:
            return False
        self.last_alert_key = key
        self.last_alert_bias = self.day_bias
        self.last_alert_ts = now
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
        start_hm = str(self.cfg.get("brain_trade_start", "09:20"))
        end_hm = str(self.cfg.get("brain_trade_end", "14:45"))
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
        sc = levels.get("short_covering") or {}
        sc_ce = (str(sc.get("state") or "") == "CE_SQUEEZE")
        sc_pe = (str(sc.get("state") or "") == "PE_SQUEEZE")

        if self.allow_ce and strong_green and spot >= c - 6.0:
            opt_ok = (mid_p <= 0 or atm_ce >= mid_p * 0.85) or (ce_iv > 0 and erz_ce > ce_iv) or sc_ce or (self.day_bias == "BULL_REVERSAL")
            basis_ok = (live_fut >= spot - 8.0)
            if opt_ok and basis_ok:
                tag = "Brain Bull Short-Cover Reversal" if self.day_bias == "BULL_REVERSAL" else (
                    "Brain Bull Trend Dip" if self.action == "CE_DIP_ZONE" else "Brain Bull Open Momentum"
                )
                return ("BUY CE", "CE", tag)

        if self.allow_pe and strong_red and spot <= c + 6.0:
            opt_ok = (mid_p <= 0 or atm_pe >= mid_p * 0.85) or (pe_iv > 0 and erz_pe > pe_iv) or sc_pe or (self.day_bias == "BEAR_REVERSAL")
            basis_ok = (live_fut <= spot + 25.0)
            if opt_ok and basis_ok:
                tag = "Brain Bear Short-Cover Reversal" if self.day_bias == "BEAR_REVERSAL" else (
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
            "fuel_pct": self.leg_fuel_pct if self.day_bias in ("BULL_REVERSAL", "BEAR_REVERSAL") else self.fuel_pct,
            "room_pts": room,
            "wall": wall,
            "count": self.shadow_count,
        }
        self.last_shadow = rec
        return rec

    def check_copilot_veto(self, side: str, setup_reason: str = ""):
        """
        Brain Co-Pilot Veto for automated ERZ entries (never opens trades on its own).
        Blocks ONLY:
          1. Counter-trend entries (BUY CE in BEAR_* bias; BUY PE in BULL_* bias)
          2. Wall / fuel exhaustion chases (BUY PE in NO_CHASE_FLOOR / FUEL_SPENT_TRAIL_ONLY;
             BUY CE in NO_CHASE_ROOF / FUEL_SPENT_TRAIL_ONLY)
        Returns (allowed: bool, reason: str).
        """
        if not bool(self.cfg.get("brain_copilot_veto", False)):
            return True, "OK"

        if self.action in ("WAITING_OI", "WATCH_OPEN") or self.day_bias == "NEUTRAL":
            return True, "OK"

        side_u = str(side or "").upper().strip()
        is_ce = ("CE" in side_u)
        is_pe = ("PE" in side_u)

        if is_ce:
            if self.day_bias in ("BEAR_TREND", "BEAR_OPEN", "BEAR_REVERSAL"):
                return False, f"Counter-trend CE in {self.day_bias} ({self.action})"
            if self.action == "NO_CHASE_ROOF":
                return False, f"NO_CHASE_ROOF (only {self.room_up:.0f}pts below {self.next_res:.0f})"
            if self.action == "FUEL_SPENT_TRAIL_ONLY":
                return False, f"FUEL_SPENT_TRAIL_ONLY (Fuel {self.fuel_pct:.0f}%)"
        elif is_pe:
            if self.day_bias in ("BULL_TREND", "BULL_OPEN", "BULL_REVERSAL"):
                return False, f"Counter-trend PE in {self.day_bias} ({self.action})"
            if self.action == "NO_CHASE_FLOOR":
                return False, f"NO_CHASE_FLOOR (only {self.room_dn:.0f}pts above {self.next_sup:.0f})"
            if self.action == "FUEL_SPENT_TRAIL_ONLY":
                return False, f"FUEL_SPENT_TRAIL_ONLY (Fuel {self.fuel_pct:.0f}%)"

        return True, "OK"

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
            "leg_fuel_pct": self.leg_fuel_pct,
            "next_res": self.next_res,
            "next_sup": self.next_sup,
            "room_up": self.room_up,
            "room_dn": self.room_dn,
            "top_oi_hs": self.top_oi_hs,
            "hs_trail_note": self.hs_trail_note,
            "chg_oi_walls": self.chg_oi_walls,
            "wall_break_history": self.wall_break_history[-6:],
            "allow_ce": self.allow_ce,
            "allow_pe": self.allow_pe,
            "ce_peak": round(self.ce_peak, 2),
            "pe_peak": round(self.pe_peak, 2),
            "watch_only": watch_only,
            "co_pilot_only": bool(self.cfg.get("brain_co_pilot_only", True)),
            "copilot_veto": bool(self.cfg.get("brain_copilot_veto", False)),
            "last_shadow": self.last_shadow,
            "shadow_count": self.shadow_count,
            "history": self.phase_history[-6:],
        }
