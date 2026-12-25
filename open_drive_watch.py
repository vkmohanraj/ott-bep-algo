import time
from datetime import datetime
from zoneinfo import ZoneInfo

IST = ZoneInfo("Asia/Kolkata")


class _Bar1M:
    __slots__ = ("bucket", "hm", "open", "high", "low", "close")

    def __init__(self, bucket: int, hm: str, price: float):
        self.bucket = bucket
        self.hm = hm
        self.open = price
        self.high = price
        self.low = price
        self.close = price

    def update(self, price: float):
        if price > self.high:
            self.high = price
        if price < self.low:
            self.low = price
        self.close = price


class OpenDriveWatch:
    """
    Lightweight Watch-Only OPEN-DRIVE (09:16:30–09:28:00 IST) shadow logger.
    100% read-only: NEVER opens trades, NEVER modifies ERZ states, NEVER touches PaperTrader positions.

    Two modes using Start Position + IV/Mid Split + TZ/BEP Runway:
      - Mode 1 (09:16:30–09:19:59): Mid-flight Open Drive (20–58 pts off open, O≈L or O≈H,
        confirmed 1m bar close, clear IV/Mid split, opposing leg bleeding, >=45pt runway).
      - Mode 2 (09:20:00–09:28:00): Post-Drive Shallow Pullback (when 09:15–09:20 ran >=55–100 pts,
        waits for 20–45% pullback holding IV/Mid split + resumption 1m close aligned with Chg-PCR).

    Passively tracks live shadow MFE/MAE & simulated trial exit (-20 SL, BE @ +15, +45 TGT / 15pt trail)
    for post-session grading in signal_logs & ott_session_YYYY-MM-DD.json.
    """

    def __init__(self, cfg: dict):
        self.cfg = cfg
        self.trade_date = ""
        self._reset_day("")

    def _reset_day(self, td: str):
        self.trade_date = td
        self.day_open = 0.0
        self.day_high = 0.0
        self.day_low = 0.0
        self.open_atm_ce = 0.0
        self.open_atm_pe = 0.0
        self.open_erz_ce = 0.0
        self.open_erz_pe = 0.0
        self.cur_1m = None
        self.hist_1m = []
        self.last_eval_bar_bucket = None
        self.mode2_armed_dir = ""  # "CE" or "PE"
        self.mode2_peak_ext = 0.0
        self.mode2_pb_seen = False
        self.shadow_call = None
        self.last_skip_reason = ""
        self.status = "IDLE"  # IDLE | WATCHING | TRIGGERED | DONE | EXPIRED
        self.summary = "Waiting 09:16:30"
        self._checkpoint_logged = set()

    def _update_1m(self, dt: datetime, spot: float):
        bucket = dt.hour * 60 + dt.minute
        hm = dt.strftime("%H:%M")
        if self.cur_1m is None:
            self.cur_1m = _Bar1M(bucket, hm, spot)
            return None
        if self.cur_1m.bucket == bucket:
            self.cur_1m.update(spot)
            return None
        closed = self.cur_1m
        self.hist_1m.append(closed)
        if len(self.hist_1m) > 30:
            self.hist_1m = self.hist_1m[-30:]
        self.cur_1m = _Bar1M(bucket, hm, spot)
        return closed

    def _check_iv_mid(
        self,
        direction: str,
        atm_ce: float,
        atm_pe: float,
        erz_ce: float,
        erz_pe: float,
        levels: dict,
    ):
        mid = float(levels.get("straddle_mid") or 0.0)
        ce_iv = max(
            float(levels.get("prev_erz_ce_iv") or 0.0),
            float(levels.get("today_erz_ce_iv") or 0.0),
            float(levels.get("erz_ce_iv") or 0.0),
        )
        pe_iv = max(
            float(levels.get("prev_erz_pe_iv") or 0.0),
            float(levels.get("today_erz_pe_iv") or 0.0),
            float(levels.get("erz_pe_iv") or 0.0),
        )
        iv_buf = float(self.cfg.get("open_drive_iv_buffer_pts", 8.0))

        # Anti-IV-expansion guard: reject if BOTH legs inflated together
        both_above_open = (
            self.open_atm_ce > 0 and self.open_atm_pe > 0
            and atm_ce >= self.open_atm_ce + 3.0
            and atm_pe >= self.open_atm_pe + 3.0
        )
        both_above_mid = (mid > 0 and atm_ce > mid and atm_pe > mid)
        if both_above_open or both_above_mid:
            return False, f"IV expansion (ATM CE {atm_ce:.1f} & PE {atm_pe:.1f} both elevated)"

        if direction == "CE":
            mid_split = (mid > 0 and atm_ce > mid and atm_pe < mid)
            gap_split = (
                self.open_atm_ce > 0 and self.open_atm_pe > 0
                and atm_ce >= self.open_atm_ce + 8.0 and atm_pe <= self.open_atm_pe - 6.0
            )
            if not (mid_split or gap_split):
                return False, f"No CE Mid/Open split (CE {atm_ce:.1f} / PE {atm_pe:.1f} vs Mid {mid:.1f})"
            if ce_iv > 0 and erz_ce < ce_iv + iv_buf:
                return False, f"ERZ CE {erz_ce:.1f} < IV+buf ({ce_iv + iv_buf:.1f})"
            opp_bleed = (
                (self.open_erz_pe > 0 and erz_pe <= self.open_erz_pe - 2.0)
                or (self.open_atm_pe > 0 and atm_pe <= self.open_atm_pe - 2.0)
            )
            if not opp_bleed:
                return False, f"Opp PE not bleeding (ERZ PE {erz_pe:.1f} vs open {self.open_erz_pe:.1f})"
            return True, f"Mid {mid:.0f} split + ERZ CE {erz_ce:.1f}>IV {ce_iv:.0f}"

        else:  # PE
            mid_split = (mid > 0 and atm_pe > mid and atm_ce < mid)
            gap_split = (
                self.open_atm_pe > 0 and self.open_atm_ce > 0
                and atm_pe >= self.open_atm_pe + 8.0 and atm_ce <= self.open_atm_ce - 6.0
            )
            if not (mid_split or gap_split):
                return False, f"No PE Mid/Open split (PE {atm_pe:.1f} / CE {atm_ce:.1f} vs Mid {mid:.1f})"
            iv_ok = (
                (pe_iv > 0 and erz_pe >= pe_iv + iv_buf)
                or (ce_iv > 0 and erz_ce <= ce_iv - iv_buf)
                or (pe_iv <= 0 and ce_iv <= 0)
            )
            if not iv_ok:
                return False, f"ERZ PE {erz_pe:.1f} < IV+buf ({pe_iv + iv_buf:.1f})"
            opp_bleed = (
                (self.open_erz_ce > 0 and erz_ce <= self.open_erz_ce - 2.0)
                or (self.open_atm_ce > 0 and atm_ce <= self.open_atm_ce - 2.0)
            )
            if not opp_bleed:
                return False, f"Opp CE not bleeding (ERZ CE {erz_ce:.1f} vs open {self.open_erz_ce:.1f})"
            return True, f"Mid {mid:.0f} split + ERZ PE {erz_pe:.1f}>IV {pe_iv:.0f}"

    def _check_runway(self, direction: str, spot: float, levels: dict):
        tz_lo = float(levels.get("tz_low") or 0.0)
        tz_hi = float(levels.get("tz_high") or 0.0)
        bep_lo = float(levels.get("bep_lower") or 0.0)
        bep_hi = float(levels.get("bep_upper") or 0.0)
        sp_meta = (levels.get("instruments") or {}).get("NIFTY_SPOT") or {}
        pdh = float(sp_meta.get("prev_high") or 0.0)
        pdl = float(sp_meta.get("prev_low") or 0.0)

        min_run = float(self.cfg.get("open_drive_min_runway_pts", 45.0))
        avoid_band = float(self.cfg.get("open_drive_wall_avoid_pts", 25.0))

        if direction == "CE":
            # Immediate wall-avoid check for BEP+ / PDH
            for lbl, lv in (("BEP+", bep_hi), ("PDH", pdh)):
                if lv > 0 and 0.0 <= (lv - spot) < avoid_band:
                    return False, 0.0, lbl, f"Too close to {lbl} {lv:.0f} ({lv - spot:.0f}pt)"
            walls = [(lv, lbl) for lbl, lv in (("TZ+", tz_hi), ("BEP+", bep_hi), ("PDH", pdh)) if lv > spot + 3.0]
            if not walls:
                return True, 100.0, "OPEN_SKY", "Clear above TZ+/BEP+"
            nxt_lv, nxt_lbl = min(walls, key=lambda x: x[0])
            runway = round(nxt_lv - spot, 1)
            if runway < min_run:
                return False, runway, nxt_lbl, f"Only {runway:.0f}pt to {nxt_lbl} {nxt_lv:.0f} (<{min_run:.0f}pt)"
            return True, runway, f"{nxt_lbl} {nxt_lv:.0f}", f"{runway:.0f}pt to {nxt_lbl} {nxt_lv:.0f}"
        else:
            for lbl, lv in (("BEP-", bep_lo), ("PDL", pdl)):
                if lv > 0 and 0.0 <= (spot - lv) < avoid_band:
                    return False, 0.0, lbl, f"Too close to {lbl} {lv:.0f} ({spot - lv:.0f}pt)"
            walls = [(lv, lbl) for lbl, lv in (("TZ-", tz_lo), ("BEP-", bep_lo), ("PDL", pdl)) if 0 < lv < spot - 3.0]
            if not walls:
                return True, 100.0, "OPEN_SKY", "Clear below TZ-/BEP-"
            nxt_lv, nxt_lbl = max(walls, key=lambda x: x[0])
            runway = round(spot - nxt_lv, 1)
            if runway < min_run:
                return False, runway, nxt_lbl, f"Only {runway:.0f}pt to {nxt_lbl} {nxt_lv:.0f} (<{min_run:.0f}pt)"
            return True, runway, f"{nxt_lbl} {nxt_lv:.0f}", f"{runway:.0f}pt to {nxt_lbl} {nxt_lv:.0f}"

    def _track_shadow_outcome(self, dt: datetime, spot: float, erz_ce: float, erz_pe: float):
        """Passively update shadow MFE/MAE & simulated trial exit. Returns list of log/alert dicts."""
        sc = self.shadow_call
        if not sc or sc.get("closed"):
            return []

        ltp = erz_ce if sc["opt_type"] == "CE" else erz_pe
        if ltp <= 0:
            return []

        entry = sc["entry_ltp"]
        pnl_pts = round(ltp - entry, 2)
        if pnl_pts > sc["mfe_pts"]:
            sc["mfe_pts"] = pnl_pts
            sc["peak_ltp"] = round(ltp, 2)
            sc["peak_ts"] = dt.strftime("%H:%M:%S")
        if pnl_pts < sc["mae_pts"]:
            sc["mae_pts"] = pnl_pts
            sc["trough_ltp"] = round(ltp, 2)
        sc["last_ltp"] = round(ltp, 2)

        sl_pts = float(self.cfg.get("open_drive_sl_pts", 20.0))
        be_pts = float(self.cfg.get("open_drive_be_pts", 15.0))
        tgt_pts = float(self.cfg.get("open_drive_target_pts", 45.0))

        # Ratchet simulated SL: -20 initially -> BE (+1) at +15 -> trail 15pts below peak after +30
        if sc["mfe_pts"] >= 30.0:
            sc["sim_sl"] = round(max(sc["sim_sl"], sc["peak_ltp"] - 15.0), 2)
        elif sc["mfe_pts"] >= be_pts:
            sc["be_locked"] = True
            sc["sim_sl"] = round(max(sc["sim_sl"], entry + 1.0), 2)

        hms = dt.strftime("%H:%M:%S")
        hm = dt.strftime("%H:%M")
        events = []

        # Simulated exit checks: TGT (+45), SL/Trail hit, or 10:30 morning-drive window close
        exit_reason = ""
        if ltp >= entry + tgt_pts:
            exit_reason = f"SIM_TGT (+{tgt_pts:.0f}pt)"
        elif ltp <= sc["sim_sl"]:
            exit_reason = "SIM_TRAIL" if sc["sim_sl"] >= entry else "SIM_SL"
        elif hm >= "10:30":
            exit_reason = "SIM_1030_EOW"

        if exit_reason:
            sc["closed"] = True
            sc["exit_ts"] = hms
            sc["exit_ltp"] = round(ltp, 2)
            sc["exit_reason"] = exit_reason
            sc["sim_pnl_pts"] = round(ltp - entry, 2)
            self.status = "DONE"
            self.summary = (
                f"{sc['mode']} {sc['side']} {sc['strike']}{sc['opt_type']} "
                f"{entry:.1f}→{ltp:.1f} ({sc['sim_pnl_pts']:+.1f}pt | MFE +{sc['mfe_pts']:.1f} / MAE {sc['mae_pts']:.1f})"
            )
            events.append({
                "level": "OPEN-DRIVE",
                "msg": (
                    f"[WATCH RESULT] {sc['mode']} {sc['side']} {sc['strike']} {sc['opt_type']} | "
                    f"Entry ₹{entry:.2f} → Exit ₹{ltp:.2f} ({sc['sim_pnl_pts']:+.1f} pts, {exit_reason}) | "
                    f"MFE +{sc['mfe_pts']:.1f} (₹{sc['peak_ltp']:.2f} @ {sc['peak_ts']}) | MAE {sc['mae_pts']:.1f} | Spot {spot:.1f}"
                ),
                "tg_msg": "",
            })
        else:
            self.summary = (
                f"{sc['mode']} {sc['side']} {sc['strike']}{sc['opt_type']} @ {entry:.1f} "
                f"(Live {ltp:.1f} | {pnl_pts:+.1f}pt | MFE +{sc['mfe_pts']:.1f})"
            )
            # Optional 09:35 checkpoint log so early 10-15m performance is always recorded
            if hm == "09:35" and "09:35" not in self._checkpoint_logged:
                self._checkpoint_logged.add("09:35")
                events.append({
                    "level": "OPEN-DRIVE",
                    "msg": (
                        f"[WATCH 09:35 CHECK] {sc['mode']} {sc['side']} {sc['strike']} {sc['opt_type']} @ ₹{entry:.2f} | "
                        f"Now ₹{ltp:.2f} ({pnl_pts:+.1f}pt) | MFE +{sc['mfe_pts']:.1f} | MAE {sc['mae_pts']:.1f} | Spot {spot:.1f}"
                    ),
                    "tg_msg": "",
                })
        return events

    def on_tick(
        self,
        spot: float,
        live_fut: float,
        atm_ce: float,
        atm_pe: float,
        erz_ce: float,
        erz_pe: float,
        levels: dict,
        now_dt: datetime = None,
    ) -> list:
        """
        Process a live market tick. Returns a list of event dicts:
          [{"level": "OPEN-DRIVE", "msg": "...", "tg_msg": "..."}]
        """
        if not bool(self.cfg.get("open_drive_watch_only", True)):
            return []
        if min(spot, atm_ce, atm_pe, erz_ce, erz_pe) <= 0:
            return []

        dt = now_dt if now_dt is not None else datetime.now(IST)
        if dt.weekday() >= 5:
            return []

        td = dt.strftime("%Y-%m-%d")
        if self.trade_date != td:
            self._reset_day(td)

        hms = dt.strftime("%H:%M:%S")
        hm = dt.strftime("%H:%M")

        if hms < "09:15:00" or hms > "15:30:00":
            return []

        # Capture 09:15 opening anchors & day extremes
        if self.day_open <= 0:
            self.day_open = spot
            self.day_high = spot
            self.day_low = spot
            self.open_atm_ce = atm_ce
            self.open_atm_pe = atm_pe
            self.open_erz_ce = erz_ce
            self.open_erz_pe = erz_pe
        else:
            if spot > self.day_high:
                self.day_high = spot
            if spot < self.day_low:
                self.day_low = spot

        closed_1m = self._update_1m(dt, spot)

        # If a shadow call already fired today, passively track MFE/MAE & simulated outcome
        if self.shadow_call is not None:
            return self._track_shadow_outcome(dt, spot, erz_ce, erz_pe)

        start_hms = str(self.cfg.get("open_drive_start_hms", "09:16:30"))
        m1_end_hms = str(self.cfg.get("open_drive_mode1_end_hms", "09:19:59"))
        end_hms = str(self.cfg.get("open_drive_end_hms", "09:28:00"))

        if hms < start_hms:
            self.status = "WATCHING"
            self.summary = f"Open {self.day_open:.0f} (arming 09:16:30)"
            return []

        if hms > end_hms:
            if self.status != "EXPIRED":
                self.status = "EXPIRED"
                rng = round(self.day_high - self.day_low, 1)
                self.summary = f"No trigger (09:15–28 rng {rng:.0f}pt)"
                if self.last_skip_reason:
                    return [{
                        "level": "OPEN-DRIVE",
                        "msg": (
                            f"[WATCH WINDOW CLOSED] No OPEN-DRIVE call (09:15–09:28 range {rng:.1f}pt, "
                            f"O {self.day_open:.1f} H {self.day_high:.1f} L {self.day_low:.1f}). Last filter: {self.last_skip_reason}"
                        ),
                        "tg_msg": "",
                    }]
            return []

        self.status = "WATCHING"

        # Arm Mode 2 whenever opening impulse hits >= 55 pts (e.g. fast 80-100pt 5m candle)
        up_ext = round(self.day_high - self.day_open, 1)
        dn_ext = round(self.day_open - self.day_low, 1)
        m2_min_imp = float(self.cfg.get("open_drive_mode2_min_impulse_pts", 55.0))
        if up_ext >= m2_min_imp and up_ext > dn_ext + 20.0:
            self.mode2_armed_dir = "CE"
            self.mode2_peak_ext = max(self.mode2_peak_ext, up_ext)
            pb_pct = (self.day_high - spot) / max(1.0, self.mode2_peak_ext)
            if 0.20 <= pb_pct <= 0.48:
                self.mode2_pb_seen = True
        elif dn_ext >= m2_min_imp and dn_ext > up_ext + 20.0:
            self.mode2_armed_dir = "PE"
            self.mode2_peak_ext = max(self.mode2_peak_ext, dn_ext)
            pb_pct = (spot - self.day_low) / max(1.0, self.mode2_peak_ext)
            if 0.20 <= pb_pct <= 0.48:
                self.mode2_pb_seen = True

        # Only evaluate entry on a newly closed 1-minute bar (prevents mid-tick noise)
        if closed_1m is None or closed_1m.bucket == self.last_eval_bar_bucket:
            return []
        self.last_eval_bar_bucket = closed_1m.bucket

        bar_rng = max(0.5, closed_1m.high - closed_1m.low)
        bar_body = abs(closed_1m.close - closed_1m.open)
        strong_green = (
            closed_1m.close > closed_1m.open
            and bar_body >= 5.0
            and ((closed_1m.close - closed_1m.low) / bar_rng) >= 0.60
            and spot >= closed_1m.close - 6.0
        )
        strong_red = (
            closed_1m.close < closed_1m.open
            and bar_body >= 5.0
            and ((closed_1m.high - closed_1m.close) / bar_rng) >= 0.60
            and spot <= closed_1m.close + 6.0
        )

        open_tol = float(self.cfg.get("open_drive_open_tol_pts", 10.0))
        min_move = float(self.cfg.get("open_drive_min_move_pts", 20.0))
        max_move = float(self.cfg.get("open_drive_max_move_pts", 58.0))

        cand_dir = ""
        mode_tag = ""
        move_note = ""

        # --- MODE 1: Mid-Flight Open Drive (09:16:30 – 09:19:59) ---
        if hms <= m1_end_hms:
            bull_move = round(spot - self.day_open, 1)
            bear_move = round(self.day_open - spot, 1)
            o_eq_l = (self.day_open - self.day_low) <= open_tol
            o_eq_h = (self.day_high - self.day_open) <= open_tol

            if strong_green and o_eq_l and (min_move <= bull_move <= max_move):
                cand_dir, mode_tag = "CE", "M1-DRIVE"
                move_note = f"+{bull_move:.1f}pt off Open (O≈L, dip {self.day_open - self.day_low:.1f}pt)"
            elif strong_red and o_eq_h and (min_move <= bear_move <= max_move):
                cand_dir, mode_tag = "PE", "M1-DRIVE"
                move_note = f"-{bear_move:.1f}pt off Open (O≈H, pop {self.day_high - self.day_open:.1f}pt)"
            else:
                if bull_move > max_move or bear_move > max_move:
                    self.last_skip_reason = f"Extended ({max(bull_move, bear_move):.0f}pt > {max_move:.0f}pt) — waiting Mode 2 pullback"
                elif not (o_eq_l or o_eq_h):
                    self.last_skip_reason = f"Choppy open (wicks both sides of {self.day_open:.0f})"
                else:
                    self.last_skip_reason = f"Waiting clean 1m drive ({max(bull_move, bear_move):.0f}pt)"
                return []

        # --- MODE 2: Post-Impulse Shallow Pullback (09:20:00 – 09:28:00) ---
        else:
            if not (self.mode2_armed_dir and self.mode2_pb_seen):
                self.last_skip_reason = (
                    f"Mode 2 waiting pullback (impulse {self.mode2_peak_ext:.0f}pt)"
                    if self.mode2_armed_dir
                    else f"No >= {m2_min_imp:.0f}pt opening impulse for Mode 2"
                )
                return []
            cpcr = float(levels.get("oi_chg_pcr") or 0.0)
            if self.mode2_armed_dir == "CE" and strong_green:
                if cpcr > 0 and cpcr < 1.05:
                    self.last_skip_reason = f"Mode 2 CE blocked by Chg-PCR {cpcr:.2f}"
                    return []
                cand_dir, mode_tag = "CE", "M2-PULLBACK"
                move_note = f"Post +{self.mode2_peak_ext:.0f}pt drive pullback resume (Chg-PCR {cpcr:.2f})"
            elif self.mode2_armed_dir == "PE" and strong_red:
                if cpcr > 0 and cpcr > 0.95:
                    self.last_skip_reason = f"Mode 2 PE blocked by Chg-PCR {cpcr:.2f}"
                    return []
                cand_dir, mode_tag = "PE", "M2-PULLBACK"
                move_note = f"Post -{self.mode2_peak_ext:.0f}pt drive pullback resume (Chg-PCR {cpcr:.2f})"
            else:
                return []

        # Pillar 2: IV & Mid split check
        iv_ok, iv_note = self._check_iv_mid(cand_dir, atm_ce, atm_pe, erz_ce, erz_pe, levels)
        if not iv_ok:
            self.last_skip_reason = iv_note
            self.summary = f"Skip {cand_dir}: {iv_note[:42]}"
            return []

        # Pillar 3: TZ / BEP / PDH-PDL Runway check
        run_ok, runway_pts, wall_lbl, run_note = self._check_runway(cand_dir, spot, levels)
        if not run_ok:
            self.last_skip_reason = run_note
            self.summary = f"Skip {cand_dir}: {run_note[:42]}"
            return []

        # ALL 3 PILLARS PASSED -> Record Watch-Only Shadow Call!
        side = "BUY CE" if cand_dir == "CE" else "BUY PE"
        strike = int(levels.get("erz_ce_strike") if cand_dir == "CE" else levels.get("erz_pe_strike") or 0)
        entry_ltp = round(erz_ce if cand_dir == "CE" else erz_pe, 2)
        sl_pts = float(self.cfg.get("open_drive_sl_pts", 20.0))
        tgt_pts = float(self.cfg.get("open_drive_target_pts", 45.0))
        sim_sl = round(max(1.0, entry_ltp - sl_pts), 2)
        sim_tgt = round(entry_ltp + tgt_pts, 2)

        self.shadow_call = {
            "ts": hms,
            "mode": mode_tag,
            "side": side,
            "opt_type": cand_dir,
            "strike": strike,
            "entry_ltp": entry_ltp,
            "last_ltp": entry_ltp,
            "peak_ltp": entry_ltp,
            "peak_ts": hms,
            "trough_ltp": entry_ltp,
            "sim_sl": sim_sl,
            "sim_tgt": sim_tgt,
            "be_locked": False,
            "mfe_pts": 0.0,
            "mae_pts": 0.0,
            "spot": round(spot, 1),
            "live_fut": round(live_fut, 1),
            "runway_pts": runway_pts,
            "wall": wall_lbl,
            "move_note": move_note,
            "iv_note": iv_note,
            "closed": False,
            "exit_ts": "",
            "exit_ltp": 0.0,
            "exit_reason": "",
            "sim_pnl_pts": 0.0,
        }
        self.status = "TRIGGERED"
        self.summary = f"{mode_tag} {side} {strike}{cand_dir} @ {entry_ltp:.1f} (Runway {runway_pts:.0f}pt)"

        log_msg = (
            f"[WATCH ONLY] {mode_tag} Would {side} {strike} {cand_dir} @ ₹{entry_ltp:.2f} "
            f"(Sim SL ₹{sim_sl:.1f} / TGT ₹{sim_tgt:.1f}) | Spot {spot:.1f} | {move_note} | {iv_note} | {run_note}"
        )
        tg_msg = (
            f"👀 <b>OPEN-DRIVE [WATCH ONLY · {mode_tag}]</b>\n"
            f"Would <b>{side} {strike} {cand_dir}</b> @ <b>₹{entry_ltp:.2f}</b>\n"
            f"Spot: <b>{spot:.1f}</b> | {move_note}\n"
            f"Math: {iv_note}\n"
            f"Runway: <b>{run_note}</b>\n"
            f"Trial Plan: SL ₹{sim_sl:.1f} (-{sl_pts:.0f}) | BE @ +15 | TGT ₹{sim_tgt:.1f} (+{tgt_pts:.0f})\n"
            f"🕒 <i>{hms} IST · Zero auto-trade impact</i>"
        )
        return [{"level": "OPEN-DRIVE", "msg": log_msg, "tg_msg": tg_msg}]

    def to_dict(self) -> dict:
        return {
            "enabled": bool(self.cfg.get("open_drive_watch_only", True)),
            "status": self.status,
            "summary": self.summary,
            "day_open": round(self.day_open, 1),
            "day_high": round(self.day_high, 1),
            "day_low": round(self.day_low, 1),
            "last_skip": self.last_skip_reason,
            "call": dict(self.shadow_call) if self.shadow_call else None,
        }
