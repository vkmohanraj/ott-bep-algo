import sqlite3
import threading
from datetime import datetime
from zoneinfo import ZoneInfo

IST = ZoneInfo("Asia/Kolkata")


class PaperTrader:
    def __init__(self, cfg: dict, notifier=None):
        self.cfg = cfg
        self.db_path = cfg["db_path"]
        self.notifier = notifier
        self._manual_lock = threading.RLock()
        self._ensure_telemetry_cols()
        self._ensure_manual_table()

    def _ensure_telemetry_cols(self):
        conn = self._conn()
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
            "entry_pcr REAL DEFAULT 0.0",
            "entry_chg_pcr REAL DEFAULT 0.0",
            "entry_pcr_trend TEXT DEFAULT 'FLAT'",
            "entry_max_pain INTEGER DEFAULT 0",
        ):
            try:
                conn.execute(f"ALTER TABLE paper_trades ADD COLUMN {col_def}")
            except sqlite3.OperationalError:
                pass
        conn.commit()
        conn.close()

    def _conn(self):
        conn = sqlite3.connect(self.db_path, timeout=10.0)
        conn.row_factory = sqlite3.Row
        return conn

    def log_event(self, level: str, message: str):
        now_ts = datetime.now(IST).timestamp()
        key = (level, message)
        if level in ("SYS", "WARN") and getattr(self, "_last_log_key", None) == key and (now_ts - getattr(self, "_last_log_ts", 0)) < 60:
            return
        self._last_log_key = key
        self._last_log_ts = now_ts
        conn = self._conn()
        conn.execute(
            "INSERT INTO signal_logs (ts, level, message) VALUES (?, ?, ?)",
            (datetime.now(IST).strftime("%H:%M:%S"), level, message),
        )
        conn.execute("DELETE FROM signal_logs WHERE level IN ('SYS', 'WARN') AND id NOT IN (SELECT id FROM signal_logs WHERE level IN ('SYS', 'WARN') ORDER BY id DESC LIMIT 200)")
        conn.commit()
        conn.close()

    def get_open_trade(self):
        today = datetime.now(IST).strftime("%Y-%m-%d")
        conn = self._conn()
        row = conn.execute(
            "SELECT * FROM paper_trades WHERE trade_date = ? AND status = 'OPEN' ORDER BY id DESC LIMIT 1",
            (today,),
        ).fetchone()
        conn.close()
        return dict(row) if row else None

    def get_today_trades(self):
        today = datetime.now(IST).strftime("%Y-%m-%d")
        conn = self._conn()
        rows = conn.execute(
            "SELECT * FROM paper_trades WHERE trade_date = ? ORDER BY id DESC",
            (today,),
        ).fetchall()
        conn.close()
        return [dict(r) for r in rows]

    def get_recent_logs(self, limit: int = 30):
        conn = self._conn()
        rows = conn.execute(
            "SELECT ts, level, message FROM signal_logs ORDER BY id DESC LIMIT ?",
            (limit,),
        ).fetchall()
        conn.close()
        return [dict(r) for r in rows]

    def _log_blocked_once(self, key: tuple, msg: str, throttle_sec: float = 60.0):
        now_ts = datetime.now(IST).timestamp()
        cache = getattr(self, "_block_log_ts", None)
        if cache is None:
            cache = {}
            self._block_log_ts = cache
        if (now_ts - cache.get(key, 0.0)) >= throttle_sec:
            cache[key] = now_ts
            self.log_event("FILTER", msg)

    def _check_entry_guards(self, signal_type: str, setup_reason: str = "") -> bool:
        """
        Enforces (1) post-exit re-entry cooldown (prevents 0s instant re-entries)
        and (2) Brain Co-Pilot Veto (blocks counter-trend & NO_CHASE_FLOOR/ROOF).
        Never affects manual_paper_trades.
        """
        self.last_open_blocked = False
        now_dt = datetime.now(IST)
        today = now_dt.strftime("%Y-%m-%d")
        now_str = now_dt.strftime("%H:%M:%S")
        same_cd = float(self.cfg.get("reentry_cooldown_sec", 180.0))
        flip_cd = float(self.cfg.get("reentry_flip_cooldown_sec", 60.0))
        if same_cd > 0 or flip_cd > 0:
            conn = self._conn()
            last_closed = conn.execute(
                "SELECT exit_time, signal_type, exit_reason FROM paper_trades "
                "WHERE trade_date = ? AND status = 'CLOSED' ORDER BY id DESC LIMIT 1",
                (today,),
            ).fetchone()
            conn.close()
            if last_closed and last_closed["exit_time"]:
                try:
                    t_prev = datetime.strptime(f"{today} {last_closed['exit_time']}", "%Y-%m-%d %H:%M:%S")
                    t_now = datetime.strptime(f"{today} {now_str}", "%Y-%m-%d %H:%M:%S")
                    gap_s = max(0.0, (t_now - t_prev).total_seconds())
                    same_dir = (str(last_closed["signal_type"] or "").upper() == str(signal_type or "").upper())
                    req_cd = same_cd if same_dir else flip_cd
                    if req_cd > 0 and gap_s < req_cd:
                        self.last_open_blocked = True
                        lbl = "same-side" if same_dir else "flip"
                        self._log_blocked_once(
                            ("CD", str(signal_type), str(setup_reason)),
                            f"Blocked {signal_type} ({setup_reason}): Re-entry {lbl} cooldown {int(gap_s)}s < {int(req_cd)}s",
                        )
                        return False
                except Exception:
                    pass

        veto_fn = getattr(self, "brain_veto_fn", None)
        if callable(veto_fn):
            ok, why = veto_fn(signal_type, setup_reason)
            if not ok:
                self.last_open_blocked = True
                self._log_blocked_once(
                    ("VETO", str(signal_type), str(why)),
                    f"Brain Co-Pilot Veto blocked {signal_type} ({setup_reason}): {why}",
                )
                return False
        return True

    def can_open_trade(self, signal_type: str, setup_reason: str = "") -> bool:
        if self.get_open_trade():
            return False
        if len(self.get_today_trades()) >= int(self.cfg.get("max_trades_per_day", 2)):
            return False
        return self._check_entry_guards(signal_type, setup_reason)

    def open_trade(self, signal_type: str, option_type: str, strike: int, security_id: str, ltp: float, custom_sl: float = None, meta: dict = None):
        if ltp <= 0 or self.get_open_trade():
            return None
        if len(self.get_today_trades()) >= int(self.cfg.get("max_trades_per_day", 2)):
            return None
        if not self._check_entry_guards(signal_type, str((meta or {}).get("setup_reason") or "")):
            return None

        qty = int(self.cfg.get("lot_size", 65)) * int(self.cfg.get("lots", 1))
        default_sl = round(max(1.0, ltp - float(self.cfg.get("sl_points", 25.0))), 2)
        if custom_sl is not None and custom_sl > 0:
            max_risk = float(self.cfg.get("max_sl_points", 35.0))
            min_allowed_sl = round(max(1.0, ltp - max_risk), 2)
            sl_price = round(max(min_allowed_sl, min(ltp - 5.0, custom_sl)), 2)
        else:
            sl_price = default_sl

        target_price = round(ltp + float(self.cfg.get("target_points", 60.0)), 2)
        now_str = datetime.now(IST).strftime("%H:%M:%S")
        today = datetime.now(IST).strftime("%Y-%m-%d")

        meta = meta or {}
        conn = self._conn()
        last_closed = conn.execute(
            "SELECT exit_time, exit_reason FROM paper_trades WHERE trade_date = ? AND status = 'CLOSED' ORDER BY id DESC LIMIT 1",
            (today,),
        ).fetchone()
        secs_since_exit = -1
        last_exit_reason = "NONE"
        if last_closed and last_closed["exit_time"]:
            last_exit_reason = last_closed["exit_reason"] or "NONE"
            try:
                t_prev = datetime.strptime(f"{today} {last_closed['exit_time']}", "%Y-%m-%d %H:%M:%S")
                t_now = datetime.strptime(f"{today} {now_str}", "%Y-%m-%d %H:%M:%S")
                secs_since_exit = max(0, int((t_now - t_prev).total_seconds()))
            except Exception:
                secs_since_exit = -1

        setup_reason = str(meta.get("setup_reason") or "")
        spot_pattern = str(meta.get("spot_pattern") or "NONE")
        entry_spot = float(meta.get("entry_spot") or 0.0)
        entry_synth_fut = float(meta.get("entry_synth_fut") or 0.0)
        entry_straddle_sum = float(meta.get("entry_straddle_sum") or 0.0)
        market_sentiment = str(meta.get("market_sentiment") or "NEUTRAL")
        entry_pcr = float(meta.get("entry_pcr") or 0.0)
        entry_chg_pcr = float(meta.get("entry_chg_pcr") or 0.0)
        entry_pcr_trend = str(meta.get("entry_pcr_trend") or "FLAT")
        entry_max_pain = int(meta.get("entry_max_pain") or 0)

        conn.execute(
            "INSERT INTO paper_trades (trade_date, signal_type, option_type, strike, security_id, qty, entry_time, entry_price, sl_price, target_price, status, setup_reason, spot_pattern, entry_spot, entry_synth_fut, entry_straddle_sum, secs_since_last_exit, last_exit_reason, mfe_pts, mae_pts, market_sentiment, entry_pcr, entry_chg_pcr, entry_pcr_trend, entry_max_pain) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'OPEN', ?, ?, ?, ?, ?, ?, ?, 0.0, 0.0, ?, ?, ?, ?, ?)",
            (today, signal_type, option_type, strike, security_id, qty, now_str, ltp, sl_price, target_price, setup_reason, spot_pattern, entry_spot, entry_synth_fut, entry_straddle_sum, secs_since_exit, last_exit_reason, market_sentiment, entry_pcr, entry_chg_pcr, entry_pcr_trend, entry_max_pain),
        )
        conn.commit()
        conn.close()

        self.log_event("TRADE", f"PAPER BUY {strike} {option_type} @ {ltp:.2f} | SL {sl_price:.2f} | TGT {target_price:.2f} | Setup={setup_reason} | SpotPat={spot_pattern} | GapExit={secs_since_exit}s({last_exit_reason})")
        return self.get_open_trade()

    def on_tick(self, prices: dict):
        trade = self.get_open_trade()
        if not trade:
            return
        ltp = prices.get(f"EXEC_{trade['option_type']}") or prices.get(f"ATM_{trade['option_type']}", 0.0)
        if ltp <= 0:
            return
        if datetime.now(IST).strftime("%H:%M") >= self.cfg.get("squareoff_time", "15:15"):
            self.close_trade(trade["id"], ltp, "EOD_SQUAREOFF")
            return

        fav_pts = round(max(0.0, ltp - trade["entry_price"]), 2)
        adv_pts = round(max(0.0, trade["entry_price"] - ltp), 2)
        cur_mfe = float(trade.get("mfe_pts") or 0.0)
        cur_mae = float(trade.get("mae_pts") or 0.0)
        new_mfe = max(cur_mfe, fav_pts)
        new_mae = max(cur_mae, adv_pts)
        if fav_pts > cur_mfe or adv_pts > cur_mae:
            conn = self._conn()
            conn.execute("UPDATE paper_trades SET mfe_pts = ?, mae_pts = ? WHERE id = ?", (new_mfe, new_mae, trade["id"]))
            conn.commit()
            conn.close()

        be_trig = float(self.cfg.get("breakeven_trigger_points", 15.0))
        cur_mfe = max(new_mfe, ltp - trade["entry_price"])
        if not trade["breakeven_moved"] and cur_mfe >= be_trig:
            conn = self._conn()
            conn.execute("UPDATE paper_trades SET sl_price = ?, breakeven_moved = 1 WHERE id = ?", (trade["entry_price"], trade["id"]))
            conn.commit()
            conn.close()
            trade["sl_price"] = trade["entry_price"]
            self.log_event("RISK", f"Moved SL to Breakeven ({trade['entry_price']:.2f}) on {trade['strike']} {trade['option_type']}")
            if self.notifier:
                self.notifier.send_async(f"🛡️ <b>SL Moved to Breakeven</b>\nNIFTY {trade['strike']} {trade['option_type']} SL locked at ₹{trade['entry_price']:.2f}")

        if (self.cfg.get("rules") or {}).get("two_step_profit_trail", True):
            s2_lock = round(trade["entry_price"] + 15.0, 2)
            if cur_mfe >= 30.0 and trade["sl_price"] < s2_lock:
                c = self._conn(); c.execute("UPDATE paper_trades SET sl_price = ?, breakeven_moved = 1 WHERE id = ?", (s2_lock, trade["id"])); c.commit(); c.close()
                trade["sl_price"] = s2_lock
                self.log_event("RISK", f"Step-2 Profit Lock ({s2_lock:.2f}) on {trade['strike']} {trade['option_type']}")
        if ltp <= trade["sl_price"]:
            self.close_trade(trade["id"], ltp, "SL_HIT")
        elif ltp >= trade["target_price"]:
            if self.cfg.get("trail_beyond_target", True):
                tgt_pts = float(self.cfg.get("target_points", 60.0))
                t_gap = float(self.cfg.get("trail_beyond_gap", 20.0))
                run_sl = round(trade["entry_price"] + max(tgt_pts, cur_mfe - t_gap), 2)
                if run_sl > trade["sl_price"]:
                    c = self._conn(); c.execute("UPDATE paper_trades SET sl_price = ?, breakeven_moved = 1 WHERE id = ?", (run_sl, trade["id"])); c.commit(); c.close()
                    trade["sl_price"] = run_sl
                    self.log_event("RISK", f"Runner Trail (+60+ mode) SL -> {run_sl:.2f} on {trade['strike']} {trade['option_type']} (MFE +{cur_mfe:.1f})")
            else:
                self.close_trade(trade["id"], ltp, "TARGET_HIT")

    def close_trade(self, trade_id: int, exit_price: float, reason: str):
        conn = self._conn()
        row = conn.execute("SELECT * FROM paper_trades WHERE id = ?", (trade_id,)).fetchone()
        if not row or row["status"] != "OPEN":
            conn.close()
            return
        pnl = round((exit_price - row["entry_price"]) * row["qty"], 2)
        now_str = datetime.now(IST).strftime("%H:%M:%S")
        conn.execute("UPDATE paper_trades SET status = 'CLOSED', exit_time = ?, exit_price = ?, exit_reason = ?, pnl = ? WHERE id = ?", (now_str, exit_price, reason, pnl, trade_id))
        conn.commit()
        conn.close()
        self.log_event("EXIT", f"CLOSED {row['strike']} {row['option_type']} @ {exit_price:.2f} ({reason}) | PnL: ₹{pnl:+.2f}")
        if self.notifier:
            self.notifier.alert_exit(row["strike"], row["option_type"], row["entry_price"], exit_price, row["qty"], reason, pnl)

    # ---------------- Isolated Manual Paper Trading ----------------
    def _ensure_manual_table(self):
        with self._manual_lock:
            conn = self._conn()
            conn.execute(
                """CREATE TABLE IF NOT EXISTS manual_paper_trades (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    trade_date TEXT,
                    leg_key TEXT,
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
                    pnl REAL DEFAULT 0.0,
                    entry_spot REAL DEFAULT 0.0,
                    entry_tr REAL DEFAULT 0.0,
                    mfe_pts REAL DEFAULT 0.0,
                    mae_pts REAL DEFAULT 0.0
                )"""
            )
            conn.commit()
            conn.close()

    def get_open_manual_trade(self):
        today = datetime.now(IST).strftime("%Y-%m-%d")
        with self._manual_lock:
            conn = self._conn()
            row = conn.execute(
                "SELECT * FROM manual_paper_trades WHERE trade_date = ? AND status = 'OPEN' ORDER BY id DESC LIMIT 1",
                (today,),
            ).fetchone()
            conn.close()
            return dict(row) if row else None

    def get_today_manual_trades(self):
        today = datetime.now(IST).strftime("%Y-%m-%d")
        with self._manual_lock:
            conn = self._conn()
            rows = conn.execute(
                "SELECT * FROM manual_paper_trades WHERE trade_date = ? ORDER BY id DESC",
                (today,),
            ).fetchall()
            conn.close()
            return [dict(r) for r in rows]

    def open_manual_trade(
        self,
        leg_key: str,
        option_type: str,
        strike: int,
        security_id: str,
        ltp: float,
        tot_rng: float = 0.0,
        entry_spot: float = 0.0,
    ):
        if ltp <= 0 or strike <= 0 or not security_id:
            return None
        qty = int(self.cfg.get("lot_size", 65)) * int(self.cfg.get("lots", 1))
        sl_price = round(max(1.0, ltp - 28.0), 2)
        target_price = round(max(tot_rng + 15.0, ltp + 80.0), 2) if tot_rng > 0 else round(ltp + 80.0, 2)
        now = datetime.now(IST)
        today = now.strftime("%Y-%m-%d")
        now_str = now.strftime("%H:%M:%S")
        signal_type = f"BUY {option_type}"

        created = None
        with self._manual_lock:
            conn = self._conn()
            try:
                conn.execute("BEGIN IMMEDIATE")
                existing = conn.execute(
                    "SELECT id FROM manual_paper_trades WHERE trade_date = ? AND status = 'OPEN' LIMIT 1",
                    (today,),
                ).fetchone()
                if existing:
                    conn.rollback()
                    return None
                cur = conn.execute(
                    """INSERT INTO manual_paper_trades (
                        trade_date, leg_key, signal_type, option_type, strike, security_id, qty,
                        entry_time, entry_price, sl_price, target_price, breakeven_moved, status,
                        pnl, entry_spot, entry_tr, mfe_pts, mae_pts
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, 'OPEN', 0.0, ?, ?, 0.0, 0.0)""",
                    (today, leg_key, signal_type, option_type, strike, str(security_id), qty, now_str, round(float(ltp), 2), sl_price, target_price, round(float(entry_spot), 2), round(float(tot_rng), 2)),
                )
                tid = cur.lastrowid
                row = conn.execute("SELECT * FROM manual_paper_trades WHERE id = ?", (tid,)).fetchone()
                conn.commit()
                created = dict(row) if row else None
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.close()

        if created:
            self.log_event(
                "MAN-BUY",
                f"[MANUAL] BUY {strike} {option_type} ({leg_key}) @ {created['entry_price']:.2f} | SL {sl_price:.2f} | TGT {target_price:.2f} | Qty {qty}",
            )
            if self.notifier and hasattr(self.notifier, "alert_manual_entry"):
                self.notifier.alert_manual_entry(
                    strike, option_type, leg_key, created["entry_price"], sl_price, target_price, qty, entry_spot
                )
        return created

    def update_manual_trade_risk(
        self,
        trade_id: int,
        sl_price: float,
        breakeven_moved: int,
        mfe_pts: float,
        mae_pts: float,
        sl_raised: bool = False,
        ltp: float = 0.0,
        gain_pts: float = 0.0,
    ):
        row_info = None
        with self._manual_lock:
            conn = self._conn()
            cur = conn.execute(
                "UPDATE manual_paper_trades SET sl_price = ?, breakeven_moved = ?, mfe_pts = ?, mae_pts = ? WHERE id = ? AND status = 'OPEN'",
                (round(float(sl_price), 2), int(breakeven_moved), round(float(mfe_pts), 2), round(float(mae_pts), 2), int(trade_id)),
            )
            if sl_raised and cur.rowcount == 1:
                r = conn.execute("SELECT strike, option_type, leg_key FROM manual_paper_trades WHERE id = ?", (int(trade_id),)).fetchone()
                row_info = dict(r) if r else None
            conn.commit()
            conn.close()
        if sl_raised and row_info:
            self.log_event(
                "MAN-TRAIL",
                f"[MANUAL] Ratchet Lock: {row_info['strike']} {row_info['option_type']} ({row_info['leg_key']}) SL -> {sl_price:.2f} (LTP {ltp:.2f}, Gain {gain_pts:+.1f} pts)",
            )
            if self.notifier and hasattr(self.notifier, "alert_manual_trail"):
                self.notifier.alert_manual_trail(
                    row_info["strike"], row_info["option_type"], row_info["leg_key"], sl_price, ltp, gain_pts
                )

    def close_manual_trade(self, trade_id: int, exit_price: float, reason: str):
        closed = None
        with self._manual_lock:
            conn = self._conn()
            try:
                conn.execute("BEGIN IMMEDIATE")
                row = conn.execute("SELECT * FROM manual_paper_trades WHERE id = ? AND status = 'OPEN'", (int(trade_id),)).fetchone()
                if not row:
                    conn.rollback()
                    return None
                ep = round(float(exit_price), 2)
                pnl = round((ep - float(row["entry_price"])) * int(row["qty"]), 2)
                now_str = datetime.now(IST).strftime("%H:%M:%S")
                conn.execute(
                    "UPDATE manual_paper_trades SET status = 'CLOSED', exit_time = ?, exit_price = ?, exit_reason = ?, pnl = ? WHERE id = ? AND status = 'OPEN'",
                    (now_str, ep, reason, pnl, int(trade_id)),
                )
                row_after = conn.execute("SELECT * FROM manual_paper_trades WHERE id = ?", (int(trade_id),)).fetchone()
                conn.commit()
                closed = dict(row_after) if row_after else None
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.close()

        if closed:
            self.log_event(
                "MAN-EXIT",
                f"[MANUAL] CLOSED {closed['strike']} {closed['option_type']} ({closed['leg_key']}) @ {closed['exit_price']:.2f} ({reason}) | PnL: ₹{closed['pnl']:+.2f}",
            )
            if self.notifier and hasattr(self.notifier, "alert_manual_exit"):
                self.notifier.alert_manual_exit(
                    closed["strike"],
                    closed["option_type"],
                    closed["leg_key"],
                    closed["entry_price"],
                    closed["exit_price"],
                    closed["qty"],
                    reason,
                    closed["pnl"],
                )
        return closed
