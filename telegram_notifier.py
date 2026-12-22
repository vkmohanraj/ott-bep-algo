import threading
from datetime import datetime
from zoneinfo import ZoneInfo
import requests

IST = ZoneInfo("Asia/Kolkata")


class TelegramNotifier:
    def __init__(self, cfg: dict):
        tg = cfg.get("telegram") or {}
        self.enabled = bool(tg.get("enabled", False))
        self.bot_token = str(tg.get("bot_token", "")).strip()
        self.chat_id = str(tg.get("chat_id", "")).strip()

    def _post(self, text: str):
        if not (self.enabled and self.bot_token and self.chat_id):
            return
        url = f"https://api.telegram.org/bot{self.bot_token}/sendMessage"
        payload = {
            "chat_id": self.chat_id,
            "text": text,
            "parse_mode": "HTML",
            "disable_web_page_preview": True,
        }
        try:
            requests.post(url, json=payload, timeout=8)
        except Exception:
            pass

    def send_async(self, text: str):
        if not (self.enabled and self.bot_token and self.chat_id):
            return
        threading.Thread(target=self._post, args=(text,), daemon=True).start()

    def alert_armed(self, side: str, strike: int, ltp: float, iv: float, spot: float, levels: dict):
        now_str = datetime.now(IST).strftime("%H:%M:%S")
        direction = "Bearish Watch (PE)" if side == "PE" else "Bullish Watch (CE)"
        msg = (
            f"🟡 <b>OTT BEP — ERZ ARMED IN OTM</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━\n"
            f"<b>Setup:</b> {direction}\n"
            f"<b>Trigger Leg:</b> {strike} {side}\n"
            f"<b>Current LTP:</b> ₹{ltp:.2f} (IV: ₹{iv:.2f})\n"
            f"<b>NIFTY Spot:</b> {spot:.2f}\n"
            f"<b>BEP Band:</b> {levels['bep_lower']} – {levels['bep_upper']}\n"
            f"<b>Next Action:</b> Waiting for reclaim above ₹{iv:.2f}\n"
            f"🕒 <i>{now_str} IST</i>"
        )
        self.send_async(msg)

    def alert_signal(
        self,
        signal_type: str,
        atm_strike: int,
        option_type: str,
        entry_price: float,
        sl_price: float,
        target_price: float,
        qty: int,
        erz_strike: int,
        erz_ltp: float,
        erz_iv: float,
        spot: float,
        in_window: bool,
    ):
        now_str = datetime.now(IST).strftime("%H:%M:%S")
        icon = "🟢" if option_type == "CE" else "🔴"
        exec_note = (
            f"✅ <b>PAPER ORDER EXECUTED</b> (Qty: {qty})"
            if in_window
            else "⏸ <b>OUTSIDE TRADE WINDOW</b> (Alert Only)"
        )
        msg = (
            f"{icon} <b>OTT BEP — {signal_type} SIGNAL!</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━\n"
            f"<b>Order Strike:</b> NIFTY {atm_strike} {option_type}\n"
            f"<b>Entry Price:</b> ₹{entry_price:.2f}\n"
            f"<b>Stop-Loss:</b> ₹{sl_price:.2f}\n"
            f"<b>Target:</b> ₹{target_price:.2f}\n"
            f"━━━━━━━━━━━━━━━━━━━━\n"
            f"<b>Slingshot Proof:</b> {erz_strike} {option_type} reclaimed ₹{erz_ltp:.2f} (&gt; IV ₹{erz_iv:.2f})\n"
            f"<b>NIFTY Spot:</b> {spot:.2f}\n"
            f"{exec_note}\n"
            f"🕒 <i>{now_str} IST</i>"
        )
        self.send_async(msg)

    def alert_exit(self, strike: int, option_type: str, entry: float, exit_p: float, qty: int, reason: str, pnl: float):
        now_str = datetime.now(IST).strftime("%H:%M:%S")
        icon = "💰" if pnl >= 0 else "🛑"
        msg = (
            f"{icon} <b>OTT BEP — PAPER TRADE CLOSED</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━\n"
            f"<b>Contract:</b> NIFTY {strike} {option_type} (Qty: {qty})\n"
            f"<b>Entry → Exit:</b> ₹{entry:.2f} → ₹{exit_p:.2f}\n"
            f"<b>Reason:</b> {reason}\n"
            f"<b>Net P&amp;L:</b> ₹{pnl:+.2f}\n"
            f"🕒 <i>{now_str} IST</i>"
        )
        self.send_async(msg)

    def alert_manual_entry(
        self,
        strike: int,
        option_type: str,
        leg_key: str,
        entry_price: float,
        sl_price: float,
        target_price: float,
        qty: int,
        spot: float,
    ):
        now_str = datetime.now(IST).strftime("%H:%M:%S")
        icon = "🟢" if option_type == "CE" else "🔴"
        msg = (
            f"{icon} <b>[MANUAL] OTT BEP — PAPER BUY</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━\n"
            f"<b>Tab / Leg:</b> {leg_key}\n"
            f"<b>Contract:</b> NIFTY {strike} {option_type} (Qty: {qty})\n"
            f"<b>Entry Price:</b> ₹{entry_price:.2f}\n"
            f"<b>Stop-Loss:</b> ₹{sl_price:.2f} (-28 pt cap)\n"
            f"<b>Target:</b> ₹{target_price:.2f} (max TR+15 / +80)\n"
            f"<b>NIFTY Spot:</b> {spot:.2f}\n"
            f"<i>Auto 1-trade engine unaffected</i>\n"
            f"🕒 <i>{now_str} IST</i>"
        )
        self.send_async(msg)

    def alert_manual_trail(self, strike: int, option_type: str, leg_key: str, new_sl: float, ltp: float, gain_pts: float):
        now_str = datetime.now(IST).strftime("%H:%M:%S")
        msg = (
            f"🛡️ <b>[MANUAL] SL RATCHET LOCK</b>\n"
            f"<b>Contract:</b> NIFTY {strike} {option_type} ({leg_key})\n"
            f"<b>New SL:</b> ₹{new_sl:.2f} | <b>LTP:</b> ₹{ltp:.2f} ({gain_pts:+.1f} pts)\n"
            f"🕒 <i>{now_str} IST</i>"
        )
        self.send_async(msg)

    def alert_manual_exit(
        self,
        strike: int,
        option_type: str,
        leg_key: str,
        entry: float,
        exit_p: float,
        qty: int,
        reason: str,
        pnl: float,
    ):
        now_str = datetime.now(IST).strftime("%H:%M:%S")
        icon = "💰" if pnl >= 0 else "🛑"
        msg = (
            f"{icon} <b>[MANUAL] OTT BEP — PAPER EXIT</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━\n"
            f"<b>Tab / Leg:</b> {leg_key}\n"
            f"<b>Contract:</b> NIFTY {strike} {option_type} (Qty: {qty})\n"
            f"<b>Entry → Exit:</b> ₹{entry:.2f} → ₹{exit_p:.2f}\n"
            f"<b>Reason:</b> {reason}\n"
            f"<b>Manual P&amp;L:</b> ₹{pnl:+.2f}\n"
            f"🕒 <i>{now_str} IST</i>"
        )
        self.send_async(msg)

    def alert_dhan_error(
        self,
        code: str,
        category: str,
        source: str,
        detail: str,
        action_hint: str,
    ):
        now_str = datetime.now(IST).strftime("%H:%M:%S")
        icon = "🔐" if "AUTH" in category else ("🚦" if "RATE" in category else "⚠️")
        msg = (
            f"{icon} <b>[DHAN {category} · {code}]</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━\n"
            f"<b>Source:</b> {source}\n"
            f"<b>Detail:</b> {detail}\n"
            f"<b>Action:</b> {action_hint}\n"
            f"🕒 <i>{now_str} IST</i>"
        )
        self.send_async(msg)

    def alert_dhan_recovered(self, prev_state: str, via: str):
        now_str = datetime.now(IST).strftime("%H:%M:%S")
        msg = (
            f"✅ <b>[DHAN FEED RECOVERED]</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━\n"
            f"Cleared <b>{prev_state}</b> via {via}.\n"
            f"Live feed &amp; REST sync resumed.\n"
            f"🕒 <i>{now_str} IST</i>"
        )
        self.send_async(msg)

    def alert_short_covering(
        self,
        kind: str,
        strength: str,
        strike: int,
        spot: float,
        spot_chg: float,
        window: str,
        summary: str,
    ):
        now_str = datetime.now(IST).strftime("%H:%M:%S")
        is_ce = (kind == "CE_SQUEEZE")
        title = "CALL SHORT COVERING (BULL SQUEEZE)" if is_ce else "PUT SHORT COVERING (BEAR SQUEEZE)"
        icon = "🔥🟢" if is_ce else "🔥🔴"
        msg = (
            f"{icon} <b>[SHORT COVERING · {strength}]</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━\n"
            f"<b>Signal:</b> {title}\n"
            f"<b>Trapped Strike:</b> {strike} {'CE' if is_ce else 'PE'}\n"
            f"<b>NIFTY Spot:</b> {spot:.1f} ({spot_chg:+.1f} pts in {window})\n"
            f"<b>Detail:</b> {summary}\n"
            f"🕒 <i>{now_str} IST</i>"
        )
        self.send_async(msg)

    def alert_brain_shift(
        self,
        bias: str,
        action: str,
        spot: float,
        story: str,
        fuel_pct: float,
        room_up: float,
        room_dn: float,
        next_res: float,
        next_sup: float,
        co_pilot: bool = True,
        watch_only: bool = True,
    ):
        now_str = datetime.now(IST).strftime("%H:%M:%S")
        mode_tag = "WATCH ONLY" if watch_only else ("CO-PILOT" if co_pilot else "AUTO-BRAIN")
        icon = "🟢" if "BULL" in bias else ("🔴" if "BEAR" in bias else "🟡")
        msg = (
            f"🧠 <b>[NIFTY BRAIN · {mode_tag}] {bias}</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━\n"
            f"{icon} <b>Action:</b> {action}\n"
            f"<b>NIFTY Spot:</b> {spot:.1f} | <b>Fuel:</b> {fuel_pct:.0f}%\n"
            f"<b>Road:</b> ↑{room_up:.0f}pts ({next_res:.0f}) | ↓{room_dn:.0f}pts ({next_sup:.0f})\n"
            f"<b>Story:</b> {story}\n"
            f"🕒 <i>{now_str} IST</i>"
        )
        self.send_async(msg)

    def alert_brain_watch_call(
        self,
        side: str,
        strike: int,
        opt_type: str,
        ltp: float,
        spot: float,
        setup_name: str,
        fuel_pct: float,
        room_pts: float,
        wall: float,
    ):
        now_str = datetime.now(IST).strftime("%H:%M:%S")
        icon = "👁️🟢" if opt_type == "CE" else "👁️🔴"
        msg = (
            f"{icon} <b>[BRAIN WATCH CALL · NO TRADE]</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━\n"
            f"<b>Would Take:</b> {side} ({strike} {opt_type}) @ ₹{ltp:.2f}\n"
            f"<b>Setup:</b> {setup_name}\n"
            f"<b>NIFTY Spot:</b> {spot:.1f} | <b>Fuel:</b> {fuel_pct:.0f}%\n"
            f"<b>Road Ahead:</b> {room_pts:.0f}pts to {wall:.0f}\n"
            f"<i>Watch-only shadow call — active engine untouched.</i>\n"
            f"🕒 <i>{now_str} IST</i>"
        )
        self.send_async(msg)
