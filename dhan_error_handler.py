import base64
import hashlib
import json
import re
import struct
import time
from datetime import datetime
from zoneinfo import ZoneInfo

IST = ZoneInfo("Asia/Kolkata")

# Official DhanHQ v2 Data API & Trading API Error Reference (Annexure)
DHAN_ERROR_CODES = {
    # Data API Errors (REST & WebSocket Packet 50)
    "800": ("SERVER", "Internal Server Error"),
    "804": ("CONTRACT", "Requested number of instruments exceeds limit"),
    "805": ("RATE_LIMIT", "Too many requests or live WebSocket connections (>5)"),
    "806": ("SUBSCRIPTION", "Data APIs not subscribed or plan inactive"),
    "807": ("AUTH", "Access token is expired"),
    "808": ("AUTH", "Authentication Failed — Client ID or Access Token invalid"),
    "809": ("AUTH", "Access token is invalid"),
    "810": ("AUTH", "Client ID is invalid"),
    "811": ("CONTRACT", "Invalid Expiry Date"),
    "812": ("CONTRACT", "Invalid Date Format"),
    "813": ("CONTRACT", "Invalid SecurityId"),
    "814": ("CONTRACT", "Invalid Request"),
    # Trading API Errors
    "DH-901": ("AUTH", "Client ID or access token is invalid or expired"),
    "DH-902": ("SUBSCRIPTION", "User has not subscribed to Data/Trading APIs"),
    "DH-903": ("SUBSCRIPTION", "User account / segment activation issue"),
    "DH-904": ("RATE_LIMIT", "Too many requests — rate limit exceeded"),
    "DH-905": ("CONTRACT", "Input Exception — missing or invalid fields"),
    "DH-906": ("ORDER", "Order Error — request cannot be processed"),
    "DH-907": ("CONTRACT", "Data Error — incorrect parameters or no data"),
    "DH-908": ("SERVER", "Dhan Internal Server Error"),
    "DH-909": ("SERVER", "Dhan Network Error"),
    "DH-910": ("SERVER", "Other Dhan API Error"),
}

AUTH_CODES = {"807", "808", "809", "810", "DH-901"}
RATE_LIMIT_CODES = {"805", "DH-904"}
SUBSCRIPTION_CODES = {"806", "DH-902", "DH-903"}
CONTRACT_CODES = {"804", "811", "812", "813", "814", "DH-905", "DH-907"}


class DhanDisconnectError(Exception):
    """Raised when DhanHQ WebSocket sends binary Packet 50 (Feed Disconnect)."""

    def __init__(self, code: str, message: str = ""):
        self.code = str(code)
        self.message = message or DHAN_ERROR_CODES.get(self.code, ("UNKNOWN", "Server disconnect"))[1]
        super().__init__(f"Dhan Packet 50 disconnect [{self.code}]: {self.message}")


def decode_disconnect_packet(data: bytes):
    """
    Decode DhanHQ v2 binary Feed Disconnect packet (Feed Response Code == 50).
    Standard Live Market Feed layout (10 bytes, Little Endian):
      - Bytes 0-7 : 8-byte response header (data[0] == 50)
      - Bytes 8-9 : uint16 disconnection code (e.g. 805, 806, 807, 808, 809)
    Returns (code_str, message) or None if not a Packet 50 frame.
    """
    if not data or len(data) < 8 or data[0] != 50:
        return None
    code_int = 0
    if len(data) >= 10:
        code_int = struct.unpack_from("<H", data, 8)[0]
    # Defensive fallback for 13-byte (11B header) / 14-byte (12B depth header) frames
    if str(code_int) not in DHAN_ERROR_CODES and len(data) in (13, 14):
        alt = struct.unpack_from("<H", data, len(data) - 2)[0]
        if str(alt) in DHAN_ERROR_CODES:
            code_int = alt
    code_str = str(code_int) if code_int else "50"
    desc = DHAN_ERROR_CODES.get(code_str, ("UNKNOWN", f"Server feed disconnect (code {code_str})"))[1]
    return code_str, desc


def token_fingerprint(token: str) -> str:
    t = str(token or "").strip()
    if not t:
        return ""
    return hashlib.sha256(t.encode("utf-8")).hexdigest()[:16]


def is_jwt_expired(token: str, grace_sec: int = 30) -> tuple:
    """Returns (is_expired: bool, exp_str: str)."""
    t = str(token or "").strip()
    if t.count(".") != 2:
        return False, ""
    try:
        payload = t.split(".")[1]
        payload += "=" * (-len(payload) % 4)
        obj = json.loads(base64.urlsafe_b64decode(payload))
        exp_ts = float(obj.get("exp") or 0)
        if exp_ts <= 0:
            return False, ""
        exp_dt = datetime.fromtimestamp(exp_ts, tz=IST)
        exp_str = exp_dt.strftime("%Y-%m-%d %H:%M:%S IST")
        return (time.time() >= (exp_ts + grace_sec)), exp_str
    except Exception:
        return False, ""


def extract_rest_error(response) -> tuple:
    """
    Parse a non-200 requests.Response from DhanHQ v2 APIs into (code_str, message).
    Handles payloads like:
      {"data": {"808": "Authentication Failed - Client ID or Token invalid"}, "status": "failed"}
      {"errorCode": "DH-901", "errorMessage": "..."}
      {"data": {"errorCode": "805", "errorMessage": "..."}}
    """
    status = int(getattr(response, "status_code", 0) or 0)
    raw_text = ""
    body = None
    try:
        raw_text = (getattr(response, "text", "") or "")[:400]
        body = response.json()
    except Exception:
        body = None

    found_code = ""
    found_msg = ""

    if isinstance(body, dict):
        data_obj = body.get("data")
        # Pattern 1: {"data": {"808": "Authentication Failed ..."}, "status": "failed"}
        if isinstance(data_obj, dict):
            for k, v in data_obj.items():
                ks = str(k).strip()
                if ks in DHAN_ERROR_CODES:
                    found_code = ks
                    found_msg = str(v) if isinstance(v, str) else DHAN_ERROR_CODES[ks][1]
                    break
            if not found_code:
                ec = str(data_obj.get("errorCode") or data_obj.get("code") or "").strip()
                if ec:
                    found_code = ec
                    found_msg = str(data_obj.get("errorMessage") or data_obj.get("message") or "")
        # Pattern 2: top-level errorCode / internalErrorCode
        if not found_code:
            for key in ("errorCode", "code", "internalErrorCode"):
                val = str(body.get(key) or "").strip()
                if val:
                    found_code = val
                    break
            found_msg = str(body.get("errorMessage") or body.get("message") or body.get("remarks") or "")

    # Pattern 3: regex scan raw text for known codes (DH-90x or 80x/81x)
    if not found_code and raw_text:
        m = re.search(r"\b(DH-9\d{2}|80[04-9]|81[0-4])\b", raw_text)
        if m:
            found_code = m.group(1)

    # Pattern 4: HTTP status fallback
    if not found_code:
        if status == 401:
            found_code = "808"
        elif status == 429:
            found_code = "805"
        elif status == 403:
            found_code = "806"
        elif status >= 500:
            found_code = "800"
        elif status == 400:
            found_code = "814"
        else:
            found_code = f"HTTP-{status}" if status else "UNKNOWN"

    if not found_msg:
        found_msg = DHAN_ERROR_CODES.get(found_code, ("UNKNOWN", f"HTTP {status}"))[1]
    return found_code, found_msg.strip()


class DhanErrorGuard:
    """
    Central smart error-code handler for DhanHQ v2 WebSocket (Packet 50 + exceptions)
    and REST endpoints (805/807/808/809/811/813 + DH-901..910).
    Prevents reconnect storms & HTTP 429 bans, sends deduplicated Telegram alerts,
    and auto-resumes the instant a fresh token is saved in /setup.
    """

    def __init__(self, cfg: dict, trader=None, notifier=None):
        self.cfg = cfg
        self.trader = trader
        self.notifier = notifier

        self.state = "OK"  # OK | AUTH_PAUSED | RATE_LIMITED | SUB_INVALID | CONTRACT_ERR | DEGRADED
        self.last_code = ""
        self.last_message = ""
        self.last_source = ""
        self.last_error_ts = 0.0
        self.last_error_time = ""

        self.auth_paused = False
        self.paused_token_fp = ""
        self.backoff_until = 0.0
        self.consec_rate_limits = 0
        self.consec_server_errs = 0
        self.alerted_incident = False

        self._last_log_ts = {}
        self._last_tg_ts = {}

    def _log(self, level: str, key: str, msg: str, min_gap_sec: float = 60.0):
        now = time.time()
        if (now - self._last_log_ts.get(key, 0.0)) < min_gap_sec:
            return
        self._last_log_ts[key] = now
        if self.trader and hasattr(self.trader, "log_event"):
            try:
                self.trader.log_event(level, msg)
            except Exception:
                pass

    def _alert_tg(
        self,
        key: str,
        code: str,
        category: str,
        source: str,
        detail: str,
        action_hint: str,
        cooldown_sec: float = 900.0,
    ):
        now = time.time()
        if (now - self._last_tg_ts.get(key, 0.0)) < cooldown_sec:
            return
        self._last_tg_ts[key] = now
        self.alerted_incident = True
        if self.notifier:
            try:
                if hasattr(self.notifier, "alert_dhan_error"):
                    self.notifier.alert_dhan_error(code, category, source, detail, action_hint)
                elif hasattr(self.notifier, "send_async"):
                    now_str = datetime.now(IST).strftime("%H:%M:%S")
                    self.notifier.send_async(
                        f"⚠️ <b>[DHAN {category} · {code}]</b> ({source})\n"
                        f"{detail}\n"
                        f"👉 {action_hint}\n"
                        f"🕒 <i>{now_str} IST</i>"
                    )
            except Exception:
                pass

    def _alert_recovered(self, prev_state: str, via: str):
        if not self.alerted_incident:
            return
        self.alerted_incident = False
        if self.notifier:
            try:
                if hasattr(self.notifier, "alert_dhan_recovered"):
                    self.notifier.alert_dhan_recovered(prev_state, via)
                elif hasattr(self.notifier, "send_async"):
                    now_str = datetime.now(IST).strftime("%H:%M:%S")
                    self.notifier.send_async(
                        f"✅ <b>[DHAN FEED RECOVERED]</b>\n"
                        f"Cleared <b>{prev_state}</b> via {via}.\n"
                        f"🕒 <i>{now_str} IST</i>"
                    )
            except Exception:
                pass

    def _record_error_meta(self, code: str, message: str, source: str):
        self.last_code = str(code)
        self.last_message = str(message)
        self.last_source = str(source)
        self.last_error_ts = time.time()
        self.last_error_time = datetime.now(IST).strftime("%H:%M:%S")

    def handle_code(self, code: str, message: str = "", source: str = "DHAN") -> dict:
        code = str(code).strip()
        cat, default_msg = DHAN_ERROR_CODES.get(code, ("UNKNOWN", "DhanHQ API error"))
        detail = message or default_msg
        self._record_error_meta(code, detail, source)
        now = time.time()

        # 1. Auth / Expired Token (807, 808, 809, 810, DH-901) -> PAUSE reconnect spam until token changes!
        if code in AUTH_CODES or cat == "AUTH":
            cur_fp = token_fingerprint(self.cfg.get("dhan_access_token", ""))
            already_paused_same = (self.auth_paused and self.paused_token_fp == cur_fp)
            self.auth_paused = True
            self.paused_token_fp = cur_fp
            self.state = "AUTH_PAUSED"
            self.backoff_until = 0.0
            _, exp_str = is_jwt_expired(self.cfg.get("dhan_access_token", ""))
            exp_note = f" (expired {exp_str})" if exp_str else ""
            action_hint = (
                "Generate a new token at web.dhan.co -> paste in http://localhost:7741/setup -> Save & Apply. "
                "Feed reconnects are paused to prevent HTTP 429 blocks and will auto-resume once saved."
            )
            if not already_paused_same:
                self._log(
                    "ERR",
                    f"auth:{cur_fp}",
                    f"Dhan Auth Error [{code}] via {source}{exp_note}: {detail} — WS/REST paused until token updated in /setup",
                    min_gap_sec=300.0,
                )
                self._alert_tg(
                    f"auth:{cur_fp}",
                    code,
                    "AUTH PAUSED",
                    source,
                    f"{detail}{exp_note}",
                    action_hint,
                    cooldown_sec=3600.0,
                )
            return {"action": "PAUSE_AUTH", "sleep_sec": 2.0, "code": code}

        # 2. Rate limit / Too many WS connections (805, DH-904, HTTP 429) -> Smart escalating cooldown!
        if code in RATE_LIMIT_CODES or cat == "RATE_LIMIT":
            self.consec_rate_limits += 1
            steps = (65.0, 120.0, 180.0, 300.0)
            wait_sec = steps[min(self.consec_rate_limits - 1, len(steps) - 1)]
            self.backoff_until = max(self.backoff_until, now + wait_sec)
            self.state = "RATE_LIMITED"
            is_ws = ("WS" in source.upper() or "PACKET" in source.upper())
            hint = (
                f"Cooling off {int(wait_sec)}s automatically. If repeated on WS, check if another VPS service "
                f"is holding extra Dhan WebSockets on Client ID {self.cfg.get('dhan_client_id', '')} (max 5)."
                if is_ws
                else f"Cooling off {int(wait_sec)}s automatically so DhanHQ clears the rate-limit window."
            )
            self._log(
                "WARN",
                f"rate:{code}",
                f"Dhan Rate/Conn Limit [{code}] via {source}: {detail} — backing off {int(wait_sec)}s (hit #{self.consec_rate_limits})",
                min_gap_sec=45.0,
            )
            self._alert_tg(f"rate:{code}", code, "RATE LIMIT", source, detail, hint, cooldown_sec=900.0)
            return {"action": "BACKOFF", "sleep_sec": wait_sec, "code": code}

        # 3. Data API subscription inactive (806, DH-902, DH-903)
        if code in SUBSCRIPTION_CODES or cat == "SUBSCRIPTION":
            wait_sec = 300.0
            self.backoff_until = max(self.backoff_until, now + wait_sec)
            self.state = "SUB_INVALID"
            hint = "Check Data API subscription at web.dhan.co -> My Profile -> Access DhanHQ APIs. Retrying in 5 min."
            self._log("ERR", f"sub:{code}", f"Dhan Subscription Error [{code}] via {source}: {detail} — pausing 5m", min_gap_sec=240.0)
            self._alert_tg(f"sub:{code}", code, "DATA API SUB", source, detail, hint, cooldown_sec=1800.0)
            return {"action": "BACKOFF", "sleep_sec": wait_sec, "code": code}

        # 4. Contract / Expiry / SecurityId error (804, 811, 812, 813, 814)
        if code in CONTRACT_CODES or cat == "CONTRACT":
            wait_sec = 30.0
            self.state = "CONTRACT_ERR"
            hint = (
                "Tap 'Recalc Levels' on http://localhost:7741 to refresh expiry & SecurityIds."
                if code in ("811", "813")
                else "Verify request parameters / subscribed instrument count."
            )
            self._log("WARN", f"contract:{code}", f"Dhan Contract/Input Error [{code}] via {source}: {detail}", min_gap_sec=120.0)
            if code in ("811", "813", "804"):
                self._alert_tg(f"contract:{code}", code, "CONTRACT ERROR", source, detail, hint, cooldown_sec=900.0)
            return {"action": "RETRY", "sleep_sec": wait_sec, "code": code}

        # 5. Transient Server / Network (800, DH-908, DH-909, unknown)
        self.consec_server_errs += 1
        wait_sec = min(60.0, 10.0 * self.consec_server_errs)
        self.backoff_until = max(self.backoff_until, now + wait_sec)
        self.state = "DEGRADED"
        self._log("WARN", f"srv:{code}", f"Dhan Server/Feed Error [{code}] via {source}: {detail} — retry in {int(wait_sec)}s", min_gap_sec=60.0)
        if self.consec_server_errs >= 5:
            self._alert_tg(f"srv:{code}", code, "FEED DEGRADED", source, detail, "DhanHQ server error persisting; monitoring auto-retry.", cooldown_sec=900.0)
        return {"action": "BACKOFF", "sleep_sec": wait_sec, "code": code}

    def handle_ws_disconnect(self, data: bytes):
        """Inspect binary Packet 50, trigger smart guard, and return handling result."""
        decoded = decode_disconnect_packet(data)
        if not decoded:
            return None
        code, desc = decoded
        return self.handle_code(code, desc, source="WS Packet 50")

    def handle_rest_response(self, response, source: str = "REST"):
        if response is None or getattr(response, "status_code", 200) == 200:
            return None
        code, msg = extract_rest_error(response)
        return self.handle_code(code, msg, source=source)

    def handle_ws_exception(self, exc: Exception) -> dict:
        err_txt = str(exc) or type(exc).__name__
        low = err_txt.lower()
        if "429" in err_txt or "too many" in low:
            return self.handle_code("805", err_txt, source="WS Handshake")
        if "401" in err_txt or "unauthor" in low:
            return self.handle_code("808", err_txt, source="WS Handshake")
        if "403" in err_txt or "forbidden" in low:
            return self.handle_code("806", err_txt, source="WS Handshake")
        # Catch Dhan's silent drop ("no close frame received or sent") caused by expired JWT
        expired, exp_str = is_jwt_expired(self.cfg.get("dhan_access_token", ""))
        if expired and ("no close frame" in low or "1006" in err_txt or "eof" in low or "closed" in low):
            return self.handle_code("807", f"Access token expired at {exp_str}", source="WS JWT Check")
        self._record_error_meta("WS_DROP", err_txt, "WebSocket")
        return {"action": "TRANSIENT", "sleep_sec": 0.0, "code": "WS_DROP"}

    def check_token_changed(self, cfg: dict = None) -> bool:
        """Detect if a new token was saved in /setup and automatically lift AUTH_PAUSED."""
        c = cfg if cfg is not None else self.cfg
        if not self.auth_paused:
            return False
        cur_fp = token_fingerprint(c.get("dhan_access_token", ""))
        if cur_fp and cur_fp != self.paused_token_fp:
            prev_state = self.state
            self.auth_paused = False
            self.paused_token_fp = ""
            self.backoff_until = 0.0
            self.consec_rate_limits = 0
            self.consec_server_errs = 0
            self.state = "OK"
            self.last_code = ""
            self.last_message = ""
            self._log("SYS", f"resume:{cur_fp}", "Fresh DhanHQ token detected — resuming WebSocket & REST sync", min_gap_sec=5.0)
            self._alert_recovered(prev_state, "new /setup token")
            return True
        return False

    def notify_token_updated(self):
        """Explicit hook called by POST /api/config right when a new token is saved."""
        prev_state = self.state
        was_paused = self.auth_paused or (self.state != "OK")
        self.auth_paused = False
        self.paused_token_fp = ""
        self.backoff_until = 0.0
        self.consec_rate_limits = 0
        self.consec_server_errs = 0
        self.state = "OK"
        self.last_code = ""
        self.last_message = ""
        if was_paused:
            self._log("SYS", "tok_hook", "DhanHQ token refreshed in /setup — error guard reset, reconnecting feed", min_gap_sec=2.0)
            self._alert_recovered(prev_state, "/setup token refresh")

    def record_ok(self, source: str = "Feed"):
        src_u = str(source).upper()
        is_ws = ("WEB" in src_u or "WS" in src_u)
        if self.state == "AUTH_PAUSED" and is_ws:
            return
        if self.state == "RATE_LIMITED" and "REST" in str(self.last_source).upper() and is_ws:
            return
        prev_state = self.state
        self.consec_rate_limits = 0
        self.consec_server_errs = 0
        if self.state != "OK" or self.auth_paused or self.backoff_until > 0:
            self.auth_paused = False
            self.paused_token_fp = ""
            self.backoff_until = 0.0
            self.state = "OK"
            self.last_code = ""
            self.last_message = ""
            self._log("SYS", "ok_rec", f"DhanHQ {source} healthy — cleared {prev_state}", min_gap_sec=10.0)
            self._alert_recovered(prev_state, source)

    def should_pause_rest(self) -> bool:
        self.check_token_changed()
        if self.auth_paused:
            return True
        if time.time() < self.backoff_until:
            return True
        return False

    def backoff_remaining_sec(self) -> int:
        rem = self.backoff_until - time.time()
        return int(rem) if rem > 0 else 0

    def to_dict(self) -> dict:
        self.check_token_changed()
        rem = self.backoff_remaining_sec()
        if self.state in ("RATE_LIMITED", "SUB_INVALID", "DEGRADED") and rem <= 0 and not self.auth_paused:
            status_str = "RECONNECTING"
        else:
            status_str = self.state
        return {
            "state": status_str,
            "auth_paused": self.auth_paused,
            "code": self.last_code,
            "message": self.last_message,
            "source": self.last_source,
            "time": self.last_error_time,
            "backoff_sec": rem,
            "consec_rate_limits": self.consec_rate_limits,
        }
