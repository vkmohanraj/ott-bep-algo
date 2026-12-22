import asyncio
import json
from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, StreamingResponse, JSONResponse
from fastapi.templating import Jinja2Templates
from levels_engine import compute_and_store_levels

templates = Jinja2Templates(directory="templates")


def create_app(cfg: dict, engine) -> FastAPI:
    app = FastAPI(title="OTT BEP NIFTY Paper Trader")
    app.state.snapshot_payload = "{}"
    app.state.snapshot_task = None

    async def publish_snapshots():
        """Build one snapshot per second off the ASGI event loop.

        All SSE clients consume the same serialized payload; they never trigger
        their own SQLite reads or snapshot calculations.
        """
        while True:
            try:
                snapshot = await asyncio.to_thread(engine.get_snapshot)
                app.state.snapshot_payload = json.dumps(snapshot, separators=(",", ":"), default=str)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                # Keep serving the last good snapshot if a transient DB read fails.
                try:
                    engine.trader.log_event("WARN", f"Dashboard snapshot refresh failed: {exc}")
                except Exception:
                    pass
            await asyncio.sleep(1)

    @app.on_event("startup")
    async def start_snapshot_publisher():
        app.state.snapshot_task = asyncio.create_task(publish_snapshots())

    @app.on_event("shutdown")
    async def stop_snapshot_publisher():
        task = app.state.snapshot_task
        if task:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

    @app.get("/export")
    def export_session(date: str = ""):
        import sqlite3
        from datetime import datetime
        from zoneinfo import ZoneInfo
        d = date or datetime.now(ZoneInfo("Asia/Kolkata")).strftime("%Y-%m-%d")
        c = sqlite3.connect(cfg["db_path"])
        c.row_factory = sqlite3.Row
        lv = [dict(r) for r in c.execute("SELECT * FROM daily_levels WHERE trade_date = ?", (d,)).fetchall()]
        tr = [dict(r) for r in c.execute("SELECT * FROM paper_trades WHERE trade_date = ? ORDER BY id ASC", (d,)).fetchall()]
        lg = [dict(r) for r in c.execute("SELECT * FROM signal_logs ORDER BY id ASC").fetchall()]
        try:
            oi = [dict(r) for r in c.execute("SELECT * FROM oi_snapshots WHERE trade_date = ? ORDER BY id ASC", (d,)).fetchall()]
        except Exception:
            oi = []
        try:
            mtr = [dict(r) for r in c.execute("SELECT * FROM manual_paper_trades WHERE trade_date = ? ORDER BY id ASC", (d,)).fetchall()]
        except Exception:
            mtr = []
        c.close()
        return JSONResponse(
            content={"trade_date": d, "daily_levels": lv, "paper_trades": tr, "manual_paper_trades": mtr, "oi_snapshots": oi, "signal_logs": lg},
            headers={"Content-Disposition": f'attachment; filename="ott_session_{d}.json"'},
        )

    @app.get("/", response_class=HTMLResponse)
    async def index(request: Request):
        return templates.TemplateResponse("index.html", {"request": request})

    @app.get("/api/stream")
    async def stream(request: Request):
        async def event_gen():
            last_payload = None
            while not await request.is_disconnected():
                payload = app.state.snapshot_payload
                # Send only when the shared snapshot changes. A heartbeat keeps
                # proxies from treating an otherwise quiet stream as idle.
                if payload != "{}" and payload != last_payload:
                    yield f"data: {payload}\n\n"
                    last_payload = payload
                else:
                    yield ": keep-alive\n\n"
                await asyncio.sleep(1)

        return StreamingResponse(
            event_gen(),
            media_type="text/event-stream",
            headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
        )

    @app.get("/api/candles/{leg_key}")
    async def get_candles(leg_key: str):
        bars = await asyncio.to_thread(engine.fetch_intraday_candles, leg_key)
        return JSONResponse({"leg": leg_key, "bars": bars})

    @app.get("/api/oi-history")
    async def get_oi_history():
        import sqlite3
        from datetime import datetime
        from zoneinfo import ZoneInfo
        td = datetime.now(ZoneInfo("Asia/Kolkata")).strftime("%Y-%m-%d")
        rows = []
        db_path = engine.cfg.get("db_path", "data/ott_paper.db")
        try:
            conn = sqlite3.connect(db_path)
            conn.row_factory = sqlite3.Row
            cur = conn.execute(
                "SELECT ts, pcr, chg_pcr, pcr_trend, ce_chg_cr, pe_chg_cr "
                "FROM oi_snapshots WHERE trade_date = ? ORDER BY id ASC",
                (td,),
            )
            rows = [dict(r) for r in cur.fetchall()]
            conn.close()
        except Exception:
            rows = []
        return JSONResponse({"trade_date": td, "rows": rows})

    @app.post("/api/recalc")
    async def recalc_levels():
        new_levels = await asyncio.to_thread(compute_and_store_levels, cfg)
        engine.levels = new_levels
        engine.sec_to_key = {v["security_id"]: k for k, v in new_levels["instruments"].items()}
        engine._force_resubscribe = True
        engine.ce_state = "IDLE"
        engine.pe_state = "IDLE"
        engine.active_signal = "WAITING"
        engine.upper_bep_absorbed = False
        engine.lower_bep_absorbed = False
        engine.trader.log_event("SYS", f"Levels recalculated | ATM {new_levels['atm_strike']} (Gap {new_levels['strike_gap']})")
        return JSONResponse({"ok": True, "atm": new_levels["atm_strike"]})

    @app.post("/api/manual/buy")
    async def manual_buy_api(request: Request):
        try:
            b = await request.json()
        except Exception:
            b = {}
        leg = str((b or {}).get("leg") or "").strip().upper()
        res = engine.manual_enter(leg)
        return JSONResponse(res)

    @app.post("/api/manual/exit")
    async def manual_exit_api(request: Request):
        try:
            b = await request.json()
        except Exception:
            b = {}
        tid = (b or {}).get("trade_id")
        res = engine.manual_exit(tid)
        return JSONResponse(res)

    @app.post("/api/squareoff")
    async def manual_squareoff():
        trade = engine.trader.get_open_trade()
        if not trade:
            return JSONResponse({"ok": False, "msg": "No open trade"})
        ltp = engine.prices.get(f"EXEC_{trade['option_type']}") or engine.prices.get(f"ATM_{trade['option_type']}", trade["entry_price"])
        engine.trader.close_trade(trade["id"], ltp, "MANUAL_EXIT")
        return JSONResponse({"ok": True})

    @app.post("/api/reset_states")
    async def reset_states():
        engine.ce_state = "IDLE"
        engine.pe_state = "IDLE"
        engine.active_signal = "WAITING"
        engine.upper_bep_absorbed = False
        engine.lower_bep_absorbed = False
        engine.trader.log_event("SYS", "Signal state machine reset to IDLE")
        return JSONResponse({"ok": True})

    @app.get("/setup", response_class=HTMLResponse)
    async def setup_page(request: Request):
        return templates.TemplateResponse("setup.html", {"request": request})

    @app.get("/api/config")
    async def get_config_api():
        import base64
        from datetime import datetime
        tok = cfg.get("dhan_access_token") or ""
        tinfo = {"set": False}
        if tok:
            try:
                p = tok.split(".")[1]; p += "=" * (-len(p) % 4)
                j = json.loads(base64.urlsafe_b64decode(p))
                exp = datetime.fromtimestamp(j["exp"])
                tinfo = {"set": True, "expires": exp.strftime("%d %b %Y %H:%M"), "expired": datetime.now() >= exp, "client_id": str(j.get("dhanClientId") or cfg.get("dhan_client_id") or "")}
            except Exception:
                tinfo = {"set": True, "expires": "valid", "expired": False, "client_id": str(cfg.get("dhan_client_id") or "")}
        out = {k: v for k, v in cfg.items() if k != "dhan_access_token"}
        out["_token"] = tinfo
        return JSONResponse(out)

    @app.post("/api/config")
    async def post_config_api(request: Request):
        import base64, os
        b = await request.json()
        tok_chg = False
        nt = (b.get("dhan_access_token") or "").strip()
        if nt:
            cfg["dhan_access_token"] = nt; tok_chg = True
            try:
                p = nt.split(".")[1]; p += "=" * (-len(p) % 4)
                j = json.loads(base64.urlsafe_b64decode(p))
                if j.get("dhanClientId"): cfg["dhan_client_id"] = str(j["dhanClientId"])
            except Exception: pass
        for k in ("sl_points","target_points","breakeven_trigger_points","lot_size", "nifty_chart_levels", "sniper_mode", "erz_edge_only_mode","trail_beyond_target","trail_beyond_gap"):
            if k in b and b[k] is not None: cfg[k] = b[k]
        if isinstance(b.get("rules"), dict): cfg.setdefault("rules",{}).update(b["rules"])
        if isinstance(b.get("triggers"), dict): cfg.setdefault("triggers",{}).update(b["triggers"])
        open("config.json.tmp","w").write(json.dumps(cfg,indent=2)); os.replace("config.json.tmp","config.json")
        total_r = len(cfg.get("rules", {})) or 10
        active_r = sum(1 for v in cfg.get("rules", {}).values() if v)
        engine.trader.log_event("SYS", f"Setup saved | Active rules: {active_r}/{total_r}")
        msg = "Saved & applied."
        if tok_chg:
            if hasattr(engine, "notify_token_refreshed"): engine.notify_token_refreshed()
            nl = await asyncio.to_thread(compute_and_store_levels, cfg)
            engine.levels = nl; engine.sec_to_key = {v["security_id"]: k for k, v in nl["instruments"].items()}; engine._force_resubscribe = True
            engine.ce_state = engine.pe_state = "IDLE"; engine.active_signal = "WAITING"
            msg = f"Token updated & levels recalculated (ATM {nl['atm_strike']})."
        return JSONResponse({"ok": True, "msg": msg})

    return app
