"""PumpScout server: FastAPI + a background scheduler. PUMP SCOUT runs every
scout_interval_secs; STOP GUARD / TP LADDER manage open positions on a faster
tick. Dashboard + /healthz reuse WhaleMirror's honest-diagnostics pattern."""

from __future__ import annotations
import asyncio, os, time, json
from fastapi import FastAPI, Request, Response, HTTPException
from fastapi.responses import HTMLResponse, JSONResponse, FileResponse
from fastapi.staticfiles import StaticFiles

from . import store, trade, pipeline
from .adapters import get_feed
from .adapters.datastream import StreamFeed

app = FastAPI(title="PumpScout")
_STATE = {"last_scout": 0.0, "last_manage": 0.0, "scheduler_alive": 0.0,
          "last_scout_result": {}, "last_error": None, "feed_error": None}
# The push feed (Datastream). Created at startup, drained by the scout.
_STREAM: StreamFeed | None = None


# ── background scheduler ───────────────────────────────────────────────────
async def scheduler():
    store.init()
    while True:
        _STATE["scheduler_alive"] = time.time()
        try:
            cfg = store.get_settings()
            feed = get_feed(cfg)
            now = time.time()

            # WALLET DISCOVERY: seed on first run if empty, then refresh daily.
            # Back off on failure — if the list is still empty, retry at most
            # every 15 min (not every loop), so a bad key can't cause a retry storm.
            with store.db() as conn:
                wn = conn.execute("SELECT COUNT(*) n FROM watch_wallets").fetchone()["n"]
            since_last = now - _STATE.get("last_discover", 0)
            need_discover = (wn == 0 and since_last >= 900) or \
                            (wn > 0 and since_last >= 86400) or \
                            _STATE.get("last_discover", 0) == 0
            if need_discover and os.environ.get("SOLANATRACKER_API_KEY"):
                _STATE["last_discover"] = now
                got = await asyncio.to_thread(pipeline.discover_wallets, feed, cfg)
                _STATE["last_discover_result"] = got

            # CREDIT GATE: track SolanaTracker calls per UTC day and pause sweeps
            # once the daily budget is spent, so the monthly allowance lasts.
            # PERSISTED in the DB (kv) keyed by UTC day — a redeploy/restart must
            # NOT reset the count to 0, or the cap is never really enforced (the
            # bug that let 200K burn in 5 days across many deploys).
            import datetime
            today = datetime.datetime.utcnow().strftime("%Y-%m-%d")
            credit_key = f"credit_used:{today}"
            if _STATE.get("credit_day") != today:
                _STATE["credit_day"] = today
                _STATE["credit_used"] = store.kv_get(credit_key, 0)
            budget = cfg.get("daily_credit_budget", 70)
            credit_ok = _STATE.get("credit_used", 0) < budget

            # PUMP SCOUT + evaluate, every scout_interval_secs (if budget remains)
            # Keep the stream's wallet rooms in sync with the watch list, so
            # whale/KOL buys stream straight into the index (zero credits).
            stream_live = bool(_STREAM and _STREAM.connected)
            if _STREAM is not None and now - _STATE.get("last_wallet_sync", 0) >= 60:
                _STATE["last_wallet_sync"] = now
                await asyncio.to_thread(_sync_stream_wallets)

            # When the stream is live, discovery is free and real-time, so sweep
            # on the fast cadence; only per-candidate enrichment costs credits.
            interval = cfg.get("stream_scout_interval_secs", 20) if stream_live \
                       else cfg["scout_interval_secs"]
            # BUDGET PACING (REST-primary only): if we're burning the daily budget
            # faster than real time, stretch the interval so 5,500 calls last ~24h
            # instead of front-loading the morning and going dark by afternoon.
            if not stream_live and budget > 0:
                secs_into_day = (now % 86400)
                ideal_used = budget * (secs_into_day / 86400)      # linear target
                used = _STATE.get("credit_used", 0)
                if ideal_used > 0 and used > ideal_used:
                    # ahead of pace → slow down proportionally (cap 4× base)
                    interval = min(interval * (used / ideal_used), interval * 4)
            _STATE["effective_interval"] = round(interval)
            if credit_ok and now - _STATE["last_scout"] >= interval:
                _STATE["last_scout"] = now
                since = now - cfg["scout_interval_secs"] * 2
                # Snapshot the feed's lifetime call counter BEFORE the sweep; add
                # only the delta afterwards. (Bug fix: st_calls accumulates for
                # the life of the process and is never reset, so adding the whole
                # value each sweep double-counted triangularly — the daily
                # hard-stop never reflected real spend.)
                calls_before = getattr(feed, "st_calls", 0)
                # REST whale-index refresh is only needed as a fallback when the
                # stream is down; when live, wallet buys stream in continuously.
                index_refreshed = False
                if not stream_live and now - _STATE.get("last_whale_index", 0) >= cfg.get("whale_index_refresh_secs", 1800):
                    _STATE["last_whale_index"] = now
                    await asyncio.to_thread(pipeline.refresh_whale_index, feed, cfg)
                    index_refreshed = True

                toks = _STREAM.drain_new_tokens() if stream_live else None
                fresh = await asyncio.to_thread(pipeline.pump_scout, feed, since, toks)
                bought = 0
                seen_mints = set()
                cap = cfg.get("max_candidates_per_sweep", 8)
                for tok in fresh[:cap]:                 # cap ST calls per sweep
                    seen_mints.add(tok.mint)
                    res = await asyncio.to_thread(pipeline.evaluate_token, feed, tok, cfg)
                    if res["decision"] == "buy":
                        if await asyncio.to_thread(trade.execute_buy, res, cfg):
                            bought += 1

                # AUTO-ACT: evaluate tokens our tracked whales just bought, as
                # candidates in their own right (not only if they also launched
                # fresh). Runs when the index was refreshed OR when streaming, so
                # whale conviction drives buys. Own cap so it always gets budget.
                whale_bought = 0
                if index_refreshed or stream_live:
                    wcap = cfg.get("max_whale_candidates_per_sweep", 6)
                    wtoks = await asyncio.to_thread(pipeline.whale_sourced_candidates, cfg,
                                cfg.get("whale_min_distinct_buyers", 1))
                    for tok in [t for t in wtoks if t.mint not in seen_mints][:wcap]:
                        res = await asyncio.to_thread(pipeline.evaluate_token, feed, tok, cfg)
                        if res["decision"] == "buy":
                            if await asyncio.to_thread(trade.execute_buy, res, cfg):
                                whale_bought += 1
                    if wtoks:
                        store.scribe("WhaleAct", "info",
                            f"evaluated {min(len(wtoks), wcap)} whale-bought tokens → {whale_bought} paper buys")
                bought += whale_bought
                _STATE["credit_used"] = _STATE.get("credit_used", 0) + (getattr(feed, "st_calls", 0) - calls_before)
                store.kv_set(credit_key, _STATE["credit_used"])   # persist across restarts
                _STATE["last_scout_result"] = {"fresh": len(fresh), "bought": bought,
                                               "credits_today": _STATE["credit_used"], "ts": now}
                _STATE["feed_error"] = feed.last_error
                if _STATE["credit_used"] >= budget:
                    store.scribe("Credit", "info",
                        f"daily credit budget ({budget}) reached — pausing sweeps until tomorrow (UTC)")
                # Monthly allowance exhausted: the Data API returns 403 and the
                # feed goes dark. Surface it loudly (once per hour) instead of
                # letting it masquerade as an RPC 429 in the log.
                if feed.last_error and ("insufficient credits" in feed.last_error.lower()
                                        or " 403" in feed.last_error):
                    if now - _STATE.get("last_credit_warn", 0) > 3600:
                        _STATE["last_credit_warn"] = now
                        store.scribe("Credit", "error",
                            "SolanaTracker monthly credits EXHAUSTED (403) — feed is "
                            "dark until the plan renews or credits are topped up")

            # STOP GUARD + TP LADDER + equity snapshot, every ~20s
            if now - _STATE["last_manage"] >= 20:
                _STATE["last_manage"] = now
                await asyncio.to_thread(trade.manage_positions, feed, cfg)
                await asyncio.to_thread(trade.snapshot_equity, cfg)

            _STATE["last_error"] = None
        except Exception as e:  # never let the loop die silently
            _STATE["last_error"] = f"{type(e).__name__}: {e}"
            store.scribe("Scheduler", "error", _STATE["last_error"])
        await asyncio.sleep(5)


def _sync_stream_wallets():
    """Push the current watch list into the stream so it joins a room per wallet."""
    if _STREAM is None:
        return
    with store.db() as conn:
        rows = conn.execute("SELECT address, kind FROM watch_wallets").fetchall()
    _STREAM.set_wallets([{"address": r["address"], "kind": r["kind"]} for r in rows])


@app.on_event("startup")
async def _startup():
    global _STREAM
    store.init()
    _STREAM = StreamFeed(store, scribe=store.scribe)
    asyncio.create_task(_STREAM.run_forever())
    asyncio.create_task(scheduler())


# ── auth ───────────────────────────────────────────────────────────────────
def require(request: Request):
    tok = request.cookies.get("ps_session")
    if not store.valid_session(tok):
        raise HTTPException(401, "login required")

@app.post("/api/login")
async def login(request: Request):
    body = await request.json()
    if body.get("password") != os.environ.get("APP_PASSWORD", "changeme"):
        raise HTTPException(401, "bad password")
    tok = store.new_session()
    r = JSONResponse({"ok": True})
    r.set_cookie("ps_session", tok, httponly=True, samesite="lax",
                 secure=os.environ.get("COOKIE_SECURE", "true") == "true")
    return r


# ── health (honest diagnostics) ────────────────────────────────────────────
@app.get("/healthz")
def healthz():
    cfg = store.get_settings()
    with store.db() as conn:
        snaps = conn.execute("SELECT COUNT(*) n FROM pnl_snapshots").fetchone()["n"]
        cands = conn.execute("SELECT COUNT(*) n FROM candidates").fetchone()["n"]
        open_n = conn.execute("SELECT COUNT(*) n FROM positions WHERE status='open'").fetchone()["n"]
        tokens = conn.execute("SELECT COUNT(*) n FROM tokens").fetchone()["n"]
        wallets = conn.execute("SELECT COUNT(*) n FROM watch_wallets").fetchone()["n"]
    now = time.time()
    return {
        "ok": True,
        "dry_run": cfg["dry_run"],
        "data_provider": "helius" + ("+solanatracker" if os.environ.get("SOLANATRACKER_API_KEY") else ""),
        "helius_key_set": bool(os.environ.get("HELIUS_API_KEY")),
        "solanatracker_key_set": bool(os.environ.get("SOLANATRACKER_API_KEY")),
        "scheduler_alive_secs_ago": round(now - _STATE["scheduler_alive"]) if _STATE["scheduler_alive"] else None,
        "last_scout_secs_ago": round(now - _STATE["last_scout"]) if _STATE["last_scout"] else None,
        "last_scout_result": _STATE["last_scout_result"],
        "feed_error": _STATE["feed_error"],
        "last_error": _STATE["last_error"],
        "counts": {"tokens_seen": tokens, "candidates": cands, "open_positions": open_n,
                   "snapshots": snaps, "watch_wallets": wallets},
        "equity": round(trade.current_equity(cfg), 2),
        "credits_used_today": _STATE.get("credit_used", 0),
        "daily_credit_budget": cfg.get("daily_credit_budget", 70),
        "effective_scout_interval_secs": _STATE.get("effective_interval"),
        "stream": _STREAM.status() if _STREAM else {"connected": False, "last_error": "not started"},
    }


# ── diagnostics: why are candidates scoring 0? (no auth; read-only counts) ──
@app.get("/api/diag")
def api_diag():
    cfg = store.get_settings()
    now = time.time()
    with store.db() as conn:
        wallets = conn.execute("SELECT COUNT(*) n FROM watch_wallets").fetchone()["n"]
        wkinds = {r["kind"]: r["n"] for r in conn.execute(
            "SELECT kind, COUNT(*) n FROM watch_wallets GROUP BY kind").fetchall()}
        idx_total = conn.execute("SELECT COUNT(*) n FROM whale_buys_index").fetchone()["n"]
        idx_fresh = conn.execute("SELECT COUNT(*) n FROM whale_buys_index WHERE ts>=?",
                                 (now - cfg.get("kol_window_secs", 3600),)).fetchone()["n"]
        # last 10 candidates with their full signal breakdown
        rows = conn.execute("""SELECT symbol, bounce, whale_buys, kol_buys, new_holders,
            buy_pressure, rug_pass, bundle_clusters, score, decision
            FROM candidates ORDER BY ts DESC LIMIT 10""").fetchall()
        # of candidates that PASSED the rug gate, what do their signals look like?
        passed = conn.execute("""SELECT COUNT(*) n,
            SUM(whale_buys) wb, SUM(kol_buys) kb, SUM(new_holders) nh,
            AVG(buy_pressure) bp, SUM(bounce) bo
            FROM candidates WHERE rug_pass=1""").fetchone()
    return {
        "watch_wallets": wallets, "wallet_kinds": wkinds,
        "whale_index_total_rows": idx_total,
        "whale_index_fresh_in_window": idx_fresh,
        "kol_window_secs": cfg.get("kol_window_secs"),
        "whale_index_refresh_secs": cfg.get("whale_index_refresh_secs"),
        "last_whale_index_secs_ago": round(now - _STATE.get("last_whale_index", 0)) if _STATE.get("last_whale_index") else "never run",
        "rug_passed_candidates": dict(passed) if passed else {},
        "wallet_probe": _probe_wallet_trades(),
        "last_10_candidates": [dict(r) for r in rows],
        "feed_error": _STATE.get("feed_error"),
        "credits_used_today": _STATE.get("credit_used", 0),
        "daily_credit_budget": cfg.get("daily_credit_budget"),
        "probe": _probe_data_api(),
    }


def _probe_wallet_trades():
    """Hit /wallet/{w}/trades for a real tracked wallet and report the RAW
    result, so we can tell apart: 429 (rate limit), 200-but-empty (wallets
    simply haven't bought in the window), or a shape mismatch. This is the
    exact call the whale-index refresh makes."""
    import os, requests
    key = (os.environ.get("SOLANATRACKER_API_KEY", "") or "").strip()
    with store.db() as conn:
        row = conn.execute("SELECT address FROM watch_wallets LIMIT 1").fetchone()
    if not row:
        return {"error": "no watch wallets"}
    w = row["address"]
    out = {"wallet": w[:8] + "…"}
    if not key:
        out["error"] = "no key"; return out
    try:
        r = requests.get(f"https://data.solanatracker.io/wallet/{w}/trades",
                         headers={"x-api-key": key}, timeout=12)
        out["status"] = r.status_code
        out["body_head"] = r.text[:220]
        if r.status_code < 400:
            j = r.json()
            trades = j.get("trades") if isinstance(j, dict) else (j if isinstance(j, list) else None)
            out["response_type"] = type(j).__name__
            out["top_keys"] = list(j.keys())[:10] if isinstance(j, dict) else None
            out["trade_count"] = len(trades) if isinstance(trades, list) else None
            if isinstance(trades, list) and trades:
                out["first_trade_keys"] = list(trades[0].keys())[:14]
    except Exception as e:
        out["error"] = f"{type(e).__name__}: {e}"
    return out


def _probe_data_api():
    """Live, on-demand probe of the SolanaTracker Data API so we can see the
    REAL response instead of the silently-swallowed None that triggers the
    Helius RPC fallback. Reports key presence (masked), HTTP status, type and
    size of the /tokens/latest response."""
    import os, requests
    key = (os.environ.get("SOLANATRACKER_API_KEY", "") or "").strip()
    masked = (key[:6] + "…" + key[-4:]) if len(key) > 12 else ("SET" if key else "EMPTY")
    out = {"key": masked, "key_len": len(key)}
    if not key:
        out["error"] = "SOLANATRACKER_API_KEY is empty in the environment"
        return out
    try:
        r = requests.get("https://data.solanatracker.io/tokens/latest",
                         headers={"x-api-key": key}, timeout=12)
        out["status"] = r.status_code
        out["body_head"] = r.text[:200]
        if r.status_code < 400:
            j = r.json()
            out["response_type"] = type(j).__name__
            out["count"] = len(j) if isinstance(j, (list, dict)) else None
            if isinstance(j, list) and j:
                out["first_item_keys"] = list(j[0].keys())[:12]
            elif isinstance(j, dict):
                out["dict_keys"] = list(j.keys())[:12]
    except Exception as e:
        out["error"] = f"{type(e).__name__}: {e}"
    return out


# ── data APIs for the dashboard ────────────────────────────────────────────
@app.get("/api/settings")
def api_settings(request: Request):
    require(request); return {"settings": store.get_settings()}

@app.post("/api/settings")
async def api_save_settings(request: Request):
    require(request); body = await request.json()
    store.save_settings(body.get("settings") or body); return {"ok": True}

@app.get("/api/candidates")
def api_candidates(request: Request, limit: int = 100):
    require(request)
    with store.db() as conn:
        rows = [dict(r) for r in conn.execute(
            "SELECT * FROM candidates ORDER BY id DESC LIMIT ?", (limit,)).fetchall()]
    return {"candidates": rows}

@app.get("/api/positions")
def api_positions(request: Request):
    require(request)
    with store.db() as conn:
        rows = [dict(r) for r in conn.execute(
            "SELECT * FROM positions ORDER BY id DESC LIMIT 300").fetchall()]
    return {"positions": rows}

@app.get("/api/scribe")
def api_scribe(request: Request, limit: int = 200):
    require(request); return {"scribe": store.recent_scribe(limit)}

@app.get("/api/performance")
def api_performance(request: Request):
    require(request)
    cfg = store.get_settings()
    with store.db() as conn:
        snaps = [dict(r) for r in conn.execute(
            "SELECT ts,equity,realized FROM pnl_snapshots ORDER BY ts ASC").fetchall()]
        closed_rows = [dict(r) for r in conn.execute(
            "SELECT pnl, close_reason FROM positions WHERE status='closed'").fetchall()]
        # A/B: closed P&L split by what triggered the buy and what signal led it
        ab_rows = [dict(r) for r in conn.execute(
            "SELECT pnl, trigger_source, signal_lead FROM positions WHERE status='closed'").fetchall()]
        open_n = conn.execute("SELECT COUNT(*) n FROM positions WHERE status='open'").fetchone()["n"]
        # candidate funnel (SCRIBE / candidates give the whole decision story)
        scouted = conn.execute("SELECT COUNT(DISTINCT mint) n FROM tokens").fetchone()["n"]
        evaluated = conn.execute("SELECT COUNT(*) n FROM candidates").fetchone()["n"]
        bought = conn.execute("SELECT COUNT(*) n FROM candidates WHERE decision='buy'").fetchone()["n"]
        rug_blocked = conn.execute("SELECT COUNT(*) n FROM candidates WHERE rug_pass=0").fetchone()["n"]
        bundle_blocked = conn.execute(
            "SELECT COUNT(*) n FROM candidates WHERE decision='skip' AND decision_reason LIKE '%BUNDLE%'").fetchone()["n"]

    pnls = [c["pnl"] or 0 for c in closed_rows]
    wins = [p for p in pnls if p > 0]
    losses = [p for p in pnls if p < 0]
    from collections import Counter
    reasons = Counter(c["close_reason"] or "?" for c in closed_rows)

    def _breakdown(rows, key):
        groups = {}
        for r in rows:
            g = r.get(key) or "unknown"
            groups.setdefault(g, []).append(r["pnl"] or 0)
        out = {}
        for g, ps in groups.items():
            w = [p for p in ps if p > 0]; l = [p for p in ps if p < 0]
            out[g] = {"n": len(ps), "wins": len(w), "losses": len(l),
                      "win_rate": round(len(w)/len(ps)*100, 1) if ps else None,
                      "net": round(sum(ps), 2),
                      "avg_win": round(sum(w)/len(w), 2) if w else 0.0,
                      "avg_loss": round(sum(l)/len(l), 2) if l else 0.0}
        return out

    return {
        "snapshots": snaps,
        "equity": round(trade.current_equity(cfg), 2),
        "starting_equity": cfg["starting_equity_usd"],
        "realized": round(sum(pnls), 2),
        "closed": len(pnls), "open": open_n,
        "wins": len(wins), "losses": len(losses),
        "win_rate": round(len(wins) / len(pnls) * 100, 1) if pnls else None,
        "avg_win": round(sum(wins) / len(wins), 2) if wins else 0.0,
        "avg_loss": round(sum(losses) / len(losses), 2) if losses else 0.0,
        "best": round(max(pnls), 2) if pnls else 0.0,
        "worst": round(min(pnls), 2) if pnls else 0.0,
        "close_reasons": dict(reasons),
        "funnel": {"scouted": scouted, "evaluated": evaluated, "bought": bought,
                   "rug_blocked": rug_blocked, "bundle_blocked": bundle_blocked},
        # A/B breakdowns: which trigger source and which signal lead actually wins
        "by_trigger_source": _breakdown(ab_rows, "trigger_source"),
        "by_signal_lead": _breakdown(ab_rows, "signal_lead"),
    }


# ── wallet management (the 210) ────────────────────────────────────────────
@app.post("/api/wallets/import")
async def api_import_wallets(request: Request):
    require(request); body = await request.json()
    rows = body.get("wallets", [])   # [{address,label,kind,source?}]
    # default source: 'phantom' when the caller says so, else 'manual'. Never
    # 'discover' from import, so auto-discovery's label-refresh leaves these be.
    default_source = body.get("source", "manual")
    with store.db() as conn:
        for w in rows:
            if not w.get("address"): continue
            conn.execute("""INSERT INTO watch_wallets (address,label,kind,source,added)
                VALUES (?,?,?,?,?)
                ON CONFLICT(address) DO UPDATE SET
                    label=excluded.label, kind=excluded.kind, source=excluded.source""",
                (w["address"].strip(), w.get("label",""), w.get("kind","whale"),
                 w.get("source", default_source), time.time()))
    return {"ok": True, "count": len(rows)}

@app.post("/api/wallets/discover")
async def api_discover(request: Request):
    require(request)
    cfg = store.get_settings()
    feed = get_feed(cfg)
    n = await asyncio.to_thread(pipeline.discover_wallets, feed, cfg)
    return {"ok": True, "discovered": n, "error": feed.last_error}

@app.get("/api/wallets")
def api_wallets(request: Request):
    require(request)
    with store.db() as conn:
        return {"wallets": [dict(r) for r in conn.execute("SELECT * FROM watch_wallets").fetchall()]}


_STATIC = os.path.join(os.path.dirname(__file__), "static")
@app.get("/")
def index():
    idx = os.path.join(_STATIC, "index.html")
    return FileResponse(idx) if os.path.exists(idx) else HTMLResponse("<h1>PumpScout</h1>")
if os.path.isdir(_STATIC):
    app.mount("/static", StaticFiles(directory=_STATIC), name="static")
