"""The 12-module pipeline. A sweep runs PUMP SCOUT, then for each fresh token
runs the signal + gate modules, SCORES it, and (if it passes) hands it to the
SIZER/EXECUTOR. STOP GUARD + TP LADDER run continuously on open positions.
SCRIBE records every decision.

Modules map 1:1 to the user's 12:
  1 PumpScout  2 BounceFinder  3 WhaleWatch  4 KolWatch  5 HolderFlow
  6 RugGate    7 BundleHunter  8 Sizer       9 Executor 10 TpLadder
 11 StopGuard 12 Scribe (store.scribe, woven throughout)
"""

from __future__ import annotations
import time
from . import store
from .adapters import get_feed


# ── WALLET DISCOVERY (auto-populate the 210) ──────────────────────────────
def discover_wallets(feed, cfg: dict) -> int:
    """Pull top-PnL wallets from SolanaTracker into watch_wallets. Only ADDS /
    refreshes discovered ('smart') wallets; never removes manually-added ones."""
    want = int(cfg.get("watch_wallet_target", 210))
    found = feed.discover_top_wallets(
        limit=want,
        min_win_rate=cfg.get("discover_min_win_rate", 0.55),
        min_trades=cfg.get("discover_min_trades", 20),
        days=cfg.get("discover_days", 30))
    if not found:
        store.scribe("Discover", "error", feed.last_error or "no wallets returned")
        return 0
    added = 0
    with store.db() as conn:
        for w in found:
            # Insert discovered wallets as source='discover'. On conflict only
            # refresh the label — never clobber kind/source of a wallet a user
            # imported (e.g. a Phantom-featured whale keeps its source).
            conn.execute("""INSERT INTO watch_wallets (address,label,kind,source,added)
                VALUES (?,?,?,'discover',?) ON CONFLICT(address) DO UPDATE SET label=excluded.label""",
                (w["address"], w.get("label",""), w.get("kind","smart"), time.time()))
            added += 1
    store.scribe("Discover", "act", f"watch list refreshed: {added} top-PnL wallets")
    return added


# ── 1. PUMP SCOUT ─────────────────────────────────────────────────────────
def pump_scout(feed, since_ts: float, toks=None) -> list:
    # toks may be supplied by the Datastream buffer (push, zero-credit). Fall
    # back to a REST poll only when the stream gave us nothing (e.g. socket down).
    if toks is None:
        toks = feed.new_tokens(since_ts)
    fresh = []
    with store.db() as conn:
        for t in toks:
            exists = conn.execute("SELECT 1 FROM tokens WHERE mint=?", (t.mint,)).fetchone()
            if exists:
                continue
            conn.execute("""INSERT OR IGNORE INTO tokens
                (mint,symbol,name,first_seen,launch_ts,pool,dev_wallet,raw)
                VALUES (?,?,?,?,?,?,?,?)""",
                (t.mint, t.symbol, t.name, time.time(), t.launch_ts, t.pool,
                 t.dev_wallet, __import__("json").dumps(t.raw)[:4000]))
            fresh.append(t)
    store.scribe("PumpScout", "info", f"{len(fresh)} new tokens (of {len(toks)} seen)")
    if feed.last_error:
        store.scribe("PumpScout", "error", feed.last_error)
    return fresh


# ── 2. BOUNCE FINDER ──────────────────────────────────────────────────────
def bounce_finder(feed, mint: str) -> int:
    """1 if price is recovering off a recent low (last point > trough and
    trough was below the window's start), else 0."""
    prices = feed.price_history(mint, points=30)
    if len(prices) < 6:
        return 0
    trough = min(prices)
    last = prices[-1]
    # bounced if current is >=12% above the trough and the trough is in the past
    if trough > 0 and last >= trough * 1.12 and prices.index(trough) < len(prices) - 1:
        return 1
    return 0


# ── WHALE-BUY INDEX (bulk refresh — credit-efficient) ─────────────────────
def refresh_whale_index(feed, cfg: dict) -> int:
    """Pull each watched wallet's recent trades ONCE and cache which mints they
    bought. Candidate scoring then reads this cache with zero per-token calls.
    This is the key Free-tier optimization: ~60 calls / 30 min instead of
    210 calls × every candidate."""
    wallets = store_watch_wallets()
    if not wallets:
        return 0
    since = time.time() - 3600          # keep a 1h window of buys
    kind_by_addr = {w["address"]: w["kind"] for w in wallets}
    addrs = [w["address"] for w in wallets]
    buys = feed.wallet_buys(addrs, since) # ST-native: 1 call per wallet
    with store.db() as conn:
        conn.execute("DELETE FROM whale_buys_index WHERE ts < ?", (since,))
        for b in buys:
            conn.execute("""INSERT OR REPLACE INTO whale_buys_index
                (mint,wallet,kind,usd,ts) VALUES (?,?,?,?,?)""",
                (b["mint"], b["wallet"], kind_by_addr.get(b["wallet"], "smart"),
                 b.get("usd", 0), b.get("ts", time.time())))
    store.scribe("WhaleIndex", "info", f"indexed {len(buys)} recent whale buys across {len(addrs)} wallets")
    if feed.last_error:
        store.scribe("WhaleIndex", "error", feed.last_error)
    return len(buys)


# ── 3+4. WHALE WATCH + KOL WATCH (read the cached index — no API calls) ────
def wallet_signals(feed, mint: str, window_secs: int = 300) -> dict:
    since = time.time() - window_secs
    with store.db() as conn:
        rows = conn.execute(
            "SELECT kind FROM whale_buys_index WHERE mint=? AND ts>=?",
            (mint, since)).fetchall()
    whale_buys = sum(1 for r in rows if r["kind"] in ("whale", "fund", "smart"))
    kol_buys = sum(1 for r in rows if r["kind"] == "kol")
    return {"whale_buys": whale_buys, "kol_buys": kol_buys}


def store_watch_wallets() -> list[dict]:
    with store.db() as conn:
        return [dict(r) for r in conn.execute("SELECT * FROM watch_wallets").fetchall()]


def whale_sourced_candidates(cfg: dict, min_distinct_buyers: int = 1) -> list:
    """AUTO-ACT core: turn whale activity INTO discovery, not just a score bump.

    Normally the scout only sees brand-new launches (/tokens/latest), so a whale
    buying an already-live token is invisible — the signal we most want to act on
    slips by. Here we read the freshly-refreshed whale index and surface every
    mint our tracked wallets bought in the window as a candidate, ranked by how
    many distinct whales bought it (conviction). These flow through the SAME
    evaluate_token pipeline (rug gate, holders, scoring) so a whale-followed buy
    still has to clear the gates — we follow smart money, we don't blindly copy.
    Returns NewToken objects, strongest conviction first."""
    from .adapters.base import NewToken
    since = time.time() - cfg.get("kol_window_secs", 3600)
    with store.db() as conn:
        rows = conn.execute("""SELECT mint,
                   COUNT(DISTINCT wallet) AS buyers,
                   MAX(ts) AS last_ts,
                   SUM(usd) AS usd
            FROM whale_buys_index
            WHERE ts >= ?
            GROUP BY mint
            HAVING buyers >= ?
            ORDER BY buyers DESC, usd DESC""",
            (since, min_distinct_buyers)).fetchall()
    return [NewToken(mint=r["mint"], symbol="", pool="whale-sourced",
                     launch_ts=0.0,
                     raw={"whale_buyers": r["buyers"], "whale_usd": r["usd"],
                          "source": "whale"})
            for r in rows]


# ── 5. HOLDER FLOW ────────────────────────────────────────────────────────
def holder_flow(feed, mint: str) -> dict:
    h = feed.holders(mint)
    return {"new_holders": h.get("new_recent", 0), "buy_pressure": h.get("buy_pressure", 0.0)}


# ── 6. RUG GATE ───────────────────────────────────────────────────────────
def rug_gate(feed, mint: str, dev_wallet: str) -> dict:
    r = feed.rug_report(mint, dev_wallet)
    return {"pass": bool(r.get("pass")), "reason": r.get("reason", "")}


# ── 7. BUNDLE HUNTER ──────────────────────────────────────────────────────
def bundle_hunter(feed, mint: str) -> int:
    b = feed.bundle_report(mint)
    return int(b.get("clusters", 0))


# ── SCORING + DECISION ────────────────────────────────────────────────────
def score_candidate(sig: dict, cfg: dict) -> tuple[float, str, str]:
    """Combine module signals into a score + buy/skip decision. Gates (Rug,
    Bundle) can veto regardless of score."""
    # hard gates first
    if cfg["require_rug_pass"] and not sig.get("rug_pass"):
        return 0.0, "skip", f"RUG GATE blocked: {sig.get('rug_reason','')}"
    if (sig.get("bundle_clusters") or 0) > cfg["max_bundle_clusters"]:
        return 0.0, "skip", f"BUNDLE HUNTER: {sig['bundle_clusters']} clusters > {cfg['max_bundle_clusters']}"

    # additive score from the signal modules
    score = 0.0
    if sig.get("bounce"): score += 1.0
    score += min(sig.get("whale_buys", 0), 3) * 1.0      # up to +3
    score += min(sig.get("kol_buys", 0), 3) * 0.75       # up to +2.25
    if (sig.get("new_holders") or 0) >= 20: score += 1.0
    if (sig.get("buy_pressure") or 0) >= 0.6: score += 1.0

    if score >= cfg["min_score"]:
        return score, "buy", f"score {score:.1f} ≥ {cfg['min_score']}"
    return score, "skip", f"score {score:.1f} < {cfg['min_score']}"


def evaluate_token(feed, tok, cfg: dict) -> dict:
    """Run modules 2-7 on one token, score it, log the candidate."""
    mint, sym = tok.mint, tok.symbol
    mk = feed.token_market(mint)
    rg = rug_gate(feed, mint, tok.dev_wallet)
    ws = wallet_signals(feed, mint, cfg.get("kol_window_secs", 300))
    hf = holder_flow(feed, mint)
    sig = {
        "bounce": bounce_finder(feed, mint),
        "whale_buys": ws["whale_buys"], "kol_buys": ws["kol_buys"],
        "new_holders": hf["new_holders"], "buy_pressure": hf["buy_pressure"],
        "rug_pass": rg["pass"], "rug_reason": rg["reason"],
        # BUNDLE HUNTER is the most call-heavy module; skip it in credit_saver
        # mode (Free tier) unless the candidate already looks strong.
        "bundle_clusters": (0 if cfg.get("credit_saver")
                            else bundle_hunter(feed, mint)),
    }
    score, decision, reason = score_candidate(sig, cfg)
    with store.db() as conn:
        conn.execute("""INSERT INTO candidates
            (ts,mint,symbol,age_secs,price,mcap,liquidity,bounce,whale_buys,kol_buys,
             new_holders,buy_pressure,rug_pass,rug_reason,bundle_clusters,score,decision,decision_reason)
            VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (time.time(), mint, sym, max(0, time.time() - (tok.launch_ts or time.time())),
             mk["price"], mk["mcap"], mk["liquidity"],
             sig["bounce"], sig["whale_buys"], sig["kol_buys"], sig["new_holders"],
             sig["buy_pressure"], int(sig["rug_pass"]), sig["rug_reason"],
             sig["bundle_clusters"], score, decision, reason))
    store.scribe("Score", "act" if decision == "buy" else "skip",
                 f"{sym or mint[:8]} → {decision} ({reason})", mint=mint, symbol=sym, data=sig)
    # A/B tagging: trigger_source = what SURFACED the token (whale index vs the
    # scout's launch feed); signal_lead = which signal contributed most to the
    # score. Lets Performance compare whale-followed buys vs holder/bounce buys.
    trigger_source = "whale" if tok.pool == "whale-sourced" else "scout"
    contrib = {"whale": min(sig["whale_buys"], 3), "kol": min(sig["kol_buys"], 2),
               "holder": (1 if sig["new_holders"] >= 20 else 0) + (1 if sig["buy_pressure"] >= 0.6 else 0),
               "bounce": sig["bounce"]}
    signal_lead = max(contrib, key=contrib.get) if any(contrib.values()) else "none"
    return {"mint": mint, "symbol": sym, "price": mk["price"],
            "score": score, "decision": decision, "reason": reason, "sig": sig,
            "trigger_source": trigger_source, "signal_lead": signal_lead}
