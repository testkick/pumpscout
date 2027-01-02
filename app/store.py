"""PumpScout store — SQLite on a Railway volume. Chassis reused from WhaleMirror
(WAL, settings kv, pnl snapshots, sessions auth, housekeeping) with a schema
shaped for Solana memecoin sniping: tokens seen, scored candidates, paper
positions with a TP ladder + trailing stop, and a decision log (Scribe)."""

from __future__ import annotations
import json, os, sqlite3, time, threading, secrets

DB_PATH = os.environ.get("DB_PATH", "/data/pumpscout.db")
_LOCAL = threading.local()

def db():
    conn = getattr(_LOCAL, "conn", None)
    if conn is None:
        conn = sqlite3.connect(DB_PATH, timeout=30)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")      # reader + writer concurrency
        conn.execute("PRAGMA busy_timeout=10000")     # 10s before 'database is locked'
        _LOCAL.conn = conn
    return conn

def init():
    with db() as conn:
        conn.executescript("""
        CREATE TABLE IF NOT EXISTS kv (k TEXT PRIMARY KEY, v TEXT);
        CREATE TABLE IF NOT EXISTS sessions (token TEXT PRIMARY KEY, created REAL);

        -- every new token PUMP SCOUT sees (dedup by mint)
        CREATE TABLE IF NOT EXISTS tokens (
            mint TEXT PRIMARY KEY,
            symbol TEXT, name TEXT,
            first_seen REAL, launch_ts REAL,
            pool TEXT,                 -- pump.fun | raydium | ...
            dev_wallet TEXT,
            raw TEXT                   -- JSON blob of the launch event
        );

        -- a scored candidate: one row per (mint, time the pipeline scored it)
        CREATE TABLE IF NOT EXISTS candidates (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            ts REAL, mint TEXT, symbol TEXT,
            age_secs REAL, price REAL, mcap REAL, liquidity REAL,
            -- per-module signals (NULL = module didn't run / no data)
            bounce INTEGER, whale_buys INTEGER, kol_buys INTEGER,
            new_holders INTEGER, buy_pressure REAL,
            rug_pass INTEGER, rug_reason TEXT,
            bundle_clusters INTEGER,
            score REAL, decision TEXT, decision_reason TEXT
        );

        -- paper positions with TP ladder + trailing stop
        CREATE TABLE IF NOT EXISTS positions (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            ts REAL, mint TEXT, symbol TEXT,
            mode TEXT,                 -- dry_run | live
            entry_price REAL, usd REAL, tokens REAL,
            equity_frac REAL,          -- SIZER: fraction of equity at entry
            peak_price REAL,           -- for the 25% trailing stop
            tp1_done INTEGER DEFAULT 0, tp2_done INTEGER DEFAULT 0,
            realized_usd REAL DEFAULT 0,
            last_price REAL, pnl REAL,
            status TEXT,               -- open | closed
            close_reason TEXT, closed_ts REAL,
            trigger_source TEXT,       -- whale | scout (what surfaced the token)
            signal_lead TEXT,          -- whale | holder | bounce | mixed (what carried the score)
            entry_signals TEXT         -- JSON snapshot of the signal breakdown at entry
        );

        -- SCRIBE: every decision, verbatim, append-only
        CREATE TABLE IF NOT EXISTS scribe (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            ts REAL, module TEXT, mint TEXT, symbol TEXT,
            level TEXT,                -- info | act | skip | error
            message TEXT, data TEXT
        );

        -- equity curve snapshots for the dashboard
        CREATE TABLE IF NOT EXISTS pnl_snapshots (
            ts REAL, mode TEXT, equity REAL, realized REAL, unrealized REAL, open_n INTEGER
        );

        -- whale / fund / smart / KOL wallets we watch (the 210)
        CREATE TABLE IF NOT EXISTS watch_wallets (
            address TEXT PRIMARY KEY,
            label TEXT, kind TEXT,     -- whale | fund | smart | kol
            source TEXT,               -- discover | phantom | manual
            added REAL
        );
        CREATE INDEX IF NOT EXISTS idx_cand_mint ON candidates(mint);
        CREATE INDEX IF NOT EXISTS idx_cand_ts ON candidates(ts);
        CREATE INDEX IF NOT EXISTS idx_pos_status ON positions(status);
        CREATE INDEX IF NOT EXISTS idx_scribe_ts ON scribe(ts);

        -- WHALE-BUY INDEX: which mints the watched wallets bought recently.
        -- Refreshed in bulk every whale_index_refresh_secs so candidate scoring
        -- needs ZERO per-token wallet calls (critical for the Free credit tier).
        CREATE TABLE IF NOT EXISTS whale_buys_index (
            mint TEXT, wallet TEXT, kind TEXT, usd REAL, ts REAL,
            PRIMARY KEY (mint, wallet)
        );
        CREATE INDEX IF NOT EXISTS idx_wbi_mint ON whale_buys_index(mint);
        CREATE INDEX IF NOT EXISTS idx_wbi_ts ON whale_buys_index(ts);
        """)
    # Schema migration: add watch_wallets.source to pre-existing DBs.
    with db() as conn:
        cols = {r["name"] for r in conn.execute("PRAGMA table_info(watch_wallets)").fetchall()}
        if "source" not in cols:
            conn.execute("ALTER TABLE watch_wallets ADD COLUMN source TEXT")
            # backfill: anything already there was discovered or hand-added
            conn.execute("UPDATE watch_wallets SET source='discover' WHERE source IS NULL AND kind='smart'")
            conn.execute("UPDATE watch_wallets SET source='manual' WHERE source IS NULL")

    # Schema migration: add position trigger-source tagging (A/B the signals).
    with db() as conn:
        pcols = {r["name"] for r in conn.execute("PRAGMA table_info(positions)").fetchall()}
        for col in ("trigger_source", "signal_lead", "entry_signals"):
            if col not in pcols:
                conn.execute(f"ALTER TABLE positions ADD COLUMN {col} TEXT")
        # Backfill existing positions as 'unknown' so old trades don't skew the
        # per-source stats with a wrong label.
        conn.execute("UPDATE positions SET trigger_source='unknown' WHERE trigger_source IS NULL")
        conn.execute("UPDATE positions SET signal_lead='unknown' WHERE signal_lead IS NULL")

    # Settings migration. Lifts an existing DB onto the current plan's tuning.
    # Each rule only fires if the stored value is a KNOWN prior default, so a
    # value the user tuned by hand is left alone. Rules are cumulative across
    # plan changes (Free → 200K stream-assumed → Advanced REST-primary).
    MIGRATE = {
        # key: (set of old defaults to replace) -> new default
        "daily_credit_budget": ({70, 5000, 5500}, DEFAULT_SETTINGS["daily_credit_budget"]),
        "scout_interval_secs": ({900}, DEFAULT_SETTINGS["scout_interval_secs"]),
        "max_candidates_per_sweep": ({8}, DEFAULT_SETTINGS["max_candidates_per_sweep"]),
        "whale_index_refresh_secs": ({600, 1800}, DEFAULT_SETTINGS["whale_index_refresh_secs"]),
        "credit_saver": ({True}, DEFAULT_SETTINGS["credit_saver"]),
        "min_score": ({4.0}, DEFAULT_SETTINGS["min_score"]),
        "watch_wallet_target": ({60, 210}, DEFAULT_SETTINGS["watch_wallet_target"]),
    }
    with db() as conn:
        row = conn.execute("SELECT v FROM kv WHERE k='settings'").fetchone()
    if row:
        try:
            s = json.loads(row["v"]); changed = False
            for k, (olds, new) in MIGRATE.items():
                if s.get(k) in olds and s.get(k) != new:
                    s[k] = new; changed = True
            for k in ("stream_scout_interval_secs", "kol_window_secs"):
                if k not in s:
                    s[k] = DEFAULT_SETTINGS[k]; changed = True
            if changed:
                with db() as conn:
                    conn.execute("UPDATE kv SET v=? WHERE k='settings'", (json.dumps(s),))
        except Exception:
            pass

# ── settings ──────────────────────────────────────────────────────────────
DEFAULT_SETTINGS = {
    "dry_run": True,                   # paper by default — turn off only when you mean it
    # REST-primary (Advanced plan, 200K req/mo ≈ 6.6K/day; Datastream needs Premium).
    # Budget per day: discovery 1 call/sweep + enrichment ~4 calls × candidates.
    # At 45s discovery = ~1,920 calls/day; whale-index ~60/refresh × 24 = ~1,440;
    # enrichment the rest. 5,500 cap keeps a safe margin under 6,600.
    "scout_interval_secs": 45,         # REST discovery poll (primary path on Advanced)
    "stream_scout_interval_secs": 20,  # used only if Datastream is live (Premium+)
    "max_candidates_per_sweep": 6,     # cap enrichment calls per sweep (~4 calls each)
    # AUTO-ACT on whales: tokens our tracked wallets bought become candidates in
    # their own right. Own cap + a conviction floor (how many distinct whales
    # must have bought it before we even look).
    "max_whale_candidates_per_sweep": 6,
    "whale_min_distinct_buyers": 1,
    # Whale-index on REST is the budget-heavy part (1 call/wallet/refresh).
    # FRESHNESS profile for sniping: 60 wallets refreshed every 30 min =
    # ~2,880/day, which fits the budget AND keeps whale buys current (a buy
    # you hear about 2h late is useless for a 30-min memecoin). Freshness beats
    # breadth on REST; the real breadth+freshness combo needs Datastream.
    # Whale-index is the heavy cost: 1 call/wallet/refresh. At 115 wallets,
    # every 30min = 5,520/day — over budget before scout+enrichment, so it
    # front-loaded and the hard-stop paused sweeps by midday. Every 60min =
    # 2,760/day, which (with scout ~1,920 + enrichment) fits 6,200/day and
    # runs ALL day. The scoring window is a full hour, so a 60-min refresh
    # keeps whale buys fresh enough.
    "whale_index_refresh_secs": 3600,  # refresh every 60 min (budget-smoothed)
    "kol_window_secs": 3600,           # score on whale/KOL buys in the last hour
    "credit_saver": False,             # Advanced: enrichment affordable; keep bundle_hunter on
    # Base load (discovery ~1,920 + whale-index ~2,880 = ~4,800/day) leaves the
    # rest for enrichment. 6,200 stays under the ~6,600/day plan ceiling.
    "daily_credit_budget": 6200,       # hard stop under the ~6.6K/day Advanced ceiling
    "starting_equity_usd": 1000.0,     # paper bankroll
    # SIZER
    "equity_frac_per_trade": 0.015,    # 1.5% of equity per trade (your "1-2%")
    "max_concurrent_positions": 8,
    # SCORE GATE — how many signals a candidate needs to get bought. On REST the
    # whale signal is necessarily thinner (polled, not streamed), so 3.0 lets
    # holder-flow + bounce + a whale or two carry a buy; raise it if too loose.
    "min_score": 3.0,
    # RUG GATE
    "require_rug_pass": True,
    # BUNDLE HUNTER
    "max_bundle_clusters": 3,          # skip if more bundled clusters than this
    # TP LADDER
    "tp1_mult": 2.0, "tp1_sell_frac": 0.5,   # sell 50% at 2x
    "tp2_mult": 3.0, "tp2_sell_frac": 0.5,   # sell 50% of remainder at 3x
    # STOP GUARD
    "hard_stop_pct": 0.12,             # -12% hard stop from entry
    "trail_pct": 0.25,                 # 25% trailing stop from peak
    # data provider (bound once you name your key)
    "data_provider": "unset",          # helius | birdeye | moralis | unset
    # WALLET DISCOVERY (auto-populate the watch list from SolanaTracker)
    "watch_wallet_target": 60,   # freshness profile: 60 wallets @ 30-min refresh fits budget
    "discover_min_win_rate": 0.55,
    "discover_min_trades": 20,
    "discover_days": 30,
    "discover_refresh_secs": 604800,   # re-discover weekly, not daily (Free tier)
}

def get_settings() -> dict:
    with db() as conn:
        row = conn.execute("SELECT v FROM kv WHERE k='settings'").fetchone()
    s = dict(DEFAULT_SETTINGS)
    if row:
        try: s.update(json.loads(row["v"]))
        except Exception: pass
    return s

def save_settings(patch: dict):
    s = get_settings(); s.update(patch or {})
    with db() as conn:
        conn.execute("INSERT INTO kv (k,v) VALUES ('settings',?) "
                     "ON CONFLICT(k) DO UPDATE SET v=excluded.v", (json.dumps(s),))

# ── scribe (the logger every module writes to) ────────────────────────────
def scribe(module: str, level: str, message: str, mint: str = "", symbol: str = "", data: dict | None = None):
    with db() as conn:
        conn.execute("INSERT INTO scribe (ts,module,mint,symbol,level,message,data) "
                     "VALUES (?,?,?,?,?,?,?)",
                     (time.time(), module, mint, symbol, level, message,
                      json.dumps(data) if data else None))

def recent_scribe(limit: int = 200) -> list[dict]:
    with db() as conn:
        return [dict(r) for r in conn.execute(
            "SELECT * FROM scribe ORDER BY id DESC LIMIT ?", (limit,)).fetchall()]

# ── kv helpers (persist small state across restarts, e.g. daily credit spend) ─
def kv_get(key: str, default=None):
    with db() as conn:
        row = conn.execute("SELECT v FROM kv WHERE k=?", (key,)).fetchone()
    if not row:
        return default
    try:
        return json.loads(row["v"])
    except Exception:
        return default

def kv_set(key: str, value):
    with db() as conn:
        conn.execute("INSERT OR REPLACE INTO kv (k,v) VALUES (?,?)",
                     (key, json.dumps(value)))

# ── auth (reused pattern) ─────────────────────────────────────────────────
def new_session() -> str:
    tok = secrets.token_urlsafe(32)
    with db() as conn:
        conn.execute("INSERT INTO sessions (token,created) VALUES (?,?)", (tok, time.time()))
    return tok

def valid_session(tok: str) -> bool:
    if not tok: return False
    with db() as conn:
        return conn.execute("SELECT 1 FROM sessions WHERE token=?", (tok,)).fetchone() is not None
