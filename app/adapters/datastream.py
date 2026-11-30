"""SolanaTracker Datastream — the real-time PUSH feed (the Free/credit unlock).

Polling the Data API for new launches costs a credit per call and can't keep up
with pump.fun. Datastream instead PUSHES launches, graduations and trades over a
single WebSocket that does NOT bill per message — so discovery becomes
effectively free and PumpScout can act in near real time.

Protocol (per docs.solanatracker.io):
  - connect: wss://datastream.solanatracker.io/{DATA_API_KEY}
  - subscribe: send {"type":"join","room":"<room>"}; server acks {"type":"joined"}
  - data:      {"type":"message","room":"<room>","data":{...}}
  - keepalive: server sends {"type":"ping"}; client replies {"type":"pong"}
Rooms used here:
  - "latest"               every new token/pool created
  - "graduated"            tokens that just moved to a DEX (post-bonding)
  - "wallet:{addr}"        a watched wallet's transactions (whale/KOL buys)

This object is a SINK + BUFFER, not a request/response Feed. The scheduler runs
run_forever() as its own task; pump_scout drains drain_new_tokens(); whale buys
are written straight into whale_buys_index as they arrive. Per-candidate DEPTH
(holders, rug, bundle, chart) still comes from the Data API via HeliusFeed —
that's the hybrid: stream for discovery, REST for enrichment on survivors only.

Honest-error discipline (the WhaleMirror lesson): connection state and the last
error are always surfaced on the object; a drop reconnects with backoff and is
logged, never silently swallowed.
"""

from __future__ import annotations
import asyncio, json, os, time, collections
from .base import NewToken

try:
    import websockets
except Exception:  # pragma: no cover - import guard
    websockets = None

WSS_BASE = "wss://datastream.solanatracker.io"
NATIVE_MINTS = {
    "So11111111111111111111111111111111111111112",  # wSOL — ignore as a "buy"
    "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v",  # USDC
    "Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB",  # USDT
}


def _st_key() -> str:
    """Datastream uses the SAME Data API key as REST (NOT the RPC/velvet-salmon
    key, NOT the wss://… URL the user pasted). Accept a bare key or a pasted
    wss URL and extract just the key segment."""
    raw = (os.environ.get("SOLANATRACKER_API_KEY", "") or "").strip()
    if raw.startswith("wss://") or raw.startswith("ws://"):
        # wss://datastream.solanatracker.io/<key>
        return raw.rstrip("/").rsplit("/", 1)[-1].strip()
    return raw


class StreamFeed:
    """Background WebSocket client. Thread-safe-ish for the single-writer
    scheduler model: the listener coroutine mutates the buffers, the scheduler
    thread drains them under a lock."""
    name = "datastream"

    def __init__(self, store, scribe=None):
        self._store = store
        self._scribe = scribe or (lambda *a, **k: None)
        self._buf = collections.deque(maxlen=2000)   # pending NewToken, FIFO
        self._seen = collections.OrderedDict()        # mint -> ts (dedup, bounded)
        self._lock = __import__("threading").Lock()
        self._wallets: set[str] = set()
        self._wallet_kind: dict[str, str] = {}
        self._desired_rooms = {"latest", "graduated"}
        self._joined: set[str] = set()
        self._ws = None
        self._stop = False
        # public state the dashboard/healthz reads
        self.connected = False
        self.last_error: str | None = None
        self.last_msg_ts = 0.0
        self.tokens_seen = 0
        self.buys_indexed = 0
        self.reconnects = 0
        self.available = True   # False once we learn Datastream isn't on this plan

    # ── wallet set: scheduler pushes the watch list in; we join a room each ──
    def set_wallets(self, wallets: list[dict]):
        """wallets: [{address, kind}]. Updates desired rooms; the listener loop
        joins/leaves on its next pass."""
        with self._lock:
            self._wallets = {w["address"] for w in wallets if w.get("address")}
            self._wallet_kind = {w["address"]: w.get("kind", "smart") for w in wallets}

    def _wallet_rooms(self) -> set[str]:
        return {f"wallet:{a}" for a in self._wallets}

    # ── scheduler drains these ──────────────────────────────────────────────
    def drain_new_tokens(self, limit: int = 200) -> list[NewToken]:
        out = []
        with self._lock:
            while self._buf and len(out) < limit:
                out.append(self._buf.popleft())
        return out

    def status(self) -> dict:
        return {
            "available": self.available,
            "mode": "stream" if self.connected else ("rest-only" if not self.available else "connecting"),
            "connected": self.connected,
            "last_msg_secs_ago": round(time.time() - self.last_msg_ts) if self.last_msg_ts else None,
            "tokens_seen": self.tokens_seen,
            "buys_indexed": self.buys_indexed,
            "reconnects": self.reconnects,
            "rooms": len(self._joined),
            "last_error": self.last_error,
        }

    # ── the listener ─────────────────────────────────────────────────────────
    async def run_forever(self):
        if websockets is None:
            self.last_error = "websockets library not installed"
            self._scribe("Datastream", "error", self.last_error)
            return
        backoff = 1.0
        while not self._stop:
            key = _st_key()
            if not key:
                self.last_error = "no SOLANATRACKER_API_KEY (Data API key needed for Datastream)"
                self.connected = False
                await asyncio.sleep(15)
                continue
            url = f"{WSS_BASE}/{key}"
            msgs_this_conn = 0
            conn_opened = time.time()
            try:
                async with websockets.connect(url, ping_interval=None,
                                               max_size=2**20) as ws:
                    self._ws = ws
                    self.connected = True
                    self.last_error = None
                    self._joined.clear()
                    await self._sync_rooms(ws)
                    self._scribe("Datastream", "info",
                                 f"connected — joined {len(self._joined)} rooms")
                    backoff = 1.0
                    async for raw in ws:
                        msgs_this_conn += 1
                        await self._handle(ws, raw)
                        # keep wallet rooms in sync as the watch list grows
                        await self._sync_rooms(ws)
            except Exception as e:
                self.connected = False
                self.last_error = f"{type(e).__name__}: {e}"
                # A rejected handshake (401/403/426/1008) means Datastream isn't
                # on this plan (it starts at Premium) OR the key is wrong. Either
                # way, reconnecting won't help — go dormant and stop spamming the
                # log. The app runs REST-only; this flips on if the plan changes.
                if self._is_plan_gate(e):
                    self.available = False
                    self.last_error = ("Datastream not available on this plan "
                                       "(needs Premium+) — running REST-only")
                    self._scribe("Datastream", "info", self.last_error)
                    return
                # Entitlement gate without an HTTP error: the socket opens, then
                # the server closes it cleanly (1000) within seconds having sent
                # NO data. On Advanced, Datastream is Premium+ — that's this
                # pattern. Treat a short, data-free connection as "not entitled"
                # and go dormant instead of reconnecting every 30s forever.
                if msgs_this_conn == 0 and (time.time() - conn_opened) < 10:
                    self._empty_closes = getattr(self, "_empty_closes", 0) + 1
                    if self._empty_closes >= 2:
                        self.available = False
                        self.last_error = ("Datastream connects then closes with no "
                                           "data (needs Premium+) — running REST-only")
                        self._scribe("Datastream", "info", self.last_error)
                        return
                    return
                self.reconnects += 1
                self._scribe("Datastream", "error",
                             f"disconnected ({self.last_error}) — reconnect in {backoff:.0f}s")
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 30.0)
        self.connected = False

    @staticmethod
    def _is_plan_gate(e: Exception) -> bool:
        """True if the handshake was rejected for auth/plan reasons (not a
        transient network blip we should retry)."""
        status = getattr(e, "status_code", None) or getattr(e, "status", None)
        if status is None:
            resp = getattr(e, "response", None)
            status = getattr(resp, "status_code", None)
        if status in (401, 403, 426, 1008):
            return True
        s = str(e).lower()
        return any(k in s for k in ("401", "403", "426", "unauthorized",
                                    "forbidden", "invalid api", "upgrade required",
                                    "payment required", "not allowed"))

    async def _sync_rooms(self, ws):
        want = self._desired_rooms | self._wallet_rooms()
        for room in want - self._joined:
            await ws.send(json.dumps({"type": "join", "room": room}))
            self._joined.add(room)
        for room in self._joined - want:
            try:
                await ws.send(json.dumps({"type": "leave", "room": room}))
            except Exception:
                pass
            self._joined.discard(room)

    async def _handle(self, ws, raw):
        self.last_msg_ts = time.time()
        try:
            msg = json.loads(raw)
        except Exception:
            return
        mtype = msg.get("type")
        if mtype == "ping":
            try:
                await ws.send(json.dumps({"type": "pong"}))
            except Exception:
                pass
            return
        if mtype == "joined" or mtype == "error":
            if mtype == "error":
                self.last_error = str(msg.get("message") or msg)
                self._scribe("Datastream", "error", self.last_error)
            return
        if mtype != "message":
            return
        room = msg.get("room", "")
        data = msg.get("data") or {}
        if room in ("latest", "graduated"):
            self._on_new_token(data, room)
        elif room.startswith("wallet:"):
            self._on_wallet_tx(data, room)

    # ── new launch/graduation → buffer a NewToken ────────────────────────────
    def _on_new_token(self, data: dict, room: str):
        token = data.get("token") or {}
        pools = data.get("pools") or []
        mint = token.get("mint") or token.get("address") or ""
        if not mint:
            return
        with self._lock:
            if mint in self._seen:
                return
            self._seen[mint] = time.time()
            while len(self._seen) > 5000:
                self._seen.popitem(last=False)
        p0 = pools[0] if pools else {}
        dev = p0.get("deployer") or p0.get("creator") or (token.get("creation") or {}).get("creator") or ""
        market = (p0.get("market") or p0.get("dex") or ("raydium" if room == "graduated" else "pump.fun"))
        nt = NewToken(
            mint=mint,
            symbol=token.get("symbol", ""),
            name=token.get("name", ""),
            pool=str(market),
            dev_wallet=dev,
            launch_ts=float((token.get("createdOn") or p0.get("createdAt") or time.time() * 1000)) / 1000.0
                      if (token.get("createdOn") or p0.get("createdAt")) else time.time(),
            raw={"room": room, "liq": (p0.get("liquidity") or {}).get("usd"),
                 "mcap": (p0.get("marketCap") or {}).get("usd")},
        )
        with self._lock:
            self._buf.append(nt)
            self.tokens_seen += 1

    # ── whale/KOL wallet trade → write straight into whale_buys_index ────────
    def _on_wallet_tx(self, data: dict, room: str):
        if (data.get("type") or "").lower() != "buy":
            return
        wallet = data.get("wallet") or room.split("wallet:", 1)[-1]
        # the mint bought is token.to (the token received in a buy)
        to = (data.get("token") or {}).get("to") or {}
        mint = to.get("mint") or to.get("address") or data.get("mint") or ""
        if not mint or mint in NATIVE_MINTS:
            return
        usd = float(data.get("volume") or 0)
        ts = float(data.get("time") or time.time() * 1000) / 1000.0
        kind = self._wallet_kind.get(wallet, "smart")
        try:
            with self._store.db() as conn:
                conn.execute("""INSERT OR REPLACE INTO whale_buys_index
                    (mint,wallet,kind,usd,ts) VALUES (?,?,?,?,?)""",
                    (mint, wallet, kind, usd, ts))
            self.buys_indexed += 1
        except Exception as e:
            self.last_error = f"index write: {type(e).__name__}: {e}"

    def stop(self):
        self._stop = True
