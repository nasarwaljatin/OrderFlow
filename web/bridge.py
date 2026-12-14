#!/usr/bin/env python3
"""OrderFlow live demo: a web front end for the matching engine.

    browser --WebSocket--> bridge.py --TCP, 32-byte Commands/Events--> orderflow_server

The bridge starts orderflow_server, keeps one TCP connection to it, and sends
every order through that connection: the simulated traders' orders and the
visitors' orders alike. The gateway reports an order's events to the
connection that owns it, so this one connection sees every event, and the
bridge rebuilds the full book from them. All matching happens in the C++
engine; the bridge only routes orders and redraws the result.

Environment:
  PORT              HTTP port to listen on (Render sets it; default 8080)
  ORDERFLOW_SERVER  path to the orderflow_server binary (default: found on PATH)
  ORDERFLOW_ENGINE  host:port of a server that is already running; when set,
                    the bridge connects to it instead of starting its own
"""

from __future__ import annotations

import asyncio
import collections
import json
import math
import os
import random
import signal
import socket
import struct
import sys
import time
from pathlib import Path

from aiohttp import WSMsgType, web

# --------------------------------------------------------------------------
# Wire format: include/orderflow/types.hpp (little-endian, 32 bytes each)
# --------------------------------------------------------------------------
# Command: type u8, side u8, order_type u8, pad u8, symbol u16, pad u16,
#          qty u32, pad u32, id u64, price i64
CMD = struct.Struct("<BBBBHHIIQq")
# Event:   type u8, reason u8, symbol u16, qty u32, id u64, maker_id u64, price i64
EVT = struct.Struct("<BBHIQQq")
assert CMD.size == 32 and EVT.size == 32

NEW, CANCEL = 0, 1
BUY, SELL = 0, 1
LIMIT, MARKET, IOC, FOK = 0, 1, 2, 3
ACCEPTED, REJECTED, TRADE, CANCELLED = 0, 1, 2, 3
R_UNKNOWN_ORDER = 2

REASONS = [
    "", "duplicate order id", "order is no longer on the book", "invalid quantity",
    "invalid price", "unknown symbol", "engine is full", "cancelled",
    "unfilled part of IOC order cancelled", "FOK order could not fill completely",
    "no liquidity left for market order",
]
KINDS = {"limit": LIMIT, "market": MARKET, "ioc": IOC, "fok": FOK}
KIND_NAMES = {v: k for k, v in KINDS.items()}

# Prices are integer ticks in the engine; the page shows 1 tick = $0.01.
SYMBOLS = [("ALPHA", 10_000), ("BRAVO", 4_250), ("CHARLIE", 21_500)]

ENGINE_PORT = 9100
MAX_ORDERS = 100_000          # engine pool size (resting orders, all symbols)
BOOK_DEPTH = 16               # levels per side sent to the page
TICK_SECONDS = 0.25           # simulation step and page refresh interval

# Limits on visitors, so one tab can't flood a free instance.
MAX_SESSIONS = 300
MAX_OPEN_PER_SESSION = 20
MAX_QTY = 10_000
PRICE_BAND = 0.20             # limit prices must be within 20% of the reference
RATE_PER_SEC = 5.0
RATE_BURST = 10.0

STATIC = Path(__file__).resolve().parent / "static"


class Order:
    __slots__ = ("id", "sym", "side", "kind", "price", "qty", "left", "owner",
                 "accepted", "resting", "cancel_sent", "sent_at")

    def __init__(self, oid, sym, side, kind, price, qty, owner):
        self.id, self.sym, self.side, self.kind = oid, sym, side, kind
        self.price, self.qty, self.left, self.owner = price, qty, qty, owner
        self.accepted = self.resting = self.cancel_sent = False
        self.sent_at = time.monotonic()

    def public(self):
        return {"id": self.id, "symbol": self.sym, "side": "buy" if self.side == BUY else "sell",
                "kind": KIND_NAMES[self.kind], "price": self.price, "qty": self.qty,
                "filled": self.qty - self.left, "left": self.left}


class Book:
    """Aggregated depth for one symbol, rebuilt from engine events."""

    def __init__(self, name, start):
        self.name = name
        self.levels = ({}, {})            # (bids, asks): price -> [qty, orders]
        self.last = None
        self.first = None
        self.high = self.low = None
        self.volume = 0
        self.trades = 0
        self.tape = collections.deque(maxlen=60)
        self.history = collections.deque(maxlen=600)   # (unix seconds, last price)
        self.start = start

    def add(self, side, px, qty):
        lvl = self.levels[side].setdefault(px, [0, 0])
        lvl[0] += qty
        lvl[1] += 1

    def reduce(self, side, px, qty, gone):
        lvl = self.levels[side].get(px)
        if lvl is None:
            return
        lvl[0] -= qty
        if gone:
            lvl[1] -= 1
        if lvl[1] <= 0 or lvl[0] <= 0:
            del self.levels[side][px]

    def best(self, side):
        lv = self.levels[side]
        if not lv:
            return None
        return max(lv) if side == BUY else min(lv)

    def on_trade(self, px, qty, aggressor):
        self.last = px
        if self.first is None:
            self.first = px
        self.high = px if self.high is None else max(self.high, px)
        self.low = px if self.low is None else min(self.low, px)
        self.volume += qty
        self.trades += 1
        trade = {"t": time.time(), "price": px, "qty": qty,
                 "side": "buy" if aggressor == BUY else "sell"}
        self.tape.appendleft(trade)
        return trade

    def mid(self):
        bid, ask = self.best(BUY), self.best(SELL)
        if bid is not None and ask is not None and bid < ask:
            return (bid + ask) / 2
        return self.reference()

    def reference(self):
        if self.last is not None:
            return self.last
        bid, ask = self.best(BUY), self.best(SELL)
        if bid is not None and ask is not None:
            return (bid + ask) // 2
        return self.start

    def snapshot(self):
        bids = sorted(self.levels[BUY].items(), reverse=True)[:BOOK_DEPTH]
        asks = sorted(self.levels[SELL].items())[:BOOK_DEPTH]
        return {
            "name": self.name,
            "bids": [[p, q, n] for p, (q, n) in bids],
            "asks": [[p, q, n] for p, (q, n) in asks],
            "last": self.last, "first": self.first, "high": self.high, "low": self.low,
            "volume": self.volume, "trades": self.trades,
        }


class Engine:
    """One TCP connection to orderflow_server plus the state rebuilt from it."""

    def __init__(self, reader, writer):
        self.reader, self.writer = reader, writer
        self.next_id = 1
        self.orders: dict[int, Order] = {}
        self.books = [Book(n, s) for n, s in SYMBOLS]
        self.sessions: dict[int, "Session"] = {}
        self.new_trades: list[dict] = []
        self.commands = 0
        self.events = 0
        self.rtt_us = None   # bridge -> engine -> bridge, smoothed

    # ---- outbound ------------------------------------------------------
    def new(self, sym, side, kind, price, qty, owner=None) -> Order:
        oid = self.next_id
        self.next_id += 1
        o = Order(oid, sym, side, kind, price if kind != MARKET else 0, qty, owner)
        self.orders[oid] = o
        self.writer.write(CMD.pack(NEW, side, kind, 0, sym, 0, qty, 0, oid, o.price))
        self.commands += 1
        return o

    def cancel(self, o: Order):
        if o.cancel_sent or not o.resting:
            return
        o.cancel_sent = True
        self.writer.write(CMD.pack(CANCEL, 0, 0, 0, o.sym, 0, 0, 0, o.id, 0))
        self.commands += 1

    # ---- inbound -------------------------------------------------------
    async def read_loop(self):
        buf = b""
        while True:
            chunk = await self.reader.read(1 << 16)
            if not chunk:
                raise ConnectionError("orderflow_server closed the connection")
            buf += chunk
            usable = len(buf) - len(buf) % EVT.size
            for off in range(0, usable, EVT.size):
                self.apply(*EVT.unpack_from(buf, off))
            buf = buf[usable:]

    def notify(self, owner, msg):
        s = self.sessions.get(owner) if owner is not None else None
        if s is not None:
            s.push_event(msg)

    def apply(self, etype, reason, sym, qty, oid, maker_id, px):
        self.events += 1
        if sym >= len(self.books):
            return
        book = self.books[sym]

        if etype == ACCEPTED:
            o = self.orders.get(oid)
            if o is None:
                return
            o.accepted = True
            rtt = (time.monotonic() - o.sent_at) * 1e6
            self.rtt_us = rtt if self.rtt_us is None else 0.95 * self.rtt_us + 0.05 * rtt
            if o.kind == LIMIT:
                o.resting = True
                book.add(o.side, o.price, o.left)
            self.notify(o.owner, {"kind": "accepted", "order": o.public()})

        elif etype == TRADE:
            taker = self.orders.get(oid)
            maker = self.orders.get(maker_id)
            for o in (taker, maker):
                if o is None:
                    continue
                o.left -= qty
                if o.resting:
                    book.reduce(o.side, o.price, qty, gone=o.left == 0)
                if o.left == 0:
                    o.resting = False
                    self.orders.pop(o.id, None)
            aggressor = taker.side if taker is not None else (SELL if maker and maker.side == BUY else BUY)
            trade = book.on_trade(px, qty, aggressor)
            self.new_trades.append({**trade, "symbol": sym})
            for o, role in ((taker, "taker"), (maker, "maker")):
                if o is not None and o.owner is not None:
                    self.notify(o.owner, {"kind": "fill", "role": role, "price": px, "qty": qty,
                                          "order": o.public()})

        elif etype == CANCELLED:
            o = self.orders.pop(oid, None)
            if o is None:
                return
            if o.resting:
                book.reduce(o.side, o.price, qty, gone=True)
            o.resting = False
            o.left = 0
            self.notify(o.owner, {"kind": "cancelled", "reason": REASONS[reason],
                                  "remaining": qty, "order": o.public()})

        elif etype == REJECTED:
            o = self.orders.get(oid)
            if o is None:
                return
            if o.accepted:
                # A cancel that lost the race with a fill. The order is still ours.
                if reason == R_UNKNOWN_ORDER:
                    o.cancel_sent = False
                return
            self.orders.pop(oid, None)
            self.notify(o.owner, {"kind": "rejected", "reason": REASONS[reason],
                                  "order": o.public()})

    def resting_count(self):
        return sum(1 for o in self.orders.values() if o.resting)


class Simulator:
    """Market makers and noise traders, so the book is alive with no visitors.

    They are ordinary engine clients: every quote and every trade they make
    goes through orderflow_server exactly like a visitor's order.
    """

    def __init__(self, engine: Engine):
        self.e = engine
        self.fair = [float(s) for _, s in SYMBOLS]
        self.quotes: list[set[int]] = [set() for _ in SYMBOLS]

    def step(self, sym):
        e, book = self.e, self.e.books[sym]
        start = SYMBOLS[sym][1]
        f = self.fair[sym]
        f *= math.exp(random.gauss(0.0, 0.0004))
        f += 0.003 * (start - f)                    # drift back towards the start price
        if book.last is not None:
            f += 0.08 * (book.last - f)             # visitors' trades move the price
        self.fair[sym] = f
        mid = round(f)
        half = max(1, round(mid * 0.0004))
        step = max(1, round(mid * 0.0003))

        want = {BUY: {mid - half - k * step for k in range(10)},
                SELL: {mid + half + k * step for k in range(10)}}

        live = [e.orders[i] for i in self.quotes[sym] if i in e.orders]
        self.quotes[sym] = {o.id for o in live}
        have = {BUY: set(), SELL: set()}
        for o in live:
            if not o.resting:
                continue
            if o.price not in want[o.side] or random.random() < 0.05:
                e.cancel(o)
            else:
                have[o.side].add(o.price)

        for side in (BUY, SELL):
            for px in want[side] - have[side]:
                if px <= 0 or random.random() < 0.15:
                    continue
                qty = random.randint(1, 40) * 10
                self.quotes[sym].add(e.new(sym, side, LIMIT, px, qty).id)

        # Noise traders cross the spread now and then.
        if random.random() < 0.35:
            side = random.choice((BUY, SELL))
            px = mid + 15 * step if side == BUY else mid - 15 * step
            e.new(sym, side, IOC, max(1, px), random.randint(1, 30) * 10)

    async def run(self):
        while True:
            for sym in range(len(SYMBOLS)):
                self.step(sym)
            await self.e.writer.drain()
            await asyncio.sleep(TICK_SECONDS)


class Session:
    _ids = 0

    def __init__(self, engine: Engine, ws: web.WebSocketResponse):
        Session._ids += 1
        self.id = Session._ids
        self.e, self.ws = engine, ws
        self.events: list[dict] = []
        self.tokens = RATE_BURST
        self.refill = time.monotonic()
        self.sending: asyncio.Task | None = None

    def push_event(self, msg):
        if len(self.events) < 200:
            self.events.append(msg)

    def open_orders(self):
        return [o for o in self.e.orders.values() if o.owner == self.id and o.resting]

    def take_token(self):
        now = time.monotonic()
        self.tokens = min(RATE_BURST, self.tokens + (now - self.refill) * RATE_PER_SEC)
        self.refill = now
        if self.tokens < 1:
            return False
        self.tokens -= 1
        return True

    def handle(self, msg: dict):
        t = msg.get("type")
        if t == "order":
            return self.place(msg)
        if t == "cancel":
            o = self.e.orders.get(msg.get("id"))
            if o is None or o.owner != self.id:
                return "That order is no longer on the book."
            self.e.cancel(o)
            return None
        if t == "cancel_all":
            for o in self.open_orders():
                self.e.cancel(o)
            return None
        return "Unknown request."

    def place(self, msg):
        if not self.take_token():
            return "Too many orders: at most 5 a second."
        sym = msg.get("symbol")
        if not isinstance(sym, int) or not 0 <= sym < len(SYMBOLS):
            return "Unknown symbol."
        side = {"buy": BUY, "sell": SELL}.get(msg.get("side"))
        kind = KINDS.get(msg.get("kind"))
        if side is None or kind is None:
            return "Pick buy or sell and an order type."
        qty = msg.get("qty")
        if not isinstance(qty, int) or isinstance(qty, bool) or not 1 <= qty <= MAX_QTY:
            return f"Quantity must be a whole number from 1 to {MAX_QTY:,}."
        price = 0
        if kind != MARKET:
            price = msg.get("price")
            if not isinstance(price, int) or isinstance(price, bool) or price <= 0:
                return "Enter a price above zero."
            ref = self.e.books[sym].reference()
            if abs(price - ref) > ref * PRICE_BAND:
                lo, hi = ref * (1 - PRICE_BAND) / 100, ref * (1 + PRICE_BAND) / 100
                return f"Price must be between {lo:.2f} and {hi:.2f} (within 20% of the market)."
        if kind == LIMIT and len(self.open_orders()) >= MAX_OPEN_PER_SESSION:
            return f"You already have {MAX_OPEN_PER_SESSION} orders resting. Cancel some first."
        self.e.new(sym, side, kind, price, qty, owner=self.id)
        return None

    def busy(self):
        return self.sending is not None and not self.sending.done()

    def send(self, payload: str):
        self.sending = asyncio.ensure_future(self.ws.send_str(payload))


class App:
    def __init__(self):
        self.engine: Engine | None = None
        self.proc: asyncio.subprocess.Process | None = None
        self.started = time.time()
        self.last_hist_second = 0

    async def connect_engine(self):
        addr = os.environ.get("ORDERFLOW_ENGINE")
        if addr:
            host, port = addr.rsplit(":", 1)
        else:
            binary = os.environ.get("ORDERFLOW_SERVER", "orderflow_server")
            self.proc = await asyncio.create_subprocess_exec(
                binary, "--port", str(ENGINE_PORT), "--symbols", str(len(SYMBOLS)),
                "--max-orders", str(MAX_ORDERS))
            host, port = "127.0.0.1", ENGINE_PORT
        for _ in range(100):
            if self.proc is not None and self.proc.returncode is not None:
                raise SystemExit(f"orderflow_server exited with code {self.proc.returncode}")
            try:
                reader, writer = await asyncio.open_connection(host, int(port))
                break
            except OSError:
                await asyncio.sleep(0.1)
        else:
            raise SystemExit(f"could not connect to orderflow_server at {host}:{port}")
        sock = writer.get_extra_info("socket")
        if sock is not None:
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.engine = Engine(reader, writer)
        print(f"bridge: connected to orderflow_server at {host}:{port}", flush=True)

    def hello(self, session: Session):
        e = self.engine
        return json.dumps({
            "type": "hello",
            "session": session.id,
            "symbols": [n for n, _ in SYMBOLS],
            "history": [list(b.history) for b in e.books],
            "tape": [[{**t, "symbol": i} for t in b.tape] for i, b in enumerate(e.books)],
            "limits": {"max_qty": MAX_QTY, "max_open": MAX_OPEN_PER_SESSION,
                       "band": PRICE_BAND, "rate": RATE_PER_SEC},
        })

    async def broadcast_loop(self):
        e = self.engine
        while True:
            await asyncio.sleep(TICK_SECONDS)
            now = time.time()
            hist = None
            if int(now) != self.last_hist_second:
                self.last_hist_second = int(now)
                hist = []
                for b in e.books:
                    px = b.mid()   # the mid is steadier than the last trade
                    b.history.append((int(now), px))
                    hist.append([int(now), px])
            base = {
                "type": "md",
                "books": [b.snapshot() for b in e.books],
                "trades": e.new_trades,
                "hist": hist,
                "stats": {"commands": e.commands, "events": e.events,
                          "resting": e.resting_count(), "viewers": len(e.sessions),
                          "rtt_us": round(e.rtt_us) if e.rtt_us is not None else None,
                          "uptime": round(now - self.started)},
            }
            e.new_trades = []
            shared = json.dumps(base)
            for s in list(e.sessions.values()):
                # Skip a client that hasn't taken the last frame yet, rather than
                # letting one slow browser hold up everyone else. Its own events
                # wait for the next frame.
                if s.ws.closed or s.busy():
                    continue
                mine = {"type": "you", "orders": [o.public() for o in s.open_orders()],
                        "events": s.events}
                s.events = []
                s.send("[" + shared + "," + json.dumps(mine) + "]")

    async def ws_handler(self, request):
        e = self.engine
        ws = web.WebSocketResponse(heartbeat=30, max_msg_size=4096)
        if len(e.sessions) >= MAX_SESSIONS:
            raise web.HTTPServiceUnavailable(text="Too many viewers right now. Try again soon.")
        await ws.prepare(request)
        s = Session(e, ws)
        e.sessions[s.id] = s
        try:
            await ws.send_str(self.hello(s))
            async for msg in ws:
                if msg.type != WSMsgType.TEXT:
                    continue
                try:
                    req = json.loads(msg.data)
                    error = s.handle(req) if isinstance(req, dict) else "Bad request."
                except ValueError:
                    error = "Bad request."
                if error:
                    s.push_event({"kind": "error", "message": error})
        finally:
            # Cancel-on-disconnect: a visitor's resting orders leave with them.
            for o in s.open_orders():
                e.cancel(o)
            e.sessions.pop(s.id, None)
        return ws

    async def index(self, request):
        return web.FileResponse(STATIC / "index.html")

    async def health(self, request):
        return web.Response(text="ok")


@web.middleware
async def security_headers(request, handler):
    resp = await handler(request)
    resp.headers.setdefault(
        "Content-Security-Policy",
        "default-src 'self'; connect-src 'self' ws: wss:; img-src 'self' data:; "
        "style-src 'self'; script-src 'self'; frame-ancestors 'none'")
    resp.headers.setdefault("X-Content-Type-Options", "nosniff")
    resp.headers.setdefault("Referrer-Policy", "no-referrer")
    return resp


async def main():
    app = App()
    await app.connect_engine()

    web_app = web.Application(middlewares=[security_headers])
    web_app.router.add_get("/", app.index)
    web_app.router.add_get("/healthz", app.health)
    web_app.router.add_get("/ws", app.ws_handler)
    web_app.router.add_static("/static/", STATIC)
    runner = web.AppRunner(web_app, access_log=None)
    await runner.setup()
    port = int(os.environ.get("PORT", "8080"))
    await web.TCPSite(runner, "0.0.0.0", port).start()
    print(f"bridge: serving http://0.0.0.0:{port}", flush=True)

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
        except (NotImplementedError, RuntimeError):
            pass   # Windows: Ctrl+C still raises KeyboardInterrupt

    tasks = [asyncio.ensure_future(c) for c in (
        app.engine.read_loop(), Simulator(app.engine).run(), app.broadcast_loop())]
    if app.proc is not None:
        tasks.append(asyncio.ensure_future(app.proc.wait()))
    stopper = asyncio.ensure_future(stop.wait())
    done, _ = await asyncio.wait(tasks + [stopper], return_when=asyncio.FIRST_COMPLETED)

    code = 0
    if stopper not in done:
        # The engine connection, the simulator or the server itself died.
        code = 1
        for t in done:
            exc = t.exception() if not t.cancelled() else None
            print(f"bridge: stopping: {exc!r}" if exc else "bridge: orderflow_server exited",
                  file=sys.stderr, flush=True)
    for t in tasks + [stopper]:
        t.cancel()
    await runner.cleanup()
    if app.proc is not None and app.proc.returncode is None:
        app.proc.terminate()
        await app.proc.wait()
    return code


if __name__ == "__main__":
    try:
        sys.exit(asyncio.run(main()))
    except KeyboardInterrupt:
        pass
