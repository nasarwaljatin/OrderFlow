#!/usr/bin/env python3
"""End-to-end check of the web demo against a running bridge + orderflow_server.

    python3 smoke_test.py [base_url]        (default http://127.0.0.1:$PORT)

CI runs it inside the web image. Exits non-zero with a message on the first
failure.
"""

import asyncio
import json
import os
import sys
import time

import aiohttp

BASE = sys.argv[1] if len(sys.argv) > 1 else f"http://127.0.0.1:{os.environ.get('PORT', '8080')}"
WS = BASE.replace("http", "ws", 1) + "/ws"


def check(cond, msg):
    if not cond:
        raise SystemExit(f"FAIL: {msg}")
    print(f"ok   {msg}", flush=True)


class Client:
    def __init__(self, ws):
        self.ws = ws
        self.md = None
        self.orders = []
        self.events = []
        self.frames = 0
        self.crossed = 0
        self.trades = 0

    async def pump(self, until, timeout=15.0, what="condition"):
        end = time.monotonic() + timeout
        while not until():
            left = end - time.monotonic()
            if left <= 0:
                raise SystemExit(f"FAIL: timed out waiting for {what}")
            msg = await self.ws.receive(timeout=left)
            if msg.type != aiohttp.WSMsgType.TEXT:
                raise SystemExit(f"FAIL: websocket closed while waiting for {what}")
            data = json.loads(msg.data)
            for m in data if isinstance(data, list) else [data]:
                if m["type"] == "md":
                    self.md = m
                    self.frames += 1
                    self.trades += len(m["trades"])
                    for b in m["books"]:
                        if b["bids"] and b["asks"] and b["bids"][0][0] >= b["asks"][0][0]:
                            self.crossed += 1
                elif m["type"] == "you":
                    self.orders = m["orders"]
                    self.events.extend(m["events"])

    def book(self, sym=0):
        return self.md["books"][sym]

    def level(self, side, px, sym=0):
        for p, q, _ in self.book(sym)["bids" if side == "buy" else "asks"]:
            if p == px:
                return q
        return 0

    def event(self, kind, oid=None):
        return next((e for e in self.events if e["kind"] == kind
                     and (oid is None or e.get("order", {}).get("id") == oid)), None)

    async def send(self, **req):
        await self.ws.send_str(json.dumps(req))


async def main():
    async with aiohttp.ClientSession() as http:
        # ---- plain HTTP ------------------------------------------------
        for _ in range(100):
            try:
                async with http.get(BASE + "/healthz") as r:
                    if r.status == 200:
                        break
            except aiohttp.ClientError:
                pass
            await asyncio.sleep(0.2)
        async with http.get(BASE + "/healthz") as r:
            check(r.status == 200 and await r.text() == "ok", "/healthz answers ok")
        async with http.get(BASE + "/") as r:
            body = await r.text()
            check(r.status == 200 and "OrderFlow" in body, "/ serves the page")
            check("script-src 'self'" in r.headers.get("Content-Security-Policy", ""),
                  "page is served with a Content-Security-Policy")
        for path in ("/static/app.js", "/static/style.css"):
            async with http.get(BASE + path) as r:
                check(r.status == 200, f"{path} is served")

        # ---- live market data -----------------------------------------
        async with http.ws_connect(WS) as ws:
            c = Client(ws)
            hello = json.loads((await ws.receive(timeout=5)).data)
            check(hello["type"] == "hello" and len(hello["symbols"]) == 3, "hello lists 3 symbols")

            await c.pump(lambda: c.md and all(b["bids"] and b["asks"] for b in c.md["books"]),
                         what="quotes on both sides of every book")
            check(True, "simulated market makers quote every symbol")
            await c.pump(lambda: c.trades > 0, timeout=20, what="a trade")
            check(True, "simulated traders trade through the engine")

            # ---- a resting limit order, then cancel it ----------------
            best_bid = c.book()["bids"][0][0]
            px = best_bid - 60           # below every simulated quote: it will rest
            await c.send(type="order", symbol=0, side="buy", kind="limit", price=px, qty=123)
            await c.pump(lambda: c.event("accepted") and any(o["price"] == px for o in c.orders),
                         what="the limit order to be accepted and listed")
            oid = next(o["id"] for o in c.orders if o["price"] == px)
            check(True, f"limit buy #{oid} rests in 'your orders'")
            await c.pump(lambda: c.level("buy", px) >= 123, what="the order to show on the book")
            check(True, "the rebuilt book shows it")

            await c.send(type="cancel", id=oid)
            await c.pump(lambda: c.event("cancelled", oid) and not c.orders,
                         what="the cancel to be confirmed")
            check(c.event("cancelled", oid)["remaining"] == 123, "cancel reports 123 unfilled")
            await c.pump(lambda: c.level("buy", px) == 0, what="the level to leave the book")
            check(True, "the level leaves the book")

            # ---- an IOC that takes liquidity --------------------------
            best_ask = c.book()["asks"][0][0]
            await c.send(type="order", symbol=0, side="buy", kind="ioc", price=best_ask + 100, qty=10)
            await c.pump(lambda: c.event("fill"), what="a fill")
            fill = c.event("fill")
            check(fill["role"] == "taker" and fill["qty"] > 0, f"IOC buy filled {fill['qty']} @ {fill['price']}")

            # ---- validation --------------------------------------------
            await c.send(type="order", symbol=0, side="sell", kind="limit", price=best_bid * 3, qty=10)
            await c.pump(lambda: c.event("error"), what="an error for an out-of-band price")
            check("within 20%" in c.event("error")["message"], "a price far from the market is refused")

            check(c.crossed <= max(1, c.frames // 10),
                  f"book stays uncrossed ({c.crossed} of {c.frames} frames crossed)")

        # ---- cancel on disconnect --------------------------------------
        async with http.ws_connect(WS) as ws:
            a = Client(ws)
            await ws.receive(timeout=5)
            await a.pump(lambda: a.md and a.book(1)["asks"], what="a BRAVO book")
            px = a.book(1)["asks"][0][0] + 40
            await a.send(type="order", symbol=1, side="sell", kind="limit", price=px, qty=77)
            await a.pump(lambda: a.level("sell", px, 1) >= 77, what="a resting sell on the book")
        async with http.ws_connect(WS) as ws:
            b = Client(ws)
            await ws.receive(timeout=5)
            await b.pump(lambda: b.md is not None and b.level("sell", px, 1) < 77, timeout=5,
                         what="the closed session's order to be cancelled")
            check(True, "a visitor's orders are cancelled when they leave")

    print("smoke test passed", flush=True)


if __name__ == "__main__":
    asyncio.run(main())
