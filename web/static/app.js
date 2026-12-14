"use strict";
// OrderFlow live demo page. Talks to bridge.py over a WebSocket.
// Prices arrive as integer engine ticks; 1 tick = $0.01 on this page.

(() => {
  const $ = (id) => document.getElementById(id);
  const fmtPx = (t) => (t == null ? "–" : (t / 100).toFixed(2));
  const fmtInt = (n) => (n == null ? "–" : n.toLocaleString("en-US"));
  const clock = (t) => new Date(t * 1000).toLocaleTimeString("en-GB", { hour12: false });
  const esc = (s) => String(s).replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));

  const state = {
    sym: 0,
    symbols: [],
    books: [],
    history: [],
    tape: [],
    orders: [],
    activity: [],
    ws: null,
    retry: 0,
    priceTouched: false,
  };

  // ---------------------------------------------------------------- socket
  function connect() {
    const proto = location.protocol === "https:" ? "wss:" : "ws:";
    const ws = new WebSocket(`${proto}//${location.host}/ws`);
    state.ws = ws;
    setConn("connecting");
    ws.onopen = () => { state.retry = 0; setConn("live"); };
    ws.onmessage = (ev) => {
      const msg = JSON.parse(ev.data);
      if (Array.isArray(msg)) msg.forEach(handle); else handle(msg);
    };
    ws.onclose = () => {
      setConn("offline");
      const wait = Math.min(10000, 500 * 2 ** state.retry++);
      setTimeout(connect, wait);
    };
  }

  function setConn(s) {
    const el = $("conn");
    el.textContent = s === "live" ? "live" : s === "offline" ? "reconnecting" : "connecting";
    el.className = "live " + (s === "live" ? "on" : s === "offline" ? "off" : "");
    $("submit").disabled = s !== "live";
  }

  function send(obj) {
    if (state.ws && state.ws.readyState === WebSocket.OPEN) state.ws.send(JSON.stringify(obj));
  }

  function handle(msg) {
    if (msg.type === "hello") {
      state.symbols = msg.symbols;
      state.history = msg.history;
      state.tape = msg.tape;
      state.limits = msg.limits;
      buildSymbols();
      renderTape(false);
    } else if (msg.type === "md") {
      state.books = msg.books;
      if (msg.hist) msg.hist.forEach((pt, i) => { const h = state.history[i]; h.push(pt); if (h.length > 600) h.shift(); });
      if (msg.trades.length) {
        for (const t of msg.trades) {
          const list = state.tape[t.symbol];
          list.unshift(t);
          if (list.length > 60) list.pop();
        }
      }
      renderBook();
      renderHeader();
      renderSymbols();
      renderTape(msg.trades.some((t) => t.symbol === state.sym));
      renderStats(msg.stats);
      if (msg.hist) drawChart();
      if (!state.priceTouched) suggestPrice();
    } else if (msg.type === "you") {
      state.orders = msg.orders;
      renderOrders();
      for (const ev of msg.events) logEvent(ev);
    }
  }

  // ---------------------------------------------------------------- symbols
  function buildSymbols() {
    const nav = $("symbols");
    nav.innerHTML = "";
    state.symbols.forEach((name, i) => {
      const b = document.createElement("button");
      b.type = "button";
      b.innerHTML = `<b>${esc(name)}</b><span id="sym-${i}">–</span>`;
      b.setAttribute("aria-pressed", String(i === state.sym));
      b.onclick = () => selectSymbol(i);
      nav.appendChild(b);
    });
    updateSubmitLabel();
  }

  function selectSymbol(i) {
    state.sym = i;
    state.priceTouched = false;
    [...$("symbols").children].forEach((b, j) => b.setAttribute("aria-pressed", String(i === j)));
    updateSubmitLabel();
    renderBook();
    renderHeader();
    renderTape(false);
    drawChart();
    suggestPrice();
  }

  function change(b) {
    if (b.last == null || b.first == null) return null;
    return ((b.last - b.first) / b.first) * 100;
  }

  // The page is black and white, so direction is carried by a glyph, not a colour.
  const fmtChg = (c) => `${c >= 0 ? "▴ +" : "▾ −"}${Math.abs(c).toFixed(2)}%`;

  function renderSymbols() {
    state.books.forEach((b, i) => {
      const el = $(`sym-${i}`);
      if (!el) return;
      const c = change(b);
      el.textContent = `${fmtPx(b.last)}${c == null ? "" : "  " + fmtChg(c)}`;
      el.className = c == null ? "" : c >= 0 ? "up" : "down";
    });
  }

  function renderHeader() {
    const b = state.books[state.sym];
    if (!b) return;
    $("sym-name").textContent = b.name;
    $("last").textContent = fmtPx(b.last);
    const c = change(b);
    const chg = $("chg");
    chg.textContent = c == null ? "" : `${fmtChg(c)} since start`;
    chg.className = "chg " + (c == null ? "" : c >= 0 ? "up" : "down");
    $("high").textContent = fmtPx(b.high);
    $("low").textContent = fmtPx(b.low);
    $("vol").textContent = fmtInt(b.volume);
    $("ntrades").textContent = fmtInt(b.trades);
  }

  // ---------------------------------------------------------------- book
  function renderBook() {
    const b = state.books[state.sym];
    if (!b) return;
    const mine = new Set(state.orders.filter((o) => o.symbol === state.sym).map((o) => o.price));
    const max = Math.max(1, ...b.bids.map((l) => l[1]), ...b.asks.map((l) => l[1]));
    const rows = (levels) => levels.map(([p, q, n]) =>
      `<div class="row${mine.has(p) ? " mine" : ""}" data-px="${p}"><i class="bar" data-w="${((q / max) * 100).toFixed(1)}"></i>` +
      `<span>${fmtPx(p)}</span><span>${fmtInt(q)}</span><span>${n}</span></div>`).join("");
    $("asks").innerHTML = rows([...b.asks].reverse());
    $("bids").innerHTML = rows(b.bids);
    // The page's CSP forbids inline style attributes, so set widths through the DOM.
    document.querySelectorAll(".ladder .bar").forEach((bar) => { bar.style.width = bar.dataset.w + "%"; });
    const bid = b.bids[0] && b.bids[0][0], ask = b.asks[0] && b.asks[0][0];
    $("spread").innerHTML = bid && ask
      ? `<span>Spread ${fmtPx(ask - bid)}</span><span>Mid ${fmtPx((ask + bid) / 2)}</span>`
      : "<span>One side of the book is empty</span>";
  }

  for (const id of ["asks", "bids"]) {
    $(id).addEventListener("click", (e) => {
      const row = e.target.closest(".row");
      if (!row) return;
      const f = $("ticket");
      f.price.value = fmtPx(Number(row.dataset.px));
      state.priceTouched = true;
      if (f.kind.value === "market") f.kind.value = "limit";
      updatePriceField();
      f.qty.focus();
    });
  }

  // ---------------------------------------------------------------- stats
  function renderStats(s) {
    $("s-cmd").textContent = fmtInt(s.commands);
    $("s-evt").textContent = fmtInt(s.events);
    $("s-rest").textContent = fmtInt(s.resting);
    $("s-view").textContent = fmtInt(s.viewers);
    $("s-rtt").textContent = s.rtt_us == null ? "–" : `${fmtInt(s.rtt_us)} µs`;
  }

  // ---------------------------------------------------------------- tape
  function renderTape(flash) {
    const list = state.tape[state.sym] || [];
    $("tape").innerHTML = list.slice(0, 30).map((t, i) =>
      `<li class="${t.side === "buy" ? "up" : "down"}${flash && i === 0 ? " new" : ""}"><span>${fmtPx(t.price)}</span><span>${fmtInt(t.qty)}</span><span>${clock(t.t)}</span></li>`).join("");
  }

  // ---------------------------------------------------------------- chart
  function drawChart() {
    const canvas = $("chart");
    const pts = state.history[state.sym] || [];
    const dpr = window.devicePixelRatio || 1;
    const w = canvas.clientWidth, h = canvas.clientHeight;
    if (canvas.width !== Math.round(w * dpr)) { canvas.width = Math.round(w * dpr); canvas.height = Math.round(h * dpr); }
    const ctx = canvas.getContext("2d");
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    ctx.clearRect(0, 0, w, h);
    const css = getComputedStyle(document.documentElement);
    const muted = css.getPropertyValue("--dim").trim(), line = css.getPropertyValue("--grid").trim();
    if (pts.length < 2) {
      ctx.fillStyle = muted;
      ctx.font = "13px system-ui, sans-serif";
      ctx.fillText("Collecting prices…", 12, 24);
      return;
    }
    const padL = 8, padR = 62, padT = 10, padB = 22;
    let lo = Infinity, hi = -Infinity;
    for (const [, p] of pts) { lo = Math.min(lo, p); hi = Math.max(hi, p); }
    const span = Math.max(hi - lo, hi * 0.002);
    lo -= span * 0.1; hi += span * 0.1;
    const t0 = pts[0][0], t1 = pts[pts.length - 1][0];
    const x = (t) => padL + ((t - t0) / Math.max(1, t1 - t0)) * (w - padL - padR);
    const y = (p) => padT + (1 - (p - lo) / (hi - lo)) * (h - padT - padB);

    ctx.strokeStyle = line; ctx.lineWidth = 1;
    ctx.fillStyle = muted; ctx.font = "10.5px " + css.getPropertyValue("--mono");
    ctx.textBaseline = "middle";
    ctx.setLineDash([2, 4]);
    for (let i = 0; i <= 4; i++) {
      const p = lo + ((hi - lo) * i) / 4, yy = Math.round(y(p)) + 0.5;
      ctx.beginPath(); ctx.moveTo(padL, yy); ctx.lineTo(w - padR, yy); ctx.stroke();
      ctx.fillText(fmtPx(p), w - padR + 8, yy);
    }
    ctx.setLineDash([]);
    ctx.textBaseline = "alphabetic";
    ctx.fillText(clock(t0), padL, h - 6);
    const endLabel = clock(t1);
    ctx.fillText(endLabel, w - padR - ctx.measureText(endLabel).width, h - 6);

    // Opening price as a faint reference line.
    const y0 = Math.round(y(pts[0][1])) + 0.5;
    ctx.strokeStyle = "rgba(255,255,255,0.18)";
    ctx.beginPath(); ctx.moveTo(padL, y0); ctx.lineTo(w - padR, y0); ctx.stroke();

    const color = css.getPropertyValue("--chart").trim() || "#f4f4f4";
    ctx.beginPath();
    pts.forEach(([t, p], i) => (i ? ctx.lineTo(x(t), y(p)) : ctx.moveTo(x(t), y(p))));
    ctx.strokeStyle = color; ctx.lineWidth = 1.4; ctx.lineJoin = "round"; ctx.stroke();
    ctx.lineTo(x(t1), h - padB); ctx.lineTo(x(t0), h - padB); ctx.closePath();
    const g = ctx.createLinearGradient(0, padT, 0, h - padB);
    g.addColorStop(0, "rgba(255,255,255,0.16)"); g.addColorStop(1, "rgba(255,255,255,0)");
    ctx.fillStyle = g; ctx.fill();

    // Last price: a ring on the line and a filled tag on the axis.
    const [, lp] = pts[pts.length - 1];
    const lx = x(t1), ly = y(lp);
    ctx.fillStyle = "rgba(255,255,255,0.18)";
    ctx.beginPath(); ctx.arc(lx, ly, 7, 0, Math.PI * 2); ctx.fill();
    ctx.fillStyle = color;
    ctx.beginPath(); ctx.arc(lx, ly, 3, 0, Math.PI * 2); ctx.fill();
    const tag = fmtPx(lp), tw = ctx.measureText(tag).width + 10;
    ctx.fillRect(w - padR + 3, ly - 9, tw, 18);
    ctx.fillStyle = "#000"; ctx.textBaseline = "middle";
    ctx.fillText(tag, w - padR + 8, ly + 0.5);
    ctx.textBaseline = "alphabetic";
  }
  window.addEventListener("resize", drawChart);

  // ---------------------------------------------------------------- your orders
  let ordersKey = "";
  function renderOrders() {
    // Redraw only on change: rebuilding the rows four times a second would
    // replace a Cancel button between mouse-down and mouse-up.
    const key = JSON.stringify(state.orders);
    if (key === ordersKey) return;
    ordersKey = key;
    const sorted = [...state.orders].sort((a, b) => b.id - a.id);
    $("n-open").textContent = sorted.length;
    $("orders-empty").hidden = sorted.length > 0;
    $("orders").innerHTML = sorted.map((o) =>
      `<tr><td>${esc(state.symbols[o.symbol] || "")}</td><td class="${o.side === "buy" ? "up" : "down"}">${o.side === "buy" ? "Buy" : "Sell"}</td>` +
      `<td class="r num">${fmtPx(o.price)}</td><td class="r num">${fmtInt(o.filled)}</td><td class="r num">${fmtInt(o.left)}</td>` +
      `<td class="r"><button type="button" data-cancel="${o.id}">Cancel</button></td></tr>`).join("");
  }
  $("orders").addEventListener("click", (e) => {
    const b = e.target.closest("button[data-cancel]");
    if (b) { b.disabled = true; send({ type: "cancel", id: Number(b.dataset.cancel) }); }
  });
  $("cancel-all").addEventListener("click", () => send({ type: "cancel_all" }));

  function describe(o) {
    const sym = state.symbols[o.symbol] || "";
    const kind = o.kind === "limit" ? "" : ` ${o.kind.toUpperCase()}`;
    const px = o.kind === "market" ? "at market" : `@ ${fmtPx(o.price)}`;
    return `${o.side === "buy" ? "Buy" : "Sell"}${kind} ${fmtInt(o.qty)} ${sym} ${px}`;
  }

  function logEvent(ev) {
    let text, cls = "";
    if (ev.kind === "accepted") text = `Accepted: ${describe(ev.order)} (#${ev.order.id})`;
    else if (ev.kind === "fill") text = `Filled ${fmtInt(ev.qty)} @ ${fmtPx(ev.price)} on #${ev.order.id} (${ev.role === "maker" ? "your resting order was hit" : "you took liquidity"})`;
    else if (ev.kind === "cancelled") text = ev.reason === "cancelled"
      ? `Cancelled #${ev.order.id} (${fmtInt(ev.remaining)} unfilled)`
      : `#${ev.order.id}: ${ev.reason} (${fmtInt(ev.remaining)})`;
    else if (ev.kind === "rejected") { text = `Rejected: ${describe(ev.order)}: ${ev.reason}`; cls = "error"; }
    else if (ev.kind === "error") { text = ev.message; cls = "error"; }
    else return;

    state.activity.unshift({ t: Date.now() / 1000, text, cls });
    if (state.activity.length > 100) state.activity.pop();
    $("activity-empty").hidden = true;
    $("activity").innerHTML = state.activity.map((a) =>
      `<li><time>${clock(a.t)}</time><span class="${a.cls}">${esc(a.text)}</span></li>`).join("");

    const msg = $("msg");
    if (ev.kind === "error" || ev.kind === "rejected") { msg.textContent = text; msg.className = "msg error"; }
    else if (ev.kind === "accepted" || ev.kind === "fill") { msg.textContent = text; msg.className = "msg ok"; }
  }

  // ---------------------------------------------------------------- tabs
  document.querySelectorAll(".tabs [role=tab]").forEach((tab) => {
    tab.addEventListener("click", () => {
      document.querySelectorAll(".tabs [role=tab]").forEach((t) => {
        const on = t === tab;
        t.setAttribute("aria-selected", String(on));
        $("tab-" + t.dataset.tab).hidden = !on;
      });
    });
  });

  // ---------------------------------------------------------------- ticket
  const form = $("ticket");

  function updateSubmitLabel() {
    const side = form.side.value;
    const btn = $("submit");
    btn.textContent = `${side === "buy" ? "Buy" : "Sell"} ${state.symbols[state.sym] || ""}`;
    btn.className = "submit " + side;
  }

  function updatePriceField() {
    const market = form.kind.value === "market";
    form.price.disabled = market;
    $("price-field").classList.toggle("disabled", market);
  }

  function suggestPrice() {
    const b = state.books[state.sym];
    if (!b) return;
    const best = form.side.value === "buy" ? b.bids[0] : b.asks[0];
    const px = best ? best[0] : b.last;
    if (px) form.price.value = fmtPx(px);
  }

  form.addEventListener("change", (e) => {
    if (e.target.name === "side") { updateSubmitLabel(); if (!state.priceTouched) suggestPrice(); }
    if (e.target.name === "kind") updatePriceField();
  });
  form.price.addEventListener("input", () => { state.priceTouched = true; });

  form.addEventListener("submit", (e) => {
    e.preventDefault();
    const msg = $("msg");
    const kind = form.kind.value;
    const qty = Number(form.qty.value.replace(/[,\s]/g, ""));
    if (!Number.isInteger(qty) || qty < 1) { msg.textContent = "Enter a whole quantity of at least 1."; msg.className = "msg error"; return; }
    let price = 0;
    if (kind !== "market") {
      const v = Number(form.price.value.replace(/[$,\s]/g, ""));
      if (!(v > 0)) { msg.textContent = "Enter a price above zero, like 100.25."; msg.className = "msg error"; return; }
      price = Math.round(v * 100);
    }
    msg.textContent = "Sending…"; msg.className = "msg";
    send({ type: "order", symbol: state.sym, side: form.side.value, kind, price, qty });
  });

  updatePriceField();
  connect();
})();
