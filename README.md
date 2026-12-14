# OrderFlow — Low-Latency Limit Order Book & Matching Engine (C++20)

A single-threaded, deterministic matching engine for **limit, market, IOC and FOK** orders. It has a price-time-priority order book, a pre-allocated order pool, O(1) cancels, an event-sourced journal with deterministic replay, and a TCP gateway that feeds the engine through **lock-free SPSC ring buffers**.

A [live web demo](#101-live-web-demo) puts a browser in front of it: a live order book where you can place orders and watch the engine match them.

[![CI](https://github.com/nasarwaljatin/OrderFlow/actions/workflows/ci.yml/badge.svg)](https://github.com/nasarwaljatin/OrderFlow/actions)

| Engine, 10M-command synthetic replay on one core | Result |
|---|---|
| Throughput | **10.7 M commands/sec** |
| Latency per command, p50 / p99 / p99.9 | **100 ns / 410 ns / 671 ns** |

| Micro-benchmarks (Google Benchmark) | Result |
|---|---|
| Add + cancel | 65 ns per pair (30.7 M ops/sec) |
| SPSC ring push + pop, single thread | 7.0 ns |

| Tests | Result |
|---|---|
| GoogleTest cases | **161**, including 51 differential-fuzz runs |
| Builds | GCC 13 and Clang 18 Release, plus ASan + UBSan; all pass |

<sub>Measured by CI on a GitHub-hosted `ubuntu-24.04` runner (4 vCPU, shared, no CPU pinning), GCC 13.3, Release build, at commit `018a5fe`. Shared runners are noisy, so expect some variation between runs. Every CI run re-measures these numbers and uploads them as the `benchmark-results` artifact. Full output is in [Benchmarks](#8-benchmarks).</sub>

---

## Table of contents
1. [Design goals](#1-design-goals)
2. [Quick start](#2-quick-start)
3. [Architecture](#3-architecture)
4. [Matching rules](#4-matching-rules)
5. [Design notes](#5-design-notes)
6. [Wire protocol](#6-wire-protocol)
7. [Testing](#7-testing)
8. [Benchmarks](#8-benchmarks)
9. [Project layout](#9-project-layout)
10. [Deployment](#10-deployment)
11. [Known limitations](#11-known-limitations)
12. [Roadmap](#12-roadmap)

---

## 1. Design goals

An exchange's matching engine keeps the **order book**: every outstanding buy (bid) and sell (ask) order. When a new order arrives, the engine decides whether it trades against resting orders, and at what price.

* **Determinism.** The same input sequence always produces the same output. That makes replay, auditing and testing possible.
* **Predictable latency.** Orders come from a pre-allocated pool, and the hash index is sized up front so it never rehashes mid-session. Heap use that remains on the hot path is listed under [Known limitations](#11-known-limitations).
* **Measure the tail.** Benchmarks report p99 and p99.9, not just averages.
* **Checked against a reference model.** The optimised engine is fuzzed against a deliberately naive engine, and their outputs must match after every command.

---

## 2. Quick start

### Prerequisites
* Linux. CI builds and tests on Ubuntu 24.04 with GCC 13.3 and Clang 18.1. macOS and Windows are not supported natively; on Windows, use WSL2 or Docker.
* A C++20 compiler, CMake ≥ 3.20 and git.
* GoogleTest and Google Benchmark are fetched by CMake at configure time, at pinned versions.

### Build and test
```bash
git clone https://github.com/nasarwaljatin/OrderFlow.git && cd OrderFlow
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j
ctest --test-dir build --output-on-failure -j      # 161 tests
```

CMake options:

| Option | Default | Meaning |
|---|---|---|
| `ORDERFLOW_BUILD_TESTS` | ON | GoogleTest suite |
| `ORDERFLOW_BUILD_BENCH` | ON | Google Benchmark + latency tool |
| `ORDERFLOW_NATIVE` | OFF | `-march=native` (faster, not portable) |
| `ORDERFLOW_WERROR` | ON | warnings are errors |
| `ORDERFLOW_SANITIZE` | OFF | AddressSanitizer + UndefinedBehaviorSanitizer |

### Run the benchmarks
```bash
./build/orderflow_latency --orders 10000000     # throughput + p50/p99/p99.9
./build/orderflow_bench                         # Google Benchmark micro-benchmarks
```

### Run the server and a client
```bash
# terminal 1
./build/orderflow_server --port 9000 --symbols 4 --journal orders.ofj

# terminal 2: 200k commands, up to 64 in flight, prints round-trip latency
./build/orderflow_client --port 9000 --orders 200000 --window 64

# after stopping the server (Ctrl-C): rebuild the book from the journal
./build/orderflow_replay orders.ofj --symbols 4
```
Or run `scripts/demo.sh`, which builds the project, runs all of the above, and replays the journal twice to show that the hashes match.

### Command-line reference

| Binary | Flags (defaults) |
|---|---|
| `orderflow_server` | `--port` (9000), `--symbols` (4, at most 65536), `--max-orders` (1048576), `--ring` (65536, a power of two), `--max-write-buffer` (67108864 bytes per client, at least 65536), `--journal PATH` (off), `--busy-spin`. Exits with code 2 and a usage message on an invalid value. |
| `orderflow_client` | `--host` (127.0.0.1), `--port` (9000), `--orders` (100000), `--window` (64), `--seed` (7), `--symbols` (4), `--id-offset` (0) |
| `orderflow_replay` | `FILE`, `--symbols` (4), `--max-orders` (1048576). Use the same values as the server that wrote the journal. |
| `orderflow_gen` | `--out` (workload.ofj), `--orders` (10000000), `--seed` (42), `--symbols` (4) |
| `orderflow_latency` | `--orders` (10000000), `--symbols` (4), `--journal FILE` (replay a file from `orderflow_gen` instead) |

Order ids are shared by all clients (see [Known limitations](#11-known-limitations)). When running several clients at once, give each a different `--id-offset`, such as `--id-offset 1000000000`, so their ids don't collide.

### Docker
```bash
docker compose up --build                  # server on localhost:9000, journal in the container
docker compose run --rm client             # 100k commands against it
```
The image build runs the whole test suite. If any test fails, no image is produced.

---

## 3. Architecture

```
                        orderflow_server process
 ┌──────────┐   TCP   ┌──────────────────┐  SPSC ring<Inbound>  ┌─────────────────────────┐
 │ client A │◀──────▶│                  │────────────────────▶│      Engine thread       │
 └──────────┘         │  Network thread  │                     │                         │
 ┌──────────┐   TCP   │  poll(), non-    │  SPSC ring<Outbound>│  MatchingEngine         │
 │ client B │◀──────▶│  blocking I/O,   │◀────────────────────│   ├─ OrderBook[symbol]  │
 └──────────┘         │  framing         │                     │   ├─ ObjectPool<Order>  │
                      └──────────────────┘   self-pipe wakeup   │   └─ OrderId → Order*   │
                               ▲  ◀──────────────────────────── │  JournalWriter (opt.)   │
                               │                                 └─────────────────────────┘
```

* **The engine thread owns all trading state.** It never touches a socket and never shares data through a mutex: its only links to the network thread are two lock-free rings. With `--journal`, it also does buffered file writes and calls `fflush` after each batch.
* **The network thread owns all sockets.** It splits each TCP byte stream into 32-byte frames, pushes `Command`s into the inbound ring, and moves `Event`s from the outbound ring into per-client write buffers.
* **Self-pipe wakeup.** After the engine pushes a batch of events, and whenever it finds the outbound ring full, it writes 1 byte to a pipe that the network thread `poll()`s on. Replies therefore go out immediately instead of waiting for a poll timeout, even when one command (a large sweep) produces more events than the ring holds.
* **Ownership.** The gateway records which connection submitted each live order. Trades are sent to *both* counterparties. A cancel for an order that another client owns is rejected with `UnknownOrder`, the same answer as for an id that doesn't exist.

The matching code (`OrderBook`, `MatchingEngine`) has no threads and does no I/O, so it can be unit-tested, fuzzed and benchmarked on its own. The `orderflow_core` library also contains the journal reader and writer, which do file I/O but are only used when you call them.

---

## 4. Matching rules

| Rule | Behaviour |
|---|---|
| Priority | **Price first, then time.** The best price matches first. At the same price, the oldest order matches first (FIFO). |
| Trade price | Always the **resting (maker)** order's price. An aggressive buy at 105 against an ask at 100 trades at 100. |
| **Limit** | Matches as far as its limit price allows. Any remainder **rests** on the book. |
| **Market** | Matches at any price; its price field is ignored. Any remainder is **cancelled** (`MarketNoLiquidity`). Never rests. |
| **IOC** | Matches up to its limit price. Any remainder is **cancelled** (`IocRemainder`). Never rests. |
| **FOK** | First checks that the *full* quantity is available within its limit. If it isn't, nothing trades and the order is cancelled (`FokUnfilled`). Never rests. |
| Cancel | Removes a resting order and reports its remaining quantity. The command must name the order's symbol. Unknown ids, already-filled orders and symbol mismatches are rejected with `UnknownOrder`. |
| Ids | Order ids must be unique among *live* orders across all symbols. An id can be reused once its order has left the book. |
| Capacity | `--max-orders` caps the number of resting orders. When the pool is full, new **limit** orders are rejected with `PoolExhausted`, even ones that would have filled completely. Market, IOC and FOK orders never rest, so they are still accepted. |

**Event sequence for a new order:** `Accepted` → zero or more `Trade` → at most one `Cancelled` (for an IOC, FOK or Market remainder). A command that fails validation produces a single `Rejected` and changes nothing.

---

## 5. Design notes

### 5.1 The order book data structure

```
bids_: std::map<Price, PriceLevel, std::greater<>>      asks_: std::map<Price, PriceLevel, std::less<>>
        begin() = best bid                                       begin() = best ask

  PriceLevel 101 ─▶ [Order#7] ⇄ [Order#12] ⇄ [Order#30]          ◀── intrusive doubly linked FIFO
  PriceLevel 100 ─▶ [Order#3] ⇄ [Order#9]                             (head = oldest = matched first)

  index_: unordered_map<OrderId, Order*>  ──▶ jump straight to any order for O(1) cancel
```

| Operation | Complexity | How |
|---|---|---|
| Best bid / ask | O(1) | `map.begin()` |
| Add | O(log L) | `try_emplace` finds or creates the level, then the order is appended at the tail |
| Cancel | O(1) average to find and unlink, + O(log L) if the level empties | hash index → intrusive `prev`/`next` |
| Match one fill | O(1) average | pop from the head of the best level, erase from the hash index |

*L* is the number of distinct price levels on that side of the book.

**Why intrusive lists?** The `prev`/`next` pointers live *inside* `Order`, so no separate list node is allocated. Given an `Order*` from the hash index, unlinking needs no search.

**Why `std::map` and not an array indexed by price?** A flat array (`levels[price - min_price]`) is faster, but it needs a bounded price band and a way to find the next non-empty level. `std::map` is simpler and works for any price. The flat array is on the [roadmap](#12-roadmap).

### 5.2 Memory: `ObjectPool<Order>`
Every `Order` slot is allocated once at startup. Free slots form a singly linked list threaded *through the unused slots themselves*, so the free list costs no extra memory. `acquire` and `release` are each a single pointer swap, so creating and destroying orders never calls `malloc`. The engine also calls `reserve()` on the hash index up front, so the index never rehashes while live orders stay within `--max-orders`.

Two standard containers still allocate on the hot path. `std::unordered_map` allocates a node for each resting order it indexes, and `std::map` allocates a node whenever a new price level appears. Replacing both is on the [roadmap](#12-roadmap).

### 5.3 Lock-free SPSC ring buffer
`SpscRing<T>` is a bounded queue for exactly **one producer thread and one consumer thread**:
* The producer writes only `tail_`, and the consumer writes only `head_`. No compare-and-swap is needed.
* The producer writes the slot first, then publishes it with a **release** store of `tail_`. The consumer's **acquire** load of `tail_` guarantees that it sees the slot's contents.
* `head_` and `tail_` sit on **separate 64-byte cache lines**. This prevents *false sharing*, where two cores keep invalidating the same cache line.
* Each side caches the other side's index, and re-reads the shared atomic only when the ring looks full or empty. This cuts cross-core traffic.
* The capacity is a power of two, so `idx & mask` replaces the slower `idx % capacity`.

### 5.4 Event sourcing and determinism
The engine's output depends only on its input sequence: it never reads clocks or random numbers. With `--journal`, the gateway appends each command to a binary journal (16-byte header, then 32-byte records) just before the engine processes it. That includes commands the engine then rejects. The only commands left out are cancels that the gateway itself refuses because the client doesn't own the order.

Replaying the journal rebuilds the same book and the same engine event stream. `orderflow_replay` prints an FNV-1a hash of every event, so two replays, or replays on two machines, can be compared with one line. Durability is limited; see [Known limitations](#11-known-limitations).

### 5.5 Threading model and back-pressure
* If the inbound ring is full, the network thread keeps the remaining commands in that connection's read buffer and tries again on its next loop. It never waits for the ring, because it is also the only thread that drains the outbound ring.
* Each connection's read buffer is capped at 64 KiB. At the cap the network thread stops reading that socket, so the kernel buffers fill and TCP flow control pushes back on the client.
* If the outbound ring is full, the engine waits for the network thread, which keeps draining it.
* Each connection's queue of unsent events is capped by `--max-write-buffer` (64 MiB by default). Once a client's unsent events pass a quarter of the cap, the gateway stops reading that client's commands until it catches up. A client that pipelines without reading is therefore slowed down by TCP rather than dropped.
* Fills on a client's resting orders are caused by other clients, so pausing reads can't slow them down. If they would push a client's queue past the full cap, the gateway disconnects that client as a slow consumer and counts it in `slow_consumer_disconnects`. The client's resting orders stay on the book.
* After 10,000 consecutive idle polls, the engine thread sleeps 50 µs between polls. With `--busy-spin` it never sleeps, which gives the lowest latency at the cost of 100% of one core.

---

## 6. Wire protocol

All messages are fixed-size, 32 bytes, in host byte order (little-endian on x86 and ARM). A fixed size makes framing trivial: read 32 bytes and `memcpy` them into the struct. Padding bytes should be zero.

**Client → server: `Command`**

| Offset | Size | Field |
|---|---|---|
| 0 | 1 | type (0 New, 1 Cancel) |
| 1 | 1 | side (0 Buy, 1 Sell) |
| 2 | 1 | order_type (0 Limit, 1 Market, 2 IOC, 3 FOK) |
| 3 | 1 | padding |
| 4 | 2 | symbol |
| 6 | 2 | padding |
| 8 | 4 | qty |
| 12 | 4 | padding |
| 16 | 8 | order id |
| 24 | 8 | price (integer ticks) |

A Cancel uses only `type`, `symbol` and `order id`.

**Server → client: `Event`**

| Offset | Size | Field |
|---|---|---|
| 0 | 1 | type (0 Accepted, 1 Rejected, 2 Trade, 3 Cancelled) |
| 1 | 1 | reason (table below) |
| 2 | 2 | symbol |
| 4 | 4 | qty: order qty (Accepted, Rejected), traded qty (Trade), remaining qty (Cancelled) |
| 8 | 8 | order id (the taker, for trades) |
| 16 | 8 | maker id (trades only) |
| 24 | 8 | price (trades only) |

**Reason codes**

| Code | Name | Sent with |
|---|---|---|
| 0 | `None` | Accepted, Trade |
| 1 | `DuplicateId` | Rejected: the id belongs to a live order |
| 2 | `UnknownOrder` | Rejected: cancel of an unknown, filled, other client's or wrong-symbol order |
| 3 | `InvalidQty` | Rejected: qty is 0 |
| 4 | `InvalidPrice` | Rejected: price ≤ 0 on a non-market order |
| 5 | `UnknownSymbol` | Rejected: symbol ≥ `--symbols` |
| 6 | `PoolExhausted` | Rejected: limit order while the order pool is full |
| 7 | `UserCancel` | Cancelled by the client |
| 8 | `IocRemainder` | Cancelled: unfilled part of an IOC |
| 9 | `FokUnfilled` | Cancelled: FOK that could not fill completely |
| 10 | `MarketNoLiquidity` | Cancelled: unfilled part of a market order |

Prices are **integer ticks**, never floating point, so every price is exact.

---

## 7. Testing

```bash
ctest --test-dir build --output-on-failure      # or: ./build/orderflow_tests --gtest_brief=1
```

| Suite | Count | What it covers |
|---|---|---|
| `BookTest` | 39 | resting, best prices, depth, price-time priority, sweeps, cancels at head/middle/tail, multi-symbol isolation |
| `OrderTypeTest` | 20 | IOC, Market and FOK on both sides, including FOK leaving the book untouched |
| `ValidationTest` + `SmallPoolTest` | 17 | every rejection path, pool exhaustion and slot recycling |
| `ObjectPool` | 7 | allocator correctness under churn |
| `SpscRing` | 8 | FIFO order, wrap-around, full/empty, a **2-thread stress test with 2M items** |
| `Journal` + `Workload` | 9 | round-trip, corruption detection, **replay determinism**, rebuilt book matches the live one |
| `GatewayTest` + `GatewayBackpressure` + `GatewayConfigValidation` | 10 | real TCP: acks, trades reaching both sides, ownership checks, split frames, pipelining, a 20k-command burst through 64-slot rings without stalling, a client that reads late being slowed rather than dropped, a slow consumer being disconnected, and rejection of invalid settings |
| `DifferentialFuzz` + `DifferentialFuzzLong` | 51 | 50 seeds × 5k commands, plus one 100k-command run, against `ReferenceEngine` |

**Differential fuzzing** is the most valuable test here. `tests/reference_book.hpp` is a deliberately naive engine: one flat vector, with the best order found by linear scan, simple enough to check by eye. Random adversarial command streams go to both engines: a tight price band (constant crossing), every order type, zero quantities, bad prices, unknown symbols, duplicate ids and cancels of dead ids. After every command, the two event streams must be identical. Deliberately breaking the cancel-unlink code makes all 51 fuzz tests fail.

CI runs the suite in three builds on every push: GCC Release, Clang Release, and a Debug build with AddressSanitizer + UndefinedBehaviorSanitizer. To run the sanitizer build locally:
```bash
cmake -S . -B build-asan -DCMAKE_BUILD_TYPE=Debug -DORDERFLOW_SANITIZE=ON -DORDERFLOW_BUILD_BENCH=OFF
cmake --build build-asan -j && ctest --test-dir build-asan --output-on-failure -j
```

---

## 8. Benchmarks

Unless noted otherwise, the numbers in this section come from the CI `Benchmarks` job at commit `018a5fe`. It ran on a GitHub-hosted `ubuntu-24.04` runner (4 vCPU, shared, CPU frequency scaling off), with GCC 13.3 and a Release build. Each CI run uploads fresh numbers as the `benchmark-results` artifact.

### 8.1 Engine latency and throughput (`orderflow_latency`)
The workload is 10M synthetic commands across 4 symbols, generated with a fixed seed. The generator aims for 58% limit, 6% IOC, 3% market and 3% FOK orders, with the rest cancels. It also forces extra cancels whenever its list of cancel candidates (limit orders it has sent and not yet cancelled, whether or not they have filled) passes 200k, so the stream actually contains 55.8% new orders and 44.2% cancels. About 70% of the cancels target orders that have already filled, and those are rejected with `UnknownOrder`.

```
throughput: 10.74 M commands/s  (0.931 s total)
events: accepted=5578245 rejected=3089107 trades=3814804 cancelled=1665338  resting at end=59700
all commands  n=10000000  mean=118.7ns  p50=100  p90=211  p99=410  p99.9=671  max=45646 (ns)
new orders    n=5578245   mean=127.3ns  p50=110  p90=220  p99=430  p99.9=682  max=35947 (ns)
cancels       n=4421755   mean=107.8ns  p50=60   p90=201  p99=370  p99.9=642  max=45646 (ns)
```
The **max** comes from OS preemption on a shared machine. Pinning the process to an isolated core (`taskset -c 3`) shrinks it.

> Methodology: Pass 1 has no timing inside the loop, so it measures pure throughput. Pass 2 timestamps every `process()` call with `steady_clock`, which adds roughly 20–40 ns per sample, so the latencies above slightly *over*-state the true cost.

### 8.2 Micro-benchmarks (`orderflow_bench`, Google Benchmark)
| Benchmark | Time per iteration | Throughput |
|---|---|---|
| `BM_AddCancel` (add a passive order, cancel it) | 65.2 ns | 30.7 M ops/s |
| `BM_AddAndMatch` (add a maker, fill it with a taker) | 83.6 ns | 23.9 M ops/s |
| `BM_SweepLevels/1` (one order sweeps 1 level) | 732 ns | 1.4 M fills/s |
| `BM_SweepLevels/10` | 1,025 ns | 9.7 M fills/s |
| `BM_SweepLevels/100` | 4,214 ns | 23.7 M fills/s |
| `BM_ReplayWorkload/1000000` (mixed workload) | 85.4 ms | 11.7 M commands/s |
| `BM_SpscPushPop` (single thread) | 6.99 ns | 143 M ops/s |

### 8.3 End-to-end over TCP (`orderflow_client`, loopback)
CI doesn't run this one. These numbers were measured on a shared 2-vCPU cloud VM (Intel Xeon @ 2.10 GHz, GCC 13) with the client and server on the same machine.

| Mode | Throughput | Round-trip p50 | Round-trip p99 |
|---|---|---|---|
| window 64 (pipelined) | ~220k cmd/s | 203 µs | 371 µs |
| window 1, default (sleeping engine) | ~8k cmd/s | 138 µs | 210 µs |
| window 1, `--busy-spin` | not measured | 25 µs | 83 µs |

The kernel TCP stack and thread wake-ups dominate the round trip; matching takes well under 1 µs. Kernel-bypass networking (DPDK, OpenOnload) is the usual way to remove that cost.

---

## 9. Project layout
```
OrderFlow/
├── include/orderflow/
│   ├── types.hpp            # Command, Event, enums - 32-byte PODs
│   ├── object_pool.hpp      # fixed-capacity free-list allocator
│   ├── order_book.hpp       # single-symbol book interface
│   ├── matching_engine.hpp  # multi-symbol engine + validation
│   ├── event_sink.hpp       # output interface: Vector/Counting/Hashing/Tee sinks
│   ├── spsc_ring.hpp        # lock-free single-producer/single-consumer queue
│   ├── journal.hpp          # binary journal writer/reader + replay()
│   ├── workload.hpp         # reproducible synthetic order-flow generator
│   └── latency_recorder.hpp # percentile reporting
├── src/                     # order_book.cpp, matching_engine.cpp, journal.cpp
├── gateway/                 # gateway.hpp/.cpp (network + engine threads), main.cpp
├── tools/                   # client.cpp (load + RTT), gen_workload.cpp, replay.cpp
├── tests/                   # 8 test files + reference_book.hpp + test_helpers.hpp
├── bench/                   # bench_engine.cpp (Google Benchmark), latency_bench.cpp
├── web/                     # live web demo: bridge.py, static/ page, Dockerfile, smoke_test.py
├── scripts/demo.sh          # build, run server + client, replay the journal twice
├── Dockerfile, docker-compose.yml
├── render.yaml              # Render Blueprint for the web demo
└── .github/workflows/ci.yml # gcc + clang, sanitizers, benchmarks, docker, web demo, GHCR publish
```

---

## 10. Deployment

### 10.1 Live web demo

`web/` holds a page with a live order book, a price chart and a trade tape, where visitors can place limit, IOC, FOK and market orders.

```
browser ──WebSocket, JSON──▶ web/bridge.py ──TCP, 32-byte commands──▶ orderflow_server
```

* The bridge (Python, aiohttp) starts `orderflow_server` in the same container and keeps one TCP connection to it. Every order goes through that connection: the visitors' and those of the simulated market makers and traders that keep the book moving. The gateway reports each order's events to the connection that owns it, so this one connection sees every event, and the bridge rebuilds the depth on the page from them. All matching happens in the engine.
* Visitors are limited to 5 orders a second, 20 resting orders, quantities up to 10,000 and limit prices within 20% of the market. A visitor's resting orders are cancelled when they close the page.
* The round-trip figure on the page includes Python and the WebSocket hop. It is not a measure of the engine.

**Run it locally:**
```bash
docker build -f web/Dockerfile -t orderflow-web .
docker run --rm -p 8080:8080 orderflow-web      # then open http://localhost:8080
```

**Deploy it on Render's free plan.** `render.yaml` is a Render Blueprint. On render.com, choose **New → Blueprint**, pick this repository and apply. Render builds `web/Dockerfile`, serves the page over HTTPS, and redeploys on every push to `main`. A free instance sleeps after 15 minutes without visitors and takes about a minute to wake, and the book starts empty after each wake: nothing is stored.

CI's **Web demo** job builds the image and runs `web/smoke_test.py` inside it against the real server. The test checks that quotes and trades appear, a limit order rests and cancels, an IOC order fills, a price far from the market is refused, a visitor's orders are cancelled when they disconnect, and the container stops cleanly on `SIGTERM`.

### 10.2 Raw TCP server on a VM

The server speaks a raw 32-byte binary protocol over TCP, so serving it directly needs a host that exposes a plain TCP port, such as a small VM. HTTP-only platforms won't work for this.

**Image.** Every push to `main` that passes the GCC, Clang and sanitizer jobs publishes `ghcr.io/nasarwaljatin/orderflow:latest` (and `:<commit-sha>`) to GitHub Container Registry. The image is public, so no login is needed to pull it. Building the image runs the full test suite, so every published image has passed it.

**Run it on a VM** (EC2, GCP, Oracle Cloud, or any Linux box with Docker):
```bash
docker run -d --name orderflow --restart unless-stopped -p 9000:9000 \
  -v orderflow-data:/home/orderflow \
  ghcr.io/nasarwaljatin/orderflow:latest \
  --port 9000 --symbols 4 --journal /home/orderflow/orders.ofj
```
The protocol has no authentication or encryption. Open port 9000 only to your own IP in the firewall or security group.

**Drive it from your machine:**
```bash
docker run --rm --entrypoint orderflow_client ghcr.io/nasarwaljatin/orderflow:latest \
  --host <vm-ip> --port 9000 --orders 200000 --window 64
```

**Benchmark on the VM** (pinned to one core to cut scheduler noise):
```bash
docker run --rm --cpuset-cpus 1 --entrypoint orderflow_latency ghcr.io/nasarwaljatin/orderflow:latest --orders 10000000
```

**Replay the journal** after stopping the server. The server opens the journal with mode `wb`, so restarting it with the same `--journal` path **overwrites** the file: copy it first if you want to keep it.
```bash
docker stop orderflow
docker run --rm -v orderflow-data:/home/orderflow --entrypoint orderflow_replay \
  ghcr.io/nasarwaljatin/orderflow:latest /home/orderflow/orders.ofj --symbols 4
```

---

## 11. Known limitations

* **No authentication or encryption.** Anyone who can reach the port can trade.
* **One order-id space for all clients.** A client that reuses another client's live id gets `DuplicateId`, which also reveals that the id is live. Use `--id-offset` to keep clients apart.
* **Orders outlive their connection.** When a client disconnects, its resting orders stay on the book, and nobody can cancel them. There is no cancel-on-disconnect.
* **Limited durability.** The journal is flushed to the OS after each batch but never `fsync`ed, so a machine crash can lose the latest commands. A record cut short by a crash makes `orderflow_replay` stop with a "truncated journal record" error instead of replaying everything before it. The journal does not record which connection sent each command, so replay restores the book but not order ownership.
* **Some heap allocation on the hot path.** The order index (`std::unordered_map`) allocates a node for each resting order, and the price-level maps (`std::map`) allocate a node for each new level.
* **Linux only.** The gateway and client use POSIX sockets and `MSG_NOSIGNAL`.

---

## 12. Roadmap
* **Flat price-level array**: replace `std::map` with `levels[price - base]` plus a best-price cursor, for O(1) adds and no allocation for new levels.
* **Open-addressing order index**: replace `std::unordered_map` with a pre-sized flat hash table, for no allocation per order.
* **Gateway hardening**: cancel-on-disconnect, per-client id namespaces, and authentication.
* **Durability**: a configurable `fsync` policy, sequence numbers, and replay that recovers everything up to a torn final record.
* **Snapshots**: periodically serialise the book, so replay can start from a snapshot instead of from zero.
* **Market-data feed**: publish top-of-book or L2 depth updates over UDP multicast.
* **Order modify** (cancel/replace), keeping or losing queue priority according to exchange rules.
* **Self-trade prevention**: stop a client's buy from matching its own resting sell.
* **Core pinning and `isolcpus`**, huge pages, and an HDR histogram for latency recording.
* **Python bindings** (pybind11), so [QuantBacktester](https://github.com/nasarwaljatin/QuantBacktester) can backtest against a real matching engine.

---

## License
MIT. See [LICENSE](LICENSE).
