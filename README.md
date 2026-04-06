# kraken-rest-ws

Experimenting with Rust and Kraken's market data APIs. The `kraken-async-rs` crate is impressive — Kraken's WebSocket v2 sends the full orderbook snapshot as the first message on subscription, so there's no need to juggle a separate REST snapshot fetch with buffered WebSocket events like you'd have to on Binance. Subscribe, get your snapshot, apply deltas. That's it.

This repo is the result: a real-time BTC/USD L2 orderbook with a browser-based pricing ladder.

![Rust](https://img.shields.io/badge/Rust-2021-orange)
![License](https://img.shields.io/badge/license-MIT-blue)

## What it does

```
Kraken WS v2 ──snapshot+updates──▶ BTreeMap orderbook ──▶ REST API ──▶ Browser ladder
                                   (rust_decimal)         (actix-web)    (polling @ 100ms)
```

- **Snapshot-first sync** — no REST+WS reconciliation, no sequence ID stitching. Kraken handles it cleanly.
- **Exact arithmetic** — prices stored as `rust_decimal::Decimal`, not `f64`. No floating-point drift.
- **Tick size** — Kraken's minimum price increment for BTC/USD is $0.10 (`pair_decimals: 1`). You can't place orders at finer granularity than that.
- **Auto-reconnect** — 30-second heartbeat timeout detects dead connections; reconnects with 5-second backoff.

**Not implemented:** Kraken sends a CRC32 checksum on every book update for verifying your local copy matches the exchange's. This repo ignores it — if the local book silently drifts from the exchange (e.g., a missed or malformed update), there's no detection until the heartbeat timeout triggers a reconnect and fresh snapshot. For a production system you'd want to verify the checksum and force a resync on mismatch.

## Quick start

```bash
cargo run
# Open http://localhost:9090
```

No API keys needed — uses Kraken's public market data feed. The UI polls the REST API at 100ms intervals for near-real-time display. Adjust via query params:

```
http://localhost:9090/?depth=20&interval=500
```

## API

| Endpoint | Description |
|---|---|
| `GET /` | Browser-based orderbook ladder |
| `GET /api/orderbook?depth=15` | JSON orderbook snapshot (1–50 levels) |
| `GET /api/status` | Connection state (`live`, `syncing`, `disconnected`) |
| `GET /health` | Health check |

### Example

```bash
curl localhost:9090/api/orderbook?depth=3
```

```json
{
  "exchange": "kraken",
  "mid_price": "67355.5",
  "best_bid": "67355.5",
  "best_ask": "67355.6",
  "bids": [
    { "price": "67355.5", "quantity": "0.34952299" },
    { "price": "67355.4", "quantity": "0.01510000" },
    { "price": "67354.9", "quantity": "0.07456000" }
  ],
  "asks": [
    { "price": "67355.6", "quantity": "0.07316000" },
    { "price": "67355.7", "quantity": "0.14604218" },
    { "price": "67356.1", "quantity": "0.02390072" }
  ]
}
```

## Architecture

```
src/
├── main.rs        # actix-web server, routes, logging (stdout + file)
├── kraken.rs      # WebSocket v2 client, subscription, message parsing
├── orderbook.rs   # BTreeMap-based L2 orderbook with unit tests
└── error.rs       # Error types (thiserror)
static/
└── index.html     # Self-contained trading ladder UI (embedded at compile time, no user input — display only)
```

### WebSocket sync flow

```
1. Connect to wss://ws.kraken.com/v2
2. Subscribe: { method: "subscribe", params: { channel: "book", symbol: ["BTC/USD"], depth: 25 } }
3. Receive snapshot → load_snapshot() clears and loads BTreeMap
4. Receive updates  → update_bid/update_ask (qty=0 removes the level)
5. Trim to 25 levels per side after each update
6. On timeout or error → reconnect with 5s backoff
```

Kraken sends the full snapshot as the first message after subscribing — no separate REST fetch or sequence reconciliation needed.

### Design decisions

**Why raw book parsing instead of `kraken-async-rs` for book data?**
`kraken-async-rs` v0.14 uses `#[serde(deny_unknown_fields)]` on the `Orderbook` snapshot struct — if Kraken adds any new field to the snapshot payload, deserialization fails silently. Updates (`OrderbookUpdate`) don't have this restriction, but we use our own tolerant parser for both to keep it uniform. Subscription and control messages still use the crate's typed API.

**Why `BTreeMap`?**
Keeps prices sorted — `best_bid()` is O(log n) via `.keys().next_back()`, and `get_top_levels(n)` is a single iterator scan with no sorting step. At 25 levels, log n is negligible.

Interesting note: Rust's `BTreeMap` does not cache min/max, so `first_key_value()` / `last_key_value()` walk from root to leaf every time. Java's `TreeMap` and C++'s `std::map` cache `begin()`/`end()` iterators for faster access. There was a [proposal](https://internals.rust-lang.org/t/btreemap-constant-time-first-last-iterators/12101) to add this to Rust, but it was never implemented. At 25 levels the tree is 2-3 nodes deep (~8ns per lookup), so it's a non-factor here — but worth knowing if you're working with larger orderbooks.

**Why `Decimal` over `f64`?**
Price levels must match exactly for updates and removals. With `f64`, `0.1 + 0.2 != 0.3` — phantom levels appear and removals silently miss. With `Decimal`, arithmetic is exact. The orderbook tests verify this.

## Configuration

Constants in `src/kraken.rs`:

| Constant | Default | Description |
|---|---|---|
| `SYMBOL` | `BTC/USD` | Trading pair |
| `WS_DEPTH` | `25` | L2 depth subscription |
| `HEARTBEAT_TIMEOUT` | `30s` | Reconnect if no data received |
| `RECONNECT_DELAY` | `5s` | Backoff between reconnection attempts |

Server in `src/main.rs`:

| Constant | Default |
|---|---|
| `SERVER_HOST` | `0.0.0.0` |
| `SERVER_PORT` | `9090` |

## Logging

Logs to both stdout and `logs/kraken.log`. Control verbosity with `RUST_LOG`:

```bash
RUST_LOG=debug cargo run          # spread on every tick, all messages
RUST_LOG=info cargo run           # connections, syncs, warnings
RUST_LOG=warn cargo run           # errors and crossed-book warnings only
```

## Tests

```bash
cargo test
```

Covers orderbook insert, update, removal on zero qty, snapshot loading, depth trimming, and decimal precision.

## Dependencies

| Crate | Purpose |
|---|---|
| `actix-web` | HTTP server |
| `tokio` | Async runtime |
| `tokio-tungstenite` | WebSocket client |
| `kraken-async-rs` | Typed Kraken WS v2 subscription messages |
| `rust_decimal` | Exact decimal arithmetic for prices/quantities |
| `futures-util` | `SinkExt`/`StreamExt` for WS message iteration |
| `tracing` | Structured logging |
| `tracing-appender` | File-based log output |
| `thiserror` | Error type derivation |
| `chrono` | Timestamps |

## Contributing

This is a personal experimentation repo, but issues and PRs are welcome.

## Code review

README accuracy, code quality, and design decisions were validated through a multi-round consensus process using [llm-consensus-rs](https://github.com/sergeyzabelin/llm-consensus-rs) — an LLM consensus server that gets independent reviews from ChatGPT and Grok. Approved at round 4 with a 0.99 average score.

## License

MIT
