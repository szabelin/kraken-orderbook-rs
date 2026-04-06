//! Kraken WebSocket v2 L2 orderbook client.
//!
//! 1. Connect to `wss://ws.kraken.com/v2`
//! 2. Subscribe to `book` channel → first message is the full snapshot
//! 3. Apply incremental updates (qty=0 removes the level)
//! 4. Reconnect on error with backoff

use futures_util::{SinkExt, StreamExt};
use kraken_async_rs::wss::{BookSubscription, Message, WssMessage};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::RwLock;
use tokio_tungstenite::{connect_async, tungstenite::Message as TungsteniteMessage};
use tracing::{debug, info, warn};

use crate::error::ExchangeError;
use crate::orderbook::{Orderbook, PriceLevel};

const WS_URL: &str = "wss://ws.kraken.com/v2";
const SYMBOL: &str = "BTC/USD";
const WS_DEPTH: i32 = 25;
const RECONNECT_DELAY: Duration = Duration::from_secs(5);
const HEARTBEAT_TIMEOUT: Duration = Duration::from_secs(30);

// ---------------------------------------------------------------------------
// Raw book types — tolerant of new fields Kraken may add
// (kraken-async-rs v0.14 rejects snapshots with deny_unknown_fields)
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
struct RawBookMessage {
    channel: Option<String>,
    #[serde(rename = "type")]
    msg_type: Option<String>,
    data: Option<Vec<RawBookData>>,
}

#[derive(Debug, Deserialize)]
struct RawBookData {
    bids: Option<Vec<RawBidAsk>>,
    asks: Option<Vec<RawBidAsk>>,
}

/// Parse price/qty from JSON numbers via their string representation
/// to avoid f64 precision loss. Kraken sends `"price": 67980.7` as a
/// JSON number — we grab the raw text form and parse to Decimal directly.
#[derive(Debug, Deserialize)]
struct RawBidAsk {
    #[serde(deserialize_with = "decimal_from_json_number")]
    price: Decimal,
    #[serde(deserialize_with = "decimal_from_json_number")]
    qty: Decimal,
}

fn decimal_from_json_number<'de, D>(deserializer: D) -> Result<Decimal, D::Error>
where
    D: serde::Deserializer<'de>,
{
    use serde::de::Error;
    let v = serde_json::Value::deserialize(deserializer)?;
    match &v {
        serde_json::Value::Number(n) => {
            // Use the JSON number's string representation — exact, no f64 round-trip
            n.to_string().parse::<Decimal>().map_err(D::Error::custom)
        }
        serde_json::Value::String(s) => {
            s.parse::<Decimal>().map_err(D::Error::custom)
        }
        _ => Err(D::Error::custom("expected number or string")),
    }
}

// ---------------------------------------------------------------------------
// API response types
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize)]
pub struct OrderbookDepth {
    pub exchange: String,
    pub mid_price: Decimal,
    pub best_bid: Decimal,
    pub best_ask: Decimal,
    pub bids: Vec<PriceLevel>,
    pub asks: Vec<PriceLevel>,
}

// ---------------------------------------------------------------------------
// Sync state
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SyncState {
    Disconnected,
    WaitingSnapshot,
    Synchronized,
}

pub struct KrakenState {
    pub orderbook: Orderbook,
    pub sync_state: SyncState,
    pub last_updated_at: Instant,
}

impl Default for KrakenState {
    fn default() -> Self {
        Self {
            orderbook: Orderbook::new(),
            sync_state: SyncState::Disconnected,
            last_updated_at: Instant::now(),
        }
    }
}

// ---------------------------------------------------------------------------
// KrakenWsExchange
// ---------------------------------------------------------------------------

/// Real-time L2 orderbook via Kraken WebSocket v2.
pub struct KrakenWsExchange {
    state: Arc<RwLock<KrakenState>>,
}

impl KrakenWsExchange {
    pub async fn new() -> Result<Self, ExchangeError> {
        let state = Arc::new(RwLock::new(KrakenState::default()));
        let exchange = Self { state: state.clone() };
        tokio::spawn(async move { ws_sync_loop(state).await });
        Ok(exchange)
    }

    pub fn sync_state_label(&self) -> &'static str {
        match self.state.try_read() {
            Ok(s) => match s.sync_state {
                SyncState::Disconnected => "disconnected",
                SyncState::WaitingSnapshot => "syncing",
                SyncState::Synchronized => "live",
            },
            Err(_) => "unknown",
        }
    }

    pub async fn get_orderbook(&self, depth: usize) -> Result<OrderbookDepth, ExchangeError> {
        let s = self.state.read().await;
        if s.sync_state != SyncState::Synchronized {
            return Err(ExchangeError::NotSynchronized);
        }

        let levels = s.orderbook.get_top_levels(depth);
        let best_bid = levels.bids.first().map(|l| l.price).unwrap_or(Decimal::ZERO);
        let best_ask = levels.asks.first().map(|l| l.price).unwrap_or(Decimal::ZERO);
        let mid_price = if !best_bid.is_zero() && !best_ask.is_zero() {
            (best_bid + best_ask) / Decimal::TWO
        } else {
            Decimal::ZERO
        };

        Ok(OrderbookDepth {
            exchange: "kraken".into(),
            mid_price,
            best_bid,
            best_ask,
            bids: levels.bids,
            asks: levels.asks,
        })
    }
}

// ---------------------------------------------------------------------------
// WebSocket sync loop
// ---------------------------------------------------------------------------

async fn ws_sync_loop(state: Arc<RwLock<KrakenState>>) {
    let mut attempt: u64 = 0;
    loop {
        attempt += 1;
        {
            let mut s = state.write().await;
            s.sync_state = SyncState::Disconnected;
            s.orderbook.clear();
        }

        match ws_single_connection(state.clone()).await {
            Ok(()) => {
                info!("Kraken WS closed normally (attempt {})", attempt);
                attempt = 0;
            }
            Err(e) => warn!("Kraken WS error (attempt {}): {}", attempt, e),
        }

        {
            let mut s = state.write().await;
            s.sync_state = SyncState::Disconnected;
        }
        info!("Reconnecting in {}s...", RECONNECT_DELAY.as_secs());
        tokio::time::sleep(RECONNECT_DELAY).await;
    }
}

async fn ws_single_connection(state: Arc<RwLock<KrakenState>>) -> Result<(), ExchangeError> {
    info!("Connecting to Kraken WebSocket v2...");

    let (ws_stream, _) = connect_async(WS_URL)
        .await
        .map_err(|e| ExchangeError::WebSocketError(e.to_string()))?;
    let (mut ws_write, mut ws_read) = ws_stream.split();

    info!("Connected");

    // Subscribe using kraken-async-rs typed Message
    let mut sub = BookSubscription::new(vec![SYMBOL.to_string()]);
    sub.depth = Some(WS_DEPTH);
    sub.snapshot = Some(true);

    let req = Message::new_subscription(sub, 1);
    let json = serde_json::to_string(&req)
        .map_err(|e| ExchangeError::ParseError(e.to_string()))?;

    ws_write
        .send(TungsteniteMessage::Text(json.into()))
        .await
        .map_err(|e| ExchangeError::WebSocketError(e.to_string()))?;

    info!("Subscribed to book channel (depth={})", WS_DEPTH);

    {
        let mut s = state.write().await;
        s.sync_state = SyncState::WaitingSnapshot;
    }

    loop {
        let msg = match tokio::time::timeout(HEARTBEAT_TIMEOUT, ws_read.next()).await {
            Ok(Some(Ok(m))) => m,
            Ok(Some(Err(e))) => {
                warn!("WS recv error: {:?}", e);
                break;
            }
            Ok(None) => break, // stream ended
            Err(_) => {
                warn!("No data for {}s — reconnecting", HEARTBEAT_TIMEOUT.as_secs());
                break;
            }
        };

        let text = match msg {
            TungsteniteMessage::Text(t) => t.to_string(),
            TungsteniteMessage::Binary(b) => {
                match String::from_utf8(b.to_vec()) {
                    Ok(s) => s,
                    Err(_) => continue,
                }
            }
            TungsteniteMessage::Ping(data) => {
                let _ = ws_write.send(TungsteniteMessage::Pong(data)).await;
                continue;
            }
            TungsteniteMessage::Close(_) => break,
            _ => continue,
        };

        // Route non-book messages via kraken-async-rs typed parsing
        match serde_json::from_str::<WssMessage>(&text) {
            Ok(WssMessage::Method(m)) => { debug!("Method: {:?}", m); continue; }
            Ok(WssMessage::Error(e)) => { warn!("WS error: {:?}", e); continue; }
            _ => {}
        }

        // Handle book messages with our own tolerant parser
        if let Err(e) = handle_book_message(&state, &text).await {
            debug!("Skipped message: {}", e);
        }
    }

    Ok(())
}

async fn handle_book_message(
    state: &Arc<RwLock<KrakenState>>,
    text: &str,
) -> Result<(), ExchangeError> {
    let msg: RawBookMessage = serde_json::from_str(text)
        .map_err(|_| ExchangeError::ParseError("Not a book message".into()))?;

    if msg.channel.as_deref() != Some("book") {
        return Ok(());
    }

    let data = msg.data
        .ok_or_else(|| ExchangeError::ParseError("Missing data".into()))?;
    let msg_type = msg.msg_type.as_deref().unwrap_or("");

    for book in &data {
        let bids: Vec<(Decimal, Decimal)> = book.bids.as_ref()
            .map(|levels| levels.iter().map(|ba| (ba.price, ba.qty)).collect())
            .unwrap_or_default();
        let asks: Vec<(Decimal, Decimal)> = book.asks.as_ref()
            .map(|levels| levels.iter().map(|ba| (ba.price, ba.qty)).collect())
            .unwrap_or_default();

        match msg_type {
            "snapshot" => {
                let mut s = state.write().await;
                s.orderbook.load_snapshot(bids, asks);
                s.sync_state = SyncState::Synchronized;
                s.last_updated_at = Instant::now();
                info!(
                    "Synchronized: best_bid={:?} best_ask={:?}",
                    s.orderbook.best_bid(),
                    s.orderbook.best_ask()
                );
            }
            "update" => {
                let mut s = state.write().await;
                for (price, qty) in &bids {
                    s.orderbook.update_bid(*price, *qty);
                }
                for (price, qty) in &asks {
                    s.orderbook.update_ask(*price, *qty);
                }
                s.orderbook.trim(WS_DEPTH as usize);
                s.last_updated_at = Instant::now();

                if let (Some(bb), Some(ba)) = (s.orderbook.best_bid(), s.orderbook.best_ask()) {
                    let spread = ba - bb;
                    let mid = (ba + bb) / Decimal::TWO;
                    let spread_bps = if !mid.is_zero() {
                        spread * Decimal::from(10_000) / mid
                    } else {
                        Decimal::ZERO
                    };
                    debug!(
                        "spread=${} ({:.1}bps) bid={} ask={} levels={}b/{}a",
                        spread, spread_bps, bb, ba,
                        s.orderbook.bid_count(), s.orderbook.ask_count()
                    );
                    if spread < Decimal::ZERO {
                        warn!("CROSSED: bid={} > ask={} spread={}", bb, ba, spread);
                    }
                }
            }
            _ => {}
        }
    }

    Ok(())
}
