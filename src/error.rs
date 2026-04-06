//! Error types for Kraken WebSocket operations.

use thiserror::Error;

#[derive(Error, Debug)]
pub enum ExchangeError {
    #[error("WebSocket error: {0}")]
    WebSocketError(String),

    #[error("Parse error: {0}")]
    ParseError(String),

    #[error("Orderbook not synchronized")]
    NotSynchronized,
}
