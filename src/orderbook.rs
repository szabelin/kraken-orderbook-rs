//! Orderbook using `rust_decimal::Decimal` for exact price-level matching.
//!
//! `Decimal` implements `Ord` natively — no `OrderedFloat` wrapper needed.
//! No f64 rounding: `0.1 + 0.2 == 0.3` exactly.

use rust_decimal::Decimal;
use serde::Serialize;
use std::collections::BTreeMap;

#[derive(Debug, Clone, Serialize)]
pub struct PriceLevel {
    pub price: Decimal,
    pub quantity: Decimal,
}

#[derive(Debug, Clone, Serialize)]
pub struct OrderbookLevels {
    pub bids: Vec<PriceLevel>,
    pub asks: Vec<PriceLevel>,
}

#[derive(Debug, Clone, Default)]
pub struct Orderbook {
    bids: BTreeMap<Decimal, Decimal>,
    asks: BTreeMap<Decimal, Decimal>,
}

impl Orderbook {
    pub fn new() -> Self {
        Self { bids: BTreeMap::new(), asks: BTreeMap::new() }
    }

    pub fn update_bid(&mut self, price: Decimal, quantity: Decimal) {
        if quantity.is_zero() { self.bids.remove(&price); }
        else { self.bids.insert(price, quantity); }
    }

    pub fn update_ask(&mut self, price: Decimal, quantity: Decimal) {
        if quantity.is_zero() { self.asks.remove(&price); }
        else { self.asks.insert(price, quantity); }
    }

    pub fn best_bid(&self) -> Option<Decimal> {
        self.bids.keys().next_back().copied()
    }

    pub fn best_ask(&self) -> Option<Decimal> {
        self.asks.keys().next().copied()
    }

    pub fn bid_count(&self) -> usize { self.bids.len() }
    pub fn ask_count(&self) -> usize { self.asks.len() }

    pub fn clear(&mut self) {
        self.bids.clear();
        self.asks.clear();
    }

    pub fn load_snapshot(&mut self, bids: Vec<(Decimal, Decimal)>, asks: Vec<(Decimal, Decimal)>) {
        self.clear();
        for (price, qty) in bids { self.update_bid(price, qty); }
        for (price, qty) in asks { self.update_ask(price, qty); }
    }

    /// Remove levels beyond `max_depth` from each side.
    pub fn trim(&mut self, max_depth: usize) {
        while self.bids.len() > max_depth {
            // Remove lowest (worst) bid
            if let Some(&price) = self.bids.keys().next() {
                self.bids.remove(&price);
            }
        }
        while self.asks.len() > max_depth {
            // Remove highest (worst) ask
            if let Some(&price) = self.asks.keys().next_back() {
                self.asks.remove(&price);
            }
        }
    }

    pub fn get_top_levels(&self, depth: usize) -> OrderbookLevels {
        let bids = self.bids.iter().rev().take(depth)
            .map(|(p, q)| PriceLevel { price: *p, quantity: *q }).collect();
        let asks = self.asks.iter().take(depth)
            .map(|(p, q)| PriceLevel { price: *p, quantity: *q }).collect();
        OrderbookLevels { bids, asks }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    fn dec(s: &str) -> Decimal { Decimal::from_str(s).unwrap() }

    #[test]
    fn test_empty() {
        let ob = Orderbook::new();
        assert_eq!(ob.best_bid(), None);
        assert_eq!(ob.best_ask(), None);
    }

    #[test]
    fn test_bid_ask() {
        let mut ob = Orderbook::new();
        ob.update_bid(dec("100.50"), dec("1.5"));
        ob.update_bid(dec("101.00"), dec("2.0"));
        ob.update_ask(dec("101.50"), dec("0.5"));
        assert_eq!(ob.best_bid(), Some(dec("101.00")));
        assert_eq!(ob.best_ask(), Some(dec("101.50")));
    }

    #[test]
    fn test_remove_on_zero() {
        let mut ob = Orderbook::new();
        ob.update_bid(dec("100"), dec("1"));
        ob.update_bid(dec("100"), Decimal::ZERO);
        assert_eq!(ob.best_bid(), None);
    }

    #[test]
    fn test_decimal_precision() {
        assert_eq!(dec("0.1") + dec("0.2"), dec("0.3")); // fails with f64
    }

    #[test]
    fn test_snapshot() {
        let mut ob = Orderbook::new();
        ob.update_bid(dec("50"), dec("1"));
        ob.load_snapshot(
            vec![(dec("100"), dec("1")), (dec("99"), dec("2"))],
            vec![(dec("101"), dec("1.5"))],
        );
        assert_eq!(ob.best_bid(), Some(dec("100")));
        assert_eq!(ob.best_ask(), Some(dec("101")));
    }

    #[test]
    fn test_get_top_levels_empty() {
        let ob = Orderbook::new();
        let levels = ob.get_top_levels(10);
        assert!(levels.bids.is_empty());
        assert!(levels.asks.is_empty());
    }

    #[test]
    fn test_get_top_levels_clamped() {
        let mut ob = Orderbook::new();
        ob.update_bid(dec("100"), dec("1"));
        ob.update_bid(dec("99"), dec("2"));
        // Request 10 levels but only 2 exist
        let levels = ob.get_top_levels(10);
        assert_eq!(levels.bids.len(), 2);
        // Best bid (highest) should be first
        assert_eq!(levels.bids[0].price, dec("100"));
        assert_eq!(levels.bids[1].price, dec("99"));
    }

    #[test]
    fn test_trim() {
        let mut ob = Orderbook::new();
        for i in 1..=10 {
            ob.update_bid(Decimal::from(i), dec("1"));
            ob.update_ask(Decimal::from(100 + i), dec("1"));
        }
        assert_eq!(ob.bid_count(), 10);
        assert_eq!(ob.ask_count(), 10);

        ob.trim(3);
        // Keeps top 3 bids (highest: 10, 9, 8) and top 3 asks (lowest: 101, 102, 103)
        assert_eq!(ob.bid_count(), 3);
        assert_eq!(ob.ask_count(), 3);
        assert_eq!(ob.best_bid(), Some(Decimal::from(10)));
        assert_eq!(ob.best_ask(), Some(Decimal::from(101)));
    }
}
