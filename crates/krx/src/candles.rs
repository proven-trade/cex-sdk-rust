//! Candles in several parts.

use cex_core::{Candle, Timestamp};

/// Collects candles part by part, from new to old.
pub struct Pages {
    before: Timestamp,
    limit: usize,
    newest_first: Vec<Candle>,
}

impl Pages {
    /// Collects up to `limit` candles that start before a time.
    pub fn new(before: Timestamp, limit: usize) -> Self {
        Self {
            before,
            limit,
            newest_first: Vec::new(),
        }
    }

    /// Only candles that start before this are still missing.
    pub fn before(&self) -> Timestamp {
        self.before
    }

    /// Whether there are as many as wanted.
    pub fn is_full(&self) -> bool {
        self.newest_first.len() >= self.limit
    }

    /// Adds candles in any order and returns whether one of them was new.
    pub fn add(&mut self, mut page: Vec<Candle>) -> bool {
        page.sort_by_key(|candle| std::cmp::Reverse(candle.start));
        let mut progress = false;
        for candle in page {
            if candle.start < self.before && !self.is_full() {
                self.before = candle.start;
                self.newest_first.push(candle);
                progress = true;
            }
        }
        progress
    }

    /// Returns the candles, oldest first.
    pub fn finish(mut self) -> Vec<Candle> {
        self.newest_first.reverse();
        self.newest_first
    }
}
