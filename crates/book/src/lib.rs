//! Local order book built from venue updates.
//!
//! [`Book`] only keeps levels. Checking sequence numbers and checksums is up to
//! the venue adapter, because every venue defines them differently.

use cex_core::{Level, Qty, Side};

/// Price levels of one instrument.
///
/// Levels are stored worst first, so changes near the best price, which are the
/// most frequent, move few elements.
#[derive(Clone, Debug, Default)]
pub struct Book {
    bids: Vec<Level>,
    asks: Vec<Level>,
}

impl Book {
    /// Creates an empty book.
    pub fn new() -> Self {
        Self::default()
    }

    /// Replaces the book with a snapshot in any order.
    pub fn reset(
        &mut self,
        bids: impl IntoIterator<Item = Level>,
        asks: impl IntoIterator<Item = Level>,
    ) {
        self.bids.clear();
        self.asks.clear();
        for level in bids {
            self.apply(Side::Buy, level);
        }
        for level in asks {
            self.apply(Side::Sell, level);
        }
    }

    /// Sets the total quantity at a price. Zero removes the level.
    pub fn apply(&mut self, side: Side, level: Level) {
        let (levels, found) = match side {
            Side::Buy => {
                let found = self.bids.binary_search_by(|l| l.price.cmp(&level.price));
                (&mut self.bids, found)
            }
            Side::Sell => {
                let found = self.asks.binary_search_by(|l| level.price.cmp(&l.price));
                (&mut self.asks, found)
            }
        };
        match (found, level.qty == Qty::ZERO) {
            (Ok(index), true) => {
                levels.remove(index);
            }
            (Ok(index), false) => levels[index] = level,
            (Err(_), true) => {}
            (Err(index), false) => levels.insert(index, level),
        }
    }

    /// Returns up to `depth` bids and asks, best first.
    pub fn top(&self, depth: usize) -> (Vec<Level>, Vec<Level>) {
        let best = |levels: &[Level]| levels.iter().rev().take(depth).copied().collect();
        (best(&self.bids), best(&self.asks))
    }

    /// Returns the highest bid.
    pub fn best_bid(&self) -> Option<Level> {
        self.bids.last().copied()
    }

    /// Returns the lowest ask.
    pub fn best_ask(&self) -> Option<Level> {
        self.asks.last().copied()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use cex_core::Price;
    use proptest::prelude::*;
    use rust_decimal::Decimal;

    use super::*;

    fn level(price: i64, qty: i64) -> Level {
        Level {
            price: Price::new(Decimal::from(price)),
            qty: Qty::new(Decimal::from(qty)),
        }
    }

    fn book() -> Book {
        let mut book = Book::new();
        // Deliberately unsorted, with an empty level.
        book.reset(
            [level(98, 3), level(100, 1), level(99, 2), level(97, 0)],
            [level(103, 3), level(101, 1), level(102, 2)],
        );
        book
    }

    #[test]
    fn a_snapshot_is_sorted_from_the_best_price() {
        let (bids, asks) = book().top(2);
        assert_eq!(bids, [level(100, 1), level(99, 2)]);
        assert_eq!(asks, [level(101, 1), level(102, 2)]);
        let (bids, asks) = book().top(usize::MAX);
        assert_eq!((bids.len(), asks.len()), (3, 3));
    }

    #[test]
    fn updates_insert_replace_and_remove() {
        let mut book = book();
        book.apply(Side::Buy, level(100, 0));
        assert_eq!(book.best_bid(), Some(level(99, 2)));
        book.apply(Side::Buy, level(99, 7));
        assert_eq!(book.best_bid(), Some(level(99, 7)));
        book.apply(Side::Sell, level(100, 5));
        assert_eq!(book.best_ask(), Some(level(100, 5)));
        // Removing an unknown level is normal in venue feeds.
        book.apply(Side::Sell, level(500, 0));
        assert_eq!(book.top(9).1.len(), 4);
    }

    #[test]
    fn a_new_snapshot_replaces_everything() {
        let mut book = book();
        book.reset([level(50, 1)], []);
        assert_eq!(book.top(9), (vec![level(50, 1)], vec![]));
        assert_eq!(book.best_ask(), None);
    }

    #[test]
    fn a_repeated_snapshot_price_keeps_the_last_quantity() {
        let mut book = Book::new();
        book.reset([level(50, 1), level(50, 2)], [level(60, 1), level(60, 0)]);
        assert_eq!(book.top(9), (vec![level(50, 2)], vec![]));
    }

    proptest! {
        #[test]
        fn matches_a_sorted_map(
            updates in prop::collection::vec((any::<bool>(), 1..40_i64, 0..4_i64), 0..200),
        ) {
            let mut book = Book::new();
            let mut expected = [BTreeMap::new(), BTreeMap::new()];
            for (buy, price, qty) in updates {
                let (side, map) = if buy {
                    (Side::Buy, &mut expected[0])
                } else {
                    (Side::Sell, &mut expected[1])
                };
                book.apply(side, level(price, qty));
                if qty == 0 {
                    map.remove(&price);
                } else {
                    map.insert(price, qty);
                }
            }
            let bids: Vec<_> = expected[0].iter().rev().map(|(p, q)| level(*p, *q)).collect();
            let asks: Vec<_> = expected[1].iter().map(|(p, q)| level(*p, *q)).collect();
            prop_assert_eq!(book.best_bid(), bids.first().copied());
            prop_assert_eq!(book.best_ask(), asks.first().copied());
            prop_assert_eq!(book.top(usize::MAX), (bids, asks));
        }
    }
}
