//! Instruments and their trading rules.

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use crate::{
    InstrumentId, Money, OrderKind, Price, Qty, Rounding, ValidationError, is_multiple, quantize,
};

/// UTC time in milliseconds since the Unix epoch.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Timestamp(pub i64);

/// A product whose order rules can be checked before sending.
pub trait Instrument: Clone + Send + Sync {
    /// Returns the instrument identifier.
    fn id(&self) -> &InstrumentId;

    /// Checks price and quantity rules without rounding anything.
    fn check(&self, kind: &OrderKind, qty: Qty, now: Timestamp) -> Result<(), ValidationError>;

    /// Rounds a price to a valid tick, or returns `None` if that is impossible.
    fn round_price(&self, price: Price, rounding: Rounding) -> Option<Price>;

    /// Rounds a quantity to a valid lot, or returns `None` if that is impossible.
    fn round_qty(&self, qty: Qty, rounding: Rounding) -> Option<Qty>;
}

fn check_price(price: Price, tick: Price) -> Result<(), ValidationError> {
    if is_multiple(price.get(), tick.get()) {
        Ok(())
    } else {
        Err(ValidationError::PriceIncrement { price, tick })
    }
}

fn check_positive(kind: &OrderKind, qty: Qty) -> Result<(), ValidationError> {
    if kind.price().is_some_and(|price| price <= Price::ZERO) {
        return Err(ValidationError::NonPositivePrice);
    }
    if qty <= Qty::ZERO {
        return Err(ValidationError::NonPositiveQty);
    }
    Ok(())
}

fn check_step(qty: Qty, step: Qty) -> Result<(), ValidationError> {
    if is_multiple(qty.get(), step.get()) {
        Ok(())
    } else {
        Err(ValidationError::QtyIncrement { qty, step })
    }
}

/// A perpetual futures contract.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PerpInstrument {
    /// Identifier.
    pub id: InstrumentId,
    /// Base asset.
    pub base: String,
    /// Quote asset.
    pub quote: String,
    /// Settlement asset.
    pub settle: String,
    /// Price increment.
    pub tick: Price,
    /// Quantity increment.
    pub step: Qty,
    /// Smallest order quantity.
    pub min_qty: Qty,
    /// Smallest order value, if the venue publishes one.
    pub min_notional: Option<Money>,
    /// When these rules were fetched.
    pub updated_at: Timestamp,
}

impl Instrument for PerpInstrument {
    fn id(&self) -> &InstrumentId {
        &self.id
    }

    fn check(&self, kind: &OrderKind, qty: Qty, _now: Timestamp) -> Result<(), ValidationError> {
        check_positive(kind, qty)?;
        check_step(qty, self.step)?;
        if qty < self.min_qty {
            return Err(ValidationError::MinQty {
                qty,
                min: self.min_qty,
            });
        }
        // A market order has no price here, so its value is left to the venue.
        let Some(price) = kind.price() else {
            return Ok(());
        };
        check_price(price, self.tick)?;
        if let Some(min) = self.min_notional {
            // An overflowing product is certainly above the minimum.
            let value = price.get().checked_mul(qty.get()).unwrap_or(Decimal::MAX);
            if value < min.get() {
                return Err(ValidationError::MinNotional { min });
            }
        }
        Ok(())
    }

    fn round_price(&self, price: Price, rounding: Rounding) -> Option<Price> {
        quantize(price.get(), self.tick.get(), rounding).map(Price::new)
    }

    fn round_qty(&self, qty: Qty, rounding: Rounding) -> Option<Qty> {
        quantize(qty.get(), self.step.get(), rounding).map(Qty::new)
    }
}

/// Tick sizes that depend on the price level.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TickTable(Vec<(Price, Price)>);

impl TickTable {
    /// Creates a table of `(band start, tick)` pairs.
    ///
    /// Returns `None` unless the first band starts at zero, starts strictly
    /// increase and every tick is positive.
    pub fn new(bands: Vec<(Price, Price)>) -> Option<Self> {
        let starts_at_zero = bands.first().is_some_and(|band| band.0 == Price::ZERO);
        let increasing = bands.windows(2).all(|pair| pair[0].0 < pair[1].0);
        let positive = bands.iter().all(|band| band.1 > Price::ZERO);
        (starts_at_zero && increasing && positive).then_some(Self(bands))
    }

    /// Returns the tick at `price`. A band's start belongs to that band.
    pub fn tick_at(&self, price: Price) -> Price {
        let after = self.0.partition_point(|band| band.0 <= price);
        self.0[after.saturating_sub(1)].1
    }
}

/// Lowest and highest price allowed on one trading day.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PriceLimits {
    /// Lowest allowed price.
    pub lower: Price,
    /// Highest allowed price.
    pub upper: Price,
    /// First moment at which these limits no longer apply.
    pub valid_until: Timestamp,
}

/// Kind of listed equity product.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum EquityKind {
    /// Company share.
    Stock,
    /// Exchange-traded fund.
    Etf,
}

/// A listed stock or fund.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EquityInstrument {
    /// Identifier.
    pub id: InstrumentId,
    /// Display name.
    pub name: String,
    /// Listing market, such as `KOSPI`.
    pub market: String,
    /// Product kind.
    pub kind: EquityKind,
    /// Price increments by price level.
    pub ticks: TickTable,
    /// Quantity increment.
    pub lot: Qty,
    /// Daily price limits, when known.
    pub price_limits: Option<PriceLimits>,
    /// Whether trading is halted.
    pub halted: bool,
    /// When these rules were fetched.
    pub updated_at: Timestamp,
}

impl Instrument for EquityInstrument {
    fn id(&self) -> &InstrumentId {
        &self.id
    }

    fn check(&self, kind: &OrderKind, qty: Qty, now: Timestamp) -> Result<(), ValidationError> {
        check_positive(kind, qty)?;
        if self.halted {
            return Err(ValidationError::Halted);
        }
        check_step(qty, self.lot)?;
        if self
            .price_limits
            .is_some_and(|limits| now >= limits.valid_until)
        {
            return Err(ValidationError::StaleRules);
        }
        let Some(price) = kind.price() else {
            return Ok(());
        };
        check_price(price, self.ticks.tick_at(price))?;
        match self.price_limits {
            Some(PriceLimits { lower, upper, .. }) if price < lower || price > upper => {
                Err(ValidationError::PriceLimit {
                    price,
                    lower,
                    upper,
                })
            }
            _ => Ok(()),
        }
    }

    fn round_price(&self, price: Price, rounding: Rounding) -> Option<Price> {
        let tick = self.ticks.tick_at(price);
        let rounded = Price::new(quantize(price.get(), tick.get(), rounding)?);
        // Rounding up can cross into a band whose start is not a multiple of
        // its own tick; accept only prices that are valid where they land.
        is_multiple(rounded.get(), self.ticks.tick_at(rounded).get()).then_some(rounded)
    }

    fn round_qty(&self, qty: Qty, rounding: Rounding) -> Option<Qty> {
        quantize(qty.get(), self.lot.get(), rounding).map(Qty::new)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ValidationError as E, VenueId};
    use proptest::prelude::*;

    const NOW: Timestamp = Timestamp(1_000);

    fn p(text: &str) -> Price {
        text.parse().unwrap()
    }

    fn q(text: &str) -> Qty {
        text.parse().unwrap()
    }

    fn limit(price: &str) -> OrderKind {
        OrderKind::Limit(p(price))
    }

    fn perp() -> PerpInstrument {
        PerpInstrument {
            id: InstrumentId::new(VenueId::new("test"), "BTCUSDT"),
            base: "BTC".into(),
            quote: "USDT".into(),
            settle: "USDT".into(),
            tick: p("0.10"),
            step: q("0.001"),
            min_qty: q("0.005"),
            min_notional: Some("10".parse().unwrap()),
            updated_at: NOW,
        }
    }

    fn krx_ticks() -> TickTable {
        TickTable::new(
            [
                ("0", "1"),
                ("2000", "5"),
                ("5000", "10"),
                ("20000", "50"),
                ("50000", "100"),
                ("200000", "500"),
                ("500000", "1000"),
            ]
            .map(|(from, tick)| (p(from), p(tick)))
            .to_vec(),
        )
        .unwrap()
    }

    fn equity() -> EquityInstrument {
        EquityInstrument {
            id: InstrumentId::new(VenueId::new("test"), "005930"),
            name: "Samsung Electronics".into(),
            market: "KOSPI".into(),
            kind: EquityKind::Stock,
            ticks: krx_ticks(),
            lot: q("1"),
            price_limits: None,
            halted: false,
            updated_at: NOW,
        }
    }

    #[test]
    fn perp_rules() {
        let perp = perp();
        assert_eq!(perp.check(&limit("1000.10"), q("0.010"), NOW), Ok(()));
        assert!(matches!(
            perp.check(&limit("1000.11"), q("0.010"), NOW),
            Err(E::PriceIncrement { .. })
        ));
        assert!(matches!(
            perp.check(&limit("1000.10"), q("0.0105"), NOW),
            Err(E::QtyIncrement { .. })
        ));
        assert!(matches!(
            perp.check(&limit("1000.10"), q("0.004"), NOW),
            Err(E::MinQty { .. })
        ));
        assert!(matches!(
            perp.check(&limit("1000.10"), q("0.006"), NOW),
            Err(E::MinNotional { .. })
        ));
    }

    #[test]
    fn non_positive_values_are_rejected() {
        for price in ["0", "-1000.10"] {
            assert_eq!(
                perp().check(&limit(price), q("0.010"), NOW),
                Err(E::NonPositivePrice)
            );
        }
        for qty in ["0", "-1"] {
            assert_eq!(
                equity().check(&OrderKind::Market, q(qty), NOW),
                Err(E::NonPositiveQty)
            );
        }
    }

    #[test]
    fn market_orders_skip_the_unknowable_notional_rule() {
        assert_eq!(perp().check(&OrderKind::Market, q("0.005"), NOW), Ok(()));
    }

    #[test]
    fn equity_tick_changes_at_the_band_boundary() {
        let equity = equity();
        for good in ["1999", "2000", "2005", "49950", "50000", "70100", "501000"] {
            assert_eq!(equity.check(&limit(good), q("1"), NOW), Ok(()), "{good}");
        }
        for bad in ["1999.5", "2001", "50050", "70050", "500500"] {
            assert!(
                matches!(
                    equity.check(&limit(bad), q("1"), NOW),
                    Err(E::PriceIncrement { .. })
                ),
                "{bad}"
            );
        }
        assert!(matches!(
            equity.check(&limit("70100"), q("1.5"), NOW),
            Err(E::QtyIncrement { .. })
        ));
    }

    #[test]
    fn daily_price_limits_apply_and_expire() {
        let mut equity = equity();
        equity.price_limits = Some(PriceLimits {
            lower: p("49000"),
            upper: p("91000"),
            valid_until: Timestamp(2_000),
        });
        assert_eq!(equity.check(&limit("91000"), q("1"), NOW), Ok(()));
        assert!(matches!(
            equity.check(&limit("91100"), q("1"), NOW),
            Err(E::PriceLimit { .. })
        ));
        assert!(matches!(
            equity.check(&limit("48950"), q("1"), NOW),
            Err(E::PriceLimit { .. })
        ));
        assert_eq!(
            equity.check(&limit("70100"), q("1"), Timestamp(2_000)),
            Err(E::StaleRules)
        );
    }

    #[test]
    fn halted_equity_is_rejected() {
        let equity = EquityInstrument {
            halted: true,
            ..equity()
        };
        assert_eq!(
            equity.check(&OrderKind::Market, q("1"), NOW),
            Err(E::Halted)
        );
    }

    #[test]
    fn tick_tables_must_be_well_formed() {
        assert!(TickTable::new(vec![]).is_none());
        assert!(TickTable::new(vec![(p("10"), p("1"))]).is_none());
        assert!(TickTable::new(vec![(p("0"), p("0"))]).is_none());
        assert!(TickTable::new(vec![(p("0"), p("1")), (p("0"), p("5"))]).is_none());
    }

    #[test]
    fn rounding_up_into_the_next_band_lands_on_its_tick() {
        assert_eq!(
            equity().round_price(p("1999.5"), Rounding::Ceil),
            Some(p("2000"))
        );
        assert_eq!(
            equity().round_price(p("2001"), Rounding::Nearest),
            Some(p("2000"))
        );
    }

    proptest! {
        #[test]
        fn floored_prices_pass_the_tick_rule(cents in 100_i64..100_000_000) {
            let raw = Price::new(Decimal::new(cents, 2));
            let rounded = equity().round_price(raw, Rounding::Floor).unwrap();
            prop_assert!(rounded <= raw);
            prop_assert_eq!(equity().check(&OrderKind::Limit(rounded), q("1"), NOW), Ok(()));
        }
    }
}
