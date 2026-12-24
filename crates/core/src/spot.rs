//! Spot products and published lot rules.

use crate::{
    Instrument, InstrumentId, Money, OrderKind, Price, Qty, Rounding, Side, TickTable, Timestamp,
    ValidationError, is_multiple, quantize,
};

/// Static constraints on limit orders. The matching engine may apply additional
/// filters based on recent prices, account state and active orders.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SpotLimits {
    /// Smallest permitted price.
    pub min_price: Option<Price>,
    /// Largest permitted price.
    pub max_price: Option<Price>,
    /// Maximum base quantity for one limit order.
    pub max_qty: Option<Qty>,
    /// Maximum order value in quote currency.
    pub max_notional: Option<Money>,
    /// Restrict order entry to this side if the market is one-sided.
    pub only_side: Option<Side>,
    /// Whether limit orders have been explicitly disabled for this pair.
    pub disabled: bool,
}

/// A spot pair, with quantity expressed in units of the base currency.
/// Missing rules are unknown, never a license to submit an arbitrary order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SpotInstrument {
    /// Native market code.
    pub id: InstrumentId,
    /// Asset being purchased.
    pub base: String,
    /// Currency the price is expressed in.
    pub quote: String,
    /// Published price increments, if available.
    pub ticks: Option<TickTable>,
    /// Published quantity increment, if available.
    pub step: Option<Qty>,
    /// Minimum quantity.
    pub min_qty: Option<Qty>,
    /// Minimum order value in quote currency.
    pub min_notional: Option<Money>,
    /// Additional price, quantity and side restrictions for limit orders.
    pub limits: SpotLimits,
    /// Time of the catalog fetch.
    pub updated_at: Timestamp,
}

impl Instrument for SpotInstrument {
    fn id(&self) -> &InstrumentId {
        &self.id
    }

    fn check(&self, kind: &OrderKind, qty: Qty, _now: Timestamp) -> Result<(), ValidationError> {
        if qty <= Qty::ZERO {
            return Err(ValidationError::NonPositiveQty);
        }
        let step = self
            .step
            .ok_or_else(|| ValidationError::Other("unknown spot quantity increment".into()))?;
        if !is_multiple(qty.get(), step.get()) {
            return Err(ValidationError::QtyIncrement { qty, step });
        }
        if let Some(min) = self.min_qty
            && qty < min
        {
            return Err(ValidationError::MinQty { qty, min });
        }
        if let Some(price) = kind.price() {
            if price <= Price::ZERO {
                return Err(ValidationError::NonPositivePrice);
            }
            if self.limits.disabled {
                return Err(ValidationError::Halted);
            }
            if self.limits.max_qty.is_some_and(|max| qty > max) {
                return Err(ValidationError::Other(
                    "quantity exceeds the spot lot limit".into(),
                ));
            }
            if self.limits.min_price.is_some_and(|min| price < min)
                || self.limits.max_price.is_some_and(|max| price > max)
            {
                return Err(ValidationError::Other(
                    "price outside the spot price range".into(),
                ));
            }
            let ticks = self
                .ticks
                .as_ref()
                .ok_or_else(|| ValidationError::Other("unknown spot price increment".into()))?;
            let tick = ticks.tick_at(price);
            if !is_multiple(price.get(), tick.get()) {
                return Err(ValidationError::PriceIncrement { price, tick });
            }
            let value = price
                .get()
                .checked_mul(qty.get())
                .ok_or_else(|| ValidationError::Other("spot order value overflow".into()))?;
            if self
                .limits
                .max_notional
                .is_some_and(|max| value > max.get())
            {
                return Err(ValidationError::Other(
                    "order value exceeds the spot notional limit".into(),
                ));
            }
            if let Some(min) = self.min_notional
                && value < min.get()
            {
                return Err(ValidationError::MinNotional { min });
            }
        }
        Ok(())
    }

    fn round_qty(&self, qty: Qty, rounding: Rounding) -> Option<Qty> {
        quantize(qty.get(), self.step?.get(), rounding).map(Qty::new)
    }

    fn round_price(&self, price: Price, rounding: Rounding) -> Option<Price> {
        let table = self.ticks.as_ref()?;
        let result = Price::new(quantize(price.get(), table.tick_at(price).get(), rounding)?);
        is_multiple(result.get(), table.tick_at(result).get()).then_some(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::VenueId;

    fn pair() -> SpotInstrument {
        let price = |s: &str| s.parse().unwrap();
        SpotInstrument {
            id: InstrumentId::new(VenueId::new("test"), "ABC-USD"),
            base: "ABC".into(),
            quote: "USD".into(),
            ticks: TickTable::new(vec![
                (Price::ZERO, price("0.001")),
                (price("10"), price("0.01")),
            ]),
            step: Some("0.001".parse().unwrap()),
            min_qty: Some("0.01".parse().unwrap()),
            min_notional: Some("5".parse().unwrap()),
            limits: SpotLimits::default(),
            updated_at: Timestamp(0),
        }
    }
    #[test]
    fn checks_rules_at_the_band_boundary_without_rounding() {
        let p = pair();
        let check = |px: &str, qty: &str| {
            p.check(
                &OrderKind::Limit(px.parse().unwrap()),
                qty.parse().unwrap(),
                p.updated_at,
            )
        };
        assert_eq!(check("9.999", "1"), Ok(()));
        assert_eq!(check("10", "0.5"), Ok(()));
        assert!(matches!(
            check("10.001", "1"),
            Err(ValidationError::PriceIncrement { .. })
        ));
        assert!(matches!(
            check("10", "1.0001"),
            Err(ValidationError::QtyIncrement { .. })
        ));
        assert!(matches!(
            check("1000", "0.005"),
            Err(ValidationError::MinQty { .. })
        ));
        assert!(matches!(
            check("10", "0.499"),
            Err(ValidationError::MinNotional { .. })
        ));
        assert_eq!(
            p.round_price("9.9998".parse().unwrap(), Rounding::Ceil),
            Some("10".parse().unwrap())
        );
    }

    #[test]
    fn missing_rules_cannot_validate_a_limit_order() {
        let mut p = pair();
        let qty = "1".parse().unwrap();
        p.ticks = None;
        assert!(
            p.check(&OrderKind::Limit("10".parse().unwrap()), qty, p.updated_at)
                .is_err()
        );
        assert_eq!(p.check(&OrderKind::Market, qty, p.updated_at), Ok(()));
        p.step = None;
        assert!(p.check(&OrderKind::Market, qty, p.updated_at).is_err());
        assert_eq!(p.round_qty(qty, Rounding::Floor), None);
    }
}
