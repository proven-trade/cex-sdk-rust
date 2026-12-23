//! Features that only Binance has: conditional orders and mark prices.

use cex_core::{
    ClientOrderId, Error, Instrument, InstrumentId, OrderKind, PerpInstrument, PositionEffect,
    Price, Qty, Rounding, Side, Timestamp, ValidationError, VenueId,
};
use cex_runtime::Priority;
use rust_decimal::Decimal;
use serde::Deserialize;

use crate::client::Usdm;
use crate::error::decode;
use crate::private::{Failure, Method};
use crate::trade::{
    PositionSide, check_client_id, check_rules, new_client_id, position_parameter, side_code,
};
use cex_runtime::Query;

const ALGO_ORDER: &str = "/fapi/v1/algoOrder";

/// When a conditional order triggers.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum AlgoKind {
    /// When the price moves against the position.
    Stop,
    /// When the price moves in favor of the position.
    TakeProfit,
}

/// Which price is compared with the trigger price.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum WorkingPrice {
    /// The last traded price.
    Last,
    /// The mark price.
    Mark,
}

/// How much a conditional order trades.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AlgoAmount {
    /// A fixed quantity.
    Qty(Qty),
    /// The whole position at the time of triggering. Market orders only.
    ClosePosition,
}

/// A conditional order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AlgoRequest {
    /// When it triggers.
    pub kind: AlgoKind,
    /// Buy or sell.
    pub side: Side,
    /// Whether it opens or reduces a position.
    pub effect: PositionEffect,
    /// Required in hedge mode and refused by the venue in one-way mode.
    pub position_side: Option<PositionSide>,
    /// Price that triggers it.
    pub trigger_price: Price,
    /// Which price is watched.
    pub working: WorkingPrice,
    /// Order that is sent once triggered.
    pub order: OrderKind,
    /// How much to trade.
    pub amount: AlgoAmount,
    /// Your own identifier, with the rules of
    /// [`UsdmOptions::client_order_id`](crate::UsdmOptions::client_order_id).
    pub client_algo_id: Option<ClientOrderId>,
}

impl AlgoRequest {
    /// Creates a market order that reduces a position and watches the last
    /// price.
    pub fn new(kind: AlgoKind, side: Side, trigger_price: Price, amount: AlgoAmount) -> Self {
        Self {
            kind,
            side,
            effect: PositionEffect::Reduce,
            position_side: None,
            trigger_price,
            working: WorkingPrice::Last,
            order: OrderKind::Market,
            amount,
            client_algo_id: None,
        }
    }
}

/// Identifies a conditional order at one venue.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct AlgoRef {
    /// Venue that has the order. Clients of other environments refuse it.
    pub venue: VenueId,
    /// Identifier.
    pub id: AlgoId,
}

/// Identifier of a conditional order.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum AlgoId {
    /// By the identifier of the venue.
    Id(i64),
    /// By your own identifier.
    ClientId(ClientOrderId),
}

/// State of a conditional order.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum AlgoStatus {
    /// Waiting for the trigger price.
    New,
    /// Canceled.
    Canceled,
    /// The trigger price was reached.
    Triggered,
    /// The order that it sent has ended.
    Finished,
    /// A state this version does not know.
    Other(String),
}

/// A conditional order at the venue.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AlgoOrder {
    /// Identifier of the venue.
    pub id: i64,
    /// Your own identifier.
    pub client_id: ClientOrderId,
    /// Instrument, if the venue reported it.
    pub instrument: Option<InstrumentId>,
    /// State.
    pub status: AlgoStatus,
}

/// Outcome of placing or canceling a conditional order.
#[derive(Clone, Debug, PartialEq, Eq)]
#[must_use]
pub enum AlgoOutcome<T> {
    /// The venue accepted the request.
    Accepted(T),
    /// The venue refused the request.
    Rejected(Error),
    /// The request never left.
    NotSent(Error),
    /// The request may have been processed. Check with
    /// [`Native::algo_order`] before trying again.
    Unknown(AlgoRef),
}

/// Mark price and funding of an instrument.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MarkPrice {
    /// Mark price, which decides about liquidations.
    pub mark: Price,
    /// Index price of the underlying.
    pub index: Price,
    /// Last funding rate as a fraction, not in percent.
    pub funding_rate: Decimal,
    /// Next funding time.
    pub next_funding: Timestamp,
    /// Time of these values.
    pub time: Timestamp,
}

/// Access to features outside the common traits, see [`Usdm::native`].
#[derive(Clone, Debug)]
pub struct Native {
    client: Usdm,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct AlgoWire {
    algo_id: i64,
    client_algo_id: String,
    symbol: Option<String>,
    algo_status: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Canceled {
    #[serde(rename = "algoId")]
    _algo_id: i64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct PremiumIndex {
    mark_price: Price,
    index_price: Price,
    last_funding_rate: Decimal,
    next_funding_time: i64,
    time: i64,
}

impl Usdm {
    /// Returns access to features that only Binance has.
    pub fn native(&self) -> Native {
        Native {
            client: self.clone(),
        }
    }
}

impl Native {
    /// Places a conditional order.
    pub async fn place_algo(
        &self,
        instrument: &PerpInstrument,
        request: AlgoRequest,
    ) -> AlgoOutcome<AlgoOrder> {
        let id = request.client_algo_id.clone().unwrap_or_else(new_client_id);
        let query = match self.algo_query(instrument, &request, &id) {
            Ok(query) => query,
            Err(error) => return AlgoOutcome::NotSent(error),
        };
        let client = &self.client;
        let charges = client.order_charges();
        let result = client
            .mutate(Method::Post, ALGO_ORDER, query, &charges, Priority::Order)
            .await
            .and_then(|body| decode::<AlgoWire>(&body).map_err(Failure::Unknown))
            .map(|wire| self.algo_from(wire));
        let reference = AlgoRef {
            venue: client.inner.venue.clone(),
            id: AlgoId::ClientId(id),
        };
        outcome(result, reference)
    }

    /// Fetches a conditional order.
    ///
    /// # Errors
    ///
    /// Fails with [`NotFound`](cex_core::ErrorKind::NotFound) when the venue does not know it.
    pub async fn algo_order(&self, reference: &AlgoRef) -> Result<AlgoOrder, Error> {
        let query = self.by_reference(reference)?;
        // This resolves unknown outcomes, so it may use the reserve.
        let body = self
            .client
            .signed_with(Priority::Order, Method::Get, ALGO_ORDER, query, 1)
            .await?;
        Ok(self.algo_from(decode(&body)?))
    }

    /// Fetches waiting conditional orders of one or all instruments.
    ///
    /// # Errors
    ///
    /// Fails when the request does.
    pub async fn open_algos(&self, id: Option<&InstrumentId>) -> Result<Vec<AlgoOrder>, Error> {
        let (query, weight) = match id {
            Some(id) => (Query::new().with("symbol", self.client.symbol(id)?), 1),
            None => (Query::new(), 40),
        };
        let path = "/fapi/v1/openAlgoOrders";
        let body = self.client.signed(Method::Get, path, query, weight).await?;
        let orders: Vec<AlgoWire> = decode(&body)?;
        Ok(orders
            .into_iter()
            .map(|wire| self.algo_from(wire))
            .collect())
    }

    /// Cancels a conditional order that has not triggered yet.
    pub async fn cancel_algo(&self, reference: &AlgoRef) -> AlgoOutcome<()> {
        let query = match self.by_reference(reference) {
            Ok(query) => query,
            Err(error) => return AlgoOutcome::NotSent(error),
        };
        let charges = [self.client.weight(1)];
        let result = self
            .client
            .mutate(
                Method::Delete,
                ALGO_ORDER,
                query,
                &charges,
                Priority::Cancel,
            )
            .await
            .and_then(|body| decode::<Canceled>(&body).map_err(Failure::Unknown))
            .map(|_| ());
        outcome(result, reference.clone())
    }

    /// Fetches the mark price and funding rate.
    ///
    /// # Errors
    ///
    /// Fails when the request does.
    pub async fn mark_price(&self, id: &InstrumentId) -> Result<MarkPrice, Error> {
        let query = Query::new().with("symbol", self.client.symbol(id)?);
        let body = self.client.get("/fapi/v1/premiumIndex", query, 1).await?;
        let wire: PremiumIndex = decode(&body)?;
        Ok(MarkPrice {
            mark: wire.mark_price,
            index: wire.index_price,
            funding_rate: wire.last_funding_rate,
            next_funding: Timestamp(wire.next_funding_time),
            time: Timestamp(wire.time),
        })
    }

    fn algo_query(
        &self,
        instrument: &PerpInstrument,
        request: &AlgoRequest,
        id: &ClientOrderId,
    ) -> Result<Query, Error> {
        check_client_id(id)?;
        check_trigger(instrument, request.trigger_price)?;
        let kind = match (request.kind, request.order) {
            (AlgoKind::Stop, OrderKind::Market) => "STOP_MARKET",
            (AlgoKind::Stop, OrderKind::Limit(_)) => "STOP",
            (AlgoKind::TakeProfit, OrderKind::Market) => "TAKE_PROFIT_MARKET",
            (AlgoKind::TakeProfit, OrderKind::Limit(_)) => "TAKE_PROFIT",
        };
        let working = match request.working {
            WorkingPrice::Last => "CONTRACT_PRICE",
            WorkingPrice::Mark => "MARK_PRICE",
        };
        let mut query = Query::new()
            .with("algoType", "CONDITIONAL")
            .with("symbol", self.client.symbol(&instrument.id)?)
            .with("side", side_code(request.side))
            .with("type", kind)
            .with("triggerPrice", request.trigger_price)
            .with("workingType", working);
        let mut position = position_parameter(request.side, request.effect, request.position_side)?;
        match request.amount {
            AlgoAmount::Qty(qty) => {
                let now = self.client.now();
                check_rules(instrument, &request.order, qty, request.effect, now)?;
                query = query.with("quantity", qty);
            }
            AlgoAmount::ClosePosition => {
                if request.effect == PositionEffect::Open || request.order != OrderKind::Market {
                    let message = "only market orders that reduce can close the position";
                    return Err(Error::unsupported(message));
                }
                query = query.with("closePosition", "true");
                // The venue refuses the redundant flag.
                position = position.filter(|(name, _)| *name != "reduceOnly");
            }
        }
        if let Some((name, value)) = position {
            query = query.with(name, value);
        }
        if let Some(price) = request.order.price() {
            query = query.with("price", price).with("timeInForce", "GTC");
        }
        Ok(query.with("clientAlgoId", id))
    }

    fn by_reference(&self, reference: &AlgoRef) -> Result<Query, Error> {
        let venue = &self.client.inner.venue;
        if reference.venue != *venue {
            let message = format!("the order belongs to {}, not to {venue}", reference.venue);
            return Err(ValidationError::Other(message).into());
        }
        Ok(match &reference.id {
            AlgoId::Id(id) => Query::new().with("algoId", id),
            AlgoId::ClientId(id) => Query::new().with("clientAlgoId", id),
        })
    }

    fn algo_from(&self, wire: AlgoWire) -> AlgoOrder {
        let venue = &self.client.inner.venue;
        AlgoOrder {
            id: wire.algo_id,
            client_id: ClientOrderId::new(wire.client_algo_id),
            instrument: wire
                .symbol
                .map(|symbol| InstrumentId::new(venue.clone(), symbol)),
            status: match wire.algo_status.as_str() {
                "NEW" => AlgoStatus::New,
                "CANCELED" => AlgoStatus::Canceled,
                "TRIGGERED" => AlgoStatus::Triggered,
                "FINISHED" => AlgoStatus::Finished,
                _ => AlgoStatus::Other(wire.algo_status),
            },
        }
    }
}

fn check_trigger(instrument: &PerpInstrument, price: Price) -> Result<(), Error> {
    if price <= Price::ZERO {
        return Err(ValidationError::NonPositivePrice.into());
    }
    if instrument.round_price(price, Rounding::Floor) != Some(price) {
        let tick = instrument.tick;
        return Err(ValidationError::PriceIncrement { price, tick }.into());
    }
    Ok(())
}

fn outcome<T>(result: Result<T, Failure>, reference: AlgoRef) -> AlgoOutcome<T> {
    match result {
        Ok(value) => AlgoOutcome::Accepted(value),
        Err(Failure::NotSent(error)) => AlgoOutcome::NotSent(error),
        Err(Failure::Rejected(error)) => AlgoOutcome::Rejected(error),
        Err(Failure::Unknown(error)) => {
            tracing::warn!(%error, "the outcome of a conditional order request is unknown");
            AlgoOutcome::Unknown(reference)
        }
    }
}
