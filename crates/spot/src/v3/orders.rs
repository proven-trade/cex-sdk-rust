//! Account state, order entry, and reconciliation by native or client ID.
use super::{Protocol, Signed, Trading};
use crate::{
    Client,
    auth::{action, balances, effect, safe_id, validation},
    wire::*,
};
use cex_core::*;
use cex_runtime::{Failure, Priority, Query, outcome};
use serde_json::Value;
use std::collections::HashSet;
use uuid::Uuid;

fn number(api: Protocol, v: &Value) -> Result<String, Error> {
    let id = scalar(v)?;
    let valid = match api {
        Protocol::Binance => id
            .parse::<u64>()
            .is_ok_and(|n| n != 0 && n.to_string() == id),
        Protocol::Mexc => id != "0" && id.len() <= 64 && safe_id(&id),
    };
    if !valid {
        return Err(invalid());
    }
    Ok(id)
}

fn direction(v: &Value) -> Result<Side, Error> {
    match v.as_str() {
        Some("BUY") => Ok(Side::Buy),
        Some("SELL") => Ok(Side::Sell),
        _ => Err(invalid()),
    }
}

// MEXC query-order and open-orders publish different names for these fields.
fn alias<T: std::str::FromStr + PartialEq>(
    v: &Value,
    key: &str,
    alt: &str,
) -> Result<Option<T>, Error> {
    match (v.get(key), v.get(alt)) {
        (None, None) => Ok(None),
        (Some(a), None) | (None, Some(a)) => num(a).map(Some),
        (Some(a), Some(b)) => {
            let a = num::<T>(a)?;
            if a != num::<T>(b)? {
                return Err(invalid());
            }
            Ok(Some(a))
        }
    }
}

fn validate_request(api: Protocol, r: &OrderRequest<()>) -> Result<(Price, TimeInForce), Error> {
    if r.effect != effect(r.side) || r.qty <= Qty::ZERO {
        return Err(validation());
    }
    let price = r
        .kind
        .price()
        .ok_or_else(|| Error::unsupported("expected a spot limit order"))?;
    if price <= Price::ZERO {
        return Err(validation());
    }
    let tif = match r.tif {
        TimeInForce::Resting | TimeInForce::Gtc => TimeInForce::Gtc,
        TimeInForce::Ioc | TimeInForce::Fok if api == Protocol::Binance => r.tif,
        _ => return Err(Error::unsupported("unsupported spot time in force")),
    };
    Ok((price, tif))
}
fn tif_name(tif: TimeInForce) -> &'static str {
    match tif {
        TimeInForce::Ioc => "IOC",
        TimeInForce::Fok => "FOK",
        _ => "GTC",
    }
}

impl<E: Trading> Client<E, Signed> {
    pub(super) fn native_ref(&self, id: &InstrumentId, n: &Value) -> Result<OrderRef, Error> {
        // Native order numbers can be reused across symbols.
        let mut reference = self.reference(id, &number(E::API, n)?)?;
        reference.routing = Some(format!("{}:{}", self.scope()?, id.code));
        Ok(reference)
    }

    fn verify_order(&self, reference: &OrderRef) -> Result<(), Error> {
        self.validate(&reference.instrument, 1)?;
        self.session()?;
        let expected = self
            .native_ref(
                &reference.instrument,
                &Value::String(reference.order_id.as_str().to_owned()),
            )
            .map_err(|_| validation())?;
        if *reference != expected {
            return Err(validation());
        }
        Ok(())
    }

    async fn send_order(
        &self,
        ticket: &OrderTicket,
        r: &OrderRequest<()>,
    ) -> Result<OrderAck, Failure> {
        let id = &ticket.instrument;
        self.validate(id, 1).map_err(Failure::NotSent)?;
        let (price, tif) = validate_request(E::API, r).map_err(Failure::NotSent)?;
        let cid = ticket
            .client_order_id
            .as_ref()
            .ok_or_else(|| Failure::NotSent(validation()))?;
        if ticket.action != action(r)
            || cid.as_str().len() != 32
            || !cid.as_str().bytes().all(|b| b.is_ascii_hexdigit())
        {
            return Err(Failure::NotSent(validation()));
        }
        let side = if r.side == Side::Buy { "BUY" } else { "SELL" };
        let mut q = Query::new()
            .with("symbol", &id.code)
            .with("side", side)
            .with("type", "LIMIT")
            .with("quantity", r.qty.get().normalize())
            .with("price", price.get().normalize())
            .with("newClientOrderId", cid.as_str());
        if E::API == Protocol::Binance {
            q = q
                .with("timeInForce", tif_name(tif))
                .with("newOrderRespType", "RESULT");
        }
        let v = self.write(Priority::Order, q).await?;
        let receipt = || {
            matches_symbol(&v["symbol"], id)?;
            let echoed = &v["clientOrderId"];
            // MEXC's successful receipt can omit clientOrderId completely.
            // In that case require all order attributes to agree.
            if (E::API == Protocol::Binance || !echoed.is_null()) && echoed != cid.as_str()
                || v["side"] != side
                || v["type"] != "LIMIT"
                || num::<Price>(&v["price"])? != price
                || alias::<Qty>(&v, "origQty", "Qty")? != Some(r.qty)
                || (!v["timeInForce"].is_null() && v["timeInForce"] != tif_name(tif))
                || v["status"] == "REJECTED"
            {
                return Err(invalid());
            }
            Ok(OrderAck {
                order: self.native_ref(id, &v["orderId"])?,
                client_order_id: Some(cid.clone()),
                effective_tif: Some(tif),
            })
        };
        receipt().map_err(Failure::Unknown)
    }

    fn decode_order(&self, v: &Value) -> Result<Order, Error> {
        let id = InstrumentId::new(self.id(), text(&v["symbol"])?);
        self.validate(&id, 1).map_err(|_| invalid())?;
        let reference = self.native_ref(&id, &v["orderId"])?;
        let side = direction(&v["side"])?;
        let qty: Qty = alias(v, "origQty", "Qty")?.ok_or_else(invalid)?;
        let filled: Qty = num(&v["executedQty"])?;
        let code = text(&v["type"])?;
        let kind = match code {
            "LIMIT" | "LIMIT_MAKER" | "IMMEDIATE_OR_CANCEL" | "FILL_OR_KILL" => {
                let price = num(&v["price"])?;
                if price <= Price::ZERO {
                    return Err(invalid());
                }
                Some(OrderKind::Limit(price))
            }
            "MARKET" => Some(OrderKind::Market),
            _ => None,
        };
        if qty <= Qty::ZERO || filled < Qty::ZERO || filled > qty {
            return Err(invalid());
        }
        let status = match text(&v["status"])? {
            "NEW" if filled == Qty::ZERO => OrderStatus::Accepted,
            "PARTIALLY_FILLED" if filled > Qty::ZERO && filled < qty => {
                OrderStatus::PartiallyFilled
            }
            "FILLED" if filled == qty => OrderStatus::Filled,
            "FILLED" | "PARTIALLY_FILLED" | "NEW" => return Err(invalid()),
            "CANCELED" | "PARTIALLY_CANCELED" => OrderStatus::Canceled,
            "EXPIRED" | "EXPIRED_IN_MATCH" => OrderStatus::Expired,
            "REJECTED" => OrderStatus::Rejected,
            "PENDING_NEW" | "PENDING_CANCEL" => OrderStatus::Pending,
            _ => OrderStatus::Unknown,
        };
        // Binance can return a negative quote total for historical orders
        // when the matching engine no longer has the amount.
        let funds = alias::<Money>(v, "cummulativeQuoteQty", "cumulativeQuoteQty")?;
        let average_price = match funds {
            Some(n) if n > Money::ZERO && filled > Qty::ZERO => Some(Price::new(
                n.get().checked_div(filled.get()).ok_or_else(invalid)?,
            )),
            _ => None,
        };
        let tif = match (code, v["timeInForce"].as_str()) {
            ("IMMEDIATE_OR_CANCEL", _) | (_, Some("IOC")) => Some(TimeInForce::Ioc),
            ("FILL_OR_KILL", _) | (_, Some("FOK")) => Some(TimeInForce::Fok),
            (_, Some("GTC")) => Some(TimeInForce::Gtc),
            _ => None,
        };
        let client_order_id = match &v["clientOrderId"] {
            Value::Null => None,
            Value::String(s) if s.is_empty() => None,
            n => Some(ClientOrderId::new(scalar(n)?)),
        };
        Ok(Order {
            reference,
            client_order_id,
            side,
            kind,
            venue_kind: Some(code.to_owned()),
            tif,
            effect: Some(effect(side)),
            qty,
            filled,
            average_price,
            status,
            replaced_by: None,
            created_at: Some(ms(&v["time"])?),
        })
    }

    async fn detail(&self, id: &InstrumentId, key: &str, value: &str) -> Result<Order, Error> {
        let q = Query::new().with("symbol", &id.code).with(key, value);
        let v = self.read("/api/v3/order", q).await?;
        matches_symbol(&v["symbol"], id)?;
        self.decode_order(&v)
    }
}

impl<E: Trading> AccountRead for Client<E, Signed> {
    async fn balances(&self) -> Result<Vec<Balance>, Error> {
        let v = self.read("/api/v3/account", Query::new()).await?;
        balances(&v["balances"], "asset", "free")
    }
    async fn buying_power(&self, id: &InstrumentId) -> Result<Money, Error> {
        self.validate(id, 1)?;
        self.session()?;
        // Asset names and quote tickers overlap. Never guess by suffix.
        let quote = self.instrument(&id.code).await?.quote;
        Ok(self
            .balances()
            .await?
            .into_iter()
            .find(|b| b.asset == quote)
            .map_or(Money::ZERO, |b| b.available))
    }
}

impl<E: Trading> OrderEntry for Client<E, Signed> {
    fn prepare(&self, p: &SpotInstrument, r: OrderRequest<()>) -> Result<PreparedOrder<()>, Error> {
        let scope = self.scope()?;
        self.validate(&p.id, 1)?;
        validate_request(E::API, &r)?;
        if p.limits.only_side.is_some_and(|side| side != r.side) {
            return Err(Error::new(
                ErrorKind::Validation,
                "order side disabled for this market",
            ));
        }
        if p.base.is_empty() || p.quote.is_empty() || p.id.code != format!("{}{}", p.base, p.quote)
        {
            return Err(validation());
        }
        let now = self.inner.now();
        p.check(&r.kind, r.qty, now)?;
        let ticket = OrderTicket {
            instrument: p.id.clone(),
            action: action(&r),
            client_order_id: Some(ClientOrderId::new(Uuid::new_v4().simple().to_string())),
            created_at: now,
        };
        Ok(PreparedOrder::new(ticket, r).scoped(scope))
    }

    async fn submit(&self, order: PreparedOrder<()>) -> SubmitOutcome<OrderAck> {
        match self.scope() {
            Ok(scope) if order.belongs_to(scope) => (),
            Ok(_) => return SubmitOutcome::NotSent(validation()),
            Err(e) => return SubmitOutcome::NotSent(e),
        }
        let (ticket, r) = order.into_parts();
        outcome(self.send_order(&ticket, &r).await, ticket)
    }
    async fn cancel(&self, order: &OrderRef) -> SubmitOutcome<CancelAccepted> {
        if let Err(e) = self.verify_order(order) {
            return SubmitOutcome::NotSent(e);
        }
        let ticket = OrderTicket::cancel(order, self.inner.now());
        let q = Query::new()
            .with("symbol", &order.instrument.code)
            .with("orderId", order.order_id.as_str());
        let result = self.write(Priority::Cancel, q).await.and_then(|v| {
            if v["symbol"] != order.instrument.code
                || number(E::API, &v["orderId"]).as_deref() != Ok(order.order_id.as_str())
                || !matches!(
                    v["status"].as_str(),
                    Some("CANCELED" | "PARTIALLY_CANCELED")
                )
            {
                return Err(Failure::Unknown(invalid()));
            }
            Ok(CancelAccepted)
        });
        outcome(result, ticket)
    }
    async fn lookup(&self, ticket: &OrderTicket) -> Result<Lookup, Error> {
        self.validate(&ticket.instrument, 1)?;
        let result = match &ticket.action {
            TicketAction::Cancel(reference) if reference.instrument == ticket.instrument => {
                self.order(reference).await
            }
            TicketAction::Place {
                side, kind, qty, ..
            } => {
                let cid = ticket.client_order_id.as_ref().ok_or_else(validation)?;
                if cid.as_str().len() != 32 || !cid.as_str().bytes().all(|b| b.is_ascii_hexdigit())
                {
                    return Err(validation());
                }
                self.detail(&ticket.instrument, "origClientOrderId", cid.as_str())
                    .await
                    .and_then(|order| {
                        if order.client_order_id != ticket.client_order_id
                            || order.side != *side
                            || order.kind != Some(*kind)
                            || order.qty != *qty
                        {
                            return Err(invalid());
                        }
                        Ok(order)
                    })
            }
            _ => return Err(validation()),
        };
        match result {
            Ok(order) => Ok(Lookup::Found {
                order,
                matched: MatchBasis::ExactId,
            }),
            Err(e) if e.kind == ErrorKind::NotFound => Ok(Lookup::NotFound),
            Err(e) => Err(e),
        }
    }
}

impl<E: Trading> OrderQuery for Client<E, Signed> {
    async fn order(&self, reference: &OrderRef) -> Result<Order, Error> {
        self.verify_order(reference)?;
        let order = self
            .detail(
                &reference.instrument,
                "orderId",
                reference.order_id.as_str(),
            )
            .await?;
        if order.reference != *reference {
            return Err(invalid());
        }
        Ok(order)
    }
    async fn open_orders(&self, id: Option<&InstrumentId>) -> Result<Vec<Order>, Error> {
        let mut q = Query::new();
        if let Some(id) = id {
            self.validate(id, 1)?;
            q = q.with("symbol", &id.code);
        }
        let v = self.read("/api/v3/openOrders", q).await?;
        let page = rows(&v)?;
        if E::API == Protocol::Mexc && page.len() >= 1000 {
            return Err(Error::unsupported(
                "MEXC open order result may be truncated",
            ));
        }
        let mut seen = HashSet::new();
        page.iter()
            .map(|v| {
                let order = self.decode_order(v)?;
                if id.is_some_and(|id| *id != order.reference.instrument)
                    || order.status.is_terminal()
                    || !seen.insert((
                        order.reference.instrument.clone(),
                        order.reference.order_id.clone(),
                    ))
                {
                    return Err(invalid());
                }
                Ok(order)
            })
            .collect()
    }
    async fn fills(&self, id: &InstrumentId, since: Timestamp) -> Result<Vec<Fill>, Error> {
        self.read_fills(id, since).await
    }
}
