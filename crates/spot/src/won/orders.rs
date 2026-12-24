//! Cash-only KRW limit orders. A client identifier is allocated before sending.
use super::{Krw, Protocol};
use crate::{Client, wire::*};
use cex_core::*;
use cex_runtime::{Failure, Priority, outcome};
use serde_json::Value;
use uuid::Uuid;

impl Protocol {
    fn client_id(self) -> &'static str {
        match self {
            Self::Upbit => "identifier",
            Self::Bithumb => "client_order_id",
        }
    }
    fn mutation_id(self) -> &'static str {
        match self {
            Self::Upbit => "uuid",
            Self::Bithumb => "order_id",
        }
    }
    fn order_type(self) -> &'static str {
        match self {
            Self::Upbit => "ord_type",
            Self::Bithumb => "order_type",
        }
    }
}

fn validation() -> Error {
    Error::new(
        ErrorKind::Validation,
        "invalid KRW order, reference or account",
    )
}
fn safe_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 128
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_".contains(&b))
}
fn action(r: &OrderRequest<()>) -> TicketAction {
    TicketAction::Place {
        side: r.side,
        kind: r.kind,
        qty: r.qty,
        venue_kind: None,
    }
}
fn effect(side: Side) -> PositionEffect {
    match side {
        Side::Buy => PositionEffect::Open,
        Side::Sell => PositionEffect::Reduce,
    }
}
fn direction(v: &Value) -> Result<Side, Error> {
    match v.as_str() {
        Some("bid") => Ok(Side::Buy),
        Some("ask") => Ok(Side::Sell),
        _ => Err(invalid()),
    }
}
fn client_id(v: &Value) -> Result<Option<ClientOrderId>, Error> {
    match v {
        Value::Null => Ok(None),
        Value::String(s) if s.is_empty() => Ok(None),
        _ => Ok(Some(ClientOrderId::new(text(v)?))),
    }
}

impl<E: Krw> Client<E> {
    fn scope(&self) -> Result<&str, Error> {
        Ok(self.session()?.charge.key())
    }

    fn validate_order(&self, id: &InstrumentId, r: &OrderRequest<()>) -> Result<Price, Error> {
        self.validate(id, 1)?;
        let base = id
            .code
            .strip_prefix("KRW-")
            .ok_or_else(|| Error::unsupported("only KRW orders are supported"))?;
        if base.is_empty()
            || !base
                .bytes()
                .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
            || r.effect != effect(r.side)
        {
            return Err(validation());
        }
        if !matches!(r.tif, TimeInForce::Resting | TimeInForce::Gtc) {
            return Err(Error::unsupported(
                "expected a resting or GTC spot limit order",
            ));
        }
        let price = r
            .kind
            .price()
            .ok_or_else(|| Error::unsupported("only KRW limit orders are supported"))?;
        let p = E::API.apply(self.inner.pair(&id.code, base, "KRW")?);
        p.check(&r.kind, r.qty, self.inner.now())?;
        if E::API == Protocol::Bithumb
            && price
                .get()
                .checked_mul(r.qty.get())
                .is_none_or(|v| v > 5_000_000_000_u64.into())
        {
            return Err(validation());
        }
        Ok(price)
    }

    fn reference(&self, id: &InstrumentId, number: &str) -> Result<OrderRef, Error> {
        if !safe_id(number) {
            return Err(invalid());
        }
        Ok(OrderRef {
            instrument: id.clone(),
            order_id: OrderId::new(number),
            routing: Some(self.scope()?.into()),
        })
    }
    fn verify(&self, order: &OrderRef) -> Result<(), Error> {
        self.validate(&order.instrument, 1)?;
        if !safe_id(order.order_id.as_str()) || order.routing.as_deref() != Some(self.scope()?) {
            return Err(validation());
        }
        Ok(())
    }

    async fn send_order(&self, t: &OrderTicket, r: &OrderRequest<()>) -> Result<OrderAck, Failure> {
        let price = self
            .validate_order(&t.instrument, r)
            .map_err(Failure::NotSent)?;
        let cid = t
            .client_order_id
            .as_ref()
            .ok_or_else(|| Failure::NotSent(validation()))?;
        if t.action != action(r)
            || cid.as_str().len() != 32
            || !cid.as_str().bytes().all(|b| b.is_ascii_hexdigit())
        {
            return Err(Failure::NotSent(validation()));
        }
        let side = if r.side == Side::Buy { "bid" } else { "ask" };
        let path = match E::API {
            Protocol::Upbit => "/v1/orders",
            Protocol::Bithumb => "/v2/orders",
        };
        let v = self
            .write(
                path,
                Priority::Order,
                &[
                    ("market", &t.instrument.code),
                    ("side", side),
                    ("volume", &r.qty.get().normalize().to_string()),
                    ("price", &price.get().normalize().to_string()),
                    (E::API.order_type(), "limit"),
                    (E::API.client_id(), cid.as_str()),
                ],
            )
            .await?;
        // A receipt belongs to the submitted intent. Missing or mismatched
        // identity is never grounds to send the order again.
        if v["market"] != t.instrument.code
            || v["side"] != side
            || v[E::API.order_type()] != "limit"
            || v[E::API.client_id()] != cid.as_str()
            || (!v["price"].is_null() && num(&v["price"]) != Ok(price))
            || (!v["volume"].is_null() && num(&v["volume"]) != Ok(r.qty))
        {
            return Err(Failure::Unknown(invalid()));
        }
        let number = text(&v[E::API.mutation_id()]).map_err(Failure::Unknown)?;
        Ok(OrderAck {
            order: self
                .reference(&t.instrument, number)
                .map_err(Failure::Unknown)?,
            client_order_id: Some(cid.clone()),
            effective_tif: Some(TimeInForce::Gtc),
        })
    }

    fn decode_order(&self, a: &Value, summary: bool) -> Result<Order, Error> {
        let id = InstrumentId::new(self.id(), text(&a["market"])?);
        self.validate(&id, 1).map_err(|_| invalid())?;
        let (number, kind) = if summary {
            (E::API.mutation_id(), E::API.order_type())
        } else {
            ("uuid", "ord_type")
        };
        let reference = self.reference(&id, text(&a[number])?)?;
        let side = direction(&a["side"])?;
        let code = text(&a[kind])?;
        let kind = match code {
            "limit" => {
                let price = num(&a["price"])?;
                if price <= Price::ZERO {
                    return Err(invalid());
                }
                Some(OrderKind::Limit(price))
            }
            "market" | "price" => Some(OrderKind::Market),
            _ => None,
        };
        let filled: Qty = num(&a["executed_volume"])?;
        let state = text(&a["state"])?;
        // A quote-sized market buy has no initial base quantity. Only its
        // terminal executed quantity is knowable.
        let qty = if a["volume"].is_null() && code == "price" && matches!(state, "done" | "cancel")
        {
            filled
        } else {
            num(&a["volume"])?
        };
        if filled < Qty::ZERO || filled > qty || (qty == Qty::ZERO && code != "price") {
            return Err(invalid());
        }
        let status = match state {
            "wait" | "watch" if filled > Qty::ZERO => OrderStatus::PartiallyFilled,
            "wait" | "watch" => OrderStatus::Accepted,
            "done" if filled == qty => OrderStatus::Filled,
            "done" => return Err(invalid()),
            "cancel" => OrderStatus::Canceled,
            _ => OrderStatus::Unknown,
        };
        let average_price = if filled > Qty::ZERO && !a["executed_funds"].is_null() {
            let funds: Money = num(&a["executed_funds"])?;
            let avg = funds
                .get()
                .checked_div(filled.get())
                .map(Price::new)
                .ok_or_else(invalid)?;
            if avg <= Price::ZERO {
                return Err(invalid());
            }
            Some(avg)
        } else {
            None
        };
        let tif = match a["time_in_force"].as_str() {
            Some("ioc") => Some(TimeInForce::Ioc),
            Some("fok") => Some(TimeInForce::Fok),
            Some("gtc" | "post_only" | "") | None if code == "limit" => Some(TimeInForce::Gtc),
            _ => None,
        };
        Ok(Order {
            reference,
            client_order_id: client_id(&a[E::API.client_id()])?,
            side,
            kind,
            venue_kind: Some(code.into()),
            tif,
            effect: Some(effect(side)),
            qty,
            filled,
            average_price,
            status,
            replaced_by: None,
            created_at: Some(iso(&a["created_at"])?),
        })
    }

    async fn detail(&self, reference: &OrderRef) -> Result<(Order, Value), Error> {
        self.verify(reference)?;
        let v = self
            .read("/v1/order", &[("uuid", reference.order_id.as_str())])
            .await?;
        let order = self.decode_order(&v, false)?;
        if order.reference != *reference {
            return Err(invalid());
        }
        Ok((order, v))
    }

    /// Reads one order by the stable exchange reference returned by this account.
    pub async fn order(&self, reference: &OrderRef) -> Result<Order, Error> {
        self.detail(reference).await.map(|(order, _)| order)
    }

    /// Retrieves individual executions for a single order. Incomplete or
    /// duplicated trade arrays fail the query instead of understating fills.
    pub async fn order_fills(&self, reference: &OrderRef) -> Result<Vec<Fill>, Error> {
        let (order, v) = self.detail(reference).await?;
        let mut fills = Vec::new();
        let mut ids = std::collections::HashSet::new();
        let mut total = Qty::ZERO;
        for a in rows(&v["trades"])? {
            matches_symbol(&a["market"], &reference.instrument)?;
            let id = text(&a["uuid"])?;
            let price = num(&a["price"])?;
            let qty: Qty = num(&a["volume"])?;
            if !ids.insert(id)
                || direction(&a["side"])? != order.side
                || price <= Price::ZERO
                || qty <= Qty::ZERO
            {
                return Err(invalid());
            }
            total = Qty::new(total.get().checked_add(qty.get()).ok_or_else(invalid)?);
            fills.push(Fill {
                order: reference.clone(),
                id: Some(id.into()),
                side: order.side,
                price,
                qty,
                cumulative: None,
                time: iso(&a["created_at"])?,
            });
        }
        if total != order.filled
            || (!v["trades_count"].is_null() && num::<usize>(&v["trades_count"])? != fills.len())
        {
            return Err(invalid());
        }
        fills.sort_by_key(|f| f.time);
        Ok(fills)
    }

    /// Lists waiting orders. Both page numbering and opaque cursors are bounded.
    pub async fn open_orders(&self, id: Option<&InstrumentId>) -> Result<Vec<Order>, Error> {
        if let Some(id) = id {
            self.validate(id, 1)?;
        }
        let mut result = Vec::new();
        let mut seen = std::collections::HashSet::new();
        let mut cursors = std::collections::HashSet::new();
        let mut cursor = String::new();
        for page in 1..=100 {
            let number = page.to_string();
            let mut params = vec![("state", "wait"), ("limit", "100"), ("order_by", "asc")];
            if let Some(id) = id {
                params.push(("market", &id.code));
            }
            let path = match E::API {
                Protocol::Upbit => {
                    params.push(("page", &number));
                    "/v1/orders/open"
                }
                Protocol::Bithumb => {
                    if !cursor.is_empty() {
                        params.push(("next_key", &cursor));
                    }
                    "/v2/orders/pending"
                }
            };
            let v = self.read(path, &params).await?;
            let page = match E::API {
                Protocol::Upbit => rows(&v)?,
                Protocol::Bithumb => rows(&v["data"])?,
            };
            for a in page {
                let order = self.decode_order(a, true)?;
                if id.is_some_and(|id| id != &order.reference.instrument)
                    || !seen.insert(order.reference.order_id.clone())
                    || !matches!(
                        order.status,
                        OrderStatus::Accepted | OrderStatus::PartiallyFilled
                    )
                {
                    return Err(invalid());
                }
                result.push(order);
            }
            match E::API {
                Protocol::Upbit if page.len() == 100 => continue,
                Protocol::Bithumb if v["has_next"].as_bool().ok_or_else(invalid)? => {
                    cursor = text(&v["next_key"])?.to_owned();
                    if cursor.len() > 4096
                        || cursor.contains('&')
                        || !cursors.insert(cursor.clone())
                    {
                        return Err(invalid());
                    }
                }
                _ => return Ok(result),
            }
        }
        Err(invalid())
    }
}

impl<E: Krw> OrderEntry for Client<E> {
    fn prepare(&self, p: &SpotInstrument, r: OrderRequest<()>) -> Result<PreparedOrder<()>, Error> {
        let scope = self.scope()?;
        self.validate_order(&p.id, &r)?;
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
        if let Err(e) = self.verify(order) {
            return SubmitOutcome::NotSent(e);
        }
        let ticket = OrderTicket::cancel(order, self.inner.now());
        let path = match E::API {
            Protocol::Upbit => "/v1/order",
            Protocol::Bithumb => "/v2/order",
        };
        let field = E::API.mutation_id();
        let number = order.order_id.as_str();
        let result = self
            .write(path, Priority::Cancel, &[(field, number)])
            .await
            .and_then(|v| {
                if v[field] != number
                    || (!v["market"].is_null() && v["market"] != order.instrument.code)
                {
                    return Err(Failure::Unknown(invalid()));
                }
                Ok(CancelAccepted)
            });
        outcome(result, ticket)
    }
    async fn lookup(&self, t: &OrderTicket) -> Result<Lookup, Error> {
        self.validate(&t.instrument, 1)?;
        let result = match &t.action {
            TicketAction::Cancel(reference) if reference.instrument == t.instrument => {
                self.order(reference).await
            }
            TicketAction::Place {
                side, kind, qty, ..
            } => {
                let cid = t.client_order_id.as_ref().ok_or_else(validation)?;
                if !safe_id(cid.as_str()) {
                    return Err(validation());
                }
                self.read("/v1/order", &[(E::API.client_id(), cid.as_str())])
                    .await
                    .and_then(|v| {
                        let order = self.decode_order(&v, false)?;
                        if order.reference.instrument != t.instrument
                            || order.client_order_id != t.client_order_id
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

impl<E: Krw> AccountRead for Client<E> {
    async fn balances(&self) -> Result<Vec<Balance>, Error> {
        let v = self.read("/v1/accounts", &[]).await?;
        let mut assets = std::collections::HashSet::new();
        rows(&v)?
            .iter()
            .map(|a| {
                let asset = text(&a["currency"])?;
                let available: Money = num(&a["balance"])?;
                let locked: Money = num(&a["locked"])?;
                if !assets.insert(asset) || available < Money::ZERO || locked < Money::ZERO {
                    return Err(invalid());
                }
                let total = Money::new(
                    available
                        .get()
                        .checked_add(locked.get())
                        .ok_or_else(invalid)?,
                );
                Ok(Balance {
                    asset: asset.into(),
                    total,
                    available,
                })
            })
            .collect()
    }
    async fn buying_power(&self, id: &InstrumentId) -> Result<Money, Error> {
        self.validate(id, 1)?;
        let (quote, base) = id.code.split_once('-').ok_or_else(validation)?;
        if quote.is_empty() || base.is_empty() || base.contains('-') {
            return Err(validation());
        }
        Ok(self
            .balances()
            .await?
            .into_iter()
            .find(|b| b.asset == quote)
            .map_or(Money::ZERO, |b| b.available))
    }
}
