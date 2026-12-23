//! Checks shared by every venue adapter.

use std::time::Duration;

use cex_core::{
    Amendment, ErrorKind, Instrument, Lookup, Order, OrderAmend, OrderEntry, OrderKind, OrderQuery,
    OrderRef, OrderRequest, OrderStatus, PositionEffect, Price, Qty, Side, SubmitOutcome,
    TimeInForce,
};

/// Places a resting buy order, finds it in every query, cancels it and checks
/// that invalid orders are refused locally.
///
/// `price` must be valid and low enough not to trade.
///
/// # Panics
///
/// Panics when the venue breaks the contract of the capability traits.
pub async fn order_lifecycle<V>(venue: &V, instrument: &V::Instrument, price: Price, qty: Qty)
where
    V: OrderEntry + OrderQuery,
{
    let request = |price, qty| OrderRequest::limit(Side::Buy, PositionEffect::Open, price, qty);

    let refused = venue.place(instrument, request(Price::ZERO, qty)).await;
    assert!(
        matches!(&refused, SubmitOutcome::NotSent(error) if error.kind == ErrorKind::Validation),
        "a zero price must be refused before sending, got {refused:?}"
    );

    let prepared = venue
        .prepare(instrument, request(price, qty))
        .expect("a valid order must prepare");
    let ticket = prepared.ticket().clone();
    assert_eq!(&ticket.instrument, instrument.id());

    let ack = match venue.submit(prepared).await {
        SubmitOutcome::Accepted(ack) => ack,
        other => panic!("a valid order must be accepted, got {other:?}"),
    };
    assert_ne!(
        ack.effective_tif,
        Some(TimeInForce::Resting),
        "the acknowledgement must name the applied time in force"
    );

    let order = wait_until(venue, &ack.order, "must become open", is_open).await;
    assert_eq!(order.kind, Some(OrderKind::Limit(price)));
    assert_eq!((order.qty, order.filled), (qty, Qty::ZERO));

    let open = venue
        .open_orders(Some(instrument.id()))
        .await
        .expect("open orders must be queryable");
    assert!(open.iter().any(|open| open.reference == ack.order));

    match venue.lookup(&ticket).await.expect("lookup must work") {
        Lookup::Found { order, .. } => assert_eq!(order.reference, ack.order),
        Lookup::Ambiguous(orders) => {
            assert!(orders.iter().any(|order| order.reference == ack.order));
        }
        Lookup::NotFound => panic!("an accepted order must be found from its ticket"),
    }

    cancel_and_confirm(venue, &ack.order).await;
}

/// Amends an open order and follows it, possibly under a new number, until it
/// is canceled.
///
/// `from` and `to` must be valid and low enough not to trade.
///
/// # Panics
///
/// Panics when the venue breaks the contract of the capability traits.
pub async fn amend_lifecycle<V>(
    venue: &V,
    instrument: &V::Instrument,
    from: Price,
    to: Price,
    qty: Qty,
) where
    V: OrderAmend + OrderQuery,
{
    let request = OrderRequest::limit(Side::Buy, PositionEffect::Open, from, qty);
    let original = match venue.place(instrument, request).await {
        SubmitOutcome::Accepted(ack) => ack.order,
        other => panic!("a valid order must be accepted, got {other:?}"),
    };
    let order = wait_until(venue, &original, "must become open", is_open).await;
    let change = Amendment { price: to, qty };
    let live = match venue.amend(instrument, &order, change).await {
        SubmitOutcome::Accepted(ack) => ack.order,
        other => panic!("an open order must be amendable, got {other:?}"),
    };
    wait_until(venue, &live, "must show the new price", |order| {
        is_open(order) && order.kind == Some(OrderKind::Limit(to))
    })
    .await;
    if live != original {
        let replaced = wait_until(venue, &original, "must be marked as replaced", |order| {
            order.status == OrderStatus::Replaced
        })
        .await;
        assert_eq!(replaced.replaced_by.as_ref(), Some(&live));
    }
    cancel_and_confirm(venue, &live).await;
}

/// Cancels an open order and waits until the venue shows that it ended.
///
/// # Panics
///
/// Panics when the order is still live after ten seconds.
pub async fn cancel_and_confirm<V: OrderEntry + OrderQuery>(venue: &V, order: &OrderRef) {
    let canceled = venue.cancel(order).await;
    assert!(
        matches!(canceled, SubmitOutcome::Accepted(_)),
        "an open order must be cancelable, got {canceled:?}"
    );
    wait_until(venue, order, "must end as canceled", |order| {
        order.status == OrderStatus::Canceled
    })
    .await;
    let open = venue
        .open_orders(Some(&order.instrument))
        .await
        .expect("open orders must be queryable");
    assert!(
        open.iter().all(|open| open.reference != *order),
        "a canceled order must not be listed as open"
    );
}

fn is_open(order: &Order) -> bool {
    order.status == OrderStatus::Accepted
}

/// Polls an order, because venues may show changes with a delay.
async fn wait_until<V: OrderQuery>(
    venue: &V,
    reference: &OrderRef,
    expectation: &str,
    done: impl Fn(&Order) -> bool,
) -> Order {
    let mut last = None;
    for _ in 0..20 {
        let result = venue.order(reference).await;
        match result {
            Ok(order) if done(&order) => return order,
            other => last = Some(other),
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    panic!("the order {expectation}, last seen: {last:?}");
}
