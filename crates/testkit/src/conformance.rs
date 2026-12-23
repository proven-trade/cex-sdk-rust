//! Checks shared by every venue adapter.

use cex_core::{
    ErrorKind, Instrument, Lookup, OrderEntry, OrderKind, OrderQuery, OrderRequest, OrderStatus,
    PositionEffect, Price, Qty, Side, SubmitOutcome, TimeInForce,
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

    let order = venue
        .order(&ack.order)
        .await
        .expect("the order must be queryable");
    assert_eq!(order.kind, OrderKind::Limit(price));
    assert_eq!((order.qty, order.filled), (qty, Qty::ZERO));
    assert_eq!(order.status, OrderStatus::Accepted);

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

    let canceled = venue.cancel(&ack.order).await;
    assert!(
        matches!(canceled, SubmitOutcome::Accepted(_)),
        "an open order must be cancelable, got {canceled:?}"
    );
}
