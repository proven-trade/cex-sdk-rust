//! One piece of calling code must work against a futures exchange and a stock
//! broker without changes.

use cex_core::{
    Amendment, ErrorKind, Instrument, Lookup, MarketChannel, MarketEvent, MarketStream, MatchBasis,
    OrderAmend, OrderEntry, OrderKind, OrderQuery, OrderRequest, OrderStatus, OrderTicket,
    PositionEffect, PositionRead, Price, Qty, Rounding, Side, SubmitOutcome, TimeInForce,
    Timestamp,
};
use cex_testkit::{FakeEquity, FakePerp, Fault, conformance};
use futures_util::StreamExt;

fn p(text: &str) -> Price {
    text.parse().unwrap()
}

fn q(text: &str) -> Qty {
    text.parse().unwrap()
}

fn accepted<T: std::fmt::Debug>(outcome: SubmitOutcome<T>) -> T {
    match outcome {
        SubmitOutcome::Accepted(value) => value,
        other => panic!("expected acceptance, got {other:?}"),
    }
}

/// Buys at the bid, reprices, cancels, buys at the ask and sells everything.
/// Returns the applied time in force.
async fn round_trip<V>(venue: &V, instrument: &V::Instrument, qty: Qty) -> Option<TimeInForce>
where
    V: MarketStream + OrderEntry + OrderAmend + OrderQuery + PositionRead,
{
    let id = instrument.id().clone();
    let buy = |price| OrderRequest::limit(Side::Buy, PositionEffect::Open, price, qty);
    let mut events = venue
        .market_events(std::slice::from_ref(&id), &[MarketChannel::Book])
        .await
        .unwrap();
    let Some(Ok(MarketEvent::Book(book))) = events.next().await else {
        panic!("expected an order book");
    };
    let (bid, ask) = (book.bids[0].price, book.asks[0].price);

    let ack = accepted(venue.place(instrument, buy(bid)).await);
    let order = venue.order(&ack.order).await.unwrap();
    assert_eq!(order.status, OrderStatus::Accepted);

    let lower = Price::new(bid.get() * p("0.99").get());
    let lower = instrument.round_price(lower, Rounding::Floor).unwrap();
    let change = Amendment { price: lower, qty };
    let amended = accepted(venue.amend(instrument, &order, change).await);
    assert_eq!(
        venue.order(&amended.order).await.unwrap().kind,
        Some(OrderKind::Limit(lower))
    );
    accepted(venue.cancel(&amended.order).await);
    assert_eq!(
        venue.order(&amended.order).await.unwrap().status,
        OrderStatus::Canceled
    );
    assert!(venue.open_orders(Some(&id)).await.unwrap().is_empty());

    let bought = accepted(venue.place(instrument, buy(ask)).await);
    assert_eq!(
        venue.order(&bought.order).await.unwrap().status,
        OrderStatus::Filled
    );
    assert_eq!(venue.positions().await.unwrap()[0].net, qty.get());

    let sell = OrderRequest::market(Side::Sell, PositionEffect::Reduce, qty);
    accepted(venue.place(instrument, sell).await);
    assert!(venue.positions().await.unwrap().is_empty());
    ack.effective_tif
}

#[tokio::test]
async fn the_same_code_trades_futures_and_stocks() {
    let perp = FakePerp::new();
    let equity = FakeEquity::new();
    assert_eq!(
        round_trip(&perp, &perp.listed(), q("0.010")).await,
        Some(TimeInForce::Gtc)
    );
    assert_eq!(
        round_trip(&equity, &equity.listed(), q("3")).await,
        Some(TimeInForce::Day)
    );
}

#[tokio::test]
async fn both_venues_pass_the_shared_suite() {
    let perp = FakePerp::new();
    conformance::order_lifecycle(&perp, &perp.listed(), p("60000.0"), q("0.010")).await;
    let equity = FakeEquity::new();
    conformance::order_lifecycle(&equity, &equity.listed(), p("70000"), q("3")).await;

    let (from, to) = (p("60000.0"), p("59000.0"));
    conformance::amend_lifecycle(&perp, &perp.listed(), from, to, q("0.010")).await;
    let (from, to) = (p("70000"), p("69000"));
    conformance::amend_lifecycle(&equity, &equity.listed(), from, to, q("3")).await;
}

#[tokio::test]
async fn short_selling_stock_is_refused_before_sending() {
    let venue = FakeEquity::new();
    let request = OrderRequest::limit(Side::Sell, PositionEffect::Open, p("70000"), q("1"));
    let outcome = venue.place(&venue.listed(), request).await;
    assert!(
        matches!(&outcome, SubmitOutcome::NotSent(error) if error.kind == ErrorKind::Unsupported),
        "{outcome:?}"
    );
    assert_eq!(venue.submissions(), 0);
}

async fn lose_response<V: OrderEntry>(
    venue: &V,
    instrument: &V::Instrument,
    price: Price,
    qty: Qty,
) -> MatchBasis {
    let request = OrderRequest::limit(Side::Buy, PositionEffect::Open, price, qty);
    let SubmitOutcome::Unknown(ticket) = venue.place(instrument, request).await else {
        panic!("a lost response must be unknown");
    };
    match venue.lookup(&ticket).await.unwrap() {
        Lookup::Found { order, matched } => {
            assert_eq!(order.status, OrderStatus::Accepted);
            matched
        }
        other => panic!("expected the order, got {other:?}"),
    }
}

#[tokio::test]
async fn a_lost_response_is_unknown_and_sent_once() {
    let perp = FakePerp::new();
    perp.inject(Fault::AfterAccept);
    let matched = lose_response(&perp, &perp.listed(), p("60000.0"), q("0.010")).await;
    assert_eq!((matched, perp.submissions()), (MatchBasis::ExactId, 1));

    let equity = FakeEquity::new();
    equity.inject(Fault::AfterAccept);
    let matched = lose_response(&equity, &equity.listed(), p("70000"), q("3")).await;
    assert_eq!((matched, equity.submissions()), (MatchBasis::Attributes, 1));
}

#[tokio::test]
async fn a_lost_cancel_can_be_checked_on_the_original_order() {
    let venue = FakeEquity::new();
    let request = OrderRequest::limit(Side::Buy, PositionEffect::Open, p("70000"), q("3"));
    let ack = accepted(venue.place(&venue.listed(), request).await);
    venue.inject(Fault::AfterAccept);
    let SubmitOutcome::Unknown(ticket) = venue.cancel(&ack.order).await else {
        panic!("a lost response must be unknown");
    };
    assert!(matches!(
        venue.lookup(&ticket).await.unwrap(),
        Lookup::Found { order, matched: MatchBasis::ExactId }
            if order.reference == ack.order && order.status == OrderStatus::Canceled
    ));
}

#[tokio::test]
async fn identical_stock_orders_are_ambiguous() {
    let venue = FakeEquity::new();
    let listed = venue.listed();
    let request = || OrderRequest::limit(Side::Buy, PositionEffect::Open, p("70000"), q("3"));
    let prepared = venue.prepare(&listed, request()).unwrap();
    let ticket = prepared.ticket().clone();
    accepted(venue.submit(prepared).await);
    accepted(venue.place(&listed, request()).await);
    assert!(matches!(
        venue.lookup(&ticket).await.unwrap(),
        Lookup::Ambiguous(orders) if orders.len() == 2
    ));
}

#[tokio::test]
async fn failures_before_sending_and_refusals_are_distinct() {
    let venue = FakePerp::new();
    let request = || OrderRequest::limit(Side::Buy, PositionEffect::Open, p("60000.0"), q("0.010"));
    venue.inject(Fault::BeforeSend);
    assert!(matches!(
        venue.place(&venue.listed(), request()).await,
        SubmitOutcome::NotSent(error) if error.kind == ErrorKind::Network
    ));
    assert_eq!(venue.submissions(), 0);

    venue.inject(Fault::Reject);
    assert!(matches!(
        venue.place(&venue.listed(), request()).await,
        SubmitOutcome::Rejected(_)
    ));
    assert_eq!(venue.submissions(), 1);
    assert!(venue.open_orders(None).await.unwrap().is_empty());
}

async fn lose_amendment<V: OrderAmend + OrderQuery>(
    venue: &V,
    instrument: &V::Instrument,
    fault: impl FnOnce(),
    (from, to): (Price, Price),
    qty: Qty,
) {
    let request = OrderRequest::limit(Side::Buy, PositionEffect::Open, from, qty);
    let ack = accepted(venue.place(instrument, request).await);
    let order = venue.order(&ack.order).await.unwrap();
    fault();
    let change = Amendment { price: to, qty };
    let SubmitOutcome::Unknown(ticket) = venue.amend(instrument, &order, change).await else {
        panic!("a lost response must be unknown");
    };
    // Reporting only that the original ended would hide a live order.
    match venue.lookup(&ticket).await.unwrap() {
        Lookup::Found { order, .. } => {
            assert_eq!(order.status, OrderStatus::Accepted);
            assert_eq!(order.kind, Some(OrderKind::Limit(to)));
        }
        other => panic!("expected the amended order, got {other:?}"),
    }
}

#[tokio::test]
async fn a_lost_amendment_leads_to_the_live_order() {
    let perp = FakePerp::new();
    let fault = || perp.inject(Fault::AfterAccept);
    let prices = (p("60000.0"), p("59000.0"));
    lose_amendment(&perp, &perp.listed(), fault, prices, q("0.010")).await;

    let equity = FakeEquity::new();
    let fault = || equity.inject(Fault::AfterAccept);
    let prices = (p("70000"), p("69000"));
    lose_amendment(&equity, &equity.listed(), fault, prices, q("3")).await;
}

#[tokio::test(start_paused = true)]
#[should_panic(expected = "must end as canceled")]
async fn the_shared_suite_catches_cancels_that_do_nothing() {
    let venue = FakePerp::new();
    let request = OrderRequest::limit(Side::Buy, PositionEffect::Open, p("60000.0"), q("0.010"));
    let ack = accepted(venue.place(&venue.listed(), request).await);
    venue.inject(Fault::Ignore);
    conformance::cancel_and_confirm(&venue, &ack.order).await;
}

#[tokio::test]
async fn a_replaced_order_never_looks_dead() {
    let venue = FakeEquity::new();
    let listed = venue.listed();
    let request = OrderRequest::limit(Side::Buy, PositionEffect::Open, p("70000"), q("3"));
    let prepared = venue.prepare(&listed, request).unwrap();
    let place_ticket = prepared.ticket().clone();
    let original = accepted(venue.submit(prepared).await).order;
    let order = venue.order(&original).await.unwrap();
    let change = Amendment {
        price: p("69000"),
        qty: q("3"),
    };
    let live = accepted(venue.amend(&listed, &order, change).await).order;
    assert_ne!(live, original);

    let replaced = venue.order(&original).await.unwrap();
    assert_eq!(replaced.status, OrderStatus::Replaced);
    assert_eq!(replaced.replaced_by.as_ref(), Some(&live));
    assert!(!replaced.status.is_terminal());

    let cancel_ticket = OrderTicket::cancel(&original, Timestamp(0));
    let amend_ticket = OrderTicket::amend(&original, change, Timestamp(0));
    for ticket in [place_ticket, cancel_ticket, amend_ticket] {
        match venue.lookup(&ticket).await.unwrap() {
            Lookup::Found { order, .. } => {
                assert_eq!(order.reference, live, "{ticket:?}");
                assert_eq!(order.status, OrderStatus::Accepted);
            }
            other => panic!("expected the live order, got {other:?}"),
        }
    }
    assert_eq!(venue.open_orders(None).await.unwrap().len(), 1);
}
