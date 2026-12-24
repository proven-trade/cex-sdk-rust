//! Queues between one session and many consumers.

use cex_core::{Error, ErrorKind, GapReason};
use cex_runtime::feed;
use futures_util::{FutureExt, StreamExt};

type Item = Result<u32, GapReason>;

/// Returns the next event if there is one now.
fn now(events: &mut feed::Receiver<Item>) -> Option<Option<Result<Item, Error>>> {
    events.next().now_or_never()
}

#[test]
fn delivers_events_in_order() {
    let (sender, mut events) = feed::channel(4, Err);
    assert_eq!(now(&mut events), None);
    sender.send(Ok(1));
    sender.send(Ok(2));
    assert_eq!(now(&mut events), Some(Some(Ok(Ok(1)))));
    assert_eq!(now(&mut events), Some(Some(Ok(Ok(2)))));
    assert_eq!(now(&mut events), None);
}

#[test]
fn reports_what_a_slow_consumer_missed() {
    let (sender, mut events) = feed::channel(2, Err);
    for number in 0..5 {
        sender.send(Ok(number));
    }
    sender.gap(GapReason::Disconnected);
    let mut received = Vec::new();
    while let Some(Some(item)) = now(&mut events) {
        received.push(item.unwrap());
    }
    let lagged = Err(GapReason::Lagged);
    assert_eq!(
        received,
        [Ok(0), Ok(1), lagged, Err(GapReason::Disconnected)]
    );
    sender.gap(GapReason::Reconnected);
    sender.send(Ok(9));
    assert_eq!(
        now(&mut events),
        Some(Some(Ok(Err(GapReason::Reconnected))))
    );
    assert_eq!(now(&mut events), Some(Some(Ok(Ok(9)))));
}

/// Consumers that never noticed an interruption need not hear of its end.
#[test]
fn reports_only_interruptions_that_were_seen() {
    let (sender, mut events) = feed::channel(4, Err);
    sender.gap(GapReason::Reconnected);
    assert_eq!(now(&mut events), None);
    sender.gap(GapReason::Disconnected);
    sender.gap(GapReason::Disconnected);
    sender.gap(GapReason::Reconnected);
    assert_eq!(
        now(&mut events),
        Some(Some(Ok(Err(GapReason::Disconnected))))
    );
    assert_eq!(
        now(&mut events),
        Some(Some(Ok(Err(GapReason::Reconnected))))
    );
    assert_eq!(now(&mut events), None);
}

#[test]
fn ends_with_an_error_even_when_full() {
    let (sender, mut events) = feed::channel(1, Err);
    sender.send(Ok(1));
    sender.send(Ok(2));
    let error = Error::new(ErrorKind::Authentication, "no");
    sender.end(error.clone());
    assert_eq!(now(&mut events), Some(Some(Ok(Ok(1)))));
    assert_eq!(now(&mut events), Some(Some(Ok(Err(GapReason::Lagged)))));
    assert_eq!(now(&mut events), Some(Some(Err(error))));
    assert_eq!(now(&mut events), Some(None));
    assert_eq!(now(&mut events), Some(None));
}

#[tokio::test]
async fn wakes_a_waiting_consumer() {
    let (sender, mut events) = feed::channel(1, Err::<u32, _>);
    let waiting = tokio::spawn(async move { events.next().await });
    tokio::task::yield_now().await;
    sender.send(Ok(1));
    assert_eq!(waiting.await.unwrap(), Some(Ok(Ok(1))));
}
