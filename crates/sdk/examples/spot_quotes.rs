//! Public, read-only smoke check. Never uses account credentials.
use cex_sdk::*;

async fn check<V: InstrumentCatalog + MarketData>(client: V, code: &str) -> Result<(), Error> {
    let pair = client.instrument(code).await?;
    let id = pair.id();
    let ticker = client.ticker(id).await?;
    let book = client.order_book(id, 5).await?;
    let trades = client.recent_trades(id, 3).await?;
    let request = CandleRequest {
        interval: Interval::M1,
        before: None,
        limit: 3,
    };
    let bars = client.candles(id, request).await?;
    // Check the exclusive upper bound against a recent page and also
    // exercise daily intervals, which have venue-specific session boundaries.
    let cutoff = bars
        .first()
        .ok_or_else(|| Error::new(ErrorKind::Unavailable, "empty 1m candle page"))?
        .start;
    let previous = client
        .candles(
            id,
            CandleRequest {
                before: Some(cutoff),
                ..request
            },
        )
        .await?;
    let daily = client
        .candles(
            id,
            CandleRequest {
                interval: Interval::D1,
                ..request
            },
        )
        .await?;
    println!(
        "{id} last={} bids={} asks={} trades={} 1m={} previous={} 1d={}",
        ticker.last,
        book.bids.len(),
        book.asks.len(),
        trades.len(),
        bars.len(),
        previous.len(),
        daily.len()
    );
    if book.bids.is_empty()
        || book.asks.is_empty()
        || trades.is_empty()
        || previous.is_empty()
        || daily.is_empty()
    {
        return Err(Error::new(ErrorKind::Unavailable, "empty public feed"));
    }
    Ok(())
}
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Error> {
    let mut failed = false;
    macro_rules! run {
        ($venue:ident,$code:literal) => {
            if let Err(error) = check($venue::Spot::new(Default::default())?, $code).await {
                eprintln!("{} {error}", stringify!($venue));
                failed = true;
            }
        };
    }
    run!(binance_spot, "BTCUSDT");
    run!(upbit, "KRW-BTC");
    run!(bithumb, "KRW-BTC");
    run!(coinone, "KRW-BTC");
    run!(korbit, "btc_krw");
    run!(bybit, "BTCUSDT");
    run!(bitget, "BTCUSDT");
    run!(okx, "BTC-USDT");
    run!(kraken, "XBTUSD");
    run!(coinbase, "BTC-USD");
    run!(kucoin, "BTC-USDT");
    run!(gateio, "BTC_USDT");
    run!(htx, "btcusdt");
    run!(mexc, "BTCUSDT");
    run!(cryptocom, "BTC_USDT");
    if failed {
        return Err(Error::new(
            ErrorKind::Unavailable,
            "one or more feeds failed",
        ));
    }
    Ok(())
}
