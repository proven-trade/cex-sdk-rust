//! Opt-in read-only smoke tests. These clients have no API credentials.
#![allow(unused_macros)]
macro_rules! public_stream {
    ($feature:literal,$venue:ident,$code:literal) => {
        #[cfg(feature=$feature)]
        #[tokio::test]
        #[ignore = "connects to public market data"]
        async fn $venue() {
            use cex_sdk::*;
            use futures_util::StreamExt;
            use std::time::Duration;
            let client = $venue::Spot::new($venue::Config {
                timeout: Duration::from_secs(20),
                ..Default::default()
            })
            .unwrap();
            let id = InstrumentId::new(client.id(), $code);
            let mut stream = client
                .market_events(
                    std::slice::from_ref(&id),
                    &[MarketChannel::Book, MarketChannel::Trades],
                )
                .await
                .unwrap();
            let (mut book, mut trade) = (false, false);
            let soak = std::env::var("CEX_SPOT_SOAK_SECONDS")
                .map(|s| s.parse::<u64>().unwrap())
                .unwrap_or(0);
            let start = tokio::time::Instant::now();
            let read = async {
                while let Some(item) = stream.next().await {
                    match item.unwrap() {
                        MarketEvent::Book(b) => {
                            assert_eq!(b.instrument, id);
                            if let (Some(bid), Some(ask)) = (b.bids.first(), b.asks.first()) {
                                assert!(bid.price > Price::ZERO && bid.qty > Qty::ZERO);
                                assert!(ask.price > Price::ZERO && ask.qty > Qty::ZERO);
                                book = true;
                            }
                        }
                        MarketEvent::Trade(t) => {
                            assert_eq!(t.instrument, id);
                            assert!(t.time.0 > 1_500_000_000_000 && t.time.0 < 10_000_000_000_000);
                            assert!(t.price > Price::ZERO && t.qty > Qty::ZERO);
                            trade = true;
                        }
                        other => panic!("unexpected event {other:?}"),
                    }
                    if book && trade && start.elapsed().as_secs() >= soak {
                        break;
                    }
                }
            };
            let result = tokio::time::timeout(Duration::from_secs(soak.max(45)), read).await;
            assert!(
                result.is_err() || start.elapsed().as_secs() >= soak,
                "socket closed early"
            );
            assert!(book && trade, "{id} book={book} trades={trade}");
        }
    };
}
public_stream!("binance-spot", binance_spot, "BTCUSDT");
public_stream!("upbit", upbit, "KRW-BTC");
public_stream!("bithumb", bithumb, "KRW-BTC");
public_stream!("coinone", coinone, "KRW-BTC");
public_stream!("korbit", korbit, "btc_krw");
public_stream!("bybit", bybit, "BTCUSDT");
public_stream!("bitget", bitget, "BTCUSDT");
public_stream!("okx", okx, "BTC-USDT");
public_stream!("kraken", kraken, "XBTUSD");
public_stream!("coinbase", coinbase, "BTC-USD");
public_stream!("kucoin", kucoin, "BTC-USDT");
public_stream!("gateio", gateio, "BTC_USDT");
public_stream!("htx", htx, "btcusdt");
public_stream!("mexc", mexc, "BTCUSDT");
public_stream!("cryptocom", cryptocom, "BTC_USDT");
