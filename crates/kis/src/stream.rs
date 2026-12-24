//! Real-time order books, trades and order events.

use cex_core::{
    Error, ErrorKind, EventStream, InstrumentId, Level, MarketChannel, MarketEvent, MarketStream,
    OrderBook, OrderEvent, OrderEvents, Price, Qty, Side, Trade,
};
use cex_krx::Date;
use cex_krx::hub::{Settings, Topic};

use crate::client::{Environment, Kis, MAX_TIMEOUT};
use crate::notice::{NOTICES, NOTICES_PAPER};
use crate::protocol::Messages;

pub(crate) const TRADES: &str = "H0STCNT0";
pub(crate) const BOOK: &str = "H0STASP0";
const LEVELS: usize = 10;

impl Kis {
    fn stream_settings(&self) -> Settings {
        let config = &self.inner.config;
        Settings::new(&config.http, config.timeout.min(MAX_TIMEOUT))
    }
}

impl MarketStream for Kis {
    /// Events come from the KRX. All streams of a client share one connection,
    /// because KIS allows one per app key, and each channel of each instrument
    /// takes one of its 41 registrations. Use one client per app key. The
    /// connection is not encrypted, since KIS offers no other.
    ///
    /// KIS accepts unknown codes and stays silent, so use instruments from
    /// [`cex_core::InstrumentCatalog`].
    ///
    /// # Errors
    ///
    /// Refuses requests that exceed the registrations.
    async fn market_events(
        &self,
        ids: &[InstrumentId],
        channels: &[MarketChannel],
    ) -> Result<EventStream<MarketEvent>, Error> {
        let mut topics = Vec::new();
        for channel in channels {
            let id = match channel {
                MarketChannel::Book => BOOK,
                MarketChannel::Trades => TRADES,
                _ => return Err(Error::unsupported("this channel is not available")),
            };
            for instrument in ids {
                let key = self.code(instrument)?.to_owned();
                let topic = Topic { id, key };
                if !topics.contains(&topic) {
                    topics.push(topic);
                }
            }
        }
        if topics.is_empty() {
            let message = "at least one instrument and one channel must be requested";
            return Err(Error::new(ErrorKind::Validation, message));
        }
        let (hub, settings) = (&self.inner.hub, self.stream_settings());
        hub.market(|| Messages::new(self.clone()), settings, &topics)
            .await
    }
}

impl OrderEvents for Kis {
    /// Needs an account and the HTS user in the settings.
    ///
    /// Fills arrive as KIS sends them. Every other change, and the totals
    /// after a fill, are fetched with a query, so an [`OrderEvent::Update`]
    /// follows a little later and shows the state at that time. Fills have no
    /// identifier. Compare them with orders by the order number.
    ///
    /// KIS offers no encrypted connection. Notices are encrypted one by one,
    /// but their key and the HTS user travel in clear text, so somebody on the
    /// network path can read and forge fills. Updates come from the protected
    /// REST API. Where the path is not trusted, act on those.
    async fn order_events(&self) -> Result<EventStream<OrderEvent>, Error> {
        self.account()?;
        let user = self.inner.config.hts_id.as_ref().ok_or_else(|| {
            let message = "order events need the HTS user in the settings";
            Error::new(ErrorKind::Validation, message)
        })?;
        let id = match self.inner.config.environment {
            Environment::Live => NOTICES,
            Environment::Paper => NOTICES_PAPER,
        };
        let key = user.clone();
        let topics = [Topic { id, key }];
        let (hub, settings) = (&self.inner.hub, self.stream_settings());
        hub.orders(|| Messages::new(self.clone()), settings, &topics)
            .await
    }
}

pub(crate) fn read_trade(instrument: InstrumentId, record: &[&str]) -> Option<Trade> {
    let date = Date::parse(record.get(33)?)?;
    Some(Trade {
        instrument,
        id: None,
        price: Price::new(record[2].parse().ok()?),
        qty: Qty::new(record[12].parse().ok()?),
        taker: match record[21] {
            "1" => Some(Side::Buy),
            "5" => Some(Side::Sell),
            _ => None,
        },
        time: date.time(record[1])?,
    })
}

pub(crate) fn read_book(
    instrument: InstrumentId,
    today: Date,
    record: &[&str],
) -> Option<OrderBook> {
    let side = |prices: usize, quantities: usize| {
        let mut levels = Vec::with_capacity(LEVELS);
        for level in 0..LEVELS {
            let price = Price::new(record.get(prices + level)?.parse().ok()?);
            let qty = Qty::new(record.get(quantities + level)?.parse().ok()?);
            // Unused levels are zero, and so is the price of market orders
            // during an auction.
            if price > Price::ZERO && qty > Qty::ZERO {
                levels.push(Level { price, qty });
            }
        }
        Some(levels)
    };
    Some(OrderBook {
        instrument,
        asks: side(3, 23)?,
        bids: side(13, 33)?,
        time: today.time(record[1]),
    })
}
