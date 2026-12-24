//! Real-time order books, trades and order events.

use std::borrow::Cow;
use std::fmt;

use cex_core::Side;
use cex_core::{
    Error, ErrorKind, EventStream, Fill, InstrumentId, Level, MarketChannel, MarketEvent,
    MarketStream, OrderBook, OrderEvent, OrderEvents, Price, Qty, Trade,
};
use cex_krx::history::Change;
use cex_krx::hub::{self, Settings, Topic};
use cex_krx::token::Issuer;
use cex_krx::wire::positive;
use cex_krx::{Date, Exchange};
use serde::Deserialize;
use serde::de::{Deserializer, IgnoredAny, MapAccess, Visitor};

use crate::client::Kiwoom;
use crate::market::taker;
use crate::protocol::Messages;
use crate::trade::{Routing, order_number};
use crate::wire::{plain_code, price, qty};

pub(crate) const TRADES: &str = "0B";
pub(crate) const BOOK: &str = "0D";
pub(crate) const NOTICES: &str = "00";
const LEVELS: usize = 10;
/// Number of the first field of the book: ten ask prices, ten bid prices, ten
/// ask quantities and ten bid quantities.
const FIRST_LEVEL: usize = 41;

impl Kiwoom {
    fn stream_settings(&self) -> Settings {
        Settings::new(&self.inner.config.http, self.timeout())
    }
}

impl MarketStream for Kiwoom {
    /// Events come from the KRX. All streams of a client share one connection,
    /// because Kiwoom allows one per account, with up to 200 products. Use one
    /// client per app key.
    ///
    /// Kiwoom interrupts all connections every morning. Streams report that as
    /// a gap and continue.
    ///
    /// # Errors
    ///
    /// Refuses more products than one connection can have.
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

impl OrderEvents for Kiwoom {
    /// Fills arrive as Kiwoom sends them. Every other change, and the totals
    /// after a fill, are fetched with a query, so an [`OrderEvent::Update`]
    /// follows a little later and shows the state at that time. Kiwoom answers
    /// one such query per second, so updates can lag behind when many orders
    /// change at once.
    async fn order_events(&self) -> Result<EventStream<OrderEvent>, Error> {
        // It covers the whole account.
        let key = String::new();
        let topics = [Topic { id: NOTICES, key }];
        let (hub, settings) = (&self.inner.hub, self.stream_settings());
        hub.orders(|| Messages::new(self.clone()), settings, &topics)
            .await
    }
}

#[derive(Deserialize)]
pub(crate) struct TradeValues<'a> {
    #[serde(rename = "20", borrow)]
    time: Cow<'a, str>,
    #[serde(rename = "10", borrow)]
    price: Cow<'a, str>,
    #[serde(rename = "15", borrow)]
    qty: Cow<'a, str>,
}

impl TradeValues<'_> {
    pub(crate) fn read(&self, instrument: InstrumentId, today: Date) -> Option<Trade> {
        Some(Trade {
            instrument,
            id: None,
            price: price(&self.price).filter(|price| *price > Price::ZERO)?,
            qty: qty(&self.qty).filter(|qty| *qty > Qty::ZERO)?,
            taker: taker(&self.qty),
            time: today.time(&self.time)?,
        })
    }
}

/// Fields of a book, read without copying them.
pub(crate) struct BookValues<'a> {
    time: Option<Cow<'a, str>>,
    levels: [Option<Cow<'a, str>>; 4 * LEVELS],
}

#[derive(Deserialize)]
struct Text<'a>(#[serde(borrow)] Cow<'a, str>);

impl<'de> Deserialize<'de> for BookValues<'de> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Fields;
        impl<'de> Visitor<'de> for Fields {
            type Value = BookValues<'de>;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("numbered fields")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                let mut values = BookValues {
                    time: None,
                    levels: [const { None }; 4 * LEVELS],
                };
                while let Some(Text(name)) = map.next_key()? {
                    let number: usize = name.parse().unwrap_or(0);
                    let level = number.checked_sub(FIRST_LEVEL);
                    let level = level.and_then(|index| values.levels.get_mut(index));
                    let slot = match number {
                        21 => Some(&mut values.time),
                        _ => level,
                    };
                    match slot {
                        Some(slot) => *slot = Some(map.next_value::<Text<'de>>()?.0),
                        None => drop(map.next_value::<IgnoredAny>()?),
                    }
                }
                Ok(values)
            }
        }
        deserializer.deserialize_map(Fields)
    }
}

impl BookValues<'_> {
    pub(crate) fn read(&self, instrument: InstrumentId, today: Date) -> Option<OrderBook> {
        let side = |block: usize| {
            let mut levels = Vec::with_capacity(LEVELS);
            for level in block * LEVELS..(block + 1) * LEVELS {
                let price = price(self.levels[level].as_deref()?)?;
                let qty = qty(self.levels[level + 2 * LEVELS].as_deref()?)?;
                // Unused levels are zero.
                if price > Price::ZERO && qty > Qty::ZERO {
                    levels.push(Level { price, qty });
                }
            }
            Some(levels)
        };
        Some(OrderBook {
            instrument,
            asks: side(0)?,
            bids: side(1)?,
            time: today.time(self.time.as_deref()?),
        })
    }
}

/// News about an order.
#[derive(Default, Deserialize)]
#[serde(default)]
pub(crate) struct NoticeValues {
    #[serde(rename = "9203")]
    number: String,
    #[serde(rename = "9001")]
    code: String,
    /// `접수`, `체결`, `확인`, `취소` or `거부`.
    #[serde(rename = "913")]
    state: String,
    #[serde(rename = "900")]
    order_qty: String,
    #[serde(rename = "904")]
    original: String,
    /// Such as `+매수` or `매수취소`.
    #[serde(rename = "905")]
    kind: String,
    #[serde(rename = "907")]
    side: String,
    #[serde(rename = "908")]
    time: String,
    #[serde(rename = "909")]
    fill_id: String,
    /// Price of this execution. Field 910 may be an average.
    #[serde(rename = "914")]
    fill_price: String,
    /// Quantity of this execution. Field 911 may be the total so far.
    #[serde(rename = "915")]
    fill_qty: String,
    #[serde(rename = "2134")]
    exchange: String,
    /// Whether the broker chose the exchange.
    #[serde(rename = "2136")]
    routed: String,
}

impl NoticeValues {
    /// Returns `None` if something is missing or makes no sense.
    pub(crate) fn read(&self, client: &Kiwoom) -> Option<hub::Notice> {
        let date = client.today();
        let exchange = match (self.routed.trim(), self.exchange.trim()) {
            ("Y", _) => Some(Exchange::Sor),
            (_, "1") => Some(Exchange::Krx),
            (_, "2") => Some(Exchange::Nxt),
            _ => None,
        };
        let routing = Routing {
            date,
            exchange: client.exchange(exchange),
        };
        let code = Some(plain_code(&self.code)).filter(|code| !code.is_empty())?;
        let reference = |number: &str| client.reference(code, number, routing);
        let number = order_number(&self.number)?;
        let original = order_number(&self.original);
        let side = match self.side.trim() {
            "1" => Side::Sell,
            "2" => Side::Buy,
            _ => return None,
        };
        let state = self.state.trim();
        let unsigned = |text: &str| positive(text.trim().trim_start_matches(['+', '-']));
        let fill = match state {
            "체결" => Some(Fill {
                order: reference(&number),
                id: Some(self.fill_id.trim().to_owned()).filter(|id| !id.is_empty()),
                side,
                price: Price::new(unsigned(&self.fill_price)?),
                qty: Qty::new(unsigned(&self.fill_qty)?),
                cumulative: None,
                time: date.time(self.time.trim()).unwrap_or(client.now()),
            }),
            _ => None,
        };
        let cancels = original.is_some() && Change::read(&self.kind, false) == Change::Cancels;
        let ended = match (state, &original) {
            // A confirmed amendment or cancellation.
            ("확인" | "취소", Some(original)) => Some(original.clone()),
            // The rest of an IOC or FOK order, or a refused order.
            ("취소" | "거부", None) => Some(number.clone()),
            _ => None,
        };
        // A cancellation has its own number, but is no order.
        let own = (!cancels).then_some(&number);
        // Fills of an amended order do not change the original.
        let original = original.as_ref().filter(|_| fill.is_none());
        let affected = own.into_iter().chain(original);
        Some(hub::Notice {
            date,
            affected: affected.map(|number| reference(number)).collect(),
            fill,
            order_qty: unsigned(&self.order_qty).map(Qty::new),
            ended,
        })
    }
}
