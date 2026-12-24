//! Prices, order books, trades and candles.

use cex_core::{
    Candle, CandleRequest, Error, ErrorKind, InstrumentId, Interval, Level, MarketData, OrderBook,
    Price, Qty, Side, Ticker, Timestamp, Trade,
};
use cex_krx::token::Issuer;
use cex_krx::wire::{MAX_PAGES, decode, require_positive, too_many_pages};
use cex_krx::{Date, Pages};
use cex_runtime::Priority;
use serde::Deserialize;
use serde_json::{Map, Value, json};

use crate::client::{Call, Kiwoom};
use crate::wire::{as_price, as_qty, price, qty, unexpected};

const PRICE: Call = Call::new("/api/dostk/stkinfo", "ka10001", 5);
const TRADES: Call = Call::new("/api/dostk/stkinfo", "ka10003", 5);
const BOOK: Call = Call::new("/api/dostk/mrkcond", "ka10004", 3);
const MINUTES: Call = Call::new("/api/dostk/chart", "ka10080", 3);
const DAYS: Call = Call::new("/api/dostk/chart", "ka10081", 3);
const WEEKS: Call = Call::new("/api/dostk/chart", "ka10082", 3);

/// Current state of a product.
#[derive(Deserialize)]
pub(crate) struct Quote {
    #[serde(deserialize_with = "as_price")]
    pub(crate) cur_prc: Price,
    #[serde(default)]
    upl_pric: String,
    #[serde(default)]
    lst_pric: String,
}

impl Quote {
    /// Returns the lowest and highest price, if there are any.
    pub(crate) fn limits(&self) -> Option<(Price, Price)> {
        let positive = |text: &str| price(text).filter(|price| *price > Price::ZERO);
        Some((positive(&self.lst_pric)?, positive(&self.upl_pric)?))
    }
}

#[derive(Deserialize)]
struct Trades {
    #[serde(default)]
    cntr_infr: Vec<TradeRow>,
}

#[derive(Deserialize)]
struct TradeRow {
    tm: String,
    #[serde(deserialize_with = "as_price")]
    cur_prc: Price,
    /// Its sign shows the side.
    cntr_trde_qty: String,
}

/// Every function names its list differently.
#[derive(Deserialize)]
struct Chart {
    #[serde(
        default,
        alias = "stk_min_pole_chart_qry",
        alias = "stk_dt_pole_chart_qry",
        alias = "stk_stk_pole_chart_qry"
    )]
    rows: Vec<CandleRow>,
}

#[derive(Deserialize)]
struct CandleRow {
    /// Date and time of a minute.
    #[serde(default)]
    cntr_tm: String,
    /// Day, or a day of the week.
    #[serde(default)]
    dt: String,
    #[serde(deserialize_with = "as_price")]
    open_pric: Price,
    #[serde(deserialize_with = "as_price")]
    high_pric: Price,
    #[serde(deserialize_with = "as_price")]
    low_pric: Price,
    #[serde(deserialize_with = "as_price")]
    cur_prc: Price,
    #[serde(deserialize_with = "as_qty")]
    trde_qty: Qty,
}

impl CandleRow {
    fn start(&self, weekly: bool) -> Option<Timestamp> {
        if self.dt.is_empty() {
            let (date, time) = self.cntr_tm.split_at_checked(8)?;
            return Date::parse(date)?.time(time);
        }
        let date = Date::parse(&self.dt)?;
        Some(if weekly { date.monday() } else { date }.at(0))
    }

    fn candle(self, weekly: bool) -> Result<Candle, Error> {
        Ok(Candle {
            start: self.start(weekly).ok_or_else(|| unexpected("time"))?,
            open: self.open_pric,
            high: self.high_pric,
            low: self.low_pric,
            close: self.cur_prc,
            volume: self.trde_qty,
        })
    }

    /// Whether the venue sent an empty row instead of an empty list.
    fn is_blank(&self) -> bool {
        self.cntr_tm.trim().is_empty() && self.dt.trim().is_empty()
    }
}

/// Reads one side of an order book. The best level has a name of its own.
fn levels(book: &Map<String, Value>, side: &str, depth: usize) -> Option<Vec<Level>> {
    let mut levels = Vec::new();
    for level in 1..=depth.min(10) {
        let field = |what: &str| {
            let name = match level {
                1 => format!("{side}_fpr_{what}"),
                _ => format!("{side}_{level}th_pre_{what}"),
            };
            book.get(&name)?.as_str()
        };
        let (price, qty) = (price(field("bid")?)?, qty(field("req")?)?);
        // Missing levels are zero, and so is the best price while a call
        // auction is running.
        if price > Price::ZERO && qty > Qty::ZERO {
            levels.push(Level { price, qty });
        }
    }
    Some(levels)
}

fn minutes_body(code: &str, minutes: &str, date: Date) -> Value {
    json!({
        "stk_cd": code,
        "tic_scope": minutes,
        "upd_stkpc_tp": "1",
        "base_dt": date.to_string(),
    })
}

impl Kiwoom {
    pub(crate) async fn quote(&self, code: &str) -> Result<Quote, Error> {
        let body = json!({"stk_cd": code});
        self.query(PRICE, Priority::Query, &body).await
    }

    /// Returns when the last minute with a trade began.
    pub(crate) async fn last_minute(&self, code: &str) -> Result<Option<Timestamp>, Error> {
        let body = minutes_body(code, "1", self.today());
        let chart: Chart = self.query(MINUTES, Priority::Query, &body).await?;
        let newest = chart.rows.into_iter().find(|row| !row.is_blank());
        let start = newest.map(|row| row.start(false).ok_or_else(|| unexpected("time")));
        start.transpose()
    }

    async fn collect(
        &self,
        call: Call,
        body: &Value,
        mut candles: Pages,
    ) -> Result<Vec<Candle>, Error> {
        let deadline = self.deadline();
        let mut next: Option<String> = None;
        for _ in 0..MAX_PAGES {
            let page = self.page(deadline, call, Priority::Query, body, next.as_deref());
            let page = page.await?;
            let rows = decode::<Chart>(&page.body)?.rows.into_iter();
            let rows = rows.filter(|row| !row.is_blank());
            let part: Result<_, _> = rows.map(|row| row.candle(call == WEEKS)).collect();
            // The first pages can all be newer than what is wanted.
            candles.add(part?);
            next = page.next;
            if candles.is_full() || next.is_none() {
                return Ok(candles.finish());
            }
        }
        Err(too_many_pages())
    }
}

/// Data of the KRX. Prices of Nextrade, the second Korean exchange, are not
/// included.
impl MarketData for Kiwoom {
    /// Fetches the last price. The venue does not say when it was traded.
    async fn ticker(&self, id: &InstrumentId) -> Result<Ticker, Error> {
        let quote = self.quote(self.code(id)?).await?;
        if quote.cur_prc <= Price::ZERO {
            let message = format!("{id} has no price");
            return Err(Error::new(ErrorKind::Unavailable, message));
        }
        Ok(Ticker {
            instrument: id.clone(),
            last: quote.cur_prc,
            time: None,
        })
    }

    /// Fetches up to ten levels per side. The venue reports a time of day
    /// without a date, so the result has no time.
    async fn order_book(&self, id: &InstrumentId, depth: usize) -> Result<OrderBook, Error> {
        require_positive(depth)?;
        let body = json!({"stk_cd": self.code(id)?});
        let book: Map<String, Value> = self.query(BOOK, Priority::Query, &body).await?;
        let side = |side| levels(&book, side, depth).ok_or_else(|| unexpected("order book level"));
        Ok(OrderBook {
            instrument: id.clone(),
            bids: side("buy")?,
            asks: side("sel")?,
            time: None,
        })
    }

    /// Fetches the newest trades of the last trading day, one page at most.
    /// This takes two requests, because the venue lists trades without their
    /// date.
    async fn recent_trades(&self, id: &InstrumentId, limit: usize) -> Result<Vec<Trade>, Error> {
        require_positive(limit)?;
        let code = self.code(id)?;
        let body = json!({"stk_cd": code});
        let trades: Trades = self.query(TRADES, Priority::Query, &body).await?;
        let rows = trades.cntr_infr.into_iter();
        let rows: Vec<_> = rows.filter(|row| !row.tm.trim().is_empty()).collect();
        if rows.is_empty() {
            return Ok(Vec::new());
        }
        let newest = self.last_minute(code).await?;
        let date = Date::of(newest.ok_or_else(|| unexpected("lack of candles"))?);
        let trade = |row: TradeRow| {
            Ok(Trade {
                instrument: id.clone(),
                id: None,
                price: row.cur_prc,
                qty: qty(&row.cntr_trde_qty).ok_or_else(|| unexpected("quantity"))?,
                taker: taker(&row.cntr_trde_qty),
                time: date.time(&row.tm).ok_or_else(|| unexpected("time"))?,
            })
        };
        rows.into_iter().take(limit).map(trade).collect()
    }

    /// Fetches candles of up to one hour, a day or a week. Longer results take
    /// several requests, which share one time limit.
    ///
    /// Days start at midnight in Korea and weeks on Monday. Prices are adjusted
    /// for splits. Old daily and weekly candles are reached from today on, since
    /// the adjustment depends on the day that a request starts with.
    async fn candles(
        &self,
        id: &InstrumentId,
        request: CandleRequest,
    ) -> Result<Vec<Candle>, Error> {
        require_positive(request.limit)?;
        let code = self.code(id)?;
        let before = request.before.unwrap_or(Timestamp(self.now().0 + 1));
        let candles = Pages::new(before, request.limit);
        let minutes = match request.interval {
            Interval::M1 => "1",
            Interval::M3 => "3",
            Interval::M5 => "5",
            Interval::M15 => "15",
            Interval::M30 => "30",
            Interval::H1 => "60",
            Interval::D1 | Interval::W1 => {
                let today = self.today().to_string();
                let body = json!({"stk_cd": code, "base_dt": today, "upd_stkpc_tp": "1"});
                let weekly = request.interval == Interval::W1;
                let call = if weekly { WEEKS } else { DAYS };
                return self.collect(call, &body, candles).await;
            }
            _ => return Err(Error::unsupported("this candle length is not available")),
        };
        let last = Date::of(Timestamp(before.0.saturating_sub(1)));
        let body = minutes_body(code, minutes, last);
        self.collect(MINUTES, &body, candles).await
    }
}

/// Reads the side that caused a trade from the sign of its quantity.
pub(crate) fn taker(qty: &str) -> Option<Side> {
    match qty.trim().chars().next() {
        Some('+') => Some(Side::Buy),
        Some('-') => Some(Side::Sell),
        _ => None,
    }
}
