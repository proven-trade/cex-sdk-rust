//! Prices, order books, trades and candles.

use cex_core::{
    Candle, CandleRequest, Error, ErrorKind, InstrumentId, Interval, Level, MarketData, OrderBook,
    Price, Qty, Ticker, Timestamp, Trade,
};
use cex_runtime::{Priority, Query};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::{Map, Value};
use tokio::time::Instant;

use crate::client::{Call, Environment, Kis};
use crate::error::decode;
use crate::time::{Date, time_of_day};

const PRICE: Call = quotation(
    "/uapi/domestic-stock/v1/quotations/inquire-price",
    "FHKST01010100",
);
const BOOK: Call = quotation(
    "/uapi/domestic-stock/v1/quotations/inquire-asking-price-exp-ccn",
    "FHKST01010200",
);
const TRADES: Call = quotation(
    "/uapi/domestic-stock/v1/quotations/inquire-ccnl",
    "FHKST01010300",
);
const DAILY: Call = quotation(
    "/uapi/domestic-stock/v1/quotations/inquire-daily-itemchartprice",
    "FHKST03010100",
);
/// Minutes of today only, 30 at a time.
const MINUTES_TODAY: Call = quotation(
    "/uapi/domestic-stock/v1/quotations/inquire-time-itemchartprice",
    "FHKST03010200",
);
/// Minutes of up to a year, 120 at a time.
const MINUTES: Call = Call {
    path: "/uapi/domestic-stock/v1/quotations/inquire-time-dailychartprice",
    live: "FHKST03010230",
    paper: None,
};

const fn quotation(path: &'static str, id: &'static str) -> Call {
    Call {
        path,
        live: id,
        paper: Some(id),
    }
}

#[derive(Deserialize)]
struct Output<T> {
    output: T,
}

#[derive(Deserialize)]
struct Book {
    output1: Map<String, Value>,
}

#[derive(Deserialize)]
struct Chart {
    #[serde(default)]
    output2: Vec<Value>,
}

/// Current state of a product.
#[derive(Deserialize)]
pub(crate) struct Quote {
    stck_prpr: Price,
    stck_mxpr: Option<Price>,
    stck_llam: Option<Price>,
    temp_stop_yn: Option<String>,
    iscd_stat_cls_code: Option<String>,
}

impl Quote {
    pub(crate) fn halted(&self) -> bool {
        self.temp_stop_yn.as_deref() == Some("Y")
            || self.iscd_stat_cls_code.as_deref() == Some("58")
    }

    /// Returns the lowest and highest price, if there are any.
    pub(crate) fn limits(&self) -> Option<(Price, Price)> {
        let positive = |price: Option<Price>| price.filter(|price| *price > Price::ZERO);
        Some((positive(self.stck_llam)?, positive(self.stck_mxpr)?))
    }
}

#[derive(Deserialize)]
struct TradeRow {
    stck_cntg_hour: String,
    stck_prpr: Price,
    cntg_vol: Qty,
}

#[derive(Deserialize)]
struct MinuteRow {
    stck_bsop_date: String,
    stck_cntg_hour: String,
    stck_oprc: Price,
    stck_hgpr: Price,
    stck_lwpr: Price,
    stck_prpr: Price,
    cntg_vol: Qty,
}

#[derive(Deserialize)]
struct DayRow {
    stck_bsop_date: String,
    stck_oprc: Price,
    stck_hgpr: Price,
    stck_lwpr: Price,
    stck_clpr: Price,
    acml_vol: Qty,
}

impl MinuteRow {
    fn date(&self) -> Result<Date, Error> {
        Date::parse(&self.stck_bsop_date).ok_or_else(unreadable_time)
    }

    fn candle(self) -> Result<Candle, Error> {
        let start = self.date()?.time(&self.stck_cntg_hour);
        Ok(Candle {
            start: start.ok_or_else(unreadable_time)?,
            open: self.stck_oprc,
            high: self.stck_hgpr,
            low: self.stck_lwpr,
            close: self.stck_prpr,
            volume: self.cntg_vol,
        })
    }
}

impl DayRow {
    fn candle(self, weekly: bool) -> Result<Candle, Error> {
        let date = Date::parse(&self.stck_bsop_date).ok_or_else(unreadable_time)?;
        Ok(Candle {
            start: if weekly { date.monday() } else { date }.at(0),
            open: self.stck_oprc,
            high: self.stck_hgpr,
            low: self.stck_lwpr,
            close: self.stck_clpr,
            volume: self.acml_vol,
        })
    }
}

fn unreadable_time() -> Error {
    Error::new(ErrorKind::Decode, "unexpected date or time in the response")
}

/// Reads rows, skipping the empty ones that the venue uses as padding.
fn rows<T: DeserializeOwned>(values: Vec<Value>) -> Result<Vec<T>, Error> {
    let filled = |value: &Value| value.as_object().is_none_or(|row| !row.is_empty());
    let read = |value| {
        serde_json::from_value(value)
            .map_err(|_| Error::new(ErrorKind::Decode, "unexpected row in the response"))
    };
    values.into_iter().filter(filled).map(read).collect()
}

fn require_positive(limit: usize) -> Result<(), Error> {
    if limit > 0 {
        return Ok(());
    }
    Err(Error::new(
        ErrorKind::Validation,
        "the limit must be positive",
    ))
}

/// Collects candles page by page, from new to old.
struct Pages {
    /// Only candles before this are new.
    before: Timestamp,
    limit: usize,
    newest_first: Vec<Candle>,
}

impl Pages {
    /// Returns whether older candles are wanted and may exist.
    fn add(&mut self, mut page: Vec<Candle>) -> bool {
        page.sort_by_key(|candle| std::cmp::Reverse(candle.start));
        let mut progress = false;
        for candle in page {
            if candle.start < self.before && self.newest_first.len() < self.limit {
                self.before = candle.start;
                self.newest_first.push(candle);
                progress = true;
            }
        }
        progress && self.newest_first.len() < self.limit
    }

    fn finish(mut self) -> Vec<Candle> {
        self.newest_first.reverse();
        self.newest_first
    }
}

impl Kis {
    fn stock_query(&self, code: &str) -> Query {
        Query::new()
            .with("FID_COND_MRKT_DIV_CODE", "J")
            .with("FID_INPUT_ISCD", code)
    }

    pub(crate) async fn quote(&self, code: &str) -> Result<Quote, Error> {
        let query = self.stock_query(code);
        let page = self.query(PRICE, Priority::Query, &query, false).await?;
        Ok(decode::<Output<Quote>>(&page.body)?.output)
    }

    async fn chart<T: DeserializeOwned>(
        &self,
        call: Call,
        query: &Query,
        deadline: Instant,
    ) -> Result<Vec<T>, Error> {
        let page = self
            .query_until(deadline, call, Priority::Query, query, false)
            .await?;
        rows(decode::<Chart>(&page.body)?.output2)
    }

    async fn minutes_today(
        &self,
        code: &str,
        until: Timestamp,
        deadline: Instant,
    ) -> Result<Vec<MinuteRow>, Error> {
        let query = self
            .stock_query(code)
            .with("FID_INPUT_HOUR_1", time_of_day(until))
            .with("FID_PW_DATA_INCU_YN", "Y")
            .with("FID_ETC_CLS_CODE", "");
        self.chart(MINUTES_TODAY, &query, deadline).await
    }

    async fn minute_candles(&self, code: &str, mut pages: Pages) -> Result<Vec<Candle>, Error> {
        let deadline = self.deadline();
        let paper = self.inner.config.environment == Environment::Paper;
        if paper && Date::of(Timestamp(pages.before.0 - 1)) < Date::of(self.now()) {
            let message = "paper trading has minute candles of today only";
            return Err(Error::unsupported(message));
        }
        loop {
            let until = Timestamp(pages.before.0 - 1);
            let rows = if paper {
                self.minutes_today(code, until, deadline).await?
            } else {
                let query = self
                    .stock_query(code)
                    .with("FID_INPUT_HOUR_1", time_of_day(until))
                    .with("FID_INPUT_DATE_1", Date::of(until))
                    .with("FID_PW_DATA_INCU_YN", "Y")
                    .with("FID_FAKE_TICK_INCU_YN", "");
                self.chart(MINUTES, &query, deadline).await?
            };
            let page: Result<_, _> = rows.into_iter().map(MinuteRow::candle).collect();
            if !pages.add(page?) {
                return Ok(pages.finish());
            }
        }
    }

    async fn day_candles(
        &self,
        code: &str,
        weekly: bool,
        mut pages: Pages,
    ) -> Result<Vec<Candle>, Error> {
        let deadline = self.deadline();
        // At most 100 candles, which is what the venue returns at once.
        let (period, days) = if weekly { ("W", 7 * 99) } else { ("D", 139) };
        let mut last = Date::of(Timestamp(pages.before.0 - 1));
        loop {
            let first = last.plus(-days);
            let first = if weekly { first.monday() } else { first };
            let query = self
                .stock_query(code)
                .with("FID_INPUT_DATE_1", first)
                .with("FID_INPUT_DATE_2", last)
                .with("FID_PERIOD_DIV_CODE", period)
                .with("FID_ORG_ADJ_PRC", "0");
            let rows: Vec<DayRow> = self.chart(DAILY, &query, deadline).await?;
            let page: Result<_, _> = rows.into_iter().map(|row| row.candle(weekly)).collect();
            if !pages.add(page?) {
                return Ok(pages.finish());
            }
            last = first.plus(-1);
        }
    }
}

/// Data of the KRX. Prices of Nextrade, the second Korean exchange, are not
/// included.
impl MarketData for Kis {
    /// Fetches the last price. The venue does not say when it was traded.
    async fn ticker(&self, id: &InstrumentId) -> Result<Ticker, Error> {
        let quote = self.quote(self.code(id)?).await?;
        if quote.stck_prpr <= Price::ZERO {
            let message = format!("{id} has no price");
            return Err(Error::new(ErrorKind::Unavailable, message));
        }
        Ok(Ticker {
            instrument: id.clone(),
            last: quote.stck_prpr,
            time: None,
        })
    }

    /// Fetches up to ten levels per side. The venue reports a time of day
    /// without a date, so the result has no time.
    async fn order_book(&self, id: &InstrumentId, depth: usize) -> Result<OrderBook, Error> {
        require_positive(depth)?;
        let query = self.stock_query(self.code(id)?);
        let page = self.query(BOOK, Priority::Query, &query, false).await?;
        let book = decode::<Book>(&page.body)?.output1;
        let side = |name: &str| {
            let number = |field: String| book.get(&field)?.as_str();
            let mut levels = Vec::new();
            for index in 1..=depth.min(10) {
                let price = number(format!("{name}{index}")).and_then(|text| text.parse().ok());
                let qty = number(format!("{name}_rsqn{index}")).and_then(|text| text.parse().ok());
                let (Some(price), Some(qty)) = (price, qty) else {
                    let message = "unexpected order book level in the response";
                    return Err(Error::new(ErrorKind::Decode, message));
                };
                // Missing levels have a price of zero, and so does the best
                // one while a call auction is running.
                if price > Price::ZERO && qty > Qty::ZERO {
                    levels.push(Level { price, qty });
                }
            }
            Ok(levels)
        };
        Ok(OrderBook {
            instrument: id.clone(),
            bids: side("bidp")?,
            asks: side("askp")?,
            time: None,
        })
    }

    /// Fetches up to 30 trades of the last trading day. This takes two
    /// requests, because the venue lists trades without their date.
    async fn recent_trades(&self, id: &InstrumentId, limit: usize) -> Result<Vec<Trade>, Error> {
        require_positive(limit)?;
        let code = self.code(id)?;
        let deadline = self.deadline();
        let query = self.stock_query(code);
        let page = self
            .query_until(deadline, TRADES, Priority::Query, &query, false)
            .await?;
        let trades: Vec<TradeRow> = rows(decode::<Output<Vec<Value>>>(&page.body)?.output)?;
        if trades.is_empty() {
            return Ok(Vec::new());
        }
        let minutes = self.minutes_today(code, self.now(), deadline).await?;
        let newest = minutes.first().ok_or_else(unreadable_time)?;
        let date = newest.date()?;
        let trade = |row: TradeRow| {
            Ok(Trade {
                instrument: id.clone(),
                id: None,
                price: row.stck_prpr,
                qty: row.cntg_vol,
                taker: None,
                time: date.time(&row.stck_cntg_hour).ok_or_else(unreadable_time)?,
            })
        };
        trades.into_iter().take(limit).map(trade).collect()
    }

    /// Fetches minute, daily or weekly candles. Longer results take several
    /// requests, which share one time limit.
    ///
    /// Days start at midnight in Korea and weeks on Monday. Daily and weekly
    /// prices are adjusted for splits. The volume of the current minute can be
    /// that of the previous one until its first trade. Paper trading has minute
    /// candles of today only.
    async fn candles(
        &self,
        id: &InstrumentId,
        request: CandleRequest,
    ) -> Result<Vec<Candle>, Error> {
        require_positive(request.limit)?;
        let code = self.code(id)?;
        let pages = Pages {
            // The venue takes whole seconds, so round up to the next one.
            before: request.before.unwrap_or(Timestamp(self.now().0 + 1000)),
            limit: request.limit,
            newest_first: Vec::new(),
        };
        match request.interval {
            Interval::M1 => self.minute_candles(code, pages).await,
            Interval::D1 => self.day_candles(code, false, pages).await,
            Interval::W1 => self.day_candles(code, true, pages).await,
            _ => Err(Error::unsupported("this candle length is not available")),
        }
    }
}
