//! Listed products and their order rules.

use std::collections::HashMap;
use std::io::{Cursor, Read};
use std::sync::Arc;

use cex_core::{
    EquityInstrument, EquityKind, Error, ErrorKind, InstrumentCatalog, InstrumentId, Price,
    PriceLimits, Qty, TickTable, Timestamp,
};
use cex_runtime::{Priority, Request};
use rust_decimal::Decimal;

use crate::client::Kis;
use crate::market::Quote;
use crate::time::Date;

/// Largest accepted size of an unpacked file. The real ones have about 1 MB.
const MAX_FILE: u64 = 64 << 20;
/// How long a missing product is believed to be unlisted.
const MISS_INTERVAL: i64 = 60 * 60 * 1000;

/// Columns of a master file, in bytes.
struct Layout {
    path: &'static str,
    market: &'static str,
    length: usize,
    /// Trading unit. The halt flag follows ten bytes later.
    unit: usize,
}

const LAYOUTS: [Layout; 2] = [
    Layout {
        path: "/kospi_code.mst.zip",
        market: "KOSPI",
        length: 288,
        unit: 111,
    },
    Layout {
        path: "/kosdaq_code.mst.zip",
        market: "KOSDAQ",
        length: 282,
        unit: 106,
    },
];

#[derive(Clone)]
struct Listing {
    name: String,
    market: &'static str,
    kind: EquityKind,
    lot: Qty,
    halted: bool,
}

/// Products as of one moment.
pub(crate) struct Listings {
    at: Timestamp,
    by_code: HashMap<String, Listing>,
}

impl Kis {
    async fn fetch_listings(&self) -> Result<Arc<Listings>, Error> {
        let at = self.now();
        let mut by_code = HashMap::new();
        for layout in &LAYOUTS {
            let url = format!("{}{}", self.inner.config.endpoints.master, layout.path);
            let build = || Ok(Request::get(url.clone()));
            let timeout = self.inner.config.timeout;
            let executor = &self.inner.executor;
            let response = executor.query(&[], Priority::Query, timeout, build).await?;
            if response.status != 200 {
                let message = format!("HTTP {} for the product list", response.status);
                return Err(Error::new(ErrorKind::Unavailable, message));
            }
            read_listings(&unzip(&response.body)?, layout, &mut by_code)?;
        }
        Ok(Arc::new(Listings { at, by_code }))
    }

    /// Returns today's entry for a code.
    async fn listing(&self, code: &str) -> Result<Listing, Error> {
        // Held during the download, so that concurrent calls share it.
        let mut cached = self.inner.listings.lock().await;
        let now = self.now();
        if let Some(listings) = &*cached {
            let found = listings.by_code.get(code);
            let current = Date::of(listings.at) == Date::of(now);
            match found {
                Some(listing) if current => return Ok(listing.clone()),
                None if current && now.0 - listings.at.0 < MISS_INTERVAL => {
                    return Err(not_listed(code));
                }
                _ => {}
            }
        }
        let listings = self.fetch_listings().await?;
        let found = listings.by_code.get(code).cloned();
        *cached = Some(listings);
        found.ok_or_else(|| not_listed(code))
    }

    fn instrument_from(&self, code: &str, listing: Listing, at: Timestamp) -> EquityInstrument {
        EquityInstrument {
            id: InstrumentId::new(self.inner.venue.clone(), code),
            name: listing.name,
            market: listing.market.into(),
            ticks: ticks(listing.kind),
            kind: listing.kind,
            lot: listing.lot,
            price_limits: None,
            halted: listing.halted,
            updated_at: at,
        }
    }
}

/// Products come from the master files that the venue updates during the day.
impl InstrumentCatalog for Kis {
    /// Fetches all stocks and ETFs of KOSPI and KOSDAQ, sorted by code. The
    /// list has no price limits, so fetch a product by itself before ordering.
    async fn instruments(&self) -> Result<Vec<EquityInstrument>, Error> {
        let listings = self.fetch_listings().await?;
        *self.inner.listings.lock().await = Some(listings.clone());
        let mut instruments: Vec<_> = listings
            .by_code
            .iter()
            .map(|(code, listing)| self.instrument_from(code, listing.clone(), listings.at))
            .collect();
        instruments.sort_by(|a, b| a.id.code.cmp(&b.id.code));
        Ok(instruments)
    }

    async fn instrument(&self, code: &str) -> Result<EquityInstrument, Error> {
        let listing = self.listing(code).await?;
        // Taken before the query, so that limits never outlive their day.
        let now = self.now();
        let quote: Quote = self.quote(code).await?;
        let mut instrument = self.instrument_from(code, listing, now);
        instrument.halted = quote.halted();
        instrument.price_limits = quote.limits().map(|(lower, upper)| PriceLimits {
            lower,
            upper,
            valid_until: next_rule_change(now),
        });
        Ok(instrument)
    }
}

/// Price limits change with the trading day. When the venue switches to the
/// new ones is not documented, but trading starts at 08:00 at the earliest.
fn next_rule_change(now: Timestamp) -> Timestamp {
    let today = Date::of(now);
    let opening = today.at(8 * 60);
    if now < opening {
        opening
    } else {
        today.plus(1).at(0)
    }
}

fn not_listed(code: &str) -> Error {
    let message = format!("{code} is not a listed stock or ETF");
    Error::new(ErrorKind::NotFound, message)
}

fn ticks(kind: EquityKind) -> TickTable {
    let bands: &[(i64, i64)] = match kind {
        EquityKind::Etf => &[(0, 1), (2_000, 5)],
        _ => &[
            (0, 1),
            (2_000, 5),
            (5_000, 10),
            (20_000, 50),
            (50_000, 100),
            (200_000, 500),
            (500_000, 1_000),
        ],
    };
    let price = |won| Price::new(Decimal::from(won));
    let bands = bands
        .iter()
        .map(|(from, tick)| (price(*from), price(*tick)));
    TickTable::new(bands.collect()).expect("the tables above are well formed")
}

fn malformed(what: &str) -> Error {
    let message = format!("the product list has an unexpected format: {what}");
    Error::new(ErrorKind::Decode, message)
}

fn unzip(bytes: &[u8]) -> Result<Vec<u8>, Error> {
    let mut archive =
        zip::ZipArchive::new(Cursor::new(bytes)).map_err(|_| malformed("no archive"))?;
    let file = archive.by_index(0).map_err(|_| malformed("no file"))?;
    let mut text = Vec::new();
    file.take(MAX_FILE)
        .read_to_end(&mut text)
        .map_err(|_| malformed("damaged archive"))?;
    Ok(text)
}

fn read_listings(
    text: &[u8],
    layout: &Layout,
    listings: &mut HashMap<String, Listing>,
) -> Result<(), Error> {
    for line in text.split(|byte| *byte == b'\n') {
        if line.is_empty() {
            continue;
        }
        // Shifted columns would silently produce wrong rules.
        if line.len() != layout.length {
            return Err(malformed("line length"));
        }
        let kind = match &line[61..63] {
            // Shares, foreign shares, depositary receipts, REITs and
            // infrastructure funds trade under the rules for stocks.
            b"ST" | b"FS" | b"DR" | b"RT" | b"IF" => EquityKind::Stock,
            b"EF" => EquityKind::Etf,
            _ => continue,
        };
        let code = std::str::from_utf8(&line[..9]).map_err(|_| malformed("code"))?;
        let (name, _, _) = encoding_rs::EUC_KR.decode(&line[21..61]);
        let lot = std::str::from_utf8(&line[layout.unit..layout.unit + 5]).ok();
        let lot: Option<Qty> = lot.and_then(|lot| lot.trim().parse().ok());
        let lot = lot.filter(|lot| *lot > Qty::ZERO);
        let halted = match line[layout.unit + 10] {
            b'Y' => true,
            b'N' => false,
            _ => return Err(malformed("halt flag")),
        };
        let listing = Listing {
            name: name.trim().into(),
            market: layout.market,
            kind,
            lot: lot.ok_or_else(|| malformed("trading unit"))?,
            halted,
        };
        listings.insert(code.trim().into(), listing);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn limits_end_before_the_next_trading_day() {
        let day = Date::parse("20231114").unwrap();
        for (minutes, until) in [
            (0, day.at(480)),
            (479, day.at(480)),
            (480, day.plus(1).at(0)),
            (1439, day.plus(1).at(0)),
        ] {
            assert_eq!(next_rule_change(day.at(minutes)), until, "{minutes}");
        }
    }
}
