//! LS Securities domestic equities. The app key selects the account.
use cex_core::*;
pub use cex_krx::{
    Credentials, FileStore, MemoryStore, TokenStore,
    rest::{Config, Environment},
};
use cex_krx::{Date, rest::Session, ticks, wire::*};
use cex_runtime::Limiter;
use serde_json::{Value, json};
use std::sync::Arc;

/// LS Securities client. Clones share their token, limiter and HTTP pool.
#[derive(Clone)]
pub struct Ls(Session);

impl Venue for Ls {
    type Instrument = EquityInstrument;
    type OrderOptions = ();
    fn id(&self) -> VenueId {
        self.0.id()
    }
}
impl Ls {
    /// Creates a client with a private request budget.
    pub fn new(config: Config) -> Result<Self, Error> {
        Self::with_limiter(config, Arc::new(Limiter::new()))
    }
    /// Creates a client sharing a budget with other clients on the same key.
    pub fn with_limiter(config: Config, limiter: Arc<Limiter>) -> Result<Self, Error> {
        let venue = match config.environment {
            Environment::Live => VenueId::new("ls"),
            Environment::Paper => VenueId::new("ls-paper"),
        };
        Session::new(config, venue, "https://openapi.ls-sec.co.kr:8080", limiter).map(Self)
    }

    async fn page(
        &self,
        path: &str,
        tr: &str,
        input: Value,
        key: Option<&str>,
    ) -> Result<(Value, Option<String>), Error> {
        let headers = [
            ("tr_cd", tr),
            ("tr_cont", if key.is_some() { "Y" } else { "N" }),
            ("tr_cont_key", key.unwrap_or("0")),
        ];
        let body = json!({format!("{tr}InBlock"):input});
        let response = self.0.query(path, tr, 1, &headers, &body).await?;
        let v: Value = decode(&response.body)?;
        if v["rsp_cd"] != "00000" {
            return Err(Error::new(ErrorKind::Venue, "LS query failed"));
        }
        let next = if response.header("tr_cont") == Some("Y") {
            Some(
                response
                    .header("tr_cont_key")
                    .filter(|s| !s.is_empty())
                    .ok_or_else(invalid)?
                    .to_owned(),
            )
        } else {
            None
        };
        Ok((v, next))
    }

    async fn quote(&self, id: &InstrumentId, tr: &str) -> Result<Value, Error> {
        self.0.check(id)?;
        let (v, _) = self
            .page("/stock/market-data", tr, json!({"shcode":id.code}), None)
            .await?;
        let a = &v[format!("{tr}OutBlock")];
        if let Some(code) = a.get("shcode")
            && code != &id.code
        {
            return Err(invalid());
        }
        Ok(a.clone())
    }

    async fn chart(
        &self,
        id: &InstrumentId,
        r: CandleRequest,
        tick: bool,
    ) -> Result<Vec<Candle>, Error> {
        self.0.check(id)?;
        require_positive(r.limit)?;
        let end = Date::of(r.before.unwrap_or_else(|| self.0.time()));
        let mut input = json!({"shcode":id.code,"qrycnt":r.limit.min(500),"sdate":"","edate":end.to_string(),"cts_date":"","comp_yn":"N"});
        let daily = matches!(r.interval, Interval::D1 | Interval::W1);
        let tr = if daily {
            input["gubun"] = json!(if r.interval == Interval::D1 { "2" } else { "3" });
            input["sujung"] = json!("Y");
            "t8410"
        } else {
            input["ncnt"] = json!(minutes(r.interval)?);
            input["nday"] = json!("0");
            for key in ["stime", "etime", "cts_time"] {
                input[key] = json!("")
            }
            if tick { "t8411" } else { "t8412" }
        };
        let mut seen = std::collections::HashSet::new();
        let mut key = None;
        let mut bars = Vec::new();
        for _ in 0..MAX_PAGES {
            let (v, next) = self
                .page("/stock/chart", tr, input.clone(), key.as_deref())
                .await?;
            let data = rows(&v[format!("{tr}OutBlock1")])?;
            for a in data {
                let start = if daily {
                    let date = Date::parse(&scalar(&a["date"])?).ok_or_else(invalid)?;
                    if r.interval == Interval::W1 {
                        date.monday().at(0)
                    } else {
                        date.at(0)
                    }
                } else {
                    timestamp(&a["date"], &a["time"])?
                };
                if r.before.is_some_and(|b| start >= b) {
                    continue;
                }
                bars.push(Candle {
                    start,
                    open: number(&a["open"])?,
                    high: number(&a["high"])?,
                    low: number(&a["low"])?,
                    close: number(&a["close"])?,
                    volume: number(&a["jdiff_vol"])?,
                });
            }
            if next.is_none() || bars.len() >= r.limit || data.is_empty() {
                return Ok(latest(bars, r));
            }
            let cursor = &v[format!("{tr}OutBlock")];
            let date = scalar(&cursor["cts_date"])?;
            let time = if daily {
                String::new()
            } else {
                scalar(&cursor["cts_time"])?
            };
            if !seen.insert((date.clone(), time.clone())) {
                return Err(invalid());
            }
            input["cts_date"] = json!(date);
            if !daily {
                input["cts_time"] = json!(time);
            }
            key = next;
        }
        Err(too_many_pages())
    }
}

impl InstrumentCatalog for Ls {
    async fn instruments(&self) -> Result<Vec<EquityInstrument>, Error> {
        let (v, next) = self
            .page("/stock/etc", "t8436", json!({"gubun":"0"}), None)
            .await?;
        if next.is_some() {
            return Err(invalid());
        }
        let mut result = vec![];
        let now = self.0.time();
        for a in rows(&v["t8436OutBlock"])? {
            let kind = match scalar(&a["etfgubun"])?.as_str() {
                "0" => EquityKind::Stock,
                "1" => EquityKind::Etf,
                _ => continue,
            };
            let market = match scalar(&a["gubun"])?.as_str() {
                "1" => "KOSPI",
                "2" => "KOSDAQ",
                _ => continue,
            };
            let id = InstrumentId::new(self.id(), scalar(&a["shcode"])?);
            self.0.check(&id)?;
            let lower = number(&a["dnlmtprice"])?;
            let upper = number(&a["uplmtprice"])?;
            let price_limits = (lower > Price::ZERO && upper >= lower).then(|| PriceLimits {
                lower,
                upper,
                valid_until: cex_krx::next_rule_change(now),
            });
            result.push(EquityInstrument {
                id,
                name: scalar(&a["hname"])?,
                market: market.into(),
                kind,
                ticks: ticks(kind),
                lot: Qty::new(1.into()),
                price_limits,
                halted: false,
                updated_at: now,
            })
        }
        Ok(result)
    }
    async fn instrument(&self, code: &str) -> Result<EquityInstrument, Error> {
        self.0.check(&InstrumentId::new(self.id(), code))?;
        self.instruments()
            .await?
            .into_iter()
            .find(|p| p.id.code == code)
            .ok_or_else(|| Error::new(ErrorKind::NotFound, "unknown LS stock"))
    }
}

impl MarketData for Ls {
    async fn ticker(&self, id: &InstrumentId) -> Result<Ticker, Error> {
        let v = self.quote(id, "t1102").await?;
        Ok(Ticker {
            instrument: id.clone(),
            last: number(&v["price"])?,
            time: None,
        })
    }
    async fn order_book(&self, id: &InstrumentId, depth: usize) -> Result<OrderBook, Error> {
        require_positive(depth)?;
        let v = self.quote(id, "t1101").await?;
        Ok(OrderBook {
            instrument: id.clone(),
            bids: levels(&v, "bidho", "bidrem", depth.min(10))?,
            asks: levels(&v, "offerho", "offerrem", depth.min(10))?,
            time: None,
        })
    }
    async fn recent_trades(&self, id: &InstrumentId, limit: usize) -> Result<Vec<Trade>, Error> {
        let r = CandleRequest {
            interval: Interval::M1,
            before: None,
            limit,
        };
        let bars = self.chart(id, r, true).await?;
        Ok(bars
            .into_iter()
            .rev()
            .map(|a| Trade {
                instrument: id.clone(),
                id: None,
                price: a.close,
                qty: a.volume,
                time: a.start,
                taker: None,
            })
            .collect())
    }
    async fn candles(&self, id: &InstrumentId, r: CandleRequest) -> Result<Vec<Candle>, Error> {
        self.chart(id, r, false).await
    }
}

impl PositionRead for Ls {
    async fn positions(&self) -> Result<Vec<Position>, Error> {
        let mut result = Vec::new();
        let mut key = None;
        let mut cursor = String::new();
        for _ in 0..MAX_PAGES {
            let input =
                json!({"prcgb":"1","chegb":"2","dangb":"0","charge":"0","cts_expcode":cursor});
            let (v, next) = self
                .page("/stock/accno", "t0424", input, key.as_deref())
                .await?;
            for a in rows(&v["t0424OutBlock1"])? {
                let qty: Qty = number(&a["janqty"])?;
                if qty == Qty::ZERO {
                    continue;
                }
                let instrument = InstrumentId::new(self.id(), scalar(&a["expcode"])?);
                self.0.check(&instrument)?;
                result.push(Position {
                    instrument,
                    net: qty.get(),
                    closable: Some(number(&a["mdposqt"])?),
                    entry_price: Some(number(&a["pamt"])?),
                    unrealized: None,
                })
            }
            if next.is_none() {
                return Ok(result);
            }
            let value = scalar(&v["t0424OutBlock"]["cts_expcode"])?;
            if value == cursor {
                return Err(invalid());
            }
            cursor = value;
            key = next;
        }
        Err(too_many_pages())
    }
}
mod trade;

impl Ls {
    // Unlike the t-series queries, CSPAQ12200 uses numbered blocks.
    async fn cash(&self) -> Result<Balance, Error> {
        const TR: &str = "CSPAQ12200";
        let response = self
            .0
            .query(
                "/stock/accno",
                TR,
                1,
                &[("tr_cd", TR), ("tr_cont", "N"), ("tr_cont_key", "0")],
                &json!({"CSPAQ12200InBlock1":{"BalCreTp":"1"}}),
            )
            .await?;
        let v: Value = decode(&response.body)?;
        if v["rsp_cd"] != "00000" {
            return Err(Error::new(ErrorKind::Venue, "LS cash query failed"));
        }
        if response.header("tr_cont") == Some("Y") {
            return Err(invalid());
        }
        let data = &v["CSPAQ12200OutBlock2"];
        Ok(Balance {
            asset: "KRW".into(),
            total: number(&data["Dps"])?,
            available: number(&data["MnyOrdAbleAmt"])?,
        })
    }
}
impl AccountRead for Ls {
    /// Current KRW deposit and cash available for orders, excluding collateral.
    async fn balances(&self) -> Result<Vec<Balance>, Error> {
        Ok(vec![self.cash().await?])
    }

    /// Account-wide cash order limit. The broker may impose additional
    /// instrument-specific restrictions at submission.
    async fn buying_power(&self, id: &InstrumentId) -> Result<Money, Error> {
        self.0.check(id)?;
        Ok(self.cash().await?.available)
    }
}
