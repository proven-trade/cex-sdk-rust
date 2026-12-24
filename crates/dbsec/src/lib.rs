//! DB Securities domestic equities. The app key selects the account.
use cex_core::*;
pub use cex_krx::{
    Credentials, FileStore, MemoryStore, TokenStore,
    rest::{Config, Environment},
};
use cex_krx::{Date, rest::Session, ticks, wire::*};
use cex_runtime::Limiter;
use serde_json::{Value, json};
use std::sync::Arc;

/// DB Securities client. Clones share their token, limiter and HTTP pool.
#[derive(Clone)]
pub struct DbSec(Session);

impl Venue for DbSec {
    type Instrument = EquityInstrument;
    type OrderOptions = ();
    fn id(&self) -> VenueId {
        self.0.id()
    }
}
impl DbSec {
    /// Creates a client with a private request budget.
    pub fn new(config: Config) -> Result<Self, Error> {
        Self::with_limiter(config, Arc::new(Limiter::new()))
    }
    /// Creates a client sharing a budget with other clients on the same key.
    pub fn with_limiter(config: Config, limiter: Arc<Limiter>) -> Result<Self, Error> {
        let venue = match config.environment {
            Environment::Live => VenueId::new("dbsec"),
            Environment::Paper => VenueId::new("dbsec-paper"),
        };
        Session::new(config, venue, "https://openapi.dbsec.co.kr:8443", limiter).map(Self)
    }

    async fn page(
        &self,
        path: &str,
        rate: u32,
        input: &Value,
        key: Option<&str>,
    ) -> Result<(Value, Option<String>), Error> {
        let headers = [
            ("cont_yn", if key.is_some() { "Y" } else { "N" }),
            ("cont_key", key.unwrap_or("")),
        ];
        let response = self
            .0
            .query(path, path, rate, &headers, &json!({"In":input}))
            .await?;
        let v: Value = decode(&response.body)?;
        if v["rsp_cd"] != "00000" {
            return Err(Error::new(ErrorKind::Venue, "DB Securities query failed"));
        }
        let next = if response.header("cont_yn") == Some("Y") {
            Some(
                response
                    .header("cont_key")
                    .filter(|s| !s.trim().is_empty())
                    .ok_or_else(invalid)?
                    .to_owned(),
            )
        } else {
            None
        };
        Ok((v, next))
    }

    async fn list(
        &self,
        path: &str,
        rate: u32,
        input: Value,
        field: &str,
    ) -> Result<Vec<Value>, Error> {
        let mut result = vec![];
        let mut key = None;
        let mut seen = std::collections::HashSet::new();
        for _ in 0..MAX_PAGES {
            let (mut v, next) = self.page(path, rate, &input, key.as_deref()).await?;
            result.append(v[field].as_array_mut().ok_or_else(invalid)?);
            let Some(next) = next else { return Ok(result) };
            if !seen.insert(next.clone()) {
                return Err(invalid());
            }
            key = Some(next);
        }
        Err(too_many_pages())
    }

    async fn quote(&self, id: &InstrumentId, path: &str, rate: u32) -> Result<Value, Error> {
        self.0.check(id)?;
        let input = json!({"InputCondMrktDivCode":"J","InputIscd1":id.code});
        let (mut v, _) = self.page(path, rate, &input, None).await?;
        Ok(v["Out"].take())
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
        let mut input = json!({"InputCondMrktDivCode":"J","InputIscd1":id.code,"InputOrgAdjPrc":if tick{"0"}else{"1"}});
        let daily = matches!(r.interval, Interval::D1 | Interval::W1);
        let path = if daily {
            let weekly = r.interval == Interval::W1;
            let days = (r.limit.min(2000) as i64 + 5) * if weekly { 8 } else { 2 };
            input["InputDate1"] = json!(end.plus(-days).to_string());
            input["InputDate2"] = json!(end.to_string());
            if weekly {
                input["InputPeriodDivCode"] = json!("W");
                "/api/v1/quote/kr-chart/week"
            } else {
                "/api/v1/quote/kr-chart/day"
            }
        } else {
            let unit = if tick { 1 } else { minutes(r.interval)? * 60 };
            input["dataCnt"] = json!(r.limit.min(2000).to_string());
            input["InputDivXtick"] = json!(unit.to_string());
            input["InputDate1"] = json!(end.to_string());
            if tick {
                "/api/v1/quote/kr-chart/tick"
            } else {
                "/api/v1/quote/kr-chart/min"
            }
        };
        let mut bars = Vec::new();
        let mut key = None;
        for _ in 0..MAX_PAGES {
            let (v, next) = self.page(path, 4, &input, key.as_deref()).await?;
            let data = rows(&v["Out"])?;
            for a in data {
                let start = if daily {
                    let date = Date::parse(&scalar(&a["Date"])?).ok_or_else(invalid)?;
                    if r.interval == Interval::W1 {
                        date.monday().at(0)
                    } else {
                        date.at(0)
                    }
                } else {
                    timestamp(&a["Date"], &a["Hour"])?
                };
                if r.before.is_some_and(|b| start >= b) {
                    continue;
                }
                bars.push(Candle {
                    start,
                    open: number(&a["Oprc"])?,
                    high: number(&a["Hprc"])?,
                    low: number(&a["Lprc"])?,
                    close: number(&a["Prpr"])?,
                    volume: number(&a["CntgVol"])?,
                });
            }
            if next.is_none() || bars.len() >= r.limit || data.is_empty() {
                return Ok(latest(bars, r));
            }
            if key == next {
                return Err(invalid());
            }
            key = next;
        }
        Err(too_many_pages())
    }
}

impl InstrumentCatalog for DbSec {
    async fn instruments(&self) -> Result<Vec<EquityInstrument>, Error> {
        let mut result = std::collections::BTreeMap::new();
        for class in ["J", "E"] {
            let input = json!({"InputCondMrktDivCode":class});
            let data = self
                .list(
                    "/api/v1/quote/kr-stock/inquiry/stock-ticker",
                    3,
                    input,
                    "Out",
                )
                .await?;
            for a in data {
                let kind = match a["MrktClsName"].as_str() {
                    Some("ETF") => EquityKind::Etf,
                    Some("ETN" | "코넥스") => continue,
                    _ if class == "E" => EquityKind::Etf,
                    _ => EquityKind::Stock,
                };
                let market = match scalar(&a["MrktClsCode"])?.as_str() {
                    "1" => "KOSDAQ",
                    "4" => "KOSPI",
                    _ if kind == EquityKind::Etf => "KOSPI",
                    _ => continue,
                };
                let id = InstrumentId::new(self.id(), scalar(&a["Iscd"])?);
                self.0.check(&id)?;
                result.insert(
                    id.clone(),
                    EquityInstrument {
                        id,
                        name: scalar(&a["KorIsnm"])?,
                        market: market.into(),
                        kind,
                        ticks: ticks(kind),
                        lot: Qty::new(1.into()),
                        price_limits: None,
                        halted: false,
                        updated_at: self.0.time(),
                    },
                );
            }
        }
        Ok(result.into_values().collect())
    }
    async fn instrument(&self, code: &str) -> Result<EquityInstrument, Error> {
        self.0.check(&InstrumentId::new(self.id(), code))?;
        let mut p = self
            .instruments()
            .await?
            .into_iter()
            .find(|p| p.id.code == code)
            .ok_or_else(|| Error::new(ErrorKind::NotFound, "unknown DB stock"))?;
        let quote = self.quote(&p.id, PRICE, 5).await?;
        let lower = number(&quote["Llam"])?;
        let upper = number(&quote["Mxpr"])?;
        if lower > Price::ZERO && upper >= lower {
            p.price_limits = Some(PriceLimits {
                lower,
                upper,
                valid_until: cex_krx::next_rule_change(self.0.time()),
            })
        }
        Ok(p)
    }
}

const PRICE: &str = "/api/v1/quote/kr-stock/inquiry/price";
impl MarketData for DbSec {
    async fn ticker(&self, id: &InstrumentId) -> Result<Ticker, Error> {
        let a = self.quote(id, PRICE, 5).await?;
        Ok(Ticker {
            instrument: id.clone(),
            last: number(&a["Prpr"])?,
            time: None,
        })
    }
    async fn order_book(&self, id: &InstrumentId, depth: usize) -> Result<OrderBook, Error> {
        require_positive(depth)?;
        let a = self
            .quote(id, "/api/v1/quote/kr-stock/inquiry/orderbook", 3)
            .await?;
        Ok(OrderBook {
            instrument: id.clone(),
            bids: levels(&a, "Bidp", "BidpRsqn", depth.min(5))?,
            asks: levels(&a, "Askp", "AskpRsqn", depth.min(5))?,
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

impl PositionRead for DbSec {
    async fn positions(&self) -> Result<Vec<Position>, Error> {
        let input = json!({"QryTpCode0":"2"});
        let data = self
            .list("/api/v1/trading/kr-stock/inquiry/balance", 2, input, "Out1")
            .await?;
        let mut result = Vec::new();
        for a in data {
            // BalQty is settled inventory. BalQty0 includes today's trades.
            let qty: Qty = number(&a["BalQty0"])?;
            if qty == Qty::ZERO {
                continue;
            }
            let code = scalar(&a["IsuNo"])?;
            let short = if code.len() == 7 {
                code.strip_prefix('A').unwrap_or(&code)
            } else {
                &code
            };
            let instrument = InstrumentId::new(self.id(), short);
            self.0.check(&instrument)?;
            result.push(Position {
                instrument,
                net: qty.get(),
                closable: Some(number(&a["AbleQty"])?),
                entry_price: Some(number(&a["ExecPrc"])?),
                unrealized: Some(number(&a["EvalPnlAmt"])?),
            })
        }
        Ok(result)
    }
}
mod trade;

impl DbSec {
    /// Current KRW deposit balance. The separately reported withdrawal
    /// limit is not an order limit.
    pub async fn deposit(&self) -> Result<Money, Error> {
        let (v, next) = self
            .page(
                "/api/v1/trading/kr-stock/inquiry/acnt-deposit",
                1,
                &json!({}),
                None,
            )
            .await?;
        if next.is_some() {
            return Err(invalid());
        }
        number(&v["Out1"]["DpsBalAmt"])
    }

    /// The cash buy simulation needs a stock code even for an account query.
    /// With zero price DB chooses its own reference price.
    async fn capacity(&self, id: &InstrumentId, price: u64) -> Result<Value, Error> {
        self.0.check(id)?;
        let input = json!({"BnsTpCode":"2","IsuNo":format!("A{}",id.code),"OrdPrc":price});
        let (mut v, next) = self
            .page(
                "/api/v1/trading/kr-stock/inquiry/able-orderqty",
                2,
                &input,
                None,
            )
            .await?;
        if next.is_some() {
            return Err(invalid());
        }
        Ok(v["Out"].take())
    }

    /// Cash deposit and cash available to buy this stock, excluding credit
    /// and securities that could be pledged as collateral.
    pub async fn cash_balance(&self, id: &InstrumentId) -> Result<Balance, Error> {
        let v = self.capacity(id, 0).await?;
        Ok(Balance {
            asset: "KRW".into(),
            total: number(&v["Dps"])?,
            available: number(&v["MnyOrdAbleAmt"])?,
        })
    }

    /// Cash available for new buy orders on this instrument.
    pub async fn buying_power(&self, id: &InstrumentId) -> Result<Money, Error> {
        Ok(self.cash_balance(id).await?.available)
    }

    /// Shares purchasable at the provided limit with 100 percent cash margin.
    pub async fn cash_buy_qty(&self, stock: &EquityInstrument, price: Price) -> Result<Qty, Error> {
        self.0.check(&stock.id)?;
        stock.check(&OrderKind::Limit(price), stock.lot, self.0.time())?;
        let limit = price
            .get()
            .try_into()
            .map_err(|_| Error::new(ErrorKind::Validation, "invalid KRW limit price"))?;
        let v = self.capacity(&stock.id, limit).await?;
        let qty: Qty = number(&v["MgnRat100OrdAbleQty"])?;
        if qty < Qty::ZERO || !is_multiple(qty.get(), stock.lot.get()) {
            return Err(invalid());
        }
        Ok(qty)
    }
}
