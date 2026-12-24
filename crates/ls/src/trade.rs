//! Cash orders, amendments and current-day history.
use crate::Ls;
use cex_core::*;
use cex_krx::{
    Date,
    cash::{self, Broker, Instruction},
    history::{Change, Row},
    rest::{Mutation, Session},
    wire::*,
};
use cex_runtime::Failure;
use serde_json::{Value, json};

impl Ls {
    /// Looks up an exact order number in today's KRX history.
    pub async fn order(&self, order: &OrderRef) -> Result<Order, Error> {
        cash::order(self, order).await
    }
    /// Returns open KRX orders for this instrument.
    pub async fn open_orders(&self, id: &InstrumentId) -> Result<Vec<Order>, Error> {
        cash::open(self, id).await
    }
}
impl OrderEntry for Ls {
    fn prepare(
        &self,
        p: &EquityInstrument,
        request: OrderRequest<()>,
    ) -> Result<PreparedOrder<()>, Error> {
        cash::prepare(self, p, request)
    }
    async fn submit(&self, order: PreparedOrder<()>) -> SubmitOutcome<OrderAck> {
        cash::submit(self, order).await
    }
    async fn cancel(&self, order: &OrderRef) -> SubmitOutcome<CancelAccepted> {
        cash::cancel(self, order).await
    }
    async fn lookup(&self, ticket: &OrderTicket) -> Result<Lookup, Error> {
        cash::lookup(self, ticket).await
    }
}
impl OrderAmend for Ls {
    async fn amend(
        &self,
        p: &EquityInstrument,
        order: &Order,
        change: Amendment,
    ) -> SubmitOutcome<OrderAck> {
        cash::amend(self, p, order, change).await
    }
}

impl Broker for Ls {
    fn session(&self) -> &Session {
        &self.0
    }

    async fn send(
        &self,
        id: &InstrumentId,
        day: Date,
        qty: u64,
        action: Instruction,
    ) -> Result<u64, Failure> {
        let priority = action.priority();
        let code = format!("A{}", id.code);
        let (tr, rate, input) = match action {
            Instruction::Place(side, price) => (
                "CSPAT00601",
                10,
                json!({
                    "IsuNo":code,"OrdQty":qty,"OrdPrc":price.unwrap_or(0),
                    "BnsTpCode":if side==Side::Buy{"2"}else{"1"},
                    "OrdprcPtnCode":if price.is_some(){"00"}else{"03"},
                    "MgntrnCode":"000","LoanDt":"","OrdCndiTpCode":"0","MbrNo":"KRX"
                }),
            ),
            Instruction::Cancel(number) => (
                "CSPAT00801",
                3,
                json!({
                    "OrgOrdNo":number,"IsuNo":code,"OrdQty":qty
                }),
            ),
            Instruction::Amend(number, price) => (
                "CSPAT00701",
                3,
                json!({
                    "OrgOrdNo":number,"IsuNo":code,"OrdQty":qty,"OrdPrc":price,
                    "OrdprcPtnCode":"00","OrdCndiTpCode":"0"
                }),
            ),
        };
        let call = Mutation {
            path: "/stock/order",
            group: tr,
            rate,
            headers: &[("tr_cd", tr), ("tr_cont", "N"), ("tr_cont_key", "0")],
            body: json!({format!("{tr}InBlock1"):input}),
        };
        let v = self.0.mutate(call, day, priority).await?;
        let receipt = &v[format!("{tr}OutBlock2")];
        // Some accepted orders have a transaction-specific success code.
        if !matches!(
            v["rsp_cd"].as_str(),
            Some("00000" | "00039" | "00040" | "00156")
        ) {
            return Err(Failure::Unknown(invalid()));
        }
        if let Some(symbol) = receipt["ShtnIsuNo"].as_str()
            && symbol != code
            && symbol != id.code
        {
            return Err(Failure::Unknown(invalid()));
        }
        number(&receipt["OrdNo"]).map_err(Failure::Unknown)
    }

    async fn history(&self, id: &InstrumentId, date: Date) -> Result<Vec<Row>, Error> {
        let mut result = Vec::new();
        let mut cursor = String::new();
        let mut key = None;
        for _ in 0..MAX_PAGES {
            let input =
                json!({"expcode":id.code,"chegb":"0","medosu":"0","sortgb":"1","cts_ordno":cursor});
            let (v, next) = self
                .page("/stock/accno", "t0425", input, key.as_deref())
                .await?;
            for a in rows(&v["t0425OutBlock1"])? {
                let code = scalar(&a["expcode"])?;
                if code != id.code && code != format!("A{}", id.code) {
                    return Err(invalid());
                }
                let n: u64 = number(&a["ordno"])?;
                let parent: u64 = number(&a["orgordno"])?;
                let description = scalar(&a["medosu"])?;
                let side = if description.contains("매수") {
                    Side::Buy
                } else if description.contains("매도") {
                    Side::Sell
                } else {
                    return Err(invalid());
                };
                let rest = number(&a["ordrem"])?;
                let filled = number(&a["cheqty"])?;
                let qty = number(&a["qty"])?;
                let status = scalar(&a["status"])?;
                let rejected = if status.contains("거부") || status.contains("거절") {
                    qty
                } else {
                    Qty::ZERO
                };
                let change = if parent == 0 {
                    Change::None
                } else if status.contains("확인") || rest > Qty::ZERO || filled > Qty::ZERO {
                    Change::read(&description, rest > Qty::ZERO || filled > Qty::ZERO)
                } else {
                    Change::Unclear
                };
                let price = number(&a["price"])?;
                let venue_kind = scalar(&a["hogagb"])?;
                let kind = match venue_kind.as_str() {
                    "00" => Some(OrderKind::Limit(price)),
                    "03" => Some(OrderKind::Market),
                    _ => None,
                };
                let tif = kind.map(|_| TimeInForce::Day);
                let time = timestamp(&Value::String(date.to_string()), &a["ordtime"]).ok();
                result.push(Row {
                    number: n.to_string(),
                    date,
                    reference: cash::reference(&self.0, id, date, n),
                    original: (parent > 0).then(|| parent.to_string()),
                    change,
                    side,
                    kind,
                    tif,
                    venue_kind,
                    price,
                    average: None,
                    qty,
                    filled,
                    canceled: Qty::ZERO,
                    rejected,
                    rest,
                    time,
                });
            }
            if next.is_none() {
                return Ok(result);
            }
            let value = scalar(&v["t0425OutBlock"]["cts_ordno"])?;
            if value == cursor {
                return Err(invalid());
            }
            cursor = value;
            key = next;
        }
        Err(too_many_pages())
    }
}
