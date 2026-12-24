//! Cash orders, amendments and current-day history.
use crate::DbSec;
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

impl DbSec {
    /// Looks up an exact order number in today's KRX history.
    pub async fn order(&self, order: &OrderRef) -> Result<Order, Error> {
        cash::order(self, order).await
    }
    /// Returns open KRX orders for this instrument.
    pub async fn open_orders(&self, id: &InstrumentId) -> Result<Vec<Order>, Error> {
        cash::open(self, id).await
    }
}
impl OrderEntry for DbSec {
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
impl OrderAmend for DbSec {
    async fn amend(
        &self,
        p: &EquityInstrument,
        order: &Order,
        change: Amendment,
    ) -> SubmitOutcome<OrderAck> {
        cash::amend(self, p, order, change).await
    }
}

impl Broker for DbSec {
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
        let (path, rate, input) = match action {
            Instruction::Place(side, price) => (
                "/api/v1/trading/kr-stock/order",
                10,
                json!({
                    "IsuNo":code,"OrdQty":qty,"OrdPrc":price.unwrap_or(0),
                    "BnsTpCode":if side==Side::Buy{"2"}else{"1"},
                    "OrdprcPtnCode":if price.is_some(){"00"}else{"03"},
                    "MgntrnCode":"000","LoanDt":"00000000","OrdCndiTpCode":"0","TrchNo":1
                }),
            ),
            Instruction::Cancel(number) => (
                "/api/v1/trading/kr-stock/order-cancel",
                3,
                json!({
                    "OrgOrdNo":number,"IsuNo":code,"OrdQty":qty
                }),
            ),
            Instruction::Amend(number, price) => (
                "/api/v1/trading/kr-stock/order-revision",
                3,
                json!({
                    "OrgOrdNo":number,"IsuNo":code,"OrdQty":qty,"OrdPrc":price,
                    "OrdprcPtnCode":"00","OrdCndiTpCode":"0"
                }),
            ),
        };
        let call = Mutation {
            path,
            group: path,
            rate,
            headers: &[("cont_yn", "N"), ("cont_key", "")],
            body: json!({"In":input}),
        };
        let v = self.0.mutate(call, day, priority).await?;
        let receipt = &v["Out"];
        if v["rsp_cd"] != "00000" || receipt["OrdSplitYn"] == "1" {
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
        let input = json!({"ExecYn":"0","BnsTpCode":"0","IsuTpCode":"0","QryTp":"2","TrdMktCode":"1","SorTpYn":"0"});
        let data = self
            .list(
                "/api/v1/trading/kr-stock/inquiry/transaction-history",
                2,
                input,
                "Out1",
            )
            .await?;
        let mut rows = vec![];
        for a in data {
            let code = scalar(&a["IsuNo"])?;
            if code != id.code && code != format!("A{}", id.code) {
                continue;
            }
            if a["TrdMktCode"] != "1" || a["OrdSplitYn"] == "1" || a["SorTpYn"] == "1" {
                return Err(Error::unsupported("expected an unsplit KRX order"));
            }
            let n: u64 = number(&a["OrdNo"])?;
            let parent: u64 = number(&a["OrgOrdNo"])?;
            let change = match (parent, number::<u32>(&a["OrdTrxPtnCode"])?) {
                (0, _) => Change::None,
                (_, 6) => Change::Amends,
                (_, 8) => Change::Cancels,
                _ => Change::Unclear,
            };
            let side = match scalar(&a["BnsTpCode"])?.as_str() {
                "1" => Side::Sell,
                "2" => Side::Buy,
                _ => return Err(invalid()),
            };
            let venue_kind = scalar(&a["OrdprcPtnCode"])?;
            let price = number(&a["OrdPrc"])?;
            let kind = match venue_kind.as_str() {
                "00" => Some(OrderKind::Limit(price)),
                "03" => Some(OrderKind::Market),
                _ => None,
            };
            let tif = match a["OrdCndiTpCode"].as_str() {
                Some("0") => Some(TimeInForce::Day),
                Some("1") => Some(TimeInForce::Ioc),
                Some("2") => Some(TimeInForce::Fok),
                _ => None,
            };
            let avg = number(&a["AvrExecPrc"])?;
            let time = timestamp(&Value::String(date.to_string()), &a["TrxTime"]).ok();
            rows.push(Row {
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
                average: (avg > Price::ZERO).then_some(avg),
                qty: number(&a["OrdQty"])?,
                filled: number(&a["AllExecQty"])?,
                canceled: Qty::ZERO,
                rejected: Qty::ZERO,
                rest: number(&a["MrcAbleQty"])?,
                time,
            });
        }
        Ok(rows)
    }
}
