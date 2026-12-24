//! Order functions of a small KIS look-alike.

use std::sync::{Arc, Mutex};

use cex_testkit::mock::{MockRequest, MockServer, Reply};
use serde_json::{Value, json};

use super::venue;

pub const ORDER: &str = "/uapi/domestic-stock/v1/trading/order-cash";
pub const CHANGE: &str = "/uapi/domestic-stock/v1/trading/order-rvsecncl";
pub const HISTORY: &str = "/uapi/domestic-stock/v1/trading/inquire-daily-ccld";

/// Misbehavior applied to the next order request.
#[derive(Clone, Copy, Debug)]
pub enum Fault {
    /// Processes the request, then closes the connection.
    LoseResponse,
    /// Processes the request, then responds with this instead.
    RespondAfter(u16, &'static str),
    /// Responds with this without processing the request.
    RespondInstead(u16, &'static str),
}

/// One row of the order history.
#[derive(Clone, Debug)]
pub struct Row {
    pub date: String,
    pub time: String,
    pub original: Option<usize>,
    pub name: &'static str,
    pub exchange: &'static str,
    pub side: String,
    pub division: String,
    pub price: String,
    pub qty: u32,
    pub filled: u32,
    pub canceled: u32,
    pub rejected: u32,
    pub rest: u32,
}

#[derive(Default)]
struct State {
    rows: Vec<Row>,
    fault: Option<Fault>,
}

pub struct Broker {
    pub server: MockServer,
    state: Arc<Mutex<State>>,
}

impl Broker {
    /// Starts a broker whose clock always shows this date and time.
    pub async fn start(date: String, time: String) -> Self {
        let state = Arc::new(Mutex::new(State::default()));
        let shared = state.clone();
        let server = venue(move |request| {
            if request.path == "/oauth2/Approval" {
                return Reply::new(200, r#"{"approval_key":"approval"}"#);
            }
            let mut state = shared.lock().unwrap();
            let fault = match request.method.as_str() {
                "GET" => None,
                _ => state.fault.take(),
            };
            if let Some(Fault::RespondInstead(status, body)) = fault {
                return Reply::new(status, body);
            }
            let reply = respond(&mut state.rows, request, (&date, &time));
            match fault {
                Some(Fault::LoseResponse) => Reply::Drop,
                Some(Fault::RespondAfter(status, body)) => Reply::new(status, body),
                _ => reply,
            }
        })
        .await;
        Self { server, state }
    }

    pub fn inject(&self, fault: Fault) {
        self.state.lock().unwrap().fault = Some(fault);
    }

    /// Changes the row with this number.
    pub fn edit(&self, number: usize, change: impl FnOnce(&mut Row)) {
        change(&mut self.state.lock().unwrap().rows[number - 1]);
    }

    pub fn add(&self, row: Row) {
        self.state.lock().unwrap().rows.push(row);
    }

    pub fn row_count(&self) -> usize {
        self.state.lock().unwrap().rows.len()
    }
}

fn number(index: usize) -> String {
    format!("{index:010}")
}

fn refusal(message: &str) -> Reply {
    let body = json!({"rt_cd": "7", "msg_cd": "APBK0344", "msg1": message});
    Reply::new(200, body.to_string())
}

fn accepted(number_of_rows: usize, time: &str) -> Reply {
    let body = json!({"rt_cd": "0", "msg_cd": "APBK0013", "msg1": "", "output": {
        "KRX_FWDG_ORD_ORGNO": "91252", "ODNO": number(number_of_rows), "ORD_TMD": time}});
    Reply::new(200, body.to_string())
}

fn respond(rows: &mut Vec<Row>, request: &MockRequest, (date, time): (&str, &str)) -> Reply {
    if request.path == HISTORY {
        return history(rows, request);
    }
    let body: Value = serde_json::from_str(&request.body).unwrap();
    let text = |name: &str| body[name].as_str().unwrap().to_owned();
    assert_eq!(text("CANO"), "12345678");
    let mut row = Row {
        date: date.into(),
        time: time.into(),
        original: None,
        name: "현금매수",
        exchange: "KRX",
        side: "02".into(),
        division: text("ORD_DVSN"),
        price: text("ORD_UNPR"),
        qty: 0,
        filled: 0,
        canceled: 0,
        rejected: 0,
        rest: 0,
    };
    if request.path == ORDER {
        if request.header("tr_id") == Some("TTTC0011U") {
            row.side = "01".into();
            row.name = "현금매도";
        }
        row.qty = text("ORD_QTY").parse().unwrap();
        row.rest = row.qty;
    } else {
        assert_eq!(request.path, CHANGE);
        assert_eq!(text("KRX_FWDG_ORD_ORGNO"), "91252");
        assert_eq!(text("QTY_ALL_ORD_YN"), "Y");
        let index: usize = text("ORGN_ODNO").parse().unwrap();
        let Some(original) = rows.get_mut(index - 1).filter(|row| row.rest > 0) else {
            return refusal("정정취소 가능수량이 없습니다.");
        };
        let rest = std::mem::take(&mut original.rest);
        row.original = Some(index);
        row.side = original.side.clone();
        row.qty = rest;
        if text("RVSE_CNCL_DVSN_CD") == "02" {
            original.canceled = rest;
            row.name = "매수취소";
        } else {
            row.name = "매수정정";
            row.rest = rest;
        }
    }
    rows.push(row);
    accepted(rows.len(), time)
}

fn history(rows: &[Row], request: &MockRequest) -> Reply {
    let param = |name: &str| request.param(name).unwrap();
    // Two rows per page, newest first.
    let skip: usize = param("CTX_AREA_NK100").parse().unwrap_or(0);
    let listed: Vec<Value> = rows
        .iter()
        .enumerate()
        .rev()
        .filter(|(index, row)| {
            (param("INQR_STRT_DT")..=param("INQR_END_DT")).contains(&row.date.as_str())
                && ["", "005930"].contains(&param("PDNO"))
                && ["", number(index + 1).as_str()].contains(&param("ODNO"))
                && (param("CCLD_DVSN") != "01" || row.filled > 0)
                && (param("CCLD_DVSN") != "02" || row.filled < row.qty)
        })
        .map(|(index, row)| {
            json!({
                "ord_dt": row.date, "ord_gno_brno": "91252", "odno": number(index + 1),
                "orgn_odno": row.original.map(number).unwrap_or_default(),
                "sll_buy_dvsn_cd": row.side, "sll_buy_dvsn_cd_name": row.name, "pdno": "005930",
                "ord_qty": row.qty.to_string(), "ord_unpr": row.price, "ord_tmd": row.time,
                "tot_ccld_qty": row.filled.to_string(),
                "avg_prvs": if row.filled > 0 { "70000.5" } else { "0" },
                "cncl_yn": if row.name == "매수취소" { "Y" } else { "N" },
                "ord_dvsn_cd": row.division, "cncl_cfrm_qty": row.canceled.to_string(),
                "rmn_qty": row.rest.to_string(), "rjct_qty": row.rejected.to_string(),
                "infm_tmd": "", "excg_id_dvsn_Cd": row.exchange,
            })
        })
        .collect();
    let more = listed.len() > skip + 2;
    let page: Vec<_> = listed.into_iter().skip(skip).take(2).collect();
    let body = json!({"rt_cd": "0", "msg_cd": "OK", "msg1": "", "output1": page,
        "ctx_area_fk100": "", "ctx_area_nk100": (skip + 2).to_string()});
    Reply::new(200, body.to_string()).header("tr_cont", if more { "M" } else { "D" })
}
