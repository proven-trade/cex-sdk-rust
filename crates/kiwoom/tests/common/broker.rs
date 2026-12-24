//! Order functions of a small Kiwoom look-alike.

use std::sync::{Arc, Mutex};

use cex_testkit::mock::{MockServer, Reply};
use serde_json::{Value, json};

use super::venue;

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
    pub original: usize,
    pub kind: &'static str,
    pub name: &'static str,
    pub change: &'static str,
    pub state: &'static str,
    pub exchange: String,
    pub price: String,
    pub qty: u32,
    pub filled: u32,
    pub confirmed: u32,
    pub rest: u32,
}

#[derive(Default)]
struct State {
    rows: Vec<Row>,
    fault: Option<Fault>,
    excludes_first: bool,
    overlaps: bool,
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
        let server = venue(move |id, body, request| {
            let mut state = shared.lock().unwrap();
            if id == "kt00007" {
                return history(&state, body, request.header("next-key"));
            }
            let fault = state.fault.take();
            if let Some(Fault::RespondInstead(status, body)) = fault {
                return Reply::new(status, body);
            }
            let reply = change(&mut state.rows, id, body, (&date, &time));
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

    /// Lists only orders after the requested number.
    pub fn exclude_first_number(&self) {
        self.state.lock().unwrap().excludes_first = true;
    }

    /// Repeats the last row of a page on the next one.
    pub fn overlap_pages(&self) {
        self.state.lock().unwrap().overlaps = true;
    }

    pub fn row_count(&self) -> usize {
        self.state.lock().unwrap().rows.len()
    }
}

fn number(index: usize) -> String {
    format!("{index:07}")
}

fn change(rows: &mut Vec<Row>, id: &str, body: &Value, (date, time): (&str, &str)) -> Reply {
    let text = |name: &str| body[name].as_str().unwrap().to_owned();
    assert_eq!(text("stk_cd"), "005930");
    let mut row = Row {
        date: date.into(),
        time: time.into(),
        original: 0,
        kind: "보통",
        name: "현금매수",
        change: "",
        state: "접수",
        exchange: text("dmst_stex_tp"),
        price: "0".into(),
        qty: 0,
        filled: 0,
        confirmed: 0,
        rest: 0,
    };
    if let "kt10000" | "kt10001" = id {
        if id == "kt10001" {
            row.name = "현금매도";
        }
        row.kind = match text("trde_tp").as_str() {
            "0" => "보통",
            "3" => "시장가",
            "10" => "보통(IOC)",
            "13" => "시장가(IOC)",
            "20" => "보통(FOK)",
            "23" => "시장가(FOK)",
            other => panic!("{other}"),
        };
        row.price = text("ord_uv");
        row.qty = text("ord_qty").parse().unwrap();
        row.rest = row.qty;
    } else {
        let index: usize = text("orig_ord_no").parse().unwrap();
        let original = rows
            .get_mut(index - 1)
            .filter(|row| row.rest > 0 && row.exchange == text("dmst_stex_tp"));
        let Some(original) = original else {
            let refusal = r#"{"return_code":99,"return_msg":"정정취소할 수량이 없습니다"}"#;
            return Reply::new(200, refusal);
        };
        row.name = original.name;
        row.original = index;
        row.qty = std::mem::take(&mut original.rest);
        row.confirmed = row.qty;
        match id {
            "kt10002" => {
                assert_eq!(text("mdfy_qty"), "0");
                row.price = text("mdfy_uv");
                row.rest = row.qty;
                row.change = "정정확인";
            }
            "kt10003" => {
                assert_eq!(text("cncl_qty"), "0");
                row.change = "취소확인";
            }
            other => panic!("{other}"),
        }
    }
    rows.push(row);
    let body = json!({"ord_no": number(rows.len()), "return_code": 0, "return_msg": ""});
    Reply::new(200, body.to_string())
}

fn history(state: &State, body: &Value, key: Option<&str>) -> Reply {
    let text = |name: &str| body[name].as_str().unwrap();
    assert_eq!((text("stk_bond_tp"), text("sell_tp")), ("1", "0"));
    // Two rows per page.
    let skip: usize = key.map_or(0, |key| key.parse().unwrap());
    let first: usize = text("fr_ord_no").parse().unwrap_or(0);
    let first = first + usize::from(state.excludes_first && first > 0);
    let listed: Vec<Value> = state
        .rows
        .iter()
        .enumerate()
        .filter(|(index, row)| {
            row.date == text("ord_dt")
                && ["", "005930"].contains(&text("stk_cd"))
                && index + 1 >= first
                && match text("qry_tp") {
                    "1" => true,
                    "3" => row.rest > 0,
                    "4" => row.filled > 0,
                    other => panic!("{other}"),
                }
        })
        .map(|(index, row)| {
            let time = format!("{}:{}:{}", &row.time[..2], &row.time[2..4], &row.time[4..]);
            let padded = |value: u32| format!("{value:010}");
            json!({
                "ord_no": number(index + 1), "stk_cd": "A005930", "trde_tp": row.kind,
                "crd_tp": "보통매매", "ord_qty": padded(row.qty),
                "ord_uv": format!("{:0>10}", row.price), "cnfm_qty": padded(row.confirmed),
                "acpt_tp": row.state, "rsrv_tp": "", "ord_tm": time,
                "ori_ord": number(row.original), "stk_nm": "삼성전자", "io_tp_nm": row.name,
                "loan_dt": "", "cntr_qty": padded(row.filled),
                "cntr_uv": if row.filled > 0 { "0000070000" } else { "0000000000" },
                "ord_remnq": padded(row.rest), "comm_ord_tp": "REST API",
                "mdfy_cncl": row.change, "cnfm_tm": "", "dmst_stex_tp": row.exchange,
                "cond_uv": "0000000000",
            })
        })
        .collect();
    let step = if state.overlaps { 1 } else { 2 };
    let more = listed.len() > skip + 2;
    let page: Vec<_> = listed.into_iter().skip(skip).take(2).collect();
    let body = json!({"acnt_ord_cntr_prps_dtl": page, "return_code": 0, "return_msg": ""});
    Reply::new(200, body.to_string())
        .header("cont-yn", if more { "Y" } else { "N" })
        .header("next-key", &(skip + step).to_string())
}
