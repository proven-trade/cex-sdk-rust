//! Order endpoints of a small Binance look-alike.

use std::sync::{Arc, Mutex};

use cex_testkit::mock::{MockRequest, MockServer, Reply};

use crate::common::TIME;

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

#[derive(Clone, Debug)]
struct Entry {
    client_id: String,
    side: String,
    kind: String,
    tif: String,
    price: String,
    qty: String,
    filled: String,
    status: &'static str,
    reduce_only: bool,
}

#[derive(Default)]
struct State {
    orders: Vec<Entry>,
    fault: Option<Fault>,
}

pub struct Exchange {
    pub server: MockServer,
    state: Arc<Mutex<State>>,
}

impl Exchange {
    pub async fn start() -> Self {
        let state = Arc::new(Mutex::new(State::default()));
        let shared = state.clone();
        let server = MockServer::start(move |request| {
            if request.path == "/fapi/v1/time" {
                return Reply::new(200, TIME);
            }
            let mut state = shared.lock().unwrap();
            let fault = match request.method.as_str() {
                "GET" => None,
                _ => state.fault.take(),
            };
            if let Some(Fault::RespondInstead(status, body)) = fault {
                return Reply::new(status, body);
            }
            let reply = respond(&mut state, request);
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

    /// Fills all or part of the order with this number.
    pub fn fill(&self, number: usize, filled: &str) {
        let mut state = self.state.lock().unwrap();
        let order = &mut state.orders[number - 1];
        order.filled = filled.into();
        order.status = match order.filled == order.qty {
            true => "FILLED",
            false => "PARTIALLY_FILLED",
        };
    }

    pub fn order_count(&self) -> usize {
        self.state.lock().unwrap().orders.len()
    }
}

fn missing(code: i32) -> Reply {
    Reply::new(
        400,
        format!(r#"{{"code":{code},"msg":"Order does not exist."}}"#),
    )
}

fn is_open(order: &Entry) -> bool {
    matches!(order.status, "NEW" | "PARTIALLY_FILLED")
}

fn respond(state: &mut State, request: &MockRequest) -> Reply {
    let text = |name: &str| request.param(name).unwrap_or_default().to_owned();
    let find = |state: &State| {
        state.orders.iter().enumerate().position(|(index, order)| {
            request.param("orderId") == Some((index + 1).to_string().as_str())
                || request.param("origClientOrderId") == Some(order.client_id.as_str())
        })
    };
    match (request.method.as_str(), request.path.as_str()) {
        ("POST", "/fapi/v1/order") => {
            state.orders.push(Entry {
                client_id: text("newClientOrderId"),
                side: text("side"),
                kind: text("type"),
                tif: request.param("timeInForce").unwrap_or("GTC").to_owned(),
                price: request.param("price").unwrap_or("0").to_owned(),
                qty: text("quantity"),
                filled: "0.000".into(),
                status: "NEW",
                reduce_only: request.param("reduceOnly") == Some("true"),
            });
            Reply::new(200, json(state, state.orders.len() - 1))
        }
        ("GET", "/fapi/v1/order") => match find(state) {
            Some(index) => Reply::new(200, json(state, index)),
            None => missing(-2013),
        },
        ("DELETE", "/fapi/v1/order") => match find(state) {
            Some(index) if is_open(&state.orders[index]) => {
                state.orders[index].status = "CANCELED";
                Reply::new(200, json(state, index))
            }
            _ => missing(-2011),
        },
        ("PUT", "/fapi/v1/order") => match find(state) {
            Some(index) if is_open(&state.orders[index]) => {
                state.orders[index].price = text("price");
                state.orders[index].qty = text("quantity");
                Reply::new(200, json(state, index))
            }
            _ => missing(-2013),
        },
        ("GET", "/fapi/v1/openOrders") => {
            let open: Vec<_> = (0..state.orders.len())
                .filter(|index| is_open(&state.orders[*index]))
                .map(|index| json(state, index))
                .collect();
            Reply::new(200, format!("[{}]", open.join(",")))
        }
        ("GET", "/fapi/v1/exchangeInfo") => Reply::new(
            200,
            r#"{"rateLimits":[],"symbols":[{"symbol":"BTCUSDT","contractType":"PERPETUAL",
                "status":"TRADING","baseAsset":"BTC","quoteAsset":"USDT","marginAsset":"USDT",
                "filters":[]}]}"#,
        ),
        ("GET", "/fapi/v1/depth") => Reply::new(
            200,
            r#"{"lastUpdateId":1,"T":1,"bids":[["50000.0","1"]],"asks":[["50000.1","1"]]}"#,
        ),
        _ => Reply::new(404, "not found"),
    }
}

fn json(state: &State, index: usize) -> String {
    let order = &state.orders[index];
    format!(
        r#"{{"orderId":{},"symbol":"BTCUSDT","status":"{}","clientOrderId":"{}","price":"{}",
        "avgPrice":"0.00","origQty":"{}","executedQty":"{}","cumQuote":"0","timeInForce":"{}",
        "type":"{}","reduceOnly":{},"closePosition":false,"side":"{}","positionSide":"BOTH",
        "stopPrice":"0","origType":"{}","updateTime":1700000000001,"time":1700000000000}}"#,
        index + 1,
        order.status,
        order.client_id,
        order.price,
        order.qty,
        order.filled,
        order.tif,
        order.kind,
        order.reduce_only,
        order.side,
        order.kind,
    )
}
