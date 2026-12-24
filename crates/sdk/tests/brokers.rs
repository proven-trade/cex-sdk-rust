//! Same read contract against LS and DB Securities' REST protocols.
use cex_sdk::*;
use cex_testkit::mock::{MockRequest, MockServer, Reply};
use serde_json::{Value, json};

const TOKEN: &str = "/oauth2/token";
fn token() -> Reply {
    Reply::new(
        200,
        r#"{"access_token":"private-token","expires_in":86400}"#,
    )
}
fn ok(mut v: Value) -> Reply {
    v["rsp_cd"] = json!("00000");
    Reply::new(200, v.to_string())
}
fn config(server: &MockServer) -> ls::Config {
    let credentials = ls::Credentials::new("app+key", "/s&ecret=");
    let mut config = ls::Config::new(ls::Environment::Paper, credentials);
    config.rest = Some(server.url());
    config
}

async fn read<V>(client: V, server: &MockServer)
where
    V: MarketData + InstrumentCatalog<Instrument = EquityInstrument> + PositionRead,
{
    let code = "005930";
    let foreign = InstrumentId::new(VenueId::new("kis"), code);
    assert_eq!(
        client.ticker(&foreign).await.unwrap_err().kind,
        ErrorKind::Validation
    );
    assert_eq!(
        client.instrument("12345").await.unwrap_err().kind,
        ErrorKind::Validation
    );
    let instrument = InstrumentId::new(client.id(), code);
    assert_eq!(
        client.order_book(&instrument, 0).await.unwrap_err().kind,
        ErrorKind::Validation
    );
    assert!(server.requests().is_empty());
    let stock = client.instrument(code).await.unwrap();
    assert_eq!(stock.id, instrument);
    assert_eq!(stock.market, "KOSPI");
    assert_eq!(stock.price_limits.unwrap().lower.to_string(), "49000");
    assert_eq!(
        client.ticker(&instrument).await.unwrap().last.to_string(),
        "70000"
    );
    let book = client.order_book(&instrument, 1).await.unwrap();
    assert_eq!(book.asks[0].price.to_string(), "70100");
    assert_eq!(book.bids[0].qty.to_string(), "9");
    let trades = client.recent_trades(&instrument, 2).await.unwrap();
    assert_eq!(trades.len(), 2);
    assert_eq!(trades[0].price.to_string(), "70100");
    assert_eq!(trades[0].time.0 - trades[1].time.0, 1001);
    let r = CandleRequest {
        interval: Interval::M1,
        before: Some(trades[0].time),
        limit: 2,
    };
    let bars = client.candles(&instrument, r).await.unwrap();
    assert_eq!(bars.len(), 1);
    assert_eq!(bars[0].start, trades[1].time);
    let holdings = client.positions().await.unwrap();
    assert_eq!(holdings.len(), 2);
    assert_eq!(holdings[0].instrument, instrument);
    assert_eq!(holdings[0].net.to_string(), "7");
    assert_eq!(holdings[1].instrument.code, "000660");
    let log = server.requests();
    assert_eq!(log[0].path, TOKEN);
    assert_eq!(
        log[0].body,
        "grant_type=client_credentials&appkey=app%2Bkey&appsecretkey=%2Fs%26ecret%3D&scope=oob"
    );
    assert_eq!(
        log[0].header("content-type"),
        Some("application/x-www-form-urlencoded")
    );
    for request in &log[1..] {
        assert_eq!(
            request.header("authorization"),
            Some("Bearer private-token")
        );
        assert_eq!(request.method, "POST");
    }
}

fn ls_reply(req: &MockRequest) -> Reply {
    if req.path == TOKEN {
        return token();
    }
    let tr = req.header("tr_cd").unwrap();
    let body: Value = serde_json::from_str(&req.body).unwrap();
    let input = &body[format!("{tr}InBlock")];
    match (req.path.as_str(), tr) {
        ("/stock/etc", "t8436") => ok(json!({"t8436OutBlock":[
            {"hname":"삼성전자","shcode":"005930","etfgubun":"0","gubun":"1","dnlmtprice":49000,"uplmtprice":91000}
        ]})),
        ("/stock/market-data", "t1102") => {
            assert_eq!(input["shcode"], "005930");
            ok(json!({"t1102OutBlock":{"price":70000}}))
        }
        ("/stock/market-data", "t1101") => {
            ok(json!({"t1101OutBlock":{"offerho1":70100,"bidho1":70000,"offerrem1":3,"bidrem1":9}}))
        }
        ("/stock/chart", "t8411" | "t8412") => {
            assert_eq!(input["ncnt"], 1);
            ok(json!({format!("{tr}OutBlock1"):[
                {"date":"20261223","time":"090000000","open":70000,"high":70000,"low":70000,"close":70000,"jdiff_vol":2},
                {"date":"20261223","time":"090001001","open":70100,"high":70100,"low":70100,"close":70100,"jdiff_vol":3}
            ]}))
        }
        ("/stock/accno", "t0424") => {
            let first = req.header("tr_cont") == Some("N");
            assert_eq!(input["cts_expcode"], if first { "" } else { "005930" });
            assert_eq!(
                req.header("tr_cont_key"),
                Some(if first { "0" } else { "next" })
            );
            ok(json!({"t0424OutBlock":{"cts_expcode":"005930"},"t0424OutBlock1":[{"expcode":if first{"005930"}else{"000660"},"janqty":7,"pamt":65000,"mdposqt":3}]}))
                .header("tr_cont",if first{"Y"}else{"N"}).header("tr_cont_key","next")
        }
        _ => Reply::new(404, ""),
    }
}

fn db_reply(req: &MockRequest) -> Reply {
    if req.path == TOKEN {
        return token();
    }
    let body: Value = serde_json::from_str(&req.body).unwrap();
    let input = &body["In"];
    match req.path.as_str() {
        "/api/v1/quote/kr-stock/inquiry/stock-ticker" if input["InputCondMrktDivCode"] == "E" => {
            ok(json!({"Out":[]}))
        }
        "/api/v1/quote/kr-stock/inquiry/stock-ticker" => ok(
            json!({"Out":[{"Iscd":"005930","KorIsnm":"삼성전자","MrktClsCode":"4","MrktClsName":"거래소(코스피)"}]}),
        ),
        "/api/v1/quote/kr-stock/inquiry/price" => {
            assert_eq!(input["InputIscd1"], "005930");
            ok(json!({"Out":{"Prpr":"70000","Mxpr":"91000","Llam":"49000"}}))
        }
        "/api/v1/quote/kr-stock/inquiry/orderbook" => {
            ok(json!({"Out":{"Bidp1":"70000","Askp1":"70100","BidpRsqn1":"9","AskpRsqn1":"3"}}))
        }
        "/api/v1/quote/kr-chart/tick" | "/api/v1/quote/kr-chart/min" => {
            assert_eq!(
                input["InputDivXtick"],
                if req.path.ends_with("tick") {
                    "1"
                } else {
                    "60"
                }
            );
            ok(json!({"Out":[
                {"Date":"20261223","Hour":"090001001","Oprc":"70100","Hprc":"70100","Lprc":"70100","Prpr":"70100","CntgVol":"3"},
                {"Date":"20261223","Hour":"090000000","Oprc":"70000","Hprc":"70000","Lprc":"70000","Prpr":"70000","CntgVol":"2"}
            ]}))
        }
        "/api/v1/trading/kr-stock/inquiry/balance" => {
            let first = req.header("cont_yn") == Some("N");
            assert_eq!(
                req.header("cont_key"),
                Some(if first { "" } else { "next" })
            );
            ok(json!({"Out1":[{"IsuNo":if first{"A005930"}else{"000660"},"BalQty":1,"BalQty0":7,"ExecPrc":65000,"AbleQty":3,"EvalPnlAmt":1200}]}))
               .header("cont_yn",if first{"Y"}else{"N"}).header("cont_key","next")
        }
        _ => Reply::new(404, ""),
    }
}
#[tokio::test]
async fn ls_rest() {
    let server = MockServer::start(ls_reply).await;
    let client = ls::Ls::new(config(&server)).unwrap();
    assert_eq!(client.id().as_str(), "ls-paper");
    read(client, &server).await;
}
#[tokio::test]
async fn db_rest() {
    let server = MockServer::start(db_reply).await;
    let client = dbsec::DbSec::new(config(&server)).unwrap();
    assert_eq!(client.id().as_str(), "dbsec-paper");
    read(client, &server).await;
}

#[tokio::test]
async fn never_reports_a_partial_portfolio_or_echoes_errors() {
    let server = MockServer::start(|req| {
        if req.path == TOKEN {
            return token();
        }
        if req.header("cont_yn").is_some() {
            return ok(json!({"Out1":[]})).header("cont_yn", "Y");
        }
        Reply::new(
            200,
            r#"{"rsp_cd":"00123","rsp_msg":"private-token /s&ecret= 12345678"}"#,
        )
    })
    .await;
    let config = config(&server);
    let client = dbsec::DbSec::new(config.clone()).unwrap();
    assert_eq!(
        client.positions().await.unwrap_err().kind,
        ErrorKind::Decode
    );
    let ls = ls::Ls::new(config).unwrap();
    let err = ls.positions().await.unwrap_err();
    assert_eq!(err.kind, ErrorKind::Venue);
    for secret in ["private-token", "/s&ecret=", "12345678"] {
        assert!(!format!("{err:?}").contains(secret));
    }
}

/// Stage 1 models a partially filled buy whose HTTP response was lost.
/// Stages 2 and 3 replace the two remaining shares, then cancel them.
fn history(ls: bool, stage: u32) -> Reply {
    let mut rows = vec![];
    for n in 1..=stage {
        let (qty, price, filled, rest) = match n {
            1 => (3, 70000, 1, if stage == 1 { 2 } else { 0 }),
            2 => (2, 69900, 0, if stage == 2 { 2 } else { 0 }),
            _ => (2, 0, 0, 0),
        };
        rows.push(if ls{
            json!({"expcode":"005930","ordno":n,"orgordno":n-1,"medosu":(["매수","매수정정","매수취소"][n as usize-1]),"ordrem":rest,"cheqty":filled,"qty":qty,"price":price,"status":"확인","hogagb":"00"})
        }else{
            json!({"IsuNo":"A005930","TrdMktCode":"1","OrdNo":n,"OrgOrdNo":n-1,"BnsTpCode":"2",
             "OrdprcPtnCode":"00","OrdCndiTpCode":"0","OrdTrxPtnCode":([0,6,8][n as usize-1]),"OrdQty":qty,
             "OrdPrc":price,"AllExecQty":filled,"AvrExecPrc":70000,"MrcAbleQty":rest})
        });
    }
    if ls {
        ok(json!({"t0425OutBlock1":rows}))
    } else {
        ok(json!({"Out1":rows}))
    }
}

async fn trading_server(ls: bool) -> MockServer {
    let stage = std::sync::Mutex::new(0);
    MockServer::start(move |r| {
        if r.path == TOKEN {
            return token();
        }
        let mut stage = stage.lock().unwrap();
        let body: Value = serde_json::from_str(&r.body).unwrap();
        let (tr, input) = if ls {
            let tr = r.header("tr_cd").unwrap();
            if tr == "t0425" {
                return history(true, *stage);
            }
            if tr == "t8436" {
                return ls_reply(r);
            }
            assert_eq!(r.path, "/stock/order");
            (tr, &body[format!("{tr}InBlock1")])
        } else {
            let tr = match r.path.as_str() {
                "/api/v1/trading/kr-stock/inquiry/transaction-history" => {
                    return history(false, *stage);
                }
                "/api/v1/trading/kr-stock/order" => "CSPAT00601",
                "/api/v1/trading/kr-stock/order-revision" => "CSPAT00701",
                "/api/v1/trading/kr-stock/order-cancel" => "CSPAT00801",
                _ => return db_reply(r),
            };
            (tr, &body["In"])
        };
        assert_eq!(input["IsuNo"], "A005930");
        *stage += 1;
        match *stage {
            1 => {
                assert_eq!(tr, "CSPAT00601");
                assert_eq!(input["OrdQty"], 3);
                assert_eq!(input["OrdPrc"], 70000);
                assert_eq!(input["BnsTpCode"], "2");
                assert_eq!(input["OrdprcPtnCode"], "00");
                return Reply::Drop;
            }
            2 => {
                assert_eq!(tr, "CSPAT00701");
                assert_eq!(input["OrgOrdNo"], 1);
                assert_eq!(input["OrdQty"], 2);
                assert_eq!(input["OrdPrc"], 69900);
            }
            3 => {
                assert_eq!(tr, "CSPAT00801");
                assert_eq!(input["OrgOrdNo"], 2);
                assert_eq!(input["OrdQty"], 2);
            }
            _ => panic!("unexpected duplicate write"),
        }
        if ls {
            ok(json!({format!("{tr}OutBlock2"):{"OrdNo":*stage}}))
        } else {
            ok(json!({"Out":{"OrdNo":*stage}}))
        }
    })
    .await
}

async fn cash_lifecycle<V>(client: V, server: &MockServer)
where
    V: InstrumentCatalog<Instrument = EquityInstrument, OrderOptions = ()> + OrderAmend,
{
    let stock = client.instrument("005930").await.unwrap();
    let qty = "3".parse().unwrap();
    let buy = |price: &str| {
        OrderRequest::limit(Side::Buy, PositionEffect::Open, price.parse().unwrap(), qty)
    };
    assert!(client.prepare(&stock, buy("70001")).is_err());
    let SubmitOutcome::Unknown(ticket) = client.place(&stock, buy("70000")).await else {
        panic!("lost response")
    };
    let Lookup::Found {
        order,
        matched: MatchBasis::Attributes,
    } = client.lookup(&ticket).await.unwrap()
    else {
        panic!("missing order")
    };
    assert_eq!(order.status, OrderStatus::PartiallyFilled);
    let change = Amendment {
        price: "69900".parse().unwrap(),
        qty,
    };
    let SubmitOutcome::Accepted(ack) = client.amend(&stock, &order, change).await else {
        panic!("amendment failed")
    };
    assert_eq!(ack.order.order_id.as_str(), "2");
    assert_eq!(ack.effective_tif, Some(TimeInForce::Day));
    let mut stale = ack.order.clone();
    stale.routing = None;
    assert!(matches!(
        client.cancel(&stale).await,
        SubmitOutcome::NotSent(_)
    ));
    assert_eq!(
        client.cancel(&ack.order).await,
        SubmitOutcome::Accepted(CancelAccepted)
    );
    let Lookup::Found { order, .. } = client.lookup(&ticket).await.unwrap() else {
        panic!("lost successor")
    };
    assert_eq!(order.reference, ack.order);
    assert_eq!(order.status, OrderStatus::Canceled);
    let writes = server
        .requests()
        .iter()
        .filter(|r| r.path.contains("/order"))
        .count();
    assert_eq!(writes, 3);
}
#[tokio::test]
async fn ls_orders_survive_response_loss() {
    let server = trading_server(true).await;
    cash_lifecycle(ls::Ls::new(config(&server)).unwrap(), &server).await;
}
#[tokio::test]
async fn db_orders_survive_response_loss() {
    let server = trading_server(false).await;
    cash_lifecycle(dbsec::DbSec::new(config(&server)).unwrap(), &server).await;
}

#[tokio::test]
async fn missing_receipts_and_server_errors_are_unknown_and_never_retried() {
    for status in [200, 503] {
        let server = MockServer::start(move |r| {
            if r.path.ends_with("/order") {
                Reply::new(status, r#"{"rsp_cd":"00000","Out":{"OrdNo":0}}"#)
            } else {
                db_reply(r)
            }
        })
        .await;
        let client = dbsec::DbSec::new(config(&server)).unwrap();
        let p = client.instrument("005930").await.unwrap();
        let request =
            OrderRequest::market(Side::Sell, PositionEffect::Reduce, "1".parse().unwrap());
        assert!(matches!(
            client.place(&p, request).await,
            SubmitOutcome::Unknown(_)
        ));
        assert_eq!(
            server
                .requests_to("POST", "/api/v1/trading/kr-stock/order")
                .len(),
            1
        );
    }
}

#[tokio::test]
async fn prepared_cash_orders_cannot_move_between_accounts() {
    async fn check<
        V: OrderEntry<OrderOptions = (), Instrument = EquityInstrument> + InstrumentCatalog,
    >(
        first: V,
        second: V,
        server: &MockServer,
    ) {
        let stock = first.instrument("005930").await.unwrap();
        let order = first
            .prepare(
                &stock,
                OrderRequest::market(Side::Buy, PositionEffect::Open, "1".parse().unwrap()),
            )
            .unwrap();
        let before = server.requests().len();
        assert!(
            matches!(second.submit(order).await, SubmitOutcome::NotSent(e) if e.kind == ErrorKind::Validation)
        );
        assert_eq!(before, server.requests().len());
    }
    for ls in [false, true] {
        let server = MockServer::start(if ls { ls_reply } else { db_reply }).await;
        let a = config(&server);
        let mut b = a.clone();
        b.credentials = ls::Credentials::new("different-key", "different-secret");
        if ls {
            check(ls::Ls::new(a).unwrap(), ls::Ls::new(b).unwrap(), &server).await;
        } else {
            check(
                dbsec::DbSec::new(a).unwrap(),
                dbsec::DbSec::new(b).unwrap(),
                &server,
            )
            .await;
        }
    }
}

#[tokio::test]
async fn expired_db_tokens_refresh_once_for_reads_and_never_replay_a_write() {
    let server = MockServer::start(move |r| {
        if r.header("authorization") == Some("Bearer stale") || r.path.ends_with("/order") {
            return Reply::new(403, r#"{"rsp_cd":"IGW00123"}"#);
        }
        db_reply(r)
    })
    .await;
    let config = config(&server);
    let name = format!("dbsec-paper-{}", config.credentials.fingerprint());
    config
        .store
        .save(&name, &cex_krx::Token::new("stale", Timestamp(i64::MAX)))
        .unwrap();
    let client = dbsec::DbSec::new(config).unwrap();
    let stock = client.instrument("005930").await.unwrap();
    assert_eq!(server.requests_to("POST", TOKEN).len(), 1);
    let order = OrderRequest::market(Side::Buy, PositionEffect::Open, "1".parse().unwrap());
    assert!(matches!(
        client.place(&stock, order).await,
        SubmitOutcome::Unknown(_)
    ));
    // The session refuses to reissue a brand new token immediately.
    assert_eq!(
        client.ticker(&stock.id).await.unwrap_err().kind,
        ErrorKind::Authentication
    );
    assert_eq!(server.requests_to("POST", TOKEN).len(), 1);
    assert_eq!(
        server
            .requests_to("POST", "/api/v1/trading/kr-stock/order")
            .len(),
        1
    );
}

#[tokio::test]
async fn broker_auth_retries_are_bounded() {
    let server = MockServer::start(|r| {
        if r.path == TOKEN {
            token()
        } else {
            Reply::new(401, "")
        }
    })
    .await;
    let client = ls::Ls::new(config(&server)).unwrap();
    assert_eq!(
        client.instrument("005930").await.unwrap_err().kind,
        ErrorKind::Authentication
    );
    assert_eq!(server.requests_to("POST", TOKEN).len(), 1);
}

#[tokio::test]
async fn ls_cash_is_distinct_from_collateral_and_estimated_settlements() {
    let server=MockServer::start(|r|{
        if r.path==TOKEN{return token()}
        assert_eq!(r.header("tr_cd"),Some("CSPAQ12200"));
        assert_eq!(r.path,"/stock/accno");
        assert_eq!(serde_json::from_str::<Value>(&r.body).unwrap(),json!({"CSPAQ12200InBlock1":{"BalCreTp":"1"}}));
        ok(json!({"CSPAQ12200OutBlock2":{"MnyOrdAbleAmt":"4567","Dps":10000,"D2Dps":9988,"SubstOrdAbleAmt":2222}}))
    }).await;
    let client = ls::Ls::new(config(&server)).unwrap();
    let foreign = InstrumentId::new(VenueId::new("ls"), "005930");
    assert_eq!(
        client.buying_power(&foreign).await.unwrap_err().kind,
        ErrorKind::Validation
    );
    assert!(server.requests().is_empty());
    let balance = client.balances().await.unwrap().remove(0);
    assert_eq!(balance.asset, "KRW");
    assert_eq!(balance.total.to_string(), "10000");
    assert_eq!(balance.available.to_string(), "4567");
    let id = InstrumentId::new(client.id(), "005930");
    assert_eq!(client.buying_power(&id).await.unwrap(), balance.available);
}

#[tokio::test]
async fn db_uses_the_requested_security_for_cash_and_full_margin_quantity() {
    let server=MockServer::start(|r|{
        if r.path==TOKEN{return token()}
        let body:Value=serde_json::from_str(&r.body).unwrap();
        match r.path.as_str(){
            "/api/v1/trading/kr-stock/inquiry/acnt-deposit"=>{
                assert_eq!(body,json!({"In":{}}));
                ok(json!({"Out1":{"DpsBalAmt":1234567,"WthdwAbleAmt":7000}}))
            }
            "/api/v1/trading/kr-stock/inquiry/able-orderqty"=>{
                let input=&body["In"];
                assert_eq!(input["BnsTpCode"],"2");
                assert_eq!(input["IsuNo"],"A005930");
                let price=input["OrdPrc"].as_u64().unwrap();
                assert!(price==0||price==70000);
                ok(json!({"Out":{"Dps":"1234567","MnyOrdAbleAmt":400000,
                    "SubstOrdAbleAmt":800000,"OrdAbleQty":45,"MgnRat100OrdAbleQty":if price==0{0}else{5}}}))
            }
            _=>db_reply(r)
        }
    }).await;
    let client = dbsec::DbSec::new(config(&server)).unwrap();
    let foreign = InstrumentId::new(VenueId::new("ls-paper"), "005930");
    assert_eq!(
        client.buying_power(&foreign).await.unwrap_err().kind,
        ErrorKind::Validation
    );
    assert!(server.requests().is_empty());
    let stock = client.instrument("005930").await.unwrap();
    let cash = client.cash_balance(&stock.id).await.unwrap();
    assert_eq!(cash.total, client.deposit().await.unwrap());
    assert_eq!(cash.available.to_string(), "400000");
    assert_eq!(
        cash.available,
        client.buying_power(&stock.id).await.unwrap()
    );
    assert!(
        client
            .cash_buy_qty(&stock, "70001".parse().unwrap())
            .await
            .is_err()
    );
    let qty = client
        .cash_buy_qty(&stock, "70000".parse().unwrap())
        .await
        .unwrap();
    assert_eq!(qty.to_string(), "5");
    assert_eq!(
        server
            .requests_to("POST", "/api/v1/trading/kr-stock/inquiry/able-orderqty")
            .len(),
        3
    );
    assert!(
        server
            .requests_to("POST", "/api/v1/trading/kr-stock/order")
            .is_empty()
    );
}

#[tokio::test]
async fn missing_cash_values_are_not_treated_as_zero() {
    let server=MockServer::start(|r|if r.path==TOKEN {token()}else{
        ok(json!({"Out":{"Dps":300},"Out1":{"WthdwAbleAmt":100},"CSPAQ12200OutBlock2":{"Dps":300}}))
    }).await;
    let ls = ls::Ls::new(config(&server)).unwrap();
    let db = dbsec::DbSec::new(config(&server)).unwrap();
    let id = InstrumentId::new(db.id(), "005930");
    assert_eq!(ls.balances().await.unwrap_err().kind, ErrorKind::Decode);
    assert_eq!(db.deposit().await.unwrap_err().kind, ErrorKind::Decode);
    assert_eq!(
        db.buying_power(&id).await.unwrap_err().kind,
        ErrorKind::Decode
    );
}
