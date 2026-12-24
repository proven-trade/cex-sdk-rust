//! Products, market data and account against a mock venue.

mod common;

use cex_core::{
    AccountRead, CandleRequest, EquityKind, ErrorKind, InstrumentCatalog, Interval, MarketData,
    PositionRead, SessionState, Side, Timestamp, TradingSessions,
};
use cex_krx::Date;
use cex_runtime::Clock;
use cex_testkit::mock::{MockServer, Reply};
use common::{client, korean, ok, samsung, sent, venue};
use serde_json::{Value, json};

fn listing(code: &str, name: &str, market: &str, state: &str) -> Value {
    json!({"code": code, "name": name, "listCount": "0000000026034239", "auditInfo": "정상",
        "regDay": "20090803", "lastPrice": "00136000", "state": state, "marketCode": market,
        "marketName": "", "upName": "", "upSizeName": "", "companyClassName": "",
        "orderWarning": "0", "nxtEnable": "Y"})
}

fn listed(rows: &[Value]) -> Reply {
    ok(&format!(r#""list":{}"#, json!(rows)))
}

#[tokio::test]
async fn lists_stocks_and_funds() {
    let server = venue(|id, body, request| {
        assert_eq!(id, "ka10099");
        let samsung = listing("005930", "삼성전자", "0", "증거금20%|담보대출");
        match (
            body["mrkt_tp"].as_str().unwrap(),
            request.header("next-key"),
        ) {
            ("0", None) => listed(&[samsung, listing("500001", "신한 ETN", "60", "")])
                .header("cont-yn", "Y")
                .header("next-key", "more"),
            ("0", Some("more")) => {
                assert_eq!(request.header("cont-yn"), Some("Y"));
                listed(&[
                    listing("000010", "정지", "0", "증거금100%|거래정지"),
                    // Lists can overlap.
                    listing("069500", "KODEX 200", "8", ""),
                ])
            }
            ("10", _) => listed(&[listing("0001A0", "덕양에너젠", "10", "")]),
            ("8", _) => listed(&[listing("069500", "KODEX 200", "8", "")]),
            ("6", _) => listed(&[listing("088260", "이리츠코크렙", "6", "")]),
            _ => listed(&[]),
        }
    })
    .await;
    let instruments = client(&server).instruments().await.unwrap();
    let found: Vec<_> = instruments
        .iter()
        .map(|i| (&*i.id.code, &*i.name, &*i.market, i.kind, i.halted))
        .collect();
    use EquityKind::{Etf, Stock};
    assert_eq!(
        found,
        [
            ("000010", "정지", "KOSPI", Stock, true),
            ("0001A0", "덕양에너젠", "KOSDAQ", Stock, false),
            ("005930", "삼성전자", "KOSPI", Stock, false),
            ("069500", "KODEX 200", "KOSPI", Etf, false),
            ("088260", "이리츠코크렙", "KOSPI", Stock, false),
        ]
    );
    assert_eq!(instruments[2].lot.to_string(), "1");
}

fn single(row: &Value) -> Reply {
    let mut row = row.clone();
    row["return_code"] = 0.into();
    Reply::new(200, row.to_string())
}

#[tokio::test]
async fn combines_listing_and_daily_limits() {
    let server = venue(|id, body, _| match (id, body["stk_cd"].as_str().unwrap()) {
        ("ka10100", "005930") => single(&listing("005930", "삼성전자", "0", "")),
        ("ka10100", "500001") => single(&listing("500001", "신한 ETN", "60", "")),
        ("ka10100", _) => single(&listing("", "", "", "")),
        ("ka10001", _) => ok(r#""cur_prc":"+178900","upl_pric":"+232500","lst_pric":"-125300""#),
        other => panic!("{other:?}"),
    })
    .await;
    let client = client(&server);
    let instrument = client.instrument("005930").await.unwrap();
    let limits = instrument.price_limits.unwrap();
    assert_eq!(limits.lower.to_string(), "125300");
    assert_eq!(limits.upper.to_string(), "232500");
    assert!(limits.valid_until > instrument.updated_at);
    for code in ["500001", "999999"] {
        let error = client.instrument(code).await.unwrap_err();
        assert_eq!(error.kind, ErrorKind::NotFound, "{code}");
    }
}

#[tokio::test]
async fn reads_the_order_book() {
    let mut fields = serde_json::Map::new();
    for (side, first) in [("sel", 70100), ("buy", 70000)] {
        for level in 1..=10 {
            let (bid, req) = match level {
                1 => (format!("{side}_fpr_bid"), format!("{side}_fpr_req")),
                _ => (
                    format!("{side}_{level}th_pre_bid"),
                    format!("{side}_{level}th_pre_req"),
                ),
            };
            let price = if side == "sel" {
                first + (level - 1) * 100
            } else {
                first - (level - 1) * 100
            };
            // Few levels are in use.
            let used = level <= 3;
            fields.insert(
                bid,
                if used {
                    format!("-{price}")
                } else {
                    "0".into()
                }
                .into(),
            );
            fields.insert(
                req,
                if used { level.to_string() } else { "0".into() }.into(),
            );
        }
    }
    fields.insert("bid_req_base_tm".into(), "162000".into());
    let text = Value::Object(fields).to_string();
    let inner = text[1..text.len() - 1].to_owned();
    let server = venue(move |id, _, _| {
        assert_eq!(id, "ka10004");
        ok(&inner)
    })
    .await;
    let client = client(&server);
    let book = client.order_book(&samsung(), 10).await.unwrap();
    let show = |levels: &[cex_core::Level]| {
        let levels = levels.iter().map(|l| format!("{}x{}", l.price, l.qty));
        levels.collect::<Vec<_>>().join(" ")
    };
    assert_eq!(show(&book.asks), "70100x1 70200x2 70300x3");
    assert_eq!(show(&book.bids), "70000x1 69900x2 69800x3");
    let book = client.order_book(&samsung(), 1).await.unwrap();
    assert_eq!((book.asks.len(), book.bids.len()), (1, 1));
}

fn minute(time: &str, close: &str) -> Value {
    json!({"cur_prc": close, "trde_qty": "7913", "cntr_tm": time, "open_pric": "-78850",
        "high_pric": "-78900", "low_pric": "-78800"})
}

fn day(date: &str, close: &str) -> Value {
    json!({"cur_prc": close, "trde_qty": "10", "dt": date, "open_pric": "69800",
        "high_pric": "70500", "low_pric": "69600"})
}

#[tokio::test]
async fn dates_recent_trades() {
    let server = venue(|id, _, _| match id {
        "ka10003" => ok(r#""cntr_infr":[
            {"tm":"130429","cur_prc":"+53500","cntr_trde_qty":"-1010"},
            {"tm":"130153","cur_prc":"-53400","cntr_trde_qty":"+456"},
            {"tm":"130100","cur_prc":"-53400","cntr_trde_qty":"5"}]"#),
        _ => ok(&format!(
            r#""stk_min_pole_chart_qry":[{}]"#,
            minute("20250917132000", "-78800")
        )),
    })
    .await;
    let trades = client(&server).recent_trades(&samsung(), 5).await.unwrap();
    let at = Date::parse("20250917").unwrap().time("130429").unwrap();
    assert_eq!(trades[0].time, at);
    let shown: Vec<_> = trades
        .iter()
        .map(|t| (t.price.to_string(), t.qty.to_string(), t.taker))
        .collect();
    assert_eq!(
        shown,
        [
            ("53500".into(), "1010".into(), Some(Side::Sell)),
            ("53400".into(), "456".into(), Some(Side::Buy)),
            ("53400".to_string(), "5".to_string(), None),
        ]
    );
}

#[tokio::test]
async fn follows_the_pages_of_candles() {
    let server = venue(|id, body, request| {
        assert_eq!(body["upd_stkpc_tp"], "1");
        match (id, request.header("next-key")) {
            ("ka10080", None) => {
                assert_eq!(
                    (&body["tic_scope"], &body["base_dt"]),
                    (&"5".into(), &"20250917".into())
                );
                let rows = [
                    minute("20250917132500", "-78700"),
                    minute("20250917132000", "-78800"),
                ];
                ok(&format!(r#""stk_min_pole_chart_qry":{}"#, json!(rows)))
                    .header("cont-yn", "Y")
                    .header("next-key", "k1")
            }
            ("ka10080", Some("k1")) => {
                let rows = [minute("20250917131500", "+78900")];
                ok(&format!(r#""stk_min_pole_chart_qry":{}"#, json!(rows)))
            }
            ("ka10082", _) => {
                let rows = [day("20250902", "2"), day("20250825", "1")];
                ok(&format!(r#""stk_stk_pole_chart_qry":{}"#, json!(rows)))
            }
            other => panic!("{other:?}"),
        }
    })
    .await;
    let client = client(&server);
    let before = Date::parse("20250917").unwrap().time("132500").unwrap();
    let request = CandleRequest {
        interval: Interval::M5,
        before: Some(before),
        limit: 10,
    };
    let candles = client.candles(&samsung(), request).await.unwrap();
    let closes: Vec<_> = candles.iter().map(|c| c.close.to_string()).collect();
    assert_eq!(closes, ["78900", "78800"]);
    assert_eq!(candles[1].start.0, before.0 - 300_000);
    assert_eq!(
        (candles[1].low.to_string(), candles[1].volume.to_string()),
        ("78800".into(), "7913".into())
    );

    let weekly = CandleRequest {
        interval: Interval::W1,
        before: None,
        limit: 2,
    };
    let candles = client.candles(&samsung(), weekly).await.unwrap();
    // A week starts on Monday even if that was a holiday.
    assert_eq!(candles[1].start, Date::parse("20250901").unwrap().at(0));
    let long = CandleRequest {
        interval: Interval::H4,
        ..weekly
    };
    let error = client.candles(&samsung(), long).await.unwrap_err();
    assert_eq!(error.kind, ErrorKind::Unsupported);
}

/// The venue adjusts prices for splits only from the base date on.
#[tokio::test]
async fn asks_for_daily_candles_as_of_today() {
    let server = venue(|_, body, _| {
        let today = korean(Clock::new().now()).0;
        assert_eq!(body["base_dt"], today);
        let rows = [
            day("20250909", "3"),
            day("20250908", "2"),
            day("20250905", "1"),
        ];
        ok(&format!(r#""stk_dt_pole_chart_qry":{}"#, json!(rows)))
    })
    .await;
    let request = CandleRequest {
        interval: Interval::D1,
        before: Some(Date::parse("20250909").unwrap().at(0)),
        limit: 1,
    };
    let candles = client(&server).candles(&samsung(), request).await.unwrap();
    assert_eq!(candles.len(), 1);
    assert_eq!(candles[0].start, Date::parse("20250908").unwrap().at(0));
}

#[tokio::test]
async fn reads_cash_and_holdings() {
    let server = venue(|id, body, request| match (id, request.header("next-key")) {
        ("kt00001", _) => ok(
            r#""entr":"000000000017534","d2_entra":"-00000000012550","ord_alow_amt":"000000000085341",
            "100stk_ord_alow_amt":"000000000012000""#,
        ),
        ("kt00010", _) => {
            assert_eq!(
                body,
                &json!({"stk_cd": "005930", "trde_tp": "2", "uv": "70000"})
            );
            ok(r#""profa_100ord_alow_amt":"000000012550","ord_alowa":"000000085341""#)
        }
        ("ka10001", _) => ok(r#""cur_prc":"-70000""#),
        ("kt00018", None) => {
            assert_eq!(body, &json!({"qry_tp": "1", "dmst_stex_tp": "KRX"}));
            ok(r#""acnt_evlt_remn_indv_tot":[{"stk_cd":"A005930","evltv_prft":"-00000000196888",
                "pur_pric":"000000000124500","rmnd_qty":"000000000000003",
                "trde_able_qty":"000000000000002"}]"#)
            .header("cont-yn", "Y")
            .header("next-key", "2")
        }
        ("kt00018", _) => ok(r#""acnt_evlt_remn_indv_tot":[
            {"stk_cd":"A000660","evltv_prft":"0","pur_pric":"1","rmnd_qty":"0","trde_able_qty":"0"},
            {"stk_cd":"Q500001","evltv_prft":"000000000000005","pur_pric":"000000000010000",
                "rmnd_qty":"000000000000001","trde_able_qty":"000000000000001"}]"#),
        other => panic!("{other:?}"),
    })
    .await;
    let client = client(&server);
    let balances = client.balances().await.unwrap();
    assert_eq!(balances.len(), 1);
    assert_eq!(balances[0].total.to_string(), "-12550");
    assert_eq!(balances[0].available.to_string(), "12000");
    let power = client.buying_power(&samsung()).await.unwrap();
    assert_eq!(power.to_string(), "12550");
    let positions = client.positions().await.unwrap();
    assert_eq!(positions.len(), 2);
    let first = &positions[0];
    assert_eq!(first.instrument, samsung());
    assert_eq!(first.net.to_string(), "3");
    assert_eq!(first.closable.unwrap().to_string(), "2");
    assert_eq!(first.entry_price.unwrap().to_string(), "124500");
    assert_eq!(first.unrealized.unwrap().to_string(), "-196888");
    assert_eq!(positions[1].instrument.code, "500001");
}

/// A server whose clock shows this time and whose last trade was at `last`.
async fn trading_day(now: Timestamp, last: &'static str, state: &'static str) -> MockServer {
    // The `Date` header is in UTC.
    let utc = Timestamp(now.0 - 9 * 3_600_000);
    let (date, time) = korean(utc);
    let months = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ];
    let month = months[date[4..6].parse::<usize>().unwrap() - 1];
    let header = format!(
        "Mon, {} {month} {} {}:{}:{} GMT",
        &date[6..],
        &date[..4],
        &time[..2],
        &time[2..4],
        &time[4..]
    );
    MockServer::start(move |request| {
        let reply = match request.header("api-id") {
            None => common::token("token"),
            Some("ka10080") => ok(&format!(
                r#""stk_min_pole_chart_qry":[{}]"#,
                minute(last, "1")
            )),
            Some("ka10100") => single(&listing("005930", "삼성전자", "0", state)),
            Some("ka10001") => ok(r#""cur_prc":"1""#),
            other => panic!("{other:?}"),
        };
        reply.header("date", &header)
    })
    .await
}

/// Kiwoom has no calendar, so only a trade proves that the market is open.
#[tokio::test]
async fn believes_only_trades() {
    let closed = SessionState::Closed { next_open: None };
    let thursday = Date::parse("20980102").unwrap();
    for (minutes, last, state, expected) in [
        (600, "20980102095900", "", SessionState::Open),
        (600, "20980102095900", "거래정지", SessionState::Halted),
        (600, "20971231153000", "", SessionState::Unknown),
        // Something from before the opening proves nothing.
        (541, "20980102085900", "", SessionState::Unknown),
        (1000, "20980102153000", "", closed),
    ] {
        let server = trading_day(thursday.at(minutes), last, state).await;
        let client = client(&server);
        // Teaches the client the time.
        client.ticker(&samsung()).await.unwrap();
        for _ in 0..2 {
            let found = client.session(&samsung()).await.unwrap();
            assert_eq!(found, expected, "{minutes} {last}");
        }
        let asked = sent(&server, "ka10080").len();
        let expected = match expected {
            SessionState::Unknown => 2,
            SessionState::Closed { .. } => 0,
            _ => 1,
        };
        assert_eq!(asked, expected);
    }
}
