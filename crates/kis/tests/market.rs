//! Products, market data and account against a mock venue.

mod common;

use cex_core::{
    AccountRead, CandleRequest, EquityKind, ErrorKind, InstrumentCatalog, InstrumentId, Interval,
    MarketData, PositionRead, SessionState, Timestamp, TradingSessions,
};
use cex_kis::{Environment, Kis};
use cex_testkit::mock::{MockServer, Reply};
use common::{PRICE, client, config, listing, ok, samsung, venue, zipped};

const KOSPI: &str = "/kospi_code.mst.zip";
const KOSDAQ: &str = "/kosdaq_code.mst.zip";

fn kospi(code: &str, name: &str, group: &str) -> Vec<u8> {
    listing(code, name, group, 288, 111)
}

/// Lists a few products and answers price queries with `price`.
async fn catalog(price: &'static str) -> MockServer {
    venue(move |request| match request.path.as_str() {
        KOSPI => Reply::new(
            200,
            zipped(&[
                kospi("005930", "삼성전자", "ST"),
                kospi("069500", "KODEX 200", "EF"),
                kospi("Q500001", "신한 ETN", "EN"),
            ]),
        ),
        KOSDAQ => Reply::new(
            200,
            zipped(&[listing("0001A0", "덕양에너젠", "ST", 282, 106)]),
        ),
        PRICE => ok(price),
        other => panic!("{other}"),
    })
    .await
}

const NORMAL: &str = r#""output":{"stck_prpr":"178900","stck_mxpr":"232500","stck_llam":"125300",
    "temp_stop_yn":"N","iscd_stat_cls_code":"55"}"#;

#[tokio::test]
async fn lists_stocks_and_funds() {
    let server = catalog(NORMAL).await;
    let instruments = client(&server).instruments().await.unwrap();
    let found: Vec<_> = instruments
        .iter()
        .map(|i| (&*i.id.code, &*i.name, &*i.market, i.kind))
        .collect();
    assert_eq!(
        found,
        [
            ("0001A0", "덕양에너젠", "KOSDAQ", EquityKind::Stock),
            ("005930", "삼성전자", "KOSPI", EquityKind::Stock),
            ("069500", "KODEX 200", "KOSPI", EquityKind::Etf),
        ]
    );
    let tick = |index: usize, price: &str| {
        let instrument: &cex_core::EquityInstrument = &instruments[index];
        instrument.ticks.tick_at(price.parse().unwrap()).to_string()
    };
    assert_eq!(tick(1, "49950"), "50");
    assert_eq!(tick(1, "500000"), "1000");
    assert_eq!(tick(2, "1999"), "1");
    assert_eq!(tick(2, "80160"), "5");
}

#[tokio::test]
async fn combines_listing_and_daily_limits() {
    let server = catalog(NORMAL).await;
    let client = client(&server);
    let instrument = client.instrument("005930").await.unwrap();
    let limits = instrument.price_limits.unwrap();
    assert_eq!(limits.lower.to_string(), "125300");
    assert_eq!(limits.upper.to_string(), "232500");
    assert!(limits.valid_until > instrument.updated_at);
    assert!(limits.valid_until.0 - instrument.updated_at.0 <= 24 * 3_600_000);
    assert!(!instrument.halted);
    let error = client.instrument("Q500001").await.unwrap_err();
    assert_eq!(error.kind, ErrorKind::NotFound);
    assert_eq!(server.requests_to("GET", KOSPI).len(), 1);
}

#[tokio::test]
async fn reports_halted_stocks() {
    for price in [
        r#""output":{"stck_prpr":"1","stck_mxpr":"0","stck_llam":"0","temp_stop_yn":"Y","iscd_stat_cls_code":"55"}"#,
        r#""output":{"stck_prpr":"1","stck_mxpr":"0","stck_llam":"0","temp_stop_yn":"N","iscd_stat_cls_code":"58"}"#,
    ] {
        let server = catalog(price).await;
        let instrument = client(&server).instrument("005930").await.unwrap();
        assert!(instrument.halted);
        assert_eq!(instrument.price_limits, None);
    }
}

/// Reading shifted columns would produce wrong rules.
#[tokio::test]
async fn refuses_a_changed_file_format() {
    let server =
        venue(|_| Reply::new(200, zipped(&[listing("005930", "x", "ST", 290, 111)]))).await;
    let error = client(&server).instruments().await.unwrap_err();
    assert_eq!(error.kind, ErrorKind::Decode);
}

#[tokio::test]
async fn reads_price_and_book() {
    // The venue always sends ten levels and fills up with zeros.
    let mut levels = String::new();
    for index in 1..=10 {
        let (ask, bid) = match index {
            1 => (["179000", "10"], ["178900", "30"]),
            2 => (["179100", "20"], ["0", "0"]),
            _ => (["0", "0"], ["0", "0"]),
        };
        levels += &format!(
            r#""askp{index}":"{}","askp_rsqn{index}":"{}","bidp{index}":"{}","bidp_rsqn{index}":"{}","#,
            ask[0], ask[1], bid[0], bid[1]
        );
    }
    let server = venue(move |request| match request.path.as_str() {
        PRICE => ok(r#""output":{"stck_prpr":"178900"}"#),
        _ => ok(&format!(
            r#""output1":{{{levels}"aspr_acpt_hour":"093000"}},"output2":{{}}"#
        )),
    })
    .await;
    let client = client(&server);
    let ticker = client.ticker(&samsung()).await.unwrap();
    assert_eq!(ticker.last.to_string(), "178900");
    let book = client.order_book(&samsung(), 10).await.unwrap();
    assert_eq!((book.asks.len(), book.bids.len()), (2, 1));
    assert_eq!(book.asks[1].price.to_string(), "179100");
    assert_eq!(book.bids[0].qty.to_string(), "30");
    assert_eq!(
        client.order_book(&samsung(), 1).await.unwrap().asks.len(),
        1
    );
    let sent = server.requests_to("GET", PRICE).pop().unwrap();
    assert_eq!(sent.param("FID_INPUT_ISCD"), Some("005930"));
    assert_eq!(sent.param("FID_COND_MRKT_DIV_CODE"), Some("J"));
}

/// The trade list has times but no date, which is another day on holidays.
#[tokio::test]
async fn dates_recent_trades() {
    let server = venue(|request| match request.header("tr_id") {
        Some("FHKST01010300") => ok(r#""output":[
            {"stck_cntg_hour":"152959","stck_prpr":"178900","cntg_vol":"5"},
            {"stck_cntg_hour":"152958","stck_prpr":"178800","cntg_vol":"7"}]"#),
        Some("FHKST03010200") => ok(r#""output1":{},"output2":[{"stck_bsop_date":"20231114",
            "stck_cntg_hour":"153000","stck_prpr":"1","stck_oprc":"1","stck_hgpr":"1","stck_lwpr":"1","cntg_vol":"1"}]"#),
        other => panic!("{other:?}"),
    })
    .await;
    let trades = client(&server).recent_trades(&samsung(), 1).await.unwrap();
    assert_eq!(trades.len(), 1);
    // 2023-11-14 15:29:59 in Seoul.
    assert_eq!(trades[0].time, Timestamp(1_699_943_399_000));
    assert_eq!(trades[0].qty.to_string(), "5");
}

#[tokio::test]
async fn pages_through_daily_candles() {
    let server = venue(|request| {
        let row = |date: &str| {
            format!(
                r#"{{"stck_bsop_date":"{date}","stck_clpr":"4","stck_oprc":"2","stck_hgpr":"5",
                "stck_lwpr":"1","acml_vol":"9"}}"#
            )
        };
        let rows = match request.param("FID_INPUT_DATE_2").unwrap() {
            "20231114" => format!("{},{},{{}}", row("20231114"), row("20231113")),
            _ if request.param("FID_INPUT_DATE_2") > Some("20230601") => row("20230628"),
            _ => String::new(),
        };
        ok(&format!(r#""output1":{{}},"output2":[{rows}]"#))
    })
    .await;
    let request = |limit| CandleRequest {
        interval: Interval::D1,
        // 2023-11-15 00:00 in Seoul.
        before: Some(Timestamp(1_699_974_000_000)),
        limit,
    };
    let client = client(&server);
    let candles = client.candles(&samsung(), request(3)).await.unwrap();
    let starts: Vec<_> = candles.iter().map(|candle| candle.start.0).collect();
    assert_eq!(
        starts,
        [1_687_878_000_000, 1_699_801_200_000, 1_699_887_600_000]
    );
    assert_eq!(candles[0].high.to_string(), "5");
    let last = client.candles(&samsung(), request(1)).await.unwrap();
    assert_eq!(last[0].start.0, 1_699_887_600_000);
}

#[tokio::test]
async fn pages_through_minute_candles() {
    let server = venue(|request| {
        let row = |time: &str| {
            format!(
                r#"{{"stck_bsop_date":"20231114","stck_cntg_hour":"{time}","stck_prpr":"4",
                "stck_oprc":"2","stck_hgpr":"5","stck_lwpr":"1","cntg_vol":"9"}}"#
            )
        };
        assert_eq!(request.header("tr_id"), Some("FHKST03010230"));
        let rows = match request.param("FID_INPUT_HOUR_1").unwrap() {
            "090159" => format!("{},{}", row("090100"), row("090000")),
            // Nothing older: the venue repeats what it has.
            _ => row("090000"),
        };
        ok(&format!(r#""output1":{{}},"output2":[{rows}]"#))
    })
    .await;
    let request = CandleRequest {
        interval: Interval::M1,
        // 2023-11-14 09:02 in Seoul.
        before: Some(Timestamp(1_699_920_120_000)),
        limit: 50,
    };
    let candles = client(&server).candles(&samsung(), request).await.unwrap();
    let starts: Vec<_> = candles.iter().map(|candle| candle.start.0).collect();
    assert_eq!(starts, [1_699_920_000_000, 1_699_920_060_000]);
}

#[tokio::test]
async fn refuses_what_it_cannot_answer() {
    let server = venue(|_| panic!("nothing must be sent")).await;
    let client = client(&server);
    let foreign = InstrumentId::new(Environment::Paper.venue_id(), "005930");
    let error = client.ticker(&foreign).await.unwrap_err();
    assert_eq!(error.kind, ErrorKind::Validation);
    for interval in [Interval::M3, Interval::H4] {
        let request = CandleRequest {
            interval,
            before: None,
            limit: 1,
        };
        let error = client.candles(&samsung(), request).await.unwrap_err();
        assert_eq!(error.kind, ErrorKind::Unsupported);
    }
}

#[tokio::test]
async fn reads_cash_without_credit() {
    let server = venue(|request| match request.header("tr_id") {
        Some("TTTC8434R") => {
            ok(r#""output1":[],"output2":[{"dnca_tot_amt":"1000","prvs_rcdl_excc_amt":"800"}]"#)
        }
        Some("TTTC8908R") => ok(r#""output":{"nrcvb_buy_amt":"700","max_buy_amt":"2000"}"#),
        other => panic!("{other:?}"),
    })
    .await;
    let client = client(&server);
    let balances = client.balances().await.unwrap();
    assert_eq!(balances.len(), 1);
    assert_eq!(balances[0].asset, "KRW");
    assert_eq!(balances[0].total.to_string(), "800");
    assert_eq!(balances[0].available.to_string(), "700");
    assert_eq!(
        client.buying_power(&samsung()).await.unwrap().to_string(),
        "700"
    );
    let sent = server.requests().pop().unwrap();
    assert_eq!(
        (sent.param("PDNO"), sent.param("ORD_DVSN")),
        (Some("005930"), Some("01"))
    );
    assert_eq!(
        (sent.param("CANO"), sent.param("ACNT_PRDT_CD")),
        (Some("12345678"), Some("01"))
    );
}

#[tokio::test]
async fn reads_all_pages_of_holdings() {
    let holding = |code: &str, qty: &str| {
        format!(
            r#""output1":[{{"pdno":"{code}","hldg_qty":"{qty}","ord_psbl_qty":"3",
            "pchs_avg_pric":"70100.5000","evlu_pfls_amt":"-120"}}],"output2":[],
            "ctx_area_fk100":"F","ctx_area_nk100":"next""#
        )
    };
    let server = venue(move |request| match request.param("CTX_AREA_NK100") {
        Some("") => ok(&holding("005930", "5")).header("tr_cont", "M"),
        _ if request.header("tr_cont") == Some("N") => {
            ok(&holding("000660", "0")).header("tr_cont", "D")
        }
        _ => panic!("the second page needs tr_cont"),
    })
    .await;
    let positions = client(&server).positions().await.unwrap();
    // Sold holdings stay listed with a quantity of zero for two days.
    assert_eq!(positions.len(), 1);
    assert_eq!(positions[0].net.to_string(), "5");
    assert_eq!(positions[0].closable.unwrap().to_string(), "3");
    assert_eq!(positions[0].entry_price.unwrap().to_string(), "70100.5000");
    assert_eq!(positions[0].unrealized.unwrap().to_string(), "-120");
    assert_eq!(
        server
            .requests_to("GET", "/uapi/domestic-stock/v1/trading/inquire-balance")
            .len(),
        2
    );
}

#[tokio::test]
async fn account_queries_need_an_account() {
    let server = venue(|_| panic!("nothing must be sent")).await;
    let mut config = config(&server, Environment::Live);
    config.account = None;
    let error = Kis::new(config).unwrap().positions().await.unwrap_err();
    assert_eq!(error.kind, ErrorKind::Validation);
}

/// Whatever the time of the test, a failing calendar never means open.
#[tokio::test]
async fn an_unknown_calendar_is_never_open() {
    let server = venue(|_| Reply::new(500, "down")).await;
    let client = client(&server);
    for _ in 0..3 {
        let state = client.session(&samsung()).await.unwrap();
        assert!(
            matches!(
                state,
                SessionState::Unknown | SessionState::Closed { next_open: None }
            ),
            "{state:?}"
        );
    }
    // One query with its retry; the venue asks for one per day.
    let path = "/uapi/domestic-stock/v1/quotations/chk-holiday";
    assert!(server.requests_to("GET", path).len() <= 2);
}

#[tokio::test]
#[ignore = "needs internet access"]
async fn reads_the_live_master_files() {
    use cex_kis::{Config, Credentials};
    let config = Config::new(Environment::Live, Credentials::new("none", "none"));
    let instruments = Kis::new(config).unwrap().instruments().await.unwrap();
    assert!(instruments.len() > 3000, "{}", instruments.len());
    let samsung = instruments.iter().find(|i| i.id.code == "005930").unwrap();
    assert_eq!(samsung.name, "삼성전자");
    let fund = instruments.iter().find(|i| i.id.code == "069500").unwrap();
    assert_eq!(fund.kind, EquityKind::Etf);
}
