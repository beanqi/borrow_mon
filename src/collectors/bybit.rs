use std::collections::BTreeMap;

use tokio::sync::mpsc;

use crate::collectors::bybit_parse::{
    BYBIT_RECV_WINDOW, BybitError, LoanableDiscovery, PriceMap, SnapCtx, build_bybit_signature,
    bybit_5rps_delay_ms, parse_borrow_order_quote, parse_loan_flex_inventory, parse_loanable_data,
    parse_spot_margin_data, parse_spot_margin_flex_amount, parse_spot_tickers,
    spot_margin_flex_delay_ms,
};
use crate::collectors::{
    Sched, emit_pool, emit_unconfigured, now_ms, run_paced_futures, sleep_until, spot_map_for,
};
use crate::config::ApiKeyCreds;
use crate::sign;
use crate::types::{CollectorEvent, Exchange, PoolKind, PoolSnapshot, RatePeriod};

const BYBIT_BASE: &str = "https://api.bybit.com";
const EP_TICKERS: &str = "/v5/market/tickers?category=spot";
const EP_LOANABLE: &str = "/v5/crypto-loan-common/loanable-data";
const EP_LOAN_FLEX: &str = "/v5/crypto-loan-flexible/available-inventory";
const EP_MARGIN_DATA: &str = "/v5/spot-margin-trade/data";
const EP_MARGIN_FIXED_QUOTE: &str = "/v5/spot-margin-trade/fixedborrow-order-quote";
const EP_MARGIN_FLEX: &str = "/v5/spot-margin-trade/flexible-available-inventory";
const EP_QUOTE: &str = "/v5/crypto-loan-fixed/borrow-order-quote";
const PUBLIC_QUOTE_DELAY_MS: u64 = 180;
const UNCONF_POOLS: [PoolKind; 3] = [
    PoolKind::SpotMarginFlex,
    PoolKind::SpotMarginFixed,
    PoolKind::CryptoLoanFlex,
];
type BybitBatch = Result<Vec<PoolSnapshot>, BybitError>;
type BybitAuth<'a> = (&'a reqwest::Client, &'a str, &'a ApiKeyCreds);

async fn emit_bybit(
    tx: &mpsc::Sender<CollectorEvent>,
    pool: PoolKind,
    s: &mut Sched,
    timing: (u64, u64),
    res: BybitBatch,
) -> bool {
    let mapped = res.map_err(BybitError::into_message);
    emit_pool(tx, (Exchange::Bybit, pool), s, timing, mapped).await
}

async fn send_req(req: reqwest::RequestBuilder, tag: &str) -> Result<(u16, String), BybitError> {
    let r = req
        .send()
        .await
        .map_err(|e| BybitError::Api(format!("{tag}: {e}")))?;
    let c = r.status().as_u16();
    r.text()
        .await
        .map(|b| (c, b))
        .map_err(|e| BybitError::Api(format!("{tag}: {e}")))
}

async fn get_pub(
    client: &reqwest::Client,
    base: &str,
    path: &str,
) -> Result<(u16, String), BybitError> {
    send_req(client.get(format!("{base}{path}")), path).await
}

async fn get_signed(
    client: &reqwest::Client,
    base: &str,
    creds: &ApiKeyCreds,
    path: &str,
    q: &str,
) -> Result<(u16, String), BybitError> {
    let (ts, key) = (now_ms(), creds.api_key.trim());
    let url = if q.is_empty() {
        format!("{base}{path}")
    } else {
        format!("{base}{path}?{q}")
    };
    let sig = build_bybit_signature(ts, key, &creds.api_secret, q)?;
    let req = client
        .get(url)
        .header("X-BAPI-API-KEY", key)
        .header("X-BAPI-TIMESTAMP", ts.to_string())
        .header("X-BAPI-RECV-WINDOW", BYBIT_RECV_WINDOW)
        .header("X-BAPI-SIGN", sig);
    send_req(req, path).await
}

async fn fetch_spot_map(client: &reqwest::Client, base: &str) -> PriceMap {
    get_pub(client, base, EP_TICKERS)
        .await
        .and_then(|(c, b)| parse_spot_tickers(c, &b))
        .unwrap_or_default()
}

async fn discover_loanable(
    client: &reqwest::Client,
    base: &str,
) -> Result<(PriceMap, LoanableDiscovery), BybitError> {
    let spot = fetch_spot_map(client, base).await;
    let (c, b) = get_pub(client, base, EP_LOANABLE).await?;
    Ok((spot, parse_loanable_data(c, &b)?))
}

async fn fetch_fixed_quotes(
    http: (&reqwest::Client, &str, Option<&ApiKeyCreds>),
    spot: &PriceMap,
    tx: &mpsc::Sender<CollectorEvent>,
    spec: (PoolKind, &'static str, u64),
    coins: &[String],
) -> BybitBatch {
    let (pool, path, delay_ms) = spec;
    let tasks: Vec<_> = coins
        .iter()
        .map(|coin| {
            let (client, base, creds) = (http.0.clone(), http.1.to_string(), http.2.cloned());
            let (name, prices) = (coin.clone(), spot_map_for(coin, spot));
            async move {
                let q = format!(
                    "orderCurrency={}&orderBy=apy&limit=100",
                    sign::url_encode_param(&name)
                );
                let (c, b) = match creds.as_ref() {
                    Some(cr) => get_signed(&client, &base, cr, path, &q).await?,
                    None => get_pub(&client, &base, &format!("{path}?{q}")).await?,
                };
                parse_borrow_order_quote(c, &b, (pool, name.as_str()), &prices, now_ms())
            }
        })
        .collect();
    run_paced_futures(delay_ms, tx, tasks, BybitError::Api).await
}

async fn fetch_signed_flex(
    auth: BybitAuth<'_>,
    spot: &PriceMap,
    tx: &mpsc::Sender<CollectorEvent>,
    spec: (PoolKind, &'static str, RatePeriod, u64),
    coins: &BTreeMap<String, Option<f64>>,
) -> BybitBatch {
    let (pool, path, period, delay_ms) = spec;
    let tasks: Vec<_> = coins
        .iter()
        .map(|(coin, &disc_r)| {
            let (client, base, creds) = (auth.0.clone(), auth.1.to_string(), auth.2.clone());
            let (name, prices) = (coin.clone(), spot_map_for(coin, spot));
            async move {
                let q = format!("currency={}", sign::url_encode_param(&name));
                let (c, b) = get_signed(&client, &base, &creds, path, &q).await?;
                let (avail, rate) = if pool == PoolKind::CryptoLoanFlex {
                    let (a, row_r) = parse_loan_flex_inventory(c, &b)?;
                    (a, disc_r.or(row_r))
                } else {
                    (parse_spot_margin_flex_amount(c, &b)?, disc_r)
                };
                let sc = SnapCtx(Exchange::Bybit, pool, &prices, now_ms());
                Ok(sc.build(name, avail, rate.map(|r| (r, period))))
            }
        })
        .collect();
    run_paced_futures(delay_ms, tx, tasks, BybitError::Api).await
}

async fn poll_loan_flex_once(
    auth: BybitAuth<'_>,
    poll_secs: u64,
    s: &mut Sched,
    tx: &mpsc::Sender<CollectorEvent>,
) -> bool {
    let t0 = now_ms();
    if t0 < s.next_ms {
        return true;
    }
    let res = match discover_loanable(auth.0, auth.1).await {
        Ok((spot, d)) => {
            let delay = bybit_5rps_delay_ms(poll_secs, d.flex_coins.len());
            let spec = (
                PoolKind::CryptoLoanFlex,
                EP_LOAN_FLEX,
                RatePeriod::Annual,
                delay,
            );
            fetch_signed_flex(auth, &spot, tx, spec, &d.flex_coins).await
        }
        Err(err) => Err(err),
    };
    emit_bybit(
        tx,
        PoolKind::CryptoLoanFlex,
        s,
        (t0, poll_secs * 1_000),
        res,
    )
    .await
}

async fn poll_margin_fixed_once(
    auth: BybitAuth<'_>,
    poll_secs: u64,
    s: &mut Sched,
    tx: &mpsc::Sender<CollectorEvent>,
) -> bool {
    let t0 = now_ms();
    if t0 < s.next_ms {
        return true;
    }
    let res = match discover_loanable(auth.0, auth.1).await {
        Ok((spot, d)) => {
            let delay = bybit_5rps_delay_ms(poll_secs, d.fixed_coins.len());
            let spec = (PoolKind::SpotMarginFixed, EP_MARGIN_FIXED_QUOTE, delay);
            fetch_fixed_quotes(
                (auth.0, auth.1, Some(auth.2)),
                &spot,
                tx,
                spec,
                &d.fixed_coins,
            )
            .await
        }
        Err(err) => Err(err),
    };
    emit_bybit(
        tx,
        PoolKind::SpotMarginFixed,
        s,
        (t0, poll_secs * 1_000),
        res,
    )
    .await
}

async fn poll_loan_fixed_once(
    http: (&reqwest::Client, &str),
    iv_ms: u64,
    s: &mut Sched,
    tx: &mpsc::Sender<CollectorEvent>,
) -> bool {
    let t0 = now_ms();
    if t0 < s.next_ms {
        return true;
    }
    let res = match discover_loanable(http.0, http.1).await {
        Ok((spot, d)) => {
            let spec = (PoolKind::CryptoLoanFixed, EP_QUOTE, PUBLIC_QUOTE_DELAY_MS);
            fetch_fixed_quotes((http.0, http.1, None), &spot, tx, spec, &d.fixed_coins).await
        }
        Err(err) => Err(err),
    };
    emit_bybit(tx, PoolKind::CryptoLoanFixed, s, (t0, iv_ms), res).await
}

async fn poll_margin_flex_once(
    auth: BybitAuth<'_>,
    poll_secs: u64,
    s: &mut Sched,
    tx: &mpsc::Sender<CollectorEvent>,
) -> bool {
    let t0 = now_ms();
    if t0 < s.next_ms {
        return true;
    }
    let spot = fetch_spot_map(auth.0, auth.1).await;
    let res = match get_pub(auth.0, auth.1, EP_MARGIN_DATA)
        .await
        .and_then(|(c, b)| parse_spot_margin_data(c, &b))
    {
        Ok(coins) => {
            let delay = spot_margin_flex_delay_ms(poll_secs, coins.len());
            let spec = (
                PoolKind::SpotMarginFlex,
                EP_MARGIN_FLEX,
                RatePeriod::Hourly,
                delay,
            );
            fetch_signed_flex(auth, &spot, tx, spec, &coins).await
        }
        Err(err) => Err(err),
    };
    emit_bybit(
        tx,
        PoolKind::SpotMarginFlex,
        s,
        (t0, poll_secs * 1_000),
        res,
    )
    .await
}

async fn run_bybit_with_base(
    client: reqwest::Client,
    base: &str,
    creds: ApiKeyCreds,
    poll_interval_secs: u64,
    tx: mpsc::Sender<CollectorEvent>,
) {
    let poll_secs = poll_interval_secs.max(1);
    let iv_ms = poll_secs.saturating_mul(1_000);
    if !creds.is_configured() {
        emit_unconfigured(&tx, Exchange::Bybit, &UNCONF_POOLS).await;
        let mut s = Sched::default();
        while !tx.is_closed() && poll_loan_fixed_once((&client, base), iv_ms, &mut s, &tx).await {
            sleep_until(s.next_ms).await;
        }
        return;
    }

    let auth = (&client, base, &creds);
    let loan_flex_lane = async {
        let mut s = Sched::default();
        while !tx.is_closed() && poll_loan_flex_once(auth, poll_secs, &mut s, &tx).await {
            sleep_until(s.next_ms).await;
        }
    };
    let margin_fixed_lane = async {
        let mut s = Sched::default();
        while !tx.is_closed() && poll_margin_fixed_once(auth, poll_secs, &mut s, &tx).await {
            sleep_until(s.next_ms).await;
        }
    };
    let loan_fixed_lane = async {
        let mut s = Sched::default();
        while !tx.is_closed() && poll_loan_fixed_once((&client, base), iv_ms, &mut s, &tx).await {
            sleep_until(s.next_ms).await;
        }
    };
    let margin_flex_lane = async {
        let mut s = Sched::default();
        while !tx.is_closed() && poll_margin_flex_once(auth, poll_secs, &mut s, &tx).await {
            sleep_until(s.next_ms).await;
        }
    };
    tokio::join!(
        loan_flex_lane,
        margin_fixed_lane,
        loan_fixed_lane,
        margin_flex_lane
    );
}

pub async fn run_bybit_collector(
    client: reqwest::Client,
    creds: ApiKeyCreds,
    poll_interval_secs: u64,
    tx: mpsc::Sender<CollectorEvent>,
) {
    run_bybit_with_base(client, BYBIT_BASE, creds, poll_interval_secs, tx).await;
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::time::Duration;

    use axum::{Router, extract::Query, http::HeaderMap, routing::get};

    use super::*;

    fn assert_valid_bybit_headers(headers: &HeaderMap, query: &str) {
        let key = headers.get("X-BAPI-API-KEY").unwrap().to_str().unwrap();
        let ts = headers.get("X-BAPI-TIMESTAMP").unwrap().to_str().unwrap();
        let rw = headers.get("X-BAPI-RECV-WINDOW").unwrap().to_str().unwrap();
        let sig = headers.get("X-BAPI-SIGN").unwrap().to_str().unwrap();
        assert_eq!(key, "k");
        assert_eq!(rw, "10000");
        let expected = sign::hmac_sha256_hex("s", &format!("{ts}{key}{rw}{query}")).unwrap();
        assert_eq!(sig, expected);
    }

    fn mock_signed_routes(app: Router) -> Router {
        app.route(
            EP_MARGIN_FLEX,
            get(|headers: HeaderMap, Query(q): Query<HashMap<String, String>>| async move {
                let Some(currency) = q.get("currency").map(String::as_str) else {
                    return r#"{"retCode":182001,"retMsg":"param currency or coin is required"}"#;
                };
                assert_valid_bybit_headers(&headers, &format!("currency={currency}"));
                if currency == "BTC" {
                    r#"{"retCode":0,"retMsg":"OK","result":{"availableInventory":"5"}}"#
                } else {
                    r#"{"retCode":10006,"retMsg":"Too many visits!"}"#
                }
            }),
        )
        .route(
            EP_LOAN_FLEX,
            get(|headers: HeaderMap, Query(q): Query<HashMap<String, String>>| async move {
                let Some(currency) = q.get("currency").map(String::as_str) else {
                    return r#"{"retCode":10001,"retMsg":"Request parameter error"}"#;
                };
                assert_valid_bybit_headers(&headers, &format!("currency={currency}"));
                r#"{"retCode":0,"retMsg":"OK","result":{"currency":"ETH","availableInventory":"80"}}"#
            }),
        )
        .route(
            EP_MARGIN_FIXED_QUOTE,
            get(|headers: HeaderMap, Query(q): Query<HashMap<String, String>>| async move {
                let Some(coin) = q.get("orderCurrency").map(String::as_str) else {
                    return r#"{"retCode":34022008,"retMsg":"Invalid request parameters."}"#;
                };
                assert_valid_bybit_headers(
                    &headers,
                    &format!("orderCurrency={coin}&orderBy=apy&limit=100"),
                );
                if coin == "ETH" {
                    r#"{"retCode":0,"retMsg":"success","result":{"list":[{"orderCurrency":"ETH","term":14,"qty":"50","annualRate":"0.04"}]}}"#
                } else {
                    r#"{"retCode":0,"retMsg":"success","result":{"list":[]}}"#
                }
            }),
        )
    }

    async fn spawn_mock_bybit() -> String {
        let pub_routes = Router::new()
            .route(
                "/v5/market/tickers",
                get(|| async {
                    r#"{"retCode":0,"retMsg":"OK","result":{"list":[{"symbol":"ETHUSDT","lastPrice":"3000"}]}}"#
                }),
            )
            .route(
                EP_LOANABLE,
                get(|| async {
                    r#"{"retCode":0,"retMsg":"OK","result":{"list":[
                        {"currency":"ETH","flexibleBorrowable":true,"fixedBorrowable":true,"flexibleAnnualizedInterestRate":"0.05"},
                        {"currency":"SOL","flexibleBorrowable":false,"fixedBorrowable":true,"flexibleAnnualizedInterestRate":""}
                    ]}}"#
                }),
            )
            .route(
                EP_QUOTE,
                get(|Query(q): Query<HashMap<String, String>>| async move {
                    if q.get("orderCurrency").map(String::as_str) == Some("ETH") {
                        r#"{"retCode":0,"retMsg":"OK","result":{"list":[{"qty":"10","annualRate":"0.045"}]}}"#
                    } else {
                        r#"{"retCode":0,"retMsg":"OK","result":{"list":[]}}"#
                    }
                }),
            )
            .route(
                EP_MARGIN_DATA,
                get(|| async {
                    r#"{"retCode":0,"retMsg":"OK","result":{"vipCoinList":[{"list":[
                        {"currency":"ETH","borrowable":true,"hourlyBorrowRate":"0.00001"},
                        {"currency":"BTC","borrowable":true,"hourlyBorrowRate":"0.00001"}
                    ]}]}}"#
                }),
            );
        let app = mock_signed_routes(pub_routes);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        format!("http://{addr}")
    }

    #[tokio::test]
    async fn unconfigured_cycle_emits_three_unconfigured_and_keyless_fixed_pool() {
        let base_url = spawn_mock_bybit().await;
        let client = sign::build_http_client(5, None).unwrap();
        let creds = ApiKeyCreds::default();
        let (tx, mut rx) = mpsc::channel(8);

        let handle = tokio::spawn(async move {
            run_bybit_with_base(client, &base_url, creds, 60, tx).await;
        });

        let mut unconf = Vec::new();
        let mut fixed_snaps = Vec::new();
        for _ in 0..4 {
            match tokio::time::timeout(Duration::from_secs(5), rx.recv())
                .await
                .unwrap()
                .unwrap()
            {
                CollectorEvent::PoolUnconfigured { pool, .. } => unconf.push(pool),
                CollectorEvent::PoolBatch {
                    pool, snapshots, ..
                } => {
                    assert_eq!(pool, PoolKind::CryptoLoanFixed);
                    fixed_snaps = snapshots;
                }
                other => panic!("unexpected event: {other:?}"),
            }
        }
        handle.abort();
        assert_eq!(unconf, UNCONF_POOLS);
        assert_eq!(fixed_snaps.len(), 2);
        assert_eq!(fixed_snaps[0].asset, "ETH");
        assert_eq!(fixed_snaps[0].available, 10.0);
        assert_eq!(fixed_snaps[0].apr, Some(0.045));
        assert_eq!(fixed_snaps[1].asset, "SOL");
        assert_eq!(fixed_snaps[1].available, 0.0);
        assert_eq!(fixed_snaps[1].apr, None);
    }

    #[tokio::test]
    async fn configured_cycle_queries_per_coin_endpoints_and_aborts_spot_flex_on_10006() {
        let base_url = spawn_mock_bybit().await;
        let client = sign::build_http_client(5, None).unwrap();
        let creds = ApiKeyCreds {
            api_key: "k".to_string(),
            api_secret: "s".to_string(),
        };
        let mut s_loan_flex = Sched::default();
        let mut s_margin_fixed = Sched::default();
        let mut s_loan_fixed = Sched::default();
        let mut s_margin_flex = Sched::default();
        let (tx, mut rx) = mpsc::channel(8);
        let auth = (&client, base_url.as_str(), &creds);

        assert!(poll_loan_flex_once(auth, 1, &mut s_loan_flex, &tx).await);
        assert!(poll_margin_fixed_once(auth, 1, &mut s_margin_fixed, &tx).await);
        assert!(
            poll_loan_fixed_once((&client, base_url.as_str()), 1_000, &mut s_loan_fixed, &tx).await
        );
        assert!(poll_margin_flex_once(auth, 1, &mut s_margin_flex, &tx).await);
        drop(tx);

        let mut batches = Vec::new();
        let mut errors = Vec::new();
        while let Some(ev) = rx.recv().await {
            match ev {
                CollectorEvent::PoolBatch {
                    pool, snapshots, ..
                } => batches.push((pool, snapshots)),
                CollectorEvent::PoolError { pool, message, .. } => errors.push((pool, message)),
                other => panic!("unexpected event: {other:?}"),
            }
        }
        let batch_pools: Vec<PoolKind> = batches.iter().map(|(p, _)| *p).collect();
        assert_eq!(
            batch_pools,
            vec![
                PoolKind::CryptoLoanFlex,
                PoolKind::SpotMarginFixed,
                PoolKind::CryptoLoanFixed,
            ]
        );
        assert_eq!(batches[0].1[0].available, 80.0);
        assert_eq!(batches[0].1[0].apr, Some(0.05));
        assert_eq!(batches[1].1[0].available, 50.0);
        assert_eq!(batches[1].1[0].apr, Some(0.04));
        assert_eq!(errors.len(), 1);
        assert_eq!(errors[0].0, PoolKind::SpotMarginFlex);
        assert!(errors[0].1.contains("10006"));
        assert_eq!(s_margin_flex.fails, 1);
        assert_eq!(s_loan_flex.fails, 0);
    }

    async fn spawn_slow_flex_mock_bybit() -> String {
        let app = Router::new()
            .route(
                "/v5/market/tickers",
                get(|| async { r#"{"retCode":0,"retMsg":"OK","result":{"list":[{"symbol":"ETHUSDT","lastPrice":"3000"}]}}"# }),
            )
            .route(
                EP_LOANABLE,
                get(|| async {
                    r#"{"retCode":0,"retMsg":"OK","result":{"list":[
                        {"currency":"ETH","flexibleBorrowable":true,"fixedBorrowable":true,"flexibleAnnualizedInterestRate":"0.05"}
                    ]}}"#
                }),
            )
            .route(
                EP_LOAN_FLEX,
                get(|| async {
                    r#"{"retCode":0,"retMsg":"OK","result":{"currency":"ETH","availableInventory":"80"}}"#
                }),
            )
            .route(
                EP_QUOTE,
                get(|| async {
                    r#"{"retCode":0,"retMsg":"OK","result":{"list":[{"qty":"25","annualRate":"0.04"}]}}"#
                }),
            )
            .route(
                EP_MARGIN_FIXED_QUOTE,
                get(|| async {
                    r#"{"retCode":0,"retMsg":"OK","result":{"list":[{"qty":"50","annualRate":"0.04"}]}}"#
                }),
            )
            .route(
                EP_MARGIN_DATA,
                get(|| async {
                    r#"{"retCode":0,"retMsg":"OK","result":{"vipCoinList":[{"list":[
                        {"currency":"C1","borrowable":true,"hourlyBorrowRate":"0.00001"},
                        {"currency":"C2","borrowable":true,"hourlyBorrowRate":"0.00001"},
                        {"currency":"C3","borrowable":true,"hourlyBorrowRate":"0.00001"},
                        {"currency":"C4","borrowable":true,"hourlyBorrowRate":"0.00001"},
                        {"currency":"C5","borrowable":true,"hourlyBorrowRate":"0.00001"},
                        {"currency":"C6","borrowable":true,"hourlyBorrowRate":"0.00001"},
                        {"currency":"C7","borrowable":true,"hourlyBorrowRate":"0.00001"},
                        {"currency":"C8","borrowable":true,"hourlyBorrowRate":"0.00001"}
                    ]}]}}"#
                }),
            )
            .route(
                EP_MARGIN_FLEX,
                get(|| async {
                    tokio::time::sleep(Duration::from_millis(180)).await;
                    r#"{"retCode":0,"retMsg":"OK","result":{"availableInventory":"5"}}"#
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        format!("http://{addr}")
    }

    #[tokio::test]
    async fn slow_spot_margin_flex_overlaps_rtt_never_blocks_fast_pools_and_never_skips_cycle() {
        let base_url = spawn_slow_flex_mock_bybit().await;
        let client = sign::build_http_client(5, None).unwrap();
        let creds = ApiKeyCreds {
            api_key: "k".to_string(),
            api_secret: "s".to_string(),
        };
        let (tx, mut rx) = mpsc::channel(64);
        let start = tokio::time::Instant::now();

        let handle = tokio::spawn(async move {
            run_bybit_with_base(client, &base_url, creds, 1, tx).await;
        });

        let mut loan_flex_times = Vec::new();
        let mut margin_flex_times = Vec::new();
        while margin_flex_times.len() < 2 {
            let ev = tokio::time::timeout(Duration::from_secs(6), rx.recv())
                .await
                .expect("timed out waiting for 2nd SpotMarginFlex cycle")
                .unwrap();
            let elapsed_ms = start.elapsed().as_millis();
            if let CollectorEvent::PoolBatch {
                pool, snapshots, ..
            } = ev
            {
                if pool == PoolKind::CryptoLoanFlex {
                    loan_flex_times.push(elapsed_ms);
                } else if pool == PoolKind::SpotMarginFlex {
                    assert_eq!(snapshots.len(), 8);
                    margin_flex_times.push(elapsed_ms);
                }
            }
        }
        handle.abort();

        let first_flex_ms = margin_flex_times[0];
        assert!(
            first_flex_ms < 1_900,
            "expected overlapped RTT < 1900ms, got {first_flex_ms}ms"
        );
        assert!(
            loan_flex_times.len() >= 3,
            "expected >= 3 fast refreshes without blocking, got {loan_flex_times:?}"
        );
        let gap_ms = margin_flex_times[1] - first_flex_ms;
        assert!(
            gap_ms < 2_900,
            "expected 2nd SpotMarginFlex scan without skipped cycle, gap={gap_ms}ms"
        );
    }
}
