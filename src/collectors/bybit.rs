use std::collections::{BTreeMap, HashMap};
use std::time::Duration;

use tokio::sync::mpsc;

use crate::collectors::bybit_parse::{
    BYBIT_RECV_WINDOW, BybitError, PriceMap, SnapCtx, build_bybit_signature,
    parse_borrow_order_quote, parse_crypto_loan_flex_inventory, parse_fixed_inventory_batch,
    parse_loanable_data, parse_spot_margin_data, parse_spot_margin_flex_amount, parse_spot_tickers,
    spot_margin_flex_delay_ms,
};
use crate::collectors::{Sched, emit_pool, now_ms, run_paced_futures};
use crate::config::ApiKeyCreds;
use crate::types::{CollectorEvent, Exchange, PoolKind, PoolSnapshot, RatePeriod};

const BYBIT_BASE: &str = "https://api.bybit.com";
const EP_TICKERS: &str = "/v5/market/tickers?category=spot";
const EP_LOANABLE: &str = "/v5/crypto-loan-common/loanable-data";
const EP_LOAN_FLEX: &str = "/v5/crypto-loan-flexible/available-inventory";
const EP_LOAN_FIXED: &str = "/v5/crypto-loan-fixed/available-inventory";
const EP_MARGIN_DATA: &str = "/v5/spot-margin-trade/data";
const EP_MARGIN_FIXED: &str = "/v5/spot-margin-trade/fixed-available-inventory";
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

fn spot_map_for(coin: &str, spot: &PriceMap) -> PriceMap {
    let key = coin.trim().to_ascii_uppercase();
    spot.get(&key)
        .copied()
        .map(|p| HashMap::from([(key, p)]))
        .unwrap_or_default()
}

async fn fetch_public_quotes(
    http: (&reqwest::Client, &str),
    spot: &PriceMap,
    tx: &mpsc::Sender<CollectorEvent>,
    coins: &[String],
) -> BybitBatch {
    let tasks: Vec<_> = coins
        .iter()
        .map(|coin| {
            let client = http.0.clone();
            let url = format!(
                "{}{EP_QUOTE}?orderCurrency={coin}&orderBy=apy&limit=100",
                http.1
            );
            let (name, prices) = (coin.clone(), spot_map_for(coin, spot));
            async move {
                let (c, b) = send_req(client.get(url), EP_QUOTE).await?;
                parse_borrow_order_quote(c, &b, &name, &prices, now_ms())
            }
        })
        .collect();
    run_paced_futures(PUBLIC_QUOTE_DELAY_MS, tx, tasks, BybitError::Api).await
}

async fn fetch_margin_flex(
    auth: BybitAuth<'_>,
    spot: &PriceMap,
    tx: &mpsc::Sender<CollectorEvent>,
    coins: &BTreeMap<String, Option<f64>>,
    poll_secs: u64,
) -> BybitBatch {
    let delay_ms = spot_margin_flex_delay_ms(poll_secs, coins.len());
    let tasks: Vec<_> = coins
        .iter()
        .map(|(coin, &hourly)| {
            let (client, base, creds) = (auth.0.clone(), auth.1.to_string(), auth.2.clone());
            let (name, prices) = (coin.clone(), spot_map_for(coin, spot));
            async move {
                let q = format!("coin={name}");
                let (c, b) = get_signed(&client, &base, &creds, EP_MARGIN_FLEX, &q).await?;
                let (avail, ts) = (parse_spot_margin_flex_amount(c, &b)?, now_ms());
                let sc = SnapCtx(Exchange::Bybit, PoolKind::SpotMarginFlex, &prices, ts);
                Ok(sc.build(name, avail, hourly.map(|r| (r, RatePeriod::Hourly))))
            }
        })
        .collect();
    run_paced_futures(delay_ms, tx, tasks, BybitError::Api).await
}

async fn poll_fast_bulk_once(
    auth: BybitAuth<'_>,
    iv_ms: u64,
    s: &mut [Sched; 2],
    tx: &mpsc::Sender<CollectorEvent>,
) -> bool {
    if now_ms() < s[0].next_ms && now_ms() < s[1].next_ms {
        return true;
    }
    let spot = fetch_spot_map(auth.0, auth.1).await;
    let t0 = now_ms();
    if t0 >= s[0].next_ms {
        let loan = get_pub(auth.0, auth.1, EP_LOANABLE)
            .await
            .and_then(|(c, b)| parse_loanable_data(c, &b));
        let empty = HashMap::new();
        let rates = loan.as_ref().map_or(&empty, |d| &d.flex_annual_rates);
        let res = get_signed(auth.0, auth.1, auth.2, EP_LOAN_FLEX, "")
            .await
            .and_then(|(c, b)| parse_crypto_loan_flex_inventory(c, &b, rates, &spot, now_ms()));
        if !emit_bybit(tx, PoolKind::CryptoLoanFlex, &mut s[0], (t0, iv_ms), res).await {
            return false;
        }
    }
    let t1 = now_ms();
    if t1 >= s[1].next_ms {
        let res = get_signed(auth.0, auth.1, auth.2, EP_MARGIN_FIXED, "")
            .await
            .and_then(|(c, b)| {
                parse_fixed_inventory_batch(c, &b, PoolKind::SpotMarginFixed, &spot, now_ms())
            });
        if !emit_bybit(tx, PoolKind::SpotMarginFixed, &mut s[1], (t1, iv_ms), res).await {
            return false;
        }
    }
    true
}

async fn poll_loan_fixed_once(
    auth: BybitAuth<'_>,
    iv_ms: u64,
    s: &mut Sched,
    tx: &mpsc::Sender<CollectorEvent>,
) -> bool {
    let t0 = now_ms();
    if t0 < s.next_ms {
        return true;
    }
    let spot = fetch_spot_map(auth.0, auth.1).await;
    let res = if auth.2.is_configured() {
        let sig_res = get_signed(auth.0, auth.1, auth.2, EP_LOAN_FIXED, "")
            .await
            .and_then(|(c, b)| {
                parse_fixed_inventory_batch(c, &b, PoolKind::CryptoLoanFixed, &spot, now_ms())
            });
        match sig_res {
            Ok(snaps) if !snaps.is_empty() => Ok(snaps),
            Err(err) if err.is_rate_limited() => Err(err),
            _ => match get_pub(auth.0, auth.1, EP_LOANABLE)
                .await
                .and_then(|(c, b)| parse_loanable_data(c, &b))
            {
                Ok(disc) => {
                    fetch_public_quotes((auth.0, auth.1), &spot, tx, &disc.fixed_coins).await
                }
                Err(err) => Err(err),
            },
        }
    } else {
        match get_pub(auth.0, auth.1, EP_LOANABLE)
            .await
            .and_then(|(c, b)| parse_loanable_data(c, &b))
        {
            Ok(disc) => fetch_public_quotes((auth.0, auth.1), &spot, tx, &disc.fixed_coins).await,
            Err(err) => Err(err),
        }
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
        Ok(coins) => fetch_margin_flex(auth, &spot, tx, &coins, poll_secs).await,
        Err(err) => Err(err),
    };
    let timing = (t0, poll_secs.saturating_mul(1_000));
    emit_bybit(tx, PoolKind::SpotMarginFlex, s, timing, res).await
}

async fn sleep_until_next(next_ms: u64) {
    tokio::time::sleep(Duration::from_millis(
        next_ms.saturating_sub(now_ms()).max(50),
    ))
    .await;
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
        for pool in UNCONF_POOLS {
            let ev = CollectorEvent::PoolUnconfigured {
                exchange: Exchange::Bybit,
                pool,
            };
            if tx.send(ev).await.is_err() {
                return;
            }
        }
        let mut s = Sched::default();
        while !tx.is_closed()
            && poll_loan_fixed_once((&client, base, &creds), iv_ms, &mut s, &tx).await
        {
            sleep_until_next(s.next_ms).await;
        }
        return;
    }

    let fast_lane = async {
        let mut s = [Sched::default(); 2];
        while !tx.is_closed()
            && poll_fast_bulk_once((&client, base, &creds), iv_ms, &mut s, &tx).await
        {
            sleep_until_next(s[0].next_ms.min(s[1].next_ms)).await;
        }
    };
    let fixed_lane = async {
        let mut s = Sched::default();
        while !tx.is_closed()
            && poll_loan_fixed_once((&client, base, &creds), iv_ms, &mut s, &tx).await
        {
            sleep_until_next(s.next_ms).await;
        }
    };
    let flex_lane = async {
        let mut s = Sched::default();
        while !tx.is_closed()
            && poll_margin_flex_once((&client, base, &creds), poll_secs, &mut s, &tx).await
        {
            sleep_until_next(s.next_ms).await;
        }
    };
    tokio::join!(fast_lane, fixed_lane, flex_lane);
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
    use axum::{Router, extract::Query, http::HeaderMap, routing::get};

    use super::*;
    use crate::sign;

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

    async fn spawn_mock_bybit() -> String {
        let app = Router::new()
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
                "/v5/crypto-loan-fixed/borrow-order-quote",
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
            )
            .route(
                EP_MARGIN_FLEX,
                get(|headers: HeaderMap, Query(q): Query<HashMap<String, String>>| async move {
                    let coin = q.get("coin").map_or("", String::as_str);
                    assert_valid_bybit_headers(&headers, &format!("coin={coin}"));
                    if coin == "BTC" {
                        r#"{"retCode":0,"retMsg":"OK","result":{"flexibleAvailableInventory":"5"}}"#
                    } else {
                        r#"{"retCode":10006,"retMsg":"Too many visits!"}"#
                    }
                }),
            )
            .route(
                EP_LOAN_FLEX,
                get(|headers: HeaderMap| async move {
                    assert_valid_bybit_headers(&headers, "");
                    r#"{"retCode":0,"retMsg":"OK","result":{"list":[{"currency":"ETH","availableInventory":"80"}]}}"#
                }),
            )
            .route(
                EP_LOAN_FIXED,
                get(|headers: HeaderMap| async move {
                    assert_valid_bybit_headers(&headers, "");
                    r#"{"retCode":0,"retMsg":"OK","result":{"list":[]}}"#
                }),
            )
            .route(
                EP_MARGIN_FIXED,
                get(|headers: HeaderMap| async move {
                    assert_valid_bybit_headers(&headers, "");
                    r#"{"retCode":0,"retMsg":"OK","result":{"list":[{"currency":"ETH","availableInventory":"50","annualRate":"0.04"}]}}"#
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
    async fn configured_cycle_falls_back_fixed_and_aborts_spot_flex_on_10006() {
        let base_url = spawn_mock_bybit().await;
        let client = sign::build_http_client(5, None).unwrap();
        let creds = ApiKeyCreds {
            api_key: "k".to_string(),
            api_secret: "s".to_string(),
        };
        let mut s_fast = [Sched::default(); 2];
        let mut s_fixed = Sched::default();
        let mut s_flex = Sched::default();
        let (tx, mut rx) = mpsc::channel(8);
        let auth = (&client, base_url.as_str(), &creds);

        assert!(poll_fast_bulk_once(auth, 1_000, &mut s_fast, &tx).await);
        assert!(poll_loan_fixed_once(auth, 1_000, &mut s_fixed, &tx).await);
        assert!(poll_margin_flex_once(auth, 1, &mut s_flex, &tx).await);
        drop(tx);

        let mut batches = Vec::new();
        let mut errors = Vec::new();
        while let Some(ev) = rx.recv().await {
            match ev {
                CollectorEvent::PoolBatch { pool, .. } => batches.push(pool),
                CollectorEvent::PoolError { pool, message, .. } => errors.push((pool, message)),
                other => panic!("unexpected event: {other:?}"),
            }
        }
        assert_eq!(
            batches,
            vec![
                PoolKind::CryptoLoanFlex,
                PoolKind::SpotMarginFixed,
                PoolKind::CryptoLoanFixed,
            ]
        );
        assert_eq!(errors.len(), 1);
        assert_eq!(errors[0].0, PoolKind::SpotMarginFlex);
        assert!(errors[0].1.contains("10006"));
        assert_eq!(s_flex.fails, 1);
        assert_eq!(s_fast[0].fails, 0);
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
                        {"currency":"ETH","flexibleBorrowable":true,"fixedBorrowable":false,"flexibleAnnualizedInterestRate":"0.05"}
                    ]}}"#
                }),
            )
            .route(
                EP_LOAN_FLEX,
                get(|| async {
                    r#"{"retCode":0,"retMsg":"OK","result":{"list":[{"currency":"ETH","availableInventory":"80"}]}}"#
                }),
            )
            .route(
                EP_LOAN_FIXED,
                get(|| async {
                    r#"{"retCode":0,"retMsg":"OK","result":{"list":[{"currency":"ETH","availableInventory":"25","annualRate":"0.04"}]}}"#
                }),
            )
            .route(
                EP_MARGIN_FIXED,
                get(|| async {
                    r#"{"retCode":0,"retMsg":"OK","result":{"list":[{"currency":"ETH","availableInventory":"50","annualRate":"0.04"}]}}"#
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
                    r#"{"retCode":0,"retMsg":"OK","result":{"flexibleAvailableInventory":"5"}}"#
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
