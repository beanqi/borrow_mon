use std::collections::HashSet;
use std::time::Duration;

use serde_json::{Map, Value};
use tokio::sync::mpsc;

use crate::collectors::bybit_parse::{
    PriceMap, SnapCtx, collect_usdt_prices, first_str, opt_num, req_num,
};
use crate::collectors::{Sched, emit_pool, now_ms, sleep_until};
use crate::types::{CollectorEvent, Exchange, PoolKind, PoolSnapshot, RatePeriod};

const BITGET_BASE_URL: &str = "https://api.bitget.com";
const EP_TICKERS: &str = "/api/v2/spot/market/tickers";
const EP_INSTRUMENTS: &str = "/api/v3/market/instruments?category=SPOT";
const EP_MARGIN_LOANS: &str = "/api/v3/market/margin-loans-all";
const EP_LOAN_COINS: &str = "/api/v3/loan/coins";
const QUOTA_KEYS: &[&str] = &["platformRemaingQuota", "platformRemainingQuota"];
const INTER_POOL_DELAY_MS: u64 = 250;

#[derive(Default)]
struct BitgetState {
    margin: Sched,
    loan_flex: Sched,
    loan_fixed: Sched,
    stocks_cache: Option<HashSet<String>>,
}

pub fn parse_bitget_data(status: u16, raw_json: &str, endpoint: &str) -> Result<Value, String> {
    let snip = || raw_json.trim().chars().take(120).collect::<String>();
    let parsed: Result<Value, _> = serde_json::from_str(raw_json);
    if status == 429 {
        let msg = parsed
            .ok()
            .and_then(|v| v.get("msg")?.as_str().map(String::from))
            .unwrap_or_else(snip);
        return Err(format!("bitget HTTP 429 rate limit ({endpoint}): {msg}"));
    }
    let mut val =
        parsed.map_err(|e| format!("bitget HTTP {status} ({endpoint}) bad JSON ({e})"))?;
    let code = val
        .get("code")
        .and_then(Value::as_str)
        .ok_or_else(|| format!("bitget {endpoint} missing code"))?;
    if code != "00000" {
        let msg = val.get("msg").and_then(Value::as_str).unwrap_or_default();
        return Err(format!("bitget {endpoint} error code {code}: {msg}"));
    }
    if !(200..300).contains(&status) {
        return Err(format!("bitget HTTP {status} ({endpoint}): {}", snip()));
    }
    match val.get_mut("data").map(Value::take) {
        Some(data) if !data.is_null() => Ok(data),
        _ => Err(format!("bitget {endpoint} missing data")),
    }
}

pub fn parse_bitget_tickers(status: u16, raw_json: &str) -> Result<PriceMap, String> {
    let data = parse_bitget_data(status, raw_json, "tickers")?;
    let arr = data.as_array().ok_or("bitget tickers data must be array")?;
    Ok(collect_usdt_prices(arr, "lastPr"))
}

pub fn parse_bitget_stock_coins(status: u16, raw_json: &str) -> Result<HashSet<String>, String> {
    let data = parse_bitget_data(status, raw_json, "instruments")?;
    let arr = data.as_array().ok_or("bitget instruments must be array")?;
    if arr.is_empty() {
        return Err("bitget instruments returned empty list".to_string());
    }
    let mut stocks = HashSet::new();
    for item in arr {
        let obj = item
            .as_object()
            .ok_or("bitget instrument row must be object")?;
        let base = first_str(obj, &["baseCoin"]).ok_or("bitget instrument missing baseCoin")?;
        let st = first_str(obj, &["symbolType"]);
        let it = first_str(obj, &["instrumentType"]);
        if st.is_none() && it.is_none() {
            return Err(format!("bitget instrument {base} missing symbolType"));
        }
        if [st, it]
            .into_iter()
            .flatten()
            .any(|s| s.eq_ignore_ascii_case("stock"))
        {
            stocks.insert(base.to_ascii_uppercase());
        }
    }
    if stocks.is_empty() {
        return Err("bitget instruments matched zero stock symbols".to_string());
    }
    Ok(stocks)
}

fn extract_annual_apr(
    asset: &str,
    obj: &Map<String, Value>,
    ann_key: &str,
    fb: (&str, RatePeriod),
) -> Result<Option<f64>, String> {
    if let Some(r) =
        opt_num(obj.get(ann_key)).map_err(|e| format!("bitget {asset} {ann_key}: {e}"))?
    {
        return RatePeriod::Annual
            .to_apr(r)
            .map(Some)
            .ok_or_else(|| format!("bitget {asset} non-finite {ann_key}"));
    }
    if let Some(raw_fb) =
        opt_num(obj.get(fb.0)).map_err(|e| format!("bitget {asset} {}: {e}", fb.0))?
    {
        return fb
            .1
            .to_apr(raw_fb)
            .map(Some)
            .ok_or_else(|| format!("bitget {asset} non-finite {}", fb.0));
    }
    Ok(None)
}

fn non_empty_val<'a>(obj: &'a Map<String, Value>, keys: &[&str]) -> Option<&'a Value> {
    keys.iter().find_map(|k| {
        obj.get(*k)
            .filter(|v| !v.is_null() && !v.as_str().is_some_and(|s| s.trim().is_empty()))
    })
}

fn finalize_snapshots(
    mut out: Vec<PoolSnapshot>,
    label: &str,
) -> Result<Vec<PoolSnapshot>, String> {
    if out.is_empty() {
        return Err(format!("bitget {label} returned empty catalog"));
    }
    if !out.iter().any(|s| s.apr.is_some()) {
        return Err(format!("bitget {label} missing all APR values"));
    }
    out.sort_by(|a, b| a.asset.cmp(&b.asset));
    Ok(out)
}

pub fn parse_bitget_margin_loans(
    status: u16,
    raw_json: &str,
    stocks: &HashSet<String>,
    spot: &PriceMap,
    now_ms: u64,
) -> Result<Vec<PoolSnapshot>, String> {
    let data = parse_bitget_data(status, raw_json, "margin-loans-all")?;
    let arr = data
        .as_array()
        .ok_or("bitget margin-loans-all data must be array")?;
    let ctx = SnapCtx(Exchange::Bitget, PoolKind::Margin, spot, now_ms);
    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        let obj = item
            .as_object()
            .ok_or("bitget margin-loans-all row must be object")?;
        let asset = first_str(obj, &["coin"])
            .ok_or("bitget margin-loans-all missing coin")?
            .to_ascii_uppercase();
        if stocks.contains(&asset) {
            continue;
        }
        let avail = req_num(non_empty_val(obj, QUOTA_KEYS))
            .map_err(|e| format!("bitget {asset} quota: {e}"))?;
        let apr = extract_annual_apr(
            &asset,
            obj,
            "annualInterest",
            ("dailyInterest", RatePeriod::Daily),
        )?;
        out.push(ctx.build(asset, avail, apr.map(|r| (r, RatePeriod::Annual))));
    }
    finalize_snapshots(out, "margin-loans-all")
}

pub fn parse_bitget_loan_coins(
    status: u16,
    raw_json: &str,
    spot: &PriceMap,
    now_ms: u64,
) -> Result<(Vec<PoolSnapshot>, Vec<PoolSnapshot>), String> {
    let data = parse_bitget_data(status, raw_json, "loan/coins")?;
    let arr = data
        .get("loanInfos")
        .and_then(Value::as_array)
        .ok_or("bitget loan/coins missing loanInfos array")?;
    let flex_ctx = SnapCtx(Exchange::Bitget, PoolKind::CryptoLoanFlex, spot, now_ms);
    let fixed_ctx = SnapCtx(Exchange::Bitget, PoolKind::CryptoLoanFixed, spot, now_ms);
    let (mut flex_out, mut fixed_out) =
        (Vec::with_capacity(arr.len()), Vec::with_capacity(arr.len()));
    for item in arr {
        let obj = item
            .as_object()
            .ok_or("bitget loanInfos row must be object")?;
        let asset = first_str(obj, &["coin"])
            .ok_or("bitget loanInfos missing coin")?
            .to_ascii_uppercase();
        let avail = req_num(non_empty_val(obj, &["maxBorrowLimit"]))
            .map_err(|e| format!("bitget {asset} maxBorrowLimit: {e}"))?;
        let flex_apr = extract_annual_apr(
            &asset,
            obj,
            "rateFlexible",
            ("hourRateFlexible", RatePeriod::Hourly),
        )?;
        let r7 = extract_annual_apr(&asset, obj, "rate7D", ("hourRate7D", RatePeriod::Hourly))?;
        let r30 = extract_annual_apr(&asset, obj, "rate30D", ("hourRate30D", RatePeriod::Hourly))?;
        let fixed_apr = match (r7, r30) {
            (Some(x), Some(y)) => Some(x.min(y)),
            _ => r7.or(r30),
        };
        flex_out.push(flex_ctx.build(
            asset.clone(),
            avail,
            flex_apr.map(|r| (r, RatePeriod::Annual)),
        ));
        fixed_out.push(fixed_ctx.build(asset, avail, fixed_apr.map(|r| (r, RatePeriod::Annual))));
    }
    Ok((
        finalize_snapshots(flex_out, "loan/coins flex")?,
        finalize_snapshots(fixed_out, "loan/coins fixed")?,
    ))
}

async fn get_pub(
    client: &reqwest::Client,
    base_url: &str,
    path: &str,
) -> Result<(u16, String), String> {
    let url = format!("{base_url}{path}");
    let resp = client
        .get(&url)
        .send()
        .await
        .map_err(|e| format!("bitget ({url}): {e}"))?;
    let status = resp.status().as_u16();
    let body = resp
        .text()
        .await
        .map_err(|e| format!("bitget body ({url}): {e}"))?;
    Ok((status, body))
}

async fn resolve_stock_blacklist<'a>(
    client: &reqwest::Client,
    base_url: &str,
    cache: &'a mut Option<HashSet<String>>,
) -> Result<&'a HashSet<String>, String> {
    match get_pub(client, base_url, EP_INSTRUMENTS)
        .await
        .and_then(|(c, b)| parse_bitget_stock_coins(c, &b))
    {
        Ok(fresh) => *cache = Some(fresh),
        Err(err) if cache.is_none() => {
            return Err(format!("cold-start stock filter failed: {err}"));
        }
        Err(_) => {}
    }
    cache
        .as_ref()
        .ok_or_else(|| "missing stock filter cache".to_string())
}

async fn fetch_margin_pool(
    client: &reqwest::Client,
    base_url: &str,
    stocks_cache: &mut Option<HashSet<String>>,
    spot: &PriceMap,
) -> Result<Vec<PoolSnapshot>, String> {
    let stocks = resolve_stock_blacklist(client, base_url, stocks_cache).await?;
    let (status, body) = get_pub(client, base_url, EP_MARGIN_LOANS).await?;
    parse_bitget_margin_loans(status, &body, stocks, spot, now_ms())
}

async fn poll_bitget_round(
    client: &reqwest::Client,
    base_url: &str,
    iv_ms: u64,
    st: &mut BitgetState,
    tx: &mpsc::Sender<CollectorEvent>,
) -> bool {
    let t0 = now_ms();
    let (margin_due, loan_due) = (
        t0 >= st.margin.next_ms,
        t0 >= st.loan_flex.next_ms.min(st.loan_fixed.next_ms),
    );
    if !margin_due && !loan_due {
        return true;
    }
    let prices = get_pub(client, base_url, EP_TICKERS)
        .await
        .and_then(|(c, b)| parse_bitget_tickers(c, &b))
        .unwrap_or_default();

    if margin_due {
        let t_start = now_ms();
        let res = fetch_margin_pool(client, base_url, &mut st.stocks_cache, &prices).await;
        let mk = (Exchange::Bitget, PoolKind::Margin);
        if !emit_pool(tx, mk, &mut st.margin, (t_start, iv_ms), res).await {
            return false;
        }
    }
    if margin_due && loan_due {
        tokio::time::sleep(Duration::from_millis(INTER_POOL_DELAY_MS)).await;
    }
    if loan_due {
        let t_start = now_ms();
        let fetched = get_pub(client, base_url, EP_LOAN_COINS)
            .await
            .and_then(|(c, b)| parse_bitget_loan_coins(c, &b, &prices, now_ms()));
        let (fl_r, fx_r) = match fetched {
            Ok((fl, fx)) => (Ok(fl), Ok(fx)),
            Err(e) => (Err(e.clone()), Err(e)),
        };
        let fl_k = (Exchange::Bitget, PoolKind::CryptoLoanFlex);
        let fx_k = (Exchange::Bitget, PoolKind::CryptoLoanFixed);
        if !emit_pool(tx, fl_k, &mut st.loan_flex, (t_start, iv_ms), fl_r).await
            || !emit_pool(tx, fx_k, &mut st.loan_fixed, (t_start, iv_ms), fx_r).await
        {
            return false;
        }
    }
    true
}

pub async fn run_bitget_collector(
    client: reqwest::Client,
    poll_interval_secs: u64,
    tx: mpsc::Sender<CollectorEvent>,
) {
    let iv_ms = poll_interval_secs.max(1).saturating_mul(1_000);
    let mut st = BitgetState::default();
    while !tx.is_closed() && poll_bitget_round(&client, BITGET_BASE_URL, iv_ms, &mut st, &tx).await
    {
        let next_loan = st.loan_flex.next_ms.min(st.loan_fixed.next_ms);
        sleep_until(st.margin.next_ms.min(next_loan)).await;
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use axum::Router;
    use axum::http::StatusCode;
    use axum::routing::get;

    use super::*;
    use crate::sign;
    use crate::types::QuotaBound;

    #[test]
    fn parses_tickers_and_stock_instrument_blacklist() {
        let tickers_json = r#"{
            "code":"00000","msg":"success","requestTime":1798721174635,
            "data":[
                {"symbol":"BTCUSDT","lastPr":"95000.5"},
                {"symbol":"ZKUSDT","lastPr":"0.12"},
                {"symbol":"PAXGUSDT","lastPr":"2700.0"},
                {"symbol":"DEADUSDT","lastPr":"0"},
                {"symbol":"ETHBTC","lastPr":"0.035"}
            ]
        }"#;
        let spot = parse_bitget_tickers(200, tickers_json).unwrap();
        assert_eq!(spot.len(), 3);
        assert_eq!(spot["BTC"], 95_000.5);
        assert_eq!(spot["PAXG"], 2_700.0);

        let inst_json = r#"{
            "code":"00000","msg":"success",
            "data":[
                {"symbol":"BTCUSDT","baseCoin":"BTC","quoteCoin":"USDT","symbolType":"crypto","instrumentType":"crypto"},
                {"symbol":"PAXGUSDT","baseCoin":"PAXG","quoteCoin":"USDT","symbolType":"metal","instrumentType":"metal"},
                {"symbol":"RBITOUSDT","baseCoin":"rBITO","quoteCoin":"USDT","symbolType":"stock","instrumentType":"stock"},
                {"symbol":"RQQQUSDT","baseCoin":"rQQQ","quoteCoin":"USDT","symbolType":"stock","instrumentType":"etf"}
            ]
        }"#;
        let stocks = parse_bitget_stock_coins(200, inst_json).unwrap();
        assert_eq!(
            stocks,
            HashSet::from(["RBITO".to_string(), "RQQQ".to_string()])
        );
    }

    #[test]
    fn parses_margin_loans_excluding_stocks_and_keeping_zero_limit_cryptos() {
        let spot = HashMap::from([("BTC".to_string(), 95_000.5)]);
        let stocks = HashSet::from(["RBITO".to_string(), "RQQQ".to_string()]);
        let margin_json = r#"{
            "code":"00000","msg":"success","requestTime":1798721149903,
            "data":[
                {"coin":"rBITO","dailyInterest":"0.001","annualInterest":"0.365","limit":"0","platformRemaingQuota":"0"},
                {"coin":"rQQQ","dailyInterest":"0.001","annualInterest":"0.365","limit":"0","platformRemaingQuota":"0"},
                {"coin":"BTC","dailyInterest":"0.00001152","annualInterest":"0.0042048","limit":"1500","platformRemaingQuota":"468.25"},
                {"coin":"ZK","dailyInterest":"0.0001","annualInterest":"0.0365","limit":"18000000","platformRemaingQuota":"0"},
                {"coin":"STETH","dailyInterest":"0.00002","annualInterest":"0.0073","limit":"0","platformRemaingQuota":"","platformRemainingQuota":"0"},
                {"coin":"Cash+","dailyInterest":"0.0001","annualInterest":"","limit":"0","platformRemaingQuota":"0"}
            ]
        }"#;
        let snaps =
            parse_bitget_margin_loans(200, margin_json, &stocks, &spot, 1_700_000_000_000).unwrap();
        assert_eq!(snaps.len(), 4);
        assert_eq!(
            (snaps[0].asset.as_str(), snaps[0].available, snaps[0].apr),
            ("BTC", 468.25, Some(0.0042048))
        );
        assert_eq!(snaps[0].quota_bound, QuotaBound::Exact);
        assert_eq!(snaps[0].usdt_value, Some(468.25 * 95_000.5));
        assert_eq!(snaps[0].raw_rate_period, Some(RatePeriod::Annual));

        assert_eq!(snaps[1].asset, "CASH+");
        assert!((snaps[1].apr.unwrap() - 0.0365).abs() < 1e-12);
        assert_eq!(
            (snaps[2].asset.as_str(), snaps[2].available),
            ("STETH", 0.0)
        );
        assert_eq!((snaps[3].asset.as_str(), snaps[3].available), ("ZK", 0.0));
    }

    #[test]
    fn parses_crypto_loan_flex_and_fixed_min_7d_30d_in_annual_period() {
        let spot = HashMap::from([("ETH".to_string(), 2_000.0)]);
        let loan_json = r#"{
            "code":"00000","msg":"success",
            "data":{
                "loanInfos":[
                    {
                        "coin":"USDT",
                        "hourRateFlexible":"0.00000411","rateFlexible":"0.036",
                        "hourRate7D":"0.0000048","rate7D":"0.042",
                        "hourRate30D":"0.00000491","rate30D":"0.043",
                        "maxBorrowAmount":"20000000","maxBorrowLimit":"20000000"
                    },
                    {
                        "coin":"ETH",
                        "hourRateFlexible":"0.00000127","rateFlexible":"0.0111",
                        "hourRate7D":"0.0000015","rate7D":"0.0131",
                        "hourRate30D":"0.0000014","rate30D":"0.0122",
                        "maxBorrowAmount":"4000000","maxBorrowLimit":"2000"
                    }
                ]
            }
        }"#;
        let (flex, fixed) = parse_bitget_loan_coins(200, loan_json, &spot, 999).unwrap();
        assert_eq!(flex.len(), 2);
        assert_eq!(fixed.len(), 2);

        assert_eq!(flex[0].asset, "ETH");
        assert_eq!(flex[0].pool, PoolKind::CryptoLoanFlex);
        assert_eq!(flex[0].available, 2_000.0);
        assert_eq!(flex[0].usdt_value, Some(4_000_000.0));
        assert_eq!(flex[0].apr, Some(0.0111));
        assert_eq!(flex[0].raw_rate_period, Some(RatePeriod::Annual));

        assert_eq!(fixed[0].asset, "ETH");
        assert_eq!(fixed[0].pool, PoolKind::CryptoLoanFixed);
        assert_eq!(fixed[0].apr, Some(0.0122));
        assert_eq!(fixed[1].asset, "USDT");
        assert_eq!(fixed[1].apr, Some(0.042));
        assert_eq!(fixed[1].usdt_value, Some(20_000_000.0));
    }

    #[test]
    fn rejects_error_codes_rate_limits_and_schema_drift() {
        let err_env = r#"{"code":"40014","msg":"Too Many Requests","data":null}"#;
        assert!(
            parse_bitget_data(200, err_env, "test")
                .unwrap_err()
                .contains("40014")
        );
        assert!(
            parse_bitget_data(429, "rate limited", "test")
                .unwrap_err()
                .contains("429")
        );
        for bad_inst in [
            r#"{"code":"00000","data":[]}"#,
            r#"{"code":"00000","data":[{"baseCoin":"BTC","symbolType":"crypto"}]}"#,
            r#"{"code":"00000","data":[{"baseCoin":"rSPY"}]}"#,
        ] {
            assert!(parse_bitget_stock_coins(200, bad_inst).is_err());
        }
        for bad_margin in [
            r#"{"code":"00000","data":[]}"#,
            r#"{"code":"00000","data":[{"coin":"BTC","platformRemaingQuota":"10"}]}"#,
        ] {
            assert!(
                parse_bitget_margin_loans(200, bad_margin, &HashSet::new(), &HashMap::new(), 1)
                    .is_err()
            );
        }
        for bad_loan in [
            r#"{"code":"00000","data":{"loanInfos":[]}}"#,
            r#"{"code":"00000","data":{"loanInfos":[{"coin":"BTC","maxBorrowLimit":"10"}]}}"#,
        ] {
            assert!(parse_bitget_loan_coins(200, bad_loan, &HashMap::new(), 1).is_err());
        }
        let only_stocks = r#"{"code":"00000","data":[{"coin":"rBITO","annualInterest":"0.1","platformRemaingQuota":"0"}]}"#;
        let stock_set = HashSet::from(["RBITO".to_string()]);
        assert!(
            parse_bitget_margin_loans(200, only_stocks, &stock_set, &HashMap::new(), 1).is_err()
        );
    }

    #[test]
    fn rejects_dirty_quotas_and_rates() {
        for bad in ["", "-0.01", "NaN", "inf", "-inf", "corrupt"] {
            let m = format!(
                r#"{{"code":"00000","data":[{{"coin":"BTC","annualInterest":"0.01","platformRemaingQuota":"{bad}"}}]}}"#
            );
            assert!(
                parse_bitget_margin_loans(200, &m, &HashSet::new(), &HashMap::new(), 1).is_err()
            );
            let l = format!(
                r#"{{"code":"00000","data":{{"loanInfos":[{{"coin":"BTC","rateFlexible":"0.01","rate7D":"0.02","maxBorrowLimit":"{bad}"}}]}}}}"#
            );
            assert!(parse_bitget_loan_coins(200, &l, &HashMap::new(), 1).is_err());
        }

        for bad_rate in ["-0.001", "NaN", "inf"] {
            let m = format!(
                r#"{{"code":"00000","data":[{{"coin":"BTC","annualInterest":"{bad_rate}","platformRemaingQuota":"10"}}]}}"#
            );
            assert!(
                parse_bitget_margin_loans(200, &m, &HashSet::new(), &HashMap::new(), 1).is_err()
            );
            let l = format!(
                r#"{{"code":"00000","data":{{"loanInfos":[{{"coin":"BTC","rateFlexible":"{bad_rate}","rate7D":"0.02","maxBorrowLimit":"10"}}]}}}}"#
            );
            assert!(parse_bitget_loan_coins(200, &l, &HashMap::new(), 1).is_err());
        }
    }

    async fn spawn_bitget_mock(
        fail_inst: Arc<AtomicBool>,
        fail_loan: Arc<AtomicBool>,
        margin_hits: Arc<AtomicUsize>,
        loan_hits: Arc<AtomicUsize>,
    ) -> String {
        let app = Router::new()
            .route(
                "/api/v2/spot/market/tickers",
                get(|| async {
                    r#"{"code":"00000","data":[{"symbol":"BTCUSDT","lastPr":"90000"}]}"#
                }),
            )
            .route(
                "/api/v3/market/instruments",
                get(move || {
                    let fi = fail_inst.clone();
                    async move {
                        if fi.load(Ordering::Relaxed) {
                            (StatusCode::INTERNAL_SERVER_ERROR, "inst down")
                        } else {
                            (
                                StatusCode::OK,
                                r#"{"code":"00000","data":[
                                    {"baseCoin":"BTC","symbolType":"crypto"},
                                    {"baseCoin":"rSPY","symbolType":"stock"}
                                ]}"#,
                            )
                        }
                    }
                }),
            )
            .route(
                EP_MARGIN_LOANS,
                get(move || {
                    let mh = margin_hits.clone();
                    async move {
                        mh.fetch_add(1, Ordering::Relaxed);
                        r#"{"code":"00000","data":[
                            {"coin":"rSPY","annualInterest":"0.365","platformRemaingQuota":"0"},
                            {"coin":"BTC","annualInterest":"0.0042","platformRemaingQuota":"120"}
                        ]}"#
                    }
                }),
            )
            .route(
                EP_LOAN_COINS,
                get(move || {
                    let fl = fail_loan.clone();
                    let lh = loan_hits.clone();
                    async move {
                        lh.fetch_add(1, Ordering::Relaxed);
                        if fl.load(Ordering::Relaxed) {
                            (StatusCode::TOO_MANY_REQUESTS, "rate limit")
                        } else {
                            (
                                StatusCode::OK,
                                r#"{"code":"00000","data":{"loanInfos":[
                                    {"coin":"BTC","rateFlexible":"0.005","rate7D":"0.006","rate30D":"0.007","maxBorrowLimit":"80"}
                                ]}}"#,
                            )
                        }
                    }
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        base_url
    }

    #[tokio::test]
    async fn cold_start_stock_fail_blocks_pollution_then_caches_and_isolates_loan_429() {
        let fail_inst = Arc::new(AtomicBool::new(true));
        let fail_loan = Arc::new(AtomicBool::new(true));
        let margin_hits = Arc::new(AtomicUsize::new(0));
        let loan_hits = Arc::new(AtomicUsize::new(0));
        let base = spawn_bitget_mock(
            fail_inst.clone(),
            fail_loan.clone(),
            margin_hits.clone(),
            loan_hits.clone(),
        )
        .await;

        let client = sign::build_http_client(5, None).unwrap();
        let mut st = BitgetState::default();
        let (tx, mut rx) = mpsc::channel(16);

        // Round 1: cold-start instruments failure -> Margin emits PoolError without hitting margin-loans-all;
        // loan 429 -> both CryptoLoanFlex & CryptoLoanFixed emit PoolError from a single loan/coins hit.
        assert!(poll_bitget_round(&client, &base, 60_000, &mut st, &tx).await);
        assert_eq!(margin_hits.load(Ordering::Relaxed), 0);
        assert_eq!(loan_hits.load(Ordering::Relaxed), 1);
        for expected in [
            PoolKind::Margin,
            PoolKind::CryptoLoanFlex,
            PoolKind::CryptoLoanFixed,
        ] {
            match rx.recv().await.unwrap() {
                CollectorEvent::PoolError { pool, .. } => assert_eq!(pool, expected),
                other => panic!("expected PoolError for {expected:?}, got {other:?}"),
            }
        }

        // Round 2: instruments recovers, loan still 429 -> Margin succeeds (rSPY filtered), loans back off.
        fail_inst.store(false, Ordering::Relaxed);
        st.margin.next_ms = 0;
        st.loan_flex.next_ms = u64::MAX;
        st.loan_fixed.next_ms = u64::MAX;
        assert!(poll_bitget_round(&client, &base, 60_000, &mut st, &tx).await);
        assert_eq!(margin_hits.load(Ordering::Relaxed), 1);
        assert_eq!(loan_hits.load(Ordering::Relaxed), 1);
        match rx.recv().await.unwrap() {
            CollectorEvent::PoolBatch {
                pool: PoolKind::Margin,
                snapshots,
                ..
            } => {
                assert_eq!(snapshots.len(), 1);
                assert_eq!(snapshots[0].asset, "BTC");
                assert_eq!(snapshots[0].usdt_value, Some(10_800_000.0));
            }
            other => panic!("unexpected event: {other:?}"),
        }

        // Round 3: instruments fails again AFTER cache populated, loan recovers -> both Margin & Loans succeed!
        fail_inst.store(true, Ordering::Relaxed);
        fail_loan.store(false, Ordering::Relaxed);
        st.margin.next_ms = 0;
        st.loan_flex.next_ms = 0;
        st.loan_fixed.next_ms = 0;
        assert!(poll_bitget_round(&client, &base, 60_000, &mut st, &tx).await);
        for expected in [
            PoolKind::Margin,
            PoolKind::CryptoLoanFlex,
            PoolKind::CryptoLoanFixed,
        ] {
            match rx.recv().await.unwrap() {
                CollectorEvent::PoolBatch {
                    pool, snapshots, ..
                } => {
                    assert_eq!(pool, expected);
                    assert_eq!(snapshots.len(), 1);
                    assert_eq!(snapshots[0].asset, "BTC");
                }
                other => panic!("expected PoolBatch for {expected:?}, got {other:?}"),
            }
        }
    }
}
