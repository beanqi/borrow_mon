use std::collections::HashMap;
use std::time::Duration;

use serde::Deserialize;
use tokio::sync::mpsc;

use crate::collectors::{Sched, emit_pool, now_ms};
use crate::config::PassphraseCreds;
use crate::sign;
use crate::types::{
    CollectorEvent, Exchange, PoolKind, PoolSnapshot, QuotaBound, RatePeriod, estimate_usdt_value,
    parse_non_neg_f64, parse_opt_rate,
};

const OKX_BASE_URL: &str = "https://www.okx.com";
const OKX_TICKERS_PATH: &str = "/api/v5/market/tickers?instType=SPOT";
const OKX_POOLS: [(PoolKind, &str); 2] = [
    (
        PoolKind::MarketLoan,
        "/api/v5/account/interest-limits?type=2",
    ),
    (PoolKind::VipLoan, "/api/v5/account/interest-limits?type=1"),
];
const INTER_POOL_DELAY_MS: u64 = 500;

#[derive(Default, Deserialize)]
#[serde(default)]
struct OkxEnvelope {
    code: String,
    msg: Option<String>,
    data: Option<serde_json::Value>,
}
#[derive(Default, Deserialize)]
#[serde(default)]
struct OkxTickerItem {
    #[serde(rename = "instId")]
    inst_id: String,
    last: Option<String>,
}
#[derive(Default, Deserialize)]
#[serde(default)]
struct OkxInterestRecord {
    ccy: String,
    rate: String,
    #[serde(rename = "interestRate")]
    interest_rate: String,
    #[serde(rename = "loanQuota")]
    loan_quota: Option<String>,
    #[serde(rename = "surplusLmt")]
    surplus_lmt: Option<String>,
    #[serde(rename = "usedLmt")]
    used_lmt: Option<String>,
}
#[derive(Deserialize)]
struct OkxDataItem {
    #[serde(default)]
    records: Option<Vec<OkxInterestRecord>>,
    #[serde(flatten)]
    flat: OkxInterestRecord,
}

fn ensure_okx_ok(raw_json: &str, endpoint: &str) -> Result<serde_json::Value, String> {
    let env: OkxEnvelope =
        serde_json::from_str(raw_json).map_err(|e| format!("okx {endpoint} json: {e}"))?;
    if env.code != "0" {
        let msg = env.msg.unwrap_or_default();
        return Err(format!("okx {endpoint} error code {}: {msg}", env.code));
    }
    env.data
        .ok_or_else(|| format!("okx {endpoint} missing data"))
}

pub fn build_okx_headers(
    creds: &PassphraseCreds,
    request_path: &str,
    now_ms: u64,
) -> Result<[(&'static str, String); 4], String> {
    if !creds.is_configured() {
        return Err("okx credentials are not configured".to_string());
    }
    let iso_ts = sign::okx_iso_timestamp(now_ms)?;
    let prehash = format!("{iso_ts}GET{request_path}");
    let sig = sign::hmac_sha256_base64(creds.api_secret.trim(), &prehash)?;
    Ok([
        ("OK-ACCESS-KEY", creds.api_key.trim().to_string()),
        ("OK-ACCESS-SIGN", sig),
        ("OK-ACCESS-TIMESTAMP", iso_ts),
        ("OK-ACCESS-PASSPHRASE", creds.passphrase.trim().to_string()),
    ])
}

pub fn parse_okx_tickers(raw_json: &str) -> Result<HashMap<String, f64>, String> {
    let data_val = ensure_okx_ok(raw_json, "tickers")?;
    let items: Vec<OkxTickerItem> =
        serde_json::from_value(data_val).map_err(|e| format!("okx tickers data: {e}"))?;
    let mut prices = HashMap::new();
    for item in items {
        if let Some(base) = item.inst_id.trim().strip_suffix("-USDT")
            && !base.is_empty()
            && let Some(raw_last) = item.last.as_deref()
            && let Ok(price) = parse_non_neg_f64(raw_last)
            && price > 0.0
        {
            prices.insert(base.to_ascii_uppercase(), price);
        }
    }
    Ok(prices)
}

fn resolve_okx_surplus_quota(rec: &OkxInterestRecord) -> Result<Option<(f64, QuotaBound)>, String> {
    let (Some(raw_quota), Some(raw_surplus)) =
        (rec.loan_quota.as_deref(), rec.surplus_lmt.as_deref())
    else {
        return Err("missing loanQuota or surplusLmt".to_string());
    };
    let (q_trim, s_trim) = (raw_quota.trim(), raw_surplus.trim());
    if q_trim.is_empty() && s_trim.is_empty() {
        return Ok(None);
    }
    if q_trim.is_empty() || s_trim.is_empty() {
        return Err("missing loanQuota or surplusLmt".to_string());
    }
    let loan_quota = parse_non_neg_f64(q_trim).map_err(|e| format!("loanQuota: {e}"))?;
    let available = parse_non_neg_f64(s_trim).map_err(|e| format!("surplusLmt: {e}"))?;
    let used_lmt = match rec.used_lmt.as_deref() {
        Some(u) => parse_opt_rate(u)
            .map_err(|e| format!("usedLmt: {e}"))?
            .unwrap_or(0.0),
        None => 0.0,
    };
    let acct_rem = (loan_quota - used_lmt).max(0.0);
    let tol = (acct_rem * 1e-9).max(1e-9);
    let bound = if acct_rem - available > tol {
        QuotaBound::Exact
    } else {
        QuotaBound::LowerBound
    };
    Ok(Some((available, bound)))
}

fn parse_okx_record(
    rec: &OkxInterestRecord,
    pool: PoolKind,
    prices: &HashMap<String, f64>,
    now_ms: u64,
) -> Result<Option<PoolSnapshot>, String> {
    let asset = rec.ccy.trim().to_ascii_uppercase();
    if asset.is_empty() {
        return Err("okx interest-limits record missing ccy".to_string());
    }
    let Some((available, quota_bound)) =
        resolve_okx_surplus_quota(rec).map_err(|e| format!("okx {asset} {e}"))?
    else {
        return Ok(None);
    };
    let rate_str = if !rec.rate.trim().is_empty() {
        &rec.rate
    } else {
        &rec.interest_rate
    };
    let raw_rate = parse_opt_rate(rate_str).map_err(|e| format!("okx {asset} rate: {e}"))?;
    let apr = match raw_rate {
        Some(r) => Some(
            RatePeriod::Daily
                .to_apr(r)
                .ok_or_else(|| format!("okx {asset} non-finite apr"))?,
        ),
        None => None,
    };
    let (usdt_price, usdt_value) = estimate_usdt_value(&asset, available, prices);
    Ok(Some(PoolSnapshot {
        exchange: Exchange::Okx,
        pool,
        asset,
        available,
        quota_bound,
        usdt_price,
        usdt_value,
        apr,
        raw_rate,
        raw_rate_period: raw_rate.map(|_| RatePeriod::Daily),
        source_ts_ms: now_ms,
    }))
}

pub fn parse_okx_interest_limits(
    raw_json: &str,
    pool: PoolKind,
    prices: &HashMap<String, f64>,
    now_ms: u64,
) -> Result<Vec<PoolSnapshot>, String> {
    let data_val = ensure_okx_ok(raw_json, "interest-limits")?;
    let items: Vec<OkxDataItem> =
        serde_json::from_value(data_val).map_err(|e| format!("okx interest-limits data: {e}"))?;
    if items.is_empty() {
        return Err("okx interest-limits returned empty data".to_string());
    }
    let all_explicit_empty = items
        .iter()
        .all(|it| it.records.as_ref().is_some_and(Vec::is_empty));
    let mut snapshots = Vec::new();
    for item in items {
        let slice = item
            .records
            .as_deref()
            .unwrap_or(std::slice::from_ref(&item.flat));
        for rec in slice {
            if let Some(snap) = parse_okx_record(rec, pool, prices, now_ms)? {
                snapshots.push(snap);
            }
        }
    }
    if snapshots.is_empty() && !(pool == PoolKind::VipLoan && all_explicit_empty) {
        return Err("okx interest-limits returned empty coin catalog".to_string());
    }
    Ok(snapshots)
}

async fn get_text(
    client: &reqwest::Client,
    url: &str,
    headers: Option<&[(&str, String)]>,
) -> Result<String, String> {
    let mut req = client.get(url);
    for (k, v) in headers.unwrap_or(&[]) {
        req = req.header(*k, v);
    }
    let resp = req.send().await.map_err(|e| format!("okx ({url}): {e}"))?;
    let status = resp.status();
    let body = resp
        .text()
        .await
        .map_err(|e| format!("okx body ({url}): {e}"))?;
    if !status.is_success() {
        let snippet: String = body.trim().chars().take(160).collect();
        return Err(format!("okx HTTP {} ({url}): {snippet}", status.as_u16()));
    }
    Ok(body)
}

async fn fetch_okx_pool(
    client: &reqwest::Client,
    creds: &PassphraseCreds,
    base_url: &str,
    target: (PoolKind, &str),
    prices: &HashMap<String, f64>,
) -> Result<Vec<PoolSnapshot>, String> {
    let (pool, request_path) = target;
    let ts_ms = now_ms();
    let hdrs = build_okx_headers(creds, request_path, ts_ms)?;
    let body = get_text(client, &format!("{base_url}{request_path}"), Some(&hdrs)).await?;
    parse_okx_interest_limits(&body, pool, prices, ts_ms)
}

async fn emit_okx_pool(
    tx: &mpsc::Sender<CollectorEvent>,
    pool: PoolKind,
    s: &mut Sched,
    timing: (u64, u64),
    res: Result<Vec<PoolSnapshot>, String>,
) -> bool {
    if pool == PoolKind::VipLoan && res.as_ref().is_ok_and(Vec::is_empty) {
        let ts = now_ms();
        s.fails = 0;
        s.next_ms = timing.0.saturating_add(timing.1).max(ts + 1_000);
        let ev = CollectorEvent::PoolUnconfigured {
            exchange: Exchange::Okx,
            pool,
        };
        return tx.send(ev).await.is_ok();
    }
    emit_pool(tx, (Exchange::Okx, pool), s, timing, res).await
}

async fn poll_okx_round(
    client: &reqwest::Client,
    creds: &PassphraseCreds,
    base_url: &str,
    iv_ms: u64,
    state: (&mut [Sched; 2], &mpsc::Sender<CollectorEvent>),
) -> bool {
    let (s, tx) = state;
    let t0 = now_ms();
    if t0 < s[0].next_ms && t0 < s[1].next_ms {
        return true;
    }
    let prices = get_text(client, &format!("{base_url}{OKX_TICKERS_PATH}"), None)
        .await
        .and_then(|b| parse_okx_tickers(&b))
        .unwrap_or_default();
    let mut ran_prev = false;

    for (idx, &target) in OKX_POOLS.iter().enumerate() {
        if now_ms() < s[idx].next_ms {
            continue;
        }
        if ran_prev {
            tokio::time::sleep(Duration::from_millis(INTER_POOL_DELAY_MS)).await;
        }
        ran_prev = true;
        let t_start = now_ms();
        let res = fetch_okx_pool(client, creds, base_url, target, &prices).await;
        if !emit_okx_pool(tx, target.0, &mut s[idx], (t_start, iv_ms), res).await {
            return false;
        }
    }
    true
}

pub async fn run_okx_collector(
    client: reqwest::Client,
    creds: PassphraseCreds,
    poll_interval_secs: u64,
    tx: mpsc::Sender<CollectorEvent>,
) {
    if !creds.is_configured() {
        for (pool, _) in OKX_POOLS {
            let ev = CollectorEvent::PoolUnconfigured {
                exchange: Exchange::Okx,
                pool,
            };
            if tx.send(ev).await.is_err() {
                return;
            }
        }
        return;
    }
    let iv_ms = poll_interval_secs.max(1).saturating_mul(1_000);
    let mut s = [Sched::default(); 2];

    while !tx.is_closed()
        && poll_okx_round(&client, &creds, OKX_BASE_URL, iv_ms, (&mut s, &tx)).await
    {
        let next = s[0].next_ms.min(s[1].next_ms);
        tokio::time::sleep(Duration::from_millis(next.saturating_sub(now_ms()).max(50))).await;
    }
}

#[cfg(test)]
mod tests {
    use axum::Router;
    use axum::extract::Query;
    use axum::http::HeaderMap;
    use axum::routing::get;

    use super::*;
    use crate::types::QuotaBound;

    #[test]
    fn okx_headers_are_deterministic_and_use_rfc3339_millis() {
        let creds = PassphraseCreds {
            api_key: " okx_key ".to_string(),
            api_secret: " okx_secret ".to_string(),
            passphrase: " okx_pass ".to_string(),
        };
        let path = "/api/v5/account/interest-limits?type=2";
        let hdrs = build_okx_headers(&creds, path, 1_704_067_200_123).unwrap();
        let map: HashMap<&str, &str> = hdrs.iter().map(|(k, v)| (*k, v.as_str())).collect();

        assert_eq!(map["OK-ACCESS-KEY"], "okx_key");
        assert_eq!(map["OK-ACCESS-PASSPHRASE"], "okx_pass");
        assert_eq!(map["OK-ACCESS-TIMESTAMP"], "2024-01-01T00:00:00.123Z");
        assert_eq!(
            map["OK-ACCESS-SIGN"],
            sign::hmac_sha256_base64(
                "okx_secret",
                "2024-01-01T00:00:00.123ZGET/api/v5/account/interest-limits?type=2"
            )
            .unwrap()
        );
        assert!(build_okx_headers(&PassphraseCreds::default(), path, 0).is_err());
    }

    #[test]
    fn parses_okx_tickers_and_clamped_lower_bound_vs_penetrated_exact_quotas() {
        let tickers_json = r#"{
            "code": "0",
            "data": [
                {"instId": "BTC-USDT", "last": "95000.1"},
                {"instId": "ETH-USDT", "last": "3300.0"},
                {"instId": "ETH-BTC", "last": "0.035"}
            ]
        }"#;
        let prices = parse_okx_tickers(tickers_json).unwrap();
        assert_eq!(prices.len(), 2);
        assert_eq!(prices["BTC"], 95_000.1);

        let limits_json = r#"{
            "code": "0",
            "msg": "",
            "data": [{
                "debt": "0",
                "records": [
                    {"ccy": "BTC", "rate": "0.0001", "loanQuota": "1400", "usedLmt": "400", "surplusLmt": "1000"},
                    {"ccy": "ETH", "interestRate": "0.0002", "loanQuota": "56000", "usedLmt": "0", "surplusLmt": "480.25"}
                ]
            }]
        }"#;
        let snaps = parse_okx_interest_limits(
            limits_json,
            PoolKind::MarketLoan,
            &prices,
            1_700_000_000_555,
        )
        .unwrap();
        assert_eq!(snaps.len(), 2);
        assert_eq!(snaps[0].asset, "BTC");
        assert_eq!(snaps[0].available, 1000.0);
        assert_eq!(snaps[0].quota_bound, QuotaBound::LowerBound);
        assert_eq!(snaps[0].usdt_value, Some(95_000_100.0));
        assert!((snaps[0].apr.unwrap() - 0.0365).abs() < 1e-12);
        assert_eq!(snaps[0].raw_rate_period, Some(RatePeriod::Daily));

        assert_eq!(snaps[1].asset, "ETH");
        assert_eq!(snaps[1].available, 480.25);
        assert_eq!(snaps[1].quota_bound, QuotaBound::Exact);
        assert!((snaps[1].apr.unwrap() - 0.073).abs() < 1e-12);
    }

    #[test]
    fn parses_okx_empty_quota_skip_and_flat_records() {
        let nested_json = r#"{
            "code": "0",
            "data": [{
                "records": [
                    {"ccy": "LUNA", "rate": "0.0005", "loanQuota": "", "surplusLmt": ""},
                    {"ccy": "USDT", "rate": "", "loanQuota": "15000000", "surplusLmt": "15000000"}
                ]
            }]
        }"#;
        let snaps =
            parse_okx_interest_limits(nested_json, PoolKind::MarketLoan, &HashMap::new(), 10)
                .unwrap();
        assert_eq!(snaps.len(), 1);
        assert_eq!(snaps[0].asset, "USDT");
        assert_eq!(snaps[0].usdt_value, Some(15_000_000.0));
        assert_eq!(snaps[0].quota_bound, QuotaBound::LowerBound);
        assert_eq!(snaps[0].apr, None);

        let flat_json = r#"{
            "code": "0",
            "data": [{"ccy": "BTC", "rate": "0.0001", "loanQuota": "1400", "surplusLmt": "950.5"}]
        }"#;
        let flat =
            parse_okx_interest_limits(flat_json, PoolKind::VipLoan, &HashMap::new(), 42).unwrap();
        assert_eq!(flat.len(), 1);
        assert_eq!(flat[0].pool, PoolKind::VipLoan);
        assert_eq!(flat[0].available, 950.5);
        assert_eq!(flat[0].quota_bound, QuotaBound::Exact);

        let non_vip_empty = r#"{"code":"0","msg":"","data":[{"debt":"0","records":[]}]}"#;
        let vip_empty =
            parse_okx_interest_limits(non_vip_empty, PoolKind::VipLoan, &HashMap::new(), 99)
                .unwrap();
        assert!(vip_empty.is_empty());
        assert!(
            parse_okx_interest_limits(non_vip_empty, PoolKind::MarketLoan, &HashMap::new(), 99)
                .is_err()
        );
    }

    #[test]
    fn classifies_okx_surplus_against_account_remaining_cap() {
        let live_surplus_json = r#"{
            "code": "0",
            "msg": "",
            "data": [{
                "debt": "0",
                "records": [
                    {"ccy": "BTC", "rate": "0.00001392", "loanQuota": "1400", "usedLmt": "0", "surplusLmt": "1400"},
                    {"ccy": "USDT", "rate": "0.00008784", "loanQuota": "15000000", "usedLmt": "3000000", "surplusLmt": "12000000"},
                    {"ccy": "OKB", "rate": "0.0000276", "loanQuota": "9600", "usedLmt": "0", "surplusLmt": "9512.99769883"},
                    {"ccy": "MAXED", "rate": "0.0001", "loanQuota": "500", "usedLmt": "500", "surplusLmt": "0"},
                    {"ccy": "DRAINED", "rate": "0.0005", "loanQuota": "2000", "usedLmt": "0", "surplusLmt": "0"}
                ]
            }]
        }"#;
        let snaps =
            parse_okx_interest_limits(live_surplus_json, PoolKind::MarketLoan, &HashMap::new(), 99)
                .unwrap();
        let actual: Vec<(&str, f64, QuotaBound)> = snaps
            .iter()
            .map(|s| (s.asset.as_str(), s.available, s.quota_bound))
            .collect();
        assert_eq!(
            actual,
            vec![
                ("BTC", 1400.0, QuotaBound::LowerBound),
                ("USDT", 12_000_000.0, QuotaBound::LowerBound),
                ("OKB", 9512.99769883, QuotaBound::Exact),
                ("MAXED", 0.0, QuotaBound::LowerBound),
                ("DRAINED", 0.0, QuotaBound::Exact),
            ]
        );
    }

    #[test]
    fn rejects_okx_error_codes_and_corrupt_numbers() {
        let rate_err = r#"{"code":"50011","msg":"Requests too frequent","data":[]}"#;
        let err = parse_okx_interest_limits(rate_err, PoolKind::MarketLoan, &HashMap::new(), 1)
            .unwrap_err();
        assert!(err.contains("50011"));
        assert!(parse_okx_tickers(rate_err).unwrap_err().contains("50011"));
        assert!(
            parse_okx_interest_limits(
                r#"{"code":"0","data":[]}"#,
                PoolKind::MarketLoan,
                &HashMap::new(),
                1
            )
            .is_err()
        );
        for missing_required in [
            r#"{"code":"0","data":[{"records":[{"ccy":"BTC","rate":"0.0001"}]}]}"#,
            r#"{"code":"0","data":[{"records":[{"ccy":"BTC","rate":"0.0001","platRemainingQuota":">1000"}]}]}"#,
            r#"{"code":"0","data":[{"records":[{"ccy":"BTC","rate":"0.0001","loanQuota":"1400"}]}]}"#,
            r#"{"code":"0","data":[{"records":[{"ccy":"BTC","rate":"0.0001","surplusLmt":"1400"}]}]}"#,
            r#"{"code":"0","data":[{"records":[{"ccy":"BTC","rate":"0.0001","loanQuota":"1400","surplusLmt":""}]}]}"#,
            r#"{"code":"0","data":[{"records":[{"ccy":"BTC","rate":"0.0001","loanQuota":"","surplusLmt":"1400"}]}]}"#,
        ] {
            assert!(
                parse_okx_interest_limits(
                    missing_required,
                    PoolKind::MarketLoan,
                    &HashMap::new(),
                    1
                )
                .is_err(),
                "expected err for payload {missing_required}"
            );
        }

        for bad_rate in ["-0.0001", "NaN", "inf"] {
            let payload = format!(
                r#"{{"code":"0","data":[{{"records":[{{"ccy":"BTC","rate":"{bad_rate}","loanQuota":"100","surplusLmt":"100"}}]}}]}}"#
            );
            assert!(
                parse_okx_interest_limits(&payload, PoolKind::VipLoan, &HashMap::new(), 1).is_err()
            );
        }
    }

    #[test]
    fn rejects_okx_corrupt_quota_and_used_lmt_numbers() {
        for bad_num in [">1000", "-0.01", "NaN", "inf", "corrupt"] {
            for (lq, sl, ul) in [
                (bad_num, "100", "0"),
                ("100", bad_num, "0"),
                ("100", "100", bad_num),
            ] {
                let payload = format!(
                    r#"{{"code":"0","data":[{{"records":[{{"ccy":"BTC","rate":"0.0001","loanQuota":"{lq}","surplusLmt":"{sl}","usedLmt":"{ul}"}}]}}]}}"#
                );
                assert!(
                    parse_okx_interest_limits(&payload, PoolKind::MarketLoan, &HashMap::new(), 1)
                        .is_err(),
                    "expected err for ({lq}, {sl}, {ul})"
                );
            }
        }
    }

    #[tokio::test]
    async fn unconfigured_okx_emits_both_unconfigured_events() {
        let client = sign::build_http_client(5, None).unwrap();
        let (tx, mut rx) = mpsc::channel(8);
        run_okx_collector(client, PassphraseCreds::default(), 60, tx).await;
        assert_eq!(
            rx.recv().await.unwrap(),
            CollectorEvent::PoolUnconfigured {
                exchange: Exchange::Okx,
                pool: PoolKind::MarketLoan,
            }
        );
        assert_eq!(
            rx.recv().await.unwrap(),
            CollectorEvent::PoolUnconfigured {
                exchange: Exchange::Okx,
                pool: PoolKind::VipLoan,
            }
        );
        assert!(rx.try_recv().is_err());
    }

    async fn spawn_isolated_okx_mock(
        mh: std::sync::Arc<std::sync::atomic::AtomicUsize>,
        vh: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    ) -> String {
        use std::sync::atomic::Ordering;
        let app = Router::new()
            .route(
                "/api/v5/market/tickers",
                get(|| async { r#"{"code":"0","data":[{"instId":"BTC-USDT","last":"90000"}]}"# }),
            )
            .route(
                "/api/v5/account/interest-limits",
                get(
                    move |headers: HeaderMap, Query(params): Query<HashMap<String, String>>| {
                        let (mh, vh) = (mh.clone(), vh.clone());
                        async move {
                            assert!(headers.contains_key("OK-ACCESS-SIGN"));
                            match params.get("type").map(String::as_str) {
                                Some("2") => {
                                    mh.fetch_add(1, Ordering::Relaxed);
                                    r#"{"code":"0","data":[{"records":[{"ccy":"BTC","rate":"0.0001","loanQuota":"1400","surplusLmt":"1400"}]}]}"#
                                }
                                Some("1") => {
                                    let n = vh.fetch_add(1, Ordering::Relaxed);
                                    match n {
                                        0 | 1 => r#"{"code":"50000","msg":"vip transient error"}"#,
                                        2 => r#"{"code":"0","data":[{"debt":"","records":[]}]}"#,
                                        _ => r#"{"code":"0","data":[{"records":[{"ccy":"BTC","rate":"0.00008","loanQuota":"50","surplusLmt":"42.5"}]}]}"#,
                                    }
                                }
                                _ => r#"{"code":"50000","msg":"bad type"}"#,
                            }
                        }
                    },
                ),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        base_url
    }

    #[tokio::test]
    async fn configured_okx_isolates_per_pool_backoff_without_hammering_or_starving_sibling() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let market_hits = Arc::new(AtomicUsize::new(0));
        let vip_hits = Arc::new(AtomicUsize::new(0));
        let base_url = spawn_isolated_okx_mock(market_hits.clone(), vip_hits.clone()).await;

        let client = sign::build_http_client(5, None).unwrap();
        let creds = PassphraseCreds {
            api_key: "k".to_string(),
            api_secret: "s".to_string(),
            passphrase: "p".to_string(),
        };
        let (tx, mut rx) = mpsc::channel(16);
        let mut scheds = [Sched::default(); 2];
        let t0 = now_ms();
        assert!(poll_okx_round(&client, &creds, &base_url, 60_000, (&mut scheds, &tx)).await);

        assert!(matches!(
            rx.recv().await.unwrap(),
            CollectorEvent::PoolBatch {
                pool: PoolKind::MarketLoan,
                ..
            }
        ));
        assert!(matches!(
            rx.recv().await.unwrap(),
            CollectorEvent::PoolError {
                pool: PoolKind::VipLoan,
                ..
            }
        ));
        assert_eq!(scheds[0].fails, 0);
        assert!(scheds[0].next_ms >= t0 + 60_000);
        assert_eq!(scheds[1].fails, 1);
        assert!(scheds[1].next_ms < t0 + 10_000);

        scheds[1].next_ms = 0;
        assert!(poll_okx_round(&client, &creds, &base_url, 60_000, (&mut scheds, &tx)).await);
        assert_eq!(market_hits.load(Ordering::Relaxed), 1);
        assert_eq!(vip_hits.load(Ordering::Relaxed), 2);
        assert_eq!(scheds[1].fails, 2);
        assert!(matches!(
            rx.recv().await.unwrap(),
            CollectorEvent::PoolError {
                pool: PoolKind::VipLoan,
                ..
            }
        ));

        // 3rd & 4th VipLoan hits verify <VIP5 empty -> PoolUnconfigured -> VIP5+ PoolBatch recovery
        verify_vip_empty_unconfigured_and_recovery(
            &client,
            &creds,
            &base_url,
            &mut scheds,
            (&tx, &mut rx),
        )
        .await;

        scheds[0].next_ms = 0;
        scheds[1].next_ms = u64::MAX;
        assert!(poll_okx_round(&client, &creds, &base_url, 60_000, (&mut scheds, &tx)).await);
        assert_eq!(market_hits.load(Ordering::Relaxed), 2);
        assert_eq!(vip_hits.load(Ordering::Relaxed), 4);
    }

    async fn verify_vip_empty_unconfigured_and_recovery(
        client: &reqwest::Client,
        creds: &PassphraseCreds,
        base_url: &str,
        scheds: &mut [Sched; 2],
        ch: (
            &mpsc::Sender<CollectorEvent>,
            &mut mpsc::Receiver<CollectorEvent>,
        ),
    ) {
        let (tx, rx) = ch;
        scheds[1].next_ms = 0;
        let t_unconf = now_ms();
        assert!(poll_okx_round(client, creds, base_url, 60_000, (scheds, tx)).await);
        assert_eq!(scheds[1].fails, 0);
        assert!(scheds[1].next_ms >= t_unconf + 60_000);
        assert_eq!(
            rx.recv().await.unwrap(),
            CollectorEvent::PoolUnconfigured {
                exchange: Exchange::Okx,
                pool: PoolKind::VipLoan,
            }
        );

        scheds[1].next_ms = 0;
        assert!(poll_okx_round(client, creds, base_url, 60_000, (scheds, tx)).await);
        assert!(matches!(
            rx.recv().await.unwrap(),
            CollectorEvent::PoolBatch {
                pool: PoolKind::VipLoan,
                ref snapshots,
                ..
            } if snapshots.len() == 1 && snapshots[0].quota_bound == QuotaBound::Exact
        ));
    }
}
