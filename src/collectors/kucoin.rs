use std::collections::HashMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::Deserialize;
use tokio::sync::mpsc;

use crate::config::PassphraseCreds;
use crate::sign;
use crate::types::{
    CollectorEvent, Exchange, PoolKind, PoolSnapshot, QuotaBound, RatePeriod, estimate_usdt_value,
    parse_non_neg_f64, parse_opt_rate,
};

const KUCOIN_BASE_URL: &str = "https://api.kucoin.com";
const KUCOIN_TICKERS_PATH: &str = "/api/v1/market/allTickers";
const KUCOIN_INVENTORY_PATH: &str = "/api/v3/margin/available-inventory";
const KUCOIN_BORROW_RATE_PATH: &str = "/api/v3/margin/borrowRate";
const BACKOFF_BASE_MS: u64 = 2_000;
const BACKOFF_MAX_MS: u64 = 120_000;

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ParsedRate {
    pub apr: f64,
    pub raw_rate: f64,
    pub period: RatePeriod,
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct KucoinEnvelope {
    code: String,
    msg: Option<String>,
    data: Option<serde_json::Value>,
}
#[derive(Default, Deserialize)]
#[serde(default)]
struct KucoinTickersData {
    ticker: Vec<KucoinTickerItem>,
}
#[derive(Default, Deserialize)]
#[serde(default)]
struct KucoinTickerItem {
    symbol: String,
    last: Option<String>,
}
#[derive(Default, Deserialize)]
#[serde(default)]
struct KucoinInventoryEntry {
    currency: String,
    #[serde(rename = "borrowableAmount")]
    borrowable_amount: String,
}
#[derive(Deserialize)]
#[serde(untagged)]
enum KucoinBorrowRateData {
    Wrapped { items: Vec<KucoinRateItem> },
    List(Vec<KucoinRateItem>),
}
#[derive(Default, Deserialize)]
#[serde(default)]
struct KucoinRateItem {
    currency: String,
    #[serde(rename = "hourlyBorrowRate")]
    hourly_borrow_rate: String,
    #[serde(rename = "dailyBorrowRate")]
    daily_borrow_rate: String,
    #[serde(rename = "annualizedRate")]
    annualized_rate: String,
    #[serde(rename = "annualizedBorrowRate")]
    annualized_borrow_rate: String,
}

fn unix_now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

fn ensure_kucoin_ok(raw_json: &str, endpoint: &str) -> Result<serde_json::Value, String> {
    let env: KucoinEnvelope =
        serde_json::from_str(raw_json).map_err(|e| format!("kucoin {endpoint} json: {e}"))?;
    if env.code != "200000" {
        let msg = env.msg.unwrap_or_default();
        return Err(format!("kucoin {endpoint} error code {}: {msg}", env.code));
    }
    env.data
        .ok_or_else(|| format!("kucoin {endpoint} missing data"))
}

pub fn build_kucoin_v2_headers(
    creds: &PassphraseCreds,
    request_path: &str,
    now_ms: u64,
) -> Result<[(&'static str, String); 5], String> {
    if !creds.is_configured() {
        return Err("kucoin credentials are not configured".to_string());
    }
    let secret = creds.api_secret.trim();
    let sig = sign::hmac_sha256_base64(secret, &format!("{now_ms}GET{request_path}"))?;
    let enc_pass = sign::hmac_sha256_base64(secret, creds.passphrase.trim())?;
    Ok([
        ("KC-API-KEY", creds.api_key.trim().to_string()),
        ("KC-API-TIMESTAMP", now_ms.to_string()),
        ("KC-API-SIGN", sig),
        ("KC-API-PASSPHRASE", enc_pass),
        ("KC-API-KEY-VERSION", "2".to_string()),
    ])
}

pub fn parse_kucoin_tickers(raw_json: &str) -> Result<HashMap<String, f64>, String> {
    let data_val = ensure_kucoin_ok(raw_json, "allTickers")?;
    let parsed: KucoinTickersData =
        serde_json::from_value(data_val).map_err(|e| format!("kucoin allTickers data: {e}"))?;
    let mut prices = HashMap::new();
    for item in parsed.ticker {
        if let Some(base) = item.symbol.trim().strip_suffix("-USDT")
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

fn extract_kucoin_item_rate(
    asset: &str,
    item: &KucoinRateItem,
) -> Result<Option<ParsedRate>, String> {
    let candidates = [
        (&item.hourly_borrow_rate, RatePeriod::Hourly),
        (&item.daily_borrow_rate, RatePeriod::Daily),
        (&item.annualized_rate, RatePeriod::Annual),
        (&item.annualized_borrow_rate, RatePeriod::Annual),
    ];
    for (raw_str, period) in candidates {
        if raw_str.trim().is_empty() {
            continue;
        }
        if let Some(raw_rate) =
            parse_opt_rate(raw_str).map_err(|e| format!("kucoin {asset} rate: {e}"))?
        {
            let apr = period
                .to_apr(raw_rate)
                .ok_or_else(|| format!("kucoin {asset} non-finite apr"))?;
            return Ok(Some(ParsedRate {
                apr,
                raw_rate,
                period,
            }));
        }
    }
    Ok(None)
}

pub fn parse_kucoin_rates(raw_json: &str) -> Result<HashMap<String, ParsedRate>, String> {
    let data_val = ensure_kucoin_ok(raw_json, "borrowRate")?;
    let parsed: KucoinBorrowRateData =
        serde_json::from_value(data_val).map_err(|e| format!("kucoin borrowRate data: {e}"))?;
    let (KucoinBorrowRateData::Wrapped { items } | KucoinBorrowRateData::List(items)) = parsed;
    let mut out = HashMap::new();
    for item in items {
        let asset = item.currency.trim().to_ascii_uppercase();
        if asset.is_empty() {
            return Err("kucoin borrowRate missing currency".to_string());
        }
        if let Some(rate) = extract_kucoin_item_rate(&asset, &item)? {
            out.entry(asset).or_insert(rate);
        }
    }
    Ok(out)
}

pub fn parse_kucoin_inventory(
    raw_json: &str,
    prices: &HashMap<String, f64>,
    rates: &HashMap<String, ParsedRate>,
    now_ms: u64,
) -> Result<Vec<PoolSnapshot>, String> {
    let data_val = ensure_kucoin_ok(raw_json, "available-inventory")?;
    let entries: Vec<KucoinInventoryEntry> =
        serde_json::from_value(data_val).map_err(|e| format!("kucoin inventory data: {e}"))?;
    if entries.is_empty() {
        return Err("kucoin available-inventory returned empty list".to_string());
    }
    let mut snapshots = Vec::with_capacity(entries.len());
    for entry in entries {
        let asset = entry.currency.trim().to_ascii_uppercase();
        if asset.is_empty() {
            return Err("kucoin inventory entry missing currency".to_string());
        }
        let available = parse_non_neg_f64(&entry.borrowable_amount)
            .map_err(|e| format!("kucoin {asset} invalid borrowableAmount: {e}"))?;
        let (usdt_price, usdt_value) = estimate_usdt_value(&asset, available, prices);
        let r = rates.get(&asset).copied();
        snapshots.push(PoolSnapshot {
            exchange: Exchange::KuCoin,
            pool: PoolKind::Margin,
            asset,
            available,
            quota_bound: QuotaBound::Exact,
            usdt_price,
            usdt_value,
            apr: r.map(|v| v.apr),
            raw_rate: r.map(|v| v.raw_rate),
            raw_rate_period: r.map(|v| v.period),
            source_ts_ms: now_ms,
        });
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
    let resp = req
        .send()
        .await
        .map_err(|e| format!("kucoin ({url}): {e}"))?;
    let status = resp.status();
    let body = resp
        .text()
        .await
        .map_err(|e| format!("kucoin body ({url}): {e}"))?;
    if !status.is_success() {
        let snippet: String = body.trim().chars().take(160).collect();
        return Err(format!(
            "kucoin HTTP {} ({url}): {snippet}",
            status.as_u16()
        ));
    }
    Ok(body)
}

async fn poll_kucoin_once(
    client: &reqwest::Client,
    creds: &PassphraseCreds,
    base_url: &str,
) -> Result<(u64, Vec<PoolSnapshot>), String> {
    let prices = get_text(client, &format!("{base_url}{KUCOIN_TICKERS_PATH}"), None)
        .await
        .and_then(|b| parse_kucoin_tickers(&b))
        .unwrap_or_default();
    let inv_body = get_text(client, &format!("{base_url}{KUCOIN_INVENTORY_PATH}"), None).await?;
    let rate_url = format!("{base_url}{KUCOIN_BORROW_RATE_PATH}");
    let rates = if creds.is_configured()
        && let Ok(hdrs) = build_kucoin_v2_headers(creds, KUCOIN_BORROW_RATE_PATH, unix_now_ms())
    {
        get_text(client, &rate_url, Some(&hdrs))
            .await
            .and_then(|b| parse_kucoin_rates(&b))
            .unwrap_or_default()
    } else {
        HashMap::new()
    };
    let fetched_at_ms = unix_now_ms();
    let snapshots = parse_kucoin_inventory(&inv_body, &prices, &rates, fetched_at_ms)?;
    Ok((fetched_at_ms, snapshots))
}

pub async fn run_kucoin_collector(
    client: reqwest::Client,
    creds: PassphraseCreds,
    poll_interval_secs: u64,
    tx: mpsc::Sender<CollectorEvent>,
) {
    let base_sleep_ms = poll_interval_secs.max(1).saturating_mul(1_000);
    let mut failures: u32 = 0;

    loop {
        let (event, sleep_ms) = match poll_kucoin_once(&client, &creds, KUCOIN_BASE_URL).await {
            Ok((fetched_at_ms, snapshots)) => {
                failures = 0;
                let ev = CollectorEvent::PoolBatch {
                    exchange: Exchange::KuCoin,
                    pool: PoolKind::Margin,
                    fetched_at_ms,
                    snapshots,
                };
                (ev, base_sleep_ms)
            }
            Err(message) => {
                failures = failures.saturating_add(1);
                let ev = CollectorEvent::PoolError {
                    exchange: Exchange::KuCoin,
                    pool: PoolKind::Margin,
                    failed_at_ms: unix_now_ms(),
                    message,
                };
                (
                    ev,
                    sign::backoff_delay_ms(failures, BACKOFF_BASE_MS, BACKOFF_MAX_MS),
                )
            }
        };
        if tx.send(event).await.is_err() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(sleep_ms)).await;
    }
}

#[cfg(test)]
mod tests {
    use axum::Router;
    use axum::http::{HeaderMap, StatusCode};
    use axum::routing::get;

    use super::*;

    #[test]
    fn kucoin_v2_headers_are_deterministic_and_trim_creds() {
        let creds = PassphraseCreds {
            api_key: " kc_key_1 ".to_string(),
            api_secret: " kc_secret_1 ".to_string(),
            passphrase: " kc_pass_1 ".to_string(),
        };
        let hdrs = build_kucoin_v2_headers(&creds, "/api/v3/margin/borrowRate", 1_700_000_000_123)
            .unwrap();
        let map: HashMap<&str, &str> = hdrs.iter().map(|(k, v)| (*k, v.as_str())).collect();

        assert_eq!(map["KC-API-KEY"], "kc_key_1");
        assert_eq!(map["KC-API-TIMESTAMP"], "1700000000123");
        assert_eq!(map["KC-API-KEY-VERSION"], "2");
        assert_eq!(
            map["KC-API-SIGN"],
            sign::hmac_sha256_base64("kc_secret_1", "1700000000123GET/api/v3/margin/borrowRate")
                .unwrap()
        );
        assert_eq!(
            map["KC-API-PASSPHRASE"],
            sign::hmac_sha256_base64("kc_secret_1", "kc_pass_1").unwrap()
        );
        assert!(
            build_kucoin_v2_headers(&PassphraseCreds::default(), "/api/v3/margin/borrowRate", 1)
                .is_err()
        );
    }

    #[test]
    fn parses_kucoin_spot_tickers_and_borrow_rates() {
        let tickers_json = r#"{
            "code": "200000",
            "data": {
                "ticker": [
                    {"symbol": "BTC-USDT", "last": "95000.5"},
                    {"symbol": "ETH-USDC", "last": "3200.0"},
                    {"symbol": "DEAD-USDT", "last": null},
                    {"symbol": "ZERO-USDT", "last": "0"}
                ]
            }
        }"#;
        let prices = parse_kucoin_tickers(tickers_json).unwrap();
        assert_eq!(prices.len(), 1);
        assert_eq!(prices["BTC"], 95_000.5);

        let wrapped_rates = r#"{
            "code": "200000",
            "data": {
                "vipLevel": 0,
                "items": [
                    {"currency": "USDT", "hourlyBorrowRate": "0.00001", "annualizedBorrowRate": "0.0876"},
                    {"currency": "BTC", "dailyBorrowRate": "0.0001"}
                ]
            }
        }"#;
        let rates = parse_kucoin_rates(wrapped_rates).unwrap();
        assert!((rates["USDT"].apr - 0.0876).abs() < 1e-12);
        assert_eq!(rates["USDT"].period, RatePeriod::Hourly);
        assert!((rates["BTC"].apr - 0.0365).abs() < 1e-12);

        let flat_rates = r#"{
            "code": "200000",
            "data": [{"currency": "SOL", "annualizedRate": "0.05"}]
        }"#;
        let flat = parse_kucoin_rates(flat_rates).unwrap();
        assert!((flat["SOL"].apr - 0.05).abs() < 1e-12);
        assert_eq!(flat["SOL"].period, RatePeriod::Annual);
    }

    #[test]
    fn parses_real_kucoin_available_inventory_with_usdt_valuation() {
        let prices = HashMap::from([("BTC".to_string(), 95_000.0)]);
        let rates = HashMap::from([(
            "USDT".to_string(),
            ParsedRate {
                apr: 0.0876,
                raw_rate: 0.000_01,
                period: RatePeriod::Hourly,
            },
        )]);
        let inv_json = r#"{
            "code": "200000",
            "data": [
                {"currency": "USDT", "borrowableAmount": "17977613.20"},
                {"currency": "BTC", "borrowableAmount": "12.5"},
                {"currency": "XRP", "borrowableAmount": "0"}
            ]
        }"#;
        let snaps = parse_kucoin_inventory(inv_json, &prices, &rates, 1_700_000_000_999).unwrap();
        assert_eq!(snaps.len(), 3);
        assert_eq!(snaps[0].asset, "USDT");
        assert_eq!(snaps[0].available, 17_977_613.20);
        assert_eq!(snaps[0].quota_bound, QuotaBound::Exact);
        assert_eq!(snaps[0].usdt_value, Some(17_977_613.20));
        assert_eq!(snaps[0].raw_rate_period, Some(RatePeriod::Hourly));

        assert_eq!(snaps[1].usdt_value, Some(1_187_500.0));
        assert_eq!(snaps[1].apr, None);
        assert_eq!(snaps[2].available, 0.0);
        assert_eq!(snaps[2].usdt_price, None);
    }

    #[test]
    fn rejects_kucoin_nonzero_codes_and_dirty_floats() {
        let auth_err = r#"{"code":"400001","msg":"Invalid KC-API-KEY"}"#;
        let err =
            parse_kucoin_inventory(auth_err, &HashMap::new(), &HashMap::new(), 1).unwrap_err();
        assert!(err.contains("400001"));
        assert!(
            parse_kucoin_inventory(
                r#"{"code":"200000","data":[]}"#,
                &HashMap::new(),
                &HashMap::new(),
                1
            )
            .is_err()
        );
        assert!(parse_kucoin_rates(auth_err).unwrap_err().contains("400001"));
        assert!(
            parse_kucoin_tickers(auth_err)
                .unwrap_err()
                .contains("400001")
        );

        for bad_amt in ["-1.5", "NaN", "inf", "-inf", ""] {
            let payload = format!(
                r#"{{"code":"200000","data":[{{"currency":"BTC","borrowableAmount":"{bad_amt}"}}]}}"#
            );
            assert!(
                parse_kucoin_inventory(&payload, &HashMap::new(), &HashMap::new(), 1).is_err(),
                "expected err for {bad_amt}"
            );
        }

        for bad_rate in ["-0.001", "NaN", "inf"] {
            let payload = format!(
                r#"{{"code":"200000","data":[{{"currency":"BTC","hourlyBorrowRate":"{bad_rate}"}}]}}"#
            );
            assert!(parse_kucoin_rates(&payload).is_err());
        }
    }

    #[tokio::test]
    async fn public_inventory_succeeds_even_when_unconfigured_or_rate_api_fails() {
        let app = Router::new()
            .route(
                "/api/v1/market/allTickers",
                get(|| async { (StatusCode::INTERNAL_SERVER_ERROR, "ticker down") }),
            )
            .route(
                "/api/v3/margin/available-inventory",
                get(|| async {
                    r#"{"code":"200000","data":[{"currency":"USDT","borrowableAmount":"5000"}]}"#
                }),
            )
            .route(
                "/api/v3/margin/borrowRate",
                get(|headers: HeaderMap| async move {
                    assert!(headers.contains_key("KC-API-KEY"));
                    (
                        StatusCode::UNAUTHORIZED,
                        r#"{"code":"400001","msg":"bad key"}"#,
                    )
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let client = sign::build_http_client(5, None).unwrap();
        let (_, unauth_snaps) = poll_kucoin_once(&client, &PassphraseCreds::default(), &base_url)
            .await
            .unwrap();
        assert_eq!(unauth_snaps.len(), 1);
        assert_eq!(unauth_snaps[0].available, 5000.0);
        assert_eq!(unauth_snaps[0].apr, None);

        let bad_creds = PassphraseCreds {
            api_key: "k".to_string(),
            api_secret: "s".to_string(),
            passphrase: "p".to_string(),
        };
        let (_, fallback_snaps) = poll_kucoin_once(&client, &bad_creds, &base_url)
            .await
            .unwrap();
        assert_eq!(fallback_snaps.len(), 1);
        assert_eq!(fallback_snaps[0].apr, None);
    }

    #[tokio::test]
    async fn inventory_http_429_surfaces_error_for_backoff() {
        let app = Router::new().route(
            "/api/v3/margin/available-inventory",
            get(|| async { (StatusCode::TOO_MANY_REQUESTS, "rate limited") }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let client = sign::build_http_client(5, None).unwrap();
        let err = poll_kucoin_once(&client, &PassphraseCreds::default(), &base_url)
            .await
            .unwrap_err();
        assert!(err.contains("HTTP 429"));
    }
}
