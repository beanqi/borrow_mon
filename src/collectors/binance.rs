use std::collections::{BTreeSet, HashMap};

use serde_json::{Map, Value};
use tokio::sync::mpsc;

use crate::collectors::bybit_parse::{
    PriceMap, SnapCtx, collect_usdt_prices, first_str, first_val, opt_num, req_num,
};
use crate::collectors::{
    Sched, emit_pool, emit_unconfigured, now_ms, paced_delay_ms, run_paced_futures, sleep_until,
    spot_map_for,
};
use crate::config::ApiKeyCreds;
use crate::sign;
use crate::types::{CollectorEvent, Exchange, PoolKind, PoolSnapshot, RatePeriod};

const BINANCE_BASE: &str = "https://api.binance.com";
const EP_TICKER: &str = "/api/v3/ticker/price";
const EP_INV: &str = "/sapi/v1/margin/available-inventory";
const EP_RATES: &str = "/sapi/v1/margin/crossMarginData";
const EP_VIP_LOANABLE: &str = "/sapi/v1/loan/vip/loanable/data";
const EP_VIP: &str = "/sapi/v1/loan/vip/fixed/market";
const VIP_AMTS: &[&str] = &["availableAmount", "supplyAmount", "maxLimit"];
const VIP_RATES: &[&str] = &["interestRate", "annualInterestRate"];

#[derive(Debug, Clone, PartialEq)]
pub struct VipOfferRow(pub String, pub f64, pub Option<f64>);

#[derive(Debug, Clone, PartialEq)]
pub struct VipFixedPage {
    pub rows: Vec<VipOfferRow>,
    pub total: Option<usize>,
}

struct BnHttp<'a>(&'a reqwest::Client, &'a str, &'a ApiKeyCreds);

fn json_u64(obj: &Map<String, Value>, key: &str) -> Option<u64> {
    obj.get(key)
        .and_then(|v| v.as_u64().or_else(|| v.as_str()?.trim().parse().ok()))
}

pub fn vip_fixed_delay_ms(poll_secs: u64, coin_count: usize) -> u64 {
    paced_delay_ms(poll_secs, coin_count, 75)
}

pub fn normalize_binance_ts(raw_ts: Option<u64>, fallback_ms: u64) -> u64 {
    match raw_ts {
        Some(ts) if ts > 0 && ts < 10_000_000_000 => ts.saturating_mul(1_000),
        Some(ts) if ts >= 10_000_000_000 => ts,
        _ => fallback_ms,
    }
}

pub fn build_signed_query(base_q: &str, ts_ms: u64, secret: &str) -> Result<String, String> {
    let q = if base_q.is_empty() {
        format!("timestamp={ts_ms}&recvWindow=10000")
    } else {
        format!("{base_q}&timestamp={ts_ms}&recvWindow=10000")
    };
    let sig = sign::hmac_sha256_hex(secret.trim(), &q)?;
    Ok(format!("{q}&signature={sig}"))
}

pub fn parse_binance_json(code: u16, body: &str) -> Result<Value, String> {
    let snip = || body.chars().take(120).collect::<String>();
    let parsed: Result<Value, _> = serde_json::from_str(body);
    if code == 429 || code == 418 {
        let msg = parsed
            .ok()
            .and_then(|v| v.get("msg")?.as_str().map(String::from))
            .unwrap_or_else(snip);
        return Err(format!("binance HTTP {code} rate limit: {msg}"));
    }
    let val = parsed.map_err(|e| format!("binance HTTP {code} bad JSON ({e})"))?;
    if let Some(obj) = val.as_object()
        && let Some(c) = obj.get("code")
        && (c.as_i64().is_some_and(|n| n != 0)
            || c.as_str().is_some_and(|s| !matches!(s, "" | "0" | "200")))
    {
        let msg = obj
            .get("msg")
            .and_then(Value::as_str)
            .unwrap_or("api error");
        return Err(format!("binance error code {c}: {msg}"));
    }
    if !(200..300).contains(&code) {
        return Err(format!("binance HTTP {code}: {}", snip()));
    }
    Ok(val)
}

pub fn parse_spot_prices(code: u16, body: &str) -> Result<PriceMap, String> {
    let val = parse_binance_json(code, body)?;
    let arr = val.as_array().ok_or("ticker must be array")?;
    Ok(collect_usdt_prices(arr, "price"))
}

pub fn parse_cross_margin_rates(code: u16, body: &str) -> Result<PriceMap, String> {
    let val = parse_binance_json(code, body)?;
    let arr = val.as_array().ok_or("crossMarginData must be array")?;
    let mut rates = HashMap::with_capacity(arr.len());
    for item in arr {
        let obj = item
            .as_object()
            .ok_or("crossMarginData row must be object")?;
        if let Some(coin) = first_str(obj, &["coin", "asset"])
            && let Some(r) = opt_num(obj.get("dailyInterest"))?
        {
            RatePeriod::Daily
                .to_apr(r)
                .ok_or_else(|| format!("overflow dailyInterest: {coin}"))?;
            rates.insert(coin.to_ascii_uppercase(), r);
        }
    }
    Ok(rates)
}

pub fn parse_cross_margin_inventory(
    c: u16,
    b: &str,
    rates: &PriceMap,
    spot: &PriceMap,
    fb_ts: u64,
) -> Result<Vec<PoolSnapshot>, String> {
    let val = parse_binance_json(c, b)?;
    let obj = val
        .as_object()
        .ok_or("available-inventory must be object")?;
    let ts = normalize_binance_ts(json_u64(obj, "updateTime"), fb_ts);
    let assets = obj
        .get("assets")
        .and_then(Value::as_object)
        .ok_or("missing assets map")?;
    let ctx = SnapCtx(Exchange::Binance, PoolKind::CrossMargin, spot, ts);
    let mut out = Vec::with_capacity(assets.len());
    for (rc, ra) in assets {
        let asset = rc.trim().to_ascii_uppercase();
        if !asset.is_empty() && !ra.as_str().is_some_and(|s| s.trim().is_empty()) {
            let rate = rates.get(&asset).copied().map(|r| (r, RatePeriod::Daily));
            out.push(ctx.build(asset, req_num(Some(ra))?, rate));
        }
    }
    if out.is_empty() {
        return Err("binance available-inventory returned empty assets".to_string());
    }
    out.sort_by(|x, y| x.asset.cmp(&y.asset));
    Ok(out)
}

pub fn parse_vip_loanable_coins(code: u16, body: &str) -> Result<Vec<String>, String> {
    let val = parse_binance_json(code, body)?;
    let arr = val
        .get("rows")
        .and_then(Value::as_array)
        .ok_or("vip loanable response missing rows array")?;
    let mut coins = BTreeSet::new();
    for item in arr {
        let ro = item.as_object().ok_or("vip loanable row must be object")?;
        if let Some(c) = first_str(ro, &["loanCoin", "coin", "asset"]) {
            coins.insert(c.to_ascii_uppercase());
        }
    }
    if coins.is_empty() {
        return Err("binance vip loanable-data returned empty coins".to_string());
    }
    Ok(coins.into_iter().collect())
}

pub fn parse_vip_fixed_page(code: u16, body: &str) -> Result<VipFixedPage, String> {
    let val = parse_binance_json(code, body)?;
    let obj = val.as_object().ok_or("vip fixed response must be object")?;
    let arr = obj
        .get("rows")
        .and_then(Value::as_array)
        .ok_or("missing rows array")?;
    let total = json_u64(obj, "total").and_then(|n| usize::try_from(n).ok());
    let mut rows = Vec::with_capacity(arr.len());
    for item in arr {
        let ro = item.as_object().ok_or("vip fixed row must be object")?;
        let asset = first_str(ro, &["loanCoin", "asset", "coin"])
            .ok_or("no loanCoin")?
            .to_ascii_uppercase();
        let amount = req_num(first_val(ro, VIP_AMTS))?;
        let rate = opt_num(first_val(ro, VIP_RATES))?;
        if rate.is_some_and(|r| RatePeriod::Annual.to_apr(r).is_none()) {
            return Err(format!("invalid annual rate for {asset}"));
        }
        rows.push(VipOfferRow(asset, amount, rate));
    }
    Ok(VipFixedPage { rows, total })
}

pub fn aggregate_vip_coin_offers(
    coin: &str,
    offers: &[VipOfferRow],
    spot: &PriceMap,
    ts: u64,
) -> Result<PoolSnapshot, String> {
    let asset = coin.trim().to_ascii_uppercase();
    let (mut sum, mut min_rate) = (0.0_f64, None::<f64>);
    for VipOfferRow(_, amt, rate) in offers {
        sum += amt;
        if !sum.is_finite() {
            return Err(format!("vip sum overflow for {asset}"));
        }
        if let Some(r) = *rate {
            min_rate = Some(min_rate.map_or(r, |cur| cur.min(r)));
        }
    }
    let ctx = SnapCtx(Exchange::Binance, PoolKind::VipFixed, spot, ts);
    Ok(ctx.build(asset, sum, min_rate.map(|v| (v, RatePeriod::Annual))))
}

async fn fetch_spot_prices(client: &reqwest::Client, base: &str) -> PriceMap {
    let Ok(r) = client.get(format!("{base}{EP_TICKER}")).send().await else {
        return HashMap::new();
    };
    let (c, body) = (r.status().as_u16(), r.text().await.ok());
    body.and_then(|b| parse_spot_prices(c, &b).ok())
        .unwrap_or_default()
}

async fn fetch_vip_coin(
    auth: (reqwest::Client, String, ApiKeyCreds),
    coin: String,
    prices: PriceMap,
) -> Result<PoolSnapshot, String> {
    let http = BnHttp(&auth.0, &auth.1, &auth.2);
    let enc_coin = sign::url_encode_param(&coin);
    let mut offers = Vec::new();
    for p in 1..=10_usize {
        let q = format!("loanCoin={enc_coin}&current={p}&limit=100");
        let (c, b) = http.get(EP_VIP, &q).await?;
        let page = parse_vip_fixed_page(c, &b)?;
        let n = page.rows.len();
        offers.extend(page.rows);
        if n < 100 || page.total.is_some_and(|tot| offers.len() >= tot) {
            break;
        }
    }
    aggregate_vip_coin_offers(&coin, &offers, &prices, now_ms())
}

impl BnHttp<'_> {
    async fn get(&self, path: &str, query: &str) -> Result<(u16, String), String> {
        let sq = build_signed_query(query, now_ms(), &self.2.api_secret)?;
        let url = format!("{}{path}?{sq}", self.1);
        let req = self
            .0
            .get(url)
            .header("X-MBX-APIKEY", self.2.api_key.trim());
        let r = req.send().await.map_err(|e| format!("GET {path}: {e}"))?;
        let c = r.status().as_u16();
        r.text()
            .await
            .map(|b| (c, b))
            .map_err(|e| format!("read: {e}"))
    }

    async fn cross(&self, spot: &PriceMap) -> Result<Vec<PoolSnapshot>, String> {
        let (ic, ib) = self.get(EP_INV, "type=MARGIN").await?;
        let rates = self
            .get(EP_RATES, "")
            .await
            .ok()
            .and_then(|(c, b)| parse_cross_margin_rates(c, &b).ok())
            .unwrap_or_default();
        parse_cross_margin_inventory(ic, &ib, &rates, spot, now_ms())
    }

    async fn vip(
        &self,
        spot: &PriceMap,
        poll_secs: u64,
        tx: &mpsc::Sender<CollectorEvent>,
    ) -> Result<Vec<PoolSnapshot>, String> {
        let (lc, lb) = self.get(EP_VIP_LOANABLE, "").await?;
        let coins = parse_vip_loanable_coins(lc, &lb)?;
        let delay_ms = vip_fixed_delay_ms(poll_secs, coins.len());
        let tasks = coins.into_iter().map(|coin| {
            let auth = (self.0.clone(), self.1.to_string(), self.2.clone());
            let prices = spot_map_for(&coin, spot);
            fetch_vip_coin(auth, coin, prices)
        });
        run_paced_futures(delay_ms, tx, tasks, |e| e).await
    }
}

async fn poll_cross_once(
    http: &BnHttp<'_>,
    iv_ms: u64,
    s: &mut Sched,
    tx: &mpsc::Sender<CollectorEvent>,
) -> bool {
    let t0 = now_ms();
    if t0 < s.next_ms {
        return true;
    }
    let res = http.cross(&fetch_spot_prices(http.0, http.1).await).await;
    let target = (Exchange::Binance, PoolKind::CrossMargin);
    emit_pool(tx, target, s, (t0, iv_ms), res).await
}

async fn poll_vip_once(
    http: &BnHttp<'_>,
    poll_secs: u64,
    s: &mut Sched,
    tx: &mpsc::Sender<CollectorEvent>,
) -> bool {
    let t0 = now_ms();
    if t0 < s.next_ms {
        return true;
    }
    let spot = fetch_spot_prices(http.0, http.1).await;
    let res = http.vip(&spot, poll_secs, tx).await;
    let target = (Exchange::Binance, PoolKind::VipFixed);
    emit_pool(tx, target, s, (t0, poll_secs.saturating_mul(1_000)), res).await
}

pub async fn run_binance_collector(
    client: reqwest::Client,
    creds: ApiKeyCreds,
    poll_interval_secs: u64,
    tx: mpsc::Sender<CollectorEvent>,
) {
    let pools = [PoolKind::CrossMargin, PoolKind::VipFixed];
    if !creds.is_configured() {
        emit_unconfigured(&tx, Exchange::Binance, &pools).await;
        return;
    }
    let (poll_secs, http) = (
        poll_interval_secs.max(1),
        BnHttp(&client, BINANCE_BASE, &creds),
    );
    let cross_lane = async {
        let mut s = Sched::default();
        while !tx.is_closed() && poll_cross_once(&http, poll_secs * 1_000, &mut s, &tx).await {
            sleep_until(s.next_ms).await;
        }
    };
    let vip_lane = async {
        let mut s = Sched::default();
        while !tx.is_closed() && poll_vip_once(&http, poll_secs, &mut s, &tx).await {
            sleep_until(s.next_ms).await;
        }
    };
    tokio::join!(cross_lane, vip_lane);
}

#[cfg(test)]
mod tests {
    use axum::{Router, extract::Query, routing::get};

    use super::*;
    use crate::types::QuotaBound;

    #[test]
    fn signed_query_and_timestamp_normalization() {
        let q = build_signed_query("type=MARGIN", 1_700_000_000_000, "secret123").unwrap();
        let expected_payload = "type=MARGIN&timestamp=1700000000000&recvWindow=10000";
        let expected_sig = sign::hmac_sha256_hex("secret123", expected_payload).unwrap();
        assert_eq!(q, format!("{expected_payload}&signature={expected_sig}"));

        let empty_q = build_signed_query("", 1_700_000_000_000, " sec ").unwrap();
        let empty_sig =
            sign::hmac_sha256_hex("sec", "timestamp=1700000000000&recvWindow=10000").unwrap();
        assert_eq!(
            empty_q,
            format!("timestamp=1700000000000&recvWindow=10000&signature={empty_sig}")
        );

        assert_eq!(
            normalize_binance_ts(Some(1_699_272_487), 999),
            1_699_272_487_000
        );
        assert_eq!(
            normalize_binance_ts(Some(1_699_272_487_123), 999),
            1_699_272_487_123
        );
        assert_eq!(normalize_binance_ts(Some(0), 999), 999);
        assert_eq!(normalize_binance_ts(None, 999), 999);
        assert_eq!(vip_fixed_delay_ms(60, 399), 105);
        assert_eq!(vip_fixed_delay_ms(15, 399), 75);
    }

    #[test]
    fn spot_prices_extracts_positive_usdt_pairs_only() {
        let body = r#"[
            {"symbol":"BTCUSDT","price":"95000.1"},
            {"symbol":"ENAUSDT","price":"0.85"},
            {"symbol":"HALTEDUSDT","price":"0.00000000"},
            {"symbol":"ETHBTC","price":"0.035"}
        ]"#;
        let prices = parse_spot_prices(200, body).unwrap();
        assert_eq!(prices.len(), 2);
        assert_eq!(prices.get("BTC"), Some(&95_000.1));
        assert_eq!(prices.get("ENA"), Some(&0.85));
        assert!(!prices.contains_key("HALTED"));
    }

    #[test]
    fn cross_margin_rates_and_inventory_merge_daily_apr() {
        let rate_body = r#"[
            {"coin":"BTC","borrowable":true,"dailyInterest":"0.00012"},
            {"coin":"ENA","borrowable":true,"dailyInterest":""}
        ]"#;
        let rates = parse_cross_margin_rates(200, rate_body).unwrap();
        assert_eq!(rates.get("BTC"), Some(&0.00012));
        assert!(!rates.contains_key("ENA"));

        let inv_body =
            r#"{"assets":{"BTC":"12.5","ENA":"500000","EMPTY":""},"updateTime":1699272487}"#;
        let prices = HashMap::from([("BTC".to_string(), 90_000.0), ("ENA".to_string(), 0.5)]);
        let snaps = parse_cross_margin_inventory(200, inv_body, &rates, &prices, 123).unwrap();
        assert_eq!(snaps.len(), 2);
        assert_eq!(snaps[0].asset, "BTC");
        assert_eq!(snaps[0].quota_bound, QuotaBound::Exact);
        assert_eq!(snaps[0].usdt_value, Some(1_125_000.0));
        assert_eq!(snaps[0].source_ts_ms, 1_699_272_487_000);
        assert!((snaps[0].apr.unwrap() - 0.00012 * 365.0).abs() < 1e-12);
        assert_eq!(snaps[1].asset, "ENA");
        assert_eq!(snaps[1].apr, None);
    }

    #[test]
    fn vip_fixed_parses_loanable_catalog_aliases_and_aggregates_sum_qty_min_apr() {
        let loanable = r#"{"total":2,"rows":[{"loanCoin":"btc"},{"coin":"USDT"}]}"#;
        let coins = parse_vip_loanable_coins(200, loanable).unwrap();
        assert_eq!(coins, vec!["BTC".to_string(), "USDT".to_string()]);
        assert!(parse_vip_loanable_coins(200, r#"{"rows":[]}"#).is_err());

        let p1 = r#"{
            "rows": [
                {"loanCoin":"BTC","availableAmount":"15.5","interestRate":"0.065"},
                {"asset":"BTC","supplyAmount":"4.5","annualInterestRate":"0.042"}
            ],
            "total": 2
        }"#;
        let page = parse_vip_fixed_page(200, p1).unwrap();
        assert_eq!(page.total, Some(2));
        let prices = HashMap::from([("BTC".to_string(), 90_000.0)]);
        let snap =
            aggregate_vip_coin_offers("btc", &page.rows, &prices, 1_700_000_000_000).unwrap();
        assert_eq!(snap.asset, "BTC");
        assert!((snap.available - 20.0).abs() < 1e-9);
        assert_eq!(snap.apr, Some(0.042));
        assert_eq!(snap.raw_rate_period, Some(RatePeriod::Annual));

        let empty_snap =
            aggregate_vip_coin_offers("USDT", &[], &HashMap::new(), 1_700_000_000_000).unwrap();
        assert_eq!(empty_snap.available, 0.0);
        assert_eq!(empty_snap.usdt_value, Some(0.0));
        assert_eq!(empty_snap.apr, None);
    }

    #[test]
    fn rejects_error_codes_rate_limits_and_corrupt_floats() {
        let err_1003 = r#"{"code":-1003,"msg":"Too much request weight used"}"#;
        assert!(
            parse_binance_json(200, err_1003)
                .unwrap_err()
                .contains("-1003")
        );
        assert!(
            parse_binance_json(429, err_1003)
                .unwrap_err()
                .contains("429")
        );
        assert!(
            parse_binance_json(418, "IP banned")
                .unwrap_err()
                .contains("418")
        );

        for bad_amt in ["-1.5", "NaN", "inf", "abc"] {
            let inv = format!(r#"{{"assets":{{"BTC":"{bad_amt}"}},"updateTime":1700000000}}"#);
            assert!(
                parse_cross_margin_inventory(200, &inv, &HashMap::new(), &HashMap::new(), 1)
                    .is_err()
            );
        }
        for empty_inv in [
            r#"{"assets":{},"updateTime":1700000000}"#,
            r#"{"assets":{"BTC":"  "},"updateTime":1700000000}"#,
        ] {
            assert!(
                parse_cross_margin_inventory(200, empty_inv, &HashMap::new(), &HashMap::new(), 1)
                    .is_err()
            );
        }
        for bad_rate in ["-0.001", "NaN", "inf"] {
            let r_json = format!(r#"[{{"coin":"BTC","dailyInterest":"{bad_rate}"}}]"#);
            assert!(parse_cross_margin_rates(200, &r_json).is_err());
            let vip_json = format!(
                r#"{{"rows":[{{"loanCoin":"BTC","availableAmount":"10","interestRate":"{bad_rate}"}}]}}"#
            );
            assert!(parse_vip_fixed_page(200, &vip_json).is_err());
        }
    }

    #[tokio::test]
    async fn unconfigured_and_mock_cycle_isolate_per_pool_errors() {
        let client = sign::build_http_client(5, None).unwrap();
        let (tx, mut rx) = mpsc::channel(8);
        run_binance_collector(client.clone(), ApiKeyCreds::default(), 60, tx).await;
        assert!(matches!(
            rx.recv().await,
            Some(CollectorEvent::PoolUnconfigured {
                pool: PoolKind::CrossMargin,
                ..
            })
        ));
        assert!(matches!(
            rx.recv().await,
            Some(CollectorEvent::PoolUnconfigured {
                pool: PoolKind::VipFixed,
                ..
            })
        ));

        let app = Router::new()
            .route(
                EP_TICKER,
                get(|| async { r#"[{"symbol":"BTCUSDT","price":"90000"}]"# }),
            )
            .route(
                EP_INV,
                get(|| async { r#"{"assets":{"BTC":"5"},"updateTime":1700000000}"# }),
            )
            .route(
                EP_RATES,
                get(|| async { r#"[{"coin":"BTC","dailyInterest":"0.0001"}]"# }),
            )
            .route(
                EP_VIP_LOANABLE,
                get(|| async { r#"{"total":1,"rows":[{"loanCoin":"BTC"}]}"# }),
            )
            .route(
                EP_VIP,
                get(|| async { r#"{"code":-1003,"msg":"rate limit"}"# }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let creds = ApiKeyCreds {
            api_key: "k".to_string(),
            api_secret: "s".to_string(),
        };
        let http = BnHttp(&client, &base, &creds);
        let (mut s_cross, mut s_vip) = (Sched::default(), Sched::default());
        let (tx2, mut rx2) = mpsc::channel(8);
        assert!(poll_cross_once(&http, 60_000, &mut s_cross, &tx2).await);
        assert!(poll_vip_once(&http, 60, &mut s_vip, &tx2).await);
        assert!(matches!(
            rx2.recv().await,
            Some(CollectorEvent::PoolBatch {
                pool: PoolKind::CrossMargin,
                ..
            })
        ));
        assert!(matches!(
            rx2.recv().await,
            Some(CollectorEvent::PoolError {
                pool: PoolKind::VipFixed,
                ..
            })
        ));
        assert_eq!(s_cross.fails, 0);
        assert_eq!(s_vip.fails, 1);
    }

    #[tokio::test]
    async fn vip_fixed_discovers_loanable_coins_and_paginates_per_coin() {
        let app = Router::new()
            .route(
                EP_VIP_LOANABLE,
                get(|| async {
                    r#"{"total":3,"rows":[{"loanCoin":"BTC"},{"loanCoin":"SOL"},{"loanCoin":"币安人生"}]}"#
                }),
            )
            .route(
                EP_VIP,
                get(
                    |uri: axum::http::Uri, Query(q): Query<HashMap<String, String>>| async move {
                        let raw_q = uri.query().unwrap_or("");
                        let Some((payload, sig)) = raw_q.rsplit_once("&signature=") else {
                            return r#"{"code":-1022,"msg":"missing sig"}"#.to_string();
                        };
                        if sign::hmac_sha256_hex("s", payload).unwrap() != sig {
                            return r#"{"code":-1022,"msg":"Signature for this request is not valid."}"#
                                .to_string();
                        }
                        let Some(coin) = q.get("loanCoin").map(String::as_str) else {
                            return r#"{"code":-1102,"msg":"Mandatory parameter 'loanCoin' was not sent"}"#
                                .to_string();
                        };
                        if coin != "BTC" {
                            return r#"{"rows":[],"total":0}"#.to_string();
                        }
                        if q.get("current").map(String::as_str) == Some("1") {
                            let rows = vec![
                                r#"{"coin":"BTC","availableAmount":"1","interestRate":"0.06"}"#;
                                100
                            ];
                            format!(r#"{{"rows":[{}],"total":102}}"#, rows.join(","))
                        } else {
                            r#"{"rows":[{"coin":"BTC","availableAmount":"2.5","interestRate":"0.035"},{"coin":"BTC","availableAmount":"1.5","interestRate":"0.05"}],"total":102}"#.to_string()
                        }
                    },
                ),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let client = sign::build_http_client(5, None).unwrap();
        let creds = ApiKeyCreds {
            api_key: "k".to_string(),
            api_secret: "s".to_string(),
        };
        let (tx, _rx) = mpsc::channel(8);
        let snaps = BnHttp(&client, &base, &creds)
            .vip(&HashMap::new(), 1, &tx)
            .await
            .unwrap();
        assert_eq!(snaps.len(), 3);
        assert_eq!(snaps[0].asset, "BTC");
        assert!((snaps[0].available - 104.0).abs() < 1e-9);
        assert_eq!(snaps[0].apr, Some(0.035));
        assert_eq!(snaps[1].asset, "SOL");
        assert_eq!(snaps[1].available, 0.0);
        assert_eq!(snaps[1].apr, None);
        assert_eq!(snaps[2].asset, "币安人生");
        assert_eq!(snaps[2].available, 0.0);
    }
}
