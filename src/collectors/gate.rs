use std::collections::{HashMap, HashSet};

use serde_json::{Map, Value};
use tokio::sync::mpsc;

use crate::collectors::bybit_parse::{PriceMap, RawRate, SnapCtx, first_str, opt_num, req_num};
use crate::collectors::gate_soup::SoupWorker;
use crate::collectors::{Sched, emit_pool, now_ms, sleep_until};
use crate::types::{CollectorEvent, Exchange, PoolKind, PoolSnapshot, RatePeriod};

const GATE_WEB_BASE_URL: &str = "https://www.gate.com";
const GATE_API_BASE_URL: &str = "https://api.gateio.ws";
const EP_COLLATERAL: &str = "/apiw/v2/spot_loan/collateral/asset-borrow-infos";
const EP_SPOT_CURRENCIES: &str = "/api/v4/spot/currencies";
const EP_SPOT_TICKERS: &str = "/api/v4/spot/tickers";
const COLLATERAL_PAGE_LIMIT: usize = 1_000;
const MAX_COLLATERAL_PAGES: u32 = 10;
const DELISTED_CACHE_TTL_MS: u64 = 3_600_000;
const MIN_IMPLIED_PRICE_USDT: f64 = 1.0;
const SOUP_TIMEOUT_SECS: u32 = 15;

struct DelistedCache(HashSet<String>, u64);

struct GateEndpoints<'a> {
    api_client: &'a reqwest::Client,
    soup: &'a SoupWorker,
    api_base: &'a str,
    web_base: &'a str,
    page_limit: usize,
}

#[derive(Debug, Clone, PartialEq)]
pub struct GateCollateralRow {
    pub asset: String,
    pub available: f64,
    pub reported_usdt: Option<f64>,
    pub rate: Option<RawRate>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct GateCollateralPage {
    pub source_ts_ms: u64,
    pub reported_total: Option<usize>,
    pub rows: Vec<GateCollateralRow>,
}

fn parse_json_body(code: u16, raw: &str, ep: &str) -> Result<Value, String> {
    let head: String = raw.trim().chars().take(120).collect();
    if code == 429 {
        return Err(format!("gate HTTP 429 rate limit ({ep}): {head}"));
    }
    serde_json::from_str(raw).map_err(|e| format!("gate HTTP {code} ({ep}) bad JSON ({e}): {head}"))
}

fn parse_http_array(code: u16, raw: &str, ep: &str) -> Result<Vec<Value>, String> {
    let val = parse_json_body(code, raw, ep)?;
    if !(200..300).contains(&code) {
        return Err(format!("gate HTTP {code} ({ep})"));
    }
    match val {
        Value::Array(arr) => Ok(arr),
        _ => Err(format!("gate {ep} response must be array")),
    }
}

pub fn parse_gate_delisted_coins(status: u16, raw_json: &str) -> Result<HashSet<String>, String> {
    let arr = parse_http_array(status, raw_json, "spot/currencies")?;
    if arr.is_empty() {
        return Err("gate spot/currencies returned empty list".to_string());
    }
    let mut delisted = HashSet::new();
    for item in &arr {
        let obj = item.as_object().ok_or("gate currency row must be object")?;
        let sym = first_str(obj, &["currency"]).ok_or("gate spot/currencies missing currency")?;
        let flag = obj
            .get("delisted")
            .and_then(Value::as_bool)
            .ok_or_else(|| format!("gate spot/currencies {sym} missing boolean delisted"))?;
        if flag {
            delisted.insert(sym.to_ascii_uppercase());
        }
    }
    Ok(delisted)
}

pub fn parse_gate_tickers(status: u16, raw_json: &str) -> Result<PriceMap, String> {
    let arr = parse_http_array(status, raw_json, "spot/tickers")?;
    let mut prices = HashMap::with_capacity(arr.len());
    for obj in arr.iter().filter_map(Value::as_object) {
        if let Some(base) = first_str(obj, &["currency_pair"]).and_then(|s| s.strip_suffix("_USDT"))
            && !base.trim().is_empty()
            && let Ok(price) = req_num(obj.get("last"))
            && price > 0.0
        {
            prices.insert(base.trim().to_ascii_uppercase(), price);
        }
    }
    Ok(prices)
}

fn extract_gate_rate(asset: &str, obj: &Map<String, Value>) -> Result<Option<RawRate>, String> {
    for (key, period) in [
        ("borrow_rate_year", RatePeriod::Annual),
        ("borrow_rate_hour", RatePeriod::Hourly),
    ] {
        if let Some(r) = opt_num(obj.get(key)).map_err(|e| format!("gate {asset} {key}: {e}"))? {
            period
                .to_apr(r)
                .ok_or_else(|| format!("gate {asset} non-finite {key}"))?;
            return Ok(Some((r, period)));
        }
    }
    Ok(None)
}

fn parse_collateral_row(item: &Value) -> Result<GateCollateralRow, String> {
    let obj = item.as_object().ok_or("gate row must be object")?;
    let asset = first_str(obj, &["asset"])
        .ok_or("gate collateral row missing asset")?
        .to_ascii_uppercase();
    let available = req_num(obj.get("borrow_available"))
        .map_err(|e| format!("gate {asset} borrow_available: {e}"))?;
    let reported_usdt = opt_num(obj.get("borrow_available_usdt"))
        .map_err(|e| format!("gate {asset} borrow_available_usdt: {e}"))?;
    Ok(GateCollateralRow {
        rate: extract_gate_rate(&asset, obj)?,
        asset,
        available,
        reported_usdt,
    })
}

pub fn parse_gate_collateral_page(
    status: u16,
    raw_json: &str,
    fb_ts_ms: u64,
) -> Result<GateCollateralPage, String> {
    let val = parse_json_body(status, raw_json, "collateral")?;
    let obj = val.as_object().ok_or("gate collateral must be object")?;
    let code = obj
        .get("code")
        .and_then(Value::as_i64)
        .ok_or("gate collateral missing code")?;
    if code != 200 {
        let msg = first_str(obj, &["message"]).unwrap_or_default();
        return Err(format!("gate collateral error code {code}: {msg}"));
    }
    if !(200..300).contains(&status) {
        return Err(format!("gate HTTP {status} (collateral)"));
    }
    let ts_opt = obj.get("timestamp").and_then(Value::as_u64);
    let source_ts_ms = ts_opt
        .filter(|&t| t > 0 && i64::try_from(t).is_ok())
        .unwrap_or(fb_ts_ms);
    let data = obj
        .get("data")
        .and_then(Value::as_object)
        .ok_or("gate collateral missing data")?;
    let reported_total = data
        .get("total")
        .and_then(Value::as_u64)
        .and_then(|n| usize::try_from(n).ok());
    let list = data
        .get("list")
        .and_then(Value::as_array)
        .ok_or("gate collateral missing data.list")?;
    let rows = list
        .iter()
        .map(parse_collateral_row)
        .collect::<Result<_, _>>()?;
    Ok(GateCollateralPage {
        source_ts_ms,
        reported_total,
        rows,
    })
}

fn usable_implied_price(avail: f64, reported_usdt: Option<f64>) -> Option<(f64, f64)> {
    let val = reported_usdt.filter(|&v| v.is_finite() && v >= MIN_IMPLIED_PRICE_USDT)?;
    if !avail.is_finite() || avail <= 0.0 {
        return None;
    }
    let price = val / avail;
    (price.is_finite() && price > 0.0).then_some((price, val))
}

pub fn build_gate_snapshots(
    pages: &[GateCollateralPage],
    delisted: &HashSet<String>,
    spot: &PriceMap,
) -> Result<Vec<PoolSnapshot>, String> {
    let (mut seen, mut out) = (HashSet::new(), Vec::new());
    for page in pages {
        let ctx = SnapCtx(Exchange::Gate, PoolKind::Margin, spot, page.source_ts_ms);
        for row in &page.rows {
            if delisted.contains(&row.asset) || !seen.insert(row.asset.clone()) {
                continue;
            }
            let mut snap = ctx.build(row.asset.clone(), row.available, row.rate);
            if !row.asset.eq_ignore_ascii_case("USDT")
                && let Some((price, val)) = usable_implied_price(row.available, row.reported_usdt)
            {
                (snap.usdt_price, snap.usdt_value) = (Some(price), Some(val));
            }
            out.push(snap);
        }
    }
    if out.is_empty() {
        return Err("gate collateral returned empty catalog".to_string());
    }
    if !out.iter().any(|s| s.apr.is_some()) {
        return Err("gate collateral missing all APR values".to_string());
    }
    out.sort_by(|a, b| a.asset.cmp(&b.asset));
    Ok(out)
}

impl GateEndpoints<'_> {
    async fn get_api(&self, path: &str) -> Result<(u16, String), String> {
        let url = format!("{}{path}", self.api_base);
        let req = self
            .api_client
            .get(&url)
            .header("Accept", "application/json");
        let resp = req.send().await.map_err(|e| format!("gate ({url}): {e}"))?;
        let status = resp.status().as_u16();
        resp.text()
            .await
            .map(|b| (status, b))
            .map_err(|e| format!("gate body ({url}): {e}"))
    }

    async fn resolve_delisted<'a>(
        &self,
        cache: &'a mut Option<DelistedCache>,
        ts_ms: u64,
    ) -> Result<&'a HashSet<String>, String> {
        if !cache
            .as_ref()
            .is_some_and(|c| ts_ms.saturating_sub(c.1) < DELISTED_CACHE_TTL_MS)
        {
            let fetched = self.get_api(EP_SPOT_CURRENCIES).await;
            match fetched.and_then(|(s, b)| parse_gate_delisted_coins(s, &b)) {
                Ok(coins) => *cache = Some(DelistedCache(coins, ts_ms)),
                Err(err) if cache.is_none() => {
                    return Err(format!("cold-start delisted filter failed: {err}"));
                }
                Err(_) => {}
            }
        }
        cache
            .as_ref()
            .map(|c| &c.0)
            .ok_or_else(|| "missing delisted cache".to_string())
    }

    async fn fetch_pages(&self, ts_ms: u64) -> Result<Vec<GateCollateralPage>, String> {
        let (limit, base) = (self.page_limit.max(1), self.web_base);
        let (mut pages, mut seen, mut last_total) = (Vec::new(), HashSet::new(), None);
        for page_no in 1..=MAX_COLLATERAL_PAGES {
            let url = format!(
                "{base}{EP_COLLATERAL}?page={page_no}&limit={limit}&asset=&sub_website_id=0"
            );
            let (status, body) = self.soup.get(&url).await?;
            let page = parse_gate_collateral_page(status, &body, ts_ms)?;
            if page_no == 1 && page.rows.is_empty() {
                return Err("gate collateral page 1 returned empty list".to_string());
            }
            let new_cnt = page
                .rows
                .iter()
                .filter(|r| seen.insert(r.asset.clone()))
                .count();
            let page_len = page.rows.len();
            last_total = page.reported_total.or(last_total);
            pages.push(page);
            let done = last_total
                .filter(|&t| t > 0)
                .map_or(new_cnt == 0 || page_len < limit, |t| {
                    seen.len() >= t || new_cnt == 0
                });
            if done {
                break;
            }
        }
        if let Some(t) = last_total.filter(|&t| seen.len() < t) {
            return Err(format!(
                "gate incomplete catalog: got {} of {t} assets",
                seen.len()
            ));
        }
        Ok(pages)
    }

    async fn fetch_pool(
        &self,
        cache: &mut Option<DelistedCache>,
    ) -> Result<Vec<PoolSnapshot>, String> {
        let ts_ms = now_ms();
        let delisted = self.resolve_delisted(cache, ts_ms).await?;
        let pages = self.fetch_pages(ts_ms).await?;
        let need_spot = pages.iter().flat_map(|p| &p.rows).any(|r| {
            !delisted.contains(&r.asset)
                && !r.asset.eq_ignore_ascii_case("USDT")
                && usable_implied_price(r.available, r.reported_usdt).is_none()
        });
        let prices = if need_spot {
            self.get_api(EP_SPOT_TICKERS)
                .await
                .and_then(|(s, b)| parse_gate_tickers(s, &b))
                .unwrap_or_default()
        } else {
            HashMap::new()
        };
        build_gate_snapshots(&pages, delisted, &prices)
    }
}

pub async fn run_gate_collector(
    client: reqwest::Client,
    proxy_url: Option<String>,
    poll_interval_secs: u64,
    tx: mpsc::Sender<CollectorEvent>,
) {
    let soup = SoupWorker::spawn(SOUP_TIMEOUT_SECS, proxy_url.as_deref());
    let ep = GateEndpoints {
        api_client: &client,
        soup: &soup,
        api_base: GATE_API_BASE_URL,
        web_base: GATE_WEB_BASE_URL,
        page_limit: COLLATERAL_PAGE_LIMIT,
    };
    let iv_ms = poll_interval_secs.max(1).saturating_mul(1_000);
    let (mut sched, mut delisted) = (Sched::default(), None);
    let target = (Exchange::Gate, PoolKind::Margin);
    while !tx.is_closed() {
        let t0 = now_ms();
        if t0 >= sched.next_ms {
            let res = ep.fetch_pool(&mut delisted).await;
            if !emit_pool(&tx, target, &mut sched, (t0, iv_ms), res).await {
                break;
            }
        }
        sleep_until(sched.next_ms).await;
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use axum::Router;
    use axum::extract::Query;
    use axum::http::StatusCode;
    use axum::routing::get;

    use super::*;
    use crate::sign;

    async fn poll_once(
        ep: &GateEndpoints<'_>,
        cache: &mut Option<DelistedCache>,
        tx: &mpsc::Sender<CollectorEvent>,
    ) -> bool {
        let (t0, mut s) = (now_ms(), Sched::default());
        let res = ep.fetch_pool(cache).await;
        emit_pool(
            tx,
            (Exchange::Gate, PoolKind::Margin),
            &mut s,
            (t0, 60_000),
            res,
        )
        .await
    }

    #[test]
    fn parses_delisted_coins_and_spot_tickers() {
        let raw = r#"[
            {"currency":"BTC","delisted":false,"category":[]},
            {"currency":"CRCLX","delisted":false,"category":["stocks","xstocks"]},
            {"currency":"NVDAON","delisted":false,"category":["stocks","ondo-stocks"]},
            {"currency":"ftm","delisted":true,"category":[]},
            {"currency":"EOS","delisted":true,"category":[]}
        ]"#;
        let delisted = parse_gate_delisted_coins(200, raw).unwrap();
        assert_eq!(
            delisted,
            HashSet::from(["FTM".to_string(), "EOS".to_string()])
        );

        let tickers_json = r#"[
            {"currency_pair":"AVAX_USDT","last":"38.5"},
            {"currency_pair":"ETH_USDT","last":"3000.0"},
            {"currency_pair":"DEAD_USDT","last":"0"},
            {"currency_pair":"ETH_BTC","last":"0.03"}
        ]"#;
        let spot = parse_gate_tickers(200, tickers_json).unwrap();
        assert_eq!((spot.len(), spot["AVAX"], spot["ETH"]), (2, 38.5, 3_000.0));
    }

    #[test]
    fn builds_snapshots_guarding_depleted_dust_subnormal_and_timestamp_overflow() {
        let spot = HashMap::from([
            ("AVAX".to_string(), 38.5),
            ("ETH".to_string(), 3_000.0),
            ("NEAR".to_string(), 9.99),
            ("SUB".to_string(), 12.0),
        ]);
        let collateral_json = r#"{
            "timestamp": 18446744073709551615,
            "code": 200,
            "message": "Success",
            "data": {
                "total": 0,
                "list": [
                    {"asset":"USDT","borrow_available":"100000","borrow_available_usdt":"100000","borrow_rate_year":"0.03504"},
                    {"asset":"NEAR","borrow_available":"1000","borrow_available_usdt":"2650","borrow_rate_year":"0.0320616"},
                    {"asset":"CRCLX","borrow_available":"500","borrow_available_usdt":"22500","borrow_rate_hour":"0.00001","borrow_rate_year":""},
                    {"asset":"AVAX","borrow_available":"0","borrow_available_usdt":"0","borrow_rate_year":"4.9932"},
                    {"asset":"ETH","borrow_available":"0.00000001","borrow_available_usdt":"0.01","borrow_rate_year":"0.02"},
                    {"asset":"SUB","borrow_available":"1e-310","borrow_available_usdt":"10","borrow_rate_year":"0.02"},
                    {"asset":"FTM","borrow_available":"0","borrow_available_usdt":"0","borrow_rate_year":"0.0876"}
                ]
            }
        }"#;
        let page = parse_gate_collateral_page(200, collateral_json, 777).unwrap();
        assert_eq!(page.source_ts_ms, 777);
        let snaps =
            build_gate_snapshots(&[page], &HashSet::from(["FTM".to_string()]), &spot).unwrap();
        assert_eq!(snaps.len(), 6);
        assert_eq!(
            (snaps[0].asset.as_str(), snaps[0].usdt_price),
            ("AVAX", Some(38.5))
        );
        assert_eq!(
            (snaps[1].asset.as_str(), snaps[1].usdt_price),
            ("CRCLX", Some(45.0))
        );
        // Dust ETH (1e-8, $0.01 rounded) falls back to true $3,000 spot instead of $1M/ETH blow-up
        assert_eq!(
            (snaps[2].asset.as_str(), snaps[2].usdt_price),
            ("ETH", Some(3_000.0))
        );
        assert_eq!(
            (snaps[3].asset.as_str(), snaps[3].usdt_price),
            ("NEAR", Some(2.65))
        );
        // Subnormal 1e-310 overflow falls back to $12.0 spot
        assert_eq!(
            (snaps[4].asset.as_str(), snaps[4].usdt_price),
            ("SUB", Some(12.0))
        );
        assert_eq!(
            (snaps[5].asset.as_str(), snaps[5].usdt_price),
            ("USDT", Some(1.0))
        );
    }

    #[test]
    fn rejects_error_codes_schema_drift_and_dirty_numbers() {
        assert!(
            parse_gate_collateral_page(429, "too many", 1)
                .unwrap_err()
                .contains("429")
        );
        let err_code = parse_gate_collateral_page(200, r#"{"code":-1,"message":"bad"}"#, 1);
        assert!(err_code.unwrap_err().contains("-1"));
        for bad_cur in ["[]", r#"[{"currency":"BTC"}]"#, r#"[{"delisted":false}]"#] {
            assert!(parse_gate_delisted_coins(200, bad_cur).is_err());
        }
        for bad_num in ["", "-0.01", "NaN", "inf", "-inf", "abc"] {
            let body = format!(
                r#"{{"code":200,"data":{{"list":[{{"asset":"BTC","borrow_available":"{bad_num}","borrow_rate_year":"0.01"}}]}}}}"#
            );
            assert!(parse_gate_collateral_page(200, &body, 1).is_err());
        }
        for bad_rate in ["-0.001", "NaN", "inf"] {
            let body = format!(
                r#"{{"code":200,"data":{{"list":[{{"asset":"BTC","borrow_available":"10","borrow_rate_year":"{bad_rate}"}}]}}}}"#
            );
            assert!(parse_gate_collateral_page(200, &body, 1).is_err());
        }
        let no_apr = parse_gate_collateral_page(
            200,
            r#"{"code":200,"data":{"list":[{"asset":"BTC","borrow_available":"10","borrow_available_usdt":"900000"}]}}"#,
            1,
        )
        .unwrap();
        assert!(build_gate_snapshots(&[no_apr], &HashSet::new(), &HashMap::new()).is_err());
    }

    #[cfg(target_os = "linux")]
    async fn spawn_gate_mock(
        fail_cur: Arc<AtomicBool>,
        truncate_pages: Arc<AtomicBool>,
        cur_hits: Arc<AtomicUsize>,
        col_hits: Arc<AtomicUsize>,
    ) -> String {
        let app = Router::new()
            .route(
                EP_SPOT_CURRENCIES,
                get(move || {
                    let (fc, ch) = (fail_cur.clone(), cur_hits.clone());
                    async move {
                        ch.fetch_add(1, Ordering::Relaxed);
                        if fc.load(Ordering::Relaxed) {
                            (StatusCode::INTERNAL_SERVER_ERROR, "currencies down")
                        } else {
                            (
                                StatusCode::OK,
                                r#"[{"currency":"BTC","delisted":false},{"currency":"NEAR","delisted":false},{"currency":"AVAX","delisted":false},{"currency":"FTM","delisted":true}]"#,
                            )
                        }
                    }
                }),
            )
            .route(
                EP_SPOT_TICKERS,
                get(|| async { r#"[{"currency_pair":"AVAX_USDT","last":"35.0"}]"# }),
            )
            .route(
                EP_COLLATERAL,
                get(move |Query(q): Query<HashMap<String, String>>| {
                    let (lh, tp) = (col_hits.clone(), truncate_pages.clone());
                    async move {
                        lh.fetch_add(1, Ordering::Relaxed);
                        if q.get("page").map(String::as_str).unwrap_or("1") == "1" || tp.load(Ordering::Relaxed) {
                            r#"{"timestamp":1700000001000,"code":200,"data":{"total":4,"list":[
                                {"asset":"BTC","borrow_available":"10","borrow_available_usdt":"900000","borrow_rate_year":"0.01"},
                                {"asset":"FTM","borrow_available":"0","borrow_available_usdt":"0","borrow_rate_year":"0.04"}
                            ]}}"#
                        } else {
                            r#"{"timestamp":1700000002000,"code":200,"data":{"total":4,"list":[
                                {"asset":"BTC","borrow_available":"999","borrow_available_usdt":"999","borrow_rate_year":"0.01"},
                                {"asset":"FTM","borrow_available":"0","borrow_available_usdt":"0","borrow_rate_year":"0.04"},
                                {"asset":"NEAR","borrow_available":"100","borrow_available_usdt":"300","borrow_rate_year":"0.03"},
                                {"asset":"AVAX","borrow_available":"0","borrow_available_usdt":"0","borrow_rate_year":"0.5"}
                            ]}}"#
                        }
                    }
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        base
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn handles_cold_start_ttl_clamped_limit_and_rejects_partial_catalog() {
        let fail_cur = Arc::new(AtomicBool::new(true));
        let truncate_pages = Arc::new(AtomicBool::new(false));
        let cur_hits = Arc::new(AtomicUsize::new(0));
        let col_hits = Arc::new(AtomicUsize::new(0));
        let base = spawn_gate_mock(
            fail_cur.clone(),
            truncate_pages.clone(),
            cur_hits.clone(),
            col_hits.clone(),
        )
        .await;

        let client = sign::build_http_client(5, None).unwrap();
        let soup = SoupWorker::spawn(5, None);
        // page_limit=1000 while server clamps page 1 to 2 rows with total=4 -> must still paginate page 2!
        let ep = GateEndpoints {
            api_client: &client,
            soup: &soup,
            api_base: &base,
            web_base: &base,
            page_limit: 1_000,
        };
        let mut cache = None;
        let (tx, mut rx) = mpsc::channel(8);

        assert!(poll_once(&ep, &mut cache, &tx).await);
        assert_eq!(
            (
                cur_hits.load(Ordering::Relaxed),
                col_hits.load(Ordering::Relaxed)
            ),
            (1, 0)
        );
        assert!(matches!(
            rx.recv().await.unwrap(),
            CollectorEvent::PoolError { .. }
        ));

        fail_cur.store(false, Ordering::Relaxed);
        assert!(poll_once(&ep, &mut cache, &tx).await);
        assert_eq!(
            (
                cur_hits.load(Ordering::Relaxed),
                col_hits.load(Ordering::Relaxed)
            ),
            (2, 2)
        );
        match rx.recv().await.unwrap() {
            CollectorEvent::PoolBatch { snapshots, .. } => assert_eq!(snapshots.len(), 3),
            other => panic!("expected PoolBatch, got {other:?}"),
        }

        // Server gets stuck repeating page 1 (2 of 4 total assets) -> emits PoolError instead of destructive partial PoolBatch!
        truncate_pages.store(true, Ordering::Relaxed);
        assert!(poll_once(&ep, &mut cache, &tx).await);
        assert_eq!(cur_hits.load(Ordering::Relaxed), 2);
        match rx.recv().await.unwrap() {
            CollectorEvent::PoolError { message, .. } => {
                assert!(message.contains("incomplete"), "{message}")
            }
            other => panic!("expected incomplete PoolError, got {other:?}"),
        }
    }
}
