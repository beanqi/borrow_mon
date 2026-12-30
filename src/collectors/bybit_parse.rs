use std::collections::{BTreeMap, BTreeSet, HashMap};

use serde_json::{Map, Value};

use crate::collectors::paced_delay_ms;
use crate::sign;
use crate::types::{
    Exchange, PoolKind, PoolSnapshot, QuotaBound, RatePeriod, estimate_usdt_value,
    parse_non_neg_f64, parse_opt_rate,
};

pub const BYBIT_RECV_WINDOW: &str = "10000";
const QTY_KEYS: &[&str] = &["availableInventory", "qty", "orderQty"];
const FLEX_QTY_KEYS: &[&str] = &["flexibleAvailableInventory", "availableInventory"];
const RATE_KEYS: &[&str] = &["annualRate", "annualizedInterestRate", "apy"];
const FLEX_RATE_KEYS: &[&str] = &["flexibleAnnualizedInterestRate", "annualizedInterestRate"];
pub(crate) type PriceMap = HashMap<String, f64>;
pub(crate) type RawRate = (f64, RatePeriod);
type BybitRes<T> = Result<T, BybitError>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BybitError {
    RateLimited(String),
    Api(String),
}

impl BybitError {
    pub fn into_message(self) -> String {
        match self {
            Self::RateLimited(m) | Self::Api(m) => m,
        }
    }
    pub const fn is_rate_limited(&self) -> bool {
        matches!(self, Self::RateLimited(_))
    }
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct LoanableDiscovery {
    pub flex_coins: BTreeMap<String, Option<f64>>,
    pub fixed_coins: Vec<String>,
}

#[derive(Clone, Copy)]
pub(crate) struct SnapCtx<'a>(pub Exchange, pub PoolKind, pub &'a PriceMap, pub u64);

impl SnapCtx<'_> {
    pub(crate) fn build(self, asset: String, avail: f64, rate: Option<RawRate>) -> PoolSnapshot {
        let apr = rate.and_then(|(r, p)| p.to_apr(r));
        let (usdt_price, usdt_value) = estimate_usdt_value(&asset, avail, self.2);
        let valid_r = apr.and(rate);
        PoolSnapshot {
            exchange: self.0,
            pool: self.1,
            asset,
            available: avail,
            quota_bound: QuotaBound::Exact,
            usdt_price,
            usdt_value,
            apr,
            raw_rate: valid_r.map(|(r, _)| r),
            raw_rate_period: valid_r.map(|(_, p)| p),
            source_ts_ms: self.3,
        }
    }
}

fn api_err(msg: impl Into<String>) -> BybitError {
    BybitError::Api(msg.into())
}

fn obj_of(val: &Value) -> BybitRes<&Map<String, Value>> {
    val.as_object()
        .ok_or_else(|| api_err("expected JSON object"))
}

pub(crate) fn first_val<'a>(obj: &'a Map<String, Value>, keys: &[&str]) -> Option<&'a Value> {
    keys.iter()
        .find_map(|k| obj.get(*k).filter(|v| !v.is_null()))
}

pub(crate) fn first_str<'a>(obj: &'a Map<String, Value>, keys: &[&str]) -> Option<&'a str> {
    first_val(obj, keys)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

pub(crate) fn req_num(val: Option<&Value>) -> Result<f64, String> {
    match val {
        Some(Value::String(s)) => parse_non_neg_f64(s),
        Some(Value::Number(n)) => parse_non_neg_f64(&n.to_string()),
        _ => Err("missing or invalid numeric field".into()),
    }
}

pub(crate) fn opt_num(val: Option<&Value>) -> Result<Option<f64>, String> {
    match val {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => parse_opt_rate(s),
        Some(Value::Number(n)) => parse_opt_rate(&n.to_string()),
        Some(_) => Err("invalid rate field".into()),
    }
}

pub(crate) fn collect_usdt_prices(arr: &[Value], price_key: &str) -> PriceMap {
    let mut prices = HashMap::with_capacity(arr.len());
    for obj in arr.iter().filter_map(Value::as_object) {
        if let Some(sym) = first_str(obj, &["symbol"]).and_then(|s| s.strip_suffix("USDT"))
            && !sym.trim().is_empty()
            && let Ok(p) = req_num(obj.get(price_key))
            && p > 0.0
        {
            prices.insert(sym.trim().to_ascii_uppercase(), p);
        }
    }
    prices
}

fn as_bool(val: Option<&Value>) -> bool {
    match val {
        Some(Value::Bool(b)) => *b,
        Some(Value::String(s)) => s.trim().eq_ignore_ascii_case("true") || s.trim() == "1",
        Some(Value::Number(n)) => n.as_i64() == Some(1),
        _ => false,
    }
}

fn accumulate_offer(acc: &mut (f64, Option<f64>), obj: &Map<String, Value>) -> BybitRes<()> {
    acc.0 += req_num(first_val(obj, QTY_KEYS)).map_err(api_err)?;
    (!acc.0.is_finite())
        .then(|| api_err("offer qty overflow"))
        .map_or(Ok(()), Err)?;
    let rv = first_val(obj, RATE_KEYS).or_else(|| obj.get("interestRate"));
    if let Some(r) = opt_num(rv).map_err(api_err)? {
        RatePeriod::Annual
            .to_apr(r)
            .ok_or_else(|| api_err("invalid annual rate"))?;
        acc.1 = Some(acc.1.map_or(r, |cur| cur.min(r)));
    }
    Ok(())
}

pub fn spot_margin_flex_delay_ms(poll_secs: u64, coin_count: usize) -> u64 {
    paced_delay_ms(poll_secs, coin_count, 165)
}

pub fn bybit_5rps_delay_ms(poll_secs: u64, coin_count: usize) -> u64 {
    paced_delay_ms(poll_secs, coin_count, 260)
}

pub fn build_bybit_signature(ts: u64, key: &str, sec: &str, q: &str) -> BybitRes<String> {
    let msg = format!("{ts}{}{BYBIT_RECV_WINDOW}{q}", key.trim());
    sign::hmac_sha256_hex(sec.trim(), &msg).map_err(api_err)
}

pub fn extract_bybit_result(code: u16, body: &str) -> BybitRes<Value> {
    if code == 429 {
        return Err(BybitError::RateLimited("bybit HTTP 429 rate limit".into()));
    }
    let mut v: Value = serde_json::from_str(body).map_err(|e| api_err(format!("JSON err: {e}")))?;
    let rc_v = v.get("retCode");
    let rc = rc_v
        .and_then(|x| x.as_i64().or_else(|| x.as_str()?.trim().parse().ok()))
        .ok_or_else(|| api_err("no retCode"))?;
    let msg = v.get("retMsg").and_then(Value::as_str).unwrap_or("unknown");
    if rc == 10006 || rc == 10018 {
        return Err(BybitError::RateLimited(format!(
            "bybit retCode {rc}: {msg}"
        )));
    }
    if rc != 0 || !(200..300).contains(&code) {
        return Err(api_err(format!("bybit err {code}/{rc}: {msg}")));
    }
    v.get_mut("result")
        .map(Value::take)
        .ok_or_else(|| api_err("missing result"))
}

fn extract_list(code: u16, body: &str) -> BybitRes<Vec<Value>> {
    let mut res = extract_bybit_result(code, body)?;
    match res.get_mut("list").map(Value::take) {
        Some(Value::Array(arr)) => Ok(arr),
        _ => Err(api_err("missing result.list array")),
    }
}

pub fn parse_spot_tickers(code: u16, body: &str) -> BybitRes<PriceMap> {
    Ok(collect_usdt_prices(&extract_list(code, body)?, "lastPrice"))
}

pub fn parse_spot_margin_data(c: u16, b: &str) -> BybitRes<BTreeMap<String, Option<f64>>> {
    let res = extract_bybit_result(c, b)?;
    let vip = res
        .get("vipCoinList")
        .and_then(Value::as_array)
        .ok_or_else(|| api_err("no vipCoinList"))?;
    let first = vip.first().ok_or_else(|| api_err("empty vipCoinList"))?;
    let list = first
        .get("list")
        .and_then(Value::as_array)
        .ok_or_else(|| api_err("no vip list"))?;
    let mut out = BTreeMap::new();
    for item in list {
        let obj = obj_of(item)?;
        if as_bool(obj.get("borrowable"))
            && let Some(coin) = first_str(obj, &["currency", "coin"])
        {
            let h = opt_num(obj.get("hourlyBorrowRate")).map_err(api_err)?;
            if h.is_some_and(|r| RatePeriod::Hourly.to_apr(r).is_none()) {
                return Err(api_err("overflow hourlyBorrowRate"));
            }
            out.insert(coin.to_ascii_uppercase(), h);
        }
    }
    if out.is_empty() {
        return Err(api_err("empty spot-margin catalog"));
    }
    Ok(out)
}

pub fn parse_loanable_data(code: u16, body: &str) -> BybitRes<LoanableDiscovery> {
    let list = extract_list(code, body)?;
    let (mut flex_coins, mut fixed) = (BTreeMap::new(), BTreeSet::new());
    for item in &list {
        let obj = obj_of(item)?;
        if let Some(raw) = first_str(obj, &["currency", "coin"]) {
            let coin = raw.to_ascii_uppercase();
            let r = opt_num(obj.get("flexibleAnnualizedInterestRate")).map_err(api_err)?;
            if r.is_some_and(|v| RatePeriod::Annual.to_apr(v).is_none()) {
                return Err(api_err("invalid flex rate"));
            }
            if as_bool(obj.get("flexibleBorrowable")) {
                flex_coins.insert(coin.clone(), r);
            }
            if as_bool(obj.get("fixedBorrowable")) {
                fixed.insert(coin);
            }
        }
    }
    if flex_coins.is_empty() && fixed.is_empty() {
        return Err(api_err("empty loanable-data catalog"));
    }
    Ok(LoanableDiscovery {
        flex_coins,
        fixed_coins: fixed.into_iter().collect(),
    })
}

pub fn parse_loan_flex_inventory(code: u16, body: &str) -> BybitRes<(f64, Option<f64>)> {
    let res = extract_bybit_result(code, body)?;
    let target = res
        .get("list")
        .and_then(|v| v.as_array()?.first())
        .unwrap_or(&res);
    let obj = obj_of(target)?;
    let avail = req_num(first_val(obj, FLEX_QTY_KEYS)).map_err(api_err)?;
    let row_r = opt_num(first_val(obj, FLEX_RATE_KEYS)).map_err(api_err)?;
    if row_r.is_some_and(|r| RatePeriod::Annual.to_apr(r).is_none()) {
        return Err(api_err("invalid flex rate"));
    }
    Ok((avail, row_r))
}

pub fn parse_borrow_order_quote(
    c: u16,
    b: &str,
    target: (PoolKind, &str),
    spot: &PriceMap,
    ts: u64,
) -> BybitRes<PoolSnapshot> {
    let res = extract_bybit_result(c, b)?;
    let list = match res.get("list") {
        None | Some(Value::Null) => &[][..],
        Some(Value::Array(arr)) => arr.as_slice(),
        Some(_) => return Err(api_err("quote list must be array")),
    };
    let mut acc = (0.0_f64, None);
    for item in list {
        accumulate_offer(&mut acc, obj_of(item)?)?;
    }
    let ctx = SnapCtx(Exchange::Bybit, target.0, spot, ts);
    let name = target.1.trim().to_ascii_uppercase();
    Ok(ctx.build(name, acc.0, acc.1.map(|r| (r, RatePeriod::Annual))))
}

pub fn parse_spot_margin_flex_amount(code: u16, body: &str) -> BybitRes<f64> {
    let res = extract_bybit_result(code, body)?;
    let target = res
        .get("list")
        .and_then(|v| v.as_array()?.first())
        .unwrap_or(&res);
    req_num(first_val(obj_of(target)?, FLEX_QTY_KEYS)).map_err(api_err)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn signature_and_pacing_formula_match_spec() {
        let sig =
            build_bybit_signature(1_700_000_000_000, " keyA ", " secB ", "currency=BTC").unwrap();
        let expected = sign::hmac_sha256_hex("secB", "1700000000000keyA10000currency=BTC").unwrap();
        assert_eq!(sig, expected);
        assert_eq!(spot_margin_flex_delay_ms(60, 200), 210);
        assert_eq!(spot_margin_flex_delay_ms(60, 350), 165);
        assert_eq!(spot_margin_flex_delay_ms(15, 100), 165);
        assert_eq!(bybit_5rps_delay_ms(60, 100), 420);
        assert_eq!(bybit_5rps_delay_ms(60, 227), 260);
    }

    #[test]
    fn spot_tickers_and_margin_discovery_handle_empty_rates_and_non_borrowable() {
        let ticker_json = r#"{"retCode":0,"retMsg":"OK","result":{"list":[
            {"symbol":"BTCUSDT","lastPrice":"94500.5"},
            {"symbol":"SOLUSDT","lastPrice":"0"},
            {"symbol":"ETHBTC","lastPrice":"0.03"}
        ]}}"#;
        let prices = parse_spot_tickers(200, ticker_json).unwrap();
        assert_eq!(prices.len(), 1);
        assert_eq!(prices.get("BTC"), Some(&94_500.5));

        let margin_json = r#"{"retCode":0,"retMsg":"OK","result":{"vipCoinList":[{"vipLevel":"No VIP","list":[
            {"currency":"BTC","borrowable":true,"hourlyBorrowRate":"0.00001"},
            {"currency":"ENA","borrowable":true,"hourlyBorrowRate":""},
            {"currency":"LUNA","borrowable":false,"hourlyBorrowRate":"0.0005"}
        ]}]}}"#;
        let discovered = parse_spot_margin_data(200, margin_json).unwrap();
        assert_eq!(discovered.len(), 2);
        assert_eq!(discovered.get("BTC"), Some(&Some(0.00001)));
        assert_eq!(discovered.get("ENA"), Some(&None));
    }

    #[test]
    fn loanable_data_and_crypto_loan_flex_merge_rates() {
        let loanable_json = r#"{"retCode":0,"retMsg":"OK","result":{"list":[
            {"currency":"USDT","flexibleBorrowable":true,"fixedBorrowable":true,"flexibleAnnualizedInterestRate":"0.068"},
            {"currency":"BTC","flexibleBorrowable":true,"fixedBorrowable":false,"flexibleAnnualizedInterestRate":""},
            {"currency":"ETH","flexibleBorrowable":false,"fixedBorrowable":true,"flexibleAnnualizedInterestRate":""}
        ]}}"#;
        let disc = parse_loanable_data(200, loanable_json).unwrap();
        assert_eq!(
            disc.fixed_coins,
            vec!["ETH".to_string(), "USDT".to_string()]
        );
        assert_eq!(disc.flex_coins.len(), 2);
        assert_eq!(disc.flex_coins.get("USDT"), Some(&Some(0.068)));
        assert_eq!(disc.flex_coins.get("BTC"), Some(&None));

        let usdt_inv = r#"{"retCode":0,"retMsg":"ok","result":{"currency":"USDT","availableInventory":"2500000.5","updateTime":1700000000000}}"#;
        let (avail, row_r) = parse_loan_flex_inventory(200, usdt_inv).unwrap();
        assert_eq!(avail, 2_500_000.5);
        assert_eq!(row_r, None);
        let rate = disc.flex_coins["USDT"].or(row_r);
        let ctx = SnapCtx(
            Exchange::Bybit,
            PoolKind::CryptoLoanFlex,
            &HashMap::new(),
            1,
        );
        let snap = ctx.build(
            "USDT".to_string(),
            avail,
            rate.map(|r| (r, RatePeriod::Annual)),
        );
        assert_eq!(snap.apr, Some(0.068));
        assert_eq!(snap.usdt_value, Some(2_500_000.5));
    }

    #[test]
    fn fixed_orderbook_quotes_aggregate_sum_qty_and_min_apr_for_both_pools() {
        let prices = HashMap::from([("ETH".to_string(), 3_000.0)]);
        let quote_multi = r#"{"retCode":0,"retMsg":"OK","result":{"list":[
            {"orderCurrency":"ETH","term":14,"qty":"40","annualRate":"0.061"},
            {"orderCurrency":"ETH","term":7,"qty":"60","annualRate":"0.048"}
        ]}}"#;
        for pool in [PoolKind::SpotMarginFixed, PoolKind::CryptoLoanFixed] {
            let q_snap =
                parse_borrow_order_quote(200, quote_multi, (pool, "ETH"), &prices, 100).unwrap();
            assert_eq!(q_snap.pool, pool);
            assert!((q_snap.available - 100.0).abs() < 1e-9);
            assert_eq!(q_snap.apr, Some(0.048));
            assert_eq!(q_snap.usdt_value, Some(300_000.0));
        }

        let quote_empty = r#"{"retCode":0,"retMsg":"OK","result":{"list":[]}}"#;
        let empty_snap = parse_borrow_order_quote(
            200,
            quote_empty,
            (PoolKind::CryptoLoanFixed, "ETH"),
            &prices,
            100,
        )
        .unwrap();
        assert_eq!(empty_snap.available, 0.0);
        assert_eq!(empty_snap.apr, None);
    }

    #[test]
    fn spot_margin_flex_and_error_classification_reject_dirty_inputs() {
        let ok_flex = r#"{"retCode":0,"retMsg":"OK","result":{"currency":"BTC","availableInventory":"33.5"}}"#;
        let amt = parse_spot_margin_flex_amount(200, ok_flex).unwrap();
        let prices = HashMap::from([("BTC".to_string(), 90_000.0)]);
        let ctx = SnapCtx(Exchange::Bybit, PoolKind::SpotMarginFlex, &prices, 500);
        let snap = ctx.build("BTC".to_string(), amt, Some((0.000_01, RatePeriod::Hourly)));
        assert_eq!(snap.available, 33.5);
        assert!((snap.apr.unwrap() - 0.0876).abs() < 1e-12);
        assert_eq!(snap.raw_rate_period, Some(RatePeriod::Hourly));

        let rl_10006 = r#"{"retCode":10006,"retMsg":"Too many visits!"}"#;
        assert!(
            extract_bybit_result(200, rl_10006)
                .unwrap_err()
                .is_rate_limited()
        );
        assert!(
            extract_bybit_result(429, "rate limit")
                .unwrap_err()
                .is_rate_limited()
        );
        assert!(
            !extract_bybit_result(200, r#"{"retCode":10003,"retMsg":"bad"}"#)
                .unwrap_err()
                .is_rate_limited()
        );

        for bad in ["-5", "NaN", "inf", ""] {
            let dirty = format!(
                r#"{{"retCode":0,"retMsg":"OK","result":{{"availableInventory":"{bad}"}}}}"#
            );
            assert!(parse_spot_margin_flex_amount(200, &dirty).is_err());
            assert!(parse_loan_flex_inventory(200, &dirty).is_err());
        }

        let empty_list = r#"{"retCode":0,"retMsg":"OK","result":{"list":[]}}"#;
        let empty_vip = r#"{"retCode":0,"retMsg":"OK","result":{"vipCoinList":[]}}"#;
        let none_borrowable = r#"{"retCode":0,"retMsg":"OK","result":{"vipCoinList":[{"list":[{"currency":"LUNA","borrowable":false}]}]}}"#;
        assert!(parse_spot_margin_data(200, empty_vip).is_err());
        assert!(parse_spot_margin_data(200, none_borrowable).is_err());
        assert!(parse_loanable_data(200, empty_list).is_err());
    }
}
