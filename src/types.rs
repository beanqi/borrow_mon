use serde::{Deserialize, Serialize};
use std::collections::HashMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Exchange {
    Binance,
    Bitget,
    Bybit,
    Gate,
    #[serde(rename = "kucoin")]
    KuCoin,
    Okx,
}

impl Exchange {
    pub const ALL: [Self; 6] = [
        Self::Binance,
        Self::Bitget,
        Self::Bybit,
        Self::Gate,
        Self::KuCoin,
        Self::Okx,
    ];
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Binance => "binance",
            Self::Bitget => "bitget",
            Self::Bybit => "bybit",
            Self::Gate => "gate",
            Self::KuCoin => "kucoin",
            Self::Okx => "okx",
        }
    }
    #[allow(clippy::should_implement_trait)]
    pub fn from_str(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "binance" => Some(Self::Binance),
            "bitget" => Some(Self::Bitget),
            "bybit" => Some(Self::Bybit),
            "gate" => Some(Self::Gate),
            "kucoin" => Some(Self::KuCoin),
            "okx" => Some(Self::Okx),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PoolKind {
    CrossMargin,
    VipFixed,
    SpotMarginFlex,
    SpotMarginFixed,
    CryptoLoanFlex,
    CryptoLoanFixed,
    Margin,
    MarketLoan,
    VipLoan,
}

pub const ALL_POOLS: &[(Exchange, PoolKind)] = &[
    (Exchange::Binance, PoolKind::CrossMargin),
    (Exchange::Binance, PoolKind::VipFixed),
    (Exchange::Bitget, PoolKind::Margin),
    (Exchange::Bitget, PoolKind::CryptoLoanFlex),
    (Exchange::Bitget, PoolKind::CryptoLoanFixed),
    (Exchange::Bybit, PoolKind::SpotMarginFlex),
    (Exchange::Bybit, PoolKind::SpotMarginFixed),
    (Exchange::Bybit, PoolKind::CryptoLoanFlex),
    (Exchange::Bybit, PoolKind::CryptoLoanFixed),
    (Exchange::Gate, PoolKind::Margin),
    (Exchange::KuCoin, PoolKind::Margin),
    (Exchange::Okx, PoolKind::MarketLoan),
    (Exchange::Okx, PoolKind::VipLoan),
];

pub const fn pool_label(exchange: Exchange, pool: PoolKind) -> &'static str {
    match (exchange, pool) {
        (Exchange::Binance, PoolKind::CrossMargin) => "Binance 全仓杠杆",
        (Exchange::Binance, PoolKind::VipFixed) => "Binance VIP固息借贷",
        (Exchange::Bitget, PoolKind::Margin) => "Bitget 杠杆借贷池",
        (Exchange::Bitget, PoolKind::CryptoLoanFlex) => "Bitget 质押借币活期",
        (Exchange::Bitget, PoolKind::CryptoLoanFixed) => "Bitget 质押借币定期",
        (Exchange::Bybit, PoolKind::SpotMarginFlex) => "Bybit 现货杠杆活期",
        (Exchange::Bybit, PoolKind::SpotMarginFixed) => "Bybit 现货杠杆定期",
        (Exchange::Bybit, PoolKind::CryptoLoanFlex) => "Bybit 质押借币活期",
        (Exchange::Bybit, PoolKind::CryptoLoanFixed) => "Bybit 质押借币定期",
        (Exchange::Gate, PoolKind::Margin) => "Gate 余币宝借贷池",
        (Exchange::KuCoin, PoolKind::Margin) => "KuCoin 杠杆借贷池",
        (Exchange::Okx, PoolKind::MarketLoan) => "OKX 市场借贷",
        (Exchange::Okx, PoolKind::VipLoan) => "OKX VIP借贷",
        _ => "其他借贷池",
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RatePeriod {
    Hourly,
    Daily,
    Annual,
}

impl RatePeriod {
    pub fn to_apr(self, raw: f64) -> Option<f64> {
        if !raw.is_finite() || raw < 0.0 {
            return None;
        }
        let apr = match self {
            Self::Hourly => raw * 24.0 * 365.0,
            Self::Daily => raw * 365.0,
            Self::Annual => raw,
        };
        apr.is_finite().then_some(apr)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QuotaBound {
    Exact,
    LowerBound,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CollectorState {
    Unconfigured,
    Healthy,
    Backoff,
    Stale,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PoolStatus {
    Unconfigured,
    Healthy,
    Depleted,
    Stale,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SignalKind {
    Drop,
    Refill,
    AprSpike,
    Depleted,
    OkxBrokeBound,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PoolSnapshot {
    pub exchange: Exchange,
    pub pool: PoolKind,
    pub asset: String,
    pub available: f64,
    pub quota_bound: QuotaBound,
    pub usdt_price: Option<f64>,
    pub usdt_value: Option<f64>,
    pub apr: Option<f64>,
    pub raw_rate: Option<f64>,
    pub raw_rate_period: Option<RatePeriod>,
    pub source_ts_ms: u64,
}

#[derive(Debug, Clone, PartialEq)]
pub enum CollectorEvent {
    PoolBatch {
        exchange: Exchange,
        pool: PoolKind,
        fetched_at_ms: u64,
        snapshots: Vec<PoolSnapshot>,
    },
    PoolUnconfigured {
        exchange: Exchange,
        pool: PoolKind,
    },
    PoolError {
        exchange: Exchange,
        pool: PoolKind,
        failed_at_ms: u64,
        message: String,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub enum StorageCommand {
    PersistBatch {
        ts_ms: u64,
        snapshots: Vec<PoolSnapshot>,
    },
    PruneBefore {
        cutoff_ts_ms: u64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CollectorStatusView {
    pub exchange: Exchange,
    pub pool: PoolKind,
    pub label: String,
    pub state: CollectorState,
    pub last_ok_ts_ms: Option<u64>,
    pub last_error: Option<String>,
    pub asset_count: usize,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WindowDelta {
    pub abs_amount: f64,
    pub abs_usdt: Option<f64>,
    pub pct: Option<f64>,
    pub apr_diff: Option<f64>,
    pub broke_lower_bound: bool,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PoolRowView {
    pub exchange: Exchange,
    pub pool: PoolKind,
    pub asset: String,
    pub status: PoolStatus,
    pub available: f64,
    pub quota_bound: QuotaBound,
    pub usdt_price: Option<f64>,
    pub usdt_value: Option<f64>,
    pub apr: Option<f64>,
    pub raw_rate: Option<f64>,
    pub raw_rate_period: Option<RatePeriod>,
    pub updated_ts_ms: u64,
    pub delta_15m: Option<WindowDelta>,
    pub delta_1h: Option<WindowDelta>,
    pub delta_24h: Option<WindowDelta>,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AnomalyEntry {
    pub exchange: Exchange,
    pub pool: PoolKind,
    pub asset: String,
    pub status: PoolStatus,
    pub available: f64,
    pub quota_bound: QuotaBound,
    pub usdt_value: Option<f64>,
    pub apr: Option<f64>,
    pub abs_amount: f64,
    pub abs_usdt: Option<f64>,
    pub pct: Option<f64>,
    pub apr_diff: Option<f64>,
    pub signal_kind: SignalKind,
}
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct WindowAnomalies {
    pub drops: Vec<AnomalyEntry>,
    pub refills: Vec<AnomalyEntry>,
    pub apr_spikes: Vec<AnomalyEntry>,
    pub signals: Vec<AnomalyEntry>,
}
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct AnomalyBoardView {
    pub w15m: WindowAnomalies,
    pub w1h: WindowAnomalies,
    pub w24h: WindowAnomalies,
}
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct DashboardView {
    pub generated_at_ms: u64,
    pub total_pools: usize,
    pub total_series: usize,
    pub collectors: Vec<CollectorStatusView>,
    pub rows: Vec<PoolRowView>,
    pub anomalies: AnomalyBoardView,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HistoryPoint {
    pub ts_ms: u64,
    pub available: f64,
    pub quota_bound: QuotaBound,
    pub usdt_value: Option<f64>,
    pub apr: Option<f64>,
    pub raw_rate: Option<f64>,
    pub raw_rate_period: Option<RatePeriod>,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PoolHistorySeries {
    pub exchange: Exchange,
    pub pool: PoolKind,
    pub label: String,
    pub points: Vec<HistoryPoint>,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AssetHistoryResponse {
    pub asset: String,
    pub since_ms: u64,
    pub series: Vec<PoolHistorySeries>,
}

pub fn parse_non_neg_f64(raw: &str) -> Result<f64, String> {
    let s = raw.trim();
    if s.is_empty() {
        return Err("empty numeric string".to_string());
    }
    let val: f64 = s.parse().map_err(|_| format!("invalid float: {raw:?}"))?;
    if !val.is_finite() || val < 0.0 {
        return Err(format!("non-finite or negative float: {raw:?}"));
    }
    Ok(if val == 0.0 { 0.0 } else { val })
}

pub fn parse_opt_rate(raw: &str) -> Result<Option<f64>, String> {
    let s = raw.trim();
    if s.is_empty() {
        Ok(None)
    } else {
        parse_non_neg_f64(s).map(Some)
    }
}

pub fn parse_okx_quota(raw: &str) -> Result<(f64, QuotaBound), String> {
    let s = raw.trim();
    if let Some(rest) = s.strip_prefix('>') {
        parse_non_neg_f64(rest).map(|v| (v, QuotaBound::LowerBound))
    } else {
        parse_non_neg_f64(s).map(|v| (v, QuotaBound::Exact))
    }
}

pub fn estimate_usdt_value(
    asset: &str,
    amount: f64,
    spot_usdt_prices: &HashMap<String, f64>,
) -> (Option<f64>, Option<f64>) {
    let sym = asset.trim();
    if sym.is_empty() {
        return (None, None);
    }
    let raw = if sym.eq_ignore_ascii_case("USDT") {
        Some(1.0)
    } else {
        spot_usdt_prices
            .get(sym)
            .or_else(|| spot_usdt_prices.get(&sym.to_ascii_uppercase()))
            .copied()
    };
    let price = raw.filter(|&p| p.is_finite() && p > 0.0);
    let value = price
        .filter(|_| amount.is_finite() && amount >= 0.0)
        .map(|p| p * amount)
        .filter(|v| v.is_finite());
    (price, value)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exchange_serde_and_roundtrip() {
        assert_eq!(Exchange::ALL.len(), 6);
        let expected = [
            (Exchange::Binance, "binance"),
            (Exchange::Bitget, "bitget"),
            (Exchange::Bybit, "bybit"),
            (Exchange::Gate, "gate"),
            (Exchange::KuCoin, "kucoin"),
            (Exchange::Okx, "okx"),
        ];
        for (ex, wire) in expected {
            assert_eq!(ex.as_str(), wire);
            assert_eq!(Exchange::from_str(wire), Some(ex));
            assert_eq!(Exchange::from_str(&wire.to_uppercase()), Some(ex));
            let json = serde_json::to_string(&ex).unwrap();
            assert_eq!(json, format!("\"{wire}\""));
            let back: Exchange = serde_json::from_str(&json).unwrap();
            assert_eq!(back, ex);
        }
        assert_eq!(Exchange::from_str("unknown"), None);
    }

    #[test]
    fn pools_and_wire_enums_match_frontend_contract() {
        assert_eq!(ALL_POOLS.len(), 13);
        for &(ex, pool) in ALL_POOLS {
            assert_ne!(pool_label(ex, pool), "其他借贷池");
        }
        let checks = [
            (
                serde_json::to_string(&CollectorState::Unconfigured).unwrap(),
                "\"unconfigured\"",
            ),
            (
                serde_json::to_string(&PoolStatus::Depleted).unwrap(),
                "\"depleted\"",
            ),
            (
                serde_json::to_string(&QuotaBound::LowerBound).unwrap(),
                "\"lower_bound\"",
            ),
            (
                serde_json::to_string(&SignalKind::OkxBrokeBound).unwrap(),
                "\"okx_broke_bound\"",
            ),
            (
                serde_json::to_string(&SignalKind::AprSpike).unwrap(),
                "\"apr_spike\"",
            ),
        ];
        for (actual, expected) in checks {
            assert_eq!(actual, expected);
        }
        assert!(std::mem::size_of::<CollectorEvent>() <= 128);
        assert!(std::mem::size_of::<StorageCommand>() <= 128);
    }

    #[test]
    fn rate_period_to_apr_converts_and_guards_bounds() {
        let h = RatePeriod::Hourly.to_apr(0.000_01).unwrap();
        assert!((h - 0.0876).abs() < 1e-12);
        let d = RatePeriod::Daily.to_apr(0.0001).unwrap();
        assert!((d - 0.0365).abs() < 1e-12);
        let a = RatePeriod::Annual.to_apr(0.05).unwrap();
        assert!((a - 0.05).abs() < 1e-12);
        assert_eq!(RatePeriod::Annual.to_apr(0.0), Some(0.0));
        for bad in [-0.0001, f64::NAN, f64::INFINITY, f64::MAX] {
            assert_eq!(RatePeriod::Hourly.to_apr(bad), None);
        }
    }

    #[test]
    fn boundary_numeric_parsers() {
        assert_eq!(parse_non_neg_f64(" 123.45 ").unwrap(), 123.45);
        assert_eq!(parse_non_neg_f64("0").unwrap(), 0.0);
        assert_eq!(parse_non_neg_f64("-0.0").unwrap(), 0.0);
        for bad in ["", "   ", "-0.01", "NaN", "inf", "-inf", "abc"] {
            assert!(parse_non_neg_f64(bad).is_err(), "expected err for {bad:?}");
        }
        assert_eq!(parse_opt_rate("  ").unwrap(), None);
        assert_eq!(parse_opt_rate("0.05").unwrap(), Some(0.05));
        for bad in ["-0.1", "NaN", "inf"] {
            assert!(parse_opt_rate(bad).is_err());
        }
    }

    #[test]
    fn okx_quota_parser() {
        assert_eq!(
            parse_okx_quota(">1000").unwrap(),
            (1000.0, QuotaBound::LowerBound)
        );
        assert_eq!(
            parse_okx_quota(" > 2500.75 ").unwrap(),
            (2500.75, QuotaBound::LowerBound)
        );
        assert_eq!(
            parse_okx_quota("950.5").unwrap(),
            (950.5, QuotaBound::Exact)
        );
        for bad in ["", ">", ">-10", "-1", ">NaN", "inf"] {
            assert!(parse_okx_quota(bad).is_err(), "expected err for {bad:?}");
        }
    }

    #[test]
    fn estimate_usdt_value_handles_usdt_and_dirty_prices() {
        let prices = HashMap::from([
            ("BTC".to_string(), 90_000.0),
            ("ZERO".to_string(), 0.0),
            ("NEG".to_string(), -5.0),
            ("NAN".to_string(), f64::NAN),
            ("INF".to_string(), f64::INFINITY),
        ]);
        let valid_cases = [
            ("USDT", 250.0, (Some(1.0), Some(250.0))),
            ("usdt", 10.0, (Some(1.0), Some(10.0))),
            ("BTC", 0.5, (Some(90_000.0), Some(45_000.0))),
            ("btc", 2.0, (Some(90_000.0), Some(180_000.0))),
            ("BTC", -1.0, (Some(90_000.0), None)),
        ];
        for (sym, amt, expected) in valid_cases {
            assert_eq!(estimate_usdt_value(sym, amt, &prices), expected);
        }
        for bad_sym in ["", "MISSING", "ZERO", "NEG", "NAN", "INF"] {
            assert_eq!(estimate_usdt_value(bad_sym, 10.0, &prices), (None, None));
        }
    }

    #[test]
    fn rest_dto_json_keys_match_dashboard_and_history_contract() {
        let dash = DashboardView {
            generated_at_ms: 1_700_000_000_000,
            total_pools: 9,
            total_series: 1,
            collectors: vec![CollectorStatusView {
                exchange: Exchange::KuCoin,
                pool: PoolKind::Margin,
                label: pool_label(Exchange::KuCoin, PoolKind::Margin).to_string(),
                state: CollectorState::Healthy,
                last_ok_ts_ms: Some(1_700_000_000_000),
                last_error: None,
                asset_count: 1,
            }],
            rows: vec![PoolRowView {
                exchange: Exchange::Okx,
                pool: PoolKind::MarketLoan,
                asset: "BTC".to_string(),
                status: PoolStatus::Healthy,
                available: 1000.0,
                quota_bound: QuotaBound::LowerBound,
                usdt_price: Some(90_000.0),
                usdt_value: Some(90_000_000.0),
                apr: Some(0.05),
                raw_rate: Some(0.05 / 365.0),
                raw_rate_period: Some(RatePeriod::Daily),
                updated_ts_ms: 1_700_000_000_000,
                delta_15m: Some(WindowDelta {
                    abs_amount: -50.0,
                    abs_usdt: Some(-4_500_000.0),
                    pct: None,
                    apr_diff: Some(0.01),
                    broke_lower_bound: true,
                }),
                delta_1h: None,
                delta_24h: None,
            }],
            anomalies: AnomalyBoardView::default(),
        };
        let val = serde_json::to_value(&dash).unwrap();
        assert_eq!(val["collectors"][0]["exchange"], "kucoin");
        assert_eq!(val["rows"][0]["quota_bound"], "lower_bound");
        assert_eq!(val["rows"][0]["raw_rate_period"], "daily");
        assert_eq!(val["rows"][0]["delta_15m"]["broke_lower_bound"], true);

        let hist = AssetHistoryResponse {
            asset: "BTC".to_string(),
            since_ms: 1_699_900_000_000,
            series: vec![PoolHistorySeries {
                exchange: Exchange::Binance,
                pool: PoolKind::CrossMargin,
                label: pool_label(Exchange::Binance, PoolKind::CrossMargin).to_string(),
                points: vec![HistoryPoint {
                    ts_ms: 1_700_000_000_000,
                    available: 42.0,
                    quota_bound: QuotaBound::Exact,
                    usdt_value: Some(3_780_000.0),
                    apr: Some(0.04),
                    raw_rate: Some(0.04 / 365.0),
                    raw_rate_period: Some(RatePeriod::Daily),
                }],
            }],
        };
        let hval = serde_json::to_value(&hist).unwrap();
        assert_eq!(hval["series"][0]["pool"], "cross_margin");
        assert_eq!(hval["series"][0]["points"][0]["quota_bound"], "exact");
    }
}
