use std::cmp::Ordering;
use std::collections::VecDeque;

use crate::types::{
    AnomalyBoardView, AnomalyEntry, PoolRowView, PoolSnapshot, PoolStatus, QuotaBound, SignalKind,
    WindowAnomalies, WindowDelta,
};

pub(crate) const HISTORY_RETENTION_MS: u64 = 25 * 3_600_000;
const WINDOW_15M_MS: u64 = 900_000;
const WINDOW_1H_MS: u64 = 3_600_000;
const WINDOW_24H_MS: u64 = 86_400_000;
const ANCHOR_BUCKET_MS: u64 = 30_000;
const TOP_RANK_LIMIT: usize = 30;
const SIGNALS_LIMIT: usize = 50;

#[derive(Debug, Clone, Copy)]
pub(crate) struct TimeAnchor {
    pub ts_ms: u64,
    pub available: f64,
    pub quota_bound: QuotaBound,
    pub apr: Option<f64>,
}

pub(crate) fn push_anchor(anchors: &mut VecDeque<TimeAnchor>, anchor: TimeAnchor, now_ms: u64) {
    let can_coalesce = anchors.len() >= 2
        && anchors.back().is_some_and(|prev| {
            prev.ts_ms / ANCHOR_BUCKET_MS == anchor.ts_ms / ANCHOR_BUCKET_MS
                && prev.quota_bound == anchor.quota_bound
        });
    if can_coalesce && let Some(back) = anchors.back_mut() {
        *back = anchor;
    } else {
        anchors.push_back(anchor);
    }
    let cutoff = now_ms.saturating_sub(HISTORY_RETENTION_MS);
    while anchors.front().is_some_and(|front| front.ts_ms < cutoff) {
        anchors.pop_front();
    }
}

#[derive(Clone, Copy)]
struct DeltaClock {
    updated_ts_ms: u64,
    now_ms: u64,
    stale_timeout_ms: u64,
}

pub(crate) fn compute_all_window_deltas(
    curr: &PoolSnapshot,
    anchors: &VecDeque<TimeAnchor>,
    updated_ts_ms: u64,
    now_ms: u64,
    stale_timeout_ms: u64,
) -> [Option<WindowDelta>; 3] {
    let clock = DeltaClock {
        updated_ts_ms,
        now_ms,
        stale_timeout_ms,
    };
    [
        window_delta(curr, anchors, clock, WINDOW_15M_MS),
        window_delta(curr, anchors, clock, WINDOW_1H_MS),
        window_delta(curr, anchors, clock, WINDOW_24H_MS),
    ]
}

fn window_delta(
    curr: &PoolSnapshot,
    anchors: &VecDeque<TimeAnchor>,
    clock: DeltaClock,
    window_ms: u64,
) -> Option<WindowDelta> {
    let target_ts = clock.now_ms.saturating_sub(window_ms);
    let min_pre_ts = target_ts.saturating_sub(clock.stale_timeout_ms);
    let past = anchors
        .iter()
        .rev()
        .find(|a| a.ts_ms >= min_pre_ts && a.ts_ms <= target_ts && a.ts_ms < clock.now_ms)
        .copied()
        .or_else(|| {
            anchors
                .iter()
                .find(|a| {
                    a.ts_ms >= target_ts && a.ts_ms < clock.updated_ts_ms && a.ts_ms < clock.now_ms
                })
                .copied()
        })?;
    let raw_diff = curr.available - past.available;
    let abs_amount = if raw_diff.is_finite() { raw_diff } else { 0.0 };
    let abs_usdt = curr
        .usdt_price
        .map(|p| abs_amount * p)
        .filter(|v| v.is_finite());
    let broke_lower_bound =
        past.quota_bound == QuotaBound::LowerBound && curr.quota_bound == QuotaBound::Exact;
    let any_lower =
        past.quota_bound == QuotaBound::LowerBound || curr.quota_bound == QuotaBound::LowerBound;
    let pct = (!any_lower && past.available > 0.0)
        .then(|| abs_amount / past.available)
        .filter(|v| v.is_finite());
    let apr_diff = curr
        .apr
        .zip(past.apr)
        .map(|(c, p)| c - p)
        .filter(|v| v.is_finite());
    Some(WindowDelta {
        abs_amount,
        abs_usdt,
        pct,
        apr_diff,
        broke_lower_bound,
    })
}

pub fn build_anomaly_board(rows: &[PoolRowView]) -> AnomalyBoardView {
    AnomalyBoardView {
        w15m: build_window_anomalies(rows, |r| r.delta_15m.as_ref()),
        w1h: build_window_anomalies(rows, |r| r.delta_1h.as_ref()),
        w24h: build_window_anomalies(rows, |r| r.delta_24h.as_ref()),
    }
}

fn is_active_row(row: &PoolRowView) -> bool {
    !matches!(row.status, PoolStatus::Stale | PoolStatus::Unconfigured)
}

fn build_window_anomalies<F>(rows: &[PoolRowView], get_delta: F) -> WindowAnomalies
where
    F: Fn(&PoolRowView) -> Option<&WindowDelta> + Copy,
{
    WindowAnomalies {
        drops: collect_drops(rows, get_delta),
        refills: collect_refills(rows, get_delta),
        apr_spikes: collect_apr_spikes(rows, get_delta),
        signals: collect_signals(rows, get_delta),
    }
}

fn collect_drops<F>(rows: &[PoolRowView], get_delta: F) -> Vec<AnomalyEntry>
where
    F: Fn(&PoolRowView) -> Option<&WindowDelta>,
{
    let mut out = Vec::new();
    for row in rows {
        if is_active_row(row)
            && row.quota_bound == QuotaBound::Exact
            && let Some(d) = get_delta(row)
            && !d.broke_lower_bound
            && d.abs_amount < 0.0
        {
            out.push(to_entry(row, Some(d), SignalKind::Drop));
        }
    }
    out.sort_by(|a, b| {
        cmp_opt_asc(a.pct, b.pct)
            .then_with(|| cmp_opt_asc(a.abs_usdt, b.abs_usdt))
            .then_with(|| a.abs_amount.total_cmp(&b.abs_amount))
            .then_with(|| cmp_identity(a, b))
    });
    out.truncate(TOP_RANK_LIMIT);
    out
}

fn collect_refills<F>(rows: &[PoolRowView], get_delta: F) -> Vec<AnomalyEntry>
where
    F: Fn(&PoolRowView) -> Option<&WindowDelta>,
{
    let mut out = Vec::new();
    for row in rows {
        if is_active_row(row)
            && row.quota_bound == QuotaBound::Exact
            && let Some(d) = get_delta(row)
            && !d.broke_lower_bound
            && d.abs_amount > 0.0
        {
            out.push(to_entry(row, Some(d), SignalKind::Refill));
        }
    }
    out.sort_by(cmp_refill_entries);
    out.truncate(TOP_RANK_LIMIT);
    out
}

fn cmp_refill_entries(a: &AnomalyEntry, b: &AnomalyEntry) -> Ordering {
    b.pct
        .is_none()
        .cmp(&a.pct.is_none())
        .then_with(|| cmp_opt_desc(a.pct, b.pct))
        .then_with(|| cmp_opt_desc(a.abs_usdt, b.abs_usdt))
        .then_with(|| b.abs_amount.total_cmp(&a.abs_amount))
        .then_with(|| cmp_identity(a, b))
}

fn collect_apr_spikes<F>(rows: &[PoolRowView], get_delta: F) -> Vec<AnomalyEntry>
where
    F: Fn(&PoolRowView) -> Option<&WindowDelta>,
{
    let mut out = Vec::new();
    for row in rows {
        if is_active_row(row)
            && let Some(d) = get_delta(row)
            && d.apr_diff.is_some_and(|v| v > 0.0)
        {
            out.push(to_entry(row, Some(d), SignalKind::AprSpike));
        }
    }
    out.sort_by(|a, b| {
        cmp_opt_desc(a.apr_diff, b.apr_diff)
            .then_with(|| cmp_opt_desc(a.apr, b.apr))
            .then_with(|| cmp_identity(a, b))
    });
    out.truncate(TOP_RANK_LIMIT);
    out
}

fn collect_signals<F>(rows: &[PoolRowView], get_delta: F) -> Vec<AnomalyEntry>
where
    F: Fn(&PoolRowView) -> Option<&WindowDelta>,
{
    let mut out = Vec::new();
    for row in rows {
        if !is_active_row(row) {
            continue;
        }
        let d = get_delta(row);
        if d.is_some_and(|x| x.broke_lower_bound) {
            out.push(to_entry(row, d, SignalKind::OkxBrokeBound));
        } else if row.status == PoolStatus::Depleted {
            out.push(to_entry(row, d, SignalKind::Depleted));
        }
    }
    out.sort_by(|a, b| {
        let pa = u8::from(a.signal_kind != SignalKind::OkxBrokeBound);
        let pb = u8::from(b.signal_kind != SignalKind::OkxBrokeBound);
        pa.cmp(&pb)
            .then_with(|| cmp_opt_asc(a.pct, b.pct))
            .then_with(|| cmp_opt_asc(a.abs_usdt, b.abs_usdt))
            .then_with(|| a.abs_amount.total_cmp(&b.abs_amount))
            .then_with(|| cmp_identity(a, b))
    });
    out.truncate(SIGNALS_LIMIT);
    out
}

fn to_entry(
    row: &PoolRowView,
    delta: Option<&WindowDelta>,
    signal_kind: SignalKind,
) -> AnomalyEntry {
    AnomalyEntry {
        exchange: row.exchange,
        pool: row.pool,
        asset: row.asset.clone(),
        status: row.status,
        available: row.available,
        quota_bound: row.quota_bound,
        usdt_value: row.usdt_value,
        apr: row.apr,
        abs_amount: delta.map_or(0.0, |d| d.abs_amount),
        abs_usdt: delta.and_then(|d| d.abs_usdt),
        pct: delta.and_then(|d| d.pct),
        apr_diff: delta.and_then(|d| d.apr_diff),
        signal_kind,
    }
}

fn cmp_opt_asc(a: Option<f64>, b: Option<f64>) -> Ordering {
    match (a, b) {
        (Some(x), Some(y)) => x.total_cmp(&y),
        (Some(_), None) => Ordering::Less,
        (None, Some(_)) => Ordering::Greater,
        (None, None) => Ordering::Equal,
    }
}

fn cmp_opt_desc(a: Option<f64>, b: Option<f64>) -> Ordering {
    match (a, b) {
        (Some(x), Some(y)) => y.total_cmp(&x),
        (Some(_), None) => Ordering::Less,
        (None, Some(_)) => Ordering::Greater,
        (None, None) => Ordering::Equal,
    }
}

fn cmp_identity(a: &AnomalyEntry, b: &AnomalyEntry) -> Ordering {
    (a.exchange, a.pool, &a.asset).cmp(&(b.exchange, b.pool, &b.asset))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{Exchange, PoolKind, RatePeriod};

    fn sample_row(
        exchange: Exchange,
        pool: PoolKind,
        asset: &str,
        status: PoolStatus,
        available: f64,
    ) -> PoolRowView {
        PoolRowView {
            exchange,
            pool,
            asset: asset.to_string(),
            status,
            available,
            quota_bound: QuotaBound::Exact,
            usdt_price: Some(1.0),
            usdt_value: Some(available),
            apr: Some(0.05),
            raw_rate: Some(0.05),
            raw_rate_period: Some(RatePeriod::Annual),
            updated_ts_ms: 1_000_000,
            delta_15m: None,
            delta_1h: None,
            delta_24h: None,
        }
    }

    #[test]
    fn micro_cap_dust_coin_ranks_in_drops_without_usd_filter() {
        let mut dust = sample_row(
            Exchange::KuCoin,
            PoolKind::Margin,
            "DUST",
            PoolStatus::Healthy,
            1.0,
        );
        dust.delta_15m = Some(WindowDelta {
            abs_amount: -2.0,
            abs_usdt: Some(-2.0),
            pct: Some(-2.0 / 3.0),
            apr_diff: None,
            broke_lower_bound: false,
        });

        let mut whale = sample_row(
            Exchange::Binance,
            PoolKind::CrossMargin,
            "USDT",
            PoolStatus::Healthy,
            900_000.0,
        );
        whale.delta_15m = Some(WindowDelta {
            abs_amount: -100_000.0,
            abs_usdt: Some(-100_000.0),
            pct: Some(-0.10),
            apr_diff: None,
            broke_lower_bound: false,
        });

        let board = build_anomaly_board(&[whale, dust]);
        assert_eq!(board.w15m.drops.len(), 2);
        assert_eq!(board.w15m.drops[0].asset, "DUST");
        assert_eq!(board.w15m.drops[0].signal_kind, SignalKind::Drop);
        assert_eq!(board.w15m.drops[1].asset, "USDT");
    }

    #[test]
    fn okx_lower_bound_excluded_from_pct_rankings_and_broke_bound_first() {
        let mut okx_still_bound = sample_row(
            Exchange::Okx,
            PoolKind::MarketLoan,
            "ETH",
            PoolStatus::Healthy,
            1000.0,
        );
        okx_still_bound.quota_bound = QuotaBound::LowerBound;
        okx_still_bound.delta_15m = Some(WindowDelta {
            abs_amount: -1000.0,
            abs_usdt: Some(-1000.0),
            pct: None,
            apr_diff: None,
            broke_lower_bound: false,
        });

        let mut okx_broke = sample_row(
            Exchange::Okx,
            PoolKind::MarketLoan,
            "SOL",
            PoolStatus::Healthy,
            850.0,
        );
        okx_broke.delta_15m = Some(WindowDelta {
            abs_amount: -150.0,
            abs_usdt: Some(-150.0),
            pct: None,
            apr_diff: None,
            broke_lower_bound: true,
        });

        let depleted = sample_row(
            Exchange::Bybit,
            PoolKind::SpotMarginFlex,
            "ARB",
            PoolStatus::Depleted,
            0.0,
        );

        let board = build_anomaly_board(&[depleted, okx_still_bound, okx_broke]);
        assert!(board.w15m.drops.is_empty());
        assert!(board.w15m.refills.is_empty());
        assert_eq!(board.w15m.signals.len(), 2);
        assert_eq!(board.w15m.signals[0].asset, "SOL");
        assert_eq!(board.w15m.signals[0].signal_kind, SignalKind::OkxBrokeBound);
        assert_eq!(board.w15m.signals[1].asset, "ARB");
        assert_eq!(board.w15m.signals[1].signal_kind, SignalKind::Depleted);
    }

    #[test]
    fn refills_rank_zero_to_positive_first_and_stale_rows_excluded() {
        let mut from_zero = sample_row(
            Exchange::Bybit,
            PoolKind::CryptoLoanFlex,
            "NEW",
            PoolStatus::Healthy,
            25.0,
        );
        from_zero.delta_1h = Some(WindowDelta {
            abs_amount: 25.0,
            abs_usdt: Some(25.0),
            pct: None,
            apr_diff: Some(0.12),
            broke_lower_bound: false,
        });

        let mut pct_refill = sample_row(
            Exchange::Binance,
            PoolKind::CrossMargin,
            "OP",
            PoolStatus::Healthy,
            600.0,
        );
        pct_refill.delta_1h = Some(WindowDelta {
            abs_amount: 500.0,
            abs_usdt: Some(500.0),
            pct: Some(5.0),
            apr_diff: Some(0.03),
            broke_lower_bound: false,
        });

        let mut stale = sample_row(
            Exchange::KuCoin,
            PoolKind::Margin,
            "STALE",
            PoolStatus::Stale,
            0.0,
        );
        stale.delta_1h = Some(WindowDelta {
            abs_amount: -999.0,
            abs_usdt: Some(-999.0),
            pct: Some(-1.0),
            apr_diff: Some(0.99),
            broke_lower_bound: true,
        });

        let board = build_anomaly_board(&[pct_refill, stale, from_zero]);
        assert_eq!(board.w1h.refills.len(), 2);
        assert_eq!(board.w1h.refills[0].asset, "NEW");
        assert_eq!(board.w1h.refills[1].asset, "OP");
        assert_eq!(board.w1h.apr_spikes.len(), 2);
        assert_eq!(board.w1h.apr_spikes[0].asset, "NEW");
        assert!(board.w1h.drops.is_empty());
        assert!(board.w1h.signals.is_empty());
    }

    #[test]
    fn window_delta_ignores_hours_old_pre_outage_anchor_for_15m_and_1h() {
        let stale_ms = 180_000_u64;
        let t_pre = 2 * 3_600_000_u64;
        let t_rec = 12 * 3_600_000_u64;
        let t_next = t_rec + 60_000;

        let mut anchors = VecDeque::new();
        push_anchor(
            &mut anchors,
            TimeAnchor {
                ts_ms: t_pre,
                available: 1000.0,
                quota_bound: QuotaBound::LowerBound,
                apr: Some(0.03),
            },
            t_pre,
        );
        push_anchor(
            &mut anchors,
            TimeAnchor {
                ts_ms: t_rec,
                available: 850.0,
                quota_bound: QuotaBound::Exact,
                apr: Some(0.05),
            },
            t_rec,
        );

        let curr = PoolSnapshot {
            exchange: Exchange::Okx,
            pool: PoolKind::MarketLoan,
            asset: "BTC".to_string(),
            available: 850.0,
            quota_bound: QuotaBound::Exact,
            usdt_price: Some(90_000.0),
            usdt_value: Some(76_500_000.0),
            apr: Some(0.05),
            raw_rate: Some(0.05 / 365.0),
            raw_rate_period: Some(RatePeriod::Daily),
            source_ts_ms: t_rec,
        };

        let [d15_rec, d1h_rec, d24_rec] =
            compute_all_window_deltas(&curr, &anchors, t_rec, t_rec, stale_ms);
        assert!(d15_rec.is_none());
        assert!(d1h_rec.is_none());
        assert!(d24_rec.unwrap().broke_lower_bound);

        push_anchor(
            &mut anchors,
            TimeAnchor {
                ts_ms: t_next,
                available: 850.0,
                quota_bound: QuotaBound::Exact,
                apr: Some(0.05),
            },
            t_next,
        );
        let [d15_next, d1h_next, d24_next] =
            compute_all_window_deltas(&curr, &anchors, t_next, t_next, stale_ms);
        assert!(!d15_next.unwrap().broke_lower_bound);
        assert!(!d1h_next.unwrap().broke_lower_bound);
        assert!(d24_next.unwrap().broke_lower_bound);
    }
}
