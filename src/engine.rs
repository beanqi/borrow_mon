use std::collections::{BTreeMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{mpsc, watch};
use tokio::time::MissedTickBehavior;

use crate::anomaly::{
    HISTORY_RETENTION_MS, TimeAnchor, build_anomaly_board, compute_all_window_deltas, push_anchor,
};
use crate::types::{
    ALL_POOLS, CollectorEvent, CollectorState, CollectorStatusView, DashboardView, Exchange,
    PoolKind, PoolRowView, PoolSnapshot, PoolStatus, QuotaBound, StorageCommand, pool_label,
};

const ENGINE_TICK_SECS: u64 = 5;
const PRUNE_INTERVAL_MS: u64 = 3_600_000;
const DAY_MS: u64 = 86_400_000;

type SeriesKey = (Exchange, PoolKind, String);

#[derive(Debug, Clone)]
struct SeriesState {
    latest: PoolSnapshot,
    status: PoolStatus,
    updated_ts_ms: u64,
    anchors: VecDeque<TimeAnchor>,
}

pub struct Engine {
    stale_timeout_ms: u64,
    collectors: BTreeMap<(Exchange, PoolKind), CollectorStatusView>,
    series: BTreeMap<SeriesKey, SeriesState>,
}

pub struct EngineChannels {
    pub event_rx: mpsc::Receiver<CollectorEvent>,
    pub storage_tx: mpsc::Sender<StorageCommand>,
    pub dash_tx: watch::Sender<Arc<DashboardView>>,
}

impl Engine {
    pub fn new(stale_timeout_ms: u64) -> Self {
        let mut collectors = BTreeMap::new();
        for &(exchange, pool) in ALL_POOLS {
            collectors.insert(
                (exchange, pool),
                CollectorStatusView {
                    exchange,
                    pool,
                    label: pool_label(exchange, pool).to_string(),
                    state: CollectorState::Unconfigured,
                    last_ok_ts_ms: None,
                    last_error: None,
                    asset_count: 0,
                },
            );
        }
        Self {
            stale_timeout_ms,
            collectors,
            series: BTreeMap::new(),
        }
    }

    pub fn seed_history(&mut self, rows: &[(u64, PoolSnapshot)], now_ms: u64) {
        let min_ts = now_ms.saturating_sub(HISTORY_RETENTION_MS);
        let mut ordered: Vec<&(u64, PoolSnapshot)> =
            rows.iter().filter(|(ts, _)| *ts >= min_ts).collect();
        ordered.sort_by_key(|(ts, _)| *ts);
        let mut pool_max_ts: BTreeMap<(Exchange, PoolKind), u64> = BTreeMap::new();
        for &(ts_ms, ref raw_snap) in ordered {
            let mut snap = raw_snap.clone();
            normalize_snapshot(&mut snap);
            let max_entry = pool_max_ts.entry((snap.exchange, snap.pool)).or_default();
            *max_entry = (*max_entry).max(ts_ms);
            let expired = is_expired(Some(ts_ms), now_ms, self.stale_timeout_ms);
            let status = if expired {
                PoolStatus::Stale
            } else {
                row_status_for(&snap)
            };
            self.upsert_series_point(snap, ts_ms, status, now_ms);
        }
        self.series.retain(|(ex, pool, _), s| {
            pool_max_ts
                .get(&(*ex, *pool))
                .is_some_and(|&max_ts| s.updated_ts_ms == max_ts)
        });
        for ((ex, pool), max_ts) in pool_max_ts {
            let count = self
                .series
                .keys()
                .filter(|(e, p, _)| (*e, *p) == (ex, pool))
                .count();
            if let Some(meta) = self.collectors.get_mut(&(ex, pool)) {
                meta.last_ok_ts_ms = Some(max_ts);
                meta.asset_count = count;
                let expired = is_expired(Some(max_ts), now_ms, self.stale_timeout_ms);
                meta.state = if expired {
                    CollectorState::Stale
                } else {
                    CollectorState::Healthy
                };
            }
        }
    }

    pub fn on_event(&mut self, event: CollectorEvent, now_ms: u64) -> Option<StorageCommand> {
        match event {
            CollectorEvent::PoolUnconfigured { exchange, pool } => {
                if let Some(meta) = self.collectors.get_mut(&(exchange, pool)) {
                    meta.state = CollectorState::Unconfigured;
                    meta.last_error = None;
                }
                self.set_pool_rows_status(exchange, pool, PoolStatus::Unconfigured);
                None
            }
            CollectorEvent::PoolBatch {
                exchange: ex,
                pool,
                snapshots,
                ..
            } => Some(self.apply_pool_batch(ex, pool, snapshots, now_ms)),
            CollectorEvent::PoolError {
                exchange: ex,
                pool,
                message,
                ..
            } => {
                self.apply_pool_error(ex, pool, message, now_ms);
                None
            }
        }
    }

    pub fn on_tick(&mut self, now_ms: u64) {
        let timeout = self.stale_timeout_ms;
        let mut newly_stale = Vec::new();
        for (&pool_key, meta) in &mut self.collectors {
            if matches!(
                meta.state,
                CollectorState::Healthy | CollectorState::Backoff
            ) && is_expired(meta.last_ok_ts_ms, now_ms, timeout)
            {
                meta.state = CollectorState::Stale;
                newly_stale.push(pool_key);
            }
        }
        for (exchange, pool) in newly_stale {
            self.set_pool_rows_status(exchange, pool, PoolStatus::Stale);
        }
    }

    pub fn build_dashboard(&self, now_ms: u64) -> DashboardView {
        let collectors = ALL_POOLS
            .iter()
            .filter_map(|k| self.collectors.get(k).cloned())
            .collect();
        let timeout_ms = self.stale_timeout_ms;
        let rows: Vec<PoolRowView> = self
            .series
            .values()
            .map(|s| build_row_view(s, now_ms, timeout_ms))
            .collect();
        let anomalies = build_anomaly_board(&rows);
        DashboardView {
            generated_at_ms: now_ms,
            total_pools: ALL_POOLS.len(),
            total_series: rows.len(),
            collectors,
            rows,
            anomalies,
        }
    }

    fn apply_pool_batch(
        &mut self,
        exchange: Exchange,
        pool: PoolKind,
        mut snapshots: Vec<PoolSnapshot>,
        now_ms: u64,
    ) -> StorageCommand {
        if let Some(meta) = self.collectors.get_mut(&(exchange, pool)) {
            meta.state = CollectorState::Healthy;
            meta.last_ok_ts_ms = Some(now_ms);
            meta.last_error = None;
            meta.asset_count = snapshots.len();
        }
        let mut present = HashSet::with_capacity(snapshots.len());
        for snap in &mut snapshots {
            snap.exchange = exchange;
            snap.pool = pool;
            normalize_snapshot(snap);
            present.insert(snap.asset.clone());
            self.upsert_series_point(snap.clone(), now_ms, row_status_for(snap), now_ms);
        }
        self.series
            .retain(|(ex, pk, asset), _| (*ex, *pk) != (exchange, pool) || present.contains(asset));
        StorageCommand::PersistBatch {
            ts_ms: now_ms,
            snapshots,
        }
    }

    fn apply_pool_error(&mut self, ex: Exchange, pool: PoolKind, message: String, now_ms: u64) {
        let timeout = self.stale_timeout_ms;
        let mut expired = false;
        if let Some(meta) = self.collectors.get_mut(&(ex, pool)) {
            expired = is_expired(meta.last_ok_ts_ms, now_ms, timeout);
            meta.last_error = Some(message);
            meta.state = if expired {
                CollectorState::Stale
            } else {
                CollectorState::Backoff
            };
        }
        if expired {
            self.set_pool_rows_status(ex, pool, PoolStatus::Stale);
        }
    }

    fn set_pool_rows_status(&mut self, exchange: Exchange, pool: PoolKind, status: PoolStatus) {
        for ((ex, pk, _), entry) in &mut self.series {
            if (*ex, *pk) == (exchange, pool) {
                entry.status = status;
            }
        }
    }

    fn upsert_series_point(&mut self, snap: PoolSnapshot, ts: u64, status: PoolStatus, now: u64) {
        let anchor = TimeAnchor {
            ts_ms: ts,
            available: snap.available,
            quota_bound: snap.quota_bound,
            apr: snap.apr,
        };
        let entry = self
            .series
            .entry((snap.exchange, snap.pool, snap.asset.clone()))
            .or_insert_with(|| SeriesState {
                latest: snap.clone(),
                status,
                updated_ts_ms: ts,
                anchors: VecDeque::new(),
            });
        (entry.latest, entry.status, entry.updated_ts_ms) = (snap, status, ts);
        push_anchor(&mut entry.anchors, anchor, now);
    }
}

fn is_expired(last_ok_ts_ms: Option<u64>, now_ms: u64, timeout_ms: u64) -> bool {
    last_ok_ts_ms.is_none_or(|ts| now_ms.saturating_sub(ts) > timeout_ms)
}

fn normalize_snapshot(snap: &mut PoolSnapshot) {
    let trimmed = snap.asset.trim();
    if trimmed.len() != snap.asset.len() || trimmed.bytes().any(|b| b.is_ascii_lowercase()) {
        snap.asset = trimmed.to_ascii_uppercase();
    }
    if snap.available == 0.0 {
        snap.available = 0.0;
    }
}

fn row_status_for(snap: &PoolSnapshot) -> PoolStatus {
    if snap.quota_bound == QuotaBound::Exact && snap.available == 0.0 {
        PoolStatus::Depleted
    } else {
        PoolStatus::Healthy
    }
}

fn build_row_view(series: &SeriesState, now_ms: u64, timeout_ms: u64) -> PoolRowView {
    let (c, ts) = (&series.latest, series.updated_ts_ms);
    let [delta_15m, delta_1h, delta_24h] =
        compute_all_window_deltas(c, &series.anchors, ts, now_ms, timeout_ms);
    PoolRowView {
        exchange: c.exchange,
        pool: c.pool,
        asset: c.asset.clone(),
        status: series.status,
        available: c.available,
        quota_bound: c.quota_bound,
        usdt_price: c.usdt_price,
        usdt_value: c.usdt_value,
        apr: c.apr,
        raw_rate: c.raw_rate,
        raw_rate_period: c.raw_rate_period,
        updated_ts_ms: series.updated_ts_ms,
        delta_15m,
        delta_1h,
        delta_24h,
    }
}

fn unix_now_ms() -> u64 {
    u64::try_from(chrono::Utc::now().timestamp_millis()).unwrap_or(0)
}

pub async fn run_engine_loop(
    mut engine: Engine,
    mut channels: EngineChannels,
    retention_days: u64,
) {
    let boot_ms = unix_now_ms();
    channels
        .dash_tx
        .send_replace(Arc::new(engine.build_dashboard(boot_ms)));
    let mut tick = tokio::time::interval(Duration::from_secs(ENGINE_TICK_SECS));
    tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let retention_ms = retention_days.saturating_mul(DAY_MS);
    let mut last_prune_ms = boot_ms;

    loop {
        tokio::select! {
            maybe_ev = channels.event_rx.recv() => {
                let Some(first_ev) = maybe_ev else { break };
                let now_ms = unix_now_ms();
                if let Some(cmd) = engine.on_event(first_ev, now_ms) {
                    let _ = channels.storage_tx.send(cmd).await;
                }
                while let Ok(ev) = channels.event_rx.try_recv() {
                    if let Some(cmd) = engine.on_event(ev, now_ms) {
                        let _ = channels.storage_tx.send(cmd).await;
                    }
                }
                engine.on_tick(now_ms);
                channels.dash_tx.send_replace(Arc::new(engine.build_dashboard(now_ms)));
            }
            _ = tick.tick() => {
                let now_ms = unix_now_ms();
                engine.on_tick(now_ms);
                channels.dash_tx.send_replace(Arc::new(engine.build_dashboard(now_ms)));
                if now_ms.saturating_sub(last_prune_ms) >= PRUNE_INTERVAL_MS {
                    last_prune_ms = now_ms;
                    let cutoff_ts_ms = now_ms.saturating_sub(retention_ms);
                    let _ = channels.storage_tx.send(StorageCommand::PruneBefore { cutoff_ts_ms }).await;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{RatePeriod, SignalKind};

    fn make_snap(
        exchange: Exchange,
        pool: PoolKind,
        asset: &str,
        available: f64,
        bound: QuotaBound,
    ) -> PoolSnapshot {
        PoolSnapshot {
            exchange,
            pool,
            asset: asset.to_string(),
            available,
            quota_bound: bound,
            usdt_price: Some(1.0),
            usdt_value: Some(available),
            apr: Some(0.05),
            raw_rate: Some(0.05),
            raw_rate_period: Some(RatePeriod::Annual),
            source_ts_ms: 0,
        }
    }

    fn feed_batch(
        engine: &mut Engine,
        exchange: Exchange,
        pool: PoolKind,
        now_ms: u64,
        snapshots: Vec<PoolSnapshot>,
    ) -> Option<StorageCommand> {
        engine.on_event(
            CollectorEvent::PoolBatch {
                exchange,
                pool,
                fetched_at_ms: now_ms,
                snapshots,
            },
            now_ms,
        )
    }

    #[test]
    fn deltas_15m_1h_24h_and_seed_history_replay_are_deterministic() {
        let t0 = 1_700_000_000_000_u64;
        let points = [
            (t0, 1000.0, 0.02),
            (t0 + 23 * 3_600_000, 500.0, 0.04),
            (t0 + 23 * 3_600_000 + 2_700_000, 200.0, 0.06),
            (t0 + 86_400_000, 100.0, 0.10),
        ];

        let mut live = Engine::new(180_000);
        let mut history_rows = Vec::new();
        for (ts, avail, apr) in points {
            let mut snap = make_snap(
                Exchange::Binance,
                PoolKind::CrossMargin,
                "BTC",
                avail,
                QuotaBound::Exact,
            );
            snap.usdt_price = Some(100.0);
            snap.usdt_value = Some(avail * 100.0);
            snap.apr = Some(apr);
            history_rows.push((ts, snap.clone()));
            let cmd = feed_batch(
                &mut live,
                Exchange::Binance,
                PoolKind::CrossMargin,
                ts,
                vec![snap],
            );
            assert!(matches!(cmd, Some(StorageCommand::PersistBatch { .. })));
        }

        let t_now = t0 + 86_400_000;
        let live_dash = live.build_dashboard(t_now);
        let row = &live_dash.rows[0];
        assert!((row.delta_15m.as_ref().unwrap().pct.unwrap() - (-0.5)).abs() < 1e-12);
        assert!((row.delta_1h.as_ref().unwrap().pct.unwrap() - (-0.8)).abs() < 1e-12);
        assert!((row.delta_24h.as_ref().unwrap().pct.unwrap() - (-0.9)).abs() < 1e-12);
        assert!((row.delta_15m.as_ref().unwrap().apr_diff.unwrap() - 0.04).abs() < 1e-12);

        let mut replayed = Engine::new(180_000);
        replayed.seed_history(&history_rows, t_now);
        let replayed_dash = replayed.build_dashboard(t_now);
        assert_eq!(replayed_dash.rows, live_dash.rows);
        assert_eq!(replayed_dash.anomalies, live_dash.anomalies);
    }

    #[test]
    fn okx_bound_transitions_and_micro_cap_dust_in_engine() {
        let mut engine = Engine::new(180_000);
        let (t0, t1) = (10_000_000_u64, 10_060_000_u64);
        let okx = Exchange::Okx;
        let mp = PoolKind::MarketLoan;

        let b0 = vec![
            make_snap(okx, mp, "BTC", 1000.0, QuotaBound::LowerBound),
            make_snap(okx, mp, "ETH", 2000.0, QuotaBound::LowerBound),
        ];
        feed_batch(&mut engine, okx, mp, t0, b0);
        let d0 = vec![make_snap(
            Exchange::KuCoin,
            PoolKind::Margin,
            "DUST",
            3.0,
            QuotaBound::Exact,
        )];
        feed_batch(&mut engine, Exchange::KuCoin, PoolKind::Margin, t0, d0);

        let b1 = vec![
            make_snap(okx, mp, "BTC", 850.0, QuotaBound::Exact),
            make_snap(okx, mp, "ETH", 1000.0, QuotaBound::LowerBound),
        ];
        feed_batch(&mut engine, okx, mp, t1, b1);
        let d1 = vec![make_snap(
            Exchange::KuCoin,
            PoolKind::Margin,
            "DUST",
            1.0,
            QuotaBound::Exact,
        )];
        feed_batch(&mut engine, Exchange::KuCoin, PoolKind::Margin, t1, d1);

        let dash = engine.build_dashboard(t1);
        assert_eq!(dash.anomalies.w15m.drops.len(), 1);
        assert_eq!(dash.anomalies.w15m.drops[0].asset, "DUST");
        assert_eq!(dash.anomalies.w15m.signals.len(), 1);
        assert_eq!(dash.anomalies.w15m.signals[0].asset, "BTC");
        assert_eq!(
            dash.anomalies.w15m.signals[0].signal_kind,
            SignalKind::OkxBrokeBound
        );
    }

    #[test]
    fn collector_error_staleness_transition_and_recovery() {
        let mut engine = Engine::new(180_000);
        let t0 = 5_000_000_u64;

        feed_batch(
            &mut engine,
            Exchange::Bybit,
            PoolKind::SpotMarginFlex,
            t0,
            vec![
                make_snap(
                    Exchange::Bybit,
                    PoolKind::SpotMarginFlex,
                    "SOL",
                    100.0,
                    QuotaBound::Exact,
                ),
                make_snap(
                    Exchange::Bybit,
                    PoolKind::SpotMarginFlex,
                    "OLD",
                    50.0,
                    QuotaBound::Exact,
                ),
            ],
        );

        engine.on_event(
            CollectorEvent::PoolError {
                exchange: Exchange::Bybit,
                pool: PoolKind::SpotMarginFlex,
                failed_at_ms: t0 + 60_000,
                message: "HTTP 429".to_string(),
            },
            t0 + 60_000,
        );
        let backoff_dash = engine.build_dashboard(t0 + 60_000);
        let bybit_col = backoff_dash
            .collectors
            .iter()
            .find(|c| (c.exchange, c.pool) == (Exchange::Bybit, PoolKind::SpotMarginFlex))
            .unwrap();
        assert_eq!(bybit_col.state, CollectorState::Backoff);
        assert_eq!(backoff_dash.rows[0].status, PoolStatus::Healthy);

        engine.on_tick(t0 + 180_001);
        let stale_dash = engine.build_dashboard(t0 + 180_001);
        let bybit_stale = stale_dash
            .collectors
            .iter()
            .find(|c| (c.exchange, c.pool) == (Exchange::Bybit, PoolKind::SpotMarginFlex))
            .unwrap();
        assert_eq!(bybit_stale.state, CollectorState::Stale);
        assert!(
            stale_dash
                .rows
                .iter()
                .all(|r| r.status == PoolStatus::Stale)
        );

        feed_batch(
            &mut engine,
            Exchange::Bybit,
            PoolKind::SpotMarginFlex,
            t0 + 200_000,
            vec![make_snap(
                Exchange::Bybit,
                PoolKind::SpotMarginFlex,
                "SOL",
                0.0,
                QuotaBound::Exact,
            )],
        );
        let rec_dash = engine.build_dashboard(t0 + 200_000);
        assert_eq!(rec_dash.rows.len(), 1);
        assert_eq!(rec_dash.rows[0].asset, "SOL");
        assert_eq!(rec_dash.rows[0].status, PoolStatus::Depleted);
    }

    #[tokio::test]
    async fn engine_loop_publishes_dashboard_and_forwards_storage() {
        let engine = Engine::new(180_000);
        let (event_tx, event_rx) = mpsc::channel(8);
        let (storage_tx, mut storage_rx) = mpsc::channel(8);
        let (dash_tx, dash_rx) = watch::channel(Arc::new(DashboardView::default()));

        let handle = tokio::spawn(run_engine_loop(
            engine,
            EngineChannels {
                event_rx,
                storage_tx,
                dash_tx,
            },
            30,
        ));

        event_tx
            .send(CollectorEvent::PoolBatch {
                exchange: Exchange::Binance,
                pool: PoolKind::VipFixed,
                fetched_at_ms: 1_000,
                snapshots: vec![make_snap(
                    Exchange::Binance,
                    PoolKind::VipFixed,
                    "USDT",
                    5000.0,
                    QuotaBound::Exact,
                )],
            })
            .await
            .unwrap();
        drop(event_tx);
        handle.await.unwrap();

        let cmd = storage_rx.recv().await.unwrap();
        assert!(matches!(cmd, StorageCommand::PersistBatch { .. }));
        let view = dash_rx.borrow().clone();
        assert_eq!(view.rows.len(), 1);
        assert_eq!(view.rows[0].asset, "USDT");
    }

    #[test]
    fn seed_history_prunes_disappeared_coins_and_stale_gap_avoids_false_15m_signals() {
        let t_now = 50 * 3_600_000_u64;
        let t_old = t_now - 10 * 3_600_000;
        let t_rec = t_now - 60_000;
        let (okx, mp) = (Exchange::Okx, PoolKind::MarketLoan);

        let rows = vec![
            (
                t_old,
                make_snap(okx, mp, "BTC", 1000.0, QuotaBound::LowerBound),
            ),
            (
                t_old,
                make_snap(okx, mp, "DELISTED", 500.0, QuotaBound::Exact),
            ),
            (t_rec, make_snap(okx, mp, "BTC", 850.0, QuotaBound::Exact)),
            (t_now, make_snap(okx, mp, "BTC", 850.0, QuotaBound::Exact)),
        ];

        let mut seeded = Engine::new(180_000);
        seeded.seed_history(&rows, t_now);
        let dash = seeded.build_dashboard(t_now);

        assert_eq!(dash.rows.len(), 1);
        assert_eq!(dash.rows[0].asset, "BTC");
        assert_eq!(dash.rows[0].status, PoolStatus::Healthy);
        let col = dash
            .collectors
            .iter()
            .find(|c| (c.exchange, c.pool) == (okx, mp))
            .unwrap();
        assert_eq!(col.state, CollectorState::Healthy);
        assert_eq!(col.asset_count, 1);

        assert!(dash.anomalies.w15m.signals.is_empty());
        assert!(dash.anomalies.w1h.signals.is_empty());
        assert_eq!(dash.anomalies.w24h.signals.len(), 1);
        assert_eq!(
            dash.anomalies.w24h.signals[0].signal_kind,
            SignalKind::OkxBrokeBound
        );
    }
}
