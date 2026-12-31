use std::collections::HashMap;
use std::future::Future;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tokio::sync::mpsc;
use tokio::task::{JoinError, JoinSet};
use tokio::time::MissedTickBehavior;

use crate::sign;
use crate::types::{CollectorEvent, Exchange, PoolKind, PoolSnapshot};

pub mod binance;
pub mod bitget;
pub mod bybit;
pub mod bybit_parse;
pub mod gate;
pub mod gate_soup;
pub mod kucoin;
pub mod okx;

const MAX_IN_FLIGHT: usize = 4;

#[derive(Default, Clone, Copy)]
pub(crate) struct Sched {
    pub fails: u32,
    pub next_ms: u64,
}

pub(crate) fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

pub(crate) fn paced_delay_ms(poll_secs: u64, coin_count: usize, floor_ms: u64) -> u64 {
    (poll_secs.saturating_mul(700) / u64::try_from(coin_count.max(1)).unwrap_or(1)).max(floor_ms)
}

pub(crate) fn spot_map_for(coin: &str, spot: &HashMap<String, f64>) -> HashMap<String, f64> {
    let key = coin.trim().to_ascii_uppercase();
    spot.get(&key)
        .copied()
        .map(|p| HashMap::from([(key, p)]))
        .unwrap_or_default()
}

pub(crate) async fn sleep_until(next_ms: u64) {
    tokio::time::sleep(Duration::from_millis(
        next_ms.saturating_sub(now_ms()).max(50),
    ))
    .await;
}

pub(crate) async fn emit_unconfigured(
    tx: &mpsc::Sender<CollectorEvent>,
    exchange: Exchange,
    pools: &[PoolKind],
) {
    for &pool in pools {
        if tx
            .send(CollectorEvent::PoolUnconfigured { exchange, pool })
            .await
            .is_err()
        {
            return;
        }
    }
}

pub(crate) async fn emit_pool(
    tx: &mpsc::Sender<CollectorEvent>,
    target: (Exchange, PoolKind),
    s: &mut Sched,
    timing: (u64, u64),
    res: Result<Vec<PoolSnapshot>, String>,
) -> bool {
    let (ts, (exchange, pool)) = (now_ms(), target);
    let ev = match res {
        Ok(snapshots) => {
            s.fails = 0;
            s.next_ms = timing.0.saturating_add(timing.1).max(ts + 1_000);
            CollectorEvent::PoolBatch {
                exchange,
                pool,
                fetched_at_ms: ts,
                snapshots,
            }
        }
        Err(message) => {
            s.fails = s.fails.saturating_add(1);
            s.next_ms = ts.saturating_add(sign::backoff_delay_ms(s.fails, 2_000, 120_000));
            CollectorEvent::PoolError {
                exchange,
                pool,
                failed_at_ms: ts,
                message,
            }
        }
    };
    tx.send(ev).await.is_ok()
}

fn collect_paced_item<E>(
    res: Result<Result<PoolSnapshot, E>, JoinError>,
    out: &mut Vec<PoolSnapshot>,
    on_join_err: fn(String) -> E,
) -> Result<(), E> {
    let inner = res.map_err(|e| on_join_err(format!("collector task join: {e}")))?;
    out.push(inner?);
    Ok(())
}

pub(crate) async fn run_paced_futures<I, F, E>(
    delay_ms: u64,
    tx: &mpsc::Sender<CollectorEvent>,
    tasks: I,
    on_join_err: fn(String) -> E,
) -> Result<Vec<PoolSnapshot>, E>
where
    I: IntoIterator<Item = F>,
    F: Future<Output = Result<PoolSnapshot, E>> + Send + 'static,
    E: Send + 'static,
{
    let mut set = JoinSet::new();
    let mut ticker = tokio::time::interval(Duration::from_millis(delay_ms.max(1)));
    ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut out = Vec::new();

    for fut in tasks {
        if tx.is_closed() {
            set.abort_all();
            return Ok(Vec::new());
        }
        while let Some(res) = set.try_join_next() {
            if let Err(err) = collect_paced_item(res, &mut out, on_join_err) {
                set.abort_all();
                return Err(err);
            }
        }
        if set.len() >= MAX_IN_FLIGHT
            && let Some(res) = set.join_next().await
            && let Err(err) = collect_paced_item(res, &mut out, on_join_err)
        {
            set.abort_all();
            return Err(err);
        }
        ticker.tick().await;
        set.spawn(fut);
    }
    while let Some(res) = set.join_next().await {
        if let Err(err) = collect_paced_item(res, &mut out, on_join_err) {
            set.abort_all();
            return Err(err);
        }
    }
    out.sort_by(|a, b| a.asset.cmp(&b.asset));
    Ok(out)
}
