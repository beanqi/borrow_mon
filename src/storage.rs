use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

use rusqlite::{Connection, OpenFlags, Params, Row, params};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use crate::types::{
    ALL_POOLS, AssetHistoryResponse, Exchange, HistoryPoint, PoolHistorySeries, PoolKind,
    PoolSnapshot, QuotaBound, RatePeriod, StorageCommand, pool_label,
};

const BUSY_TIMEOUT_MS: u64 = 5_000;
const SELECT_COLS: &str = "ts_ms, exchange, pool, asset, available, quota_bound, \
                           usdt_price, usdt_value, apr, raw_rate, raw_rate_period, source_ts_ms";
const SCHEMA_SQL: &str = "
CREATE TABLE IF NOT EXISTS pool_snapshots (
    ts_ms INTEGER NOT NULL,
    exchange TEXT NOT NULL,
    pool TEXT NOT NULL,
    asset TEXT NOT NULL,
    available REAL NOT NULL,
    quota_bound TEXT NOT NULL,
    usdt_price REAL,
    usdt_value REAL,
    apr REAL,
    raw_rate REAL,
    raw_rate_period TEXT,
    source_ts_ms INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_pool_snapshots_asset_ts ON pool_snapshots (asset, ts_ms);
CREATE INDEX IF NOT EXISTS idx_pool_snapshots_ts ON pool_snapshots (ts_ms);
";

const POOL_WIRE: &[(PoolKind, &str)] = &[
    (PoolKind::CrossMargin, "cross_margin"),
    (PoolKind::VipFixed, "vip_fixed"),
    (PoolKind::SpotMarginFlex, "spot_margin_flex"),
    (PoolKind::SpotMarginFixed, "spot_margin_fixed"),
    (PoolKind::CryptoLoanFlex, "crypto_loan_flex"),
    (PoolKind::CryptoLoanFixed, "crypto_loan_fixed"),
    (PoolKind::Margin, "margin"),
    (PoolKind::MarketLoan, "market_loan"),
    (PoolKind::VipLoan, "vip_loan"),
];
const BOUND_WIRE: &[(QuotaBound, &str)] = &[
    (QuotaBound::Exact, "exact"),
    (QuotaBound::LowerBound, "lower_bound"),
];
const PERIOD_WIRE: &[(RatePeriod, &str)] = &[
    (RatePeriod::Hourly, "hourly"),
    (RatePeriod::Daily, "daily"),
    (RatePeriod::Annual, "annual"),
];

pub fn init_db(db_path: &Path) -> Result<Connection, String> {
    if let Some(parent) = db_path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)
            .map_err(|e| format!("failed to create db directory {}: {e}", parent.display()))?;
    }
    let conn = Connection::open(db_path)
        .map_err(|e| format!("failed to open sqlite db {}: {e}", db_path.display()))?;
    conn.busy_timeout(Duration::from_millis(BUSY_TIMEOUT_MS))
        .map_err(|e| format!("failed to configure busy_timeout: {e}"))?;
    conn.pragma_update(None, "journal_mode", "WAL")
        .map_err(|e| format!("failed to enable WAL mode: {e}"))?;
    conn.pragma_update(None, "synchronous", "NORMAL")
        .map_err(|e| format!("failed to set synchronous=NORMAL: {e}"))?;
    conn.execute_batch(SCHEMA_SQL)
        .map_err(|e| format!("failed to initialize sqlite schema: {e}"))?;
    Ok(conn)
}

pub fn persist_batch(
    conn: &mut Connection,
    ts_ms: u64,
    snapshots: &[PoolSnapshot],
) -> Result<(), String> {
    if snapshots.is_empty() {
        return Ok(());
    }
    let ts_i64 = i64::try_from(ts_ms).map_err(|e| format!("ts_ms overflow: {e}"))?;
    let tx = conn
        .transaction()
        .map_err(|e| format!("failed to begin sqlite transaction: {e}"))?;
    {
        let sql = format!(
            "INSERT INTO pool_snapshots ({SELECT_COLS}) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)"
        );
        let mut stmt = tx
            .prepare_cached(&sql)
            .map_err(|e| format!("failed to prepare snapshot insert: {e}"))?;
        for snap in snapshots {
            let src_i64 = i64::try_from(snap.source_ts_ms)
                .map_err(|e| format!("source_ts_ms overflow: {e}"))?;
            let asset = snap.asset.trim().to_ascii_uppercase();
            stmt.execute(params![
                ts_i64,
                snap.exchange.as_str(),
                to_wire(POOL_WIRE, snap.pool),
                asset,
                snap.available,
                to_wire(BOUND_WIRE, snap.quota_bound),
                snap.usdt_price,
                snap.usdt_value,
                snap.apr,
                snap.raw_rate,
                snap.raw_rate_period.map(|p| to_wire(PERIOD_WIRE, p)),
                src_i64,
            ])
            .map_err(|e| format!("failed to insert snapshot row: {e}"))?;
        }
    }
    tx.commit()
        .map_err(|e| format!("failed to commit snapshot batch: {e}"))
}

pub fn prune_before(conn: &Connection, cutoff_ts_ms: u64) -> Result<usize, String> {
    let cutoff_i64 =
        i64::try_from(cutoff_ts_ms).map_err(|e| format!("cutoff_ts_ms overflow: {e}"))?;
    conn.execute(
        "DELETE FROM pool_snapshots WHERE ts_ms < ?1",
        params![cutoff_i64],
    )
    .map_err(|e| format!("failed to prune old snapshots: {e}"))
}

pub fn load_recent_snapshots(
    db_path: &Path,
    since_ts_ms: u64,
) -> Result<Vec<(u64, PoolSnapshot)>, String> {
    if !db_path.exists() {
        return Ok(Vec::new());
    }
    let since_i64 = i64::try_from(since_ts_ms).map_err(|e| format!("since_ts_ms overflow: {e}"))?;
    let conn = open_readonly(db_path)?;
    let sql = format!(
        "SELECT {SELECT_COLS} FROM pool_snapshots WHERE ts_ms >= ?1 ORDER BY ts_ms ASC, rowid ASC"
    );
    read_snapshots(&conn, &sql, params![since_i64])
}

pub fn query_asset_history(
    db_path: &Path,
    asset: &str,
    since_ms: u64,
) -> Result<AssetHistoryResponse, String> {
    let normalized = asset.trim().to_ascii_uppercase();
    if normalized.is_empty() {
        return Err("asset cannot be empty".to_string());
    }
    let since_i64 = i64::try_from(since_ms).map_err(|e| format!("since_ms overflow: {e}"))?;
    let conn = open_readonly(db_path)?;
    let sql = format!(
        "SELECT {SELECT_COLS} FROM pool_snapshots \
         WHERE asset = ?1 AND ts_ms >= ?2 ORDER BY ts_ms ASC, rowid ASC"
    );
    let mut grouped: BTreeMap<(Exchange, PoolKind), Vec<HistoryPoint>> = BTreeMap::new();
    for (ts_ms, snap) in read_snapshots(&conn, &sql, params![normalized, since_i64])? {
        grouped
            .entry((snap.exchange, snap.pool))
            .or_default()
            .push(HistoryPoint {
                ts_ms,
                available: snap.available,
                quota_bound: snap.quota_bound,
                usdt_value: snap.usdt_value,
                apr: snap.apr,
                raw_rate: snap.raw_rate,
                raw_rate_period: snap.raw_rate_period,
            });
    }
    let series = ALL_POOLS
        .iter()
        .filter_map(|&(exchange, pool)| {
            grouped
                .remove(&(exchange, pool))
                .map(|points| PoolHistorySeries {
                    exchange,
                    pool,
                    label: pool_label(exchange, pool).to_string(),
                    points,
                })
        })
        .collect();
    Ok(AssetHistoryResponse {
        asset: normalized,
        since_ms,
        series,
    })
}

pub fn spawn_storage_writer(
    db_path: PathBuf,
    mut rx: mpsc::Receiver<StorageCommand>,
) -> Result<JoinHandle<()>, String> {
    let mut conn = init_db(&db_path)?;
    Ok(tokio::task::spawn_blocking(move || {
        while let Some(cmd) = rx.blocking_recv() {
            let res = match cmd {
                StorageCommand::PersistBatch { ts_ms, snapshots } => {
                    persist_batch(&mut conn, ts_ms, &snapshots)
                }
                StorageCommand::PruneBefore { cutoff_ts_ms } => {
                    prune_before(&conn, cutoff_ts_ms).map(|_| ())
                }
            };
            if let Err(err) = res {
                eprintln!("storage writer error ({}): {err}", db_path.display());
            }
        }
    }))
}

fn open_readonly(db_path: &Path) -> Result<Connection, String> {
    let conn = Connection::open_with_flags(db_path, OpenFlags::SQLITE_OPEN_READ_ONLY)
        .map_err(|e| format!("failed to open readonly db {}: {e}", db_path.display()))?;
    conn.busy_timeout(Duration::from_millis(BUSY_TIMEOUT_MS))
        .map_err(|e| format!("failed to configure readonly busy_timeout: {e}"))?;
    Ok(conn)
}

fn read_snapshots<P: Params>(
    conn: &Connection,
    sql: &str,
    params: P,
) -> Result<Vec<(u64, PoolSnapshot)>, String> {
    let mut stmt = conn
        .prepare(sql)
        .map_err(|e| format!("sqlite prepare error: {e}"))?;
    let mut rows = stmt
        .query(params)
        .map_err(|e| format!("sqlite query error: {e}"))?;
    let mut out = Vec::new();
    while let Some(row) = rows.next().map_err(|e| format!("sqlite step error: {e}"))? {
        if let Some(item) = decode_snapshot_row(row).map_err(|e| format!("row decode: {e}"))? {
            out.push(item);
        }
    }
    Ok(out)
}

fn decode_snapshot_row(row: &Row<'_>) -> rusqlite::Result<Option<(u64, PoolSnapshot)>> {
    let (ts_raw, src_raw): (i64, i64) = (row.get(0)?, row.get(11)?);
    let (ex_raw, pool_raw, asset, bound_raw): (String, String, String, String) =
        (row.get(1)?, row.get(2)?, row.get(3)?, row.get(5)?);
    let available: f64 = row.get(4)?;
    let clean = |idx: usize| -> rusqlite::Result<Option<f64>> {
        Ok(row
            .get::<_, Option<f64>>(idx)?
            .filter(|v| v.is_finite() && *v >= 0.0))
    };
    let period_raw: Option<String> = row.get(10)?;
    let (Ok(ts_ms), Ok(source_ts_ms)) = (u64::try_from(ts_raw), u64::try_from(src_raw)) else {
        return Ok(None);
    };
    let (Some(exchange), Some(pool), Some(quota_bound)) = (
        Exchange::from_str(&ex_raw),
        from_wire(POOL_WIRE, &pool_raw),
        from_wire(BOUND_WIRE, &bound_raw),
    ) else {
        return Ok(None);
    };
    if !available.is_finite() || available < 0.0 {
        return Ok(None);
    }
    Ok(Some((
        ts_ms,
        PoolSnapshot {
            exchange,
            pool,
            asset,
            available,
            quota_bound,
            usdt_price: clean(6)?,
            usdt_value: clean(7)?,
            apr: clean(8)?,
            raw_rate: clean(9)?,
            raw_rate_period: period_raw
                .as_deref()
                .and_then(|s| from_wire(PERIOD_WIRE, s)),
            source_ts_ms,
        },
    )))
}

fn to_wire<T: Copy + Eq>(table: &[(T, &'static str)], key: T) -> &'static str {
    table
        .iter()
        .find_map(|&(k, s)| (k == key).then_some(s))
        .unwrap_or("unknown")
}

fn from_wire<T: Copy>(table: &[(T, &str)], raw: &str) -> Option<T> {
    table.iter().find_map(|&(k, s)| (s == raw).then_some(k))
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};

    use super::*;

    static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

    fn temp_db_path(label: &str) -> PathBuf {
        let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
        std::env::temp_dir()
            .join(format!("borrow_mon_storage_{}_{seq}", std::process::id()))
            .join(format!("{label}.db"))
    }

    fn cleanup_db(db_path: &Path) {
        if let Some(dir) = db_path.parent() {
            let _ = fs::remove_dir_all(dir);
        }
    }

    fn sample_snap(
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
            usdt_price: Some(90_000.0),
            usdt_value: Some(available * 90_000.0),
            apr: Some(0.05),
            raw_rate: Some(0.05 / 365.0),
            raw_rate_period: Some(RatePeriod::Daily),
            source_ts_ms: 1_700_000_000_000,
        }
    }

    #[test]
    fn sqlite_wal_roundtrip_history_prune_and_recent_load() {
        let db_path = temp_db_path("roundtrip");
        cleanup_db(&db_path);

        assert!(load_recent_snapshots(&db_path, 0).unwrap().is_empty());

        let mut conn = init_db(&db_path).unwrap();
        let okx_t1 = sample_snap(
            Exchange::Okx,
            PoolKind::MarketLoan,
            "btc",
            1000.0,
            QuotaBound::LowerBound,
        );
        let bn_t1 = sample_snap(
            Exchange::Binance,
            PoolKind::CrossMargin,
            "BTC",
            42.5,
            QuotaBound::Exact,
        );
        persist_batch(&mut conn, 1_000, &[okx_t1, bn_t1]).unwrap();

        let okx_t2 = sample_snap(
            Exchange::Okx,
            PoolKind::MarketLoan,
            "BTC",
            850.0,
            QuotaBound::Exact,
        );
        persist_batch(&mut conn, 2_000, &[okx_t2]).unwrap();

        let hist = query_asset_history(&db_path, " btc ", 0).unwrap();
        assert_eq!(hist.asset, "BTC");
        assert_eq!(hist.series.len(), 2);
        assert_eq!(hist.series[0].exchange, Exchange::Binance);
        assert_eq!(hist.series[0].points.len(), 1);
        assert_eq!(hist.series[1].exchange, Exchange::Okx);
        assert_eq!(hist.series[1].points.len(), 2);
        assert_eq!(hist.series[1].points[0].quota_bound, QuotaBound::LowerBound);
        assert_eq!(hist.series[1].points[1].available, 850.0);

        let pruned = prune_before(&conn, 1_500).unwrap();
        assert_eq!(pruned, 2);

        let remaining = load_recent_snapshots(&db_path, 0).unwrap();
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].0, 2_000);
        assert_eq!(remaining[0].1.available, 850.0);

        drop(conn);
        cleanup_db(&db_path);
    }

    #[tokio::test]
    async fn storage_writer_processes_commands_until_channel_closes() {
        let db_path = temp_db_path("writer");
        cleanup_db(&db_path);

        let (tx, rx) = mpsc::channel(8);
        let handle = spawn_storage_writer(db_path.clone(), rx).unwrap();

        tx.send(StorageCommand::PersistBatch {
            ts_ms: 10_000,
            snapshots: vec![sample_snap(
                Exchange::KuCoin,
                PoolKind::Margin,
                "ETH",
                120.0,
                QuotaBound::Exact,
            )],
        })
        .await
        .unwrap();
        tx.send(StorageCommand::PersistBatch {
            ts_ms: 20_000,
            snapshots: vec![sample_snap(
                Exchange::KuCoin,
                PoolKind::Margin,
                "ETH",
                90.0,
                QuotaBound::Exact,
            )],
        })
        .await
        .unwrap();
        tx.send(StorageCommand::PruneBefore {
            cutoff_ts_ms: 15_000,
        })
        .await
        .unwrap();
        drop(tx);
        handle.await.unwrap();

        let rows = load_recent_snapshots(&db_path, 0).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].0, 20_000);
        assert_eq!(rows[0].1.asset, "ETH");

        cleanup_db(&db_path);
    }
}
