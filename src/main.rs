use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;

use tokio::net::TcpListener;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;

use borrow_mon::collectors::binance::run_binance_collector;
use borrow_mon::collectors::bitget::run_bitget_collector;
use borrow_mon::collectors::bybit::run_bybit_collector;
use borrow_mon::collectors::gate::run_gate_collector;
use borrow_mon::collectors::kucoin::run_kucoin_collector;
use borrow_mon::collectors::okx::run_okx_collector;
use borrow_mon::config::AppConfig;
use borrow_mon::engine::{Engine, EngineChannels, run_engine_loop};
use borrow_mon::types::{CollectorEvent, Exchange, StorageCommand};
use borrow_mon::{embedded_assets, sign, storage, web};

const HTTP_TIMEOUT_SECS: u64 = 15;
const CHANNEL_CAPACITY: usize = 256;
const SEED_LOOKBACK_MS: u64 = 25 * 3_600_000;

fn unix_now_ms() -> u64 {
    u64::try_from(chrono::Utc::now().timestamp_millis()).unwrap_or(0)
}

fn format_exchange_modes(cfg: &AppConfig) -> (String, String) {
    let mut configured = Vec::new();
    let mut keyless = Vec::new();
    for ex in Exchange::ALL {
        if cfg.is_exchange_configured(ex) {
            configured.push(ex.as_str());
        } else {
            keyless.push(ex.as_str());
        }
    }
    let join_or_none = |items: &[&str]| {
        if items.is_empty() {
            "none".to_string()
        } else {
            items.join(",")
        }
    };
    (join_or_none(&configured), join_or_none(&keyless))
}

fn format_startup_banner(
    cfg: &AppConfig,
    local_addr: SocketAddr,
    seeded_snapshots: usize,
) -> String {
    let (configured, keyless) = format_exchange_modes(cfg);
    format!(
        "borrow_mon listening on http://{local_addr}\n\
         db_path={} (seeded_snapshots={seeded_snapshots}) poll={}s stale={}s retention={}d\n\
         exchanges: configured=[{configured}] keyless=[{keyless}]",
        cfg.db_path, cfg.poll_interval_secs, cfg.stale_timeout_secs, cfg.retention_days
    )
}

fn spawn_collectors(
    cfg: &AppConfig,
    client: reqwest::Client,
    event_tx: mpsc::Sender<CollectorEvent>,
) -> [JoinHandle<()>; 6] {
    let poll_secs = cfg.poll_interval_secs;
    [
        tokio::spawn(run_binance_collector(
            client.clone(),
            cfg.binance.clone(),
            poll_secs,
            event_tx.clone(),
        )),
        tokio::spawn(run_bitget_collector(
            client.clone(),
            poll_secs,
            event_tx.clone(),
        )),
        tokio::spawn(run_bybit_collector(
            client.clone(),
            cfg.bybit.clone(),
            poll_secs,
            event_tx.clone(),
        )),
        tokio::spawn(run_gate_collector(
            client.clone(),
            cfg.proxy_url.clone(),
            poll_secs,
            event_tx.clone(),
        )),
        tokio::spawn(run_kucoin_collector(
            client.clone(),
            cfg.kucoin.clone(),
            poll_secs,
            event_tx.clone(),
        )),
        tokio::spawn(run_okx_collector(
            client,
            cfg.okx.clone(),
            poll_secs,
            event_tx,
        )),
    ]
}

async fn wait_for_shutdown_signal() {
    #[cfg(unix)]
    {
        let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate());
        match sigterm {
            Ok(ref mut term) => {
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => {}
                    _ = term.recv() => {}
                }
            }
            Err(_) => {
                let _ = tokio::signal::ctrl_c().await;
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
    println!("borrow_mon shutting down gracefully...");
}

async fn shutdown_pipeline(
    collectors: [JoinHandle<()>; 6],
    engine_handle: JoinHandle<()>,
    storage_handle: JoinHandle<()>,
) {
    for handle in &collectors {
        handle.abort();
    }
    for handle in collectors {
        let _ = handle.await;
    }
    let _ = engine_handle.await;
    let _ = storage_handle.await;
}

async fn run_server(cfg: AppConfig) -> Result<(), String> {
    let client = sign::build_http_client(HTTP_TIMEOUT_SECS, cfg.proxy_url.as_deref())?;
    let db_path = PathBuf::from(&cfg.db_path);
    let now_ms = unix_now_ms();
    let recent = storage::load_recent_snapshots(&db_path, now_ms.saturating_sub(SEED_LOOKBACK_MS))?;
    let seeded_snapshots = recent.len();

    let mut engine = Engine::new(cfg.stale_timeout_secs.saturating_mul(1_000));
    engine.seed_history(&recent, now_ms);
    drop(recent);

    let (dash_tx, dash_rx) = watch::channel(Arc::new(engine.build_dashboard(now_ms)));
    let (event_tx, event_rx) = mpsc::channel::<CollectorEvent>(CHANNEL_CAPACITY);
    let (storage_tx, storage_rx) = mpsc::channel::<StorageCommand>(CHANNEL_CAPACITY);

    let storage_handle = storage::spawn_storage_writer(db_path.clone(), storage_rx)?;
    let channels = EngineChannels {
        event_rx,
        storage_tx,
        dash_tx,
    };
    let engine_handle = tokio::spawn(run_engine_loop(engine, channels, cfg.retention_days));
    let collectors = spawn_collectors(&cfg, client, event_tx);

    let router = web::build_router(dash_rx, db_path, embedded_assets());
    let listener = match TcpListener::bind(&cfg.listen_addr).await {
        Ok(l) => l,
        Err(err) => {
            shutdown_pipeline(collectors, engine_handle, storage_handle).await;
            return Err(format!("failed to bind {}: {err}", cfg.listen_addr));
        }
    };
    let local_addr = listener
        .local_addr()
        .map_err(|e| format!("failed to inspect local socket addr: {e}"))?;
    println!(
        "{}",
        format_startup_banner(&cfg, local_addr, seeded_snapshots)
    );

    let serve_res = axum::serve(listener, router)
        .with_graceful_shutdown(wait_for_shutdown_signal())
        .await
        .map_err(|e| format!("http server error: {e}"));

    shutdown_pipeline(collectors, engine_handle, storage_handle).await;
    serve_res
}

fn main() -> ExitCode {
    let cfg = match AppConfig::load_from_cli_and_env() {
        Ok(cfg) => cfg,
        Err(err) => {
            eprintln!("borrow_mon config error: {err}");
            return ExitCode::FAILURE;
        }
    };
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(err) => {
            eprintln!("borrow_mon runtime init error: {err}");
            return ExitCode::FAILURE;
        }
    };
    match runtime.block_on(run_server(cfg)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("borrow_mon runtime error: {err}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::*;
    use borrow_mon::types::{
        AssetHistoryResponse, DashboardView, PoolKind, PoolSnapshot, QuotaBound, RatePeriod,
    };

    #[test]
    fn startup_banner_distinguishes_configured_and_keyless_exchanges() {
        let mut cfg = AppConfig::default();
        let addr: SocketAddr = "127.0.0.1:18089".parse().unwrap();
        let keyless_banner = format_startup_banner(&cfg, addr, 0);
        assert!(keyless_banner.contains("http://127.0.0.1:18089"));
        assert!(keyless_banner.contains("configured=[none]"));
        assert!(keyless_banner.contains("keyless=[binance,bitget,bybit,gate,kucoin,okx]"));

        cfg.binance.api_key = "k".to_string();
        cfg.binance.api_secret = "s".to_string();
        cfg.okx.api_key = "k".to_string();
        cfg.okx.api_secret = "s".to_string();
        cfg.okx.passphrase = "p".to_string();
        let mixed_banner = format_startup_banner(&cfg, addr, 42);
        assert!(mixed_banner.contains("seeded_snapshots=42"));
        assert!(mixed_banner.contains("configured=[binance,okx]"));
        assert!(mixed_banner.contains("keyless=[bitget,bybit,gate,kucoin]"));
    }

    fn make_usdt_snap(available: f64, apr: Option<f64>, ts_ms: u64) -> PoolSnapshot {
        PoolSnapshot {
            exchange: Exchange::KuCoin,
            pool: PoolKind::Margin,
            asset: "USDT".to_string(),
            available,
            quota_bound: QuotaBound::Exact,
            usdt_price: Some(1.0),
            usdt_value: Some(available),
            apr,
            raw_rate: apr,
            raw_rate_period: apr.map(|_| RatePeriod::Annual),
            source_ts_ms: ts_ms,
        }
    }

    async fn verify_http_endpoints(addr: SocketAddr) {
        let http = sign::build_http_client(5, None).unwrap();
        let base = format!("http://{addr}");
        let html = http.get(format!("{base}/")).send().await.unwrap();
        assert_eq!(html.status().as_u16(), 200);
        assert!(html.text().await.unwrap().contains("/app.js"));

        let dash: DashboardView = http
            .get(format!("{base}/api/dashboard"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(dash.total_pools, 13);
        assert_eq!(dash.rows.len(), 1);
        assert_eq!(dash.rows[0].available, 750_000.0);
        assert!(dash.rows[0].delta_15m.is_some());

        let hist: AssetHistoryResponse = http
            .get(format!("{base}/api/history?asset=USDT&since_ms=0"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(hist.series.len(), 1);
        assert_eq!(hist.series[0].points.len(), 2);
    }

    #[tokio::test]
    async fn wired_pipeline_seeds_db_serves_embedded_assets_and_flushes_on_shutdown() {
        let tmp_dir =
            std::env::temp_dir().join(format!("borrow_mon_main_pipeline_{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp_dir);
        let db_path = tmp_dir.join("pipeline.db");
        let now_ms = unix_now_ms();
        let seed_ts = now_ms.saturating_sub(16 * 60_000);
        let seed_snap = make_usdt_snap(1_000_000.0, None, seed_ts);
        {
            let mut conn = storage::init_db(&db_path).unwrap();
            storage::persist_batch(&mut conn, seed_ts, std::slice::from_ref(&seed_snap)).unwrap();
        }

        let recent =
            storage::load_recent_snapshots(&db_path, now_ms.saturating_sub(SEED_LOOKBACK_MS))
                .unwrap();
        assert_eq!(recent.len(), 1);

        let mut engine = Engine::new(180_000);
        engine.seed_history(&recent, now_ms);
        let (dash_tx, dash_rx) = watch::channel(Arc::new(engine.build_dashboard(now_ms)));
        let (event_tx, event_rx) = mpsc::channel::<CollectorEvent>(CHANNEL_CAPACITY);
        let (storage_tx, storage_rx) = mpsc::channel::<StorageCommand>(CHANNEL_CAPACITY);

        let storage_handle = storage::spawn_storage_writer(db_path.clone(), storage_rx).unwrap();
        let channels = EngineChannels {
            event_rx,
            storage_tx,
            dash_tx,
        };
        let engine_handle = tokio::spawn(run_engine_loop(engine, channels, 30));

        event_tx
            .send(CollectorEvent::PoolBatch {
                exchange: Exchange::KuCoin,
                pool: PoolKind::Margin,
                fetched_at_ms: now_ms,
                snapshots: vec![make_usdt_snap(750_000.0, Some(0.08), now_ms)],
            })
            .await
            .unwrap();
        drop(event_tx);
        engine_handle.await.unwrap();
        storage_handle.await.unwrap();

        let assets = embedded_assets();
        assert!(assets.index_html.contains("BORROW_MON"));
        assert!(assets.style_css.contains("--"));
        assert!(assets.app_js.contains("/api/dashboard"));

        let router = web::build_router(dash_rx, db_path, assets);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
        let server_handle = tokio::spawn(async move {
            axum::serve(listener, router)
                .with_graceful_shutdown(async {
                    let _ = stop_rx.await;
                })
                .await
                .unwrap();
        });

        verify_http_endpoints(addr).await;
        let _ = stop_tx.send(());
        server_handle.await.unwrap();
        let _ = fs::remove_dir_all(&tmp_dir);
    }
}
