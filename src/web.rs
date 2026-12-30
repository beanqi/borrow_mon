use std::path::{Path, PathBuf};
use std::sync::Arc;

use axum::Router;
use axum::extract::rejection::QueryRejection;
use axum::extract::{Query, State};
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use serde::{Deserialize, Serialize};
use tokio::sync::watch;

use crate::storage;
use crate::types::DashboardView;

const DAY_MS: u64 = 86_400_000;

#[derive(Debug, Clone, Copy)]
pub struct StaticAssets {
    pub index_html: &'static str,
    pub style_css: &'static str,
    pub app_js: &'static str,
}

#[derive(Debug, Deserialize)]
pub struct HistoryQuery {
    pub asset: String,
    pub since_ms: Option<u64>,
}

#[derive(Clone)]
struct AppState {
    dash_rx: watch::Receiver<Arc<DashboardView>>,
    db_path: Arc<Path>,
    assets: StaticAssets,
}

#[derive(Serialize)]
struct ErrorBody {
    error: String,
}

pub fn build_router(
    dash_rx: watch::Receiver<Arc<DashboardView>>,
    db_path: PathBuf,
    assets: StaticAssets,
) -> Router {
    let state = AppState {
        dash_rx,
        db_path: Arc::from(db_path),
        assets,
    };
    Router::new()
        .route("/", get(get_index))
        .route("/style.css", get(get_style))
        .route("/app.js", get(get_app_js))
        .route("/api/dashboard", get(get_dashboard))
        .route("/api/history", get(get_history))
        .with_state(state)
}

async fn get_index(State(state): State<AppState>) -> impl IntoResponse {
    (
        [(header::CONTENT_TYPE, "text/html; charset=utf-8")],
        state.assets.index_html,
    )
}

async fn get_style(State(state): State<AppState>) -> impl IntoResponse {
    (
        [(header::CONTENT_TYPE, "text/css; charset=utf-8")],
        state.assets.style_css,
    )
}

async fn get_app_js(State(state): State<AppState>) -> impl IntoResponse {
    (
        [(
            header::CONTENT_TYPE,
            "application/javascript; charset=utf-8",
        )],
        state.assets.app_js,
    )
}

async fn get_dashboard(State(state): State<AppState>) -> Response {
    let snapshot = state.dash_rx.borrow().clone();
    match serde_json::to_string(&*snapshot) {
        Ok(body) => json_ok(body),
        Err(err) => json_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("failed to serialize dashboard: {err}"),
        ),
    }
}

async fn get_history(
    State(state): State<AppState>,
    query: Result<Query<HistoryQuery>, QueryRejection>,
) -> Response {
    let Query(params) = match query {
        Ok(q) => q,
        Err(rej) => return json_error(StatusCode::BAD_REQUEST, rej.body_text()),
    };
    let asset = params.asset.trim().to_ascii_uppercase();
    if asset.is_empty() {
        return json_error(
            StatusCode::BAD_REQUEST,
            "query parameter `asset` cannot be empty".to_string(),
        );
    }
    let since_ms = params
        .since_ms
        .unwrap_or_else(|| unix_now_ms().saturating_sub(DAY_MS));
    let db_path = state.db_path.clone();

    let result = tokio::task::spawn_blocking(move || {
        storage::query_asset_history(&db_path, &asset, since_ms)
    })
    .await;

    match result {
        Ok(Ok(history)) => match serde_json::to_string(&history) {
            Ok(body) => json_ok(body),
            Err(err) => json_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("failed to serialize history: {err}"),
            ),
        },
        Ok(Err(err)) => json_error(StatusCode::INTERNAL_SERVER_ERROR, err),
        Err(err) => json_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("history query task failed: {err}"),
        ),
    }
}

fn json_ok(body: String) -> Response {
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/json; charset=utf-8")],
        body,
    )
        .into_response()
}

fn json_error(status: StatusCode, message: String) -> Response {
    let payload = serde_json::to_string(&ErrorBody { error: message })
        .unwrap_or_else(|_| "{\"error\":\"internal error\"}".to_string());
    (
        status,
        [(header::CONTENT_TYPE, "application/json; charset=utf-8")],
        payload,
    )
        .into_response()
}

fn unix_now_ms() -> u64 {
    u64::try_from(chrono::Utc::now().timestamp_millis()).unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::*;
    use crate::engine::Engine;
    use crate::types::{
        AssetHistoryResponse, CollectorEvent, Exchange, PoolKind, PoolSnapshot, QuotaBound,
        RatePeriod,
    };

    fn seed_test_db_and_router(db_path: &Path) -> Router {
        let snap = PoolSnapshot {
            exchange: Exchange::Binance,
            pool: PoolKind::CrossMargin,
            asset: "BTC".to_string(),
            available: 12.5,
            quota_bound: QuotaBound::Exact,
            usdt_price: Some(90_000.0),
            usdt_value: Some(1_125_000.0),
            apr: Some(0.04),
            raw_rate: Some(0.04 / 365.0),
            raw_rate_period: Some(RatePeriod::Daily),
            source_ts_ms: 5_000,
        };
        let mut conn = storage::init_db(db_path).unwrap();
        storage::persist_batch(&mut conn, 5_000, std::slice::from_ref(&snap)).unwrap();
        drop(conn);

        let mut engine = Engine::new(180_000);
        engine.on_event(
            CollectorEvent::PoolBatch {
                exchange: Exchange::Binance,
                pool: PoolKind::CrossMargin,
                fetched_at_ms: 5_000,
                snapshots: vec![snap],
            },
            5_000,
        );
        let (_dash_tx, dash_rx) = watch::channel(Arc::new(engine.build_dashboard(5_000)));
        build_router(
            dash_rx,
            db_path.to_path_buf(),
            StaticAssets {
                index_html: "<html>borrow_mon</html>",
                style_css: "body { margin: 0; }",
                app_js: "console.log('ok');",
            },
        )
    }

    #[tokio::test]
    async fn axum_endpoints_serve_static_dashboard_and_history() {
        let db_dir = std::env::temp_dir().join(format!("borrow_mon_web_{}", std::process::id()));
        let _ = fs::remove_dir_all(&db_dir);
        let app = seed_test_db_and_router(&db_dir.join("web_test.db"));

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let client = reqwest::Client::new();
        for (path, mime, expected) in [
            ("/", "text/html", "<html>borrow_mon</html>"),
            ("/style.css", "text/css", "body { margin: 0; }"),
            ("/app.js", "application/javascript", "console.log('ok');"),
        ] {
            let resp = client.get(format!("{base}{path}")).send().await.unwrap();
            assert_eq!(resp.status(), StatusCode::OK);
            let ct = resp.headers()[header::CONTENT_TYPE].to_str().unwrap();
            assert!(ct.starts_with(mime), "unexpected content-type {ct}");
            assert_eq!(resp.text().await.unwrap(), expected);
        }

        let dash: DashboardView = client
            .get(format!("{base}/api/dashboard"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(dash.total_series, 1);
        assert_eq!(dash.rows[0].asset, "BTC");

        let hist: AssetHistoryResponse = client
            .get(format!("{base}/api/history?asset=BTC&since_ms=0"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(hist.asset, "BTC");
        assert_eq!(hist.series.len(), 1);
        assert_eq!(hist.series[0].points[0].available, 12.5);

        let bad = client
            .get(format!("{base}/api/history?asset=%20"))
            .send()
            .await
            .unwrap();
        assert_eq!(bad.status(), StatusCode::BAD_REQUEST);

        server.abort();
        let _ = fs::remove_dir_all(&db_dir);
    }
}
