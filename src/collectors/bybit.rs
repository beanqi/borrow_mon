use std::collections::{BTreeMap, HashMap};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tokio::sync::mpsc;

use crate::collectors::bybit_parse::{
    BYBIT_RECV_WINDOW, BybitError, LoanableDiscovery, PriceMap, SnapCtx, build_bybit_signature,
    parse_borrow_order_quote, parse_crypto_loan_flex_inventory, parse_fixed_inventory_batch,
    parse_loanable_data, parse_spot_margin_data, parse_spot_margin_flex_amount, parse_spot_tickers,
    spot_margin_flex_delay_ms,
};
use crate::config::ApiKeyCreds;
use crate::sign;
use crate::types::{CollectorEvent, Exchange, PoolKind, PoolSnapshot, RatePeriod};

const BYBIT_BASE: &str = "https://api.bybit.com";
const EP_TICKERS: &str = "/v5/market/tickers?category=spot";
const EP_LOANABLE: &str = "/v5/crypto-loan-common/loanable-data";
const EP_LOAN_FLEX: &str = "/v5/crypto-loan-flexible/available-inventory";
const EP_LOAN_FIXED: &str = "/v5/crypto-loan-fixed/available-inventory";
const EP_MARGIN_DATA: &str = "/v5/spot-margin-trade/data";
const EP_MARGIN_FIXED: &str = "/v5/spot-margin-trade/fixed-available-inventory";
const EP_MARGIN_FLEX: &str = "/v5/spot-margin-trade/flexible-available-inventory";
const EP_QUOTE: &str = "/v5/crypto-loan-fixed/borrow-order-quote";
const UNCONF_POOLS: [PoolKind; 3] = [
    PoolKind::SpotMarginFlex,
    PoolKind::SpotMarginFixed,
    PoolKind::CryptoLoanFlex,
];
type BybitBatch = Result<Vec<PoolSnapshot>, BybitError>;

#[derive(Default, Clone, Copy)]
pub(crate) struct Sched {
    pub fails: u32,
    pub next_ms: u64,
}

struct BybitCtx<'a>(
    (&'a reqwest::Client, &'a str, &'a ApiKeyCreds),
    &'a PriceMap,
    &'a mpsc::Sender<CollectorEvent>,
    (u64, u64),
);

pub(crate) fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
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

async fn send_req(req: reqwest::RequestBuilder, tag: &str) -> Result<(u16, String), BybitError> {
    let r = req
        .send()
        .await
        .map_err(|e| BybitError::Api(format!("{tag}: {e}")))?;
    let c = r.status().as_u16();
    r.text()
        .await
        .map(|b| (c, b))
        .map_err(|e| BybitError::Api(format!("{tag}: {e}")))
}

impl BybitCtx<'_> {
    async fn get_pub(&self, path: &str) -> Result<(u16, String), BybitError> {
        send_req(self.0.0.get(format!("{}{path}", self.0.1)), path).await
    }

    async fn get_sig(&self, path: &str, q: &str) -> Result<(u16, String), BybitError> {
        let ((client, base, creds), ts) = (self.0, now_ms());
        let key = creds.api_key.trim();
        let url = if q.is_empty() {
            format!("{base}{path}")
        } else {
            format!("{base}{path}?{q}")
        };
        let sig = build_bybit_signature(ts, key, &creds.api_secret, q)?;
        let req = client
            .get(url)
            .header("X-BAPI-API-KEY", key)
            .header("X-BAPI-TIMESTAMP", ts.to_string())
            .header("X-BAPI-RECV-WINDOW", BYBIT_RECV_WINDOW)
            .header("X-BAPI-SIGN", sig);
        send_req(req, path).await
    }

    async fn fixed_batch(&self, path: &str, pool: PoolKind) -> BybitBatch {
        let (c, b) = self.get_sig(path, "").await?;
        parse_fixed_inventory_batch(c, &b, pool, self.1, now_ms())
    }

    async fn emit(&self, pool: PoolKind, s: &mut Sched, res: BybitBatch) -> bool {
        let r = res.map_err(BybitError::into_message);
        emit_pool(self.2, (Exchange::Bybit, pool), s, self.3, r).await
    }
}

async fn fetch_public_quotes(ctx: &BybitCtx<'_>, coins: &[String]) -> BybitBatch {
    let mut out = Vec::with_capacity(coins.len());
    for (idx, coin) in coins.iter().enumerate() {
        if ctx.2.is_closed() {
            return Ok(Vec::new());
        }
        if idx > 0 {
            tokio::time::sleep(Duration::from_millis(180)).await;
        }
        let q = format!("{EP_QUOTE}?orderCurrency={coin}&orderBy=apy&limit=100");
        let (c, b) = ctx.get_pub(&q).await?;
        out.push(parse_borrow_order_quote(c, &b, coin, ctx.1, now_ms())?);
    }
    Ok(out)
}

async fn fetch_loan_fixed(
    ctx: &BybitCtx<'_>,
    loan: &Result<LoanableDiscovery, BybitError>,
) -> BybitBatch {
    match ctx
        .fixed_batch(EP_LOAN_FIXED, PoolKind::CryptoLoanFixed)
        .await
    {
        Ok(snaps) if !snaps.is_empty() => Ok(snaps),
        Err(err) if err.is_rate_limited() => Err(err),
        other => match loan {
            Ok(disc) => fetch_public_quotes(ctx, &disc.fixed_coins).await,
            Err(le) => other.and_then(|_| Err(le.clone())),
        },
    }
}

async fn fetch_margin_flex(
    ctx: &BybitCtx<'_>,
    coins: &BTreeMap<String, Option<f64>>,
    poll_secs: u64,
) -> BybitBatch {
    let delay_ms = spot_margin_flex_delay_ms(poll_secs, coins.len());
    let mut out = Vec::with_capacity(coins.len());
    for (idx, (coin, &hourly)) in coins.iter().enumerate() {
        if ctx.2.is_closed() {
            return Ok(Vec::new());
        }
        if idx > 0 {
            tokio::time::sleep(Duration::from_millis(delay_ms)).await;
        }
        let (c, b) = ctx.get_sig(EP_MARGIN_FLEX, &format!("coin={coin}")).await?;
        let (avail, ts) = (parse_spot_margin_flex_amount(c, &b)?, now_ms());
        let sc = SnapCtx(Exchange::Bybit, PoolKind::SpotMarginFlex, ctx.1, ts);
        out.push(sc.build(coin.clone(), avail, hourly.map(|r| (r, RatePeriod::Hourly))));
    }
    Ok(out)
}

async fn poll_loans(ctx: &BybitCtx<'_>, s: &mut [Sched; 4]) -> bool {
    let t0 = ctx.3.0;
    if t0 < s[0].next_ms && t0 < s[1].next_ms {
        return true;
    }
    let l_raw = ctx.get_pub(EP_LOANABLE).await;
    let loan = l_raw.and_then(|(c, b)| parse_loanable_data(c, &b));
    if t0 >= s[0].next_ms {
        let empty = HashMap::new();
        let rates = loan.as_ref().map_or(&empty, |d| &d.flex_annual_rates);
        let f_raw = ctx.get_sig(EP_LOAN_FLEX, "").await;
        let res = f_raw
            .and_then(|(c, b)| parse_crypto_loan_flex_inventory(c, &b, rates, ctx.1, now_ms()));
        if !ctx.emit(PoolKind::CryptoLoanFlex, &mut s[0], res).await {
            return false;
        }
    }
    if t0 >= s[1].next_ms {
        let fx = fetch_loan_fixed(ctx, &loan).await;
        if !ctx.emit(PoolKind::CryptoLoanFixed, &mut s[1], fx).await {
            return false;
        }
    }
    true
}

async fn poll_margins(ctx: &BybitCtx<'_>, poll_secs: u64, s: &mut [Sched; 4]) -> bool {
    let t0 = ctx.3.0;
    if t0 >= s[2].next_ms {
        let res = ctx
            .fixed_batch(EP_MARGIN_FIXED, PoolKind::SpotMarginFixed)
            .await;
        if !ctx.emit(PoolKind::SpotMarginFixed, &mut s[2], res).await {
            return false;
        }
    }
    if t0 >= s[3].next_ms {
        let d_raw = ctx.get_pub(EP_MARGIN_DATA).await;
        let res = match d_raw.and_then(|(c, b)| parse_spot_margin_data(c, &b)) {
            Ok(coins) => fetch_margin_flex(ctx, &coins, poll_secs).await,
            Err(err) => Err(err),
        };
        if !ctx.emit(PoolKind::SpotMarginFlex, &mut s[3], res).await {
            return false;
        }
    }
    true
}

async fn run_bybit_cycle(
    client: &reqwest::Client,
    base: &str,
    creds: &ApiKeyCreds,
    poll_secs: u64,
    state: (&mut [Sched; 4], &mpsc::Sender<CollectorEvent>),
) -> bool {
    let (s, tx) = state;
    let (t0, exchange) = (now_ms(), Exchange::Bybit);
    if !creds.is_configured() {
        for pool in UNCONF_POOLS {
            if tx
                .send(CollectorEvent::PoolUnconfigured { exchange, pool })
                .await
                .is_err()
            {
                return false;
            }
        }
        if t0 < s[1].next_ms {
            return true;
        }
    } else if s.iter().all(|x| t0 < x.next_ms) {
        return true;
    }
    let tr = send_req(client.get(format!("{base}{EP_TICKERS}")), "tickers").await;
    let spot = tr
        .and_then(|(c, b)| parse_spot_tickers(c, &b))
        .unwrap_or_default();
    let ctx = BybitCtx(
        (client, base, creds),
        &spot,
        tx,
        (t0, poll_secs.saturating_mul(1_000)),
    );
    if !creds.is_configured() {
        let l_raw = ctx.get_pub(EP_LOANABLE).await;
        let res = match l_raw.and_then(|(c, b)| parse_loanable_data(c, &b)) {
            Ok(disc) => fetch_public_quotes(&ctx, &disc.fixed_coins).await,
            Err(err) => Err(err),
        };
        return ctx.emit(PoolKind::CryptoLoanFixed, &mut s[1], res).await;
    }
    poll_loans(&ctx, s).await && poll_margins(&ctx, poll_secs, s).await
}

pub async fn run_bybit_collector(
    client: reqwest::Client,
    creds: ApiKeyCreds,
    poll_interval_secs: u64,
    tx: mpsc::Sender<CollectorEvent>,
) {
    let poll_secs = poll_interval_secs.max(1);
    let mut s = [Sched::default(); 4];
    while !tx.is_closed() {
        if !run_bybit_cycle(&client, BYBIT_BASE, &creds, poll_secs, (&mut s, &tx)).await {
            return;
        }
        let next = if creds.is_configured() {
            s.iter().map(|x| x.next_ms).min().unwrap_or(0)
        } else {
            s[1].next_ms
        };
        tokio::time::sleep(Duration::from_millis(next.saturating_sub(now_ms()).max(50))).await;
    }
}

#[cfg(test)]
mod tests {
    use axum::{Router, extract::Query, http::HeaderMap, routing::get};

    use super::*;

    fn assert_valid_bybit_headers(headers: &HeaderMap, query: &str) {
        let key = headers.get("X-BAPI-API-KEY").unwrap().to_str().unwrap();
        let ts = headers.get("X-BAPI-TIMESTAMP").unwrap().to_str().unwrap();
        let rw = headers.get("X-BAPI-RECV-WINDOW").unwrap().to_str().unwrap();
        let sig = headers.get("X-BAPI-SIGN").unwrap().to_str().unwrap();
        assert_eq!(key, "k");
        assert_eq!(rw, "10000");
        let expected = sign::hmac_sha256_hex("s", &format!("{ts}{key}{rw}{query}")).unwrap();
        assert_eq!(sig, expected);
    }

    async fn spawn_mock_bybit() -> String {
        let app = Router::new()
            .route(
                "/v5/market/tickers",
                get(|| async {
                    r#"{"retCode":0,"retMsg":"OK","result":{"list":[{"symbol":"ETHUSDT","lastPrice":"3000"}]}}"#
                }),
            )
            .route(
                EP_LOANABLE,
                get(|| async {
                    r#"{"retCode":0,"retMsg":"OK","result":{"list":[
                        {"currency":"ETH","flexibleBorrowable":true,"fixedBorrowable":true,"flexibleAnnualizedInterestRate":"0.05"},
                        {"currency":"SOL","flexibleBorrowable":false,"fixedBorrowable":true,"flexibleAnnualizedInterestRate":""}
                    ]}}"#
                }),
            )
            .route(
                "/v5/crypto-loan-fixed/borrow-order-quote",
                get(|Query(q): Query<HashMap<String, String>>| async move {
                    if q.get("orderCurrency").map(String::as_str) == Some("ETH") {
                        r#"{"retCode":0,"retMsg":"OK","result":{"list":[{"qty":"10","annualRate":"0.045"}]}}"#
                    } else {
                        r#"{"retCode":0,"retMsg":"OK","result":{"list":[]}}"#
                    }
                }),
            )
            .route(
                EP_MARGIN_DATA,
                get(|| async {
                    r#"{"retCode":0,"retMsg":"OK","result":{"vipCoinList":[{"list":[
                        {"currency":"ETH","borrowable":true,"hourlyBorrowRate":"0.00001"},
                        {"currency":"BTC","borrowable":true,"hourlyBorrowRate":"0.00001"}
                    ]}]}}"#
                }),
            )
            .route(
                EP_MARGIN_FLEX,
                get(|headers: HeaderMap, Query(q): Query<HashMap<String, String>>| async move {
                    let coin = q.get("coin").map_or("", String::as_str);
                    assert_valid_bybit_headers(&headers, &format!("coin={coin}"));
                    if coin == "BTC" {
                        r#"{"retCode":0,"retMsg":"OK","result":{"flexibleAvailableInventory":"5"}}"#
                    } else {
                        r#"{"retCode":10006,"retMsg":"Too many visits!"}"#
                    }
                }),
            )
            .route(
                EP_LOAN_FLEX,
                get(|headers: HeaderMap| async move {
                    assert_valid_bybit_headers(&headers, "");
                    r#"{"retCode":0,"retMsg":"OK","result":{"list":[{"currency":"ETH","availableInventory":"80"}]}}"#
                }),
            )
            .route(
                EP_LOAN_FIXED,
                get(|headers: HeaderMap| async move {
                    assert_valid_bybit_headers(&headers, "");
                    r#"{"retCode":0,"retMsg":"OK","result":{"list":[]}}"#
                }),
            )
            .route(
                EP_MARGIN_FIXED,
                get(|headers: HeaderMap| async move {
                    assert_valid_bybit_headers(&headers, "");
                    r#"{"retCode":0,"retMsg":"OK","result":{"list":[{"currency":"ETH","availableInventory":"50","annualRate":"0.04"}]}}"#
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        format!("http://{addr}")
    }

    #[tokio::test]
    async fn unconfigured_cycle_emits_three_unconfigured_and_keyless_fixed_pool() {
        let base_url = spawn_mock_bybit().await;
        let client = sign::build_http_client(5, None).unwrap();
        let mut scheds = [Sched::default(); 4];
        let (tx, mut rx) = mpsc::channel(8);
        let ok = run_bybit_cycle(
            &client,
            &base_url,
            &ApiKeyCreds::default(),
            60,
            (&mut scheds, &tx),
        )
        .await;
        assert!(ok);
        drop(tx);

        let mut unconf = Vec::new();
        let mut fixed_snaps = Vec::new();
        while let Some(ev) = rx.recv().await {
            match ev {
                CollectorEvent::PoolUnconfigured { pool, .. } => unconf.push(pool),
                CollectorEvent::PoolBatch {
                    pool, snapshots, ..
                } => {
                    assert_eq!(pool, PoolKind::CryptoLoanFixed);
                    fixed_snaps = snapshots;
                }
                other => panic!("unexpected event: {other:?}"),
            }
        }
        assert_eq!(unconf, UNCONF_POOLS);
        assert_eq!(fixed_snaps.len(), 2);
        assert_eq!(fixed_snaps[0].asset, "ETH");
        assert_eq!(fixed_snaps[0].available, 10.0);
        assert_eq!(fixed_snaps[0].apr, Some(0.045));
        assert_eq!(fixed_snaps[1].asset, "SOL");
        assert_eq!(fixed_snaps[1].available, 0.0);
        assert_eq!(fixed_snaps[1].apr, None);
    }

    #[tokio::test]
    async fn configured_cycle_falls_back_fixed_and_aborts_spot_flex_on_10006() {
        let base_url = spawn_mock_bybit().await;
        let client = sign::build_http_client(5, None).unwrap();
        let creds = ApiKeyCreds {
            api_key: "k".to_string(),
            api_secret: "s".to_string(),
        };
        let mut scheds = [Sched::default(); 4];
        let (tx, mut rx) = mpsc::channel(8);
        let ok = run_bybit_cycle(&client, &base_url, &creds, 1, (&mut scheds, &tx)).await;
        assert!(ok);
        drop(tx);

        let mut batches = Vec::new();
        let mut errors = Vec::new();
        while let Some(ev) = rx.recv().await {
            match ev {
                CollectorEvent::PoolBatch { pool, .. } => batches.push(pool),
                CollectorEvent::PoolError { pool, message, .. } => errors.push((pool, message)),
                other => panic!("unexpected event: {other:?}"),
            }
        }
        assert_eq!(
            batches,
            vec![
                PoolKind::CryptoLoanFlex,
                PoolKind::CryptoLoanFixed,
                PoolKind::SpotMarginFixed,
            ]
        );
        assert_eq!(errors.len(), 1);
        assert_eq!(errors[0].0, PoolKind::SpotMarginFlex);
        assert!(errors[0].1.contains("10006"));
        assert_eq!(scheds[3].fails, 1);
        assert_eq!(scheds[0].fails, 0);
    }
}
