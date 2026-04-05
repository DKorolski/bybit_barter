use barter::logging::init_logging;
use barter_execution::{
    client::{ExecutionClient, bybit::BybitExecutionConfig},
    order::{
        OrderKey, OrderKind, TimeInForce,
        id::{ClientOrderId, StrategyId},
        request::{OrderRequestCancel, OrderRequestOpen, RequestCancel, RequestOpen},
    },
};
use barter_instrument::{
    Side,
    asset::name::AssetNameExchange,
    exchange::ExchangeId,
    instrument::name::InstrumentNameExchange,
};
use chrono::Utc;
use reqwest::Client;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};
use smol_str::SmolStr;
use std::{error::Error, fs::File, io::Write, str::FromStr, time::Duration};
use tracing::{info, warn};

type BoxError = Box<dyn Error + Send + Sync>;

const DEFAULT_SYMBOL: &str = "ETHUSDT";
const DEFAULT_LIMIT_QTY: Decimal = dec!(0.01);
const DEFAULT_LIMIT_OFFSET_BPS: Decimal = dec!(30);
const DEFAULT_RECV_WINDOW_MS: u64 = 5_000;
const DEFAULT_ACCOUNT_POLL_MS: u64 = 5_000;
const DEFAULT_REQUEST_TIMEOUT_MS: u64 = 7_500;
const DEFAULT_BASE_URL_DEMO: &str = "https://api-demo.bybit.com";
const DEFAULT_BASE_URL_TESTNET: &str = "https://api-testnet.bybit.com";
const PROBE_STRATEGY_ID: &str = "bybit_execution_probe";

#[derive(Debug, Clone, Copy)]
enum ProbeEnv {
    BybitDemo,
    BybitTestnet,
}

impl ProbeEnv {
    fn from_env() -> Result<Self, BoxError> {
        let value = std::env::var("BYBIT_PROBE_ENV")
            .unwrap_or_else(|_| "bybit_demo".to_owned())
            .trim()
            .to_ascii_lowercase();
        match value.as_str() {
            "bybit_demo" | "demo" => Ok(Self::BybitDemo),
            "bybit_testnet" | "testnet" => Ok(Self::BybitTestnet),
            other => Err(std::io::Error::other(format!(
                "unsupported BYBIT_PROBE_ENV='{other}', expected bybit_demo|bybit_testnet"
            ))
            .into()),
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::BybitDemo => "bybit_demo",
            Self::BybitTestnet => "bybit_testnet",
        }
    }

    fn default_base_url(self) -> &'static str {
        match self {
            Self::BybitDemo => DEFAULT_BASE_URL_DEMO,
            Self::BybitTestnet => DEFAULT_BASE_URL_TESTNET,
        }
    }
}

#[derive(Debug, Clone)]
struct ProbeConfig {
    env: ProbeEnv,
    api_key: String,
    api_secret: String,
    symbol: String,
    qty: Decimal,
    limit_offset_bps: Decimal,
    recv_window_ms: u64,
    account_poll_interval_ms: u64,
    request_timeout_ms: u64,
    base_url: String,
    report_path: String,
}

impl ProbeConfig {
    fn from_env() -> Result<Self, BoxError> {
        let env = ProbeEnv::from_env()?;
        let base_url = env_string("BYBIT_EXECUTION_BASE_URL")
            .unwrap_or_else(|| env.default_base_url().to_owned());

        Ok(Self {
            env,
            api_key: required_env("BYBIT_API_KEY")?,
            api_secret: required_env("BYBIT_API_SECRET")?,
            symbol: std::env::var("BYBIT_PROBE_SYMBOL")
                .unwrap_or_else(|_| DEFAULT_SYMBOL.to_owned())
                .trim()
                .to_owned(),
            qty: env_decimal("BYBIT_PROBE_LIMIT_QTY", DEFAULT_LIMIT_QTY),
            limit_offset_bps: env_decimal("BYBIT_PROBE_LIMIT_OFFSET_BPS", DEFAULT_LIMIT_OFFSET_BPS),
            recv_window_ms: env_u64("BYBIT_RECV_WINDOW_MS", DEFAULT_RECV_WINDOW_MS),
            account_poll_interval_ms: env_u64("BYBIT_ACCOUNT_POLL_MS", DEFAULT_ACCOUNT_POLL_MS),
            request_timeout_ms: env_u64("BYBIT_REQUEST_TIMEOUT_MS", DEFAULT_REQUEST_TIMEOUT_MS),
            base_url,
            report_path: std::env::var("BYBIT_PROBE_REPORT_PATH")
                .unwrap_or_else(|_| "runtime/probe_report.json".to_owned()),
        })
    }
}

#[derive(Debug, Serialize)]
struct ProbeStep {
    name: &'static str,
    ok: bool,
    detail: String,
}

#[derive(Debug, Serialize)]
struct ProbeReport {
    started_at_utc: String,
    finished_at_utc: String,
    env: &'static str,
    symbol: String,
    base_url: String,
    order_link_id: Option<String>,
    order_id: Option<String>,
    success: bool,
    steps: Vec<ProbeStep>,
}

struct ProbeRecorder {
    report: ProbeReport,
}

impl ProbeRecorder {
    fn new(config: &ProbeConfig) -> Self {
        Self {
            report: ProbeReport {
                started_at_utc: Utc::now().to_rfc3339(),
                finished_at_utc: String::new(),
                env: config.env.as_str(),
                symbol: config.symbol.clone(),
                base_url: config.base_url.clone(),
                order_link_id: None,
                order_id: None,
                success: false,
                steps: Vec::new(),
            },
        }
    }

    fn pass(&mut self, name: &'static str, detail: impl Into<String>) {
        self.report.steps.push(ProbeStep {
            name,
            ok: true,
            detail: detail.into(),
        });
    }

    fn fail(&mut self, name: &'static str, detail: impl Into<String>) {
        self.report.steps.push(ProbeStep {
            name,
            ok: false,
            detail: detail.into(),
        });
    }

    fn finish(mut self, success: bool) -> ProbeReport {
        self.report.success = success;
        self.report.finished_at_utc = Utc::now().to_rfc3339();
        self.report
    }
}

#[derive(Debug, Deserialize)]
struct BybitTickersEnvelope {
    #[serde(rename = "retCode")]
    ret_code: i64,
    #[serde(rename = "retMsg")]
    ret_msg: String,
    result: BybitTickersResult,
}

#[derive(Debug, Deserialize)]
struct BybitTickersResult {
    list: Vec<BybitTicker>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct BybitTicker {
    last_price: String,
}

#[tokio::main]
async fn main() -> Result<(), BoxError> {
    init_logging();
    let config = ProbeConfig::from_env()?;
    info!(
        env = config.env.as_str(),
        symbol = %config.symbol,
        base_url = %config.base_url,
        report_path = %config.report_path,
        "Starting Bybit execution probe"
    );

    let report = run_probe(&config).await;
    write_report(&config.report_path, &report)?;

    if report.success {
        info!(path = %config.report_path, "Bybit execution probe passed");
        Ok(())
    } else {
        Err(std::io::Error::other(format!(
            "Bybit execution probe failed, see {}",
            config.report_path
        ))
        .into())
    }
}

async fn run_probe(config: &ProbeConfig) -> ProbeReport {
    let mut recorder = ProbeRecorder::new(config);
    let instrument = InstrumentNameExchange::new(config.symbol.as_str());
    let client = barter_execution::client::bybit::BybitExecution::new(bybit_config(config));

    let balances = match client.fetch_balances(&[AssetNameExchange::new("USDT")]).await {
        Ok(value) => value,
        Err(error) => {
            recorder.fail("auth_and_account_snapshot", error.to_string());
            return recorder.finish(false);
        }
    };
    let pre_existing_open_orders =
        match client.fetch_open_orders(std::slice::from_ref(&instrument)).await {
            Ok(orders) => orders.len(),
            Err(error) => {
                recorder.fail("auth_and_account_snapshot", error.to_string());
                return recorder.finish(false);
            }
        };
    recorder.pass(
        "auth_and_account_snapshot",
        format!(
            "balances={} pre_existing_open_orders={}",
            balances.len(),
            pre_existing_open_orders
        ),
    );

    let best_bid = match fetch_best_bid(config, &config.symbol).await {
        Ok(value) => {
            recorder.pass("fetch_best_bid", format!("best_bid={value}"));
            value
        }
        Err(error) => {
            recorder.fail("fetch_best_bid", error.to_string());
            return recorder.finish(false);
        }
    };
    let passive_price = best_bid * (Decimal::ONE - (config.limit_offset_bps / dec!(10_000)));
    let order_link_id = ClientOrderId::random();
    recorder.report.order_link_id = Some(order_link_id.to_string());

    let open_request = OrderRequestOpen {
        key: OrderKey {
            exchange: ExchangeId::BybitPerpetualsUsd,
            instrument: &instrument,
            strategy: StrategyId::from(SmolStr::from(PROBE_STRATEGY_ID)),
            cid: order_link_id.clone(),
        },
        state: RequestOpen {
            side: Side::Buy,
            price: passive_price,
            quantity: config.qty,
            kind: OrderKind::Limit,
            time_in_force: TimeInForce::GoodUntilCancelled { post_only: true },
        },
    };

    let opened = match client.open_order(open_request).await {
        Some(order) => match order.state {
            Ok(open) => {
                recorder.report.order_id = Some(open.id.to_string());
                recorder.pass(
                    "create_passive_limit_order",
                    format!(
                        "cid={} order_id={} price={} qty={}",
                        order.key.cid, open.id, order.price, order.quantity
                    ),
                );
                true
            }
            Err(error) => {
                recorder.fail("create_passive_limit_order", error.to_string());
                false
            }
        },
        None => {
            recorder.fail("create_passive_limit_order", "no response from execution client");
            false
        }
    };
    if !opened {
        return recorder.finish(false);
    }

    tokio::time::sleep(Duration::from_millis(800)).await;
    match client.fetch_open_orders(std::slice::from_ref(&instrument)).await {
        Ok(orders) => {
            let seen = orders.iter().any(|order| order.key.cid == order_link_id);
            if seen {
                recorder.pass(
                    "observe_order_in_snapshot",
                    format!("open_orders={} cid={order_link_id}", orders.len()),
                );
            } else {
                recorder.fail(
                    "observe_order_in_snapshot",
                    format!("cid={order_link_id} not found in open orders"),
                );
                return recorder.finish(false);
            }
        }
        Err(error) => {
            recorder.fail("observe_order_in_snapshot", error.to_string());
            return recorder.finish(false);
        }
    }

    let cancel_request = OrderRequestCancel {
        key: OrderKey {
            exchange: ExchangeId::BybitPerpetualsUsd,
            instrument: &instrument,
            strategy: StrategyId::from(SmolStr::from(PROBE_STRATEGY_ID)),
            cid: order_link_id.clone(),
        },
        state: RequestCancel::default(),
    };
    let cancelled = client.cancel_order(cancel_request).await;
    if cancelled.is_some() {
        recorder.pass("cancel_order", format!("cancel request sent for cid={order_link_id}"));
    } else {
        recorder.fail("cancel_order", "cancel request returned no response");
        return recorder.finish(false);
    }

    tokio::time::sleep(Duration::from_millis(1_200)).await;
    match client.fetch_open_orders(std::slice::from_ref(&instrument)).await {
        Ok(orders) => {
            let still_open = orders.iter().any(|order| order.key.cid == order_link_id);
            if still_open {
                recorder.fail(
                    "confirm_cancel",
                    format!("cid={order_link_id} still present in open orders"),
                );
                return recorder.finish(false);
            }
            recorder.pass(
                "confirm_cancel",
                format!("cid={order_link_id} no longer present in open orders"),
            );
        }
        Err(error) => {
            recorder.fail("confirm_cancel", error.to_string());
            return recorder.finish(false);
        }
    }

    match client.fetch_trades(Utc::now() - chrono::Duration::hours(1)).await {
        Ok(trades) => recorder.pass(
            "execution_list_check",
            format!("fetched {} recent trades", trades.len()),
        ),
        Err(error) => {
            warn!(?error, "Trade fetch failed during probe");
            recorder.fail("execution_list_check", error.to_string());
            return recorder.finish(false);
        }
    }

    recorder.finish(true)
}

fn bybit_config(config: &ProbeConfig) -> BybitExecutionConfig {
    let mut bybit = match config.env {
        ProbeEnv::BybitDemo => BybitExecutionConfig::demo(&config.api_key, &config.api_secret),
        ProbeEnv::BybitTestnet => {
            BybitExecutionConfig::testnet(&config.api_key, &config.api_secret)
        }
    };
    bybit.base_url = config.base_url.trim_end_matches('/').to_owned();
    bybit.recv_window_ms = config.recv_window_ms;
    bybit.account_poll_interval_ms = config.account_poll_interval_ms;
    bybit.request_timeout_ms = config.request_timeout_ms;
    bybit
}

async fn fetch_best_bid(config: &ProbeConfig, symbol: &str) -> Result<Decimal, BoxError> {
    let client = Client::builder()
        .timeout(Duration::from_millis(config.request_timeout_ms))
        .build()?;
    let base_url = config.base_url.trim_end_matches('/');
    let url =
        format!("{base_url}/v5/market/tickers?category=linear&symbol={symbol}");
    let body = client.get(url).send().await?.error_for_status()?.text().await?;
    let payload: BybitTickersEnvelope = serde_json::from_str(&body)?;
    if payload.ret_code != 0 {
        return Err(std::io::Error::other(format!(
            "ticker call failed retCode={} retMsg={}",
            payload.ret_code, payload.ret_msg
        ))
        .into());
    }
    let ticker = payload
        .result
        .list
        .into_iter()
        .next()
        .ok_or_else(|| std::io::Error::other("empty ticker list"))?;
    let last_price = Decimal::from_str(&ticker.last_price)?;
    if last_price <= Decimal::ZERO {
        return Err(std::io::Error::other("invalid non-positive last_price").into());
    }
    Ok(last_price)
}

fn write_report(path: &str, report: &ProbeReport) -> Result<(), BoxError> {
    let path_buf = std::path::PathBuf::from(path);
    if let Some(parent) = path_buf.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent)?;
        }
    }
    let mut file = File::create(path)?;
    let content = serde_json::to_string_pretty(report)?;
    file.write_all(content.as_bytes())?;
    file.write_all(b"\n")?;
    Ok(())
}

fn env_string(name: &str) -> Option<String> {
    std::env::var(name)
        .ok()
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty())
}

fn env_decimal(name: &str, default: Decimal) -> Decimal {
    std::env::var(name)
        .ok()
        .and_then(|value| Decimal::from_str(value.trim()).ok())
        .unwrap_or(default)
}

fn env_u64(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|value| value.trim().parse::<u64>().ok())
        .unwrap_or(default)
}

fn required_env(name: &str) -> Result<String, BoxError> {
    std::env::var(name).map_err(|_| {
        std::io::Error::other(format!("missing required environment variable: {name}")).into()
    })
}
