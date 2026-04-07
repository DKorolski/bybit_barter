use barter::{
    engine::{
        Engine, Processor,
        clock::LiveClock,
        state::{
            EngineState,
            global::DefaultGlobalData,
            instrument::{data::InstrumentDataState, filter::InstrumentFilter},
            trading::TradingState,
        },
    },
    logging::init_logging,
    risk::DefaultRiskManager,
    statistic::time::Daily,
    strategy::{
        algo::AlgoStrategy,
        close_positions::{ClosePositionsStrategy, close_open_positions_with_market_orders},
        on_disconnect::OnDisconnectStrategy,
        on_trading_disabled::OnTradingDisabled,
    },
    system::{
        builder::{EngineFeedMode, SystemArgs, SystemBuilder},
        config::{ExecutionConfig, InstrumentConfig},
    },
};
use barter_data::{
    event::{DataKind, MarketEvent},
    subscription::candle::Candle,
};
use barter_execution::{
    AccountEvent, AccountEventKind, InstrumentAccountSnapshot, UnindexedAccountSnapshot,
    balance::{AssetBalance, Balance},
    client::bybit::BybitExecutionConfig,
    client::mock::MockExecutionConfig,
    error::{ApiError, OrderError},
    order::{
        OrderKey, OrderKind, TimeInForce,
        id::{ClientOrderId, StrategyId},
        request::{OrderRequestCancel, OrderRequestOpen, RequestOpen},
        state::{InactiveOrderState, OrderState},
    },
};
use barter_instrument::{
    Side, Underlying,
    asset::{AssetIndex, name::AssetNameExchange},
    exchange::{ExchangeId, ExchangeIndex},
    index::IndexedInstruments,
    instrument::{
        InstrumentIndex,
        kind::{InstrumentKind, perpetual::PerpetualContract},
        name::InstrumentNameExchange,
        quote::InstrumentQuoteAsset,
        spec::{
            InstrumentSpec, InstrumentSpecNotional, InstrumentSpecPrice, InstrumentSpecQuantity,
            OrderQuantityUnits,
        },
    },
};
use chrono::{DateTime, Datelike, Duration as ChronoDuration, TimeZone, Timelike, Utc};
use reqwest::Client;
use rust_decimal::{Decimal, prelude::ToPrimitive};
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use smol_str::SmolStr;
use std::{
    collections::{HashMap, HashSet, VecDeque},
    error::Error,
    fs::{self, File, OpenOptions},
    io::Write,
    path::PathBuf,
    str::FromStr,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{signal, sync::mpsc};
use tokio_stream::wrappers::UnboundedReceiverStream;
use tracing::{info, warn};

type BoxError = Box<dyn Error + Send + Sync>;

const STRATEGY_ID: StrategyId = StrategyId(SmolStr::new_static("ethusdt_bo_paper"));
const EXCHANGE: ExchangeId = ExchangeId::BybitPerpetualsUsd;
const SYMBOL: &str = "ETHUSDT";
const SESSION_START_HOUR_UTC: u32 = 15;
const SESSION_LENGTH_HOURS: i64 = 6;
const BAR_INTERVAL_MINUTES: i64 = 15;
const LOOKBACK_BARS: usize = 96;
const K_VALUE: Decimal = dec!(0.10);
const DEFAULT_INITIAL_USDT: Decimal = dec!(100000);
const DEFAULT_NOTIONAL_USDT: Decimal = dec!(1000);
const DEFAULT_POLL_SECS: u64 = 5;
const DEFAULT_BOOTSTRAP_LIMIT: usize = 128;
const DEFAULT_HEALTH_HEARTBEAT_SECS: u64 = 30;
const DEFAULT_MARKET_STALE_ERROR_THRESHOLD: u64 = 3;
const DEFAULT_EXIT_RETRY_MAX_ATTEMPTS: u32 = 3;
const DEFAULT_EXIT_RETRY_BASE_BACKOFF_MS: u64 = 1_000;
const DEFAULT_SMOKE_ENTRY_HOUR_UTC: u32 = 6;
const DEFAULT_SMOKE_ENTRY_MINUTE_UTC: u32 = 0;
const DEFAULT_SMOKE_EXIT_AFTER_MINUTES: i64 = 2;
const MOCK_FEE_FRACTION: Decimal = dec!(0.0004);
const RISK_FREE_RETURN: Decimal = dec!(0.05);
const BYBIT_TESTNET_BASE_URL: &str = "https://api-testnet.bybit.com";
const BYBIT_DEMO_BASE_URL: &str = "https://api-demo.bybit.com";
const BYBIT_LIVE_BASE_URL: &str = "https://api.bybit.com";
const BYBIT_MARKET_MAINNET_BASE_URL: &str = "https://api.bybit.com";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ExecutionMode {
    Mock,
    BybitTestnet,
    BybitDemo,
    BybitLive,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StartupProfile {
    StrictFlatFailFast,
    PreliveBlockIfNotFlat,
    DevAdoptObserve,
}

impl StartupProfile {
    fn from_env() -> Result<Self, BoxError> {
        match std::env::var("ETH_BO_STARTUP_PROFILE")
            .unwrap_or_else(|_| "prelive_block_if_not_flat".to_owned())
            .trim()
            .to_ascii_lowercase()
            .as_str()
        {
            "strict_flat_fail_fast" | "strict" => Ok(Self::StrictFlatFailFast),
            "prelive_block_if_not_flat" | "prelive" => Ok(Self::PreliveBlockIfNotFlat),
            "dev_adopt_observe" | "dev" => Ok(Self::DevAdoptObserve),
            other => Err(std::io::Error::other(format!(
                "unsupported ETH_BO_STARTUP_PROFILE='{other}', expected strict_flat_fail_fast|prelive_block_if_not_flat|dev_adopt_observe"
            ))
            .into()),
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::StrictFlatFailFast => "strict_flat_fail_fast",
            Self::PreliveBlockIfNotFlat => "prelive_block_if_not_flat",
            Self::DevAdoptObserve => "dev_adopt_observe",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum ProtectionReason {
    MarketDataStale,
    ExecutionDegraded,
    ExitRetryInProgress,
    ExitRetryExhausted,
}

impl ProtectionReason {
    fn as_str(self) -> &'static str {
        match self {
            Self::MarketDataStale => "MARKET_DATA_STALE",
            Self::ExecutionDegraded => "EXECUTION_DEGRADED",
            Self::ExitRetryInProgress => "EXIT_RETRY_IN_PROGRESS",
            Self::ExitRetryExhausted => "EXIT_RETRY_EXHAUSTED",
        }
    }

    fn policy(self) -> EffectiveTradingPolicy {
        match self {
            Self::MarketDataStale => EffectiveTradingPolicy::NoNewEntries,
            Self::ExecutionDegraded | Self::ExitRetryInProgress => EffectiveTradingPolicy::CloseOnly,
            Self::ExitRetryExhausted => EffectiveTradingPolicy::ManualInterventionRequired,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum EffectiveTradingPolicy {
    AllowAll,
    NoNewEntries,
    CloseOnly,
    ManualInterventionRequired,
}

impl EffectiveTradingPolicy {
    fn as_str(self) -> &'static str {
        match self {
            Self::AllowAll => "ALLOW_ALL",
            Self::NoNewEntries => "NO_NEW_ENTRIES",
            Self::CloseOnly => "CLOSE_ONLY",
            Self::ManualInterventionRequired => "MANUAL_INTERVENTION_REQUIRED",
        }
    }
}

#[derive(Debug, Clone)]
struct ProtectionSnapshot {
    active_reasons: Vec<&'static str>,
    effective_policy: EffectiveTradingPolicy,
    primary_reason: Option<&'static str>,
}

#[derive(Debug)]
struct ProtectionState {
    active_reasons: HashSet<ProtectionReason>,
    activated_at: HashMap<ProtectionReason, DateTime<Utc>>,
    effective_policy: EffectiveTradingPolicy,
    primary_reason: Option<ProtectionReason>,
}

impl Default for ProtectionState {
    fn default() -> Self {
        Self {
            active_reasons: HashSet::new(),
            activated_at: HashMap::new(),
            effective_policy: EffectiveTradingPolicy::AllowAll,
            primary_reason: None,
        }
    }
}

impl ProtectionState {
    fn recompute(&mut self) {
        let mut reasons: Vec<_> = self.active_reasons.iter().copied().collect();
        reasons.sort_by(|a, b| {
            let policy_cmp = a.policy().cmp(&b.policy());
            if policy_cmp != std::cmp::Ordering::Equal {
                return policy_cmp;
            }
            let a_ts = self.activated_at.get(a).copied();
            let b_ts = self.activated_at.get(b).copied();
            a_ts.cmp(&b_ts)
        });
        let primary = reasons.last().copied();
        self.primary_reason = primary;
        self.effective_policy = primary
            .map(ProtectionReason::policy)
            .unwrap_or(EffectiveTradingPolicy::AllowAll);
    }
}

#[derive(Debug, Clone)]
struct SharedProtection {
    inner: Arc<Mutex<ProtectionState>>,
}

impl SharedProtection {
    fn new() -> Self {
        Self {
            inner: Arc::new(Mutex::new(ProtectionState::default())),
        }
    }

    fn activate(&self, reason: ProtectionReason) {
        if let Ok(mut state) = self.inner.lock() {
            state.active_reasons.insert(reason);
            state.activated_at.entry(reason).or_insert_with(Utc::now);
            state.recompute();
        }
    }

    fn clear(&self, reason: ProtectionReason) {
        if let Ok(mut state) = self.inner.lock() {
            state.active_reasons.remove(&reason);
            state.activated_at.remove(&reason);
            state.recompute();
        }
    }

    fn snapshot(&self) -> ProtectionSnapshot {
        let Ok(state) = self.inner.lock() else {
            return ProtectionSnapshot {
                active_reasons: vec!["MUTEX_POISONED"],
                effective_policy: EffectiveTradingPolicy::ManualInterventionRequired,
                primary_reason: Some("MUTEX_POISONED"),
            };
        };
        let mut reasons: Vec<_> = state
            .active_reasons
            .iter()
            .copied()
            .map(ProtectionReason::as_str)
            .collect();
        reasons.sort_unstable();
        ProtectionSnapshot {
            active_reasons: reasons,
            effective_policy: state.effective_policy,
            primary_reason: state.primary_reason.map(ProtectionReason::as_str),
        }
    }

    fn effective_policy(&self) -> EffectiveTradingPolicy {
        self.snapshot().effective_policy
    }

    fn allow_new_entries(&self) -> bool {
        self.effective_policy() == EffectiveTradingPolicy::AllowAll
    }
}

#[derive(Debug, Clone)]
struct BybitUrls {
    execution_base_url: String,
    market_base_url: String,
    public_ws_url: Option<String>,
    private_ws_url: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ServiceState {
    Starting,
    Running,
    ShutdownRequested,
}

impl ServiceState {
    fn as_str(self) -> &'static str {
        match self {
            Self::Starting => "starting",
            Self::Running => "running",
            Self::ShutdownRequested => "shutdown_requested",
        }
    }
}

#[derive(Debug)]
struct HealthState {
    service_state: ServiceState,
    execution_mode: ExecutionMode,
    trading_enabled: bool,
    market_poll_interval_secs: u64,
    execution_base_url: Option<String>,
    market_base_url: String,
    last_market_poll_ok: Option<DateTime<Utc>>,
    consecutive_market_poll_errors: u64,
    startup_profile: StartupProfile,
    protection: SharedProtection,
}

#[derive(Debug, Clone)]
struct SharedHealth {
    inner: Arc<Mutex<HealthState>>,
}

impl SharedHealth {
    fn new(
        execution_mode: ExecutionMode,
        trading_enabled: bool,
        market_poll_interval_secs: u64,
        bybit_urls: Option<&BybitUrls>,
        startup_profile: StartupProfile,
        protection: SharedProtection,
    ) -> Self {
        Self {
            inner: Arc::new(Mutex::new(HealthState {
                service_state: ServiceState::Starting,
                execution_mode,
                trading_enabled,
                market_poll_interval_secs,
                execution_base_url: bybit_urls.map(|urls| urls.execution_base_url.clone()),
                market_base_url: bybit_urls
                    .map(|urls| urls.market_base_url.clone())
                    .unwrap_or_else(|| BYBIT_MARKET_MAINNET_BASE_URL.to_owned()),
                last_market_poll_ok: None,
                consecutive_market_poll_errors: 0,
                startup_profile,
                protection,
            })),
        }
    }

    fn set_service_state(&self, service_state: ServiceState) {
        if let Ok(mut health) = self.inner.lock() {
            health.service_state = service_state;
        }
    }

    fn mark_market_poll_ok(&self, ts: DateTime<Utc>) {
        if let Ok(mut health) = self.inner.lock() {
            health.last_market_poll_ok = Some(ts);
            health.consecutive_market_poll_errors = 0;
        }
    }

    fn mark_market_poll_error(&self) {
        if let Ok(mut health) = self.inner.lock() {
            health.consecutive_market_poll_errors = health.consecutive_market_poll_errors
                .saturating_add(1);
        }
    }

    fn log_heartbeat(&self) {
        let Ok(health) = self.inner.lock() else {
            warn!("Health heartbeat skipped: mutex poisoned");
            return;
        };
        let last_market_poll_ok_age_sec = health
            .last_market_poll_ok
            .map(|ts| Utc::now().signed_duration_since(ts).num_seconds().max(0));
        let protection = health.protection.snapshot();
        info!(
            service_state = health.service_state.as_str(),
            execution_mode = health.execution_mode.as_str(),
            startup_profile = health.startup_profile.as_str(),
            trading_enabled = health.trading_enabled,
            market_poll_interval_secs = health.market_poll_interval_secs,
            execution_base_url = health.execution_base_url.as_deref().unwrap_or("n/a"),
            market_base_url = %health.market_base_url,
            last_market_poll_ok_age_sec = ?last_market_poll_ok_age_sec,
            consecutive_market_poll_errors = health.consecutive_market_poll_errors,
            effective_policy = protection.effective_policy.as_str(),
            primary_reason = protection.primary_reason.unwrap_or("n/a"),
            active_reasons = %protection.active_reasons.join(","),
            "health_heartbeat_v1"
        );
    }
}

impl ExecutionMode {
    fn from_env() -> Result<Self, BoxError> {
        match std::env::var("ETH_BO_EXECUTION_MODE")
            .unwrap_or_else(|_| "mock".to_owned())
            .trim()
            .to_ascii_lowercase()
            .as_str()
        {
            "mock" => Ok(Self::Mock),
            "bybit_testnet" | "testnet" => Ok(Self::BybitTestnet),
            "bybit_demo" | "demo" => Ok(Self::BybitDemo),
            "bybit_live" | "live" => Ok(Self::BybitLive),
            other => Err(std::io::Error::other(format!(
                "unsupported ETH_BO_EXECUTION_MODE='{other}', expected mock|bybit_testnet|bybit_demo|bybit_live"
            ))
            .into()),
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Mock => "mock",
            Self::BybitTestnet => "bybit_testnet",
            Self::BybitDemo => "bybit_demo",
            Self::BybitLive => "bybit_live",
        }
    }

    fn default_execution_base_url(self) -> Option<&'static str> {
        match self {
            Self::Mock => None,
            Self::BybitTestnet => Some(BYBIT_TESTNET_BASE_URL),
            Self::BybitDemo => Some(BYBIT_DEMO_BASE_URL),
            Self::BybitLive => Some(BYBIT_LIVE_BASE_URL),
        }
    }

    fn default_market_base_url(self) -> &'static str {
        match self {
            Self::Mock | Self::BybitDemo | Self::BybitLive => BYBIT_MARKET_MAINNET_BASE_URL,
            Self::BybitTestnet => BYBIT_TESTNET_BASE_URL,
        }
    }

    fn is_bybit_execution(self) -> bool {
        !matches!(self, Self::Mock)
    }

    fn allows_order_placement_in_this_stage(self) -> bool {
        !matches!(self, Self::BybitLive)
    }

    fn load_bybit_urls(self) -> Option<BybitUrls> {
        if !self.is_bybit_execution() {
            return None;
        }

        let execution_base_url = env_string("BYBIT_EXECUTION_BASE_URL")
            .unwrap_or_else(|| self.default_execution_base_url().unwrap_or_default().to_owned());
        let market_base_url = env_string("BYBIT_MARKET_BASE_URL")
            .unwrap_or_else(|| self.default_market_base_url().to_owned());
        let public_ws_url = env_string("BYBIT_PUBLIC_WS_URL");
        let private_ws_url = env_string("BYBIT_PRIVATE_WS_URL");

        Some(BybitUrls {
            execution_base_url,
            market_base_url,
            public_ws_url,
            private_ws_url,
        })
    }
}

#[derive(Debug, Clone)]
struct ExampleConfig {
    execution_mode: ExecutionMode,
    startup_profile: StartupProfile,
    bybit_urls: Option<BybitUrls>,
    enable_trading_on_startup: bool,
    initial_usdt: Decimal,
    order_notional_usdt: Decimal,
    poll_interval: Duration,
    bootstrap_limit: usize,
    health_heartbeat_interval: Duration,
    market_stale_error_threshold: u64,
    exit_retry_max_attempts: u32,
    exit_retry_base_backoff: Duration,
    smoke_test: Option<SmokeTestConfig>,
}

#[derive(Debug, Clone, Copy)]
struct SmokeTestConfig {
    entry_hour_utc: u32,
    entry_minute_utc: u32,
    exit_after_minutes: i64,
    side: Side,
}

#[derive(Debug, Clone)]
struct TradeJournal {
    execution_mode: ExecutionMode,
    path: PathBuf,
    writer: Arc<Mutex<File>>,
}

#[derive(Debug, Serialize)]
struct JournalRecord {
    ts_utc: String,
    event: &'static str,
    execution_mode: &'static str,
    symbol: &'static str,
    session_start_utc: Option<String>,
    bar_start_utc: Option<String>,
    side: Option<&'static str>,
    price: Option<String>,
    cid: Option<String>,
    detail: Option<String>,
}

impl ExampleConfig {
    fn from_env() -> Result<Self, BoxError> {
        let execution_mode = ExecutionMode::from_env()?;
        let startup_profile = StartupProfile::from_env()?;
        let bybit_urls = execution_mode.load_bybit_urls();
        let bootstrap_limit = env_usize("ETH_BO_PAPER_BOOTSTRAP_BARS", DEFAULT_BOOTSTRAP_LIMIT)
            .max(min_bootstrap_bars());
        let enable_trading_on_startup = env_bool(
            "ETH_BO_ENABLE_TRADING",
            matches!(execution_mode, ExecutionMode::Mock),
        );
        if enable_trading_on_startup && !execution_mode.allows_order_placement_in_this_stage() {
            return Err(std::io::Error::other(
                "ETH_BO_EXECUTION_MODE=bybit_live is reserved in this stage; disable trading or use bybit_demo",
            )
            .into());
        }

        Ok(Self {
            execution_mode,
            startup_profile,
            bybit_urls,
            enable_trading_on_startup,
            initial_usdt: env_decimal("ETH_BO_PAPER_INITIAL_USDT", DEFAULT_INITIAL_USDT),
            order_notional_usdt: env_decimal("ETH_BO_PAPER_NOTIONAL_USDT", DEFAULT_NOTIONAL_USDT),
            poll_interval: Duration::from_secs(env_u64(
                "ETH_BO_PAPER_POLL_SECS",
                DEFAULT_POLL_SECS,
            )),
            bootstrap_limit,
            health_heartbeat_interval: Duration::from_secs(env_u64(
                "ETH_BO_HEALTH_HEARTBEAT_SECS",
                DEFAULT_HEALTH_HEARTBEAT_SECS,
            )),
            market_stale_error_threshold: env_u64(
                "ETH_BO_MARKET_STALE_ERROR_THRESHOLD",
                DEFAULT_MARKET_STALE_ERROR_THRESHOLD,
            )
            .max(1),
            exit_retry_max_attempts: env_u64(
                "ETH_BO_EXIT_RETRY_MAX_ATTEMPTS",
                u64::from(DEFAULT_EXIT_RETRY_MAX_ATTEMPTS),
            ) as u32,
            exit_retry_base_backoff: Duration::from_millis(env_u64(
                "ETH_BO_EXIT_RETRY_BASE_BACKOFF_MS",
                DEFAULT_EXIT_RETRY_BASE_BACKOFF_MS,
            )),
            smoke_test: SmokeTestConfig::from_env(),
        })
    }
}

impl SmokeTestConfig {
    fn from_env() -> Option<Self> {
        if !env_bool("ETH_BO_SMOKE_TEST_ENABLED", false) {
            return None;
        }

        let side = match std::env::var("ETH_BO_SMOKE_SIDE")
            .unwrap_or_else(|_| "buy".to_owned())
            .trim()
            .to_ascii_lowercase()
            .as_str()
        {
            "buy" | "long" => Side::Buy,
            "sell" | "short" => Side::Sell,
            _ => Side::Buy,
        };

        Some(Self {
            entry_hour_utc: env_u64("ETH_BO_SMOKE_ENTRY_HOUR_UTC", u64::from(DEFAULT_SMOKE_ENTRY_HOUR_UTC))
                .min(23) as u32,
            entry_minute_utc: env_u64(
                "ETH_BO_SMOKE_ENTRY_MINUTE_UTC",
                u64::from(DEFAULT_SMOKE_ENTRY_MINUTE_UTC),
            )
            .min(59) as u32,
            exit_after_minutes: env_i64(
                "ETH_BO_SMOKE_EXIT_AFTER_MINUTES",
                DEFAULT_SMOKE_EXIT_AFTER_MINUTES,
            )
            .max(1),
            side,
        })
    }
}

impl TradeJournal {
    fn new(execution_mode: ExecutionMode) -> Result<Self, BoxError> {
        let path = std::env::var("ETH_BO_JOURNAL_PATH")
            .ok()
            .map(|value| value.trim().to_owned())
            .filter(|value| !value.is_empty())
            .map(PathBuf::from)
            .unwrap_or_else(|| {
                PathBuf::from(format!(
                    "runtime/bybit_ethusdt_{}_journal.jsonl",
                    execution_mode.as_str()
                ))
            });

        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent)?;
            }
        }

        let writer = OpenOptions::new().create(true).append(true).open(&path)?;

        Ok(Self {
            execution_mode,
            path,
            writer: Arc::new(Mutex::new(writer)),
        })
    }

    fn path(&self) -> &PathBuf {
        &self.path
    }

    fn record(
        &self,
        event: &'static str,
        session_start: Option<DateTime<Utc>>,
        bar_start: Option<DateTime<Utc>>,
        side: Option<Side>,
        price: Option<Decimal>,
        cid: Option<String>,
        detail: Option<String>,
    ) {
        let record = JournalRecord {
            ts_utc: Utc::now().to_rfc3339(),
            event,
            execution_mode: self.execution_mode.as_str(),
            symbol: SYMBOL,
            session_start_utc: session_start.map(|value| value.to_rfc3339()),
            bar_start_utc: bar_start.map(|value| value.to_rfc3339()),
            side: side.map(side_label),
            price: price.map(|value| value.to_string()),
            cid,
            detail,
        };

        let mut writer = match self.writer.lock() {
            Ok(writer) => writer,
            Err(error) => {
                warn!(?error, "Trade journal mutex poisoned");
                return;
            }
        };

        if let Err(error) = serde_json::to_writer(&mut *writer, &record) {
            warn!(path = %self.path.display(), ?error, "Failed to write trade journal record");
            return;
        }

        if let Err(error) = writer.write_all(b"\n") {
            warn!(path = %self.path.display(), ?error, "Failed to terminate trade journal record");
            return;
        }

        if let Err(error) = writer.flush() {
            warn!(path = %self.path.display(), ?error, "Failed to flush trade journal");
        }
    }
}

#[derive(Debug, Clone)]
struct TradingRules {
    tick_size: Decimal,
    min_qty: Decimal,
    qty_step: Decimal,
    min_notional: Decimal,
}

#[derive(Debug, Clone)]
struct BootstrapData {
    startup_time: DateTime<Utc>,
    closed_bars: Vec<BoBar>,
    rules: TradingRules,
    history_capacity: usize,
}

#[derive(Debug, Clone)]
struct StrategyConfig {
    order_notional_usdt: Decimal,
    rules: TradingRules,
}

#[derive(Debug, Clone, PartialEq)]
struct BoBar {
    start_time: DateTime<Utc>,
    close_time: DateTime<Utc>,
    open: Decimal,
    high: Decimal,
    low: Decimal,
    close: Decimal,
    volume: Decimal,
}

#[derive(Debug, Clone)]
struct SessionRuntime {
    session_start: DateTime<Utc>,
    session_end: DateTime<Utc>,
    buy_stop: Decimal,
    sell_stop: Decimal,
    phase: SessionPhase,
    exit_retry_attempts: u32,
    next_exit_retry_after: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SessionPhase {
    Armed,
    EntryPending { side: Side },
    InPosition { side: Side },
    ExitPending { side: Side },
}

#[derive(Debug, Clone, Copy)]
enum PendingAction {
    EnterLong { price: Decimal },
    EnterShort { price: Decimal },
    Exit { price: Decimal },
}

#[derive(Debug, Clone)]
struct BybitBoInstrumentData {
    closed_bars: VecDeque<BoBar>,
    active_session: Option<SessionRuntime>,
    last_completed_session_start: DateTime<Utc>,
    pending_action: Option<PendingAction>,
    last_price: Option<Decimal>,
    history_capacity: usize,
    journal: TradeJournal,
    protection: SharedProtection,
    exit_retry_max_attempts: u32,
    exit_retry_base_backoff: Duration,
    smoke_runtime: Option<SmokeRuntime>,
}

#[derive(Debug, Clone)]
struct SmokeRuntime {
    config: SmokeTestConfig,
    last_triggered_session_start: Option<DateTime<Utc>>,
}

impl BybitBoInstrumentData {
    fn new(
        bootstrap: BootstrapData,
        journal: TradeJournal,
        protection: SharedProtection,
        exit_retry_max_attempts: u32,
        exit_retry_base_backoff: Duration,
        smoke_test: Option<SmokeTestConfig>,
    ) -> Self {
        let mut state = Self {
            closed_bars: VecDeque::with_capacity(bootstrap.history_capacity),
            active_session: None,
            last_completed_session_start: initial_last_completed_session(bootstrap.startup_time),
            pending_action: None,
            last_price: None,
            history_capacity: bootstrap.history_capacity,
            journal,
            protection,
            exit_retry_max_attempts,
            exit_retry_base_backoff,
            smoke_runtime: smoke_test.map(|config| SmokeRuntime {
                config,
                last_triggered_session_start: None,
            }),
        };

        for bar in bootstrap.closed_bars {
            state.last_price = Some(bar.close);
            state.record_closed_bar(bar);
        }

        if state.smoke_runtime.is_none() {
            state.recover_session_state_from_history(bootstrap.startup_time);
        }
        state
    }

    fn process_candle(&mut self, event_time: DateTime<Utc>, candle: Candle) {
        let Some(bar) = bar_from_candle(candle) else {
            return;
        };

        self.last_price = Some(bar.close);
        self.retry_exit_if_due(event_time, &bar);
        if self.smoke_runtime.is_some() {
            self.maybe_process_smoke_window(event_time, &bar);
        } else {
            self.maybe_arm_session(&bar);
            self.maybe_process_session_bar(&bar, event_time >= bar.close_time);
        }

        if event_time >= bar.close_time {
            self.record_closed_bar(bar);
        }
    }

    fn maybe_process_smoke_window(&mut self, event_time: DateTime<Utc>, bar: &BoBar) {
        let Some(runtime) = self.smoke_runtime.as_mut() else {
            return;
        };
        let session_start = Utc
            .with_ymd_and_hms(
                event_time.year(),
                event_time.month(),
                event_time.day(),
                runtime.config.entry_hour_utc,
                runtime.config.entry_minute_utc,
                0,
            )
            .single()
            .expect("valid smoke UTC datetime");
        let session_end = session_start + ChronoDuration::minutes(runtime.config.exit_after_minutes);
        let smoke_entry_bar_end = session_start + ChronoDuration::minutes(BAR_INTERVAL_MINUTES);

        if event_time < session_start || runtime.last_triggered_session_start == Some(session_start) {
            if let Some(active) = self.active_session.as_mut() {
                if matches!(active.phase, SessionPhase::InPosition { .. }) && event_time >= active.session_end {
                    let side = match active.phase {
                        SessionPhase::InPosition { side } => side,
                        _ => return,
                    };
                    self.journal.record(
                        "smoke_exit_signal",
                        Some(active.session_start),
                        Some(bar.start_time),
                        Some(side),
                        Some(bar.close),
                        None,
                        Some("forced_time_exit".to_owned()),
                    );
                    self.pending_action = Some(PendingAction::Exit { price: bar.close });
                    active.phase = SessionPhase::ExitPending { side };
                }
            }
            return;
        }

        if bar.start_time < session_start || bar.start_time >= smoke_entry_bar_end {
            return;
        }

        if self.active_session.is_some() {
            return;
        }
        runtime.last_triggered_session_start = Some(session_start);
        let side = runtime.config.side;

        self.journal.record(
            "smoke_entry_signal",
            Some(session_start),
            Some(bar.start_time),
            Some(side),
            Some(bar.close),
            None,
            Some(format!(
                "smoke_entry_at={} smoke_exit_after_minutes={}",
                session_start, runtime.config.exit_after_minutes
            )),
        );

        self.active_session = Some(SessionRuntime {
            session_start,
            session_end,
            buy_stop: bar.close,
            sell_stop: bar.close,
            phase: SessionPhase::EntryPending { side },
            exit_retry_attempts: 0,
            next_exit_retry_after: None,
        });

        self.pending_action = Some(match side {
            Side::Buy => PendingAction::EnterLong { price: bar.close },
            Side::Sell => PendingAction::EnterShort { price: bar.close },
        });
    }

    fn maybe_arm_session(&mut self, bar: &BoBar) {
        if !self.protection.allow_new_entries() {
            return;
        }
        if !is_session_open_bar(bar.start_time) {
            return;
        }

        if self.active_session.is_some() || bar.start_time <= self.last_completed_session_start {
            return;
        }

        let lookback = self.lookback_window(bar.start_time);
        if lookback.len() < LOOKBACK_BARS {
            warn!(
                session_start = %bar.start_time,
                bars = lookback.len(),
                "Skipping session because warmup is incomplete"
            );
            self.last_completed_session_start = bar.start_time;
            return;
        }

        let prev_high = lookback
            .iter()
            .map(|bar| bar.high)
            .max()
            .unwrap_or(Decimal::ZERO);
        let prev_low = lookback
            .iter()
            .map(|bar| bar.low)
            .min()
            .unwrap_or(Decimal::ZERO);
        let prev_range = prev_high - prev_low;

        if prev_range <= Decimal::ZERO {
            warn!(
                session_start = %bar.start_time,
                prev_range = %prev_range,
                "Skipping session because lookback range is invalid"
            );
            self.last_completed_session_start = bar.start_time;
            return;
        }

        let session_end = bar.start_time + ChronoDuration::hours(SESSION_LENGTH_HOURS);
        let buy_stop = bar.open + K_VALUE * prev_range;
        let sell_stop = bar.open - K_VALUE * prev_range;

        info!(
            session_start = %bar.start_time,
            open_level = %bar.open,
            prev_range = %prev_range,
            buy_stop = %buy_stop,
            sell_stop = %sell_stop,
            "Armed ETHUSDT BO session"
        );
        self.journal.record(
            "session_armed",
            Some(bar.start_time),
            Some(bar.start_time),
            None,
            None,
            None,
            Some(format!(
                "open_level={} buy_stop={} sell_stop={}",
                bar.open, buy_stop, sell_stop
            )),
        );

        self.active_session = Some(SessionRuntime {
            session_start: bar.start_time,
            session_end,
            buy_stop,
            sell_stop,
            phase: SessionPhase::Armed,
            exit_retry_attempts: 0,
            next_exit_retry_after: None,
        });
    }

    fn retry_exit_if_due(&mut self, event_time: DateTime<Utc>, bar: &BoBar) {
        let Some(session) = self.active_session.as_mut() else {
            return;
        };
        let SessionPhase::InPosition { side } = session.phase else {
            return;
        };
        let Some(next_retry) = session.next_exit_retry_after else {
            return;
        };
        if event_time < next_retry {
            return;
        }
        info!(
            session_start = %session.session_start,
            retry_attempt = session.exit_retry_attempts,
            side = %side,
            retry_price = %bar.close,
            "Scheduling bounded exit retry after previous exit rejection"
        );
        self.journal.record(
            "exit_retry_signal",
            Some(session.session_start),
            Some(bar.start_time),
            Some(side),
            Some(bar.close),
            None,
            Some(format!(
                "retry_attempt={} scheduled_at={}",
                session.exit_retry_attempts, event_time
            )),
        );
        self.pending_action = Some(PendingAction::Exit { price: bar.close });
        session.phase = SessionPhase::ExitPending { side };
        session.next_exit_retry_after = None;
    }

    fn maybe_process_session_bar(&mut self, bar: &BoBar, is_final_bar: bool) {
        let Some(session) = self.active_session.as_mut() else {
            return;
        };

        if bar.start_time < session.session_start || bar.close_time > session.session_end {
            return;
        }

        match session.phase {
            SessionPhase::Armed => {
                let hit_buy = bar.high >= session.buy_stop;
                let hit_sell = bar.low <= session.sell_stop;

                if hit_buy && hit_sell {
                    info!(
                        session_start = %session.session_start,
                        bar_start = %bar.start_time,
                        "Skipping ambiguous bar because both stops were touched"
                    );
                    self.complete_active_session();
                    return;
                }

                if hit_buy {
                    if !self.protection.allow_new_entries() {
                        self.complete_active_session();
                        return;
                    }
                    info!(
                        session_start = %session.session_start,
                        bar_start = %bar.start_time,
                        trigger_price = %session.buy_stop,
                        "Long stop was touched, sending paper entry"
                    );
                    self.journal.record(
                        "entry_signal",
                        Some(session.session_start),
                        Some(bar.start_time),
                        Some(Side::Buy),
                        Some(session.buy_stop),
                        None,
                        None,
                    );
                    self.pending_action = Some(PendingAction::EnterLong {
                        price: session.buy_stop,
                    });
                    session.phase = SessionPhase::EntryPending { side: Side::Buy };
                    return;
                }

                if hit_sell {
                    if !self.protection.allow_new_entries() {
                        self.complete_active_session();
                        return;
                    }
                    info!(
                        session_start = %session.session_start,
                        bar_start = %bar.start_time,
                        trigger_price = %session.sell_stop,
                        "Short stop was touched, sending paper entry"
                    );
                    self.journal.record(
                        "entry_signal",
                        Some(session.session_start),
                        Some(bar.start_time),
                        Some(Side::Sell),
                        Some(session.sell_stop),
                        None,
                        None,
                    );
                    self.pending_action = Some(PendingAction::EnterShort {
                        price: session.sell_stop,
                    });
                    session.phase = SessionPhase::EntryPending { side: Side::Sell };
                    return;
                }

                if is_final_bar && bar.close_time == session.session_end {
                    info!(
                        session_start = %session.session_start,
                        "Session closed without any trigger"
                    );
                    self.journal.record(
                        "session_closed_no_trigger",
                        Some(session.session_start),
                        Some(bar.start_time),
                        None,
                        Some(bar.close),
                        None,
                        None,
                    );
                    self.complete_active_session();
                }
            }
            SessionPhase::InPosition { side } => {
                if is_final_bar && bar.close_time == session.session_end {
                    info!(
                        session_start = %session.session_start,
                        side = %side,
                        exit_price = %bar.close,
                        "Session close reached, sending paper exit"
                    );
                    self.journal.record(
                        "exit_signal",
                        Some(session.session_start),
                        Some(bar.start_time),
                        Some(side),
                        Some(bar.close),
                        None,
                        None,
                    );
                    self.pending_action = Some(PendingAction::Exit { price: bar.close });
                    session.phase = SessionPhase::ExitPending { side };
                }
            }
            SessionPhase::EntryPending { .. } | SessionPhase::ExitPending { .. } => {}
        }
    }

    fn lookback_window(&self, session_start: DateTime<Utc>) -> Vec<&BoBar> {
        self.closed_bars
            .iter()
            .rev()
            .filter(|bar| bar.close_time <= session_start)
            .take(LOOKBACK_BARS)
            .collect()
    }

    fn record_closed_bar(&mut self, bar: BoBar) {
        match self.closed_bars.back_mut() {
            Some(last) if last.close_time == bar.close_time => {
                *last = bar;
            }
            _ => self.closed_bars.push_back(bar),
        }

        while self.closed_bars.len() > self.history_capacity {
            let _ = self.closed_bars.pop_front();
        }
    }

    fn complete_active_session(&mut self) {
        if let Some(session) = self.active_session.take() {
            self.last_completed_session_start = session.session_start;
        }
        self.pending_action = None;
    }

    fn recover_session_state_from_history(&mut self, startup_time: DateTime<Utc>) {
        let current_session_start = session_start_for_instant(startup_time);
        let current_session_end =
            current_session_start + ChronoDuration::hours(SESSION_LENGTH_HOURS);

        if startup_time >= current_session_end {
            return;
        }

        let Some(session_open_bar) = self
            .closed_bars
            .iter()
            .find(|bar| bar.start_time == current_session_start)
            .cloned()
        else {
            return;
        };

        let lookback = self.lookback_window(current_session_start);
        if lookback.len() < LOOKBACK_BARS {
            warn!(
                session_start = %current_session_start,
                bars = lookback.len(),
                "Paper bootstrap cannot recover current session because lookback is incomplete"
            );
            return;
        }

        let prev_high = lookback
            .iter()
            .map(|bar| bar.high)
            .max()
            .unwrap_or(Decimal::ZERO);
        let prev_low = lookback
            .iter()
            .map(|bar| bar.low)
            .min()
            .unwrap_or(Decimal::ZERO);
        let prev_range = prev_high - prev_low;
        if prev_range <= Decimal::ZERO {
            self.last_completed_session_start = current_session_start;
            return;
        }

        let buy_stop = session_open_bar.open + K_VALUE * prev_range;
        let sell_stop = session_open_bar.open - K_VALUE * prev_range;

        let closed_session_bars: Vec<_> = self
            .closed_bars
            .iter()
            .filter(|bar| bar.start_time >= current_session_start && bar.close_time <= startup_time)
            .collect();

        for bar in &closed_session_bars {
            let hit_buy = bar.high >= buy_stop;
            let hit_sell = bar.low <= sell_stop;

            if hit_buy && hit_sell {
                info!(
                    session_start = %current_session_start,
                    bar_start = %bar.start_time,
                    "Paper bootstrap skipped current session because an ambiguous trigger already happened"
                );
                self.last_completed_session_start = current_session_start;
                return;
            }

            if hit_buy || hit_sell {
                info!(
                    session_start = %current_session_start,
                    bar_start = %bar.start_time,
                    side = if hit_buy { "long" } else { "short" },
                    "Paper bootstrap skipped current session because breakout already happened before startup"
                );
                self.last_completed_session_start = current_session_start;
                return;
            }
        }

        self.active_session = Some(SessionRuntime {
            session_start: current_session_start,
            session_end: current_session_end,
            buy_stop,
            sell_stop,
            phase: SessionPhase::Armed,
            exit_retry_attempts: 0,
            next_exit_retry_after: None,
        });

        info!(
            session_start = %current_session_start,
            buy_stop = %buy_stop,
            sell_stop = %sell_stop,
            observed_closed_bars = closed_session_bars.len(),
            "Recovered active ARMED session from Bybit bootstrap history"
        );
        self.journal.record(
            "session_recovered",
            Some(current_session_start),
            None,
            None,
            None,
            None,
            Some(format!(
                "buy_stop={} sell_stop={} observed_closed_bars={}",
                buy_stop,
                sell_stop,
                closed_session_bars.len()
            )),
        );
    }
}

impl InstrumentDataState for BybitBoInstrumentData {
    type MarketEventKind = DataKind;

    fn price(&self) -> Option<Decimal> {
        self.last_price
    }
}

impl<InstrumentKey> Processor<&MarketEvent<InstrumentKey, DataKind>> for BybitBoInstrumentData {
    type Audit = ();

    fn process(&mut self, event: &MarketEvent<InstrumentKey, DataKind>) -> Self::Audit {
        if let DataKind::Candle(candle) = event.kind {
            self.process_candle(event.time_exchange, candle);
        }
    }
}

impl<ExchangeKey, AssetKey, InstrumentKey>
    Processor<&AccountEvent<ExchangeKey, AssetKey, InstrumentKey>> for BybitBoInstrumentData
{
    type Audit = ();

    fn process(
        &mut self,
        event: &AccountEvent<ExchangeKey, AssetKey, InstrumentKey>,
    ) -> Self::Audit {
        match &event.kind {
            AccountEventKind::Trade(trade) if trade.strategy == STRATEGY_ID => {
                self.last_price = Some(trade.price);

                let Some(session) = self.active_session.as_mut() else {
                    return;
                };

                match session.phase {
                    SessionPhase::EntryPending { side } if trade.side == side => {
                        info!(
                            session_start = %session.session_start,
                            side = %side,
                            fill_price = %trade.price,
                            "Paper entry filled"
                        );
                        self.journal.record(
                            "entry_fill",
                            Some(session.session_start),
                            None,
                            Some(side),
                            Some(trade.price),
                            None,
                            None,
                        );
                        session.phase = SessionPhase::InPosition { side };
                    }
                    SessionPhase::ExitPending { side } => {
                        info!(
                            session_start = %session.session_start,
                            side = %side,
                            fill_price = %trade.price,
                            "Paper exit filled"
                        );
                        self.journal.record(
                            "exit_fill",
                            Some(session.session_start),
                            None,
                            Some(side),
                            Some(trade.price),
                            None,
                            None,
                        );
                        self.protection.clear(ProtectionReason::ExitRetryInProgress);
                        self.protection.clear(ProtectionReason::ExecutionDegraded);
                        self.complete_active_session();
                    }
                    _ => {}
                }
            }
            AccountEventKind::OrderSnapshot(snapshot) => {
                let order = &snapshot.0;
                if order.key.strategy != STRATEGY_ID {
                    return;
                }

                let OrderState::Inactive(InactiveOrderState::OpenFailed(error)) = &order.state else {
                    return;
                };

                let error_summary = summarise_order_error(error);
                let session_phase = self.active_session.as_ref().map(|session| session.phase);
                match session_phase {
                    Some(SessionPhase::EntryPending { side }) => {
                        warn!(
                            cid = %order.key.cid,
                            side = %side,
                            error = %error_summary,
                            "Entry order open failed, skipping remainder of session to avoid repeated retries"
                        );
                        self.journal.record(
                            "entry_rejected",
                            self.active_session.as_ref().map(|session| session.session_start),
                            None,
                            Some(side),
                            None,
                            Some(order.key.cid.to_string()),
                            Some(error_summary),
                        );
                        self.protection.activate(ProtectionReason::ExecutionDegraded);
                        self.complete_active_session();
                    }
                    Some(SessionPhase::ExitPending { side }) => {
                        warn!(
                            cid = %order.key.cid,
                            side = %side,
                            error = %error_summary,
                            "Exit order open failed, transitioning to close-only retry workflow"
                        );
                        self.journal.record(
                            "exit_rejected",
                            self.active_session.as_ref().map(|session| session.session_start),
                            None,
                            Some(side),
                            None,
                            Some(order.key.cid.to_string()),
                            Some(error_summary),
                        );
                        if let Some(session) = self.active_session.as_mut() {
                            session.exit_retry_attempts =
                                session.exit_retry_attempts.saturating_add(1);
                            let attempts = session.exit_retry_attempts;
                            if attempts > self.exit_retry_max_attempts {
                                self.protection.clear(ProtectionReason::ExitRetryInProgress);
                                self.protection.activate(ProtectionReason::ExitRetryExhausted);
                                self.journal.record(
                                    "manual_intervention_required",
                                    Some(session.session_start),
                                    None,
                                    Some(side),
                                    None,
                                    Some(order.key.cid.to_string()),
                                    Some(format!(
                                        "exit retry budget exhausted after {} attempts",
                                        self.exit_retry_max_attempts
                                    )),
                                );
                            } else {
                                let multiplier = 1u128
                                    .checked_shl(attempts.saturating_sub(1))
                                    .unwrap_or(u128::MAX);
                                let backoff_ms = self
                                    .exit_retry_base_backoff
                                    .as_millis()
                                    .saturating_mul(multiplier)
                                    .min(u128::from(u64::MAX)) as u64;
                                let next_retry = Utc::now()
                                    + ChronoDuration::milliseconds(backoff_ms as i64);
                                session.next_exit_retry_after = Some(next_retry);
                                self.protection.activate(ProtectionReason::ExecutionDegraded);
                                self.protection.activate(ProtectionReason::ExitRetryInProgress);
                                self.journal.record(
                                    "exit_retry_scheduled",
                                    Some(session.session_start),
                                    None,
                                    Some(side),
                                    None,
                                    Some(order.key.cid.to_string()),
                                    Some(format!(
                                        "attempt={} next_retry_after={} backoff_ms={}",
                                        attempts, next_retry, backoff_ms
                                    )),
                                );
                            }
                            session.phase = SessionPhase::InPosition { side };
                        }
                        self.pending_action = None;
                    }
                    _ => {
                        warn!(
                            cid = %order.key.cid,
                            error = %error_summary,
                            "Order open failed outside an expected pending phase"
                        );
                        self.journal.record(
                            "order_rejected_unexpected",
                            self.active_session.as_ref().map(|session| session.session_start),
                            None,
                            None,
                            None,
                            Some(order.key.cid.to_string()),
                            Some(error_summary),
                        );
                        self.pending_action = None;
                    }
                }
            }
            _ => {}
        }
    }
}

impl<ExchangeKey, InstrumentKey>
    barter::engine::state::order::in_flight_recorder::InFlightRequestRecorder<
        ExchangeKey,
        InstrumentKey,
    > for BybitBoInstrumentData
{
    fn record_in_flight_cancel(&mut self, _: &OrderRequestCancel<ExchangeKey, InstrumentKey>) {}

    fn record_in_flight_open(&mut self, _: &OrderRequestOpen<ExchangeKey, InstrumentKey>) {
        self.pending_action = None;
    }
}

#[derive(Debug, Clone)]
struct BybitEthBoPaperStrategy {
    strategy_id: StrategyId,
    config: StrategyConfig,
    protection: SharedProtection,
}

impl AlgoStrategy for BybitEthBoPaperStrategy {
    type State = EngineState<DefaultGlobalData, BybitBoInstrumentData>;

    fn generate_algo_orders(
        &self,
        state: &Self::State,
    ) -> (
        impl IntoIterator<Item = OrderRequestCancel<ExchangeIndex, InstrumentIndex>>,
        impl IntoIterator<Item = OrderRequestOpen<ExchangeIndex, InstrumentIndex>>,
    ) {
        let effective_policy = self.protection.effective_policy();
        let opens = state
            .instruments
            .instruments(&InstrumentFilter::None)
            .filter_map(move |instrument_state| {
                if !instrument_state.orders.0.is_empty() {
                    return None;
                }

                let pending = instrument_state.data.pending_action?;
                match pending {
                    PendingAction::EnterLong { price } => {
                        if effective_policy >= EffectiveTradingPolicy::NoNewEntries {
                            return None;
                        }
                        if instrument_state.position.current.is_some() {
                            return None;
                        }

                        let quantity = self.entry_quantity(price)?;
                        Some(open_order_request(
                            instrument_state.instrument.exchange,
                            instrument_state.key,
                            Side::Buy,
                            price,
                            quantity,
                        ))
                    }
                    PendingAction::EnterShort { price } => {
                        if effective_policy >= EffectiveTradingPolicy::NoNewEntries {
                            return None;
                        }
                        if instrument_state.position.current.is_some() {
                            return None;
                        }

                        let quantity = self.entry_quantity(price)?;
                        Some(open_order_request(
                            instrument_state.instrument.exchange,
                            instrument_state.key,
                            Side::Sell,
                            price,
                            quantity,
                        ))
                    }
                    PendingAction::Exit { price } => {
                        if effective_policy == EffectiveTradingPolicy::ManualInterventionRequired {
                            return None;
                        }
                        let position = instrument_state.position.current.as_ref()?;
                        Some(
                            barter::strategy::close_positions::build_ioc_market_order_to_close_position(
                                instrument_state.instrument.exchange,
                                position,
                                self.strategy_id.clone(),
                                price,
                                ClientOrderId::random,
                            ),
                        )
                    }
                }
            });

        (std::iter::empty(), opens)
    }
}

impl BybitEthBoPaperStrategy {
    fn entry_quantity(&self, price: Decimal) -> Option<Decimal> {
        if price <= Decimal::ZERO {
            return None;
        }

        let raw_quantity = self.config.order_notional_usdt / price;
        let quantity = floor_to_step(raw_quantity, self.config.rules.qty_step);

        if quantity < self.config.rules.min_qty {
            warn!(
                quantity = %quantity,
                min_qty = %self.config.rules.min_qty,
                "Skipping order because quantity is smaller than exchange minimum"
            );
            return None;
        }

        if quantity * price < self.config.rules.min_notional {
            warn!(
                notional = %(quantity * price),
                min_notional = %self.config.rules.min_notional,
                "Skipping order because notional is smaller than exchange minimum"
            );
            return None;
        }

        Some(quantity)
    }
}

fn summarise_order_error<AssetKey, InstrumentKey>(
    error: &OrderError<AssetKey, InstrumentKey>,
) -> String {
    match error {
        OrderError::Connectivity(error) => error.to_string(),
        OrderError::Rejected(api_error) => match api_error {
            ApiError::RateLimit => "rate limit exceeded".to_owned(),
            ApiError::OrderRejected(reason) => reason.clone(),
            ApiError::OrderAlreadyCancelled => "order already cancelled".to_owned(),
            ApiError::OrderAlreadyFullyFilled => "order already fully filled".to_owned(),
            ApiError::AssetInvalid(_, reason) => format!("asset invalid: {reason}"),
            ApiError::InstrumentInvalid(_, reason) => format!("instrument invalid: {reason}"),
            ApiError::BalanceInsufficient(_, reason) => {
                format!("balance insufficient: {reason}")
            }
        },
    }
}

fn side_label(side: Side) -> &'static str {
    match side {
        Side::Buy => "buy",
        Side::Sell => "sell",
    }
}

impl ClosePositionsStrategy for BybitEthBoPaperStrategy {
    type State = EngineState<DefaultGlobalData, BybitBoInstrumentData>;

    fn close_positions_requests<'a>(
        &'a self,
        state: &'a Self::State,
        filter: &'a InstrumentFilter<ExchangeIndex, AssetIndex, InstrumentIndex>,
    ) -> (
        impl IntoIterator<Item = OrderRequestCancel<ExchangeIndex, InstrumentIndex>> + 'a,
        impl IntoIterator<Item = OrderRequestOpen<ExchangeIndex, InstrumentIndex>> + 'a,
    )
    where
        ExchangeIndex: 'a,
        AssetIndex: 'a,
        InstrumentIndex: 'a,
    {
        close_open_positions_with_market_orders(&self.strategy_id, state, filter, |_| {
            ClientOrderId::random()
        })
    }
}

impl<Clock, State, ExecutionTxs, Risk> OnDisconnectStrategy<Clock, State, ExecutionTxs, Risk>
    for BybitEthBoPaperStrategy
{
    type OnDisconnect = ();

    fn on_disconnect(
        _: &mut Engine<Clock, State, ExecutionTxs, Self, Risk>,
        _: ExchangeId,
    ) -> Self::OnDisconnect {
    }
}

impl<Clock, State, ExecutionTxs, Risk> OnTradingDisabled<Clock, State, ExecutionTxs, Risk>
    for BybitEthBoPaperStrategy
{
    type OnTradingDisabled = ();

    fn on_trading_disabled(
        _: &mut Engine<Clock, State, ExecutionTxs, Self, Risk>,
    ) -> Self::OnTradingDisabled {
    }
}

#[tokio::main]
async fn main() -> Result<(), BoxError> {
    init_logging();

    let example = ExampleConfig::from_env()?;
    let protection = SharedProtection::new();
    let health = SharedHealth::new(
        example.execution_mode,
        example.enable_trading_on_startup,
        example.poll_interval.as_secs(),
        example.bybit_urls.as_ref(),
        example.startup_profile,
        protection.clone(),
    );
    let journal = TradeJournal::new(example.execution_mode)?;
    let client = Client::builder()
        .user_agent("barter-rs/bybit_ethusdt_paper_trade")
        .build()?;

    let market_base_url = example
        .bybit_urls
        .as_ref()
        .map(|urls| urls.market_base_url.clone())
        .unwrap_or_else(|| BYBIT_MARKET_MAINNET_BASE_URL.to_owned());
    let bootstrap = fetch_bootstrap(&client, &market_base_url, example.bootstrap_limit).await?;
    let bootstrap_seed = seed_recent_fingerprints(&bootstrap.closed_bars, 3);
    let strategy_config = StrategyConfig {
        order_notional_usdt: example.order_notional_usdt,
        rules: bootstrap.rules.clone(),
    };

    let instruments =
        IndexedInstruments::new([instrument_config(&bootstrap.rules, example.execution_mode)]);
    let instrument_index = instruments
        .instruments()
        .first()
        .map(|instrument| instrument.key)
        .ok_or_else(|| {
            std::io::Error::other("IndexedInstruments returned an empty instrument set")
        })?;

    let executions = match example.execution_mode {
        ExecutionMode::Mock => {
            let initial_state = mock_account_snapshot(example.initial_usdt, bootstrap.startup_time);
            vec![ExecutionConfig::Mock(MockExecutionConfig {
                mocked_exchange: EXCHANGE,
                initial_state,
                latency_ms: 50,
                fees_percent: MOCK_FEE_FRACTION,
            })]
        }
        ExecutionMode::BybitTestnet | ExecutionMode::BybitDemo | ExecutionMode::BybitLive => {
            vec![ExecutionConfig::Bybit(bybit_execution_config_from_env(
                example.execution_mode,
                &example
                    .bybit_urls
                    .as_ref()
                    .ok_or_else(|| std::io::Error::other("missing Bybit URL config"))?
                    .execution_base_url,
            )?)]
        }
    };

    let (market_tx, market_rx) = mpsc::unbounded_channel();
    let market_stream = UnboundedReceiverStream::new(market_rx);
    let poller_client = client.clone();
    let poller_health = health.clone();
    let poller_market_base_url = market_base_url.clone();
    let poller_protection = protection.clone();
    let poller_handle = tokio::spawn(async move {
        if let Err(error) = run_bybit_kline_poller(
            poller_client,
            instrument_index,
            market_tx,
            example.poll_interval,
            bootstrap_seed,
            poller_market_base_url,
            poller_health,
            poller_protection,
            example.market_stale_error_threshold,
        )
        .await
        {
            warn!(?error, "Bybit public poller stopped");
        }
    });
    let heartbeat_health = health.clone();
    let heartbeat_interval = example.health_heartbeat_interval;
    let heartbeat_handle = tokio::spawn(async move {
        let mut ticker = tokio::time::interval(heartbeat_interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            ticker.tick().await;
            heartbeat_health.log_heartbeat();
        }
    });

    let args = SystemArgs::new(
        &instruments,
        executions,
        LiveClock,
        BybitEthBoPaperStrategy {
            strategy_id: STRATEGY_ID.clone(),
            config: strategy_config,
            protection: protection.clone(),
        },
        DefaultRiskManager::default(),
        market_stream,
        DefaultGlobalData::default(),
        {
            let bootstrap = bootstrap.clone();
            let journal = journal.clone();
            let protection = protection.clone();
            let exit_retry_max_attempts = example.exit_retry_max_attempts;
            let exit_retry_base_backoff = example.exit_retry_base_backoff;
            let smoke_test = example.smoke_test;
            move |_| {
                BybitBoInstrumentData::new(
                    bootstrap.clone(),
                    journal.clone(),
                    protection.clone(),
                    exit_retry_max_attempts,
                    exit_retry_base_backoff,
                    smoke_test,
                )
            }
        },
    );

    let system = SystemBuilder::new(args)
        .engine_feed_mode(EngineFeedMode::Stream)
        .trading_state(TradingState::Disabled)
        .build()?
        .init_with_runtime(tokio::runtime::Handle::current())
        .await?;

    if example.enable_trading_on_startup {
        system.trading_state(TradingState::Enabled);
    } else {
        info!(
            execution_mode = example.execution_mode.as_str(),
            "Trading is disabled on startup. Set ETH_BO_ENABLE_TRADING=1 to allow order placement."
        );
    }
    health.set_service_state(ServiceState::Running);

    info!(
        symbol = SYMBOL,
        execution_mode = example.execution_mode.as_str(),
        startup_profile = example.startup_profile.as_str(),
        execution_base_url = example
            .bybit_urls
            .as_ref()
            .map(|urls| urls.execution_base_url.as_str())
            .unwrap_or("n/a"),
        market_base_url = %market_base_url,
        bybit_public_ws_url = example
            .bybit_urls
            .as_ref()
            .and_then(|urls| urls.public_ws_url.as_deref())
            .unwrap_or("n/a"),
        bybit_private_ws_url = example
            .bybit_urls
            .as_ref()
            .and_then(|urls| urls.private_ws_url.as_deref())
            .unwrap_or("n/a"),
        trading_enabled = example.enable_trading_on_startup,
        initial_usdt = %example.initial_usdt,
        order_notional_usdt = %example.order_notional_usdt,
        poll_interval_secs = example.poll_interval.as_secs(),
        bootstrap_bars = example.bootstrap_limit,
        heartbeat_interval_secs = example.health_heartbeat_interval.as_secs(),
        market_stale_error_threshold = example.market_stale_error_threshold,
        exit_retry_max_attempts = example.exit_retry_max_attempts,
        exit_retry_base_backoff_ms = example.exit_retry_base_backoff.as_millis(),
        smoke_test_enabled = example.smoke_test.is_some(),
        smoke_entry_hour_utc = example
            .smoke_test
            .map(|cfg| cfg.entry_hour_utc)
            .unwrap_or_default(),
        smoke_entry_minute_utc = example
            .smoke_test
            .map(|cfg| cfg.entry_minute_utc)
            .unwrap_or_default(),
        smoke_exit_after_minutes = example
            .smoke_test
            .map(|cfg| cfg.exit_after_minutes)
            .unwrap_or_default(),
        smoke_side = %example
            .smoke_test
            .map(|cfg| side_label(cfg.side))
            .unwrap_or("n/a"),
        journal_path = %journal.path().display(),
        "ETHUSDT BO system is running. Press Ctrl+C to stop."
    );

    signal::ctrl_c().await?;
    info!("Ctrl+C received, shutting down paper-trade system");

    health.set_service_state(ServiceState::ShutdownRequested);
    heartbeat_handle.abort();
    poller_handle.abort();
    system.cancel_orders(InstrumentFilter::None);
    system.close_positions(InstrumentFilter::None);

    let (engine, _shutdown_audit) = system.shutdown().await?;
    let trading_summary = engine
        .trading_summary_generator(RISK_FREE_RETURN)
        .generate(Daily);
    trading_summary.print_summary();

    Ok(())
}

async fn run_bybit_kline_poller(
    client: Client,
    instrument_index: InstrumentIndex,
    market_tx: mpsc::UnboundedSender<MarketEvent<InstrumentIndex, DataKind>>,
    poll_interval: Duration,
    mut sent: HashMap<DateTime<Utc>, CandleFingerprint>,
    market_base_url: String,
    health: SharedHealth,
    protection: SharedProtection,
    market_stale_error_threshold: u64,
) -> Result<(), BoxError> {
    loop {
        let bars = match fetch_recent_bars(&client, &market_base_url, 3).await {
            Ok(bars) => bars,
            Err(error) => {
                health.mark_market_poll_error();
                if let Ok(guard) = health.inner.lock() {
                    if guard.consecutive_market_poll_errors >= market_stale_error_threshold {
                        protection.activate(ProtectionReason::MarketDataStale);
                    }
                }
                warn!(?error, "Bybit public poll iteration failed");
                tokio::time::sleep(poll_interval).await;
                continue;
            }
        };
        let observed_at = Utc::now();
        health.mark_market_poll_ok(observed_at);
        protection.clear(ProtectionReason::MarketDataStale);
        let mut retain = HashMap::with_capacity(bars.len());

        for bar in bars {
            let fingerprint = CandleFingerprint::from(&bar);
            retain.insert(bar.close_time, fingerprint.clone());

            if sent.get(&bar.close_time) == Some(&fingerprint) {
                continue;
            }

            sent.insert(bar.close_time, fingerprint);

            market_tx.send(MarketEvent {
                time_exchange: observed_at,
                time_received: Utc::now(),
                exchange: EXCHANGE,
                instrument: instrument_index,
                kind: DataKind::Candle(Candle {
                    close_time: bar.close_time,
                    open: decimal_to_f64(bar.open)?,
                    high: decimal_to_f64(bar.high)?,
                    low: decimal_to_f64(bar.low)?,
                    close: decimal_to_f64(bar.close)?,
                    volume: decimal_to_f64(bar.volume)?,
                    trade_count: 0,
                }),
            })?;
        }

        sent.retain(|close_time, _| retain.contains_key(close_time));
        tokio::time::sleep(poll_interval).await;
    }
}

fn seed_recent_fingerprints(
    bars: &[BoBar],
    count: usize,
) -> HashMap<DateTime<Utc>, CandleFingerprint> {
    bars.iter()
        .rev()
        .take(count)
        .map(|bar| (bar.close_time, CandleFingerprint::from(bar)))
        .collect()
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct CandleFingerprint {
    open: Decimal,
    high: Decimal,
    low: Decimal,
    close: Decimal,
    volume: Decimal,
}

impl From<&BoBar> for CandleFingerprint {
    fn from(value: &BoBar) -> Self {
        Self {
            open: value.open,
            high: value.high,
            low: value.low,
            close: value.close,
            volume: value.volume,
        }
    }
}

fn instrument_config(rules: &TradingRules, execution_mode: ExecutionMode) -> InstrumentConfig {
    InstrumentConfig {
        exchange: EXCHANGE,
        name_exchange: InstrumentNameExchange::new(SYMBOL),
        underlying: Underlying::new(
            AssetNameExchange::new("ETH"),
            AssetNameExchange::new("USDT"),
        ),
        quote: InstrumentQuoteAsset::UnderlyingQuote,
        kind: match execution_mode {
            // Barter's current MockExecution supports Spot only, so mock paper mode uses a
            // spot-kind shim while still consuming Bybit linear ETHUSDT prices.
            ExecutionMode::Mock => InstrumentKind::Spot,
            ExecutionMode::BybitTestnet | ExecutionMode::BybitDemo | ExecutionMode::BybitLive => {
                InstrumentKind::Perpetual(PerpetualContract {
                contract_size: Decimal::ONE,
                settlement_asset: AssetNameExchange::new("USDT"),
                })
            }
        },
        spec: Some(InstrumentSpec {
            price: InstrumentSpecPrice {
                min: rules.tick_size,
                tick_size: rules.tick_size,
            },
            quantity: InstrumentSpecQuantity {
                unit: OrderQuantityUnits::Asset(AssetNameExchange::new("ETH")),
                min: rules.min_qty,
                increment: rules.qty_step,
            },
            notional: InstrumentSpecNotional {
                min: rules.min_notional,
            },
        }),
    }
}

fn mock_account_snapshot(initial_usdt: Decimal, now: DateTime<Utc>) -> UnindexedAccountSnapshot {
    UnindexedAccountSnapshot {
        exchange: EXCHANGE,
        balances: vec![
            AssetBalance {
                asset: AssetNameExchange::new("USDT"),
                balance: Balance {
                    total: initial_usdt,
                    free: initial_usdt,
                },
                time_exchange: now,
            },
            AssetBalance {
                asset: AssetNameExchange::new("ETH"),
                balance: Balance {
                    total: Decimal::ZERO,
                    free: Decimal::ZERO,
                },
                time_exchange: now,
            },
        ],
        instruments: vec![InstrumentAccountSnapshot {
            instrument: InstrumentNameExchange::new(SYMBOL),
            orders: Vec::new(),
        }],
    }
}

fn open_order_request(
    exchange: ExchangeIndex,
    instrument: InstrumentIndex,
    side: Side,
    price: Decimal,
    quantity: Decimal,
) -> OrderRequestOpen<ExchangeIndex, InstrumentIndex> {
    OrderRequestOpen {
        key: OrderKey {
            exchange,
            instrument,
            strategy: STRATEGY_ID.clone(),
            cid: ClientOrderId::random(),
        },
        state: RequestOpen {
            side,
            price,
            quantity,
            kind: OrderKind::Market,
            time_in_force: TimeInForce::ImmediateOrCancel,
        },
    }
}

fn is_session_open_bar(start_time: DateTime<Utc>) -> bool {
    start_time.hour() == SESSION_START_HOUR_UTC && start_time.minute() == 0
}

fn initial_last_completed_session(startup_time: DateTime<Utc>) -> DateTime<Utc> {
    let latest_session_start = session_start_for_instant(startup_time);
    let latest_session_end = latest_session_start + ChronoDuration::hours(SESSION_LENGTH_HOURS);

    if startup_time >= latest_session_end {
        latest_session_start
    } else {
        latest_session_start - ChronoDuration::days(1)
    }
}

fn min_bootstrap_bars() -> usize {
    let session_bars = (SESSION_LENGTH_HOURS * 60 / BAR_INTERVAL_MINUTES) as usize;
    LOOKBACK_BARS + session_bars + 8
}

fn session_start_for_instant(ts: DateTime<Utc>) -> DateTime<Utc> {
    let candidate = Utc
        .with_ymd_and_hms(
            ts.year(),
            ts.month(),
            ts.day(),
            SESSION_START_HOUR_UTC,
            0,
            0,
        )
        .single()
        .expect("valid UTC datetime");

    if ts >= candidate {
        candidate
    } else {
        candidate - ChronoDuration::days(1)
    }
}

fn bar_from_candle(candle: Candle) -> Option<BoBar> {
    let close_time = candle.close_time;
    let start_time = close_time - ChronoDuration::minutes(BAR_INTERVAL_MINUTES);

    Some(BoBar {
        start_time,
        close_time,
        open: Decimal::from_str(&candle.open.to_string()).ok()?,
        high: Decimal::from_str(&candle.high.to_string()).ok()?,
        low: Decimal::from_str(&candle.low.to_string()).ok()?,
        close: Decimal::from_str(&candle.close.to_string()).ok()?,
        volume: Decimal::from_str(&candle.volume.to_string()).ok()?,
    })
}

fn floor_to_step(value: Decimal, step: Decimal) -> Decimal {
    if step <= Decimal::ZERO {
        return value;
    }
    (value / step).floor() * step
}

fn decimal_to_f64(value: Decimal) -> Result<f64, BoxError> {
    value
        .to_f64()
        .ok_or_else(|| std::io::Error::other("failed to convert Decimal to f64").into())
}

async fn fetch_bootstrap(
    client: &Client,
    market_base_url: &str,
    limit: usize,
) -> Result<BootstrapData, BoxError> {
    let startup_time = Utc::now();
    let rules = fetch_trading_rules(client, market_base_url).await?;
    let history_capacity = limit.max(min_bootstrap_bars());
    let bars = fetch_recent_bars(client, market_base_url, history_capacity).await?;

    let closed_bars = bars
        .into_iter()
        .filter(|bar| bar.close_time <= startup_time)
        .collect();

    Ok(BootstrapData {
        startup_time,
        closed_bars,
        rules,
        history_capacity,
    })
}

async fn fetch_recent_bars(
    client: &Client,
    market_base_url: &str,
    limit: usize,
) -> Result<Vec<BoBar>, BoxError> {
    let url = format!(
        "{}/v5/market/kline?category=linear&symbol={SYMBOL}&interval=15&limit={limit}",
        normalize_base_url(market_base_url)
    );
    let payload: BybitKlineResult = fetch_bybit_public_result(client, url).await?;

    let mut bars = payload
        .list
        .into_iter()
        .map(parse_kline_row)
        .collect::<Result<Vec<_>, _>>()?;

    bars.sort_by_key(|bar| bar.start_time);
    Ok(bars)
}

async fn fetch_trading_rules(client: &Client, market_base_url: &str) -> Result<TradingRules, BoxError> {
    let url = format!(
        "{}/v5/market/instruments-info?category=linear&symbol={SYMBOL}",
        normalize_base_url(market_base_url)
    );
    let payload: BybitInstrumentInfoResult = fetch_bybit_public_result(client, url).await?;

    let item = payload
        .list
        .into_iter()
        .next()
        .ok_or_else(|| std::io::Error::other("Bybit returned empty instrument info list"))?;

    Ok(TradingRules {
        tick_size: Decimal::from_str(&item.price_filter.tick_size)?,
        min_qty: Decimal::from_str(&item.lot_size_filter.min_order_qty)?,
        qty_step: Decimal::from_str(&item.lot_size_filter.qty_step)?,
        min_notional: Decimal::from_str(&item.lot_size_filter.min_notional_value)?,
    })
}

fn parse_kline_row(row: Vec<String>) -> Result<BoBar, BoxError> {
    if row.len() < 6 {
        return Err(std::io::Error::other("unexpected Bybit kline row shape").into());
    }

    let start_ms: i64 = row[0].parse()?;
    let start_time = DateTime::<Utc>::from_timestamp_millis(start_ms)
        .ok_or_else(|| std::io::Error::other("invalid Bybit kline timestamp"))?;

    Ok(BoBar {
        start_time,
        close_time: start_time + ChronoDuration::minutes(BAR_INTERVAL_MINUTES),
        open: Decimal::from_str(&row[1])?,
        high: Decimal::from_str(&row[2])?,
        low: Decimal::from_str(&row[3])?,
        close: Decimal::from_str(&row[4])?,
        volume: Decimal::from_str(&row[5])?,
    })
}

fn ensure_ret_code_ok(ret_code: i64, ret_msg: &str) -> Result<(), BoxError> {
    if ret_code == 0 {
        return Ok(());
    }

    Err(std::io::Error::other(format!(
        "Bybit request failed: retCode={ret_code}, retMsg={ret_msg}"
    ))
    .into())
}

async fn fetch_bybit_public_result<Response>(client: &Client, url: String) -> Result<Response, BoxError>
where
    Response: DeserializeOwned,
{
    let body = client.get(url).send().await?.error_for_status()?.text().await?;
    let envelope: BybitPublicResponseEnvelope = serde_json::from_str(&body)?;
    ensure_ret_code_ok(envelope.ret_code, &envelope.ret_msg)?;
    let result = envelope
        .result
        .ok_or_else(|| std::io::Error::other("Bybit returned empty result payload"))?;
    Ok(serde_json::from_value(result)?)
}

fn env_decimal(name: &str, default: Decimal) -> Decimal {
    std::env::var(name)
        .ok()
        .and_then(|value| Decimal::from_str(value.trim()).ok())
        .unwrap_or(default)
}

fn env_string(name: &str) -> Option<String> {
    std::env::var(name)
        .ok()
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty())
}

fn env_bool(name: &str, default: bool) -> bool {
    std::env::var(name)
        .ok()
        .map(|value| {
            matches!(
                value.trim().to_ascii_lowercase().as_str(),
                "1" | "true" | "yes" | "on"
            )
        })
        .unwrap_or(default)
}

fn env_u64(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|value| value.trim().parse::<u64>().ok())
        .unwrap_or(default)
}

fn env_i64(name: &str, default: i64) -> i64 {
    std::env::var(name)
        .ok()
        .and_then(|value| value.trim().parse::<i64>().ok())
        .unwrap_or(default)
}

fn env_usize(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|value| value.trim().parse::<usize>().ok())
        .unwrap_or(default)
}

fn required_env(name: &str) -> Result<String, BoxError> {
    std::env::var(name).map_err(|_| {
        std::io::Error::other(format!("missing required environment variable: {name}")).into()
    })
}

fn normalize_base_url(url: &str) -> &str {
    url.trim_end_matches('/')
}

fn bybit_execution_config_from_env(
    execution_mode: ExecutionMode,
    execution_base_url: &str,
) -> Result<BybitExecutionConfig, BoxError> {
    let api_key = required_env("BYBIT_API_KEY")?;
    let api_secret = required_env("BYBIT_API_SECRET")?;
    let mut config = match execution_mode {
        ExecutionMode::BybitTestnet => BybitExecutionConfig::testnet(api_key, api_secret),
        ExecutionMode::BybitDemo => BybitExecutionConfig::demo(api_key, api_secret),
        ExecutionMode::BybitLive => {
            return Err(std::io::Error::other(
                "bybit_live mode is reserved in this stage; use bybit_demo for real-order validation",
            )
            .into());
        }
        ExecutionMode::Mock => {
            return Err(std::io::Error::other("mock mode does not use Bybit execution config").into());
        }
    };
    let default_account_poll_interval_ms = 5_000;
    config.base_url = normalize_base_url(execution_base_url).to_owned();

    config.account_poll_interval_ms =
        env_u64("BYBIT_ACCOUNT_POLL_MS", default_account_poll_interval_ms);
    config.request_timeout_ms = env_u64("BYBIT_REQUEST_TIMEOUT_MS", config.request_timeout_ms);
    config.recv_window_ms = env_u64("BYBIT_RECV_WINDOW_MS", config.recv_window_ms);

    Ok(config)
}

#[derive(Debug, Deserialize)]
struct BybitKlineResult {
    list: Vec<Vec<String>>,
}

#[derive(Debug, Deserialize)]
struct BybitPublicResponseEnvelope {
    #[serde(rename = "retCode")]
    ret_code: i64,
    #[serde(rename = "retMsg")]
    ret_msg: String,
    result: Option<serde_json::Value>,
}

#[derive(Debug, Deserialize)]
struct BybitInstrumentInfoResult {
    list: Vec<BybitInstrumentInfoItem>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct BybitInstrumentInfoItem {
    price_filter: BybitPriceFilter,
    lot_size_filter: BybitLotSizeFilter,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct BybitPriceFilter {
    tick_size: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct BybitLotSizeFilter {
    min_order_qty: String,
    qty_step: String,
    min_notional_value: String,
}
