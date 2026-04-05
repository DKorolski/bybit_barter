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
    collections::{HashMap, VecDeque},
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
const MOCK_FEE_FRACTION: Decimal = dec!(0.0004);
const RISK_FREE_RETURN: Decimal = dec!(0.05);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ExecutionMode {
    Mock,
    BybitTestnet,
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
            other => Err(std::io::Error::other(format!(
                "unsupported ETH_BO_EXECUTION_MODE='{other}', expected mock|bybit_testnet"
            ))
            .into()),
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Mock => "mock",
            Self::BybitTestnet => "bybit_testnet",
        }
    }
}

#[derive(Debug, Clone)]
struct ExampleConfig {
    execution_mode: ExecutionMode,
    enable_trading_on_startup: bool,
    initial_usdt: Decimal,
    order_notional_usdt: Decimal,
    poll_interval: Duration,
    bootstrap_limit: usize,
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
        let bootstrap_limit = env_usize("ETH_BO_PAPER_BOOTSTRAP_BARS", DEFAULT_BOOTSTRAP_LIMIT)
            .max(min_bootstrap_bars());

        Ok(Self {
            execution_mode,
            enable_trading_on_startup: env_bool(
                "ETH_BO_ENABLE_TRADING",
                matches!(execution_mode, ExecutionMode::Mock),
            ),
            initial_usdt: env_decimal("ETH_BO_PAPER_INITIAL_USDT", DEFAULT_INITIAL_USDT),
            order_notional_usdt: env_decimal("ETH_BO_PAPER_NOTIONAL_USDT", DEFAULT_NOTIONAL_USDT),
            poll_interval: Duration::from_secs(env_u64(
                "ETH_BO_PAPER_POLL_SECS",
                DEFAULT_POLL_SECS,
            )),
            bootstrap_limit,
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
}

impl BybitBoInstrumentData {
    fn new(bootstrap: BootstrapData, journal: TradeJournal) -> Self {
        let mut state = Self {
            closed_bars: VecDeque::with_capacity(bootstrap.history_capacity),
            active_session: None,
            last_completed_session_start: initial_last_completed_session(bootstrap.startup_time),
            pending_action: None,
            last_price: None,
            history_capacity: bootstrap.history_capacity,
            journal,
        };

        for bar in bootstrap.closed_bars {
            state.last_price = Some(bar.close);
            state.record_closed_bar(bar);
        }

        state.recover_session_state_from_history(bootstrap.startup_time);
        state
    }

    fn process_candle(&mut self, event_time: DateTime<Utc>, candle: Candle) {
        let Some(bar) = bar_from_candle(candle) else {
            return;
        };

        self.last_price = Some(bar.close);
        self.maybe_arm_session(&bar);
        self.maybe_process_session_bar(&bar, event_time >= bar.close_time);

        if event_time >= bar.close_time {
            self.record_closed_bar(bar);
        }
    }

    fn maybe_arm_session(&mut self, bar: &BoBar) {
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
        });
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
                        self.complete_active_session();
                    }
                    Some(SessionPhase::ExitPending { side }) => {
                        warn!(
                            cid = %order.key.cid,
                            side = %side,
                            error = %error_summary,
                            "Exit order open failed, keeping position open for manual recovery"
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
        let opens = state
            .instruments
            .instruments(&InstrumentFilter::None)
            .filter_map(|instrument_state| {
                if !instrument_state.orders.0.is_empty() {
                    return None;
                }

                let pending = instrument_state.data.pending_action?;
                match pending {
                    PendingAction::EnterLong { price } => {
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
    let journal = TradeJournal::new(example.execution_mode)?;
    let client = Client::builder()
        .user_agent("barter-rs/bybit_ethusdt_paper_trade")
        .build()?;

    let bootstrap = fetch_bootstrap(&client, example.bootstrap_limit).await?;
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
        ExecutionMode::BybitTestnet => {
            vec![ExecutionConfig::Bybit(
                bybit_testnet_execution_config_from_env()?,
            )]
        }
    };

    let (market_tx, market_rx) = mpsc::unbounded_channel();
    let market_stream = UnboundedReceiverStream::new(market_rx);
    let poller_client = client.clone();
    let poller_handle = tokio::spawn(async move {
        if let Err(error) = run_bybit_kline_poller(
            poller_client,
            instrument_index,
            market_tx,
            example.poll_interval,
            bootstrap_seed,
        )
        .await
        {
            warn!(?error, "Bybit public poller stopped");
        }
    });

    let args = SystemArgs::new(
        &instruments,
        executions,
        LiveClock,
        BybitEthBoPaperStrategy {
            strategy_id: STRATEGY_ID.clone(),
            config: strategy_config,
        },
        DefaultRiskManager::default(),
        market_stream,
        DefaultGlobalData::default(),
        {
            let bootstrap = bootstrap.clone();
            let journal = journal.clone();
            move |_| BybitBoInstrumentData::new(bootstrap.clone(), journal.clone())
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

    info!(
        symbol = SYMBOL,
        execution_mode = example.execution_mode.as_str(),
        trading_enabled = example.enable_trading_on_startup,
        initial_usdt = %example.initial_usdt,
        order_notional_usdt = %example.order_notional_usdt,
        poll_interval_secs = example.poll_interval.as_secs(),
        bootstrap_bars = example.bootstrap_limit,
        journal_path = %journal.path().display(),
        "ETHUSDT BO system is running. Press Ctrl+C to stop."
    );

    signal::ctrl_c().await?;
    info!("Ctrl+C received, shutting down paper-trade system");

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
) -> Result<(), BoxError> {
    loop {
        let bars = match fetch_recent_bars(&client, 3).await {
            Ok(bars) => bars,
            Err(error) => {
                warn!(?error, "Bybit public poll iteration failed");
                tokio::time::sleep(poll_interval).await;
                continue;
            }
        };
        let observed_at = Utc::now();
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
            ExecutionMode::BybitTestnet => InstrumentKind::Perpetual(PerpetualContract {
                contract_size: Decimal::ONE,
                settlement_asset: AssetNameExchange::new("USDT"),
            }),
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

async fn fetch_bootstrap(client: &Client, limit: usize) -> Result<BootstrapData, BoxError> {
    let startup_time = Utc::now();
    let rules = fetch_trading_rules(client).await?;
    let history_capacity = limit.max(min_bootstrap_bars());
    let bars = fetch_recent_bars(client, history_capacity).await?;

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

async fn fetch_recent_bars(client: &Client, limit: usize) -> Result<Vec<BoBar>, BoxError> {
    let url = format!(
        "https://api.bybit.com/v5/market/kline?category=linear&symbol={SYMBOL}&interval=15&limit={limit}"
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

async fn fetch_trading_rules(client: &Client) -> Result<TradingRules, BoxError> {
    let url =
        format!("https://api.bybit.com/v5/market/instruments-info?category=linear&symbol={SYMBOL}");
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

fn bybit_testnet_execution_config_from_env() -> Result<BybitExecutionConfig, BoxError> {
    let api_key = required_env("BYBIT_API_KEY")?;
    let api_secret = required_env("BYBIT_API_SECRET")?;
    let mut config = BybitExecutionConfig::testnet(api_key, api_secret);
    let default_account_poll_interval_ms = 5_000;

    if let Ok(value) = std::env::var("BYBIT_BASE_URL") {
        let trimmed = value.trim();
        if !trimmed.is_empty() {
            config.base_url = trimmed.to_owned();
        }
    }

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
