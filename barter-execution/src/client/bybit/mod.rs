use crate::{
    AccountEvent, AccountEventKind, InstrumentAccountSnapshot, UnindexedAccountEvent,
    UnindexedAccountSnapshot,
    balance::{AssetBalance, Balance},
    client::ExecutionClient,
    error::{ApiError, ConnectivityError, UnindexedClientError, UnindexedOrderError},
    order::{
        Order, OrderKey, OrderKind, TimeInForce,
        id::{ClientOrderId, OrderId, StrategyId},
        request::{OrderRequestCancel, OrderRequestOpen, UnindexedOrderResponseCancel},
        state::{Cancelled, InactiveOrderState, Open, OrderState},
    },
    trade::{AssetFees, Trade, TradeId},
};
use barter_instrument::{
    Side,
    asset::{QuoteAsset, name::AssetNameExchange},
    exchange::ExchangeId,
    instrument::name::InstrumentNameExchange,
};
use barter_integration::collection::snapshot::Snapshot;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use futures::stream::BoxStream;
use hmac::{Hmac, Mac};
use reqwest::{
    Client,
    header::{CONTENT_TYPE, HeaderMap, HeaderValue},
};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use sha2::Sha256;
use std::{
    collections::{BTreeSet, HashMap, HashSet},
    str::FromStr,
    sync::{Arc, Mutex},
    time::Duration,
};
use thiserror::Error;
use tokio::{sync::mpsc, time::MissedTickBehavior};
use tokio_stream::wrappers::UnboundedReceiverStream;
use tracing::warn;

type HmacSha256 = Hmac<Sha256>;

const DEFAULT_TESTNET_BASE_URL: &str = "https://api-testnet.bybit.com";
const DEFAULT_DEMO_BASE_URL: &str = "https://api-demo.bybit.com";
const DEFAULT_RECV_WINDOW_MS: u64 = 5_000;
const DEFAULT_ACCOUNT_POLL_INTERVAL_MS: u64 = 1_000;
const DEFAULT_REQUEST_TIMEOUT_MS: u64 = 7_500;
const BYBIT_LINEAR_CATEGORY: &str = "linear";
const BYBIT_ACCOUNT_TYPE_UNIFIED: &str = "UNIFIED";
const BYBIT_SETTLE_COIN_USDT: &str = "USDT";
const MAX_RESPONSE_BODY_LOG_CHARS: usize = 512;

#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Deserialize, Serialize)]
pub struct BybitExecutionConfig {
    pub api_key: String,
    pub api_secret: String,
    pub base_url: String,
    pub recv_window_ms: u64,
    pub account_poll_interval_ms: u64,
    pub request_timeout_ms: u64,
    pub account_type: String,
}

impl BybitExecutionConfig {
    pub fn testnet(api_key: impl Into<String>, api_secret: impl Into<String>) -> Self {
        Self {
            api_key: api_key.into(),
            api_secret: api_secret.into(),
            base_url: DEFAULT_TESTNET_BASE_URL.to_owned(),
            recv_window_ms: DEFAULT_RECV_WINDOW_MS,
            account_poll_interval_ms: DEFAULT_ACCOUNT_POLL_INTERVAL_MS,
            request_timeout_ms: DEFAULT_REQUEST_TIMEOUT_MS,
            account_type: BYBIT_ACCOUNT_TYPE_UNIFIED.to_owned(),
        }
    }

    pub fn demo(api_key: impl Into<String>, api_secret: impl Into<String>) -> Self {
        Self {
            api_key: api_key.into(),
            api_secret: api_secret.into(),
            base_url: DEFAULT_DEMO_BASE_URL.to_owned(),
            recv_window_ms: DEFAULT_RECV_WINDOW_MS,
            account_poll_interval_ms: DEFAULT_ACCOUNT_POLL_INTERVAL_MS,
            request_timeout_ms: DEFAULT_REQUEST_TIMEOUT_MS,
            account_type: BYBIT_ACCOUNT_TYPE_UNIFIED.to_owned(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct BybitExecution {
    http: Client,
    api_key: Arc<str>,
    api_secret: Arc<str>,
    base_url: Arc<str>,
    recv_window_ms: u64,
    account_type: Arc<str>,
    account_poll_interval: Duration,
    state: Arc<Mutex<BybitExecutionState>>,
}

#[derive(Debug, Default)]
struct BybitExecutionState {
    order_meta_by_id: HashMap<String, OrderMeta>,
    order_meta_by_link: HashMap<String, OrderMeta>,
    last_order_fingerprint_by_id: HashMap<String, OrderFingerprint>,
    last_order_fingerprint_by_link: HashMap<String, OrderFingerprint>,
    seen_trade_ids: HashSet<String>,
    last_balance_by_asset: HashMap<String, Balance>,
}

#[derive(Debug, Clone)]
struct OrderMeta {
    instrument: InstrumentNameExchange,
    strategy: StrategyId,
    cid: ClientOrderId,
}

#[derive(Debug, Clone, Eq, PartialEq)]
struct OrderFingerprint {
    status: String,
    updated_time_ms: i64,
    cum_exec_qty: Decimal,
    reject_reason: String,
}

#[derive(Debug, Clone)]
enum OrderLookup {
    OrderId {
        instrument: InstrumentNameExchange,
        order_id: String,
    },
    OrderLinkId {
        instrument: InstrumentNameExchange,
        order_link_id: String,
    },
}

#[derive(Debug, Error)]
enum BybitRestError {
    #[error("transport: {0}")]
    Transport(String),
    #[error("api retCode={ret_code} retMsg={ret_msg}")]
    Api { ret_code: i64, ret_msg: String },
    #[error("decode: {0}")]
    Decode(String),
}

impl BybitExecution {
    fn now_ms() -> i64 {
        Utc::now().timestamp_millis()
    }

    async fn signed_get<Response>(
        &self,
        path: &str,
        params: Vec<(&str, String)>,
    ) -> Result<Response, BybitRestError>
    where
        Response: DeserializeOwned,
    {
        let query = serde_urlencoded::to_string(&params)
            .map_err(|error| BybitRestError::Decode(error.to_string()))?;
        let url = if query.is_empty() {
            format!("{}{}", self.base_url, path)
        } else {
            format!("{}{}?{}", self.base_url, path, query)
        };

        let timestamp = Self::now_ms();
        let headers = self.auth_headers(timestamp, &query)?;

        let response = self
            .http
            .get(url)
            .headers(headers)
            .send()
            .await
            .map_err(|error| BybitRestError::Transport(error.to_string()))?;

        self.decode_response(response).await
    }

    async fn signed_post<Request, Response>(
        &self,
        path: &str,
        payload: &Request,
    ) -> Result<Response, BybitRestError>
    where
        Request: Serialize,
        Response: DeserializeOwned,
    {
        let body = serde_json::to_string(payload)
            .map_err(|error| BybitRestError::Decode(error.to_string()))?;
        let url = format!("{}{}", self.base_url, path);
        let timestamp = Self::now_ms();
        let mut headers = self.auth_headers(timestamp, &body)?;
        headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));

        let response = self
            .http
            .post(url)
            .headers(headers)
            .body(body)
            .send()
            .await
            .map_err(|error| BybitRestError::Transport(error.to_string()))?;

        self.decode_response(response).await
    }

    fn auth_headers(&self, timestamp_ms: i64, payload: &str) -> Result<HeaderMap, BybitRestError> {
        let signature_payload = format!(
            "{timestamp_ms}{}{recv_window}{payload}",
            self.api_key,
            recv_window = self.recv_window_ms
        );
        let mut mac = HmacSha256::new_from_slice(self.api_secret.as_bytes())
            .map_err(|error| BybitRestError::Decode(error.to_string()))?;
        mac.update(signature_payload.as_bytes());
        let signature = hex::encode(mac.finalize().into_bytes());

        let mut headers = HeaderMap::new();
        headers.insert(
            "X-BAPI-API-KEY",
            HeaderValue::from_str(&self.api_key)
                .map_err(|error| BybitRestError::Decode(error.to_string()))?,
        );
        headers.insert(
            "X-BAPI-TIMESTAMP",
            HeaderValue::from_str(&timestamp_ms.to_string())
                .map_err(|error| BybitRestError::Decode(error.to_string()))?,
        );
        headers.insert(
            "X-BAPI-SIGN",
            HeaderValue::from_str(&signature)
                .map_err(|error| BybitRestError::Decode(error.to_string()))?,
        );
        headers.insert(
            "X-BAPI-RECV-WINDOW",
            HeaderValue::from_str(&self.recv_window_ms.to_string())
                .map_err(|error| BybitRestError::Decode(error.to_string()))?,
        );
        Ok(headers)
    }

    async fn decode_response<Response>(
        &self,
        response: reqwest::Response,
    ) -> Result<Response, BybitRestError>
    where
        Response: DeserializeOwned,
    {
        let status = response.status();
        let body = response
            .text()
            .await
            .map_err(|error| BybitRestError::Transport(error.to_string()))?;

        if !status.is_success() {
            return Err(BybitRestError::Transport(format!(
                "http_status={status} body={body}"
            )));
        }

        let envelope = serde_json::from_str::<BybitResponseEnvelope>(&body).map_err(|error| {
            BybitRestError::Decode(format!(
                "failed to decode Bybit response envelope: {error}; body={}",
                summarize_body_for_log(&body)
            ))
        })?;

        if envelope.ret_code == 0 {
            let result = envelope
                .result
                .ok_or_else(|| BybitRestError::Decode("missing Bybit result payload".to_owned()))?;

            serde_json::from_value(result).map_err(|error| {
                BybitRestError::Decode(format!(
                    "failed to decode Bybit result payload: {error}; body={}",
                    summarize_body_for_log(&body)
                ))
            })
        } else {
            Err(BybitRestError::Api {
                ret_code: envelope.ret_code,
                ret_msg: envelope.ret_msg,
            })
        }
    }

    fn map_client_error(context: &'static str, error: BybitRestError) -> UnindexedClientError {
        match error {
            BybitRestError::Api {
                ret_code: 10006, ..
            } => UnindexedClientError::Api(ApiError::RateLimit),
            error => match context {
                "account_stream" => UnindexedClientError::AccountStream(error.to_string()),
                _ => UnindexedClientError::AccountSnapshot(error.to_string()),
            },
        }
    }

    fn map_order_error(
        instrument: &InstrumentNameExchange,
        error: BybitRestError,
    ) -> UnindexedOrderError {
        match error {
            BybitRestError::Transport(message) | BybitRestError::Decode(message) => {
                UnindexedOrderError::Connectivity(ConnectivityError::Socket(message))
            }
            BybitRestError::Api { ret_code, ret_msg } => UnindexedOrderError::Rejected(
                map_bybit_order_api_error(instrument.clone(), ret_code, &ret_msg),
            ),
        }
    }

    async fn fetch_wallet_balances(
        &self,
        assets: &[AssetNameExchange],
    ) -> Result<Vec<AssetBalance<AssetNameExchange>>, BybitRestError> {
        let params = vec![
            ("accountType", self.account_type.to_string()),
            (
                "coin",
                assets
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>()
                    .join(","),
            ),
        ];

        let response: BybitWalletBalanceResponse = self
            .signed_get("/v5/account/wallet-balance", params)
            .await?;

        let Some(account) = response.list.into_iter().next() else {
            return Ok(Vec::new());
        };

        let balances = account
            .coin
            .into_iter()
            .filter_map(|coin| {
                let total = Decimal::from_str(&coin.wallet_balance).ok()?;
                let free = coin
                    .available_to_withdraw
                    .as_deref()
                    .and_then(|value| Decimal::from_str(value).ok())
                    .unwrap_or(total);
                let time_exchange = coin
                    .updated_time
                    .as_deref()
                    .filter(|value| !value.is_empty())
                    .map(parse_ms)
                    .transpose()
                    .unwrap_or(None)
                    .unwrap_or_else(Utc::now);

                Some(AssetBalance {
                    asset: AssetNameExchange::new(coin.coin),
                    balance: Balance { total, free },
                    time_exchange,
                })
            })
            .collect();

        Ok(balances)
    }

    async fn fetch_position(
        &self,
        instrument: &InstrumentNameExchange,
    ) -> Result<Option<BybitPosition>, BybitRestError> {
        let params = vec![
            ("category", BYBIT_LINEAR_CATEGORY.to_owned()),
            ("symbol", instrument.to_string()),
        ];
        let response: BybitPositionListResponse =
            self.signed_get("/v5/position/list", params).await?;

        Ok(response
            .list
            .into_iter()
            .find(|position| position.symbol == instrument.to_string()))
    }

    async fn fetch_active_orders_for_instrument(
        &self,
        instrument: &InstrumentNameExchange,
    ) -> Result<Vec<BybitOrderEntry>, BybitRestError> {
        let params = vec![
            ("category", BYBIT_LINEAR_CATEGORY.to_owned()),
            ("symbol", instrument.to_string()),
            ("openOnly", "0".to_owned()),
            ("limit", "50".to_owned()),
        ];
        let response: BybitOrderListResponse =
            self.signed_get("/v5/order/realtime", params).await?;

        Ok(response
            .list
            .into_iter()
            .filter(|order| is_active_order_status(&order.order_status))
            .collect())
    }

    async fn fetch_order_by_lookup(
        &self,
        lookup: OrderLookup,
    ) -> Result<Option<BybitOrderEntry>, BybitRestError> {
        let params = match lookup {
            OrderLookup::OrderId {
                instrument,
                order_id,
            } => vec![
                ("category", BYBIT_LINEAR_CATEGORY.to_owned()),
                ("symbol", instrument.to_string()),
                ("orderId", order_id),
            ],
            OrderLookup::OrderLinkId {
                instrument,
                order_link_id,
            } => vec![
                ("category", BYBIT_LINEAR_CATEGORY.to_owned()),
                ("symbol", instrument.to_string()),
                ("orderLinkId", order_link_id),
            ],
        };

        let response: BybitOrderListResponse =
            self.signed_get("/v5/order/realtime", params).await?;
        Ok(response.list.into_iter().next())
    }

    async fn fetch_execution_updates(
        &self,
        instruments: &[InstrumentNameExchange],
        time_since: DateTime<Utc>,
    ) -> Result<Vec<Trade<QuoteAsset, InstrumentNameExchange>>, BybitRestError> {
        let start_time_ms = (time_since - ChronoDuration::seconds(2)).timestamp_millis();
        let mut trades = Vec::new();

        for instrument in instruments {
            let params = vec![
                ("category", BYBIT_LINEAR_CATEGORY.to_owned()),
                ("symbol", instrument.to_string()),
                ("startTime", start_time_ms.to_string()),
                ("limit", "100".to_owned()),
            ];

            let response: BybitExecutionListResponse =
                self.signed_get("/v5/execution/list", params).await?;
            let mut entries = response.list;
            entries.sort_by_key(|entry| entry.exec_time.parse::<i64>().unwrap_or_default());

            for entry in entries {
                let trade = self.trade_from_execution_entry(entry)?;
                if let Some(trade) = trade {
                    trades.push(trade);
                }
            }
        }

        Ok(trades)
    }

    async fn fetch_order_updates(
        &self,
    ) -> Result<
        Vec<AccountEvent<ExchangeId, AssetNameExchange, InstrumentNameExchange>>,
        BybitRestError,
    > {
        let lookups = {
            let state = self
                .state
                .lock()
                .expect("BybitExecution state mutex poisoned");
            let mut lookups = Vec::new();
            let mut seen_ids = HashSet::new();
            let mut seen_links = HashSet::new();

            for (order_id, meta) in &state.order_meta_by_id {
                if seen_ids.insert(order_id.clone()) {
                    lookups.push(OrderLookup::OrderId {
                        instrument: meta.instrument.clone(),
                        order_id: order_id.clone(),
                    });
                }
            }
            for (order_link_id, meta) in &state.order_meta_by_link {
                if seen_links.insert(order_link_id.clone()) {
                    lookups.push(OrderLookup::OrderLinkId {
                        instrument: meta.instrument.clone(),
                        order_link_id: order_link_id.clone(),
                    });
                }
            }

            lookups
        };

        let mut events = Vec::new();

        for lookup in lookups {
            let Some(order) = self.fetch_order_by_lookup(lookup).await? else {
                continue;
            };
            if let Some(event) = self.order_event_from_entry(order)? {
                events.push(event);
            }
        }

        Ok(events)
    }

    fn order_event_from_entry(
        &self,
        order: BybitOrderEntry,
    ) -> Result<
        Option<AccountEvent<ExchangeId, AssetNameExchange, InstrumentNameExchange>>,
        BybitRestError,
    > {
        let fingerprint = OrderFingerprint {
            status: order.order_status.clone(),
            updated_time_ms: order.updated_time.parse().unwrap_or_default(),
            cum_exec_qty: parse_decimal(&order.cum_exec_qty)?,
            reject_reason: order.reject_reason.clone().unwrap_or_default(),
        };

        let meta = {
            let mut state = self
                .state
                .lock()
                .expect("BybitExecution state mutex poisoned");

            if let Some(existing) = state.order_meta_by_link.get(&order.order_link_id).cloned() {
                state
                    .order_meta_by_id
                    .insert(order.order_id.clone(), existing.clone());
            }

            let meta = state
                .order_meta_by_id
                .get(&order.order_id)
                .cloned()
                .or_else(|| state.order_meta_by_link.get(&order.order_link_id).cloned());

            let Some(meta) = meta else {
                return Ok(None);
            };

            let already_seen = state
                .last_order_fingerprint_by_id
                .get(&order.order_id)
                .is_some_and(|seen| seen == &fingerprint)
                || state
                    .last_order_fingerprint_by_link
                    .get(&order.order_link_id)
                    .is_some_and(|seen| seen == &fingerprint);

            if already_seen {
                return Ok(None);
            }

            state
                .last_order_fingerprint_by_id
                .insert(order.order_id.clone(), fingerprint.clone());
            state
                .last_order_fingerprint_by_link
                .insert(order.order_link_id.clone(), fingerprint);

            meta
        };

        let order_snapshot = build_unindexed_order_snapshot(&order, meta)?;
        Ok(Some(AccountEvent::new(
            ExchangeId::BybitPerpetualsUsd,
            AccountEventKind::OrderSnapshot(Snapshot(order_snapshot)),
        )))
    }

    fn trade_from_execution_entry(
        &self,
        entry: BybitExecutionEntry,
    ) -> Result<Option<Trade<QuoteAsset, InstrumentNameExchange>>, BybitRestError> {
        let meta = {
            let mut state = self
                .state
                .lock()
                .expect("BybitExecution state mutex poisoned");
            if !state.seen_trade_ids.insert(entry.exec_id.clone()) {
                return Ok(None);
            }

            if let Some(existing) = state.order_meta_by_link.get(&entry.order_link_id).cloned() {
                state
                    .order_meta_by_id
                    .insert(entry.order_id.clone(), existing.clone());
            }

            state
                .order_meta_by_id
                .get(&entry.order_id)
                .cloned()
                .or_else(|| state.order_meta_by_link.get(&entry.order_link_id).cloned())
        };

        let Some(meta) = meta else {
            return Ok(None);
        };

        let price = parse_decimal(&entry.exec_price)?;
        let quantity = parse_decimal(&entry.exec_qty)?;
        let fees = parse_decimal(entry.exec_fee.as_deref().unwrap_or("0"))?;

        Ok(Some(Trade {
            id: TradeId::new(&entry.exec_id),
            order_id: OrderId::new(&entry.order_id),
            instrument: meta.instrument,
            strategy: meta.strategy,
            time_exchange: parse_ms(&entry.exec_time)?,
            side: parse_side(&entry.side)?,
            price,
            quantity,
            fees: AssetFees::quote_fees(fees),
        }))
    }

    async fn run_account_poller(
        self,
        assets: Vec<AssetNameExchange>,
        instruments: Vec<InstrumentNameExchange>,
        tx: mpsc::UnboundedSender<UnindexedAccountEvent>,
    ) {
        let mut interval = tokio::time::interval(self.account_poll_interval);
        interval.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let mut executions_since = Utc::now();

        loop {
            interval.tick().await;

            if tx.is_closed() {
                break;
            }

            match self.fetch_wallet_balances(&assets).await {
                Ok(balances) => {
                    for balance in balances {
                        let should_emit = {
                            let mut state = self
                                .state
                                .lock()
                                .expect("BybitExecution state mutex poisoned");
                            let key = balance.asset.to_string();
                            match state.last_balance_by_asset.get(&key) {
                                Some(previous) if previous == &balance.balance => false,
                                _ => {
                                    state.last_balance_by_asset.insert(key, balance.balance);
                                    true
                                }
                            }
                        };

                        if should_emit
                            && tx
                                .send(AccountEvent::new(
                                    ExchangeId::BybitPerpetualsUsd,
                                    AccountEventKind::BalanceSnapshot(Snapshot(balance)),
                                ))
                                .is_err()
                        {
                            return;
                        }
                    }
                }
                Err(error) => warn!(?error, "Bybit account poller failed to refresh balances"),
            }

            match self.fetch_order_updates().await {
                Ok(events) => {
                    for event in events {
                        if tx.send(event).is_err() {
                            return;
                        }
                    }
                }
                Err(error) => warn!(?error, "Bybit account poller failed to refresh order state"),
            }

            match self
                .fetch_execution_updates(&instruments, executions_since)
                .await
            {
                Ok(trades) => {
                    if let Some(last_trade_time) =
                        trades.iter().map(|trade| trade.time_exchange).max()
                    {
                        executions_since = last_trade_time;
                    }

                    for trade in trades {
                        if tx
                            .send(AccountEvent::new(
                                ExchangeId::BybitPerpetualsUsd,
                                AccountEventKind::Trade(trade),
                            ))
                            .is_err()
                        {
                            return;
                        }
                    }
                }
                Err(error) => warn!(?error, "Bybit account poller failed to refresh trades"),
            }
        }
    }

    async fn detect_live_state_conflict(
        &self,
        instruments: &[InstrumentNameExchange],
    ) -> Result<(), UnindexedClientError> {
        for instrument in instruments {
            let active_orders = self
                .fetch_active_orders_for_instrument(instrument)
                .await
                .map_err(|error| Self::map_client_error("account_snapshot", error))?;

            if !active_orders.is_empty() {
                return Err(UnindexedClientError::AccountSnapshot(format!(
                    "Bybit testnet adapter requires a flat account at startup, but found active orders on {instrument}"
                )));
            }

            let position = self
                .fetch_position(instrument)
                .await
                .map_err(|error| Self::map_client_error("account_snapshot", error))?;

            let Some(position) = position else {
                continue;
            };

            let size = Decimal::from_str(&position.size).unwrap_or(Decimal::ZERO);
            if !size.is_zero() && !position.side.trim().is_empty() && position.side != "None" {
                return Err(UnindexedClientError::AccountSnapshot(format!(
                    "Bybit testnet adapter requires a flat account at startup, but found {} {} on {instrument}",
                    position.side, position.size
                )));
            }
        }

        Ok(())
    }

    async fn should_reduce_only(
        &self,
        instrument: &InstrumentNameExchange,
        request_side: Side,
    ) -> Result<bool, BybitRestError> {
        let Some(position) = self.fetch_position(instrument).await? else {
            return Ok(false);
        };

        let size = Decimal::from_str(&position.size).unwrap_or(Decimal::ZERO);
        if size.is_zero() {
            return Ok(false);
        }

        let position_side = parse_side(&position.side)?;
        Ok(matches!(
            (position_side, request_side),
            (Side::Buy, Side::Sell) | (Side::Sell, Side::Buy)
        ))
    }
}

fn summarize_body_for_log(body: &str) -> String {
    let mut chars = body.chars();
    let truncated: String = chars.by_ref().take(MAX_RESPONSE_BODY_LOG_CHARS).collect();
    if chars.next().is_some() {
        format!("{truncated}...")
    } else {
        truncated
    }
}

impl ExecutionClient for BybitExecution {
    const EXCHANGE: ExchangeId = ExchangeId::BybitPerpetualsUsd;
    type Config = BybitExecutionConfig;
    type AccountStream = BoxStream<'static, UnindexedAccountEvent>;

    fn new(config: Self::Config) -> Self {
        let http = Client::builder()
            .timeout(Duration::from_millis(config.request_timeout_ms))
            .user_agent("barter-rs/bybit_execution")
            .build()
            .expect("failed to construct Bybit reqwest client");

        Self {
            http,
            api_key: Arc::from(config.api_key.into_boxed_str()),
            api_secret: Arc::from(config.api_secret.into_boxed_str()),
            base_url: Arc::from(config.base_url.into_boxed_str()),
            recv_window_ms: config.recv_window_ms,
            account_type: Arc::from(config.account_type.into_boxed_str()),
            account_poll_interval: Duration::from_millis(config.account_poll_interval_ms),
            state: Arc::new(Mutex::new(BybitExecutionState::default())),
        }
    }

    async fn account_snapshot(
        &self,
        assets: &[AssetNameExchange],
        instruments: &[InstrumentNameExchange],
    ) -> Result<UnindexedAccountSnapshot, UnindexedClientError> {
        self.detect_live_state_conflict(instruments).await?;
        let balances = self
            .fetch_wallet_balances(assets)
            .await
            .map_err(|error| Self::map_client_error("account_snapshot", error))?;

        Ok(UnindexedAccountSnapshot {
            exchange: ExchangeId::BybitPerpetualsUsd,
            balances,
            instruments: instruments
                .iter()
                .cloned()
                .map(|instrument| InstrumentAccountSnapshot {
                    instrument,
                    orders: Vec::new(),
                })
                .collect(),
        })
    }

    async fn account_stream(
        &self,
        assets: &[AssetNameExchange],
        instruments: &[InstrumentNameExchange],
    ) -> Result<Self::AccountStream, UnindexedClientError> {
        let (tx, rx) = mpsc::unbounded_channel();
        let client = self.clone();
        let assets = assets.to_vec();
        let instruments = instruments.to_vec();

        tokio::spawn(async move {
            client.run_account_poller(assets, instruments, tx).await;
        });

        Ok(futures::StreamExt::boxed(UnboundedReceiverStream::new(rx)))
    }

    async fn cancel_order(
        &self,
        request: OrderRequestCancel<ExchangeId, &InstrumentNameExchange>,
    ) -> Option<UnindexedOrderResponseCancel> {
        let key = OrderKey {
            exchange: request.key.exchange,
            instrument: request.key.instrument.clone(),
            strategy: request.key.strategy.clone(),
            cid: request.key.cid.clone(),
        };

        let payload = BybitCancelOrderRequest {
            category: BYBIT_LINEAR_CATEGORY,
            symbol: request.key.instrument.to_string(),
            order_id: request.state.id.as_ref().map(ToString::to_string),
            order_link_id: Some(request.key.cid.to_string()),
        };

        let result = self
            .signed_post::<_, BybitCancelOrderResult>("/v5/order/cancel", &payload)
            .await;

        Some(match result {
            Ok(response) => {
                let order_id = response
                    .order_id
                    .as_deref()
                    .unwrap_or_else(|| request.key.cid.0.as_str());
                UnindexedOrderResponseCancel {
                    key,
                    state: Ok(Cancelled {
                        id: OrderId::new(order_id),
                        time_exchange: Utc::now(),
                    }),
                }
            }
            Err(error) => UnindexedOrderResponseCancel {
                key,
                state: Err(Self::map_order_error(request.key.instrument, error)),
            },
        })
    }

    async fn open_order(
        &self,
        request: OrderRequestOpen<ExchangeId, &InstrumentNameExchange>,
    ) -> Option<Order<ExchangeId, InstrumentNameExchange, Result<Open, UnindexedOrderError>>> {
        let instrument = request.key.instrument.clone();
        let order_link_id = request.key.cid.to_string();
        let meta = OrderMeta {
            instrument: instrument.clone(),
            strategy: request.key.strategy.clone(),
            cid: request.key.cid.clone(),
        };

        {
            let mut state = self
                .state
                .lock()
                .expect("BybitExecution state mutex poisoned");
            state
                .order_meta_by_link
                .insert(order_link_id.clone(), meta.clone());
        }

        let reduce_only = match self
            .should_reduce_only(&instrument, request.state.side)
            .await
        {
            Ok(value) => value,
            Err(error) => {
                let state = Err(Self::map_order_error(&instrument, error));
                return Some(order_from_request(request, instrument, state));
            }
        };

        let payload = BybitCreateOrderRequest {
            category: BYBIT_LINEAR_CATEGORY,
            symbol: instrument.to_string(),
            side: bybit_side(request.state.side),
            order_type: bybit_order_type(request.state.kind),
            qty: request.state.quantity.to_string(),
            time_in_force: Some(bybit_time_in_force(request.state.time_in_force).to_owned()),
            order_link_id: Some(order_link_id.clone()),
            price: match request.state.kind {
                OrderKind::Market => None,
                OrderKind::Limit => Some(request.state.price.to_string()),
            },
            reduce_only: Some(reduce_only),
            position_idx: Some(0),
        };

        let result = self
            .signed_post::<_, BybitCreateOrderResult>("/v5/order/create", &payload)
            .await;

        let state = match result {
            Ok(response) => {
                let order_id = response.order_id.clone();
                let open = Open {
                    id: OrderId::new(&order_id),
                    time_exchange: Utc::now(),
                    filled_quantity: Decimal::ZERO,
                };

                let mut shared = self
                    .state
                    .lock()
                    .expect("BybitExecution state mutex poisoned");
                shared
                    .order_meta_by_link
                    .insert(order_link_id.clone(), meta.clone());
                shared.order_meta_by_id.insert(order_id, meta);
                Ok(open)
            }
            Err(error) => {
                let mut shared = self
                    .state
                    .lock()
                    .expect("BybitExecution state mutex poisoned");
                shared.order_meta_by_link.remove(&order_link_id);
                Err(Self::map_order_error(&instrument, error))
            }
        };

        Some(order_from_request(request, instrument, state))
    }

    async fn fetch_balances(
        &self,
        assets: &[AssetNameExchange],
    ) -> Result<Vec<AssetBalance<AssetNameExchange>>, UnindexedClientError> {
        self.fetch_wallet_balances(assets)
            .await
            .map_err(|error| Self::map_client_error("account_snapshot", error))
    }

    async fn fetch_open_orders(
        &self,
        instruments: &[InstrumentNameExchange],
    ) -> Result<Vec<Order<ExchangeId, InstrumentNameExchange, Open>>, UnindexedClientError> {
        let mut orders = Vec::new();

        for instrument in instruments {
            let api_orders = self
                .fetch_active_orders_for_instrument(instrument)
                .await
                .map_err(|error| Self::map_client_error("account_snapshot", error))?;

            for api_order in api_orders {
                let meta = {
                    let state = self
                        .state
                        .lock()
                        .expect("BybitExecution state mutex poisoned");
                    state
                        .order_meta_by_id
                        .get(&api_order.order_id)
                        .cloned()
                        .or_else(|| {
                            state
                                .order_meta_by_link
                                .get(&api_order.order_link_id)
                                .cloned()
                        })
                }
                .unwrap_or_else(|| OrderMeta {
                    instrument: instrument.clone(),
                    strategy: StrategyId::unknown(),
                    cid: if api_order.order_link_id.is_empty() {
                        ClientOrderId::new(api_order.order_id.clone())
                    } else {
                        ClientOrderId::new(api_order.order_link_id.clone())
                    },
                });

                orders.push(Order {
                    key: OrderKey {
                        exchange: ExchangeId::BybitPerpetualsUsd,
                        instrument: meta.instrument.clone(),
                        strategy: meta.strategy,
                        cid: meta.cid,
                    },
                    side: parse_side(&api_order.side).map_err(|error| {
                        UnindexedClientError::AccountSnapshot(error.to_string())
                    })?,
                    price: parse_decimal(&api_order.price).map_err(|error| {
                        UnindexedClientError::AccountSnapshot(error.to_string())
                    })?,
                    quantity: parse_decimal(&api_order.qty).map_err(|error| {
                        UnindexedClientError::AccountSnapshot(error.to_string())
                    })?,
                    kind: parse_order_kind(&api_order.order_type).map_err(|error| {
                        UnindexedClientError::AccountSnapshot(error.to_string())
                    })?,
                    time_in_force: parse_time_in_force(api_order.time_in_force.as_deref())
                        .map_err(|error| {
                            UnindexedClientError::AccountSnapshot(error.to_string())
                        })?,
                    state: Open {
                        id: OrderId::new(&api_order.order_id),
                        time_exchange: parse_ms(&api_order.updated_time).map_err(|error| {
                            UnindexedClientError::AccountSnapshot(error.to_string())
                        })?,
                        filled_quantity: parse_decimal(&api_order.cum_exec_qty).map_err(
                            |error| UnindexedClientError::AccountSnapshot(error.to_string()),
                        )?,
                    },
                });
            }
        }

        Ok(orders)
    }

    async fn fetch_trades(
        &self,
        time_since: DateTime<Utc>,
    ) -> Result<Vec<Trade<QuoteAsset, InstrumentNameExchange>>, UnindexedClientError> {
        let instruments = {
            let state = self
                .state
                .lock()
                .expect("BybitExecution state mutex poisoned");
            state
                .order_meta_by_id
                .values()
                .chain(state.order_meta_by_link.values())
                .map(|meta| meta.instrument.clone())
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect::<Vec<_>>()
        };

        self.fetch_execution_updates(&instruments, time_since)
            .await
            .map_err(|error| Self::map_client_error("account_snapshot", error))
    }
}

fn order_from_request(
    request: OrderRequestOpen<ExchangeId, &InstrumentNameExchange>,
    instrument: InstrumentNameExchange,
    state: Result<Open, UnindexedOrderError>,
) -> Order<ExchangeId, InstrumentNameExchange, Result<Open, UnindexedOrderError>> {
    Order {
        key: OrderKey {
            exchange: request.key.exchange,
            instrument,
            strategy: request.key.strategy,
            cid: request.key.cid,
        },
        side: request.state.side,
        price: request.state.price,
        quantity: request.state.quantity,
        kind: request.state.kind,
        time_in_force: request.state.time_in_force,
        state,
    }
}

fn build_unindexed_order_snapshot(
    order: &BybitOrderEntry,
    meta: OrderMeta,
) -> Result<
    Order<
        ExchangeId,
        InstrumentNameExchange,
        OrderState<AssetNameExchange, InstrumentNameExchange>,
    >,
    BybitRestError,
> {
    let quantity = parse_decimal(&order.qty)?;
    let filled_quantity = parse_decimal(&order.cum_exec_qty)?;
    let time_exchange = parse_ms(&order.updated_time)?;
    let order_id = OrderId::new(&order.order_id);

    let state = match order.order_status.as_str() {
        "Filled" => OrderState::fully_filled(),
        "Cancelled" | "PartiallyFilledCanceled" | "Deactivated" => {
            OrderState::inactive(Cancelled::new(order_id.clone(), time_exchange))
        }
        "Rejected" => OrderState::inactive(InactiveOrderState::OpenFailed(
            UnindexedOrderError::Rejected(ApiError::OrderRejected(
                order
                    .reject_reason
                    .clone()
                    .filter(|value| !value.is_empty())
                    .unwrap_or_else(|| "Bybit order rejected".to_owned()),
            )),
        )),
        "New" | "PartiallyFilled" | "Created" | "Untriggered" => OrderState::active(Open {
            id: order_id.clone(),
            time_exchange,
            filled_quantity,
        }),
        "Expired" => OrderState::expired(),
        other => {
            return Err(BybitRestError::Decode(format!(
                "unsupported Bybit order status: {other}"
            )));
        }
    };

    Ok(Order {
        key: OrderKey {
            exchange: ExchangeId::BybitPerpetualsUsd,
            instrument: meta.instrument,
            strategy: meta.strategy,
            cid: meta.cid,
        },
        side: parse_side(&order.side)?,
        price: parse_decimal(&order.price)?,
        quantity,
        kind: parse_order_kind(&order.order_type)?,
        time_in_force: parse_time_in_force(order.time_in_force.as_deref())?,
        state,
    })
}

fn parse_decimal(value: &str) -> Result<Decimal, BybitRestError> {
    Decimal::from_str(value)
        .map_err(|error| BybitRestError::Decode(format!("invalid decimal '{value}': {error}")))
}

fn parse_ms(value: &str) -> Result<DateTime<Utc>, BybitRestError> {
    let millis = value
        .parse::<i64>()
        .map_err(|error| BybitRestError::Decode(format!("invalid timestamp '{value}': {error}")))?;
    DateTime::<Utc>::from_timestamp_millis(millis)
        .ok_or_else(|| BybitRestError::Decode(format!("invalid timestamp millis '{value}'")))
}

fn parse_side(value: &str) -> Result<Side, BybitRestError> {
    match value {
        "Buy" => Ok(Side::Buy),
        "Sell" => Ok(Side::Sell),
        other => Err(BybitRestError::Decode(format!(
            "unsupported Bybit side: {other}"
        ))),
    }
}

fn parse_order_kind(value: &str) -> Result<OrderKind, BybitRestError> {
    match value {
        "Market" => Ok(OrderKind::Market),
        "Limit" => Ok(OrderKind::Limit),
        other => Err(BybitRestError::Decode(format!(
            "unsupported Bybit order type: {other}"
        ))),
    }
}

fn parse_time_in_force(value: Option<&str>) -> Result<TimeInForce, BybitRestError> {
    match value.unwrap_or("IOC") {
        "IOC" => Ok(TimeInForce::ImmediateOrCancel),
        "FOK" => Ok(TimeInForce::FillOrKill),
        "GTC" => Ok(TimeInForce::GoodUntilCancelled { post_only: false }),
        "PostOnly" => Ok(TimeInForce::GoodUntilCancelled { post_only: true }),
        other => Err(BybitRestError::Decode(format!(
            "unsupported Bybit timeInForce: {other}"
        ))),
    }
}

fn is_active_order_status(status: &str) -> bool {
    matches!(
        status,
        "Created" | "New" | "PartiallyFilled" | "Untriggered"
    )
}

fn bybit_side(value: Side) -> &'static str {
    match value {
        Side::Buy => "Buy",
        Side::Sell => "Sell",
    }
}

fn bybit_order_type(value: OrderKind) -> &'static str {
    match value {
        OrderKind::Market => "Market",
        OrderKind::Limit => "Limit",
    }
}

fn bybit_time_in_force(value: TimeInForce) -> &'static str {
    match value {
        TimeInForce::ImmediateOrCancel => "IOC",
        TimeInForce::FillOrKill => "FOK",
        TimeInForce::GoodUntilCancelled { post_only: true } => "PostOnly",
        TimeInForce::GoodUntilCancelled { post_only: false } => "GTC",
        TimeInForce::GoodUntilEndOfDay => "GTC",
    }
}

fn map_bybit_order_api_error(
    instrument: InstrumentNameExchange,
    ret_code: i64,
    ret_msg: &str,
) -> ApiError<AssetNameExchange, InstrumentNameExchange> {
    match ret_code {
        10006 => ApiError::RateLimit,
        10001 | 110001 => ApiError::InstrumentInvalid(instrument, ret_msg.to_owned()),
        110004 | 110007 | 110012 | 110044 => ApiError::BalanceInsufficient(
            AssetNameExchange::new(BYBIT_SETTLE_COIN_USDT),
            ret_msg.to_owned(),
        ),
        110008 => ApiError::OrderAlreadyCancelled,
        110010 => ApiError::OrderAlreadyFullyFilled,
        _ => ApiError::OrderRejected(format!("retCode={ret_code}, retMsg={ret_msg}")),
    }
}

#[derive(Debug, Deserialize)]
struct BybitResponseEnvelope {
    #[serde(rename = "retCode")]
    ret_code: i64,
    #[serde(rename = "retMsg")]
    ret_msg: String,
    result: Option<serde_json::Value>,
}

#[derive(Debug, Deserialize)]
struct BybitWalletBalanceResponse {
    list: Vec<BybitWalletBalanceAccount>,
}

#[derive(Debug, Deserialize)]
struct BybitWalletBalanceAccount {
    coin: Vec<BybitWalletBalanceCoin>,
}

#[derive(Debug, Deserialize)]
struct BybitWalletBalanceCoin {
    coin: String,
    #[serde(rename = "walletBalance")]
    wallet_balance: String,
    #[serde(rename = "availableToWithdraw")]
    available_to_withdraw: Option<String>,
    #[serde(rename = "updatedTime", default)]
    updated_time: Option<String>,
}

#[derive(Debug, Deserialize)]
struct BybitPositionListResponse {
    list: Vec<BybitPosition>,
}

#[derive(Debug, Deserialize)]
struct BybitPosition {
    symbol: String,
    side: String,
    size: String,
}

#[derive(Debug, Deserialize)]
struct BybitOrderListResponse {
    list: Vec<BybitOrderEntry>,
}

#[derive(Debug, Deserialize)]
struct BybitOrderEntry {
    #[serde(rename = "orderId")]
    order_id: String,
    #[serde(rename = "orderLinkId", default)]
    order_link_id: String,
    #[serde(rename = "symbol")]
    _symbol: String,
    side: String,
    price: String,
    qty: String,
    #[serde(rename = "orderType")]
    order_type: String,
    #[serde(rename = "timeInForce")]
    time_in_force: Option<String>,
    #[serde(rename = "orderStatus")]
    order_status: String,
    #[serde(rename = "updatedTime")]
    updated_time: String,
    #[serde(rename = "cumExecQty", default)]
    cum_exec_qty: String,
    #[serde(rename = "rejectReason")]
    reject_reason: Option<String>,
}

#[derive(Debug, Serialize)]
struct BybitCreateOrderRequest<'a> {
    category: &'a str,
    symbol: String,
    side: &'a str,
    #[serde(rename = "orderType")]
    order_type: &'a str,
    qty: String,
    #[serde(rename = "timeInForce", skip_serializing_if = "Option::is_none")]
    time_in_force: Option<String>,
    #[serde(rename = "orderLinkId", skip_serializing_if = "Option::is_none")]
    order_link_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    price: Option<String>,
    #[serde(rename = "reduceOnly", skip_serializing_if = "Option::is_none")]
    reduce_only: Option<bool>,
    #[serde(rename = "positionIdx", skip_serializing_if = "Option::is_none")]
    position_idx: Option<u8>,
}

#[derive(Debug, Deserialize)]
struct BybitCreateOrderResult {
    #[serde(rename = "orderId")]
    order_id: String,
}

#[derive(Debug, Serialize)]
struct BybitCancelOrderRequest<'a> {
    category: &'a str,
    symbol: String,
    #[serde(rename = "orderId", skip_serializing_if = "Option::is_none")]
    order_id: Option<String>,
    #[serde(rename = "orderLinkId", skip_serializing_if = "Option::is_none")]
    order_link_id: Option<String>,
}

#[derive(Debug, Deserialize)]
struct BybitCancelOrderResult {
    #[serde(rename = "orderId")]
    order_id: Option<String>,
}

#[derive(Debug, Deserialize)]
struct BybitExecutionListResponse {
    list: Vec<BybitExecutionEntry>,
}

#[derive(Debug, Deserialize)]
struct BybitExecutionEntry {
    #[serde(rename = "execId")]
    exec_id: String,
    #[serde(rename = "orderId")]
    order_id: String,
    #[serde(rename = "orderLinkId", default)]
    order_link_id: String,
    side: String,
    #[serde(rename = "execPrice")]
    exec_price: String,
    #[serde(rename = "execQty")]
    exec_qty: String,
    #[serde(rename = "execFee")]
    exec_fee: Option<String>,
    #[serde(rename = "execTime")]
    exec_time: String,
}
