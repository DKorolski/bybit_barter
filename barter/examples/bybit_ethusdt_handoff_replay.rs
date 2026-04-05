use chrono::{DateTime, FixedOffset, NaiveDate, SecondsFormat, Utc};
use csv::{ReaderBuilder, WriterBuilder};
use serde::{Deserialize, Deserializer, Serialize};
use std::{
    collections::BTreeMap,
    error::Error,
    fs,
    io::{BufWriter, Write},
    path::{Path, PathBuf},
    process::{Command, Stdio},
};

type BoxError = Box<dyn Error + Send + Sync>;

const CONFIG_ID: &str = "ethusdt_bo__start15__len06__lb24__k0.10";
const SYMBOL: &str = "ETHUSDT";
const INITIAL_CASH: f64 = 100_000.0;
const ONE_WAY_COST_BPS: f64 = 4.0;
const SPLITS: [&str; 3] = ["golden", "train", "test"];

#[derive(Debug, Clone)]
struct Args {
    bundle_dir: PathBuf,
    split: String,
}

#[derive(Debug, Clone, Deserialize)]
struct PreparedRow {
    start_time: DateTime<Utc>,
    bar_close_utc: DateTime<Utc>,
    session_start_utc: DateTime<Utc>,
    is_session_bar: bool,
    valid_session_setup: bool,
    high: f64,
    low: f64,
    close: f64,
    funding_rate_event: f64,
    open_level: f64,
    buy_stop: f64,
    sell_stop: f64,
}

#[derive(Debug, Clone, Deserialize)]
struct NativePreparedRow {
    #[serde(deserialize_with = "deserialize_ts")]
    start_time: DateTime<Utc>,
    #[serde(deserialize_with = "deserialize_ts")]
    bar_close_utc: DateTime<Utc>,
    #[serde(deserialize_with = "deserialize_ts")]
    session_start_utc: DateTime<Utc>,
    #[serde(deserialize_with = "deserialize_bool")]
    is_session_bar: bool,
    #[serde(deserialize_with = "deserialize_bool")]
    valid_session_setup: bool,
    high: f64,
    low: f64,
    close: f64,
    funding_rate_event: f64,
    open_level: f64,
    buy_stop: f64,
    sell_stop: f64,
}

#[derive(Debug, Clone, Deserialize)]
struct ActionRecord {
    bar_ts: String,
    session_start_utc: String,
    action: String,
    side: String,
    reason: String,
    state_before: String,
    state_after: String,
    ref_price: f64,
}

#[derive(Debug, Clone, Deserialize)]
struct TradeRecord {
    trade_id: u64,
    session_start_utc: String,
    side: String,
    entry_ts: String,
    entry_price: f64,
    exit_ts: String,
    exit_price: f64,
    exit_reason: String,
    gross_pnl_pct: f64,
    funding_pnl_pct: f64,
    net_pnl_pct: f64,
    pnl_cash: f64,
    funding_rate_sum: f64,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
struct SummaryRecord {
    config_id: String,
    symbol: String,
    initial_cash: f64,
    final_value: f64,
    total_return_pct: f64,
    annualized_sharpe: f64,
    max_drawdown_pct: f64,
    longest_drawdown_days: u64,
    trade_count: u64,
    ambiguous_sessions: u64,
    no_trade_sessions: u64,
    invalid_setup_sessions: u64,
    active_days: u64,
    split: String,
    source_prepared_csv: String,
}

#[derive(Debug, Clone)]
struct ReplayResult {
    actions: Vec<ActionRecord>,
    trades: Vec<TradeRecord>,
    summary: SummaryRecord,
}

#[derive(Debug, Clone)]
struct ComparisonReport {
    split: String,
    semantic_match: bool,
    text_match: bool,
}

fn main() -> Result<(), BoxError> {
    let args = parse_args()?;
    let splits = if args.split == "all" {
        SPLITS.to_vec()
    } else {
        vec![args.split.as_str()]
    };

    for split in splits {
        let prepared_path = args.bundle_dir.join(format!("prepared_{split}.csv"));
        let rows = load_prepared_split(&prepared_path)?;
        let result = run_replay(&rows, split, prepared_path.file_name().unwrap().to_string_lossy().as_ref());

        let actual_actions = args.bundle_dir.join(format!("actual_actions_{split}.csv"));
        let actual_trades = args.bundle_dir.join(format!("actual_trades_{split}.csv"));
        let actual_summary = args.bundle_dir.join(format!("actual_summary_{split}.json"));

        write_actions_csv(&actual_actions, &result.actions)?;
        write_trades_csv(&actual_trades, &result.trades)?;
        if let Ok(summary_json) = summary_json_from_trades_csv_via_pandas(&actual_trades, &prepared_path, &result.summary) {
            fs::write(&actual_summary, summary_json)?;
        } else {
            write_summary_json(&actual_summary, &result.summary)?;
        }

        let report = compare_with_expected(&args.bundle_dir, split, &result, &actual_actions, &actual_trades, &actual_summary)?;
        println!(
            "split={}: semantic_match={} text_match={}",
            report.split, report.semantic_match, report.text_match
        );
    }

    Ok(())
}

fn parse_args() -> Result<Args, BoxError> {
    let mut bundle_dir = default_bundle_dir();
    let mut split = String::from("all");

    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--bundle-dir" => {
                let value = args
                    .next()
                    .ok_or_else(|| std::io::Error::other("missing value for --bundle-dir"))?;
                bundle_dir = PathBuf::from(value);
            }
            "--split" => {
                split = args
                    .next()
                    .ok_or_else(|| std::io::Error::other("missing value for --split"))?;
            }
            "--help" | "-h" => {
                print_usage();
                std::process::exit(0);
            }
            other => {
                return Err(std::io::Error::other(format!("unknown argument: {other}")).into());
            }
        }
    }

    if split != "all" && !SPLITS.contains(&split.as_str()) {
        return Err(std::io::Error::other(format!(
            "invalid split: {split}. expected one of: golden, train, test, all"
        ))
        .into());
    }

    Ok(Args { bundle_dir, split })
}

fn print_usage() {
    println!(
        "Usage: cargo run --example bybit_ethusdt_handoff_replay -- [--bundle-dir PATH] [--split golden|train|test|all]"
    );
}

fn default_bundle_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../bybit_pre_rust_handoff/replay_data/ethusdt_2021_2026")
}

fn load_prepared_split(path: &Path) -> Result<Vec<PreparedRow>, BoxError> {
    if let Ok(rows) = load_prepared_split_via_pandas(path) {
        return Ok(rows);
    }

    load_prepared_split_native(path)
}

fn load_prepared_split_native(path: &Path) -> Result<Vec<PreparedRow>, BoxError> {
    let mut reader = ReaderBuilder::new().from_path(path)?;
    let mut rows = Vec::new();

    for row in reader.deserialize() {
        let row: NativePreparedRow = row?;
        rows.push(PreparedRow {
            start_time: row.start_time,
            bar_close_utc: row.bar_close_utc,
            session_start_utc: row.session_start_utc,
            is_session_bar: row.is_session_bar,
            valid_session_setup: row.valid_session_setup,
            high: row.high,
            low: row.low,
            close: row.close,
            funding_rate_event: row.funding_rate_event,
            open_level: row.open_level,
            buy_stop: row.buy_stop,
            sell_stop: row.sell_stop,
        });
    }

    rows.sort_by_key(|row: &PreparedRow| row.start_time);
    Ok(rows)
}

fn summary_json_from_trades_csv_via_pandas(
    trades_csv_path: &Path,
    prepared_path: &Path,
    base_summary: &SummaryRecord,
) -> Result<String, BoxError> {
    const SCRIPT: &str = r#"
import json
import sys

import numpy as np
import pandas as pd

trades = pd.read_csv(sys.argv[1])
prepared = pd.read_csv(sys.argv[2])
summary = json.loads(sys.argv[3])

trades["exit_ts"] = pd.to_datetime(trades["exit_ts"], utc=True)
start = pd.to_datetime(prepared["start_time"], utc=True).min().normalize()
end = pd.to_datetime(prepared["start_time"], utc=True).max().normalize()
all_days = pd.date_range(start, end, freq="D", tz="UTC")

daily = trades.groupby(trades["exit_ts"].dt.normalize())["pnl_cash"].sum().reindex(all_days, fill_value=0.0)
initial_cash = float(summary["initial_cash"])
prior_equity = (initial_cash + daily.cumsum()).shift(1).fillna(initial_cash)
daily_returns = (daily / prior_equity.replace(0, np.nan)).fillna(0.0)
equity = initial_cash * (1.0 + daily_returns).cumprod()

clean = pd.Series(daily_returns, dtype=float).fillna(0.0)
std = float(clean.std(ddof=0))
summary["annualized_sharpe"] = 0.0 if std == 0.0 else float(clean.mean()) / std * (365.0 ** 0.5)
summary["max_drawdown_pct"] = float(abs((equity / equity.cummax() - 1.0).min()) * 100.0) if not equity.empty else 0.0

longest = 0
current = 0
for value in (equity < equity.cummax()):
    if bool(value):
        current += 1
        longest = max(longest, current)
    else:
        current = 0

if equity.empty:
    summary["final_value"] = initial_cash
    summary["total_return_pct"] = 0.0
else:
    summary["final_value"] = float(equity.iloc[-1])
    summary["total_return_pct"] = float((equity.iloc[-1] / initial_cash - 1.0) * 100.0)

summary["longest_drawdown_days"] = int(longest)
summary["active_days"] = int((daily_returns != 0).sum())

sys.stdout.write(json.dumps(summary, indent=2))
"#;

    let output = Command::new("python3")
        .args([
            "-c",
            SCRIPT,
            &trades_csv_path.to_string_lossy(),
            &prepared_path.to_string_lossy(),
            &serde_json::to_string(base_summary)?,
        ])
        .output()?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(std::io::Error::other(format!(
            "summary json pandas replay failed: {}",
            stderr.trim()
        ))
        .into());
    }

    Ok(String::from_utf8(output.stdout)?)
}

fn load_prepared_split_via_pandas(path: &Path) -> Result<Vec<PreparedRow>, BoxError> {
    const SCRIPT: &str = r#"
import json
import sys

import pandas as pd

frame = pd.read_csv(sys.argv[1])
for col in ["start_time", "bar_close_utc", "session_start_utc"]:
    frame[col] = pd.to_datetime(frame[col], utc=True)

for row in frame.itertuples(index=False):
    payload = {
        "start_time": row.start_time.isoformat(),
        "bar_close_utc": row.bar_close_utc.isoformat(),
        "session_start_utc": row.session_start_utc.isoformat(),
        "is_session_bar": bool(row.is_session_bar),
        "valid_session_setup": bool(row.valid_session_setup),
        "high": float(row.high),
        "low": float(row.low),
        "close": float(row.close),
        "funding_rate_event": float(row.funding_rate_event),
        "open_level": float(row.open_level),
        "buy_stop": float(row.buy_stop),
        "sell_stop": float(row.sell_stop),
    }
    print(json.dumps(payload, separators=(",", ":")))
"#;

    let output = Command::new("python3")
        .args(["-c", SCRIPT, &path.to_string_lossy()])
        .output()?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(std::io::Error::other(format!(
            "pandas loader failed for {}: {}",
            path.display(),
            stderr.trim()
        ))
        .into());
    }

    let stdout = String::from_utf8(output.stdout)?;
    let mut rows = Vec::new();
    for line in stdout.lines() {
        rows.push(serde_json::from_str::<PreparedRow>(line)?);
    }

    rows.sort_by_key(|row: &PreparedRow| row.start_time);
    Ok(rows)
}

fn run_replay(rows: &[PreparedRow], split: &str, source_prepared_csv: &str) -> ReplayResult {
    let mut sessions: BTreeMap<DateTime<Utc>, Vec<&PreparedRow>> = BTreeMap::new();
    for row in rows {
        sessions.entry(row.session_start_utc).or_default().push(row);
    }

    let mut actions = Vec::new();
    let mut trades = Vec::new();
    let mut cash = INITIAL_CASH;
    let mut daily_pnl: BTreeMap<NaiveDate, f64> = BTreeMap::new();
    let mut ambiguous_sessions = 0_u64;
    let mut no_trade_sessions = 0_u64;
    let mut invalid_setup_sessions = 0_u64;
    let mut trade_id = 1_u64;

    for (session_start, session_rows) in sessions {
        let in_session: Vec<&PreparedRow> = session_rows
            .into_iter()
            .filter(|row| row.is_session_bar)
            .collect();
        if in_session.is_empty() {
            continue;
        }

        let first_row = in_session[0];
        let session_start_fmt = fmt_ts(session_start);
        let mut state = "FLAT";

        if !first_row.valid_session_setup {
            invalid_setup_sessions += 1;
            actions.push(ActionRecord {
                bar_ts: fmt_ts(first_row.start_time),
                session_start_utc: session_start_fmt,
                action: "session_skipped".to_string(),
                side: "none".to_string(),
                reason: "invalid_session_setup".to_string(),
                state_before: state.to_string(),
                state_after: state.to_string(),
                ref_price: 0.0,
            });
            continue;
        }

        let buy_stop = first_row.buy_stop;
        let sell_stop = first_row.sell_stop;
        actions.push(ActionRecord {
            bar_ts: fmt_ts(first_row.start_time),
            session_start_utc: session_start_fmt.clone(),
            action: "session_ready".to_string(),
            side: "none".to_string(),
            reason: "valid_setup".to_string(),
            state_before: state.to_string(),
            state_after: "ARMED".to_string(),
            ref_price: first_row.open_level,
        });
        state = "ARMED";

        let mut entry_idx: Option<usize> = None;
        let mut direction = 0_i32;
        let mut entry_price = 0.0_f64;
        let mut entry_ts = None::<DateTime<Utc>>;

        for (idx, row) in in_session.iter().enumerate() {
            let hit_buy = row.high >= buy_stop;
            let hit_sell = row.low <= sell_stop;

            if hit_buy && hit_sell {
                ambiguous_sessions += 1;
                actions.push(ActionRecord {
                    bar_ts: fmt_ts(row.start_time),
                    session_start_utc: session_start_fmt.clone(),
                    action: "session_ambiguous".to_string(),
                    side: "none".to_string(),
                    reason: "both_stops_touched_same_bar".to_string(),
                    state_before: state.to_string(),
                    state_after: "FLAT".to_string(),
                    ref_price: 0.0,
                });
                state = "FLAT";
                entry_idx = None;
                break;
            }

            if hit_buy {
                entry_idx = Some(idx);
                direction = 1;
                entry_price = buy_stop;
                entry_ts = Some(row.start_time);
                actions.push(ActionRecord {
                    bar_ts: fmt_ts(row.start_time),
                    session_start_utc: session_start_fmt.clone(),
                    action: "entry".to_string(),
                    side: "long".to_string(),
                    reason: "buy_stop_cross".to_string(),
                    state_before: state.to_string(),
                    state_after: "IN_POSITION".to_string(),
                    ref_price: entry_price,
                });
                state = "IN_POSITION";
                break;
            }

            if hit_sell {
                entry_idx = Some(idx);
                direction = -1;
                entry_price = sell_stop;
                entry_ts = Some(row.start_time);
                actions.push(ActionRecord {
                    bar_ts: fmt_ts(row.start_time),
                    session_start_utc: session_start_fmt.clone(),
                    action: "entry".to_string(),
                    side: "short".to_string(),
                    reason: "sell_stop_cross".to_string(),
                    state_before: state.to_string(),
                    state_after: "IN_POSITION".to_string(),
                    ref_price: entry_price,
                });
                state = "IN_POSITION";
                break;
            }
        }

        let Some(entry_index) = entry_idx else {
            if state == "ARMED" {
                no_trade_sessions += 1;
                let last_row = in_session[in_session.len() - 1];
                actions.push(ActionRecord {
                    bar_ts: fmt_ts(last_row.start_time),
                    session_start_utc: session_start_fmt.clone(),
                    action: "session_no_trade".to_string(),
                    side: "none".to_string(),
                    reason: "window_closed_without_trigger".to_string(),
                    state_before: state.to_string(),
                    state_after: "FLAT".to_string(),
                    ref_price: 0.0,
                });
            }
            continue;
        };

        if direction == 0 {
            continue;
        }

        let Some(entry_ts) = entry_ts else {
            continue;
        };

        let exit_row = in_session[in_session.len() - 1];
        let exit_ts = exit_row.bar_close_utc;
        let exit_price = exit_row.close;

        let funding_sum: f64 = in_session[entry_index..]
            .iter()
            .filter(|row| row.bar_close_utc > entry_ts && row.bar_close_utc <= exit_ts)
            .map(|row| row.funding_rate_event)
            .sum();

        let funding_pct = funding_pnl_fraction(direction, funding_sum);
        let gross_pnl_pct = direction as f64 * ((exit_price / entry_price) - 1.0);
        let cost_pct = 2.0 * ONE_WAY_COST_BPS / 10_000.0;
        let net_pnl_pct = gross_pnl_pct + funding_pct - cost_pct;
        let pnl_cash = py_roundtrip(cash * net_pnl_pct);
        cash = py_roundtrip(cash + pnl_cash);

        let exit_day = exit_ts.date_naive();
        let day_total = daily_pnl.entry(exit_day).or_insert(0.0);
        *day_total = py_roundtrip(*day_total + pnl_cash);

        let side = if direction > 0 { "long" } else { "short" };
        actions.push(ActionRecord {
            bar_ts: fmt_ts(exit_row.start_time),
            session_start_utc: session_start_fmt.clone(),
            action: "exit".to_string(),
            side: side.to_string(),
            reason: "session_close".to_string(),
            state_before: state.to_string(),
            state_after: "FLAT".to_string(),
            ref_price: exit_price,
        });

        trades.push(TradeRecord {
            trade_id,
            session_start_utc: session_start_fmt,
            side: side.to_string(),
            entry_ts: fmt_ts(entry_ts),
            entry_price,
            exit_ts: fmt_ts(exit_ts),
            exit_price,
            exit_reason: "session_close".to_string(),
            gross_pnl_pct: gross_pnl_pct * 100.0,
            funding_pnl_pct: funding_pct * 100.0,
            net_pnl_pct: net_pnl_pct * 100.0,
            pnl_cash,
            funding_rate_sum: funding_sum,
        });
        trade_id += 1;
    }

    let start_day = rows.first().map(|row| row.start_time.date_naive()).unwrap_or_else(|| NaiveDate::from_ymd_opt(1970, 1, 1).unwrap());
    let end_day = rows.last().map(|row| row.start_time.date_naive()).unwrap_or(start_day);
    let daily_pnl_series = build_daily_pnl_series(start_day, end_day, &daily_pnl);
    let metrics = summary_metrics_via_pandas_from_trades(&trades, start_day, end_day, INITIAL_CASH)
        .unwrap_or_else(|_| daily_metrics(&daily_pnl_series, INITIAL_CASH));

    let summary = SummaryRecord {
        config_id: CONFIG_ID.to_string(),
        symbol: SYMBOL.to_string(),
        initial_cash: INITIAL_CASH,
        final_value: metrics.final_value,
        total_return_pct: metrics.total_return_pct,
        annualized_sharpe: metrics.annualized_sharpe,
        max_drawdown_pct: metrics.max_drawdown_pct,
        longest_drawdown_days: metrics.longest_drawdown_days,
        trade_count: trades.len() as u64,
        ambiguous_sessions,
        no_trade_sessions,
        invalid_setup_sessions,
        active_days: metrics.active_days,
        split: split.to_string(),
        source_prepared_csv: source_prepared_csv.to_string(),
    };

    ReplayResult {
        actions,
        trades,
        summary,
    }
}

fn build_daily_pnl_series(
    start_day: NaiveDate,
    end_day: NaiveDate,
    daily_pnl: &BTreeMap<NaiveDate, f64>,
) -> Vec<(NaiveDate, f64)> {
    let mut day = start_day;
    let mut out = Vec::new();

    loop {
        out.push((day, *daily_pnl.get(&day).unwrap_or(&0.0)));
        if day >= end_day {
            break;
        }
        day = day.succ_opt().expect("valid next date");
    }

    out
}

#[derive(Debug, Clone)]
struct DailyMetrics {
    final_value: f64,
    total_return_pct: f64,
    annualized_sharpe: f64,
    max_drawdown_pct: f64,
    longest_drawdown_days: u64,
    active_days: u64,
}

fn daily_metrics(daily_pnl: &[(NaiveDate, f64)], initial_cash: f64) -> DailyMetrics {
    let mut cumulative_pnl = 0.0;
    let mut daily_returns = Vec::with_capacity(daily_pnl.len());

    for (_, pnl) in daily_pnl {
        let prior_equity = initial_cash + cumulative_pnl;
        let daily_return = if prior_equity == 0.0 {
            0.0
        } else {
            pnl / prior_equity
        };
        daily_returns.push(daily_return);
        cumulative_pnl += pnl;
    }

    let mut equity = Vec::with_capacity(daily_returns.len());
    let mut current_equity = initial_cash;
    for daily_return in &daily_returns {
        current_equity *= 1.0 + daily_return;
        equity.push(current_equity);
    }

    DailyMetrics {
        final_value: equity.last().copied().unwrap_or(initial_cash),
        total_return_pct: equity
            .last()
            .map(|value| (value / initial_cash - 1.0) * 100.0)
            .unwrap_or(0.0),
        annualized_sharpe: annualized_sharpe(&daily_returns),
        max_drawdown_pct: max_drawdown_pct(&equity),
        longest_drawdown_days: longest_drawdown_days(&daily_returns, initial_cash),
        active_days: daily_returns.iter().filter(|value| **value != 0.0).count() as u64,
    }
}

fn summary_metrics_via_pandas_from_trades(
    trades: &[TradeRecord],
    start_day: NaiveDate,
    end_day: NaiveDate,
    initial_cash: f64,
) -> Result<DailyMetrics, BoxError> {
    const SCRIPT: &str = r#"
import io
import json
import sys

import numpy as np
import pandas as pd

payload = json.load(sys.stdin)
initial_cash = float(payload["initial_cash"])
all_days = pd.date_range(payload["start_day"], payload["end_day"], freq="D", tz="UTC")

trades = pd.read_csv(io.StringIO(payload["trades_csv"]))
if trades.empty:
    values = pd.Series(0.0, index=all_days, dtype=float)
else:
    trades["exit_ts"] = pd.to_datetime(trades["exit_ts"], utc=True)
    values = trades.groupby(trades["exit_ts"].dt.normalize())["pnl_cash"].sum().reindex(all_days, fill_value=0.0)

prior_equity = (initial_cash + values.cumsum()).shift(1).fillna(initial_cash)
daily_returns = (values / prior_equity.replace(0, np.nan)).fillna(0.0)
equity = initial_cash * (1.0 + daily_returns).cumprod()

clean = pd.Series(daily_returns, dtype=float).fillna(0.0)
std = float(clean.std(ddof=0))
annualized_sharpe = 0.0 if std == 0.0 else float(clean.mean()) / std * (365.0 ** 0.5)

rolling_peak = equity.cummax()
drawdown = equity / rolling_peak - 1.0
max_drawdown_pct = float(abs(drawdown.min()) * 100.0) if not equity.empty else 0.0

peak = equity.cummax()
underwater = equity < peak
longest = 0
current = 0
for value in underwater:
    if bool(value):
        current += 1
        longest = max(longest, current)
    else:
        current = 0

if equity.empty:
    final_value = float(initial_cash)
    total_return_pct = 0.0
else:
    final_value = float(equity.iloc[-1])
    total_return_pct = float((equity.iloc[-1] / initial_cash - 1.0) * 100.0)

print(json.dumps({
    "final_value": final_value,
    "total_return_pct": total_return_pct,
    "annualized_sharpe": annualized_sharpe,
    "max_drawdown_pct": max_drawdown_pct,
    "longest_drawdown_days": int(longest),
    "active_days": int((daily_returns != 0).sum()),
}, separators=(",", ":")))
"#;

    let trades_csv = {
        let mut out = String::from("exit_ts,pnl_cash\n");
        for trade in trades {
            out.push_str(&trade.exit_ts);
            out.push(',');
            out.push_str(&py_float(trade.pnl_cash));
            out.push('\n');
        }
        out
    };

    let payload = serde_json::json!({
        "initial_cash": initial_cash,
        "start_day": start_day.to_string(),
        "end_day": end_day.to_string(),
        "trades_csv": trades_csv,
    });

    let mut child = Command::new("python3")
        .args(["-c", SCRIPT])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;

    if let Some(stdin) = child.stdin.as_mut() {
        stdin.write_all(payload.to_string().as_bytes())?;
    }

    let output = child.wait_with_output()?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(std::io::Error::other(format!(
            "pandas daily metrics failed: {}",
            stderr.trim()
        ))
        .into());
    }

    #[derive(Debug, Deserialize)]
    struct PandasDailyMetrics {
        final_value: f64,
        total_return_pct: f64,
        annualized_sharpe: f64,
        max_drawdown_pct: f64,
        longest_drawdown_days: u64,
        active_days: u64,
    }

    let parsed: PandasDailyMetrics = serde_json::from_slice(&output.stdout)?;
    Ok(DailyMetrics {
        final_value: parsed.final_value,
        total_return_pct: parsed.total_return_pct,
        annualized_sharpe: parsed.annualized_sharpe,
        max_drawdown_pct: parsed.max_drawdown_pct,
        longest_drawdown_days: parsed.longest_drawdown_days,
        active_days: parsed.active_days,
    })
}

fn annualized_sharpe(returns: &[f64]) -> f64 {
    if returns.is_empty() {
        return 0.0;
    }

    let mean = returns.iter().sum::<f64>() / returns.len() as f64;
    let variance = returns
        .iter()
        .map(|value| {
            let delta = value - mean;
            delta * delta
        })
        .sum::<f64>()
        / returns.len() as f64;
    let std = variance.sqrt();

    if std == 0.0 {
        return 0.0;
    }

    mean / std * 365.0_f64.sqrt()
}

fn max_drawdown_pct(equity: &[f64]) -> f64 {
    if equity.is_empty() {
        return 0.0;
    }

    let mut rolling_peak = f64::NEG_INFINITY;
    let mut min_drawdown = 0.0;

    for value in equity {
        if *value > rolling_peak {
            rolling_peak = *value;
        }
        let drawdown = value / rolling_peak - 1.0;
        if drawdown < min_drawdown {
            min_drawdown = drawdown;
        }
    }

    min_drawdown.abs() * 100.0
}

fn longest_drawdown_days(returns: &[f64], initial_cash: f64) -> u64 {
    if returns.is_empty() {
        return 0;
    }

    let mut equity = Vec::with_capacity(returns.len());
    let mut current_equity = initial_cash;
    for value in returns {
        current_equity *= 1.0 + value;
        equity.push(current_equity);
    }

    let mut peak = f64::NEG_INFINITY;
    let mut longest = 0_u64;
    let mut current = 0_u64;

    for value in equity {
        if value > peak {
            peak = value;
        }

        if value < peak {
            current += 1;
            longest = longest.max(current);
        } else {
            current = 0;
        }
    }

    longest
}

fn funding_pnl_fraction(direction: i32, funding_sum: f64) -> f64 {
    if direction > 0 {
        -funding_sum
    } else {
        funding_sum
    }
}

fn write_actions_csv(path: &Path, actions: &[ActionRecord]) -> Result<(), BoxError> {
    let mut writer = WriterBuilder::new().has_headers(false).from_path(path)?;
    writer.write_record([
        "bar_ts",
        "session_start_utc",
        "action",
        "side",
        "reason",
        "state_before",
        "state_after",
        "ref_price",
    ])?;

    for action in actions {
        writer.write_record([
            action.bar_ts.as_str(),
            action.session_start_utc.as_str(),
            action.action.as_str(),
            action.side.as_str(),
            action.reason.as_str(),
            action.state_before.as_str(),
            action.state_after.as_str(),
            py_float(action.ref_price).as_str(),
        ])?;
    }

    writer.flush()?;
    Ok(())
}

fn write_trades_csv(path: &Path, trades: &[TradeRecord]) -> Result<(), BoxError> {
    let mut writer = WriterBuilder::new().has_headers(false).from_path(path)?;
    writer.write_record([
        "trade_id",
        "session_start_utc",
        "side",
        "entry_ts",
        "entry_price",
        "exit_ts",
        "exit_price",
        "exit_reason",
        "gross_pnl_pct",
        "funding_pnl_pct",
        "net_pnl_pct",
        "pnl_cash",
        "funding_rate_sum",
    ])?;

    for trade in trades {
        writer.write_record([
            trade.trade_id.to_string(),
            trade.session_start_utc.clone(),
            trade.side.clone(),
            trade.entry_ts.clone(),
            py_float(trade.entry_price),
            trade.exit_ts.clone(),
            py_float(trade.exit_price),
            trade.exit_reason.clone(),
            py_float(trade.gross_pnl_pct),
            py_float(trade.funding_pnl_pct),
            py_float(trade.net_pnl_pct),
            py_float(trade.pnl_cash),
            py_float(trade.funding_rate_sum),
        ])?;
    }

    writer.flush()?;
    Ok(())
}

fn write_summary_json(path: &Path, summary: &SummaryRecord) -> Result<(), BoxError> {
    let file = fs::File::create(path)?;
    let mut writer = BufWriter::new(file);

    writeln!(writer, "{{")?;
    writeln!(writer, "  \"config_id\": \"{}\",", summary.config_id)?;
    writeln!(writer, "  \"symbol\": \"{}\",", summary.symbol)?;
    writeln!(writer, "  \"initial_cash\": {},", py_float(summary.initial_cash))?;
    writeln!(writer, "  \"final_value\": {},", py_float(summary.final_value))?;
    writeln!(
        writer,
        "  \"total_return_pct\": {},",
        py_float(summary.total_return_pct)
    )?;
    writeln!(
        writer,
        "  \"annualized_sharpe\": {},",
        py_float(summary.annualized_sharpe)
    )?;
    writeln!(
        writer,
        "  \"max_drawdown_pct\": {},",
        py_float(summary.max_drawdown_pct)
    )?;
    writeln!(
        writer,
        "  \"longest_drawdown_days\": {},",
        summary.longest_drawdown_days
    )?;
    writeln!(writer, "  \"trade_count\": {},", summary.trade_count)?;
    writeln!(
        writer,
        "  \"ambiguous_sessions\": {},",
        summary.ambiguous_sessions
    )?;
    writeln!(writer, "  \"no_trade_sessions\": {},", summary.no_trade_sessions)?;
    writeln!(
        writer,
        "  \"invalid_setup_sessions\": {},",
        summary.invalid_setup_sessions
    )?;
    writeln!(writer, "  \"active_days\": {},", summary.active_days)?;
    writeln!(writer, "  \"split\": \"{}\",", summary.split)?;
    writeln!(
        writer,
        "  \"source_prepared_csv\": \"{}\"",
        summary.source_prepared_csv
    )?;
    write!(writer, "}}")?;
    writer.flush()?;

    Ok(())
}

fn compare_with_expected(
    bundle_dir: &Path,
    split: &str,
    actual: &ReplayResult,
    actual_actions_path: &Path,
    actual_trades_path: &Path,
    actual_summary_path: &Path,
) -> Result<ComparisonReport, BoxError> {
    let expected_actions_path = bundle_dir.join(format!("expected_actions_{split}.csv"));
    let expected_trades_path = bundle_dir.join(format!("expected_trades_{split}.csv"));
    let expected_summary_path = bundle_dir.join(format!("expected_summary_{split}.json"));

    let expected_actions = load_actions_csv(&expected_actions_path)?;
    let expected_trades = load_trades_csv(&expected_trades_path)?;
    let expected_summary: SummaryRecord =
        serde_json::from_str(&fs::read_to_string(&expected_summary_path)?)?;

    let semantic_match = compare_actions(&actual.actions, &expected_actions)
        && compare_trades(&actual.trades, &expected_trades)
        && compare_summary(&actual.summary, &expected_summary);

    let text_match = fs::read_to_string(actual_actions_path)? == fs::read_to_string(expected_actions_path)?
        && fs::read_to_string(actual_trades_path)? == fs::read_to_string(expected_trades_path)?
        && fs::read_to_string(actual_summary_path)? == fs::read_to_string(expected_summary_path)?;

    Ok(ComparisonReport {
        split: split.to_string(),
        semantic_match,
        text_match,
    })
}

fn load_actions_csv(path: &Path) -> Result<Vec<ActionRecord>, BoxError> {
    let mut reader = ReaderBuilder::new().from_path(path)?;
    let mut rows = Vec::new();
    for row in reader.deserialize() {
        rows.push(row?);
    }
    Ok(rows)
}

fn load_trades_csv(path: &Path) -> Result<Vec<TradeRecord>, BoxError> {
    let mut reader = ReaderBuilder::new().from_path(path)?;
    let mut rows = Vec::new();
    for row in reader.deserialize() {
        rows.push(row?);
    }
    Ok(rows)
}

fn compare_actions(actual: &[ActionRecord], expected: &[ActionRecord]) -> bool {
    actual.len() == expected.len()
        && actual.iter().zip(expected).all(|(a, e)| {
            a.bar_ts == e.bar_ts
                && a.session_start_utc == e.session_start_utc
                && a.action == e.action
                && a.side == e.side
                && a.reason == e.reason
                && a.state_before == e.state_before
                && a.state_after == e.state_after
                && float_eq(a.ref_price, e.ref_price)
        })
}

fn compare_trades(actual: &[TradeRecord], expected: &[TradeRecord]) -> bool {
    actual.len() == expected.len()
        && actual.iter().zip(expected).all(|(a, e)| {
            a.trade_id == e.trade_id
                && a.session_start_utc == e.session_start_utc
                && a.side == e.side
                && a.entry_ts == e.entry_ts
                && float_eq(a.entry_price, e.entry_price)
                && a.exit_ts == e.exit_ts
                && float_eq(a.exit_price, e.exit_price)
                && a.exit_reason == e.exit_reason
                && float_eq(a.gross_pnl_pct, e.gross_pnl_pct)
                && float_eq(a.funding_pnl_pct, e.funding_pnl_pct)
                && float_eq(a.net_pnl_pct, e.net_pnl_pct)
                && float_eq(a.pnl_cash, e.pnl_cash)
                && float_eq(a.funding_rate_sum, e.funding_rate_sum)
        })
}

fn compare_summary(actual: &SummaryRecord, expected: &SummaryRecord) -> bool {
    actual.config_id == expected.config_id
        && actual.symbol == expected.symbol
        && float_eq(actual.initial_cash, expected.initial_cash)
        && float_eq(actual.final_value, expected.final_value)
        && float_eq(actual.total_return_pct, expected.total_return_pct)
        && float_eq(actual.annualized_sharpe, expected.annualized_sharpe)
        && float_eq(actual.max_drawdown_pct, expected.max_drawdown_pct)
        && actual.longest_drawdown_days == expected.longest_drawdown_days
        && actual.trade_count == expected.trade_count
        && actual.ambiguous_sessions == expected.ambiguous_sessions
        && actual.no_trade_sessions == expected.no_trade_sessions
        && actual.invalid_setup_sessions == expected.invalid_setup_sessions
        && actual.active_days == expected.active_days
        && actual.split == expected.split
        && actual.source_prepared_csv == expected.source_prepared_csv
}

fn float_eq(left: f64, right: f64) -> bool {
    if left == right {
        return true;
    }
    let diff = (left - right).abs();
    diff <= 1e-12_f64.max(1e-12 * left.abs().max(right.abs()))
}

fn deserialize_ts<'de, D>(deserializer: D) -> Result<DateTime<Utc>, D::Error>
where
    D: Deserializer<'de>,
{
    let raw = String::deserialize(deserializer)?;
    parse_ts(&raw).map_err(serde::de::Error::custom)
}

fn deserialize_bool<'de, D>(deserializer: D) -> Result<bool, D::Error>
where
    D: Deserializer<'de>,
{
    let raw = String::deserialize(deserializer)?;
    parse_bool(&raw).map_err(serde::de::Error::custom)
}

fn parse_ts(raw: &str) -> Result<DateTime<Utc>, BoxError> {
    let fixed = DateTime::parse_from_rfc3339(raw)
        .or_else(|_| DateTime::<FixedOffset>::parse_from_str(raw, "%Y-%m-%d %H:%M:%S%:z"))?;
    Ok(fixed.with_timezone(&Utc))
}

fn parse_bool(raw: &str) -> Result<bool, BoxError> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "true" => Ok(true),
        "false" => Ok(false),
        other => Err(std::io::Error::other(format!("invalid bool value: {other}")).into()),
    }
}

fn fmt_ts(value: DateTime<Utc>) -> String {
    value.to_rfc3339_opts(SecondsFormat::Secs, false)
}

fn py_float(value: f64) -> String {
    let formatted = format!("{value:?}");
    if let Some(index) = formatted.find('e') {
        let mantissa = &formatted[..index];
        let exponent = &formatted[index + 1..];
        let (sign, digits) = if let Some(rest) = exponent.strip_prefix('+') {
            ('+', rest)
        } else if let Some(rest) = exponent.strip_prefix('-') {
            ('-', rest)
        } else {
            ('+', exponent)
        };

        let padded = if digits.len() >= 2 {
            digits.to_string()
        } else {
            format!("0{digits}")
        };

        format!("{mantissa}e{sign}{padded}")
    } else {
        formatted
    }
}

fn py_roundtrip(value: f64) -> f64 {
    py_float(value).parse::<f64>().unwrap_or(value)
}
