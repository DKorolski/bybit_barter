use chrono::{DateTime, Duration as ChronoDuration, SecondsFormat, Utc};
use csv::WriterBuilder;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    error::Error,
    path::{Path, PathBuf},
    process::Command,
};

type BoxError = Box<dyn Error + Send + Sync>;

const BYBIT_BASE_URL: &str = "https://api.bybit.com";
const SYMBOL: &str = "ETHUSDT";
const INTERVAL: &str = "15";
const BAR_INTERVAL_MINUTES: i64 = 15;
const LOOKBACK_HOURS: i64 = 24;
const KLINE_LIMIT: usize = 1_000;
const FUNDING_LIMIT: usize = 200;

const GOLDEN_START: &str = "2026-01-05T00:00:00+00:00";
const GOLDEN_END: &str = "2026-01-20T23:45:00+00:00";
const TEST_START: &str = "2026-01-01T00:00:00+00:00";
const TEST_END: &str = "2026-03-27T23:45:00+00:00";

#[derive(Debug, Clone)]
struct Args {
    bundle_dir: PathBuf,
    handoff_dir: PathBuf,
    split: String,
}

#[derive(Debug, Clone)]
struct Window {
    split: String,
    start: DateTime<Utc>,
    end: DateTime<Utc>,
}

#[derive(Debug, Clone)]
struct MainBar {
    start_time: DateTime<Utc>,
    open: String,
    high: String,
    low: String,
    close: String,
    volume: String,
    turnover: String,
}

#[derive(Debug, Clone)]
struct AuxBar {
    start_time: DateTime<Utc>,
    close: String,
}

#[derive(Debug, Clone, Serialize)]
struct ApiRawRow {
    symbol: &'static str,
    role: &'static str,
    history_source: &'static str,
    start_time: String,
    open: String,
    high: String,
    low: String,
    close: String,
    volume: String,
    turnover: String,
    index_close: String,
    mark_close: String,
    premium_close: String,
    bar_close_utc: String,
    funding_rate_event: String,
}

#[derive(Debug, Deserialize)]
struct PythonCompareSummary {
    split: String,
    api_raw_rows: usize,
    api_prepared_rows: usize,
    frozen_prepared_rows: usize,
    text_match: bool,
    semantic_match: bool,
    missing_start_times: usize,
    extra_start_times: usize,
}

#[tokio::main]
async fn main() -> Result<(), BoxError> {
    let args = parse_args()?;
    let window = resolve_window(&args.split)?;

    let fetch_start = window.start - ChronoDuration::hours(LOOKBACK_HOURS);
    let fetch_end = window.end;
    let funding_end = fetch_end + ChronoDuration::minutes(BAR_INTERVAL_MINUTES);

    let api_raw_path = args
        .bundle_dir
        .join(format!("api_raw_{}_with_lookback.csv", window.split));
    let api_prepared_path = args
        .bundle_dir
        .join(format!("api_prepared_{}.csv", window.split));
    let report_path = args
        .bundle_dir
        .join(format!("api_vs_frozen_{}_report.json", window.split));
    let frozen_prepared_path = args
        .bundle_dir
        .join(format!("prepared_{}.csv", window.split));

    let client = Client::builder()
        .user_agent("barter-rs/bybit_ethusdt_api_compare")
        .build()?;

    let main_bars = fetch_main_bars(&client, fetch_start, fetch_end).await?;
    let mark_bars = fetch_aux_bars(&client, "mark-price-kline", fetch_start, fetch_end).await?;
    let index_bars = fetch_aux_bars(&client, "index-price-kline", fetch_start, fetch_end).await?;
    let premium_bars =
        fetch_aux_bars(&client, "premium-index-price-kline", fetch_start, fetch_end).await?;
    let funding = fetch_funding_history(&client, fetch_start, funding_end).await?;

    let api_rows = build_api_rows(main_bars, mark_bars, index_bars, premium_bars, funding)?;
    write_api_raw_csv(&api_raw_path, &api_rows)?;

    let summary = prepare_and_compare_via_python(
        &args.handoff_dir,
        &api_raw_path,
        &frozen_prepared_path,
        &api_prepared_path,
        &report_path,
        &window,
    )?;

    println!(
        "split={}: api_raw_rows={} api_prepared_rows={} frozen_prepared_rows={} semantic_match={} text_match={} missing_start_times={} extra_start_times={}",
        summary.split,
        summary.api_raw_rows,
        summary.api_prepared_rows,
        summary.frozen_prepared_rows,
        summary.semantic_match,
        summary.text_match,
        summary.missing_start_times,
        summary.extra_start_times,
    );
    println!("api_raw_csv={}", api_raw_path.display());
    println!("api_prepared_csv={}", api_prepared_path.display());
    println!("report_json={}", report_path.display());

    Ok(())
}

fn parse_args() -> Result<Args, BoxError> {
    let mut bundle_dir = default_bundle_dir();
    let mut handoff_dir = default_handoff_dir();
    let mut split = String::from("golden");

    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--bundle-dir" => {
                bundle_dir = PathBuf::from(
                    args.next()
                        .ok_or_else(|| std::io::Error::other("missing value for --bundle-dir"))?,
                );
            }
            "--handoff-dir" => {
                handoff_dir = PathBuf::from(
                    args.next()
                        .ok_or_else(|| std::io::Error::other("missing value for --handoff-dir"))?,
                );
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

    if split != "golden" && split != "test" {
        return Err(std::io::Error::other("invalid split: expected golden or test").into());
    }

    Ok(Args {
        bundle_dir,
        handoff_dir,
        split,
    })
}

fn print_usage() {
    println!(
        "Usage: cargo run --example bybit_ethusdt_api_compare -- [--split golden|test] [--bundle-dir PATH] [--handoff-dir PATH]"
    );
}

fn default_bundle_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../bybit_pre_rust_handoff/replay_data/ethusdt_2021_2026")
}

fn default_handoff_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../bybit_pre_rust_handoff")
}

fn resolve_window(split: &str) -> Result<Window, BoxError> {
    let (start, end) = match split {
        "golden" => (parse_utc(GOLDEN_START)?, parse_utc(GOLDEN_END)?),
        "test" => (parse_utc(TEST_START)?, parse_utc(TEST_END)?),
        other => return Err(std::io::Error::other(format!("unsupported split: {other}")).into()),
    };

    Ok(Window {
        split: split.to_string(),
        start,
        end,
    })
}

fn parse_utc(value: &str) -> Result<DateTime<Utc>, BoxError> {
    Ok(DateTime::parse_from_rfc3339(value)?.with_timezone(&Utc))
}

async fn fetch_main_bars(
    client: &Client,
    start: DateTime<Utc>,
    end: DateTime<Utc>,
) -> Result<Vec<MainBar>, BoxError> {
    let rows = fetch_kline_matrix(client, "kline", start, end).await?;
    rows.into_iter().map(parse_main_bar).collect()
}

async fn fetch_aux_bars(
    client: &Client,
    endpoint: &str,
    start: DateTime<Utc>,
    end: DateTime<Utc>,
) -> Result<BTreeMap<DateTime<Utc>, String>, BoxError> {
    let rows = fetch_kline_matrix(client, endpoint, start, end).await?;
    let parsed = rows
        .into_iter()
        .map(parse_aux_bar)
        .collect::<Result<Vec<_>, _>>()?;

    Ok(parsed
        .into_iter()
        .map(|row| (row.start_time, row.close))
        .collect())
}

async fn fetch_kline_matrix(
    client: &Client,
    endpoint: &str,
    start: DateTime<Utc>,
    end: DateTime<Utc>,
) -> Result<Vec<Vec<String>>, BoxError> {
    let start_ms = start.timestamp_millis();
    let mut page_end_ms = end.timestamp_millis();
    let step_ms = BAR_INTERVAL_MINUTES * 60 * 1000;
    let mut dedup = BTreeMap::<i64, Vec<String>>::new();

    loop {
        let url = format!(
            "{BYBIT_BASE_URL}/v5/market/{endpoint}?category=linear&symbol={SYMBOL}&interval={INTERVAL}&start={start_ms}&end={page_end_ms}&limit={KLINE_LIMIT}"
        );
        let payload: BybitMatrixResponse = client.get(url).send().await?.error_for_status()?.json().await?;
        ensure_ret_code_ok(payload.ret_code, &payload.ret_msg)?;

        if payload.result.list.is_empty() {
            break;
        }

        let mut oldest_seen = i64::MAX;
        let page_len = payload.result.list.len();
        for row in payload.result.list {
            let ts: i64 = row
                .first()
                .ok_or_else(|| std::io::Error::other("missing Bybit row timestamp"))?
                .parse()?;
            if ts < start_ms || ts > end.timestamp_millis() {
                continue;
            }
            oldest_seen = oldest_seen.min(ts);
            dedup.entry(ts).or_insert(row);
        }

        if oldest_seen == i64::MAX || oldest_seen <= start_ms || page_len < KLINE_LIMIT {
            break;
        }
        page_end_ms = oldest_seen - step_ms;
    }

    Ok(dedup.into_values().collect())
}

async fn fetch_funding_history(
    client: &Client,
    start: DateTime<Utc>,
    end: DateTime<Utc>,
) -> Result<BTreeMap<DateTime<Utc>, String>, BoxError> {
    let start_ms = start.timestamp_millis();
    let mut page_end_ms = end.timestamp_millis();
    let mut dedup = BTreeMap::<i64, String>::new();

    loop {
        let url = format!(
            "{BYBIT_BASE_URL}/v5/market/funding/history?category=linear&symbol={SYMBOL}&startTime={start_ms}&endTime={page_end_ms}&limit={FUNDING_LIMIT}"
        );
        let payload: BybitFundingResponse =
            client.get(url).send().await?.error_for_status()?.json().await?;
        ensure_ret_code_ok(payload.ret_code, &payload.ret_msg)?;

        if payload.result.list.is_empty() {
            break;
        }

        let mut oldest_seen = i64::MAX;
        let page_len = payload.result.list.len();
        for entry in payload.result.list {
            let ts: i64 = entry.funding_rate_timestamp.parse()?;
            if ts < start_ms || ts > end.timestamp_millis() {
                continue;
            }
            oldest_seen = oldest_seen.min(ts);
            dedup.entry(ts).or_insert(entry.funding_rate);
        }

        if oldest_seen == i64::MAX || oldest_seen <= start_ms || page_len < FUNDING_LIMIT {
            break;
        }
        page_end_ms = oldest_seen - 1;
    }

    let mut out = BTreeMap::new();
    for (ts, funding_rate) in dedup {
        let dt = DateTime::<Utc>::from_timestamp_millis(ts)
            .ok_or_else(|| std::io::Error::other("invalid funding timestamp"))?;
        out.insert(dt, funding_rate);
    }
    Ok(out)
}

fn parse_main_bar(row: Vec<String>) -> Result<MainBar, BoxError> {
    if row.len() < 7 {
        return Err(std::io::Error::other("unexpected Bybit main kline row shape").into());
    }

    Ok(MainBar {
        start_time: parse_ms(&row[0])?,
        open: row[1].clone(),
        high: row[2].clone(),
        low: row[3].clone(),
        close: row[4].clone(),
        volume: row[5].clone(),
        turnover: row[6].clone(),
    })
}

fn parse_aux_bar(row: Vec<String>) -> Result<AuxBar, BoxError> {
    if row.len() < 5 {
        return Err(std::io::Error::other("unexpected Bybit auxiliary kline row shape").into());
    }

    Ok(AuxBar {
        start_time: parse_ms(&row[0])?,
        close: row[4].clone(),
    })
}

fn parse_ms(value: &str) -> Result<DateTime<Utc>, BoxError> {
    let ts: i64 = value.parse()?;
    DateTime::<Utc>::from_timestamp_millis(ts)
        .ok_or_else(|| std::io::Error::other("invalid Bybit timestamp").into())
}

fn build_api_rows(
    main_bars: Vec<MainBar>,
    mark_bars: BTreeMap<DateTime<Utc>, String>,
    index_bars: BTreeMap<DateTime<Utc>, String>,
    premium_bars: BTreeMap<DateTime<Utc>, String>,
    funding: BTreeMap<DateTime<Utc>, String>,
) -> Result<Vec<ApiRawRow>, BoxError> {
    let main_index: BTreeSet<_> = main_bars.iter().map(|bar| bar.start_time).collect();
    ensure_aux_coverage("mark", &main_index, mark_bars.keys().copied().collect())?;
    ensure_aux_coverage("index", &main_index, index_bars.keys().copied().collect())?;
    ensure_aux_coverage("premium", &main_index, premium_bars.keys().copied().collect())?;

    let mut rows = Vec::with_capacity(main_bars.len());
    for bar in main_bars {
        let bar_close = bar.start_time + ChronoDuration::minutes(BAR_INTERVAL_MINUTES);
        rows.push(ApiRawRow {
            symbol: SYMBOL,
            role: "main",
            history_source: "bybit_api_v5",
            start_time: fmt_csv_ts(bar.start_time),
            open: bar.open,
            high: bar.high,
            low: bar.low,
            close: bar.close,
            volume: bar.volume,
            turnover: bar.turnover,
            index_close: index_bars
                .get(&bar.start_time)
                .ok_or_else(|| std::io::Error::other("missing index_close bar"))?
                .clone(),
            mark_close: mark_bars
                .get(&bar.start_time)
                .ok_or_else(|| std::io::Error::other("missing mark_close bar"))?
                .clone(),
            premium_close: premium_bars
                .get(&bar.start_time)
                .ok_or_else(|| std::io::Error::other("missing premium_close bar"))?
                .clone(),
            bar_close_utc: fmt_csv_ts(bar_close),
            funding_rate_event: funding
                .get(&bar_close)
                .cloned()
                .unwrap_or_else(|| "0.0".to_string()),
        });
    }
    Ok(rows)
}

fn ensure_aux_coverage(
    label: &str,
    main_index: &BTreeSet<DateTime<Utc>>,
    aux_index: BTreeSet<DateTime<Utc>>,
) -> Result<(), BoxError> {
    let missing: Vec<_> = main_index.difference(&aux_index).take(5).copied().collect();
    if missing.is_empty() {
        return Ok(());
    }

    Err(std::io::Error::other(format!(
        "missing {label} bars for {} timestamps, first few: {:?}",
        missing.len(),
        missing.into_iter().map(fmt_debug_ts).collect::<Vec<_>>()
    ))
    .into())
}

fn fmt_debug_ts(value: DateTime<Utc>) -> String {
    value.to_rfc3339_opts(SecondsFormat::Secs, false)
}

fn fmt_csv_ts(value: DateTime<Utc>) -> String {
    value.format("%Y-%m-%d %H:%M:%S%:z").to_string()
}

fn write_api_raw_csv(path: &Path, rows: &[ApiRawRow]) -> Result<(), BoxError> {
    let mut writer = WriterBuilder::new().has_headers(true).from_path(path)?;
    for row in rows {
        writer.serialize(row)?;
    }
    writer.flush()?;
    Ok(())
}

fn prepare_and_compare_via_python(
    handoff_dir: &Path,
    api_raw_path: &Path,
    frozen_prepared_path: &Path,
    api_prepared_path: &Path,
    report_path: &Path,
    window: &Window,
) -> Result<PythonCompareSummary, BoxError> {
    const SCRIPT: &str = r#"
import json
import math
import sys
from pathlib import Path

import pandas as pd

handoff_dir = Path(sys.argv[1])
sys.path.insert(0, str(handoff_dir))

from data_prep import prepare_bo_data, slice_by_window

api_raw_path = Path(sys.argv[2])
frozen_prepared_path = Path(sys.argv[3])
api_prepared_path = Path(sys.argv[4])
report_path = Path(sys.argv[5])
split = sys.argv[6]
window_start = sys.argv[7]
window_end = sys.argv[8]

raw = pd.read_csv(api_raw_path)
for col in ["start_time", "bar_close_utc"]:
    raw[col] = pd.to_datetime(raw[col], utc=True)

prepared = prepare_bo_data(raw)
prepared_slice = slice_by_window(prepared, window_start, window_end)
prepared_slice.to_csv(api_prepared_path, index=False)

actual = pd.read_csv(api_prepared_path)
expected = pd.read_csv(frozen_prepared_path)

actual = actual.sort_values("start_time").reset_index(drop=True)
expected = expected.sort_values("start_time").reset_index(drop=True)

numeric_cols = {
    "open", "high", "low", "close", "volume", "turnover", "mark_close", "index_close",
    "premium_close", "funding_rate_event", "open_level", "prev_range", "buy_stop", "sell_stop"
}
int_cols = {"session_bar_index"}
bool_cols = {"is_session_bar", "is_session_open_bar", "is_session_close_bar", "valid_session_setup"}

actual_times = set(actual["start_time"].tolist())
expected_times = set(expected["start_time"].tolist())
missing = sorted(expected_times - actual_times)
extra = sorted(actual_times - expected_times)

def float_eq(a: float, b: float) -> bool:
    if a == b:
        return True
    diff = abs(a - b)
    return diff <= max(1e-12, 1e-12 * max(abs(a), abs(b)))

semantic_match = len(actual) == len(expected) and not missing and not extra
column_report = {}

if semantic_match:
    merged = expected.merge(actual, on="start_time", suffixes=("_expected", "_actual"))
    for column in expected.columns:
        if column == "start_time":
            continue
        expected_col = f"{column}_expected"
        actual_col = f"{column}_actual"

        if column in numeric_cols:
            mismatches = []
            max_abs_diff = 0.0
            for idx, row in merged[[expected_col, actual_col]].iterrows():
                left = float(row[expected_col])
                right = float(row[actual_col])
                diff = abs(left - right)
                max_abs_diff = max(max_abs_diff, diff)
                if not float_eq(left, right):
                    mismatches.append({
                        "start_time": merged.iloc[idx]["start_time"],
                        "expected": left,
                        "actual": right,
                        "abs_diff": diff,
                    })
                    if len(mismatches) >= 5:
                        break
            if mismatches:
                semantic_match = False
            column_report[column] = {
                "kind": "numeric",
                "max_abs_diff": max_abs_diff,
                "mismatch_count_sampled": len(mismatches),
                "sample_mismatches": mismatches,
            }
        elif column in int_cols:
            mismatch_rows = merged[merged[expected_col].astype(int) != merged[actual_col].astype(int)]
            if not mismatch_rows.empty:
                semantic_match = False
            column_report[column] = {
                "kind": "integer",
                "mismatch_count": int(len(mismatch_rows)),
            }
        elif column in bool_cols:
            mismatch_rows = merged[
                merged[expected_col].astype(str).str.lower() != merged[actual_col].astype(str).str.lower()
            ]
            if not mismatch_rows.empty:
                semantic_match = False
            column_report[column] = {
                "kind": "boolean",
                "mismatch_count": int(len(mismatch_rows)),
            }
        else:
            mismatch_rows = merged[merged[expected_col].astype(str) != merged[actual_col].astype(str)]
            if not mismatch_rows.empty:
                semantic_match = False
            column_report[column] = {
                "kind": "string",
                "mismatch_count": int(len(mismatch_rows)),
            }

report = {
    "split": split,
    "window": {"start": window_start, "end": window_end},
    "api_raw_rows": int(len(raw)),
    "api_prepared_rows": int(len(actual)),
    "frozen_prepared_rows": int(len(expected)),
    "text_match": api_prepared_path.read_text(encoding="utf-8") == frozen_prepared_path.read_text(encoding="utf-8"),
    "semantic_match": bool(semantic_match),
    "missing_start_times": {
        "count": int(len(missing)),
        "sample": missing[:10],
    },
    "extra_start_times": {
        "count": int(len(extra)),
        "sample": extra[:10],
    },
    "column_report": column_report,
}

report_path.write_text(json.dumps(report, indent=2), encoding="utf-8")
print(json.dumps({
    "split": split,
    "api_raw_rows": int(len(raw)),
    "api_prepared_rows": int(len(actual)),
    "frozen_prepared_rows": int(len(expected)),
    "text_match": report["text_match"],
    "semantic_match": report["semantic_match"],
    "missing_start_times": int(report["missing_start_times"]["count"]),
    "extra_start_times": int(report["extra_start_times"]["count"]),
}, separators=(",", ":")))
"#;

    let output = Command::new("python3")
        .args([
            "-c",
            SCRIPT,
            &handoff_dir.to_string_lossy(),
            &api_raw_path.to_string_lossy(),
            &frozen_prepared_path.to_string_lossy(),
            &api_prepared_path.to_string_lossy(),
            &report_path.to_string_lossy(),
            &window.split,
            &window.start.to_rfc3339_opts(SecondsFormat::Secs, false),
            &window.end.to_rfc3339_opts(SecondsFormat::Secs, false),
        ])
        .output()?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(std::io::Error::other(format!(
            "python prepare/compare failed: {}",
            stderr.trim()
        ))
        .into());
    }

    Ok(serde_json::from_slice(&output.stdout)?)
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

#[derive(Debug, Deserialize)]
struct BybitMatrixResponse {
    #[serde(rename = "retCode")]
    ret_code: i64,
    #[serde(rename = "retMsg")]
    ret_msg: String,
    result: BybitMatrixResult,
}

#[derive(Debug, Deserialize)]
struct BybitMatrixResult {
    list: Vec<Vec<String>>,
}

#[derive(Debug, Deserialize)]
struct BybitFundingResponse {
    #[serde(rename = "retCode")]
    ret_code: i64,
    #[serde(rename = "retMsg")]
    ret_msg: String,
    result: BybitFundingResult,
}

#[derive(Debug, Deserialize)]
struct BybitFundingResult {
    list: Vec<BybitFundingEntry>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct BybitFundingEntry {
    funding_rate: String,
    funding_rate_timestamp: String,
}
