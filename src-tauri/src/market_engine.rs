//! Market replay engine: data loading, resampling, incremental streaming
//! aggregation across 7 timeframes, SMA / pivot / candlestick-pattern analytics.
//!
//! All timestamps are epoch **milliseconds** at the **open** of a bar.

use std::collections::VecDeque;

use chrono::{DateTime, Datelike, Duration as ChronoDuration, TimeZone, Utc};
use polars::prelude::*;
use serde::{Deserialize, Serialize};

// ---------------------------------------------------------------------------
// IPC types (LOCKED CONTRACT)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Candle {
    /// epoch ms, bar OPEN time
    pub t: i64,
    pub o: f64,
    pub h: f64,
    pub l: f64,
    pub c: f64,
    pub v: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StructureParams {
    pub pivot_lookback: usize,
    pub sma_lengths: Vec<usize>,
    pub pinbar_wick_pct: f64,
    pub pinbar_body_pct: f64,
    pub hammer_wick_body_ratio: f64,
    pub hammer_upper_wick_pct: f64,
}

impl Default for StructureParams {
    fn default() -> Self {
        StructureParams {
            pivot_lookback: 3,
            sma_lengths: vec![20, 50, 200],
            pinbar_wick_pct: 0.66,
            pinbar_body_pct: 0.33,
            hammer_wick_body_ratio: 2.0,
            hammer_upper_wick_pct: 0.15,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Pivot {
    /// "high" | "low"
    pub kind: String,
    pub t: i64,
    pub price: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Pattern {
    /// "pinbarBull" | "pinbarBear" | "hammer"
    pub kind: String,
    pub t: i64,
    pub high: f64,
    pub low: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SmaPoint {
    pub length: usize,
    pub value: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SmaSeries {
    pub length: usize,
    pub values: Vec<Option<f64>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TimeframeUpdate {
    pub timeframe: String,
    pub candle: Candle,
    pub is_new_bar: bool,
    pub smas: Vec<SmaPoint>,
    pub confirmed_pivots: Vec<Pivot>,
    pub patterns: Vec<Pattern>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReplayTick {
    pub seq: u64,
    pub minute_timestamp: i64,
    pub updates: Vec<TimeframeUpdate>,
    pub finished: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DatasetInfo {
    pub minute_rows: usize,
    pub daily_rows: usize,
    pub first_ts: i64,
    pub last_ts: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HistoryResponse {
    pub candles: Vec<Candle>,
    pub sma_series: Vec<SmaSeries>,
    pub pivots: Vec<Pivot>,
    pub patterns: Vec<Pattern>,
}

// ---------------------------------------------------------------------------
// Timeframe enumeration
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Timeframe {
    M1,
    M2,
    M5,
    M15,
    H1,
    D1,
    W1,
}

impl Timeframe {
    pub const ALL: [Timeframe; 7] = [
        Timeframe::M1,
        Timeframe::M2,
        Timeframe::M5,
        Timeframe::M15,
        Timeframe::H1,
        Timeframe::D1,
        Timeframe::W1,
    ];

    pub fn label(&self) -> &'static str {
        match self {
            Timeframe::M1 => "1m",
            Timeframe::M2 => "2m",
            Timeframe::M5 => "5m",
            Timeframe::M15 => "15m",
            Timeframe::H1 => "1h",
            Timeframe::D1 => "1d",
            Timeframe::W1 => "1w",
        }
    }

    pub fn from_label(s: &str) -> Option<Timeframe> {
        match s {
            "1m" => Some(Timeframe::M1),
            "2m" => Some(Timeframe::M2),
            "5m" => Some(Timeframe::M5),
            "15m" => Some(Timeframe::M15),
            "1h" => Some(Timeframe::H1),
            "1d" => Some(Timeframe::D1),
            "1w" => Some(Timeframe::W1),
            _ => None,
        }
    }

    /// Fixed-size bucket duration in ms for the intraday timeframes.
    /// Returns None for day/week (handled via calendar math).
    fn bucket_ms(&self) -> Option<i64> {
        match self {
            Timeframe::M1 => Some(60_000),
            Timeframe::M2 => Some(2 * 60_000),
            Timeframe::M5 => Some(5 * 60_000),
            Timeframe::M15 => Some(15 * 60_000),
            Timeframe::H1 => Some(60 * 60_000),
            Timeframe::D1 | Timeframe::W1 => None,
        }
    }

    /// Bucket-open timestamp (epoch ms) for a given minute-bar open time `t`.
    pub fn bucket_start(&self, t: i64) -> i64 {
        match self.bucket_ms() {
            Some(b) => (t.div_euclid(b)) * b,
            None => match self {
                Timeframe::D1 => floor_to_utc_day(t),
                Timeframe::W1 => floor_to_utc_monday(t),
                _ => unreachable!(),
            },
        }
    }
}

/// Floor an epoch-ms timestamp to 00:00:00 UTC of that day.
fn floor_to_utc_day(t: i64) -> i64 {
    let dt = ms_to_datetime(t);
    let day_start = Utc
        .with_ymd_and_hms(dt.year(), dt.month(), dt.day(), 0, 0, 0)
        .single()
        .unwrap_or(dt);
    day_start.timestamp_millis()
}

/// Floor an epoch-ms timestamp to Monday 00:00:00 UTC of that ISO week.
fn floor_to_utc_monday(t: i64) -> i64 {
    let dt = ms_to_datetime(t);
    let day_start = Utc
        .with_ymd_and_hms(dt.year(), dt.month(), dt.day(), 0, 0, 0)
        .single()
        .unwrap_or(dt);
    // days since Monday (Mon=0 .. Sun=6)
    let dow = day_start.weekday().num_days_from_monday() as i64;
    (day_start - ChronoDuration::days(dow)).timestamp_millis()
}

fn ms_to_datetime(ms: i64) -> DateTime<Utc> {
    Utc.timestamp_millis_opt(ms).single().unwrap_or_else(|| {
        // Fallback for out-of-range; clamp via seconds.
        Utc.timestamp_opt(ms / 1000, ((ms % 1000) * 1_000_000) as u32)
            .single()
            .unwrap_or_else(Utc::now)
    })
}

// ---------------------------------------------------------------------------
// Loading & resampling with Polars
// ---------------------------------------------------------------------------

/// Loaded, sorted OHLCV frames plus pre-extracted candle vectors for each TF.
pub struct LoadedData {
    pub minute: DataFrame,
    pub daily: DataFrame,
    /// Pre-extracted candles for each of the 7 timeframes (sorted ascending by t).
    pub tf_candles: Vec<(Timeframe, Vec<Candle>)>,
    pub info: DatasetInfo,
}

impl LoadedData {
    pub fn candles_for(&self, tf: Timeframe) -> &[Candle] {
        self.tf_candles
            .iter()
            .find(|(t, _)| *t == tf)
            .map(|(_, v)| v.as_slice())
            .unwrap_or(&[])
    }
}

/// Read a CSV or Parquet file into a normalized OHLCV DataFrame with an
/// Int64 `ts_ms` column (epoch ms), sorted ascending by timestamp.
pub fn read_ohlcv(path: &str) -> Result<DataFrame, String> {
    let lower = path.to_lowercase();
    let df = if lower.ends_with(".parquet") {
        read_parquet_file(path)?
    } else if lower.ends_with(".csv") {
        read_csv_file(path)?
    } else {
        return Err(format!(
            "Unsupported file extension for '{}': expected .csv or .parquet",
            path
        ));
    };

    normalize_frame(df)
}

fn read_csv_file(path: &str) -> Result<DataFrame, String> {
    // Parse the `timestamp` column as datetime during CSV read.
    let df = LazyCsvReader::new(path)
        .with_has_header(true)
        .with_try_parse_dates(true)
        .finish()
        .map_err(|e| format!("CSV open error '{}': {e}", path))?
        .collect()
        .map_err(|e| format!("CSV read error '{}': {e}", path))?;
    Ok(df)
}

fn read_parquet_file(path: &str) -> Result<DataFrame, String> {
    let file = std::fs::File::open(path).map_err(|e| format!("Cannot open '{}': {e}", path))?;
    let df = ParquetReader::new(file)
        .finish()
        .map_err(|e| format!("Parquet read error '{}': {e}", path))?;
    Ok(df)
}

/// Normalize any incoming frame to the canonical schema:
///   ts_ms: Int64 (epoch ms), open/high/low/close/volume: Float64
/// The frame is sorted ascending by ts_ms.
fn normalize_frame(df: DataFrame) -> Result<DataFrame, String> {
    // Required columns
    for c in ["timestamp", "open", "high", "low", "close", "volume"] {
        if df.column(c).is_err() {
            return Err(format!("Missing required column '{}'", c));
        }
    }

    // Convert timestamp -> Int64 epoch ms. Handle Datetime (ms/us/ns), Date,
    // Int64 epoch-ms, or ISO8601 String.
    let ts_series = df
        .column("timestamp")
        .map_err(|e| e.to_string())?
        .clone();

    let ts_ms: Series = timestamp_column_to_ms(&ts_series)?;

    // Cast the OHLCV columns to Float64.
    let mut out = df
        .lazy()
        .select([
            col("open").cast(DataType::Float64),
            col("high").cast(DataType::Float64),
            col("low").cast(DataType::Float64),
            col("close").cast(DataType::Float64),
            col("volume").cast(DataType::Float64),
        ])
        .collect()
        .map_err(|e| format!("Select/cast error: {e}"))?;

    // `ts_ms` is already named "ts_ms" by timestamp_column_to_ms.
    out.with_column(ts_ms)
        .map_err(|e| format!("Attach ts_ms error: {e}"))?;

    // Reorder + sort
    let out = out
        .lazy()
        .select([
            col("ts_ms"),
            col("open"),
            col("high"),
            col("low"),
            col("close"),
            col("volume"),
        ])
        .sort(
            ["ts_ms"],
            SortMultipleOptions::default().with_order_descending(false),
        )
        .drop_nulls(Some(vec![col("ts_ms")]))
        .collect()
        .map_err(|e| format!("Sort error: {e}"))?;

    Ok(out)
}

/// Robustly convert an arbitrary timestamp Series to an Int64 epoch-ms Series
/// named "ts_ms".
fn timestamp_column_to_ms(s: &Series) -> Result<Series, String> {
    let name = "ts_ms";
    match s.dtype() {
        DataType::Datetime(unit, _tz) => {
            // Cast the underlying physical i64 and scale to ms.
            let phys = s
                .cast(&DataType::Int64)
                .map_err(|e| format!("Datetime->Int64 cast error: {e}"))?;
            let ca = phys.i64().map_err(|e| e.to_string())?;
            let scaled: Int64Chunked = match unit {
                TimeUnit::Milliseconds => ca.clone(),
                TimeUnit::Microseconds => ca.apply(|opt| opt.map(|v| v / 1_000)),
                TimeUnit::Nanoseconds => ca.apply(|opt| opt.map(|v| v / 1_000_000)),
            };
            Ok(scaled.into_series().with_name(name))
        }
        DataType::Date => {
            // Date is days since epoch (i32). Convert -> ms.
            let phys = s
                .cast(&DataType::Int64)
                .map_err(|e| format!("Date->Int64 cast error: {e}"))?;
            let ca = phys.i64().map_err(|e| e.to_string())?;
            let scaled = ca.apply(|opt| opt.map(|days| days * 86_400_000));
            Ok(scaled.into_series().with_name(name))
        }
        DataType::Int64 => {
            // Assume already epoch ms.
            Ok(s.clone().with_name(name))
        }
        DataType::Int32 | DataType::UInt32 | DataType::UInt64 | DataType::Float64 => {
            let phys = s
                .cast(&DataType::Int64)
                .map_err(|e| format!("Numeric->Int64 cast error: {e}"))?;
            Ok(phys.with_name(name))
        }
        DataType::String => {
            // Parse ISO8601 datetime strings -> Datetime(ms) -> Int64.
            let parsed = s
                .clone()
                .into_frame()
                .lazy()
                .select([col(s.name())
                    .str()
                    .to_datetime(
                        Some(TimeUnit::Milliseconds),
                        None,
                        StrptimeOptions {
                            format: None,
                            strict: false,
                            exact: true,
                            cache: true,
                        },
                        lit("raise"),
                    )
                    .cast(DataType::Int64)
                    .alias(name)])
                .collect()
                .map_err(|e| format!("String timestamp parse error: {e}"))?;
            let out = parsed
                .column(name)
                .map_err(|e| e.to_string())?
                .clone();
            Ok(out)
        }
        other => Err(format!("Unsupported timestamp dtype: {:?}", other)),
    }
}

/// Resample a normalized minute (or daily) frame into a coarser timeframe using
/// group_by_dynamic. `every` is a Polars duration string e.g. "2m","1w".
/// For weekly we offset the window to Monday.
fn resample(df: &DataFrame, every: &str, weekly: bool) -> Result<DataFrame, String> {
    // group_by_dynamic requires a temporal index column; construct a Datetime(ms)
    // column from ts_ms.
    let with_dt = df
        .clone()
        .lazy()
        .with_column(
            col("ts_ms")
                .cast(DataType::Datetime(TimeUnit::Milliseconds, None))
                .alias("dt"),
        );

    // For weekly windows Polars anchors to the epoch; anchoring to Monday is the
    // default behaviour when using calendar weeks ("1w") because Polars uses the
    // "week starts Monday" convention with offset 0 from the first Monday. We set
    // an explicit offset of "0" and start the window Left/closed Left.
    let opts = DynamicGroupOptions {
        index_column: "dt".into(),
        every: Duration::parse(every),
        period: Duration::parse(every),
        offset: Duration::parse("0"),
        label: Label::Left,
        include_boundaries: false,
        closed_window: ClosedWindow::Left,
        start_by: if weekly {
            StartBy::Monday
        } else {
            StartBy::WindowBound
        },
    };

    let grouped = with_dt
        .group_by_dynamic([], opts)
        .agg([
            col("open").first().alias("open"),
            col("high").max().alias("high"),
            col("low").min().alias("low"),
            col("close").last().alias("close"),
            col("volume").sum().alias("volume"),
        ])
        // dt is the window start (Label::Left) -> convert back to epoch ms
        .with_column(col("dt").cast(DataType::Int64).alias("ts_ms"))
        .select([
            col("ts_ms"),
            col("open"),
            col("high"),
            col("low"),
            col("close"),
            col("volume"),
        ])
        .sort(
            ["ts_ms"],
            SortMultipleOptions::default().with_order_descending(false),
        )
        .collect()
        .map_err(|e| format!("Resample ({}) error: {e}", every))?;

    Ok(grouped)
}

/// Extract candles from a normalized frame (ts_ms + OHLCV).
fn frame_to_candles(df: &DataFrame) -> Result<Vec<Candle>, String> {
    let ts = df.column("ts_ms").map_err(|e| e.to_string())?.i64().map_err(|e| e.to_string())?;
    let o = df.column("open").map_err(|e| e.to_string())?.f64().map_err(|e| e.to_string())?;
    let h = df.column("high").map_err(|e| e.to_string())?.f64().map_err(|e| e.to_string())?;
    let l = df.column("low").map_err(|e| e.to_string())?.f64().map_err(|e| e.to_string())?;
    let c = df.column("close").map_err(|e| e.to_string())?.f64().map_err(|e| e.to_string())?;
    let v = df.column("volume").map_err(|e| e.to_string())?.f64().map_err(|e| e.to_string())?;

    let n = df.height();
    let mut out = Vec::with_capacity(n);
    for i in 0..n {
        match (ts.get(i), o.get(i), h.get(i), l.get(i), c.get(i), v.get(i)) {
            (Some(t), Some(o), Some(h), Some(l), Some(c), Some(v)) => {
                out.push(Candle { t, o, h, l, c, v });
            }
            _ => { /* skip rows with nulls */ }
        }
    }
    Ok(out)
}

/// Full load: read minute + daily frames, resample, extract candles per TF.
pub fn load(minute_path: &str, daily_path: &str) -> Result<LoadedData, String> {
    let minute = read_ohlcv(minute_path)?;
    let daily = read_ohlcv(daily_path)?;

    if minute.height() == 0 {
        return Err("Minute dataset is empty".into());
    }

    // Build resampled frames.
    let m2 = resample(&minute, "2m", false)?;
    let m5 = resample(&minute, "5m", false)?;
    let m15 = resample(&minute, "15m", false)?;
    let h1 = resample(&minute, "1h", false)?;
    let w1 = resample(&daily, "1w", true)?;

    // Extract candle vectors.
    let c_m1 = frame_to_candles(&minute)?;
    let c_m2 = frame_to_candles(&m2)?;
    let c_m5 = frame_to_candles(&m5)?;
    let c_m15 = frame_to_candles(&m15)?;
    let c_h1 = frame_to_candles(&h1)?;
    let c_d1 = frame_to_candles(&daily)?;
    let c_w1 = frame_to_candles(&w1)?;

    let first_ts = c_m1.first().map(|c| c.t).unwrap_or(0);
    let last_ts = c_m1.last().map(|c| c.t).unwrap_or(0);

    let info = DatasetInfo {
        minute_rows: minute.height(),
        daily_rows: daily.height(),
        first_ts,
        last_ts,
    };

    let tf_candles = vec![
        (Timeframe::M1, c_m1),
        (Timeframe::M2, c_m2),
        (Timeframe::M5, c_m5),
        (Timeframe::M15, c_m15),
        (Timeframe::H1, c_h1),
        (Timeframe::D1, c_d1),
        (Timeframe::W1, c_w1),
    ];

    Ok(LoadedData {
        minute,
        daily,
        tf_candles,
        info,
    })
}

// ---------------------------------------------------------------------------
// Batch analytics (used by get_history)
// ---------------------------------------------------------------------------

/// Simple moving averages over the closes of `candles` for each requested
/// length. `values[i]` is None until at least `length` bars exist.
pub fn compute_smas(candles: &[Candle], lengths: &[usize]) -> Vec<SmaSeries> {
    let n = candles.len();
    lengths
        .iter()
        .map(|&length| {
            let mut values: Vec<Option<f64>> = Vec::with_capacity(n);
            if length == 0 {
                values.resize(n, None);
                return SmaSeries { length, values };
            }
            let mut sum = 0.0f64;
            for i in 0..n {
                sum += candles[i].c;
                if i >= length {
                    sum -= candles[i - length].c;
                }
                if i + 1 >= length {
                    values.push(Some(sum / length as f64));
                } else {
                    values.push(None);
                }
            }
            SmaSeries { length, values }
        })
        .collect()
}

/// Batch swing pivot detection with strict inequalities. A bar `i` is a swing
/// low iff its low is strictly less than the lows of the `n` bars on each side;
/// swing high symmetric with highs. Requires `n` bars on both sides.
pub fn find_pivots(candles: &[Candle], n: usize) -> Vec<Pivot> {
    let mut pivots = Vec::new();
    if n == 0 || candles.len() < 2 * n + 1 {
        return pivots;
    }
    for i in n..candles.len() - n {
        let ci = &candles[i];

        // Swing low
        let mut is_low = true;
        for j in (i - n)..i {
            if !(ci.l < candles[j].l) {
                is_low = false;
                break;
            }
        }
        if is_low {
            for j in (i + 1)..=(i + n) {
                if !(ci.l < candles[j].l) {
                    is_low = false;
                    break;
                }
            }
        }
        if is_low {
            pivots.push(Pivot {
                kind: "low".into(),
                t: ci.t,
                price: ci.l,
            });
        }

        // Swing high
        let mut is_high = true;
        for j in (i - n)..i {
            if !(ci.h > candles[j].h) {
                is_high = false;
                break;
            }
        }
        if is_high {
            for j in (i + 1)..=(i + n) {
                if !(ci.h > candles[j].h) {
                    is_high = false;
                    break;
                }
            }
        }
        if is_high {
            pivots.push(Pivot {
                kind: "high".into(),
                t: ci.t,
                price: ci.h,
            });
        }
    }
    pivots
}

/// Evaluate candlestick patterns on a single completed candle. `prior_low` is
/// the lowest low of the previous `pivot_lookback` completed bars on the same
/// timeframe (used for hammer structural-low context); None if unavailable.
/// Returns at most one pattern (hammer preferred over pinbarBull).
pub fn detect_pattern_on(
    candle: &Candle,
    params: &StructureParams,
    prior_low: Option<f64>,
) -> Option<Pattern> {
    let range = candle.h - candle.l;
    if range <= 0.0 {
        return None;
    }
    let raw_body = (candle.c - candle.o).abs();
    let body = raw_body;
    let lower_wick = candle.o.min(candle.c) - candle.l;
    let upper_wick = candle.h - candle.o.max(candle.c);

    let body_ratio = body / range;
    let lower_ratio = lower_wick / range;
    let upper_ratio = upper_wick / range;

    // ---- Hammer (preferred) ----
    // body>0 (or treat as epsilon); large lower wick relative to body; small
    // upper wick; the candle low must be the lowest low of the prior lookback
    // bars (structural low).
    let hbody = if body == 0.0 { 1e-9 } else { body };
    let is_structural_low = match prior_low {
        Some(pl) => candle.l < pl, // strictly lower than all prior lookback lows
        None => false,
    };
    let hammer = lower_wick >= params.hammer_wick_body_ratio * hbody
        && upper_ratio <= params.hammer_upper_wick_pct
        && is_structural_low;
    if hammer {
        return Some(Pattern {
            kind: "hammer".into(),
            t: candle.t,
            high: candle.h,
            low: candle.l,
        });
    }

    // ---- Pinbars ----
    if body_ratio <= params.pinbar_body_pct {
        if lower_ratio >= params.pinbar_wick_pct {
            return Some(Pattern {
                kind: "pinbarBull".into(),
                t: candle.t,
                high: candle.h,
                low: candle.l,
            });
        }
        if upper_ratio >= params.pinbar_wick_pct {
            return Some(Pattern {
                kind: "pinbarBear".into(),
                t: candle.t,
                high: candle.h,
                low: candle.l,
            });
        }
    }

    None
}

/// Batch pattern scan over a slice, respecting hammer structural-low context.
pub fn find_patterns(candles: &[Candle], params: &StructureParams) -> Vec<Pattern> {
    let lb = params.pivot_lookback;
    let mut out = Vec::new();
    for i in 0..candles.len() {
        let prior_low = if lb > 0 && i >= lb {
            let mut m = f64::INFINITY;
            for j in (i - lb)..i {
                m = m.min(candles[j].l);
            }
            Some(m)
        } else {
            None
        };
        if let Some(p) = detect_pattern_on(&candles[i], params, prior_low) {
            out.push(p);
        }
    }
    out
}

// ---------------------------------------------------------------------------
// Streaming engine
// ---------------------------------------------------------------------------

/// Incremental SMA accumulator for a single length.
struct SmaState {
    length: usize,
    window: VecDeque<f64>,
    sum: f64,
}

impl SmaState {
    fn new(length: usize) -> Self {
        SmaState {
            length,
            window: VecDeque::with_capacity(length.max(1)),
            sum: 0.0,
        }
    }

    /// Push a completed bar close; maintains rolling window of last `length`.
    fn push_completed(&mut self, close: f64) {
        if self.length == 0 {
            return;
        }
        self.window.push_back(close);
        self.sum += close;
        if self.window.len() > self.length {
            if let Some(front) = self.window.pop_front() {
                self.sum -= front;
            }
        }
    }

    /// SMA value including a live (in-progress) close, treating it as the newest
    /// bar. Uses last (length-1) completed closes + live close.
    fn live_value(&self, live_close: f64) -> Option<f64> {
        if self.length == 0 {
            return None;
        }
        if self.length == 1 {
            return Some(live_close);
        }
        // Need at least length-1 completed bars.
        if self.window.len() < self.length - 1 {
            return None;
        }
        // Sum of the last (length-1) completed closes.
        let need = self.length - 1;
        let mut s = 0.0;
        // window holds up to `length` completed closes; take the last `need`.
        let start = self.window.len() - need;
        for (idx, val) in self.window.iter().enumerate() {
            if idx >= start {
                s += *val;
            }
        }
        Some((s + live_close) / self.length as f64)
    }
}

/// Per-timeframe streaming aggregation state.
struct TfState {
    tf: Timeframe,
    completed: Vec<Candle>,
    in_progress: Option<Candle>,
    smas: Vec<SmaState>,
    /// t of pivots already emitted (to avoid duplicates).
    emitted_pivots: std::collections::HashSet<i64>,
}

impl TfState {
    fn new(tf: Timeframe, params: &StructureParams) -> Self {
        TfState {
            tf,
            completed: Vec::new(),
            in_progress: None,
            smas: params.sma_lengths.iter().map(|&l| SmaState::new(l)).collect(),
            emitted_pivots: std::collections::HashSet::new(),
        }
    }

    /// Rebuild SMA states from scratch for a new set of lengths, replaying the
    /// completed-bar closes. Used when update_structure_params changes lengths.
    fn rebuild_smas(&mut self, lengths: &[usize]) {
        let current: Vec<usize> = self.smas.iter().map(|s| s.length).collect();
        if current == lengths {
            return;
        }
        let mut new_states: Vec<SmaState> = lengths.iter().map(|&l| SmaState::new(l)).collect();
        for c in &self.completed {
            for s in new_states.iter_mut() {
                s.push_completed(c.c);
            }
        }
        self.smas = new_states;
    }

    /// Live SMA points for the current in-progress bar.
    fn live_smas(&self, live_close: f64) -> Vec<SmaPoint> {
        self.smas
            .iter()
            .map(|s| SmaPoint {
                length: s.length,
                value: s.live_value(live_close),
            })
            .collect()
    }

    /// Lowest low of the previous `lb` completed bars (excluding the given bar
    /// which is at the tail). Returns None if fewer than `lb` prior bars.
    fn prior_low(&self, lb: usize) -> Option<f64> {
        if lb == 0 || self.completed.len() < lb {
            return None;
        }
        let n = self.completed.len();
        let mut m = f64::INFINITY;
        for i in (n - lb)..n {
            m = m.min(self.completed[i].l);
        }
        Some(m)
    }
}

/// The full replay engine holding streaming state for all 7 timeframes.
pub struct MarketEngine {
    states: Vec<TfState>,
}

impl MarketEngine {
    pub fn new(params: &StructureParams) -> Self {
        MarketEngine {
            states: Timeframe::ALL
                .iter()
                .map(|&tf| TfState::new(tf, params))
                .collect(),
        }
    }

    fn state_mut(&mut self, tf: Timeframe) -> &mut TfState {
        self.states.iter_mut().find(|s| s.tf == tf).unwrap()
    }

    /// Seed the engine with warm history strictly before `start_ts`.
    ///
    /// * For each timeframe, all COMPLETED bars with bucket-open t < start_ts and
    ///   whose bucket has fully closed (i.e. next bucket also starts before
    ///   start_ts, OR bar end <= start_ts) are pushed as completed bars so SMA /
    ///   pivot state is warm.
    /// * The partially formed higher-TF bar spanning start_ts is reconstructed
    ///   from minute data between its bucket start and start_ts and set as the
    ///   in-progress bar.
    pub fn seed(&mut self, data: &LoadedData, start_ts: i64, params: &StructureParams) {
        // Ensure SMA states match params.
        for st in self.states.iter_mut() {
            st.rebuild_smas(&params.sma_lengths);
        }

        let minute = data.candles_for(Timeframe::M1);

        for tf in Timeframe::ALL {
            // Use the pre-resampled candles for this timeframe as the source of
            // completed bars.
            let src = data.candles_for(tf);

            // A resampled bar at open time `bt` is "completed" (fully closed) if
            // its entire window lies before start_ts. We approximate window end
            // as the next bucket start; simplest robust rule: the bar is complete
            // iff there exists a later bar whose t <= start_ts, i.e. bt is not the
            // last bucket touched before start_ts. We compute the bucket that
            // contains start_ts and treat that one (and later) as in-progress.
            let containing_bucket = tf.bucket_start(start_ts);

            // Push all completed bars: those with t < containing_bucket.
            {
                let st = self.state_mut(tf);
                for c in src {
                    if c.t < containing_bucket {
                        // update SMA + store completed
                        for s in st.smas.iter_mut() {
                            s.push_completed(c.c);
                        }
                        st.completed.push(*c);
                    } else {
                        break; // src is sorted ascending
                    }
                }
            }

            // Confirm any pivots that are already fully surrounded within the
            // warm history (so subsequent live confirmations don't re-emit).
            self.mark_seeded_pivots(tf, params.pivot_lookback);

            // Reconstruct the in-progress bar for `containing_bucket` from minute
            // data spanning [containing_bucket, start_ts). If none, leave None.
            let mut ip: Option<Candle> = None;
            for m in minute {
                if m.t < containing_bucket {
                    continue;
                }
                if m.t >= start_ts {
                    break;
                }
                match ip.as_mut() {
                    None => {
                        ip = Some(Candle {
                            t: containing_bucket,
                            o: m.o,
                            h: m.h,
                            l: m.l,
                            c: m.c,
                            v: m.v,
                        });
                    }
                    Some(cur) => {
                        cur.h = cur.h.max(m.h);
                        cur.l = cur.l.min(m.l);
                        cur.c = m.c;
                        cur.v += m.v;
                    }
                }
            }
            self.state_mut(tf).in_progress = ip;
        }
    }

    /// Mark all pivots detectable within the currently completed bars as already
    /// emitted (used after seeding so we don't re-confirm historical pivots).
    fn mark_seeded_pivots(&mut self, tf: Timeframe, n: usize) {
        let st = self.state_mut(tf);
        let pivots = find_pivots(&st.completed, n);
        for p in pivots {
            st.emitted_pivots.insert(p.t);
        }
    }

    /// Ingest a single 1-minute candle, updating every timeframe. Returns one
    /// TimeframeUpdate per timeframe that changed (all 7 always change since a
    /// minute always affects the 1m bar and thus is folded into every TF).
    pub fn ingest_minute(
        &mut self,
        minute: Candle,
        params: &StructureParams,
    ) -> Vec<TimeframeUpdate> {
        let mut updates = Vec::with_capacity(Timeframe::ALL.len());
        for tf in Timeframe::ALL {
            // Ensure SMA lengths current (cheap no-op if unchanged).
            self.state_mut(tf).rebuild_smas(&params.sma_lengths);

            let bucket = tf.bucket_start(minute.t);
            let mut is_new_bar = false;
            let mut newly_completed: Option<Candle> = None;

            {
                let st = self.state_mut(tf);
                match st.in_progress.as_mut() {
                    Some(cur) if cur.t == bucket => {
                        // Merge into current bar.
                        cur.h = cur.h.max(minute.h);
                        cur.l = cur.l.min(minute.l);
                        cur.c = minute.c;
                        cur.v += minute.v;
                    }
                    _ => {
                        // Close previous in-progress (if any), start a new one.
                        if let Some(prev) = st.in_progress.take() {
                            newly_completed = Some(prev);
                        }
                        st.in_progress = Some(Candle {
                            t: bucket,
                            o: minute.o,
                            h: minute.h,
                            l: minute.l,
                            c: minute.c,
                            v: minute.v,
                        });
                        is_new_bar = true;
                    }
                }
            }

            // On bar close: push completed, update SMA, detect pattern, check
            // for newly-confirmable pivots.
            let mut patterns: Vec<Pattern> = Vec::new();
            let mut confirmed_pivots: Vec<Pivot> = Vec::new();

            if let Some(done) = newly_completed {
                // Pattern detection uses prior-low context BEFORE pushing `done`.
                let prior_low = self.state_mut(tf).prior_low(params.pivot_lookback);
                if let Some(pat) = detect_pattern_on(&done, params, prior_low) {
                    patterns.push(pat);
                }

                // Update SMA + store completed bar.
                {
                    let st = self.state_mut(tf);
                    for s in st.smas.iter_mut() {
                        s.push_completed(done.c);
                    }
                    st.completed.push(done);
                }

                // Pivot confirmation: a candidate at index (len-1-n) is confirmed
                // now that n bars have closed after it.
                confirmed_pivots = self.check_new_pivots(tf, params.pivot_lookback);
            }

            // Build the update. `candle` is the current in-progress bar (live).
            let (candle, live_smas) = {
                let st = self.state_mut(tf);
                let c = st
                    .in_progress
                    .expect("in_progress must exist after ingest");
                let smas = st.live_smas(c.c);
                (c, smas)
            };

            updates.push(TimeframeUpdate {
                timeframe: tf.label().to_string(),
                candle,
                is_new_bar,
                smas: live_smas,
                confirmed_pivots,
                patterns,
            });
        }
        updates
    }

    /// After a bar closes on `tf`, check whether the candidate pivot at index
    /// (len - 1 - n) is now confirmed (n bars closed on each side) and not yet
    /// emitted. Returns newly confirmed pivots.
    fn check_new_pivots(&mut self, tf: Timeframe, n: usize) -> Vec<Pivot> {
        let st = self.state_mut(tf);
        let mut out = Vec::new();
        if n == 0 {
            return out;
        }
        let len = st.completed.len();
        // Candidate index needs n bars before and n bars after. After pushing a
        // new completed bar, the newest fully-surrounded candidate is at
        // index = len - 1 - n.
        if len < 2 * n + 1 {
            return out;
        }
        let i = len - 1 - n;
        let ci = st.completed[i];

        // Swing low
        let mut is_low = true;
        for j in (i - n)..i {
            if !(ci.l < st.completed[j].l) {
                is_low = false;
                break;
            }
        }
        if is_low {
            for j in (i + 1)..=(i + n) {
                if !(ci.l < st.completed[j].l) {
                    is_low = false;
                    break;
                }
            }
        }
        if is_low && !st.emitted_pivots.contains(&ci.t) {
            st.emitted_pivots.insert(ci.t);
            out.push(Pivot {
                kind: "low".into(),
                t: ci.t,
                price: ci.l,
            });
        }

        // Swing high
        let mut is_high = true;
        for j in (i - n)..i {
            if !(ci.h > st.completed[j].h) {
                is_high = false;
                break;
            }
        }
        if is_high {
            for j in (i + 1)..=(i + n) {
                if !(ci.h > st.completed[j].h) {
                    is_high = false;
                    break;
                }
            }
        }
        if is_high && !st.emitted_pivots.contains(&ci.t) {
            st.emitted_pivots.insert(ci.t);
            out.push(Pivot {
                kind: "high".into(),
                t: ci.t,
                price: ci.h,
            });
        }

        out
    }
}
