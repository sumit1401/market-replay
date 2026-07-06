// ============================================================================
// LOCKED IPC CONTRACT
// The Rust backend (built in parallel) serializes these exact shapes with
// serde in camelCase. Do NOT change field names or casing without coordinating
// with the backend. All timestamps carrying "t"/"Ts" are epoch milliseconds
// (UTC) unless the field name explicitly says seconds.
// ============================================================================

/** A single OHLCV bar. `t` is the bar OPEN time in epoch milliseconds (UTC). */
export interface Candle {
  t: number; // epoch ms, bar open time
  o: number;
  h: number;
  l: number;
  c: number;
  v: number;
}

export type Timeframe = "1m" | "2m" | "5m" | "15m" | "1h" | "1d" | "1w";

/** Tunable parameters for the market-structure engine. */
export interface StructureParams {
  pivotLookback: number;
  smaLengths: number[];
  pinbarWickPct: number;
  pinbarBodyPct: number;
  hammerWickBodyRatio: number;
  hammerUpperWickPct: number;
}

/** A confirmed swing pivot. */
export interface Pivot {
  kind: "high" | "low";
  t: number; // epoch ms of the pivot bar
  price: number;
}

/** A detected candlestick pattern anchored to a bar. */
export interface Pattern {
  kind: "pinbarBull" | "pinbarBear" | "hammer";
  t: number; // epoch ms of the pattern bar
  high: number;
  low: number;
}

/** One SMA value for a given length at a single bar (null while warming up). */
export interface SmaPoint {
  length: number;
  value: number | null;
}

/** Per-timeframe delta emitted on each replay tick. */
export interface TimeframeUpdate {
  timeframe: Timeframe;
  candle: Candle;
  isNewBar: boolean;
  smas: SmaPoint[];
  confirmedPivots: Pivot[];
  patterns: Pattern[];
}

/** A single streamed replay tick (one source minute advanced). */
export interface ReplayTick {
  seq: number;
  minuteTimestamp: number; // epoch ms of the driving minute bar
  updates: TimeframeUpdate[];
  finished: boolean;
}

/** Summary returned after loading the source datasets. */
export interface DatasetInfo {
  minuteRows: number;
  dailyRows: number;
  firstTs: number; // epoch ms of first available bar
  lastTs: number; // epoch ms of last available bar
}

/** A full SMA line (aligned 1:1 with the candle array; null = gap). */
export interface SmaSeries {
  length: number;
  values: (number | null)[];
}

/** Backfill payload used to seed a chart before streaming. */
export interface HistoryResponse {
  candles: Candle[];
  smaSeries: SmaSeries[];
  pivots: Pivot[];
  patterns: Pattern[];
}
