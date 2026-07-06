# Market Replay — Multi-Timeframe Trading Replay Desktop App

Tauri 2.0 + Rust (Polars) backend, Vite + Vanilla TypeScript + SciChart.js Community Edition (v5.2.45) frontend.

Streams historical 1-minute OHLCV data as a live replay and renders **seven synchronized charts** (1m, 2m, 5m, 15m, 1h, 1d, 1w) with a parametric market-structure engine: swing pivots, N-SMA arrays, pinbar and hammer detection — all recalculated in Rust and hot-reconfigurable from the UI without restart.

## Project layout

```
market-replay/
├─ index.html                    # Dark trading UI: controls + params panel + 7-chart grid
├─ package.json                  # scichart 5.2.45, @tauri-apps/api ^2, vite, tsc
├─ vite.config.ts                # Port 5173, copies SciChart wasm to served root
├─ tsconfig.json
├─ src/
│  ├─ types.ts                   # Locked IPC contract (mirrors Rust serde types)
│  ├─ chartConfig.ts             # ChartPane: SciChartSurface, CategoryAxis, OhlcDataSeries,
│  │                             #   FastCandlestickRenderableSeries, SMA lines, annotations
│  └─ main.ts                    # Command wiring, Channel<ReplayTick>, rAF tick batching
└─ src-tauri/
   ├─ Cargo.toml                 # tauri 2, polars 0.41, tokio, serde, chrono
   ├─ tauri.conf.json            # Tauri 2.0 schema
   ├─ capabilities/default.json  # core:default capability for main window
   └─ src/
      ├─ main.rs                 # AppState, 8 commands, tokio replay task
      └─ market_engine.rs        # Loading, Polars resampling, MarketEngine rollup state,
                                 #   pivots / SMAs / pinbar / hammer (streaming + batch)
```

## Prerequisites

Rust stable (1.77+) with the MSVC toolchain on Windows, Node.js 18+, and the Tauri 2 system prerequisites (WebView2 is preinstalled on Windows 11). See https://v2.tauri.app/start/prerequisites/ if the build complains.

## Run

```sh
cd market-replay
npm install          # installs scichart 5.2.45 and copies wasm assets via vite plugin
npm run tauri dev    # compiles the Rust backend and opens the app
```

First Rust compile takes a few minutes (Polars is large). Production bundle: `npm run tauri build` (add icons under `src-tauri/icons/` first — `npx tauri icon path/to/icon.png`).

## Data format

Two files, selected by path in the top bar — 1-minute and Daily OHLCV. CSV or Parquet, detected by extension. Required columns:

| column      | type                                             |
|-------------|--------------------------------------------------|
| `timestamp` | ISO-8601 datetime string (CSV) / datetime or epoch-ms int (Parquet) |
| `open` `high` `low` `close` | float                            |
| `volume`    | float                                            |

Timestamps are treated as **UTC**. 2m/5m/15m/1h are resampled from minute data and weekly from daily data at load time via Polars `group_by_dynamic` (left-labeled, left-closed windows; weeks start Monday).

## Using the app

Load the two files, pick a start date/time (UTC) and speed (1–600; 60 ≈ one minute-bar per second), then Start. Each pane backfills 500 bars of history with SMAs, pivots, and patterns, then the Rust engine streams minute bars over a `tauri::ipc::Channel`, rolling each tick into all seven timeframes — in-progress candles update in place, completed bars are appended. Pause/Resume/Stop and the speed slider act immediately. The params panel (pivot lookback n, SMA lengths list, pinbar wick/body thresholds, hammer ratios) applies live via **Apply Live** — the running engine picks the new values up on the next tick.

## Indicator definitions

Swing low: `low[i]` strictly below the lows of the n bars before **and** after (swing high symmetric); streamed pivots confirm n closed bars later. SMA: mean of the last L completed closes (live bar uses the running close), O(1) incremental via rolling sums. Pinbar: `body/range ≤ bodyPct` and the dominant wick `≥ wickPct` of range (bullish = long lower wick, bearish = long upper). Hammer: lower wick ≥ ratio × body, upper wick ≤ maxPct of range, and the low must be the lowest of the previous n bars (structural low); hammer takes precedence over bullish pinbar.

## Notes

The SciChart Community Edition watermark is intentionally retained (`SciChartSurface.UseCommunityLicense()`); charts cap at 5,000 bars per pane (FIFO trim) to bound memory during long replays. If a replay is running, Start is rejected until Stop — one Channel per run.
