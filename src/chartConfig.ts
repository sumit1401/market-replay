// ============================================================================
// chartConfig.ts — SciChart.js v5.2.45 setup for the market-replay app.
// One ChartPane per timeframe: candlesticks + SMA lines + pivot/pattern
// annotations, with FIFO memory protection and a category (gapless) X axis.
// ============================================================================

import {
  SciChartSurface,
  CategoryAxis,
  NumericAxis,
  OhlcDataSeries,
  XyDataSeries,
  FastCandlestickRenderableSeries,
  FastLineRenderableSeries,
  BoxAnnotation,
  CustomAnnotation,
  TextAnnotation,
  SciChartJsNavyTheme,
  EAxisAlignment,
  EAutoRange,
  ECoordinateMode,
  EHorizontalAnchorPoint,
  EVerticalAnchorPoint,
  NumberRange,
  SmartDateLabelProvider,
} from "scichart";

import type {
  HistoryResponse,
  Pattern,
  Pivot,
  SmaSeries,
  Timeframe,
  TimeframeUpdate,
} from "./types";

// ----------------------------------------------------------------------------
// Module-level SciChart initialization.
// Community license keeps the watermark (intentionally not removed).
// wasm/data are copied to the served root by vite-plugin-static-copy.
// ----------------------------------------------------------------------------
SciChartSurface.UseCommunityLicense();
SciChartSurface.configure({
  dataUrl: "/scichart2d.data",
  wasmUrl: "/scichart2d.wasm",
});

/** Canonical order of timeframes / panes. */
export const TF_LIST: Timeframe[] = ["1m", "2m", "5m", "15m", "1h", "1d", "1w"];

/** div id for a timeframe (e.g. "1m" -> "chart-1m"). */
export function paneDivId(tf: Timeframe): string {
  return `chart-${tf}`;
}

// Candle colors.
const BRUSH_UP = "#26a69a";
const BRUSH_DOWN = "#ef5350";
const STROKE_UP = "#26a69a";
const STROKE_DOWN = "#ef5350";

// SMA palette — indexed deterministically by SMA length ordering.
const SMA_PALETTE = [
  "#42a5f5", // blue
  "#ab47bc", // purple
  "#ffa726", // orange
  "#ffee58", // yellow
  "#26c6da", // cyan
  "#ec407a", // pink
  "#8d6e63", // brown
  "#90a4ae", // grey
];

// Pattern fill colors (translucent).
const PATTERN_FILL: Record<Pattern["kind"], string> = {
  pinbarBull: "#26a69a33",
  pinbarBear: "#ef535033",
  hammer: "#ffca2833",
};
const PATTERN_STROKE: Record<Pattern["kind"], string> = {
  pinbarBull: "#26a69a",
  pinbarBear: "#ef5350",
  hammer: "#ffca28",
};
const PATTERN_LABEL: Record<Pattern["kind"], string> = {
  pinbarBull: "P▲", // P▲
  pinbarBear: "P▼", // P▼
  hammer: "H",
};

// Rolling cap on retained bars per pane (memory protection during long replays).
const MAX_BARS = 5000;

// ----------------------------------------------------------------------------
// ChartPane
// ----------------------------------------------------------------------------
export class ChartPane {
  readonly timeframe: Timeframe;
  private readonly surface: SciChartSurface;
  private readonly wasmContext: unknown;
  private readonly xAxis: CategoryAxis;
  private readonly yAxis: NumericAxis;
  private readonly ohlc: OhlcDataSeries;
  private readonly candles: FastCandlestickRenderableSeries;

  // SMA length -> series + renderable.
  private readonly smaMap: Map<
    number,
    { series: XyDataSeries; renderable: FastLineRenderableSeries }
  > = new Map();

  // Annotation bookkeeping (FIFO trimmed alongside bars).
  private readonly pivotAnnotations: CustomAnnotation[] = [];
  private readonly patternAnnotations: (BoxAnnotation | TextAnnotation)[] = [];

  // Maps a bar open time (epoch ms) -> its category index in the OhlcDataSeries.
  // Used to resolve annotation x-coordinates on the gapless CategoryAxis.
  private readonly tsToIndex: Map<number, number> = new Map();

  // Number of bars removed from the front so far (index offset into tsToIndex).
  private removedCount = 0;

  private constructor(
    timeframe: Timeframe,
    surface: SciChartSurface,
    wasmContext: unknown,
    xAxis: CategoryAxis,
    yAxis: NumericAxis,
    ohlc: OhlcDataSeries,
    candles: FastCandlestickRenderableSeries,
  ) {
    this.timeframe = timeframe;
    this.surface = surface;
    this.wasmContext = wasmContext;
    this.xAxis = xAxis;
    this.yAxis = yAxis;
    this.ohlc = ohlc;
    this.candles = candles;
  }

  // -- factory ---------------------------------------------------------------
  static async create(
    divId: string,
    _title: string,
    timeframe: Timeframe,
  ): Promise<ChartPane> {
    const { sciChartSurface, wasmContext } = await SciChartSurface.create(
      divId,
      { theme: new SciChartJsNavyTheme() },
    );

    // Gapless financial X axis. CategoryAxis draws bars evenly regardless of
    // real-time gaps (weekends, sessions). We store xValues as epoch SECONDS
    // so the SmartDateLabelProvider can render human dates from the tick data.
    const xAxis = new CategoryAxis(wasmContext, {
      autoRange: EAutoRange.Always,
      drawMajorGridLines: true,
      drawMinorGridLines: false,
      labelProvider: new SmartDateLabelProvider(),
    });

    const yAxis = new NumericAxis(wasmContext, {
      axisAlignment: EAxisAlignment.Right,
      autoRange: EAutoRange.Always,
      growBy: new NumberRange(0.1, 0.1),
      drawMajorGridLines: true,
      drawMinorGridLines: false,
      labelPrecision: 2,
    });

    sciChartSurface.xAxes.add(xAxis);
    sciChartSurface.yAxes.add(yAxis);

    // OHLC data + candlestick renderable.
    // dataIsSortedInX / containsNaN help the engine; we always append in order.
    const ohlc = new OhlcDataSeries(wasmContext, {
      dataIsSortedInX: true,
      dataEvenlySpacedInX: true,
      containsNaN: false,
    });

    const candles = new FastCandlestickRenderableSeries(wasmContext, {
      dataSeries: ohlc,
      strokeThickness: 1,
      brushUp: BRUSH_UP,
      brushDown: BRUSH_DOWN,
      strokeUp: STROKE_UP,
      strokeDown: STROKE_DOWN,
    });
    sciChartSurface.renderableSeries.add(candles);

    return new ChartPane(
      timeframe,
      sciChartSurface,
      wasmContext,
      xAxis,
      yAxis,
      ohlc,
      candles,
    );
  }

  // -- SMA line management ---------------------------------------------------
  private ensureSmaSeries(
    length: number,
    paletteIndex: number,
  ): { series: XyDataSeries; renderable: FastLineRenderableSeries } {
    const existing = this.smaMap.get(length);
    if (existing) return existing;

    const series = new XyDataSeries(this.wasmContext as never, {
      dataSeriesName: `SMA${length}`,
      dataIsSortedInX: true,
      dataEvenlySpacedInX: true,
      containsNaN: true, // gaps rendered as NaN
    });

    const renderable = new FastLineRenderableSeries(this.wasmContext as never, {
      dataSeries: series,
      stroke: SMA_PALETTE[paletteIndex % SMA_PALETTE.length],
      strokeThickness: 1,
      // Render NaN entries as line breaks (gaps) rather than joining across them.
      isDigitalLine: false,
    });
    // drawNaNAs may be exposed as a property in this build; guard defensively.
    (renderable as unknown as { drawNaNAs?: number }).drawNaNAs = 1;

    this.surface.renderableSeries.add(renderable);
    this.smaMap.set(length, { series, renderable });
    return { series, renderable };
  }

  // -- history seed ----------------------------------------------------------
  setHistory(resp: HistoryResponse): void {
    const suspender = this.surface.suspendUpdates();
    try {
      this.clearAll();

      const n = resp.candles.length;
      if (n > 0) {
        const xs = new Array<number>(n);
        const os = new Array<number>(n);
        const hs = new Array<number>(n);
        const ls = new Array<number>(n);
        const cs = new Array<number>(n);

        for (let i = 0; i < n; i++) {
          const cd = resp.candles[i];
          const xSec = cd.t / 1000;
          xs[i] = xSec;
          os[i] = cd.o;
          hs[i] = cd.h;
          ls[i] = cd.l;
          cs[i] = cd.c;
          this.tsToIndex.set(cd.t, i);
        }
        this.ohlc.appendRange(xs, os, hs, ls, cs);
      }

      // Rebuild SMA lines aligned 1:1 with candles (null -> NaN gap).
      // smaSeries order defines palette index.
      resp.smaSeries.forEach((s: SmaSeries, paletteIndex: number) => {
        const { series } = this.ensureSmaSeries(s.length, paletteIndex);
        const count = Math.min(s.values.length, n);
        const xs = new Array<number>(count);
        const ys = new Array<number>(count);
        for (let i = 0; i < count; i++) {
          xs[i] = resp.candles[i].t / 1000;
          const v = s.values[i];
          ys[i] = v == null ? NaN : v;
        }
        series.appendRange(xs, ys);
      });

      // Annotations.
      for (const p of resp.pivots) this.addPivotAnnotation(p);
      for (const pat of resp.patterns) this.addPatternAnnotation(pat);

      this.trimAnnotations();
    } finally {
      this.surface.resume(suspender);
    }
    this.surface.zoomExtents();
  }

  // -- streaming update ------------------------------------------------------
  applyUpdate(u: TimeframeUpdate): void {
    const c = u.candle;
    const xSec = c.t / 1000;

    if (u.isNewBar) {
      this.ohlc.append(xSec, c.o, c.h, c.l, c.c);
      const idx = this.removedCount + this.ohlc.count() - 1;
      this.tsToIndex.set(c.t, idx);

      // Append this bar's SMA values (aligned by index).
      for (const sp of u.smas) {
        const entry = this.smaMap.get(sp.length);
        if (entry) {
          entry.series.append(xSec, sp.value == null ? NaN : sp.value);
        } else {
          // New SMA length appeared mid-stream: create + backfill with NaN so
          // it stays index-aligned with the candle series, then append value.
          const paletteIndex = this.smaMap.size;
          const created = this.ensureSmaSeries(sp.length, paletteIndex);
          const need = this.ohlc.count() - 1;
          if (need > 0) {
            const bx = new Array<number>(need);
            const by = new Array<number>(need);
            for (let i = 0; i < need; i++) {
              bx[i] = this.ohlc.getNativeXValues().get(i);
              by[i] = NaN;
            }
            created.series.appendRange(bx, by);
          }
          created.series.append(xSec, sp.value == null ? NaN : sp.value);
        }
      }
    } else {
      // Update the last (currently forming) bar in place.
      const lastIndex = this.ohlc.count() - 1;
      if (lastIndex >= 0) {
        this.ohlc.update(lastIndex, c.o, c.h, c.l, c.c);
        // Keep the timestamp->index map current for the live bar.
        this.tsToIndex.set(c.t, this.removedCount + lastIndex);

        for (const sp of u.smas) {
          const entry = this.smaMap.get(sp.length);
          if (entry) {
            const smaLast = entry.series.count() - 1;
            if (smaLast >= 0) {
              entry.series.update(smaLast, sp.value == null ? NaN : sp.value);
            } else {
              entry.series.append(xSec, sp.value == null ? NaN : sp.value);
            }
          }
        }
      }
    }

    // New confirmed structure on this update.
    for (const p of u.confirmedPivots) this.addPivotAnnotation(p);
    for (const pat of u.patterns) this.addPatternAnnotation(pat);

    // FIFO trim to protect memory.
    this.enforceBarCap();
    this.trimAnnotations();
  }

  // -- pivot annotation ------------------------------------------------------
  addPivotAnnotation(p: Pivot): void {
    const idx = this.tsToIndex.get(p.t);
    if (idx == null) return; // pivot bar not currently retained
    const x1 = idx - this.removedCount;
    if (x1 < 0) return;

    // Inline SVG triangle. High -> red down-triangle anchored above the bar;
    // low -> green up-triangle anchored below.
    const isHigh = p.kind === "high";
    const color = isHigh ? BRUSH_DOWN : BRUSH_UP;
    const svg = isHigh
      ? `<svg width="14" height="12" xmlns="http://www.w3.org/2000/svg"><polygon points="0,0 14,0 7,12" fill="${color}"/></svg>`
      : `<svg width="14" height="12" xmlns="http://www.w3.org/2000/svg"><polygon points="7,0 14,12 0,12" fill="${color}"/></svg>`;

    const ann = new CustomAnnotation({
      x1,
      y1: p.price,
      xCoordinateMode: ECoordinateMode.DataValue,
      yCoordinateMode: ECoordinateMode.DataValue,
      horizontalAnchorPoint: EHorizontalAnchorPoint.Center,
      // High marker sits ABOVE the bar (anchor its bottom to price);
      // low marker sits BELOW (anchor its top to price).
      verticalAnchorPoint: isHigh
        ? EVerticalAnchorPoint.Bottom
        : EVerticalAnchorPoint.Top,
      svgString: svg,
    });

    this.surface.annotations.add(ann);
    this.pivotAnnotations.push(ann);
  }

  // -- pattern annotation ----------------------------------------------------
  addPatternAnnotation(pat: Pattern): void {
    const idx = this.tsToIndex.get(pat.t);
    if (idx == null) return;
    const cx = idx - this.removedCount;
    if (cx < 0) return;

    const box = new BoxAnnotation({
      x1: cx - 0.4,
      x2: cx + 0.4,
      y1: pat.low,
      y2: pat.high,
      xCoordinateMode: ECoordinateMode.DataValue,
      yCoordinateMode: ECoordinateMode.DataValue,
      fill: PATTERN_FILL[pat.kind],
      stroke: PATTERN_STROKE[pat.kind],
      strokeThickness: 1,
    });
    this.surface.annotations.add(box);
    this.patternAnnotations.push(box);

    const label = new TextAnnotation({
      x1: cx,
      y1: pat.kind === "pinbarBear" ? pat.high : pat.low,
      xCoordinateMode: ECoordinateMode.DataValue,
      yCoordinateMode: ECoordinateMode.DataValue,
      horizontalAnchorPoint: EHorizontalAnchorPoint.Center,
      verticalAnchorPoint:
        pat.kind === "pinbarBear"
          ? EVerticalAnchorPoint.Bottom
          : EVerticalAnchorPoint.Top,
      text: PATTERN_LABEL[pat.kind],
      textColor: PATTERN_STROKE[pat.kind],
      fontSize: 11,
    });
    this.surface.annotations.add(label);
    this.patternAnnotations.push(label);
  }

  // -- FIFO helpers ----------------------------------------------------------
  private enforceBarCap(): void {
    const excess = this.ohlc.count() - MAX_BARS;
    if (excess <= 0) return;

    this.ohlc.removeRange(0, excess);
    for (const { series } of this.smaMap.values()) {
      const rm = Math.min(excess, series.count());
      if (rm > 0) series.removeRange(0, rm);
    }
    this.removedCount += excess;

    // Prune stale timestamp->index entries below the new front.
    for (const [t, i] of this.tsToIndex) {
      if (i < this.removedCount) this.tsToIndex.delete(t);
    }
  }

  /** Remove annotations whose x has scrolled off the retained window. */
  trimAnnotations(): void {
    const frontX = 0; // category coords are always >= 0 after offset subtraction
    const prune = (
      arr: (CustomAnnotation | BoxAnnotation | TextAnnotation)[],
    ) => {
      for (let i = arr.length - 1; i >= 0; i--) {
        const a = arr[i];
        const x = (a as unknown as { x1: number }).x1;
        if (x < frontX - MAX_BARS || x < -1) {
          this.surface.annotations.remove(a as never);
          a.delete?.();
          arr.splice(i, 1);
        }
      }
    };
    prune(this.pivotAnnotations);
    prune(this.patternAnnotations);

    // Hard cap on annotation count to avoid unbounded growth.
    const capList = (
      arr: (CustomAnnotation | BoxAnnotation | TextAnnotation)[],
      cap: number,
    ) => {
      while (arr.length > cap) {
        const a = arr.shift();
        if (a) {
          this.surface.annotations.remove(a as never);
          a.delete?.();
        }
      }
    };
    capList(this.pivotAnnotations, 2000);
    capList(this.patternAnnotations, 4000);
  }

  // -- lifecycle -------------------------------------------------------------
  clearAll(): void {
    this.ohlc.clear();
    for (const { series } of this.smaMap.values()) series.clear();

    for (const a of this.pivotAnnotations) {
      this.surface.annotations.remove(a as never);
      a.delete?.();
    }
    this.pivotAnnotations.length = 0;

    for (const a of this.patternAnnotations) {
      this.surface.annotations.remove(a as never);
      a.delete?.();
    }
    this.patternAnnotations.length = 0;

    this.tsToIndex.clear();
    this.removedCount = 0;
  }

  /** Suspend rendering; returns a token to pass to resumeUpdates. */
  suspendUpdates(): unknown {
    return this.surface.suspendUpdates();
  }

  resumeUpdates(token: unknown): void {
    this.surface.resume(token as never);
  }

  getSurface(): SciChartSurface {
    return this.surface;
  }

  delete(): void {
    this.surface.delete();
  }
}
