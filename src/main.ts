// ============================================================================
// main.ts — application wiring for the Tauri market-replay app.
// Creates 7 chart panes, backfills history, streams replay ticks over a
// Channel, and drives all UI controls. Every invoke is guarded; errors surface
// in the status bar.
// ============================================================================

import { invoke, Channel } from "@tauri-apps/api/core";

import { ChartPane, TF_LIST, paneDivId } from "./chartConfig";
import type {
  DatasetInfo,
  HistoryResponse,
  ReplayTick,
  StructureParams,
  Timeframe,
  TimeframeUpdate,
} from "./types";

// ----------------------------------------------------------------------------
// Small DOM helpers (throw early on missing ids so bugs are loud).
// ----------------------------------------------------------------------------
function el<T extends HTMLElement>(id: string): T {
  const node = document.getElementById(id);
  if (!node) throw new Error(`Missing DOM element #${id}`);
  return node as T;
}

// Control references.
const minutePathInput = el<HTMLInputElement>("minute-path");
const dailyPathInput = el<HTMLInputElement>("daily-path");
const btnLoad = el<HTMLButtonElement>("btn-load");
const startDtInput = el<HTMLInputElement>("start-dt");
const speedInput = el<HTMLInputElement>("speed");
const speedLabel = el<HTMLSpanElement>("speed-label");
const btnStart = el<HTMLButtonElement>("btn-start");
const btnPause = el<HTMLButtonElement>("btn-pause");
const btnResume = el<HTMLButtonElement>("btn-resume");
const btnStop = el<HTMLButtonElement>("btn-stop");
const statusSpan = el<HTMLSpanElement>("status");

// Params panel.
const pPivot = el<HTMLInputElement>("p-pivot");
const pSma = el<HTMLInputElement>("p-sma");
const pPinWick = el<HTMLInputElement>("p-pin-wick");
const pPinBody = el<HTMLInputElement>("p-pin-body");
const pHamRatio = el<HTMLInputElement>("p-ham-ratio");
const pHamUpper = el<HTMLInputElement>("p-ham-upper");
const btnApply = el<HTMLButtonElement>("btn-apply");

// ----------------------------------------------------------------------------
// App state.
// ----------------------------------------------------------------------------
const panes = new Map<Timeframe, ChartPane>();

type ReplayState = "idle" | "running" | "paused" | "finished";
let replayState: ReplayState = "idle";
let dataLoaded = false;

// The params last applied (used so mid-replay history reloads stay consistent).
let currentParams: StructureParams = readParamsFromUI();

// How many bars to backfill per timeframe before streaming.
const HISTORY_BARS = 500;

// ----------------------------------------------------------------------------
// Status helpers.
// ----------------------------------------------------------------------------
function setStatus(msg: string, kind: "info" | "ok" | "error" = "info"): void {
  statusSpan.textContent = msg;
  statusSpan.title = msg;
  statusSpan.classList.remove("ok", "error");
  if (kind === "ok") statusSpan.classList.add("ok");
  else if (kind === "error") statusSpan.classList.add("error");
}

function setError(prefix: string, err: unknown): void {
  const detail =
    err instanceof Error ? err.message : typeof err === "string" ? err : String(err);
  setStatus(`${prefix}: ${detail}`, "error");
  // eslint-disable-next-line no-console
  console.error(prefix, err);
}

// ----------------------------------------------------------------------------
// Params parsing / validation.
// ----------------------------------------------------------------------------
export function readParamsFromUI(): StructureParams {
  // Parse the SMA comma list: drop NaN, drop <= 0, de-dupe, sort ascending.
  const smaLengths = Array.from(
    new Set(
      pSma.value
        .split(",")
        .map((s) => parseInt(s.trim(), 10))
        .filter((n) => Number.isFinite(n) && n > 0),
    ),
  ).sort((a, b) => a - b);

  return {
    pivotLookback: Math.max(1, Math.trunc(Number(pPivot.value) || 0)),
    smaLengths,
    pinbarWickPct: clamp01(Number(pPinWick.value)),
    pinbarBodyPct: clamp01(Number(pPinBody.value)),
    hammerWickBodyRatio: Math.max(0, Number(pHamRatio.value) || 0),
    hammerUpperWickPct: clamp01(Number(pHamUpper.value)),
  };
}

function clamp01(v: number): number {
  if (!Number.isFinite(v)) return 0;
  return Math.min(1, Math.max(0, v));
}

/** Returns an error string if params are invalid, else null. */
function validateParams(p: StructureParams): string | null {
  if (p.pivotLookback < 1) return "Pivot lookback must be >= 1";
  if (p.smaLengths.length === 0) return "Provide at least one SMA length";
  if (p.pinbarWickPct <= 0 || p.pinbarWickPct > 1)
    return "Pinbar wick % must be in (0,1]";
  if (p.pinbarBodyPct < 0 || p.pinbarBodyPct > 1)
    return "Pinbar body % must be in [0,1]";
  if (p.hammerWickBodyRatio <= 0) return "Hammer wick/body ratio must be > 0";
  if (p.hammerUpperWickPct < 0 || p.hammerUpperWickPct > 1)
    return "Hammer upper wick % must be in [0,1]";
  return null;
}

// ----------------------------------------------------------------------------
// datetime-local <-> epoch ms.
// The datetime-local control has no timezone. We deliberately interpret it as
// UTC to match the backend, which keys everything off UTC epoch milliseconds.
// ----------------------------------------------------------------------------
function dtLocalToUtcMs(value: string): number | null {
  if (!value) return null;
  // "YYYY-MM-DDTHH:mm" (or with :ss). Append 'Z' so Date.parse treats it as UTC.
  const normalized = value.length === 16 ? `${value}:00Z` : `${value}Z`;
  const ms = Date.parse(normalized);
  return Number.isFinite(ms) ? ms : null;
}

function utcMsToDtLocal(ms: number): string {
  // Produce a "YYYY-MM-DDTHH:mm" string in UTC for the datetime-local value.
  const d = new Date(ms);
  const p = (n: number, w = 2) => String(n).padStart(w, "0");
  return (
    `${d.getUTCFullYear()}-${p(d.getUTCMonth() + 1)}-${p(d.getUTCDate())}` +
    `T${p(d.getUTCHours())}:${p(d.getUTCMinutes())}`
  );
}

// ----------------------------------------------------------------------------
// Button state machine.
// ----------------------------------------------------------------------------
function refreshButtons(): void {
  btnLoad.disabled = replayState === "running" || replayState === "paused";
  btnStart.disabled =
    !dataLoaded || replayState === "running" || replayState === "paused";
  btnPause.disabled = replayState !== "running";
  btnResume.disabled = replayState !== "paused";
  btnStop.disabled = replayState === "idle" || replayState === "finished";
}

// ----------------------------------------------------------------------------
// Coalescing rAF queue — batches all pending ticks into one animation frame to
// avoid backpressure at high replay speeds. Each surface is suspended once per
// frame while its updates are applied.
// ----------------------------------------------------------------------------
const pendingTicks: ReplayTick[] = [];
let rafScheduled = false;

function enqueueTick(tick: ReplayTick): void {
  pendingTicks.push(tick);
  if (!rafScheduled) {
    rafScheduled = true;
    requestAnimationFrame(flushTicks);
  }
}

function flushTicks(): void {
  rafScheduled = false;
  if (pendingTicks.length === 0) return;

  // Drain the queue for this frame.
  const batch = pendingTicks.splice(0, pendingTicks.length);

  // Group updates per timeframe so each surface is suspended exactly once.
  const byTf = new Map<Timeframe, TimeframeUpdate[]>();
  let finished = false;
  let lastMinute = 0;

  for (const tick of batch) {
    if (tick.finished) finished = true;
    if (tick.minuteTimestamp) lastMinute = tick.minuteTimestamp;
    for (const u of tick.updates) {
      let list = byTf.get(u.timeframe);
      if (!list) {
        list = [];
        byTf.set(u.timeframe, list);
      }
      list.push(u);
    }
  }

  for (const [tf, updates] of byTf) {
    const pane = panes.get(tf);
    if (!pane) continue;
    const token = pane.suspendUpdates();
    try {
      for (const u of updates) pane.applyUpdate(u);
    } catch (err) {
      setError(`Render error on ${tf}`, err);
    } finally {
      pane.resumeUpdates(token);
    }
  }

  if (finished) {
    replayState = "finished";
    refreshButtons();
    setStatus("Replay finished.", "ok");
  } else if (replayState === "running" && lastMinute) {
    setStatus(`Replaying… ${utcMsToDtLocal(lastMinute)} UTC`, "info");
  }

  // If more arrived while we rendered, schedule another frame.
  if (pendingTicks.length > 0 && !rafScheduled) {
    rafScheduled = true;
    requestAnimationFrame(flushTicks);
  }
}

// ----------------------------------------------------------------------------
// Load flow.
// ----------------------------------------------------------------------------
async function onLoad(): Promise<void> {
  const minutePath = minutePathInput.value.trim();
  const dailyPath = dailyPathInput.value.trim();
  if (!minutePath || !dailyPath) {
    setStatus("Enter both minute and daily file paths.", "error");
    return;
  }

  setStatus("Loading datasets…", "info");
  btnLoad.disabled = true;
  try {
    const info = await invoke<DatasetInfo>("load_data", {
      minutePath,
      dailyPath,
    });
    dataLoaded = true;

    // Constrain the datetime-local picker to the available range (UTC).
    startDtInput.min = utcMsToDtLocal(info.firstTs);
    startDtInput.max = utcMsToDtLocal(info.lastTs);
    if (!startDtInput.value) startDtInput.value = utcMsToDtLocal(info.firstTs);

    const range = `${utcMsToDtLocal(info.firstTs)} → ${utcMsToDtLocal(info.lastTs)} UTC`;
    setStatus(
      `Loaded ${info.minuteRows.toLocaleString()} min / ` +
        `${info.dailyRows.toLocaleString()} daily rows. ${range}`,
      "ok",
    );
  } catch (err) {
    dataLoaded = false;
    setError("Load failed", err);
  } finally {
    refreshButtons();
  }
}

// ----------------------------------------------------------------------------
// Start flow.
// ----------------------------------------------------------------------------
async function onStart(): Promise<void> {
  if (!dataLoaded) {
    setStatus("Load data first.", "error");
    return;
  }

  // Read fresh from the UI, validate, then persist as the authoritative params
  // used for both this run and any later history reloads.
  const params = readParamsFromUI();
  const perr = validateParams(params);
  if (perr) {
    setStatus(perr, "error");
    return;
  }
  currentParams = params;

  const startTs = dtLocalToUtcMs(startDtInput.value);
  if (startTs == null) {
    setStatus("Pick a valid start date/time.", "error");
    return;
  }

  const speed = Number(speedInput.value) || 1;

  try {
    setStatus("Backfilling history…", "info");

    // Seed every pane with backfill history in parallel.
    await Promise.all(
      TF_LIST.map(async (tf) => {
        const resp = await invoke<HistoryResponse>("get_history", {
          timeframe: tf,
          endTs: startTs,
          maxBars: HISTORY_BARS,
          params: currentParams,
        });
        const pane = panes.get(tf);
        if (pane) pane.setHistory(resp);
      }),
    );

    // Single channel carries every ReplayTick for the run.
    const channel = new Channel<ReplayTick>();
    channel.onmessage = (tick: ReplayTick) => enqueueTick(tick);

    await invoke("start_replay", {
      startTs,
      speed,
      params: currentParams,
      onTick: channel,
    });

    replayState = "running";
    refreshButtons();
    setStatus("Replay started.", "ok");
  } catch (err) {
    replayState = "idle";
    refreshButtons();
    setError("Start failed", err);
  }
}

// ----------------------------------------------------------------------------
// Pause / Resume / Stop.
// ----------------------------------------------------------------------------
async function onPause(): Promise<void> {
  try {
    await invoke("pause_replay");
    replayState = "paused";
    refreshButtons();
    setStatus("Paused.", "info");
  } catch (err) {
    setError("Pause failed", err);
  }
}

async function onResume(): Promise<void> {
  try {
    await invoke("resume_replay");
    replayState = "running";
    refreshButtons();
    setStatus("Resumed.", "info");
  } catch (err) {
    setError("Resume failed", err);
  }
}

async function onStop(): Promise<void> {
  try {
    await invoke("stop_replay");
    replayState = "idle";
    // Drop any queued ticks so a stopped run doesn't keep painting.
    pendingTicks.length = 0;
    refreshButtons();
    setStatus("Stopped.", "info");
  } catch (err) {
    setError("Stop failed", err);
  }
}

// ----------------------------------------------------------------------------
// Speed slider (debounced set_speed).
// ----------------------------------------------------------------------------
let speedDebounce: number | undefined;
function onSpeedInput(): void {
  const speed = Number(speedInput.value) || 1;
  speedLabel.textContent = `${speed}x`;

  if (speedDebounce !== undefined) window.clearTimeout(speedDebounce);
  speedDebounce = window.setTimeout(async () => {
    // Only push to backend while a run is active.
    if (replayState === "running" || replayState === "paused") {
      try {
        await invoke("set_speed", { speed });
        setStatus(`Speed set to ${speed}x.`, "info");
      } catch (err) {
        setError("Set speed failed", err);
      }
    }
  }, 150);
}

// ----------------------------------------------------------------------------
// Apply Live params.
// ----------------------------------------------------------------------------
async function onApplyParams(): Promise<void> {
  const params = readParamsFromUI();
  const perr = validateParams(params);
  if (perr) {
    setStatus(perr, "error");
    return;
  }
  // Persist so any subsequent history reload uses the same params.
  currentParams = params;

  try {
    await invoke("update_structure_params", { params });
    setStatus(
      `Params applied (SMA ${params.smaLengths.join("/")}, ` +
        `pivot n=${params.pivotLookback}).`,
      "ok",
    );
  } catch (err) {
    setError("Apply params failed", err);
  }
}

// ----------------------------------------------------------------------------
// Init.
// ----------------------------------------------------------------------------
async function init(): Promise<void> {
  setStatus("Initializing charts…", "info");
  try {
    // Create all 7 panes concurrently.
    const created = await Promise.all(
      TF_LIST.map((tf) =>
        ChartPane.create(paneDivId(tf), tf, tf).then(
          (pane) => [tf, pane] as const,
        ),
      ),
    );
    for (const [tf, pane] of created) panes.set(tf, pane);
  } catch (err) {
    setError("Chart init failed", err);
    return;
  }

  // Sync the initial speed label + stored params.
  speedLabel.textContent = `${Number(speedInput.value) || 1}x`;
  currentParams = readParamsFromUI();

  // Wire controls.
  btnLoad.addEventListener("click", () => void onLoad());
  btnStart.addEventListener("click", () => void onStart());
  btnPause.addEventListener("click", () => void onPause());
  btnResume.addEventListener("click", () => void onResume());
  btnStop.addEventListener("click", () => void onStop());
  btnApply.addEventListener("click", () => void onApplyParams());
  speedInput.addEventListener("input", onSpeedInput);

  refreshButtons();
  setStatus("Ready. Enter file paths and Load.", "info");
}

// Clean up SciChart surfaces on unload to release wasm memory.
window.addEventListener("beforeunload", () => {
  for (const pane of panes.values()) {
    try {
      pane.delete();
    } catch {
      /* ignore */
    }
  }
});

void init();
