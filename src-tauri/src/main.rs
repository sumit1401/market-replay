// Prevents an additional console window on Windows in release, DO NOT REMOVE!!
#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

mod market_engine;

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use tauri::ipc::Channel;
use tauri::State;

use market_engine::{
    compute_smas, find_patterns, find_pivots, load, Candle, DatasetInfo, HistoryResponse,
    LoadedData, MarketEngine, ReplayTick, StructureParams, Timeframe, TimeframeUpdate,
};

// ---------------------------------------------------------------------------
// Application state
// ---------------------------------------------------------------------------

struct AppState {
    /// Loaded dataset (minute + daily frames, resampled candles).
    data: RwLock<Option<LoadedData>>,
    /// Structure params shared with the running replay task; hot-swappable.
    params: Arc<Mutex<StructureParams>>,
    /// Pause flag observed by the replay loop each iteration.
    paused: Arc<AtomicBool>,
    /// Stop flag; when set the loop sends a final finished tick and exits.
    stop: Arc<AtomicBool>,
    /// Playback speed (bars/sec basis). Stored as f64 bits in an atomic-friendly Mutex.
    speed: Arc<Mutex<f64>>,
    /// Whether a replay task is currently running.
    replay_running: Arc<AtomicBool>,
    /// Monotonic sequence generator for ticks.
    seq: Arc<AtomicU64>,
}

impl Default for AppState {
    fn default() -> Self {
        AppState {
            data: RwLock::new(None),
            params: Arc::new(Mutex::new(StructureParams::default())),
            paused: Arc::new(AtomicBool::new(false)),
            stop: Arc::new(AtomicBool::new(false)),
            speed: Arc::new(Mutex::new(60.0)),
            replay_running: Arc::new(AtomicBool::new(false)),
            seq: Arc::new(AtomicU64::new(0)),
        }
    }
}

// ---------------------------------------------------------------------------
// Commands
// ---------------------------------------------------------------------------

#[tauri::command]
async fn load_data(
    minute_path: String,
    daily_path: String,
    state: State<'_, AppState>,
) -> Result<DatasetInfo, String> {
    // Polars reads are blocking; run on the blocking pool so we don't stall the
    // async runtime. LoadedData holds Polars frames (not Send-across-await safe
    // in general) so we materialize fully here and store behind the lock.
    let loaded = tokio::task::spawn_blocking(move || load(&minute_path, &daily_path))
        .await
        .map_err(|e| format!("Load task join error: {e}"))??;

    let info = loaded.info.clone();
    {
        let mut guard = state.data.write().map_err(|_| "state lock poisoned".to_string())?;
        *guard = Some(loaded);
    }
    Ok(info)
}

#[tauri::command]
fn get_history(
    timeframe: String,
    end_ts: i64,
    max_bars: usize,
    params: StructureParams,
    state: State<'_, AppState>,
) -> Result<HistoryResponse, String> {
    let tf = Timeframe::from_label(&timeframe)
        .ok_or_else(|| format!("Unknown timeframe '{}'", timeframe))?;

    let guard = state.data.read().map_err(|_| "state lock poisoned".to_string())?;
    let data = guard.as_ref().ok_or_else(|| "No data loaded".to_string())?;

    let all = data.candles_for(tf);

    // Candles with t < end_ts, take the last `max_bars`.
    let filtered: Vec<Candle> = all.iter().copied().filter(|c| c.t < end_ts).collect();
    let start = filtered.len().saturating_sub(max_bars);
    let candles: Vec<Candle> = filtered[start..].to_vec();

    let sma_series = compute_smas(&candles, &params.sma_lengths);
    let pivots = find_pivots(&candles, params.pivot_lookback);
    let patterns = find_patterns(&candles, &params);

    Ok(HistoryResponse {
        candles,
        sma_series,
        pivots,
        patterns,
    })
}

#[tauri::command]
async fn start_replay(
    start_ts: i64,
    speed: f64,
    params: StructureParams,
    on_tick: Channel<ReplayTick>,
    state: State<'_, AppState>,
) -> Result<(), String> {
    // Reject if a replay is already running.
    if state.replay_running.load(Ordering::SeqCst) {
        return Err("Replay already running; stop it first".into());
    }

    // Pre-extract the minute candles and seed a fresh engine before spawning so
    // we never hold non-Send Polars types across an await point.
    let (minute_candles, engine) = {
        let guard = state.data.read().map_err(|_| "state lock poisoned".to_string())?;
        let data = guard.as_ref().ok_or_else(|| "No data loaded".to_string())?;

        let minute_candles: Vec<Candle> = data
            .candles_for(Timeframe::M1)
            .iter()
            .copied()
            .filter(|c| c.t >= start_ts)
            .collect();

        let mut engine = MarketEngine::new(&params);
        engine.seed(data, start_ts, &params);
        (minute_candles, engine)
    };

    // Reset control flags and publish incoming params/speed.
    state.paused.store(false, Ordering::SeqCst);
    state.stop.store(false, Ordering::SeqCst);
    {
        let mut p = state.params.lock().map_err(|_| "params lock poisoned".to_string())?;
        *p = params;
    }
    {
        let mut s = state.speed.lock().map_err(|_| "speed lock poisoned".to_string())?;
        *s = if speed > 0.0 { speed } else { 1.0 };
    }
    state.replay_running.store(true, Ordering::SeqCst);

    // Clone the shared handles the task needs.
    let paused = state.paused.clone();
    let stop = state.stop.clone();
    let speed_h = state.speed.clone();
    let params_h = state.params.clone();
    let running = state.replay_running.clone();
    let seq_h = state.seq.clone();

    let mut engine = engine;

    tokio::spawn(async move {
        for minute in minute_candles.into_iter() {
            // Stop requested -> emit finished and exit.
            if stop.load(Ordering::SeqCst) {
                break;
            }

            // Honor pause without busy-spinning.
            while paused.load(Ordering::SeqCst) {
                if stop.load(Ordering::SeqCst) {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
            if stop.load(Ordering::SeqCst) {
                break;
            }

            // Snapshot current params + speed (hot-swappable).
            let cur_params = {
                match params_h.lock() {
                    Ok(g) => g.clone(),
                    Err(_) => StructureParams::default(),
                }
            };
            let cur_speed = { speed_h.lock().map(|g| *g).unwrap_or(60.0) };

            let updates: Vec<TimeframeUpdate> = engine.ingest_minute(minute, &cur_params);

            let seq = seq_h.fetch_add(1, Ordering::SeqCst);
            let tick = ReplayTick {
                seq,
                minute_timestamp: minute.t,
                updates,
                finished: false,
            };

            if on_tick.send(tick).is_err() {
                // Frontend channel closed; stop the task.
                break;
            }

            // Pace: one 1m bar per (60 / speed) seconds; clamp to >= 5ms.
            let secs = if cur_speed > 0.0 { 60.0 / cur_speed } else { 60.0 };
            let mut ms = (secs * 1000.0) as u64;
            if ms < 5 {
                ms = 5;
            }
            tokio::time::sleep(std::time::Duration::from_millis(ms)).await;
        }

        // Final finished tick.
        let seq = seq_h.fetch_add(1, Ordering::SeqCst);
        let _ = on_tick.send(ReplayTick {
            seq,
            minute_timestamp: 0,
            updates: Vec::new(),
            finished: true,
        });

        running.store(false, Ordering::SeqCst);
    });

    Ok(())
}

#[tauri::command]
fn pause_replay(state: State<'_, AppState>) -> Result<(), String> {
    state.paused.store(true, Ordering::SeqCst);
    Ok(())
}

#[tauri::command]
fn resume_replay(state: State<'_, AppState>) -> Result<(), String> {
    state.paused.store(false, Ordering::SeqCst);
    Ok(())
}

#[tauri::command]
fn stop_replay(state: State<'_, AppState>) -> Result<(), String> {
    state.stop.store(true, Ordering::SeqCst);
    state.paused.store(false, Ordering::SeqCst);
    Ok(())
}

#[tauri::command]
fn set_speed(speed: f64, state: State<'_, AppState>) -> Result<(), String> {
    let mut s = state.speed.lock().map_err(|_| "speed lock poisoned".to_string())?;
    *s = if speed > 0.0 { speed } else { 1.0 };
    Ok(())
}

#[tauri::command]
fn update_structure_params(
    params: StructureParams,
    state: State<'_, AppState>,
) -> Result<(), String> {
    let mut p = state.params.lock().map_err(|_| "params lock poisoned".to_string())?;
    *p = params;
    Ok(())
}

fn main() {
    tauri::Builder::default()
        .manage(AppState::default())
        .invoke_handler(tauri::generate_handler![
            load_data,
            get_history,
            start_replay,
            pause_replay,
            resume_replay,
            stop_replay,
            set_speed,
            update_structure_params
        ])
        .run(tauri::generate_context!())
        .expect("error while running tauri application");
}
