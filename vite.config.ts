import { defineConfig } from "vite";
import { viteStaticCopy } from "vite-plugin-static-copy";

// Vite config tuned for Tauri 2.0 + SciChart.js.
// The SciChart wasm/data files are copied to the served root so the engine
// loads them locally (dataUrl "/scichart2d.data", wasmUrl "/scichart2d.wasm").
export default defineConfig({
  // Only expose env vars prefixed with TAURI_ (and the default VITE_) to the client.
  envPrefix: ["VITE_", "TAURI_"],
  // Tauri expects a fixed dev port; fail rather than silently pick another.
  clearScreen: false,
  server: {
    port: 5173,
    strictPort: true,
    host: false,
    watch: {
      // Don't watch the Rust backend source from the frontend dev server.
      ignored: ["**/src-tauri/**"],
    },
  },
  build: {
    // Tauri uses Chromium/WebView2; target modern engines.
    target: "es2020",
    minify: !process.env.TAURI_DEBUG ? "esbuild" : false,
    sourcemap: !!process.env.TAURI_DEBUG,
  },
  plugins: [
    viteStaticCopy({
      targets: [
        {
          src: "node_modules/scichart/_wasm/scichart2d.data",
          dest: ".",
        },
        {
          src: "node_modules/scichart/_wasm/scichart2d.wasm",
          dest: ".",
        },
      ],
    }),
  ],
});
