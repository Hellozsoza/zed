# Zed WebAssembly Editor (Experimental)

This branch adds a stripped-down Rust/WebAssembly text editor core (`crates/zed_wasm`) and a Zed-styled browser UI (`web/`) with JSON-RPC 2.0 LSP hooks for **Rust, HTML, JavaScript, CSS, and Python**, plus a `vercel.json` config.

## Build the Rust WASM core locally

```bash
rustup target add wasm32-unknown-unknown
cargo install wasm-pack
wasm-pack build crates/zed_wasm --target web --out-dir ../../web/pkg
```

## Run locally

```bash
python3 -m http.server 8080 --directory web
```

## Deploy to Vercel

Import `Hellozsoza/zed` in Vercel. `vercel.json` serves `web/` directly with `application/wasm` and COOP/COEP headers.
