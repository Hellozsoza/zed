import { BrowserLspClient } from "./lsp-worker.js";

const FILES = [
  {
    path: "src/main.rs",
    language: "rust",
    label: "Rust",
    lsp: "rust-analyzer",
    content: `fn main() {\n    let msg = "Hello from Zed WASM";\n    println!("{msg}");\n}\n`,
  },
  {
    path: "web/index.html",
    language: "html",
    label: "HTML",
    lsp: "vscode-html-language-server",
    content: `<!DOCTYPE html>\n<html>\n  <body>\n    <h1>Zed Web</h1>\n  </body>\n</html>\n`,
  },
  {
    path: "web/app.js",
    language: "javascript",
    label: "JavaScript",
    lsp: "typescript-language-server",
    content: `export function greet(name) {\n  return \`Hello, \${name}\`;\n}\n`,
  },
  {
    path: "web/styles.css",
    language: "css",
    label: "CSS",
    lsp: "vscode-css-language-server",
    content: `:root {\n  --accent: #61afef;\n}\n`,
  },
  {
    path: "scripts/tool.py",
    language: "python",
    label: "Python",
    lsp: "pyright",
    content: `def main() -> None:\n    print("Hello from Python")\n\nif __name__ == "__main__":\n    main()\n`,
  },
];

const lspClient = new BrowserLspClient();
let activeIndex = 0;
let wasmEditor = null;

const fileTreeEl = document.getElementById("file-tree");
const tabsEl = document.getElementById("tabs");
const editorEl = document.getElementById("editor");
const gutterEl = document.getElementById("gutter");
const breadcrumbsEl = document.getElementById("breadcrumbs");
const diagnosticsEl = document.getElementById("diagnostics-panel");
const completionsEl = document.getElementById("completions");
const statusLspEl = document.getElementById("status-lsp");
const statusDiagEl = document.getElementById("status-diag");
const statusCursorEl = document.getElementById("status-cursor");
const statusLangEl = document.getElementById("status-lang");
const wasmStatusEl = document.getElementById("wasm-status");
const lspWsInput = document.getElementById("lsp-ws-url");

async function initWasm() {
  try {
    const mod = await import("./pkg/zed_wasm.js");
    await mod.default();
    const f = FILES[activeIndex];
    wasmEditor = new mod.ZedWasmEditor(`file:///${f.path}`, f.language, f.content);
    wasmStatusEl.textContent = "WASM: active";
  } catch (_) {
    wasmStatusEl.textContent = "WASM: fallback (run wasm-pack)";
  }
}

function updateGutter() {
  const lines = editorEl.value.split("\n").length;
  gutterEl.textContent = Array.from({ length: lines }, (_, i) => i + 1).join("\n");
}

function runDiagnostics() {
  const file = FILES[activeIndex];
  let diags = [];
  if (wasmEditor) {
    wasmEditor.update_content(editorEl.value);
    lspClient.sendRaw(wasmEditor.build_did_change_notification());
    diags = JSON.parse(wasmEditor.quick_diagnostics());
  }
  statusDiagEl.textContent = `${diags.length} diagnostic${diags.length === 1 ? "" : "s"}`;
  diagnosticsEl.innerHTML = diags.length
    ? diags.map((d) => `<div class="diag-row">[${d.source}] line ${d.line + 1}: ${d.message}</div>`).join("")
    : `<div style="color: var(--text-muted)">No problems detected in ${file.path}</div>`;
}

function updateCursor() {
  const pos = editorEl.selectionStart || 0;
  const before = editorEl.value.slice(0, pos);
  const line = before.split("\n").length;
  const col = before.length - before.lastIndexOf("\n");
  statusCursorEl.textContent = `${line}:${col}`;
}

function renderChrome() {
  fileTreeEl.innerHTML = FILES.map(
    (f, i) => `<li class="${i === activeIndex ? "active" : ""}" data-idx="${i}">${f.path}</li>`
  ).join("");

  tabsEl.innerHTML = FILES.map(
    (f, i) => `<div class="zed-tab ${i === activeIndex ? "active" : ""}" data-idx="${i}">${f.path.split("/").pop()}</div>`
  ).join("");

  const file = FILES[activeIndex];
  breadcrumbsEl.textContent = file.path.replaceAll("/", " / ");
  statusLangEl.textContent = file.label;
  statusLspEl.textContent = `LSP: ${file.lsp}`;
  editorEl.value = file.content;

  if (wasmEditor) {
    wasmEditor.set_document(`file:///${file.path}`, file.language, file.content);
    lspClient.sendRaw(wasmEditor.build_did_open_notification());
  }

  updateGutter();
  updateCursor();
  runDiagnostics();
}

function selectFile(idx) {
  FILES[activeIndex].content = editorEl.value;
  activeIndex = idx;
  completionsEl.hidden = true;
  renderChrome();
}

fileTreeEl.addEventListener("click", (e) => {
  if (e.target.dataset.idx !== undefined) selectFile(Number(e.target.dataset.idx));
});

tabsEl.addEventListener("click", (e) => {
  if (e.target.dataset.idx !== undefined) selectFile(Number(e.target.dataset.idx));
});

editorEl.addEventListener("input", () => {
  FILES[activeIndex].content = editorEl.value;
  updateGutter();
  updateCursor();
  runDiagnostics();
});

editorEl.addEventListener("scroll", () => {
  gutterEl.scrollTop = editorEl.scrollTop;
});

editorEl.addEventListener("click", updateCursor);
editorEl.addEventListener("keyup", updateCursor);

editorEl.addEventListener("keydown", (e) => {
  if (e.ctrlKey && e.code === "Space") {
    e.preventDefault();
    const file = FILES[activeIndex];
    const items = lspClient.getCompletions(file.language, "");
    completionsEl.innerHTML = items.map((c) => `<div class="completion-item">${c}</div>`).join("");
    completionsEl.hidden = false;
  } else if (e.key === "Escape") {
    completionsEl.hidden = true;
  }
});

completionsEl.addEventListener("click", (e) => {
  if (!e.target.classList.contains("completion-item")) return;
  const insert = e.target.textContent;
  const start = editorEl.selectionStart;
  const end = editorEl.selectionEnd;
  editorEl.value = editorEl.value.slice(0, start) + insert + editorEl.value.slice(end);
  editorEl.selectionStart = editorEl.selectionEnd = start + insert.length;
  completionsEl.hidden = true;
  editorEl.focus();
  updateGutter();
  runDiagnostics();
});

lspWsInput.addEventListener("change", () => lspClient.connect(lspWsInput.value));

initWasm().finally(renderChrome);
