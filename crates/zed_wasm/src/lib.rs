use serde::{Deserialize, Serialize};
use wasm_bindgen::prelude::*;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LanguageId {
    Rust,
    Html,
    Javascript,
    Css,
    Python,
}

impl LanguageId {
    pub fn from_str_id(s: &str) -> Self {
        match s.to_lowercase().as_str() {
            "rust" | "rs" => Self::Rust,
            "html" | "htm" => Self::Html,
            "javascript" | "js" => Self::Javascript,
            "css" => Self::Css,
            "python" | "py" => Self::Python,
            _ => Self::Rust,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Rust => "rust",
            Self::Html => "html",
            Self::Javascript => "javascript",
            Self::Css => "css",
            Self::Python => "python",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Position {
    pub line: usize,
    pub character: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Diagnostic {
    pub line: usize,
    pub message: String,
    pub severity: String,
    pub source: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LspRequest {
    pub jsonrpc: String,
    pub id: u64,
    pub method: String,
    pub params: serde_json::Value,
}

#[wasm_bindgen]
pub struct ZedWasmEditor {
    uri: String,
    language: LanguageId,
    content: String,
    version: i32,
    next_request_id: u64,
}

#[wasm_bindgen]
impl ZedWasmEditor {
    #[wasm_bindgen(constructor)]
    pub fn new(uri: &str, language: &str, initial_content: &str) -> Self {
        Self {
            uri: uri.to_string(),
            language: LanguageId::from_str_id(language),
            content: initial_content.to_string(),
            version: 1,
            next_request_id: 1,
        }
    }

    pub fn set_document(&mut self, uri: &str, language: &str, content: &str) {
        self.uri = uri.to_string();
        self.language = LanguageId::from_str_id(language);
        self.content = content.to_string();
        self.version += 1;
    }

    pub fn update_content(&mut self, content: &str) {
        self.content = content.to_string();
        self.version += 1;
    }

    pub fn get_content(&self) -> String {
        self.content.clone()
    }

    pub fn line_count(&self) -> usize {
        self.content.lines().count().max(1)
    }

    pub fn cursor_position(&self, byte_offset: usize) -> String {
        let clamped = byte_offset.min(self.content.len());
        let prefix = &self.content[..clamped];
        let line = prefix.bytes().filter(|&b| b == b'\n').count();
        let character = prefix
            .rsplit('\n')
            .next()
            .map(|s| s.chars().count())
            .unwrap_or(0);
        serde_json::to_string(&Position { line, character }).unwrap_or_else(|_| "{}".into())
    }

    pub fn build_did_open_notification(&self) -> String {
        let payload = serde_json::json!({
            "jsonrpc": "2.0",
            "method": "textDocument/didOpen",
            "params": {
                "textDocument": {
                    "uri": self.uri,
                    "languageId": self.language.as_str(),
                    "version": self.version,
                    "text": self.content
                }
            }
        });
        payload.to_string()
    }

    pub fn build_did_change_notification(&self) -> String {
        let payload = serde_json::json!({
            "jsonrpc": "2.0",
            "method": "textDocument/didChange",
            "params": {
                "textDocument": {
                    "uri": self.uri,
                    "version": self.version
                },
                "contentChanges": [{ "text": self.content }]
            }
        });
        payload.to_string()
    }

    pub fn build_completion_request(&mut self, line: usize, character: usize) -> String {
        let id = self.next_request_id;
        self.next_request_id += 1;
        let req = LspRequest {
            jsonrpc: "2.0".into(),
            id,
            method: "textDocument/completion".into(),
            params: serde_json::json!({
                "textDocument": { "uri": self.uri },
                "position": { "line": line, "character": character }
            }),
        };
        serde_json::to_string(&req).unwrap_or_else(|_| "{}".into())
    }

    pub fn quick_diagnostics(&self) -> String {
        let mut diagnostics = Vec::new();
        for (idx, line) in self.content.lines().enumerate() {
            let trimmed = line.trim();
            match self.language {
                LanguageId::Rust => {
                    if trimmed.contains("unwrap()") {
                        diagnostics.push(Diagnostic {
                            line: idx,
                            message: "Consider handling Result/Option instead of unwrap()".into(),
                            severity: "warning".into(),
                            source: "rust-analyzer-wasm".into(),
                        });
                    }
                }
                LanguageId::Javascript => {
                    if trimmed.starts_with("var ") {
                        diagnostics.push(Diagnostic {
                            line: idx,
                            message: "Prefer 'const' or 'let' over 'var'".into(),
                            severity: "warning".into(),
                            source: "ts-ls-wasm".into(),
                        });
                    }
                }
                LanguageId::Python => {
                    if trimmed.starts_with("except:") {
                        diagnostics.push(Diagnostic {
                            line: idx,
                            message: "Avoid bare 'except:' clause".into(),
                            severity: "warning".into(),
                            source: "pyright-wasm".into(),
                        });
                    }
                }
                LanguageId::Html => {
                    if trimmed.contains("<img ") && !trimmed.contains("alt=") {
                        diagnostics.push(Diagnostic {
                            line: idx,
                            message: "<img> element is missing an alt attribute".into(),
                            severity: "warning".into(),
                            source: "html-ls-wasm".into(),
                        });
                    }
                }
                LanguageId::Css => {
                    if trimmed.contains("!important") {
                        diagnostics.push(Diagnostic {
                            line: idx,
                            message: "Avoid '!important' in CSS rules".into(),
                            severity: "info".into(),
                            source: "css-ls-wasm".into(),
                        });
                    }
                }
            }
        }
        serde_json::to_string(&diagnostics).unwrap_or_else(|_| "[]".into())
    }
}
