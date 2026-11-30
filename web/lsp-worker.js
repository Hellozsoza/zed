const COMPLETIONS = {
  rust: ["fn ", "let mut ", "struct ", "impl ", "match ", "Result<T, E>", "Option<T>", "println!(\"{}\", );"],
  html: ["<div class=\"\"></div>", "<section></section>", "<script type=\"module\"></script>", "<link rel=\"stylesheet\" href=\"\" />"],
  javascript: ["const ", "async function ", "export default ", "console.log()", "document.querySelector()"],
  css: ["display: flex;", "grid-template-columns:", "background-color:", "border-radius:", "align-items: center;"],
  python: ["def ", "class ", "import ", "if __name__ == \"__main__\":", "return ", "print()"],
};

export class BrowserLspClient {
  constructor() {
    this.ws = null;
    this.wsUrl = "";
  }

  connect(url) {
    if (this.ws) {
      this.ws.close();
      this.ws = null;
    }
    this.wsUrl = url.trim();
    if (!this.wsUrl) return;
    try {
      this.ws = new WebSocket(this.wsUrl);
    } catch (_) {
      this.ws = null;
    }
  }

  sendRaw(jsonRpcPayload) {
    if (this.ws && this.ws.readyState === WebSocket.OPEN) {
      this.ws.send(jsonRpcPayload);
    }
  }

  getCompletions(language, prefix) {
    const items = COMPLETIONS[language] || [];
    if (!prefix) return items;
    const lower = prefix.toLowerCase();
    return items.filter((item) => item.toLowerCase().includes(lower));
  }
}
