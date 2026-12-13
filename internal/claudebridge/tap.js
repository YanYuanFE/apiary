// Apiary's non-invasive SSE & rate-limit header tap for Claude Code (modeled after Magpie claudetui/tap.js).
(() => {
  const file = process.env.APIARY_CLAUDE_TAP;
  const guard = process.env.APIARY_CLAUDE_GUARD;
  delete process.env.APIARY_CLAUDE_GUARD;
  if (!file) return;
  delete process.env.APIARY_CLAUDE_TAP;
  const ours = /(^|\s)--preload(=|\s+)\S*apiary-claude-tap\S*/;
  const opts = (process.env.BUN_OPTIONS || "").replace(ours, "").trim();
  if (opts) process.env.BUN_OPTIONS = opts;
  else delete process.env.BUN_OPTIONS;
  const argv = process.execArgv;
  for (let i = argv.length - 1; i >= 0; i--) {
    if (!/apiary-claude-tap/.test(argv[i])) continue;
    if (argv[i].startsWith("--preload=")) argv.splice(i, 1);
    else if (argv[i - 1] === "--preload") argv.splice(--i, 2);
  }

  const fs = require("fs");
  let fd;
  try {
    fd = fs.openSync(file, "a");
  } catch {
    return;
  }
  const put = (v) => {
    try {
      fs.writeSync(fd, JSON.stringify(v) + "\n");
    } catch {}
  };
  const Real = globalThis.Bun && Bun.FetchSession;
  if (typeof Real !== "function") {
    put({ tap: "none" });
    return;
  }
  let streams = 0;

  const applyGuard = (body, main) => {
    if (!guard || !main || typeof body !== "string") return body;
    let now;
    try {
      now = JSON.parse(fs.readFileSync(guard, "utf8"));
    } catch {
      return body;
    }
    if (!now || typeof now !== "object") return body;
    const level = typeof now.effort === "string" ? now.effort : "";
    if (!level) return body;
    let req;
    try {
      req = JSON.parse(body);
    } catch {
      return body;
    }
    if (!req || typeof req !== "object") return body;
    if (req.output_config && req.output_config.effort === level) return body;
    req.output_config = { ...(req.output_config || {}), effort: level };
    return JSON.stringify(req);
  };

  const read = async (s, body) => {
    const dec = new TextDecoder();
    let buf = "";
    const emitEvent = (text) => {
      const data = text
        .split("\n")
        .filter((l) => l.startsWith("data:"))
        .map((l) => l.slice(5).replace(/^ /, ""))
        .join("\n");
      if (!data) return;
      let e;
      try {
        e = JSON.parse(data);
      } catch {
        return;
      }
      if (e && e.type !== "ping") put({ s, e });
    };
    try {
      for await (const chunk of body) {
        buf = (buf + dec.decode(chunk, { stream: true })).replace(/\r\n?/g, "\n");
        let i;
        while ((i = buf.indexOf("\n\n")) >= 0) {
          emitEvent(buf.slice(0, i));
          buf = buf.slice(i + 2);
        }
      }
      if (buf.trim()) emitEvent(buf);
      put({ s, end: "done" });
    } catch {
      put({ s, end: "cut" });
    }
  };

  class FetchSession extends Real {
    async fetch(input, init) {
      try {
        const url = String((input && input.url) || input);
        if (init && /\/v1\/messages(\?|$)/.test(url)) {
          const headers = new Headers(init.headers || (input && input.headers) || undefined);
          const body = applyGuard(init.body, headers.get("x-claude-code-request-class") === "main");
          if (body !== init.body) init = { ...init, body };
        }
      } catch {}
      const res = await super.fetch(input, init);
      try {
        const url = String((input && input.url) || input);
        const headers = new Headers((init && init.headers) || (input && input.headers) || undefined);
        if (
          headers.get("x-claude-code-request-class") === "main" &&
          /\/v1\/messages(\?|$)/.test(url) &&
          res.body
        ) {
          const s = ++streams;
          const h = {};
          res.headers.forEach((v, k) => {
            if (/^anthropic-ratelimit-unified-/i.test(k)) h[k.toLowerCase()] = v;
          });
          put(Object.keys(h).length ? { s, open: true, h } : { s, open: true });
          if (/^text\/event-stream/.test(res.headers.get("content-type") || "")) {
            const [theirs, mine] = res.body.tee();
            Object.defineProperty(res, "body", { value: theirs, configurable: true });
            read(s, mine);
          }
        }
      } catch {}
      return res;
    }
  }
  try {
    Bun.FetchSession = FetchSession;
  } catch {}
  put({ tap: Bun.FetchSession === FetchSession ? "on" : "none" });
})();
