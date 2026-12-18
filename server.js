const http = require("http");
const { WebSocketServer } = require("ws");

const PORT = process.env.PORT || 3000;
const SECRET = process.env.BRIDGE_SECRET || "cloudnas-secret-123";

let espSocket = null;
let nextId = 1;
const pending = new Map();

function sendToEsp(obj) {
  if (espSocket && espSocket.readyState === 1) {
    espSocket.send(JSON.stringify(obj));
  }
}

const server = http.createServer((req, res) => {
  if (req.url === "/_health") {
    res.writeHead(200, { "Content-Type": "text/plain" });
    res.end(espSocket && espSocket.readyState === 1 ? "OK: ESP32 Connected" : "OK: Waiting for ESP32");
    return;
  }

  if (!espSocket || espSocket.readyState !== 1) {
    res.writeHead(503, { "Content-Type": "text/plain" });
    res.end("ESP32-S3 CloudNAS is offline (tunnel not connected)");
    return;
  }

  const id = nextId++;
  if (nextId > 2000000000) nextId = 1;

  const timer = setTimeout(() => {
    if (pending.has(id)) {
      const entry = pending.get(id);
      pending.delete(id);
      if (!entry.res.headersSent) entry.res.writeHead(504, { "Content-Type": "text/plain" });
      entry.res.end("Gateway Timeout");
    }
  }, 120000);

  pending.set(id, { res, timer });

  const fwdHeaders = {};
  for (const k of ["x-auth-token", "content-type", "content-length"]) {
    if (req.headers[k]) fwdHeaders[k] = req.headers[k];
  }

  sendToEsp({ t: "req", id, m: req.method, u: req.url, h: fwdHeaders });

  req.on("data", (chunk) => {
    if (!espSocket || espSocket.readyState !== 1) return;
    const frame = Buffer.allocUnsafe(4 + chunk.length);
    frame.writeUInt32LE(id, 0);
    chunk.copy(frame, 4);
    espSocket.send(frame, { binary: true });
  });

  req.on("end", () => sendToEsp({ t: "req_end", id }));

  res.on("close", () => {
    if (pending.has(id)) {
      clearTimeout(timer);
      pending.delete(id);
      sendToEsp({ t: "req_abort", id });
    }
  });
});

const wss = new WebSocketServer({ noServer: true, maxPayload: 1024 * 1024 });

server.on("upgrade", (req, socket, head) => {
  const url = new URL(req.url, "http://localhost");
  if (url.pathname !== "/_bridge" || url.searchParams.get("secret") !== SECRET) {
    socket.write("HTTP/1.1 401 Unauthorized\r\n\r\n");
    socket.destroy();
    return;
  }
  wss.handleUpgrade(req, socket, head, (ws) => wss.emit("connection", ws));
});

wss.on("connection", (ws) => {
  if (espSocket && espSocket.readyState === 1) espSocket.terminate();
  espSocket = ws;
  ws.isAlive = true;

  ws.on("pong", () => { ws.isAlive = true; });

  ws.on("message", (data, isBinary) => {
    if (!isBinary) {
      let msg;
      try { msg = JSON.parse(data.toString()); } catch { return; }
      const entry = pending.get(msg.id);
      if (!entry) return;

      if (msg.t === "res_start") {
        const hdrs = { "Content-Type": msg.ct || "application/octet-stream" };
        if (msg.cd) hdrs["Content-Disposition"] = msg.cd;
        if (msg.cl) hdrs["Content-Length"] = String(msg.cl);
        entry.res.writeHead(msg.s || 200, hdrs);
      } else if (msg.t === "res_end") {
        clearTimeout(entry.timer);
        pending.delete(msg.id);
        entry.res.end();
      } else if (msg.t === "res_err") {
        clearTimeout(entry.timer);
        pending.delete(msg.id);
        if (!entry.res.headersSent) entry.res.writeHead(502, { "Content-Type": "text/plain" });
        entry.res.end(msg.m || "Bridge error");
      }
    } else if (data.length > 4) {
      const id = data.readUInt32LE(0);
      const entry = pending.get(id);
      if (entry) entry.res.write(data.subarray(4));
    }
  });

  ws.on("close", () => {
    if (espSocket === ws) espSocket = null;
    for (const [id, entry] of pending.entries()) {
      clearTimeout(entry.timer);
      if (!entry.res.headersSent) entry.res.writeHead(502, { "Content-Type": "text/plain" });
      entry.res.end("ESP32 disconnected");
      pending.delete(id);
    }
  });
});

setInterval(() => {
  if (espSocket) {
    if (!espSocket.isAlive) { espSocket.terminate(); espSocket = null; return; }
    espSocket.isAlive = false;
    espSocket.ping();
  }
}, 25000);

server.listen(PORT, () => console.log("Relay listening on port", PORT));
