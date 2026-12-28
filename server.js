const http = require('http'), fs = require('fs'), path = require('path');
const { WebSocketServer } = require('ws');
const page = fs.readFileSync(path.join(__dirname, 'index.html'));
const server = http.createServer((req, res) => {
  if (req.url.split('?')[0] !== '/') { res.writeHead(404); return res.end('Not found'); }
  res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
  res.end(page);
});
const wss = new WebSocketServer({ server, maxPayload: 4096 });
const waiting = new Set();
const send = (ws, data) => ws && ws.readyState === 1 && ws.send(JSON.stringify(data));
const online = () => wss.clients.forEach(c => send(c, { type: 'online', count: wss.clients.size }));

function leave(ws) {
  waiting.delete(ws);
  const p = ws.partner;
  if (!p) return;
  ws.partner = p.partner = null;
  send(p, { type: 'left' });
}
function find(ws) {
  leave(ws);
  for (const other of waiting) {
    if (other.readyState !== 1 || ws.blocked.has(other.id) || other.blocked.has(ws.id)) continue;
    waiting.delete(other);
    ws.partner = other; other.partner = ws;
    send(ws, { type: 'matched' }); send(other, { type: 'matched' });
    return;
  }
  waiting.add(ws);
  send(ws, { type: 'waiting' });
}
let nextId = 1;
wss.on('connection', ws => {
  Object.assign(ws, { id: nextId++, partner: null, blocked: new Set(), alive: true, hits: [] });
  ws.on('error', () => {});
  ws.on('pong', () => ws.alive = true);
  ws.on('message', raw => {
    const now = Date.now();
    ws.hits = ws.hits.filter(t => now - t < 5000);
    if (ws.hits.length >= 20) return send(ws, { type: 'slow' });
    ws.hits.push(now);
    let m; try { m = JSON.parse(raw); } catch { return; }
    if (!m) return;
    if (m.type === 'find') find(ws);
    else if (m.type === 'stop') { leave(ws); send(ws, { type: 'stopped' }); }
    else if (m.type === 'block' && ws.partner) { ws.blocked.add(ws.partner.id); find(ws); }
    else if (m.type === 'msg' && ws.partner && typeof m.text === 'string') {
      const text = m.text.trim().slice(0, 500);
      if (text) { send(ws.partner, { type: 'msg', text }); send(ws, { type: 'sent', text }); }
    }
  });
  ws.on('close', () => { leave(ws); online(); });
  online();
});
setInterval(() => wss.clients.forEach(ws => {
  if (!ws.alive) return ws.terminate();
  ws.alive = false; ws.ping();
}), 30000);
server.listen(process.env.PORT || 3000, () => console.log('NCWU Strangers running'));
