const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');
const geoip = require('geoip-lite');

const page = fs.readFileSync(path.join(__dirname, 'public', 'index.html'));
const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
  res.end(page);
});
const wss = new WebSocketServer({ server, maxPayload: 4096 });

const queue = new Set(); // المنتظرون
const reports = new Map(); // ip -> مجموعة المبلّغين
const banned = new Map();  // ip -> وقت انتهاء الحظر
const send = (ws, data) => ws && ws.readyState === 1 && ws.send(JSON.stringify(data));
const online = () => wss.clients.forEach(c => send(c, { type: 'online', count: wss.clients.size }));

function leave(ws) {
  queue.delete(ws);
  if (ws.partner) {
    send(ws.partner, { type: 'left' });
    ws.partner.partner = null;
    ws.partner = null;
  }
}

function find(ws) {
  leave(ws);
  const other = [...queue].find(o => o.readyState === 1 && !ws.blocked.has(o.ip) && !o.blocked.has(ws.ip));
  if (!other) return queue.add(ws);
  queue.delete(other);
  ws.partner = other;
  other.partner = ws;
  send(ws, { type: 'paired', country: other.country });
  send(other, { type: 'paired', country: ws.country });
}

wss.on('connection', (ws, req) => {
  ws.ip = (req.headers['x-forwarded-for'] || req.socket.remoteAddress || '').split(',')[0].trim();
  if (banned.get(ws.ip) > Date.now()) return ws.close();
  ws.country = geoip.lookup(ws.ip)?.country || null;
  ws.blocked = new Set();
  ws.times = [];
  send(ws, { type: 'hello', country: ws.country });
  online();

  ws.on('message', raw => {
    let m;
    try { m = JSON.parse(raw); } catch { return; }
    if (!m) return;
    const now = Date.now();
    ws.times = ws.times.filter(t => now - t < 5000);
    if (ws.times.length >= 10) return; // حد للرسائل المزعجة
    ws.times.push(now);

    if (m.type === 'find') find(ws);
    if (m.type === 'msg' && ws.partner && typeof m.text === 'string') {
      const text = m.text.slice(0, 500).replace(/(https?:\/\/|www\.)\S+/gi, '[رابط محذوف]');
      send(ws.partner, { type: 'msg', text });
    }
    if (m.type === 'report' && ws.partner) {
      const bad = ws.partner.ip;
      ws.blocked.add(bad);
      const by = reports.get(bad) || new Set();
      reports.set(bad, by.add(ws.ip));
      if (by.size >= 3) { banned.set(bad, now + 864e5); reports.delete(bad); ws.partner.close(); }
      leave(ws);
    }
  });
  ws.on('close', () => { leave(ws); online(); });
});

server.listen(process.env.PORT || 3000, () => console.log('http://localhost:' + (process.env.PORT || 3000)));
