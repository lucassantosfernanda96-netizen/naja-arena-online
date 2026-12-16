// Servidor online do Naja Arena (sem dependências externas).
// Serve o jogo em "/" e cuida das salas via WebSocket.
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

const PORT = process.env.PORT || 3000;
const GAME_FILE = path.join(__dirname, 'naja-arena.html');
const MAX_PER_ROOM = 20;
const MAX_MSG = 32 * 1024;
const TICK_MS = 100;
const GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';

const rooms = new Map(); // nome -> { clients:Set, dirty:boolean }
let nextId = 1;

const server = http.createServer((req, res) => {
  const url = (req.url || '/').split('?')[0];
  if (url === '/health') { res.writeHead(200); res.end('ok'); return; }
  if (url === '/' || url === '/index.html' || url === '/naja-arena.html') {
    fs.readFile(GAME_FILE, (err, data) => {
      if (err) { res.writeHead(500); res.end('naja-arena.html não encontrado'); return; }
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache' });
      res.end(data);
    });
    return;
  }
  res.writeHead(404); res.end('Not found');
});

// ---------- WebSocket mínimo ----------
function frame(opcode, payload) {
  const len = payload.length;
  let head;
  if (len < 126) head = Buffer.from([0x80 | opcode, len]);
  else if (len < 65536) { head = Buffer.alloc(4); head[0] = 0x80 | opcode; head[1] = 126; head.writeUInt16BE(len, 2); }
  else { head = Buffer.alloc(10); head[0] = 0x80 | opcode; head[1] = 127; head.writeBigUInt64BE(BigInt(len), 2); }
  return Buffer.concat([head, payload]);
}

function sendText(c, str) {
  if (c.dead || c.socket.destroyed) return;
  try { c.socket.write(frame(0x1, Buffer.from(str))); } catch (e) { /* ignora */ }
}

function closeClient(c) {
  if (c.dead) return;
  c.dead = true;
  try { c.socket.write(frame(0x8, Buffer.alloc(0))); } catch (e) {}
  try { c.socket.destroy(); } catch (e) {}
  leaveRoom(c);
}

function leaveRoom(c) {
  const r = c.room && rooms.get(c.room);
  if (!r) return;
  r.clients.delete(c);
  r.dirty = true;
  if (r.clients.size === 0) rooms.delete(c.room);
  c.room = null;
}

function onMessage(c, text) {
  let m;
  try { m = JSON.parse(text); } catch (e) { return; }
  if (!m || typeof m !== 'object') return;
  if (m.t === 'join' && !c.room) {
    const name = String(m.room || 'publica').toLowerCase().replace(/[^a-z0-9_-]/g, '').slice(0, 24) || 'publica';
    let r = rooms.get(name);
    if (!r) { r = { clients: new Set(), dirty: false }; rooms.set(name, r); }
    if (r.clients.size >= MAX_PER_ROOM) { sendText(c, JSON.stringify({ t: 'full' })); closeClient(c); return; }
    c.room = name; c.s = null;
    r.clients.add(c); r.dirty = true;
    sendText(c, JSON.stringify({ t: 'hi', id: c.id }));
  } else if (m.t === 'p' && c.room) {
    const s = m.s;
    c.s = (s && typeof s === 'object' && Array.isArray(s.p)) ? s : null;
    const r = rooms.get(c.room);
    if (r) r.dirty = true;
  }
}

function onData(c, chunk) {
  c.buf = Buffer.concat([c.buf, chunk]);
  while (c.buf.length >= 2) {
    const b0 = c.buf[0], b1 = c.buf[1];
    const fin = (b0 & 0x80) !== 0, op = b0 & 0x0f, masked = (b1 & 0x80) !== 0;
    let len = b1 & 0x7f, off = 2;
    if (len === 126) { if (c.buf.length < 4) return; len = c.buf.readUInt16BE(2); off = 4; }
    else if (len === 127) { if (c.buf.length < 10) return; len = Number(c.buf.readBigUInt64BE(2)); off = 10; }
    if (len > MAX_MSG) { closeClient(c); return; }
    const need = off + (masked ? 4 : 0) + len;
    if (c.buf.length < need) return;
    let payload = c.buf.subarray(off + (masked ? 4 : 0), need);
    if (masked) {
      const key = c.buf.subarray(off, off + 4);
      const out = Buffer.alloc(len);
      for (let i = 0; i < len; i++) out[i] = payload[i] ^ key[i & 3];
      payload = out;
    } else payload = Buffer.from(payload);
    c.buf = c.buf.subarray(need);

    if (op === 0x8) { closeClient(c); return; }
    if (op === 0x9) { try { c.socket.write(frame(0xA, payload)); } catch (e) {} continue; }
    if (op === 0xA) { c.alive = true; continue; }
    if (op === 0x1 || op === 0x0) {
      if (op === 0x1) c.frag = [];
      if (!c.frag) continue;
      c.frag.push(payload);
      if (c.frag.reduce((a, b) => a + b.length, 0) > MAX_MSG) { closeClient(c); return; }
      if (fin) { const t = Buffer.concat(c.frag).toString('utf8'); c.frag = null; onMessage(c, t); }
    }
  }
}

server.on('upgrade', (req, socket) => {
  const key = req.headers['sec-websocket-key'];
  if (!key || (req.headers.upgrade || '').toLowerCase() !== 'websocket') { socket.destroy(); return; }
  const accept = crypto.createHash('sha1').update(key + GUID).digest('base64');
  socket.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + accept + '\r\n\r\n');
  socket.setNoDelay(true);
  const c = { id: String(nextId++), socket, buf: Buffer.alloc(0), room: null, s: null, alive: true, dead: false, frag: null };
  socket.on('data', d => onData(c, d));
  socket.on('close', () => { c.dead = true; leaveRoom(c); });
  socket.on('error', () => { c.dead = true; leaveRoom(c); socket.destroy(); });
});

// Envia o estado dos outros jogadores para cada cliente
setInterval(() => {
  for (const r of rooms.values()) {
    if (!r.dirty) continue;
    r.dirty = false;
    const list = [...r.clients];
    for (const c of list) {
      const peers = [];
      for (const o of list) if (o !== c && o.s) peers.push({ id: o.id, s: o.s });
      sendText(c, JSON.stringify({ t: 'peers', peers }));
    }
  }
}, TICK_MS);

// Derruba conexões mortas (aba congelada, sinal perdido)
setInterval(() => {
  for (const r of [...rooms.values()]) {
    for (const c of [...r.clients]) {
      if (!c.alive) { closeClient(c); continue; }
      c.alive = false;
      try { c.socket.write(frame(0x9, Buffer.alloc(0))); } catch (e) {}
    }
  }
}, 25000);

server.listen(PORT, () => console.log('Naja Arena online na porta ' + PORT));
