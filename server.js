// Servidor del juego: sirve index.html y retransmite mensajes entre jugadores de una sala (WebSocket).
// Sin dependencias: el protocolo WebSocket está implementado a mano.
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

const PORT = process.env.PORT || 3000;
const TYPES = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript; charset=utf-8', '.css': 'text/css; charset=utf-8', '.png': 'image/png', '.jpg': 'image/jpeg', '.svg': 'image/svg+xml', '.ico': 'image/x-icon' };
const BLOCKED = ['server.js', 'package.json', 'package-lock.json', 'scores.json'];

const server = http.createServer((req, res) => {
  const urlPath = decodeURIComponent(req.url.split('?')[0]);
  const rel = urlPath === '/' ? 'index.html' : urlPath.replace(/^\/+/, '');
  const file = path.join(__dirname, rel);
  if (!file.startsWith(__dirname) || BLOCKED.includes(path.basename(file))) { res.writeHead(404); return res.end('No encontrado'); }
  fs.readFile(file, (err, data) => {
    if (err) { res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' }); return res.end('No encontrado'); }
    res.writeHead(200, { 'Content-Type': TYPES[path.extname(file)] || 'application/octet-stream' });
    res.end(data);
  });
});

// ---------- WebSocket mínimo ----------
const GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';
function frame(op, payload) {
  const len = payload.length;
  const head = len < 126 ? Buffer.from([0x80 | op, len]) : len < 65536 ? Buffer.from([0x80 | op, 126, len >> 8, len & 255]) : null;
  return Buffer.concat([head, payload]);
}
function wsSend(sock, obj) { if (!sock.destroyed) sock.write(frame(1, Buffer.from(JSON.stringify(obj)))); }

server.on('upgrade', (req, sock) => {
  const key = req.headers['sec-websocket-key'];
  if (!key) return sock.destroy();
  const accept = crypto.createHash('sha1').update(key + GUID).digest('base64');
  sock.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + accept + '\r\n\r\n');
  sock.setNoDelay(true);
  sock.alive = true;
  socks.add(sock);
  wsSend(sock, lbPayload());
  scheduleLb();
  let buf = Buffer.alloc(0), frag = [];
  sock.on('data', (chunk) => {
    buf = Buffer.concat([buf, chunk]);
    while (buf.length >= 2) {
      const fin = buf[0] & 0x80, op = buf[0] & 15, masked = buf[1] & 0x80;
      let len = buf[1] & 127, off = 2;
      if (len === 126) { if (buf.length < 4) return; len = buf.readUInt16BE(2); off = 4; }
      else if (len === 127) { if (buf.length < 10) return; len = Number(buf.readBigUInt64BE(2)); off = 10; }
      if (len > 65536) return sock.destroy();
      if (buf.length < off + (masked ? 4 : 0) + len) return;
      let payload = buf.slice(off + (masked ? 4 : 0), off + (masked ? 4 : 0) + len);
      if (masked) { const m = buf.slice(off, off + 4); payload = Buffer.from(payload.map((b, i) => b ^ m[i & 3])); }
      buf = buf.slice(off + (masked ? 4 : 0) + len);
      if (op === 8) return sock.end(frame(8, Buffer.alloc(0)));
      if (op === 9) { sock.write(frame(10, payload)); continue; }
      if (op === 10) { sock.alive = true; continue; }
      if (op === 1 || op === 2 || op === 0) {
        frag.push(payload);
        if (fin) { const text = Buffer.concat(frag).toString(); frag = []; onMessage(sock, text); }
      }
    }
  });
  sock.on('close', () => onClose(sock));
  sock.on('error', () => sock.destroy());
});

// ---------- Salas, presencia y clasificación ----------
const rooms = new Map();
const socks = new Set();
let nextId = 1;
const COUNTDOWN = +process.env.COUNTDOWN_MS || 15000;
const SC_FILE = path.join(__dirname, 'scores.json');
let scores = {};
try { scores = JSON.parse(fs.readFileSync(SC_FILE, 'utf8')); } catch (e) { scores = {}; }
const saveScores = () => { try { fs.writeFile(SC_FILE, JSON.stringify(scores), () => {}); } catch (e) {} };
const clean = (n) => String(n || 'Jugador').replace(/[<>&"']/g, '').slice(0, 14) || 'Jugador';
const NUM = ['skin', 'eyes', 'shirt', 'shorts', 'hair', 'shoec', 'hatc', 'body', 'tall'];
const STR = ['face', 'style', 'top', 'bot', 'shoe', 'hat', 'glass', 'extra'];
const cleanCfg = (c) => { const o = {}; NUM.forEach((k) => { if (c && Number.isFinite(c[k])) o[k] = c[k]; }); STR.forEach((k) => { if (c && typeof c[k] === 'string') o[k] = c[k].slice(0, 12); }); return o; };
const players = (r) => [...r.players.values()];

function lbPayload() {
  const top = Object.entries(scores).sort((a, b) => b[1] - a[1]).slice(0, 10).map(([name, wins]) => ({ name, wins }));
  const online = [...socks].filter((s) => s.name).slice(0, 60).map((s) => ({ name: s.name, st: s.room ? (s.room.playing ? 'en partida' : s.room.public ? 'sala pública' : 'en sala') : 'en el menú' }));
  const pub = [...rooms.values()].filter((r) => r.public).map((r) => ({ code: r.code, n: r.players.size, playing: !!r.playing }));
  return { t: 'lb', top, online, n: socks.size, rooms: pub };
}
let lbT = null;
function scheduleLb() {
  if (lbT) return;
  lbT = setTimeout(() => { lbT = null; const m = lbPayload(); socks.forEach((s) => wsSend(s, m)); }, 700);
}
function bcastList(r) {
  const msg = { t: 'players', hostId: r.hostId, list: players(r).map((p) => ({ id: p.id, name: p.name, cfg: p.cfg })) };
  players(r).forEach((p) => wsSend(p.sock, msg));
  scheduleLb();
}
function newCode() {
  const L = 'ABCDEFGHJKLMNPQRSTUVWXYZ';
  let c;
  do { c = ''; for (let i = 0; i < 4; i++) c += L[Math.floor(Math.random() * L.length)]; } while (rooms.has(c));
  return c;
}
// Partidas públicas: cuenta atrás automática cuando hay 2 o más jugadores
function pubCheck(r) {
  if (!r.public || !rooms.has(r.code)) return;
  const n = r.players.size;
  if (n >= 2 && !r.playing) {
    if (!r.timer) {
      r.cdEnd = Date.now() + COUNTDOWN;
      r.timer = setTimeout(() => {
        r.timer = null;
        if (r.players.size >= 2 && !r.playing) { const h = r.players.get(r.hostId); if (h) wsSend(h.sock, { t: 'autostart' }); }
      }, COUNTDOWN);
      players(r).forEach((p) => wsSend(p.sock, { t: 'countdown', ms: COUNTDOWN }));
    }
  } else if (r.timer) {
    clearTimeout(r.timer); r.timer = null;
    players(r).forEach((p) => wsSend(p.sock, { t: 'countdown', ms: 0 }));
  }
}
function addPlayer(r, sock, m, host) {
  const id = nextId++;
  r.players.set(id, { id, sock, name: clean(m.name), cfg: cleanCfg(m.cfg) });
  sock.room = r; sock.pid = id; sock.name = clean(m.name);
  if (host) r.hostId = id;
  wsSend(sock, { t: 'room', code: r.code, id, host: !!host, public: !!r.public });
  bcastList(r);
  if (r.timer) wsSend(sock, { t: 'countdown', ms: Math.max(0, r.cdEnd - Date.now()) });
  pubCheck(r);
}
function newRoom(pub) { const r = { code: newCode(), hostId: 0, players: new Map(), public: !!pub, playing: false, timer: null }; rooms.set(r.code, r); return r; }

function onMessage(sock, text) {
  let m; try { m = JSON.parse(text); } catch { return; }
  if (m.t === 'hello') { sock.name = clean(m.name); scheduleLb(); }
  else if (m.t === 'create' && !sock.room) { addPlayer(newRoom(false), sock, m, true); }
  else if (m.t === 'public' && !sock.room) {
    let r = [...rooms.values()].find((x) => x.public && !x.playing && x.players.size < 10);
    if (r) addPlayer(r, sock, m, false); else addPlayer(newRoom(true), sock, m, true);
  }
  else if (m.t === 'join' && !sock.room) {
    const r = rooms.get(String(m.code || '').toUpperCase());
    if (!r) return wsSend(sock, { t: 'err', m: 'Esa sala no existe' });
    if (r.players.size >= 10) return wsSend(sock, { t: 'err', m: 'La sala está llena (máx. 10)' });
    addPlayer(r, sock, m, false);
  }
  else if (m.t === 'msg' && sock.room && m.d) {
    const r = sock.room, out = { t: 'msg', from: sock.pid, d: m.d };
    if (sock.pid === r.hostId && m.d.t === 'start') { r.playing = true; if (r.timer) { clearTimeout(r.timer); r.timer = null; } scheduleLb(); }
    if (m.to === 'host') { const h = r.players.get(r.hostId); if (h) wsSend(h.sock, out); }
    else if (typeof m.to === 'number') { const p = r.players.get(m.to); if (p) wsSend(p.sock, out); }
    else players(r).forEach((p) => { if (p.id !== sock.pid) wsSend(p.sock, out); });
  }
  else if (m.t === 'win' && sock.room) {
    const r = sock.room;
    if (r.public && r.playing && sock.pid === r.hostId) {
      const w = r.players.get(m.id);
      if (w && r.players.size >= 2) { scores[w.name] = (scores[w.name] || 0) + 1; saveScores(); }
      r.playing = false; scheduleLb();
      setTimeout(() => pubCheck(r), 13000);
    }
  }
}
function onClose(sock) {
  socks.delete(sock);
  const r = sock.room; scheduleLb();
  if (!r) return;
  sock.room = null;
  if (sock.pid === r.hostId) {
    if (r.timer) clearTimeout(r.timer);
    players(r).forEach((p) => { if (p.sock !== sock) { wsSend(p.sock, { t: 'closed' }); p.sock.room = null; p.sock.end(); } });
    rooms.delete(r.code);
  } else { r.players.delete(sock.pid); bcastList(r); pubCheck(r); }
}

// Mantiene vivas las conexiones (Render corta las inactivas)
setInterval(() => {
  socks.forEach((s) => { if (!s.alive) return s.destroy(); s.alive = false; s.write(frame(9, Buffer.alloc(0))); });
}, 25000);

server.listen(PORT, '0.0.0.0', () => console.log('Juego en http://localhost:' + PORT));
