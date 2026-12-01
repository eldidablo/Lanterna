// Lanterna — servidor de salas (relay WebSocket).
// Cada jogador envia a sua presença; o servidor junta a sala e envia a lista a todos ~12x/s.
// Anfitrião = jogador visível que entrou primeiro (passa automaticamente a outro quando sai).
const http = require('http');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 10000;
const MAX_PLAYERS = 8;
const ROOM_TTL = 10 * 60 * 1000; // sala vazia vive 10 min (para voltar a entrar)
const rooms = new Map(); // code -> { members: Map(key -> {ws, p, j, away}), empty: ts|0, dirty }

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'content-type': 'text/plain; charset=utf-8', 'access-control-allow-origin': '*' });
  res.end('lanterna ok ' + rooms.size);
});
const wss = new WebSocketServer({ server, maxPayload: 8 * 1024 });

const clean = (s, n) => String(s || '').replace(/[^a-z0-9]/gi, '').slice(0, n);
function hostOf(room) {
  const cur = room.host && room.members.get(room.host);
  if (cur && cur.ws && !cur.away) return room.host;
  let best = null;
  for (const [k, m] of room.members) if (m.ws && !m.away && (!best || m.j < best.j || (m.j === best.j && k < best.k))) best = { k, j: m.j };
  return best ? best.k : null;
}
function send(ws, o) { try { if (ws && ws.readyState === 1) ws.send(JSON.stringify(o)); } catch (e) {} }

wss.on('connection', (ws) => {
  ws.alive = true;
  ws.on('pong', () => { ws.alive = true; });
  let room = null, code = '', key = '';
  ws.on('message', (raw) => {
    let d; try { d = JSON.parse(raw); } catch (e) { return; }
    if (!d || typeof d !== 'object') return;
    if (d.t === 'join') {
      code = clean(d.room, 8).toLowerCase(); key = clean(d.key, 24);
      if (!code || !key) return send(ws, { t: 'err', e: 'bad' });
      let r = rooms.get(code);
      const live = r && [...r.members.values()].some(m => m.ws);
      if (d.create && live) return send(ws, { t: 'err', e: 'taken' });
      if (!d.create && !d.rejoin && !r) return send(ws, { t: 'err', e: 'noroom' });
      if (!r) { r = { members: new Map(), empty: 0, dirty: true }; rooms.set(code, r); }
      const old = r.members.get(key);
      if (!old && [...r.members.values()].filter(m => m.ws).length >= MAX_PLAYERS) return send(ws, { t: 'err', e: 'full' });
      if (old && old.ws && old.ws !== ws) { try { old.ws.close(); } catch (e) {} }
      r.members.set(key, { ws, p: old ? old.p : {}, j: old ? old.j : Date.now(), away: false });
      r.empty = 0; r.dirty = true; room = r;
      return send(ws, { t: 'joined', code });
    }
    if (!room) return;
    const m = room.members.get(key);
    if (!m || m.ws !== ws) return;
    if (d.t === 'p' && d.p && typeof d.p === 'object') { m.p = d.p; m.away = false; room.dirty = true; }
    else if (d.t === 'away') { m.away = true; room.dirty = true; }
    else if (d.t === 'bye') { room.members.delete(key); room.dirty = true; room = null; try { ws.close(); } catch (e) {} }
  });
  ws.on('close', () => {
    if (!room) return;
    const m = room.members.get(key);
    if (m && m.ws === ws) { m.ws = null; room.dirty = true; }
  });
});

// difusão da sala
setInterval(() => {
  const now = Date.now();
  for (const [code, r] of rooms) {
    const live = [...r.members.values()].some(m => m.ws);
    if (!live) { if (!r.empty) r.empty = now; else if (now - r.empty > ROOM_TTL) { rooms.delete(code); } continue; }
    if (!r.dirty) continue;
    r.dirty = false;
    const host = hostOf(r); r.host = host;
    const list = [];
    for (const [k, m] of r.members) if (m.ws && !m.away) list.push({ peer: k, presence: m.p });
    const msg = JSON.stringify({ t: 'r', host, list });
    for (const m of r.members.values()) if (m.ws && m.ws.readyState === 1) { try { m.ws.send(msg); } catch (e) {} }
  }
}, 80);

// ligações mortas
setInterval(() => {
  for (const ws of wss.clients) { if (!ws.alive) { try { ws.terminate(); } catch (e) {} continue; } ws.alive = false; try { ws.ping(); } catch (e) {} }
}, 10000);

server.listen(PORT, () => console.log('lanterna relay na porta ' + PORT));
