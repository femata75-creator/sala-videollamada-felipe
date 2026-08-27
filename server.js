const http = require('http');
const fs = require('fs');
const path = require('path');
const WebSocket = require('ws');
const QRCode = require('qrcode');
const crypto = require('crypto');

const PORT = process.env.PORT || 10000;
const indexPath = path.join(__dirname, 'index.html');

const server = http.createServer(async (req, res) => {
  try {
    const url = new URL(req.url, `http://${req.headers.host}`);
    if (url.pathname === '/qr') {
      const text = url.searchParams.get('text') || `https://${req.headers.host}`;
      const png = await QRCode.toBuffer(text, { width: 700, margin: 3 });
      res.writeHead(200, { 'Content-Type': 'image/png', 'Cache-Control': 'no-store' });
      return res.end(png);
    }
    if (url.pathname === '/' || url.pathname === '/asesor' || url.pathname === '/index.html') {
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache' });
      return fs.createReadStream(indexPath).pipe(res);
    }
    res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
    res.end('No encontrado');
  } catch (e) {
    res.writeHead(500, { 'Content-Type': 'text/plain; charset=utf-8' });
    res.end('Error interno');
  }
});

const wss = new WebSocket.Server({ server });
let advisor = null;
const waiting = new Map();
const rooms = new Map();
let activeRoom = null;

function id(prefix='id') { return `${prefix}-${crypto.randomBytes(5).toString('hex')}`; }
function send(ws, obj) { if (ws && ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(obj)); }
function roomSet(room) { if (!rooms.has(room)) rooms.set(room, new Set()); return rooms.get(room); }
function relay(room, sender, msg) {
  const set = rooms.get(room);
  if (!set) return;
  for (const peer of set) if (peer !== sender) send(peer, msg);
}
function queueSnapshot() {
  return [...waiting.entries()].map(([requestId, ws]) => ({ requestId, name: ws.displayName || 'Cliente' }));
}
function pushQueue() { if (advisor) send(advisor, { type: 'queue', clients: queueSnapshot() }); }
function endRoom(room, reason='Llamada terminada.') {
  const set = rooms.get(room);
  if (set) for (const peer of set) { peer.room = null; send(peer, { type: 'session-ended', reason }); }
  rooms.delete(room);
  if (activeRoom === room) activeRoom = null;
  if (advisor) send(advisor, { type: 'availability', busy: false });
}

wss.on('connection', ws => {
  ws.role = null;
  ws.room = null;
  ws.requestId = null;
  ws.displayName = '';

  ws.on('message', raw => {
    let msg;
    try { msg = JSON.parse(raw.toString()); } catch { return; }

    if (msg.type === 'register-advisor') {
      advisor = ws;
      ws.role = 'advisor';
      ws.displayName = 'Felipe Mata';
      send(ws, { type: 'advisor-ready', busy: !!activeRoom });
      pushQueue();
      return;
    }

    if (msg.type === 'request-call') {
      if (ws.requestId || ws.room) return;
      ws.role = 'client';
      ws.displayName = String(msg.name || 'Cliente').trim().slice(0, 80) || 'Cliente';
      ws.requestId = id('sol');
      waiting.set(ws.requestId, ws);
      send(ws, { type: 'request-received', requestId: ws.requestId, advisorOnline: !!advisor });
      pushQueue();
      return;
    }

    if (msg.type === 'cancel-request') {
      if (ws.requestId) waiting.delete(ws.requestId);
      ws.requestId = null;
      send(ws, { type: 'request-cancelled' });
      pushQueue();
      return;
    }

    if (msg.type === 'accept-request' && ws === advisor) {
      if (activeRoom) { send(ws, { type: 'busy' }); return; }
      const client = waiting.get(msg.requestId);
      if (!client || client.readyState !== WebSocket.OPEN) { pushQueue(); return; }
      waiting.delete(msg.requestId);
      client.requestId = null;
      const room = id('llamada');
      activeRoom = room;
      ws.room = room;
      client.room = room;
      roomSet(room).add(ws);
      roomSet(room).add(client);
      send(client, { type: 'session-start', room, peerName: 'Felipe Mata', initiator: false });
      send(ws, { type: 'session-start', room, peerName: client.displayName, initiator: true });
      send(ws, { type: 'availability', busy: true });
      pushQueue();
      return;
    }

    if (msg.type === 'decline-request' && ws === advisor) {
      const client = waiting.get(msg.requestId);
      if (client) {
        waiting.delete(msg.requestId);
        client.requestId = null;
        send(client, { type: 'request-declined' });
      }
      pushQueue();
      return;
    }

    if (['offer', 'answer', 'ice'].includes(msg.type) && ws.room) {
      relay(ws.room, ws, msg);
      return;
    }

    if (msg.type === 'hangup' && ws.room) {
      endRoom(ws.room, 'La videollamada terminó.');
      return;
    }
  });

  ws.on('close', () => {
    if (ws.requestId) waiting.delete(ws.requestId);
    if (ws.room) endRoom(ws.room, 'La otra persona se desconectó.');
    if (ws === advisor) advisor = null;
    pushQueue();
  });
});

server.listen(PORT, '0.0.0.0', () => console.log(`Sala Felipe Mata v3 activa en puerto ${PORT}`));
