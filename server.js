const http = require('http');
const fs = require('fs');
const path = require('path');
const WebSocket = require('ws');
const QRCode = require('qrcode');

const PORT = process.env.PORT || 10000;
const indexPath = path.join(__dirname, 'index.html');

const server = http.createServer(async (req, res) => {
  try {
    const url = new URL(req.url, `http://${req.headers.host}`);
    if (url.pathname === '/qr') {
      const text = url.searchParams.get('text') || `https://${req.headers.host}`;
      const png = await QRCode.toBuffer(text, { width: 500, margin: 2 });
      res.writeHead(200, { 'Content-Type': 'image/png', 'Cache-Control': 'no-store' });
      return res.end(png);
    }
    if (url.pathname === '/' || url.pathname === '/index.html') {
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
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
const rooms = new Map();
function peers(room){ if(!rooms.has(room)) rooms.set(room,new Set()); return rooms.get(room); }
function send(ws,obj){ if(ws.readyState===WebSocket.OPEN) ws.send(JSON.stringify(obj)); }
function broadcast(room, sender, obj){ for(const client of peers(room)) if(client!==sender) send(client,obj); }

wss.on('connection', ws => {
  ws.room = null;
  ws.on('message', raw => {
    let msg; try { msg = JSON.parse(raw.toString()); } catch { return; }
    if (msg.type === 'join' && msg.room) {
      ws.room = String(msg.room).toUpperCase();
      const room = peers(ws.room);
      if (room.size >= 2) { send(ws,{type:'room-full'}); return; }
      room.add(ws);
      broadcast(ws.room, ws, {type:'peer-joined', name:msg.name || 'Invitado'});
      return;
    }
    if (!ws.room) return;
    if (['offer','answer','ice'].includes(msg.type)) broadcast(ws.room, ws, msg);
  });
  ws.on('close', () => {
    if (!ws.room) return;
    const set = peers(ws.room); set.delete(ws);
    broadcast(ws.room, ws, {type:'peer-left'});
    if (set.size === 0) rooms.delete(ws.room);
  });
});

server.listen(PORT, '0.0.0.0', () => console.log(`Sala activa en puerto ${PORT}`));
