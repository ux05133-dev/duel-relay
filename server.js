// Relay WebSocket New City. peerId 1 = host.
const http = require('http');
const { WebSocketServer, WebSocket } = require('ws');

const PORT = process.env.PORT || 8080;
const MAX_PLAYERS = 16;
// Versi terendah yang boleh main. Bisa diatur lewat variabel MIN_VERSION di Railway.
const MIN_VERSION = process.env.MIN_VERSION || '1.0.0';

const rooms = new Map(); // kode -> { peers: Map(id -> ws), next: number }

function tooOld(v) {
  const a = String(v || '0.0.0').split('.').map(Number);
  const b = MIN_VERSION.split('.').map(Number);
  for (let i = 0; i < 3; i++) {
    if ((a[i] || 0) !== (b[i] || 0)) return (a[i] || 0) < (b[i] || 0);
  }
  return false;
}

function send(ws, data) {
  if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(data));
}

function broadcast(room, data, except) {
  for (const other of room.peers.values()) {
    if (other !== except) send(other, data);
  }
}

function reject(ws, message) {
  send(ws, { type: 'error', message });
  ws.close();
}

function join(ws, msg) {
  if (ws.room) return;
  if (tooOld(msg.v)) return reject(ws, 'Versi lama, silakan update');
  const code = String(msg.room || '').toUpperCase().slice(0, 12);
  if (!code) return reject(ws, 'Kode room kosong');
  let room = rooms.get(code);
  if (!room) {
    room = { peers: new Map(), next: 1 };
    rooms.set(code, room);
  }
  if (room.peers.size >= MAX_PLAYERS) return reject(ws, 'Room penuh');
  const id = room.next++;
  ws.room = code;
  ws.peerId = id;
  room.peers.set(id, ws);
  send(ws, { type: 'joined', peerId: id, room: code, peers: room.peers.size });
  broadcast(room, { type: 'peer_join', peerId: id }, ws);
}

function leave(ws) {
  const room = rooms.get(ws.room);
  if (!room || room.peers.get(ws.peerId) !== ws) return;
  room.peers.delete(ws.peerId);
  broadcast(room, { type: 'peer_leave', peerId: ws.peerId });
  if (ws.peerId === 1) {
    // host keluar: room ditutup
    for (const other of room.peers.values()) other.close();
    rooms.delete(ws.room);
  } else if (room.peers.size === 0) {
    rooms.delete(ws.room);
  }
}

const server = http.createServer((req, res) => {
  if (req.url === '/status') {
    // hanya server umum; kode room pribadi tidak dibocorkan
    const out = {};
    for (const [code, room] of rooms) if (code.startsWith('NEWC-')) out[code] = room.peers.size;
    res.writeHead(200, { 'Content-Type': 'application/json' });
    return res.end(JSON.stringify({ rooms: out }));
  }
  res.writeHead(200, { 'Content-Type': 'text/plain' });
  res.end('relay ok, room aktif: ' + rooms.size);
});

const wss = new WebSocketServer({ server, maxPayload: 64 * 1024 });

wss.on('connection', (ws) => {
  ws.alive = true;
  ws.on('pong', () => { ws.alive = true; });
  ws.on('error', () => {});
  ws.on('close', () => leave(ws));
  ws.on('message', (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw.toString());
    } catch {
      return;
    }
    if (!msg || typeof msg.type !== 'string') return;
    if (msg.type === 'join') return join(ws, msg);
    const room = rooms.get(ws.room);
    if (!room) return;
    msg.from = ws.peerId; // diisi server, tidak bisa dipalsukan client
    broadcast(room, msg, ws);
  });
});

setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.alive) {
      ws.terminate();
      continue;
    }
    ws.alive = false;
    ws.ping();
  }
}, 30000);

server.listen(PORT, () => console.log('relay jalan di port ' + PORT));
