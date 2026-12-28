const WebSocket = require("ws");
const PORT = process.env.PORT || 8080;
const wss = new WebSocket.Server({ port: PORT });

const rooms = new Map();

wss.on("connection", (ws) => {
  ws.room = null;
  ws.peerId = 0;

  ws.on("message", (raw) => {
    let msg;
    try { msg = JSON.parse(raw.toString()); } catch { return; }

    if (msg.type === "join") {
      const code = String(msg.room || "").toUpperCase();
      if (!code) return;
      ws.room = code;
      if (!rooms.has(code)) rooms.set(code, new Set());
      const set = rooms.get(code);
      ws.peerId = set.size === 0 ? 1 : (Math.floor(Math.random() * 100000) + 2);
      set.add(ws);
      ws.send(JSON.stringify({ type: "joined", peerId: ws.peerId, room: code, peers: set.size }));
      broadcast(code, { type: "peer_join", peerId: ws.peerId }, ws);
    } else if (ws.room) {
      broadcast(ws.room, { ...msg, from: ws.peerId }, ws);
    }
  });

  ws.on("close", () => {
    if (ws.room && rooms.has(ws.room)) {
      const set = rooms.get(ws.room);
      set.delete(ws);
      broadcast(ws.room, { type: "peer_leave", peerId: ws.peerId }, null);
      if (set.size === 0) rooms.delete(ws.room);
    }
  });
});

function broadcast(room, obj, except) {
  const set = rooms.get(room);
  if (!set) return;
  const data = JSON.stringify(obj);
  for (const c of set) {
    if (c !== except && c.readyState === 1) c.send(data);
  }
}

console.log("Relay jalan di port " + PORT);
