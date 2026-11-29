// Chess Fight 3D - online relay server.
// Pairs two players by join code and forwards their presence updates.
const { WebSocketServer, WebSocket } = require('ws');

const PORT = process.env.PORT || 8080;
const wss = new WebSocketServer({ port: PORT });
const rooms = new Map(); // code -> Set of sockets (max 2)
let waiting = null;      // one player waiting for a quick match

const send = (ws, obj) => {
  if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(obj));
};

wss.on('connection', ws => {
  ws.state = {};     // latest merged presence from this player
  ws.members = null; // the room Set this socket belongs to
  ws.code = null;

  ws.on('message', raw => {
    let m;
    try { m = JSON.parse(raw); } catch { return; }

    if (m.type === 'join') {
      if (ws.members) return;
      const code = String(m.room || '').slice(0, 40);
      let set = rooms.get(code);
      if (m.create) {
        if (set) return send(ws, { type: 'error', code: 'taken' });
        set = new Set();
        rooms.set(code, set);
      } else if (!set) {
        return send(ws, { type: 'error', code: 'notfound' });
      }
      if (set.size >= 2) return send(ws, { type: 'error', code: 'full' });
      set.add(ws);
      ws.members = set;
      ws.code = code;
      send(ws, { type: 'joined' });
      if (set.size === 2) {
        // Tell each player about the other, including their current state.
        for (const a of set) for (const b of set) {
          if (a !== b) send(a, { type: 'peer', data: b.state });
        }
      }
    } else if (m.type === 'queue') {
      if (ws.members || ws === waiting) return;
      if (waiting && waiting.readyState === WebSocket.OPEN) {
        const first = waiting;
        waiting = null;
        const code = 'q' + Date.now().toString(36) + Math.random().toString(36).slice(2, 8);
        const set = new Set([first, ws]);
        rooms.set(code, set);
        first.members = ws.members = set;
        first.code = ws.code = code;
        send(first, { type: 'matched', host: true });  // first player is white
        send(ws, { type: 'matched', host: false });
        for (const a of set) for (const b of set) {
          if (a !== b) send(a, { type: 'peer', data: b.state });
        }
      } else {
        waiting = ws;
      }
    } else if (m.type === 'presence' && ws.members && m.data && typeof m.data === 'object') {
      Object.assign(ws.state, m.data);
      for (const o of ws.members) if (o !== ws) send(o, { type: 'presence', data: m.data });
    }
  });

  ws.on('close', () => {
    if (waiting === ws) waiting = null;
    const set = ws.members;
    if (!set) return;
    set.delete(ws);
    for (const o of set) send(o, { type: 'left' });
    if (!set.size) rooms.delete(ws.code);
  });
});

console.log('Chess Fight relay listening on port', PORT);
