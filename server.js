// Servidor de sincronización para "Tácticas de Línea".
// Reemplaza a Firebase: guarda salas en memoria y reparte el estado entre los
// dos jugadores conectados a cada una, en tiempo real, vía WebSocket.
//
// No necesita base de datos ni configuración — solo `npm install` y `node server.js`.

const http = require('http');
const WebSocket = require('ws');

const PORT = process.env.PORT || 3000;

// rooms[code] = { state: <último estado de la partida>, clients: Map<ws, 'A'|'B'> }
const rooms = {};

const ROOM_CODE_CHARS = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
function genRoomCode(){
  let code;
  do {
    code = Array.from({ length: 5 }, () => ROOM_CODE_CHARS[Math.floor(Math.random() * ROOM_CODE_CHARS.length)]).join('');
  } while (rooms[code]);
  return code;
}

function send(ws, msg){
  if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(msg));
}

function broadcastToOthers(code, msg, exceptWs){
  const room = rooms[code];
  if (!room) return;
  room.clients.forEach((role, ws) => {
    if (ws !== exceptWs) send(ws, msg);
  });
}

// A plain HTTP server so hosting platforms (Railway, Render, etc.) have
// something to health-check on the root path — the actual game traffic
// travels over the WebSocket upgrade of the same server/port.
const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('Servidor de Tácticas de Línea activo. Salas abiertas: ' + Object.keys(rooms).length + '\n');
});

const wss = new WebSocket.Server({ server });

wss.on('connection', (ws) => {
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });

  let joinedCode = null;
  let myRole = null;

  ws.on('message', (raw) => {
    let msg;
    try { msg = JSON.parse(raw); } catch (e) { return; }

    // Create a brand new room, this connection becomes Player A.
    if (msg.type === 'create') {
      const code = genRoomCode();
      rooms[code] = { state: msg.state, clients: new Map() };
      rooms[code].clients.set(ws, 'A');
      joinedCode = code;
      myRole = 'A';
      send(ws, { type: 'created', code, role: 'A' });
      return;
    }

    // Join an existing room by code, this connection becomes Player B (or
    // reclaims whichever role isn't taken, so a reconnect can resume play).
    // If the client remembers its own previous role (reconnecting after a
    // drop), honor that instead of just handing out whatever's free — a
    // reconnecting Player A must come back as A, not accidentally become B.
    if (msg.type === 'join') {
      const code = (msg.code || '').trim().toUpperCase();
      const room = rooms[code];
      if (!room) { send(ws, { type: 'error', message: 'No se encontró la sala "' + code + '".' }); return; }
      const takenRoles = new Set(room.clients.values());
      let role;
      if (msg.preferredRole && !takenRoles.has(msg.preferredRole)) {
        role = msg.preferredRole;
      } else {
        role = takenRoles.has('B') ? (takenRoles.has('A') ? null : 'A') : 'B';
      }
      if (!role) { send(ws, { type: 'error', message: 'Esa sala ya tiene dos jugadores conectados.' }); return; }
      room.clients.set(ws, role);
      joinedCode = code;
      myRole = role;
      send(ws, { type: 'joined', code, role, state: room.state });
      broadcastToOthers(code, { type: 'peer-status', connected: true }, ws);
      return;
    }

    // Whole-state sync push, same shape as the old Firebase pushRoomState().
    if (msg.type === 'state') {
      const room = rooms[joinedCode];
      if (!room) { send(ws, { type: 'error', message: 'Ya no perteneces a ninguna sala activa — vuelve a unirte.' }); return; }
      room.state = msg.state;
      broadcastToOthers(joinedCode, { type: 'state', state: msg.state }, ws);
      return;
    }

    // Lightweight liveness ping some clients may send in addition to the
    // WebSocket protocol-level ping/pong below — answered immediately.
    if (msg.type === 'ping') { send(ws, { type: 'pong' }); return; }
  });

  ws.on('close', () => {
    if (joinedCode && rooms[joinedCode]) {
      rooms[joinedCode].clients.delete(ws);
      broadcastToOthers(joinedCode, { type: 'peer-status', connected: false }, ws);
      // Keep the room's last state around for a while in case of a
      // reconnect (flaky wifi, laptop sleep, etc.) instead of deleting it
      // the instant a socket drops — then clean up if truly abandoned.
      const codeAtClose = joinedCode;
      setTimeout(() => {
        const room = rooms[codeAtClose];
        if (room && room.clients.size === 0) delete rooms[codeAtClose];
      }, 30 * 60 * 1000);
    }
  });
});

// WebSocket connections can go silently dead (phone locks, wifi drops)
// without ever firing a 'close' event. Ping everyone periodically and drop
// anyone who didn't answer the last ping — this is what lets the SERVER
// notice a dead connection even when the network never told it directly.
setInterval(() => {
  wss.clients.forEach((ws) => {
    if (ws.isAlive === false) return ws.terminate();
    ws.isAlive = false;
    ws.ping();
  });
}, 25000);

server.listen(PORT, () => {
  console.log('Servidor de Tácticas de Línea escuchando en el puerto ' + PORT);
});
