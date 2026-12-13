'use strict';

const WebSocket = require('ws');
const PORT = Number(process.env.PORT) || 8080;
const MAX_PAYLOAD = 64 * 1024;
const HEARTBEAT_MS = 30_000;

const wss = new WebSocket.Server({
  port: PORT,
  maxPayload: MAX_PAYLOAD
});

const rooms = new Map();

function send(ws, data) {
  if (ws && ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(data));
  }
}

function broadcast(room, data, exceptId = null) {
  if (!room) return;
  for (const [id, socket] of room.sockets) {
    if (id !== exceptId) send(socket, data);
  }
}

function lobbySnapshot(roomCode, room) {
  const members = {};
  for (const [id, member] of room.members) {
    members[id] = {
      ...member,
      isHost: id === room.hostId
    };
  }

  broadcast(room, {
    type: 'lobby',
    members,
    hostId: room.hostId,
    mode: room.mode || 'br',
    mapIdx: Number.isInteger(room.mapIdx) ? room.mapIdx : 0
  });
}

function cleanText(value, fallback, max = 24) {
  if (typeof value !== 'string') return fallback;
  const result = value
    .replace(/[<>\u0000-\u001f]/g, '')
    .trim()
    .slice(0, max);

  return result || fallback;
}

function validRoomCode(value) {
  const code = cleanText(value, '1234', 16);
  return /^[a-zA-Z0-9_-]+$/.test(code) ? code : '1234';
}

function getRoom(ws) {
  return ws.roomCode ? rooms.get(ws.roomCode) : null;
}

wss.on('connection', (ws) => {
  ws.id = Math.random().toString(36).slice(2, 10);
  ws.roomCode = null;
  ws.isAlive = true;

  ws.on('pong', () => {
    ws.isAlive = true;
  });

  ws.on('message', (raw) => {
    let data;

    try {
      data = JSON.parse(raw.toString());
    } catch {
      send(ws, {
        type: 'error',
        message: 'Некорректный JSON'
      });
      return;
    }

    if (!data || typeof data !== 'object' ||
        typeof data.type !== 'string') return;

    if (data.type === 'join') {
      if (ws.roomCode) return;

      const roomCode = validRoomCode(data.code);
      let room = rooms.get(roomCode);

      if (!room) {
        room = {
          hostId: ws.id,
          members: new Map(),
          sockets: new Map(),
          mode: 'br',
          mapIdx: 0
        };

        rooms.set(roomCode, room);
      }

      ws.roomCode = roomCode;

      room.members.set(ws.id, {
        charId: cleanText(data.charId, 'jax', 40),
        nick: cleanText(data.nick, 'Игрок', 24),
        team: data.team === 'red' ? 'red' : 'blue'
      });

      room.sockets.set(ws.id, ws);

      send(ws, {
        type: 'joined',
        playerId: ws.id,
        isHost: room.hostId === ws.id,
        code: roomCode
      });

      lobbySnapshot(roomCode, room);
      return;
    }

    const room = getRoom(ws);
    if (!room || !room.members.has(ws.id)) return;

    if (data.type === 'lobby_upd') {
      const member = room.members.get(ws.id);

      member.charId = cleanText(
        data.charId, member.charId, 40
      );

      member.nick = cleanText(
        data.nick, member.nick, 24
      );

      member.team = data.team === 'red' ? 'red' : 'blue';

      if (ws.id === room.hostId) {
        if (
          typeof data.mode === 'string' &&
          ['br', 'gems', 'ball', 'boss'].includes(data.mode)
        ) {
          room.mode = data.mode;
        }

        if (
          Number.isInteger(data.mapIdx) &&
          data.mapIdx >= 0 &&
          data.mapIdx <= 20
        ) {
          room.mapIdx = data.mapIdx;
        }
      }

      lobbySnapshot(ws.roomCode, room);
      return;
    }

    switch (data.type) {
      case 'start':
        if (ws.id !== room.hostId) return;
        broadcast(room, data);
        break;

      case 'state':
        if (ws.id !== room.hostId) return;
        broadcast(room, data, ws.id);
        break;

      case 'input': {
        const host = room.sockets.get(room.hostId);

        if (!host || host.readyState !== WebSocket.OPEN) {
          return;
        }

        send(host, {
          type: 'input',
          from: ws.id,
          mx: Number.isFinite(data.mx)
            ? Math.max(-1, Math.min(1, data.mx)) : 0,
          my: Number.isFinite(data.my)
            ? Math.max(-1, Math.min(1, data.my)) : 0,
          ang: Number.isFinite(data.ang) ? data.ang : 0,
          sh: data.sh === true
        });

        break;
      }

      case 'ult':
        if (!Number.isFinite(data.ang)) return;

        broadcast(room, {
          type: 'ult',
          from: ws.id,
          ang: data.ang
        });

        break;

      case 'feed':
        if (ws.id !== room.hostId) return;

        broadcast(room, {
          type: 'feed',
          msg: cleanText(data.msg, '', 180)
        });

        break;

      case 'end':
        if (ws.id !== room.hostId) return;

        if (typeof data.to === 'string') {
          send(room.sockets.get(data.to), data);
        } else {
          broadcast(room, data, ws.id);
        }

        break;

      default:
        break;
    }
  });

  ws.on('close', () => {
    const room = getRoom(ws);
    if (!room) return;

    room.members.delete(ws.id);
    room.sockets.delete(ws.id);

    if (room.members.size === 0) {
      rooms.delete(ws.roomCode);
      return;
    }

    if (room.hostId === ws.id) {
      room.hostId = room.sockets.keys().next().value;

      const newHost = room.sockets.get(room.hostId);

      send(newHost, {
        type: 'joined',
        playerId: room.hostId,
        isHost: true,
        code: ws.roomCode
      });
    }

    lobbySnapshot(ws.roomCode, room);
  });

  ws.on('error', (err) => {
    console.error('WebSocket client error:', err.message);
  });
});

const heartbeat = setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) {
      ws.terminate();
      continue;
    }

    ws.isAlive = false;
    ws.ping();
  }
}, HEARTBEAT_MS);

wss.on('close', () => clearInterval(heartbeat));

wss.on('listening', () => {
  console.log(
    `Crossover Brawl WebSocket server listening on ${PORT}`
  );
});
