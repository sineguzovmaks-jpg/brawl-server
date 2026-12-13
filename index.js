'use strict';

const WebSocket = require('ws');
const PORT = Number(process.env.PORT) || 8080;
const MAX_PAYLOAD = 2 * 1024 * 1024;
const HEARTBEAT_MS = 25_000;
const INPUT_RATE_MS = 12;
const rooms = new Map();

const wss = new WebSocket.Server({ port: PORT, maxPayload: MAX_PAYLOAD });

function send(ws, data) {
  if (ws && ws.readyState === WebSocket.OPEN) {
    try { ws.send(JSON.stringify(data)); } catch (err) {
      console.error('send failed:', err.message);
    }
  }
}

function broadcast(room, data, exceptId = null) {
  for (const [id, socket] of room.sockets) {
    if (id !== exceptId) send(socket, data);
  }
}

function cleanText(value, fallback, max = 24) {
  if (typeof value !== 'string') return fallback;
  const text = value.replace(/[<>\u0000-\u001f]/g, '').trim().slice(0, max);
  return text || fallback;
}

function roomCodeOf(value) {
  const code = cleanText(value, '1234', 16);
  return /^[a-zA-Z0-9_-]+$/.test(code) ? code : '1234';
}

function snapshot(room) {
  const members = {};
  for (const [id, member] of room.members) {
    members[id] = { ...member, isHost: id === room.hostId };
  }
  broadcast(room, {
    type: 'lobby', members, hostId: room.hostId,
    mode: room.mode, mapIdx: room.mapIdx, bossPickId: room.bossPickId || 'random'
  });
}

function neutralInput(room, playerId) {
  const host = room.sockets.get(room.hostId);
  send(host, { type: 'input', from: playerId, mx: 0, my: 0, ang: 0, sh: false, left: true });
  room.inputs.delete(playerId);
}

wss.on('connection', (ws) => {
  ws.id = Math.random().toString(36).slice(2, 12);
  ws.roomCode = null;
  ws.isAlive = true;
  ws.lastInputAt = 0;
  ws.lastInputSeq = -1;

  ws.on('pong', () => { ws.isAlive = true; });

  ws.on('message', (raw) => {
    let data;
    try { data = JSON.parse(raw.toString()); }
    catch { send(ws, { type: 'error', message: 'Некорректный JSON' }); return; }
    if (!data || typeof data !== 'object' || typeof data.type !== 'string') return;

    if (data.type === 'join') {
      if (ws.roomCode) return;
      const code = roomCodeOf(data.code);
      let room = rooms.get(code);
      if (!room) {
        room = {
          hostId: ws.id, members: new Map(), sockets: new Map(),
          inputs: new Map(), mode: 'br', mapIdx: 0, bossPickId: 'random',
          stateSeq: 0, started: false, latestStart: null
        };
        rooms.set(code, room);
      }
      ws.roomCode = code;
      room.members.set(ws.id, {
        charId: cleanText(data.charId, 'jax', 40),
        nick: cleanText(data.nick, 'Игрок', 24),
        team: data.team === 'red' ? 'red' : 'blue'
      });
      room.sockets.set(ws.id, ws);
      send(ws, { type: 'joined', playerId: ws.id, isHost: room.hostId === ws.id, code });
      snapshot(room);
      if (room.started && room.latestStart) send(ws, room.latestStart);
      return;
    }

    const room = ws.roomCode ? rooms.get(ws.roomCode) : null;
    if (!room || !room.members.has(ws.id)) return;

    if (data.type === 'lobby_upd') {
      const member = room.members.get(ws.id);
      member.charId = cleanText(data.charId, member.charId, 40);
      member.nick = cleanText(data.nick, member.nick, 24);
      member.team = data.team === 'red' ? 'red' : 'blue';
      if (ws.id === room.hostId) {
        if (['br', 'gems', 'ball', 'boss'].includes(data.mode)) room.mode = data.mode;
        if (Number.isInteger(data.mapIdx) && data.mapIdx >= 0 && data.mapIdx <= 20) room.mapIdx = data.mapIdx;
        const allowedBossPicks = new Set(['random', 'boss_mech', 'boss_caine', 'boss_ice', 'boss_gotham', 'boss_c00lkidd']);
        if (typeof data.bossPickId === 'string' && allowedBossPicks.has(data.bossPickId)) room.bossPickId = data.bossPickId;
      }
      snapshot(room);
      return;
    }

    switch (data.type) {
      case 'start': {
        if (ws.id !== room.hostId) return;
        room.started = true;
        room.stateSeq = 0;
        room.latestStart = data;
        room.inputs.clear();
        broadcast(room, data, ws.id);
        break;
      }

      case 'state': {
        if (ws.id !== room.hostId || !room.started) return;
        const seq = Number.isSafeInteger(data.seq) ? data.seq : room.stateSeq + 1;
        if (seq <= room.stateSeq) return;
        room.stateSeq = seq;
        broadcast(room, { ...data, seq }, ws.id);
        break;
      }

      case 'input': {
        if (ws.id === room.hostId || !room.started) return;
        const now = Date.now();
        if (now - ws.lastInputAt < INPUT_RATE_MS) return;
        const seq = Number.isSafeInteger(data.seq) ? data.seq : ws.lastInputSeq + 1;
        if (seq <= ws.lastInputSeq) return;
        ws.lastInputAt = now;
        ws.lastInputSeq = seq;
        const input = {
          type: 'input', from: ws.id,
          mx: Number.isFinite(data.mx) ? Math.max(-1, Math.min(1, data.mx)) : 0,
          my: Number.isFinite(data.my) ? Math.max(-1, Math.min(1, data.my)) : 0,
          ang: Number.isFinite(data.ang) ? data.ang : 0,
          sh: data.sh === true, seq
        };
        room.inputs.set(ws.id, input);
        send(room.sockets.get(room.hostId), input);
        break;
      }

      case 'ult':
        if (!Number.isFinite(data.ang)) return;
        broadcast(room, { type: 'ult', from: ws.id, ang: data.ang });
        break;

      case 'feed':
        if (ws.id !== room.hostId) return;
        broadcast(room, { type: 'feed', msg: cleanText(data.msg, '', 180) });
        break;

      case 'end':
        if (ws.id !== room.hostId) return;
        if (typeof data.to === 'string') send(room.sockets.get(data.to), data);
        else broadcast(room, data, ws.id);
        break;

      default:
        break;
    }
  });

  ws.on('close', () => {
    const code = ws.roomCode;
    const room = code ? rooms.get(code) : null;
    if (!room) return;
    if (ws.id !== room.hostId && room.started) neutralInput(room, ws.id);
    room.members.delete(ws.id);
    room.sockets.delete(ws.id);
    room.inputs.delete(ws.id);
    if (room.members.size === 0) { rooms.delete(code); return; }
    if (room.hostId === ws.id) {
      room.hostId = room.sockets.keys().next().value;
      room.started = false;
      room.latestStart = null;
      room.inputs.clear();
      send(room.sockets.get(room.hostId), {
        type: 'joined', playerId: room.hostId, isHost: true, code
      });
    }
    snapshot(room);
  });

  ws.on('error', (err) => console.error('WebSocket client error:', err.message));
});

const heartbeat = setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) { ws.terminate(); continue; }
    ws.isAlive = false;
    ws.ping();
  }
}, HEARTBEAT_MS);

wss.on('close', () => clearInterval(heartbeat));
wss.on('listening', () => console.log(`Crossover Brawl 1.9 server listening on ${PORT}`));