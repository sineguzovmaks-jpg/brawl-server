const WebSocket = require('ws');
const wss = new WebSocket.Server({ port: process.env.PORT || 8080 });
const rooms = {};

wss.on('connection', (ws) => {
  let myRoom = null;
  let myId = Math.random().toString(36).substring(2, 8);

  ws.on('message', (message) => {
    try {
      const d = JSON.parse(message);
      
      if (d.type === 'join') {
        myRoom = d.code || '1234';
        if (!rooms[myRoom]) rooms[myRoom] = { hostId: myId, members: {}, sockets: {} };
        
        rooms[myRoom].members[myId] = { charId: d.charId, nick: d.nick, team: d.team };
        rooms[myRoom].sockets[myId] = ws;
        
        ws.send(JSON.stringify({ type: 'joined', playerId: myId, isHost: rooms[myRoom].hostId === myId, code: myRoom }));
        broadcastLobby(myRoom);
      } 
      else if (d.type === 'lobby_upd') {
        if (!myRoom || !rooms[myRoom]) return;
        if (rooms[myRoom].members[myId]) {
          rooms[myRoom].members[myId].charId = d.charId;
          rooms[myRoom].members[myId].nick = d.nick;
          rooms[myRoom].members[myId].team = d.team;
        }
        if (rooms[myRoom].hostId === myId) { rooms[myRoom].mode = d.mode; rooms[myRoom].mapIdx = d.mapIdx; }
        broadcastLobby(myRoom);
      }
      else {
        if (!myRoom || !rooms[myRoom]) return;
        if (d.type === 'start' || d.type === 'ult' || d.type === 'feed') broadcastAll(myRoom, d);
        else if (d.type === 'state') broadcastOthers(myRoom, myId, d);
        else if (d.type === 'input') {
          const hostWs = rooms[myRoom].sockets[rooms[myRoom].hostId];
          if (hostWs && hostWs.readyState === WebSocket.OPEN) { d.from = myId; hostWs.send(JSON.stringify(d)); }
        }
        else if (d.type === 'end') {
          const targetWs = rooms[myRoom].sockets[d.to];
          if (targetWs && targetWs.readyState === WebSocket.OPEN) targetWs.send(JSON.stringify(d));
        }
      }
    } catch (e) { console.error(e); }
  });

  ws.on('close', () => {
    if (myRoom && rooms[myRoom]) {
      delete rooms[myRoom].members[myId]; delete rooms[myRoom].sockets[myId];
      if (Object.keys(rooms[myRoom].members).length === 0) delete rooms[myRoom];
      else {
        if (rooms[myRoom].hostId === myId) {
          rooms[myRoom].hostId = Object.keys(rooms[myRoom].sockets)[0];
          const newHostWs = rooms[myRoom].sockets[rooms[myRoom].hostId];
          if (newHostWs) newHostWs.send(JSON.stringify({ type: 'joined', playerId: rooms[myRoom].hostId, isHost: true, code: myRoom }));
        }
        broadcastLobby(myRoom);
      }
    }
  });
});

function broadcastLobby(roomCode) {
  const room = rooms[roomCode]; if (!room) return;
  const membersData = {};
  for (let pid in room.members) membersData[pid] = { ...room.members[pid], isHost: pid === room.hostId };
  broadcastAll(roomCode, { type: 'lobby', members: membersData, hostId: room.hostId, mode: room.mode || 'br', mapIdx: room.mapIdx || 0 });
}
function broadcastAll(roomCode, data) {
  const room = rooms[roomCode]; if (!room) return;
  const msg = typeof data === 'string' ? data : JSON.stringify(data);
  for (let pid in room.sockets) if (room.sockets[pid].readyState === WebSocket.OPEN) room.sockets[pid].send(msg);
}
function broadcastOthers(roomCode, senderId, data) {
  const room = rooms[roomCode]; if (!room) return;
  const msg = typeof data === 'string' ? data : JSON.stringify(data);
  for (let pid in room.sockets) if (pid !== senderId && room.sockets[pid].readyState === WebSocket.OPEN) room.sockets[pid].send(msg);
}
