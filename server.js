'use strict';

const http = require('http');
const { WebSocketServer } = require('ws');

const PORT = Number(process.env.PORT || 8081);
const ALLOWED_ORIGINS = (process.env.ALLOWED_ORIGINS || '')
  .split(',')
  .map((s) => s.trim())
  .filter(Boolean);

const MAX_PAYLOAD_BYTES = 4096;
const MAX_GHOST_POOL = 100;
const MAX_MSGS_PER_SEC = 20;
const MATCH_TIMEOUT_MS = 150_000;
const ARENA_HALF_W = 7;
const ARENA_HALF_D = 14;

// Server-side authoritative card costs (mirrors src/game/cards.js)
const CARD_COSTS = {
  laser: 3,
  pulse: 4,
  wide: 4,
  gate: 2,
  kick: 5,
  snare: 4,
  hihat: 3,
  drop: 5,
  echo: 3,
  sweep: 3,
  comp: 4,
};

function sanitizeName(raw) {
  if (typeof raw !== 'string') return 'PLAYER';
  const cleaned = raw.replace(/[\u0000-\u001F\u007F<>]/g, '').trim().slice(0, 11);
  return cleaned || 'PLAYER';
}

function sanitizeIcon(raw) {
  const n = Math.floor(Number(raw));
  return Number.isFinite(n) ? ((n % 3) + 3) % 3 : 0;
}

function sanitizeDeck(rawDeck) {
  if (!Array.isArray(rawDeck) || rawDeck.length !== 6) return null;
  const valid = rawDeck.filter((id) => typeof id === 'string' && Object.prototype.hasOwnProperty.call(CARD_COSTS, id));
  return valid.length === 6 ? valid : null;
}

function sanitizeGhostProfile(raw) {
  if (!raw || typeof raw !== 'object') return null;
  if (!Array.isArray(raw.deck) || raw.deck.length !== 6) return null;
  const deck = [];
  for (const item of raw.deck) {
    if (!item || typeof item.id !== 'string' || !Object.prototype.hasOwnProperty.call(CARD_COSTS, item.id)) {
      return null;
    }
    const lv = Math.max(1, Math.min(10, Math.round(Number(item.lv) || 1)));
    deck.push({ id: item.id, lv });
  }
  const clampNum = (v, min, max, fallback) => {
    const n = Number(v);
    return Number.isFinite(n) ? Math.max(min, Math.min(max, n)) : fallback;
  };
  const lpRaw = raw.lanePreference && typeof raw.lanePreference === 'object' ? raw.lanePreference : {};
  const l = clampNum(lpRaw.left, 0.01, 1, 0.34);
  const c = clampNum(lpRaw.center, 0.01, 1, 0.33);
  const r = clampNum(lpRaw.right, 0.01, 1, 0.33);
  const lSum = l + c + r;
  const tags = Array.isArray(raw.tags)
    ? raw.tags.filter((t) => typeof t === 'string').map((t) => t.trim().slice(0, 20)).filter(Boolean).slice(0, 2)
    : [];
  const openingCardId = typeof raw.openingCardId === 'string' && Object.prototype.hasOwnProperty.call(CARD_COSTS, raw.openingCardId)
    ? raw.openingCardId
    : deck[0].id;
  return {
    playerName: sanitizeName(raw.playerName),
    playerIcon: sanitizeIcon(raw.playerIcon),
    deck,
    firstMoveDelay: Number(clampNum(raw.firstMoveDelay, 0.4, 12.0, 2.5).toFixed(2)),
    avgEnergySpent: Number(clampNum(raw.avgEnergySpent, 2.5, 9.5, 5.0).toFixed(2)),
    lanePreference: {
      left: Number((l / lSum).toFixed(2)),
      center: Number((c / lSum).toFixed(2)),
      right: Number((r / lSum).toFixed(2)),
    },
    frontRatio: Number(clampNum(raw.frontRatio, 0.1, 0.95, 0.55).toFixed(2)),
    openingCardId,
    tags,
  };
}

function safeSend(ws, obj) {
  if (ws && ws.readyState === 1) {
    ws.send(JSON.stringify(obj));
  }
}

const server = http.createServer((req, res) => {
  if (req.url === '/health' || req.url === '/') {
    res.writeHead(200, { 'Content-Type': 'text/plain' });
    res.end('WAVE FRONT WS SERVER OK');
    return;
  }
  res.writeHead(404);
  res.end('Not Found');
});

const wss = new WebSocketServer({
  server,
  maxPayload: MAX_PAYLOAD_BYTES,
  verifyClient: (info, done) => {
    if (ALLOWED_ORIGINS.length === 0) {
      return done(true);
    }
    const origin = info.origin || '';
    if (ALLOWED_ORIGINS.includes(origin)) {
      return done(true);
    }
    return done(false, 403, 'Forbidden Origin');
  },
});

const waitingQueue = [];
const rooms = new Map();
const ghostPool = [];
let nextRoomId = 1;

function removeFromQueue(ws) {
  const idx = waitingQueue.indexOf(ws);
  if (idx !== -1) waitingQueue.splice(idx, 1);
}

function createRoom(p1, p2) {
  const roomId = `room_${nextRoomId++}`;
  const seed = (Math.floor(Math.random() * 0x7fffffff) + 1) >>> 0;
  const now = Date.now();

  const room = {
    id: roomId,
    p1: { ws: p1, energy: 4, lastUpdate: now },
    p2: { ws: p2, energy: 4, lastUpdate: now },
    timer: setTimeout(() => closeRoom(roomId, 'timeout'), MATCH_TIMEOUT_MS),
  };

  p1.roomId = roomId;
  p2.roomId = roomId;
  rooms.set(roomId, room);

  safeSend(p1, {
    type: 'matched',
    roomId,
    seed,
    opponentName: p2.playerName,
    opponentIcon: p2.playerIcon ?? 0,
    opponentLevel: p2.avgLevel,
  });

  safeSend(p2, {
    type: 'matched',
    roomId,
    seed,
    opponentName: p1.playerName,
    opponentIcon: p1.playerIcon ?? 0,
    opponentLevel: p1.avgLevel,
  });
}

function closeRoom(roomId, reason = 'ended') {
  const room = rooms.get(roomId);
  if (!room) return;
  clearTimeout(room.timer);
  rooms.delete(roomId);
  if (room.p1.ws) room.p1.ws.roomId = null;
  if (room.p2.ws) room.p2.ws.roomId = null;
  if (reason === 'timeout') {
    safeSend(room.p1.ws, { type: 'match_end' });
    safeSend(room.p2.ws, { type: 'match_end' });
  }
}

function refreshEnergy(playerState, now) {
  const dt = Math.max(0, (now - playerState.lastUpdate) / 1000);
  playerState.lastUpdate = now;
  // Passive 0.10/s + avg ~0.23/s bar bonus (generous jitter buffer for client sync)
  playerState.energy = Math.min(10.6, playerState.energy + dt * 0.34);
}

wss.on('connection', (ws) => {
  ws.playerName = 'PLAYER';
  ws.deck = null;
  ws.avgLevel = 1;
  ws.roomId = null;
  ws.msgWindowStart = Date.now();
  ws.msgCount = 0;

  ws.on('message', (raw) => {
    const now = Date.now();
    if (now - ws.msgWindowStart > 1000) {
      ws.msgWindowStart = now;
      ws.msgCount = 0;
    }
    ws.msgCount += 1;
    if (ws.msgCount > MAX_MSGS_PER_SEC) {
      ws.close(1008, 'Rate limit exceeded');
      return;
    }

    let msg;
    try {
      msg = JSON.parse(raw.toString('utf8'));
    } catch (_) {
      return;
    }
    if (!msg || typeof msg.type !== 'string') return;

    if (msg.type === 'find_match') {
      if (ws.roomId) return;
      const deck = sanitizeDeck(msg.deck);
      if (!deck) {
        safeSend(ws, { type: 'error', reason: 'invalid_deck' });
        return;
      }
      ws.playerName = sanitizeName(msg.name);
      ws.playerIcon = sanitizeIcon(msg.icon);
      ws.deck = deck;
      ws.avgLevel = Math.max(1, Math.min(10, Math.round(Number(msg.avgLevel) || 1)));

      removeFromQueue(ws);
      while (waitingQueue.length > 0) {
        const other = waitingQueue.shift();
        if (other && other.readyState === 1 && other !== ws && !other.roomId) {
          createRoom(other, ws);
          return;
        }
      }
      waitingQueue.push(ws);
      safeSend(ws, { type: 'queued' });
      return;
    }

    if (msg.type === 'deploy') {
      if (!ws.roomId) return;
      const room = rooms.get(ws.roomId);
      if (!room) return;

      const isP1 = room.p1.ws === ws;
      const selfState = isP1 ? room.p1 : room.p2;
      const peerState = isP1 ? room.p2 : room.p1;

      const cardId = msg.cardId;
      if (typeof cardId !== 'string' || !ws.deck || !ws.deck.includes(cardId)) return;
      const cost = CARD_COSTS[cardId];
      if (!cost) return;

      const x = Number(msg.x);
      const z = Number(msg.z);
      const level = Math.max(1, Math.min(10, Math.round(Number(msg.level) || 1)));
      if (!Number.isFinite(x) || !Number.isFinite(z)) return;
      if (Math.abs(x) > ARENA_HALF_W || Math.abs(z) > ARENA_HALF_D) return;

      refreshEnergy(selfState, now);
      if (selfState.energy + 0.5 < cost) {
        return; // Reject impossible energy spend
      }
      selfState.energy = Math.max(0, selfState.energy - cost);

      // Mirror (x, z) -> (-x, -z) because both players view themselves at bottom (+Z)
      safeSend(peerState.ws, {
        type: 'opponent_deploy',
        cardId,
        x: -x,
        z: -z,
        level,
      });
      return;
    }

    if (msg.type === 'request_ghost') {
      removeFromQueue(ws);
      const excludeName = sanitizeName(msg.name || ws.playerName);
      const candidates = ghostPool.filter((g) => g.playerName !== excludeName);
      const pool = candidates.length > 0 ? candidates : ghostPool;
      const picked = pool.length > 0 ? pool[Math.floor(Math.random() * pool.length)] : null;
      safeSend(ws, { type: 'ghost_profile', profile: picked });
      return;
    }

    if (msg.type === 'upload_ghost') {
      const clean = sanitizeGhostProfile(msg.profile);
      if (clean) {
        const idx = ghostPool.findIndex((g) => g.playerName === clean.playerName);
        if (idx !== -1) ghostPool.splice(idx, 1);
        ghostPool.unshift(clean);
        if (ghostPool.length > MAX_GHOST_POOL) ghostPool.length = MAX_GHOST_POOL;
      }
      return;
    }

    if (msg.type === 'leave_match') {
      removeFromQueue(ws);
      if (ws.roomId) {
        const room = rooms.get(ws.roomId);
        if (room) {
          const peer = room.p1.ws === ws ? room.p2.ws : room.p1.ws;
          safeSend(peer, { type: 'opponent_left' });
          closeRoom(ws.roomId, 'left');
        }
      }
    }
  });

  ws.on('close', () => {
    removeFromQueue(ws);
    if (ws.roomId) {
      const room = rooms.get(ws.roomId);
      if (room) {
        const peer = room.p1.ws === ws ? room.p2.ws : room.p1.ws;
        safeSend(peer, { type: 'opponent_left' });
        closeRoom(ws.roomId, 'disconnect');
      }
    }
  });
});

server.listen(PORT, () => {
  console.log(`WAVE FRONT WebSocket server listening on port ${PORT}`);
});
