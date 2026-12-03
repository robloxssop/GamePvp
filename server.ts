import express from 'express';
import http from 'http';
import path from 'path';
import { fileURLToPath } from 'url';
import { WebSocketServer, WebSocket } from 'ws';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

const PORT = Number(process.env.PORT) || 3000;
const IS_PROD = process.env.NODE_ENV === 'production';

interface PlayerSlot {
  ws: WebSocket;
  clientId: string;
  slot: 1 | 2;
  alive: boolean;
}

interface Room {
  code: string;
  stage: string;
  p1Id: string;
  p2Id: string;
  inMatch: boolean;
  host: PlayerSlot | null;
  guest: PlayerSlot | null;
  createdAt: number;
  lastActivity: number;
}

interface ClientMeta {
  clientId: string;
  roomCode: string | null;
  slot: 1 | 2 | null;
}

const ROOM_CHARS = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
const VALID_STAGES = new Set(['cairo', 'morioh', 'coliseum']);
const rooms = new Map<string, Room>();
const clientMeta = new WeakMap<WebSocket, ClientMeta>();

function generateRoomCode(): string {
  for (let attempt = 0; attempt < 30; attempt++) {
    let code = '';
    for (let i = 0; i < 4; i++) {
      code += ROOM_CHARS[Math.floor(Math.random() * ROOM_CHARS.length)];
    }
    if (!rooms.has(code)) return code;
  }
  return String(Date.now()).slice(-5);
}

function sanitizeFighterId(val: unknown, fallback: string): string {
  if (typeof val !== 'string') return fallback;
  const clean = val.toLowerCase().replace(/[^a-z0-9_-]/g, '').slice(0, 24);
  return clean || fallback;
}

function sanitizeRoomCode(val: unknown): string {
  if (typeof val !== 'string') return '';
  return val.toUpperCase().replace(/[^A-Z0-9]/g, '').slice(0, 8);
}

function safeSend(ws: WebSocket | null | undefined, payload: unknown): void {
  if (!ws || ws.readyState !== WebSocket.OPEN) return;
  try {
    ws.send(JSON.stringify(payload));
  } catch {
    // Ignore transient closed-socket send errors
  }
}

function buildRoomPayload(room: Room, forSlot: 1 | 2) {
  return {
    type: 'room_state',
    code: room.code,
    slot: forSlot,
    hostConnected: Boolean(room.host && room.host.ws.readyState === WebSocket.OPEN),
    guestConnected: Boolean(room.guest && room.guest.ws.readyState === WebSocket.OPEN),
    p1Id: room.p1Id,
    p2Id: room.p2Id,
    stage: room.stage,
    inMatch: room.inMatch,
  };
}

function broadcastRoomState(room: Room): void {
  if (room.host) safeSend(room.host.ws, buildRoomPayload(room, 1));
  if (room.guest) safeSend(room.guest.ws, buildRoomPayload(room, 2));
}

function removeFromRoom(ws: WebSocket, notifyPeer = true): void {
  const meta = clientMeta.get(ws);
  if (!meta || !meta.roomCode) return;

  const room = rooms.get(meta.roomCode);
  const oldSlot = meta.slot;
  meta.roomCode = null;
  meta.slot = null;

  if (!room) return;

  if (oldSlot === 1 && room.host?.ws === ws) {
    room.host = null;
  } else if (oldSlot === 2 && room.guest?.ws === ws) {
    room.guest = null;
  }

  // Promote guest to host if host left while in lobby so room remains usable,
  // or keep guest informed if host disconnected mid-match.
  if (!room.host && !room.guest) {
    rooms.delete(room.code);
    return;
  }

  room.inMatch = false;
  room.lastActivity = Date.now();

  if (notifyPeer) {
    const remaining = room.host || room.guest;
    if (remaining) {
      safeSend(remaining.ws, {
        type: 'peer_left',
        leftSlot: oldSlot,
      });
      broadcastRoomState(room);
    }
  }
}

async function startServer() {
  const app = express();
  app.use(express.json());

  app.get('/api/health', (_req, res) => {
    res.json({ ok: true, rooms: rooms.size });
  });

  if (!IS_PROD) {
    const { createServer: createViteServer } = await import('vite');
    const vite = await createViteServer({
      server: { middlewareMode: true },
      appType: 'spa',
    });
    app.use(vite.middlewares);
  } else {
    const distDir = path.resolve(__dirname, 'dist');
    app.use(express.static(distDir));
    app.get('*', (_req, res) => {
      res.sendFile(path.join(distDir, 'index.html'));
    });
  }

  const server = http.createServer(app);
  const wss = new WebSocketServer({
    server,
    path: '/ws',
    maxPayload: 64 * 1024,
  });

  wss.on('connection', (ws: WebSocket) => {
    const meta: ClientMeta = {
      clientId: `${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 8)}`,
      roomCode: null,
      slot: null,
    };
    clientMeta.set(ws, meta);

    safeSend(ws, { type: 'welcome', clientId: meta.clientId });

    ws.on('message', (raw) => {
      let msg: Record<string, unknown>;
      try {
        const str = typeof raw === 'string' ? raw : raw.toString('utf8');
        msg = JSON.parse(str) as Record<string, unknown>;
      } catch {
        return;
      }

      const type = typeof msg.type === 'string' ? msg.type : '';
      if (!type) return;

      if (type === 'ping') {
        safeSend(ws, { type: 'pong', t: msg.t ?? Date.now() });
        return;
      }

      if (type === 'hello') {
        if (typeof msg.clientId === 'string' && msg.clientId.length >= 4 && msg.clientId.length <= 40) {
          meta.clientId = msg.clientId;
        }
        return;
      }

      if (type === 'create_room') {
        removeFromRoom(ws, true);
        const code = generateRoomCode();
        const p1Id = sanitizeFighterId(msg.p1Id, 'jotaro');
        const p2Id = sanitizeFighterId(msg.p2Id, 'dio');
        const stage = typeof msg.stage === 'string' && VALID_STAGES.has(msg.stage) ? msg.stage : 'cairo';
        const room: Room = {
          code,
          stage,
          p1Id,
          p2Id,
          inMatch: false,
          host: { ws, clientId: meta.clientId, slot: 1, alive: true },
          guest: null,
          createdAt: Date.now(),
          lastActivity: Date.now(),
        };
        rooms.set(code, room);
        meta.roomCode = code;
        meta.slot = 1;
        broadcastRoomState(room);
        return;
      }

      if (type === 'join_room') {
        const code = sanitizeRoomCode(msg.code);
        const room = rooms.get(code);
        if (!room) {
          safeSend(ws, { type: 'room_error', error: 'Room not found. Check the code and try again.' });
          return;
        }

        // Clean stale sockets if any
        if (room.host && room.host.ws.readyState !== WebSocket.OPEN) room.host = null;
        if (room.guest && room.guest.ws.readyState !== WebSocket.OPEN) room.guest = null;

        // Reclaim existing slot by clientId if reconnecting
        let assignedSlot: 1 | 2 | null = null;
        if (room.host && room.host.clientId === meta.clientId) {
          room.host.ws = ws;
          assignedSlot = 1;
        } else if (room.guest && room.guest.clientId === meta.clientId) {
          room.guest.ws = ws;
          assignedSlot = 2;
        } else if (!room.host) {
          room.host = { ws, clientId: meta.clientId, slot: 1, alive: true };
          assignedSlot = 1;
        } else if (!room.guest) {
          room.guest = { ws, clientId: meta.clientId, slot: 2, alive: true };
          assignedSlot = 2;
        }

        if (!assignedSlot) {
          safeSend(ws, { type: 'room_error', error: 'Room is already full (2/2 players).' });
          return;
        }

        if (meta.roomCode && meta.roomCode !== code) {
          removeFromRoom(ws, true);
        }

        if (assignedSlot === 2 && typeof msg.fighterId === 'string') {
          room.p2Id = sanitizeFighterId(msg.fighterId, room.p2Id);
        } else if (assignedSlot === 1 && typeof msg.fighterId === 'string') {
          room.p1Id = sanitizeFighterId(msg.fighterId, room.p1Id);
        }

        meta.roomCode = code;
        meta.slot = assignedSlot;
        room.lastActivity = Date.now();
        broadcastRoomState(room);
        return;
      }

      if (type === 'leave_room') {
        removeFromRoom(ws, true);
        safeSend(ws, { type: 'left_room' });
        return;
      }

      if (!meta.roomCode || !meta.slot) return;
      const room = rooms.get(meta.roomCode);
      if (!room) return;
      room.lastActivity = Date.now();

      if (type === 'select_fighter') {
        const fighterId = sanitizeFighterId(msg.fighterId, meta.slot === 1 ? room.p1Id : room.p2Id);
        if (meta.slot === 1) {
          room.p1Id = fighterId;
          if (typeof msg.stage === 'string' && VALID_STAGES.has(msg.stage)) {
            room.stage = msg.stage;
          }
        } else {
          room.p2Id = fighterId;
        }
        broadcastRoomState(room);
        return;
      }

      if (type === 'select_stage') {
        if (meta.slot === 1 && typeof msg.stage === 'string' && VALID_STAGES.has(msg.stage)) {
          room.stage = msg.stage;
          broadcastRoomState(room);
        }
        return;
      }

      if (type === 'start_match') {
        if (!room.host || !room.guest) {
          safeSend(ws, { type: 'room_error', error: 'Waiting for your friend to join first!' });
          return;
        }
        if (meta.slot !== 1) return;
        room.inMatch = true;
        const beginPayload = {
          type: 'match_begin',
          code: room.code,
          p1Id: room.p1Id,
          p2Id: room.p2Id,
          stage: room.stage,
        };
        safeSend(room.host.ws, beginPayload);
        safeSend(room.guest.ws, beginPayload);
        return;
      }

      // Guest -> Host live battle input
      if (type === 'input') {
        if (meta.slot === 2 && room.host) {
          safeSend(room.host.ws, {
            type: 'input',
            data: msg.data,
          });
        }
        return;
      }

      // Host -> Guest authoritative battle snapshot & discrete combat/ult/sound events
      if (type === 'snap') {
        if (meta.slot === 1 && room.guest) {
          safeSend(room.guest.ws, {
            type: 'snap',
            data: msg.data,
          });
        }
        return;
      }

      if (type === 'fx') {
        if (meta.slot === 1 && room.guest) {
          safeSend(room.guest.ws, {
            type: 'fx',
            events: msg.events,
          });
        }
        return;
      }

      if (type === 'rematch_req') {
        if (meta.slot === 1 && room.guest && room.host) {
          room.inMatch = true;
          const payload = { type: 'match_begin', code: room.code, p1Id: room.p1Id, p2Id: room.p2Id, stage: room.stage };
          safeSend(room.host.ws, payload);
          safeSend(room.guest.ws, payload);
        } else if (meta.slot === 2 && room.host) {
          safeSend(room.host.ws, { type: 'rematch_req' });
        }
        return;
      }

      if (type === 'to_select') {
        room.inMatch = false;
        const target = meta.slot === 1 ? room.guest : room.host;
        if (target) safeSend(target.ws, { type: 'to_select' });
        broadcastRoomState(room);
      }
    });

    ws.on('close', () => {
      removeFromRoom(ws, true);
    });
  });

  // Periodic stale room cleanup (rooms inactive > 45 minutes)
  setInterval(() => {
    const now = Date.now();
    for (const [code, room] of rooms.entries()) {
      const hasOpenHost = Boolean(room.host && room.host.ws.readyState === WebSocket.OPEN);
      const hasOpenGuest = Boolean(room.guest && room.guest.ws.readyState === WebSocket.OPEN);
      if ((!hasOpenHost && !hasOpenGuest) || now - room.lastActivity > 45 * 60 * 1000) {
        rooms.delete(code);
      }
    }
  }, 60_000);

  server.listen(PORT, '0.0.0.0', () => {
    console.log(`Bizarre Stand Arena server running at http://0.0.0.0:${PORT}`);
  });
}

startServer().catch((err) => {
  console.error('Failed to start server:', err);
  process.exit(1);
});
