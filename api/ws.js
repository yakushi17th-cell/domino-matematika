import http from 'node:http';
import { WebSocket, WebSocketServer } from 'ws';

// Ruang disimpan di memori instance Vercel yang menerima koneksi.
// Tanpa penyimpanan/pesan lintas-instance, pemain harus masuk ke instance yang sama.
const rooms = new Map();
const MAX_PLAYERS = 6;
const MAX_MESSAGE_BYTES = 64 * 1024;
const ROOM_CODE_RE = /^[A-HJ-NP-Z2-9]{6}$/;

const server = http.createServer((req, res) => {
  res.writeHead(426, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('WebSocket endpoint. Gunakan koneksi WebSocket.');
});

const wss = new WebSocketServer({ server, maxPayload: MAX_MESSAGE_BYTES });

function send(ws, payload) {
  if (ws && ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(payload));
  }
}

function sendError(ws, message) {
  send(ws, { type: 'error', message });
}

function removeClient(ws, notify = true) {
  const meta = ws.meta;
  if (!meta || !meta.roomCode) return;

  const room = rooms.get(meta.roomCode);
  if (!room) return;

  if (meta.role === 'host') {
    if (notify) {
      for (const client of room.clients) {
        if (client !== ws) send(client, { type: 'host-disconnected' });
      }
    }
    rooms.delete(meta.roomCode);
    return;
  }

  room.clients.delete(ws);
  if (notify && room.host && room.host.readyState === WebSocket.OPEN) {
    send(room.host, { type: 'player-left', uid: meta.uid });
  }
}

wss.on('connection', (ws) => {
  ws.meta = { roomCode: null, uid: null, role: null };

  ws.on('message', (raw) => {
    let msg;
    try {
      if (raw.length > MAX_MESSAGE_BYTES) return sendError(ws, 'Pesan terlalu besar.');
      msg = JSON.parse(raw.toString());
    } catch {
      return sendError(ws, 'Format pesan tidak valid.');
    }

    if (!msg || typeof msg.type !== 'string') {
      return sendError(ws, 'Jenis pesan tidak dikenali.');
    }

    if (msg.type === 'create') {
      if (ws.meta.roomCode) return sendError(ws, 'Koneksi ini sudah berada di ruang lain.');
      const code = String(msg.roomCode || '').toUpperCase();
      const uid = String(msg.uid || '');
      if (!ROOM_CODE_RE.test(code) || !uid || uid.length > 80) {
        return sendError(ws, 'Kode ruang atau identitas host tidak valid.');
      }
      const existing = rooms.get(code);
      if (existing && existing.host && existing.host.readyState === WebSocket.OPEN) {
        return sendError(ws, 'Kode ruang sudah digunakan. Silakan buat ruang baru.');
      }
      if (existing) rooms.delete(code);

      const room = { code, host: ws, hostUid: uid, clients: new Set([ws]), createdAt: Date.now() };
      rooms.set(code, room);
      ws.meta = { roomCode: code, uid, role: 'host' };
      return send(ws, { type: 'created', roomCode: code });
    }

    if (msg.type === 'join') {
      if (ws.meta.roomCode) return sendError(ws, 'Koneksi ini sudah berada di ruang lain.');
      const code = String(msg.roomCode || '').toUpperCase();
      const uid = String(msg.uid || '');
      const player = msg.player && typeof msg.player === 'object' ? msg.player : {};
      const room = rooms.get(code);
      if (!ROOM_CODE_RE.test(code) || !uid || uid.length > 80) {
        return sendError(ws, 'Kode ruang tidak valid.');
      }
      if (!room || !room.host || room.host.readyState !== WebSocket.OPEN) {
        if (room) rooms.delete(code);
        return sendError(ws, 'Ruang tidak ditemukan atau host sudah terputus.');
      }
      if (room.clients.size >= MAX_PLAYERS) {
        return sendError(ws, 'Ruang sudah penuh (maksimal 6 pemain).');
      }
      if (Array.from(room.clients).some((client) => client.meta && client.meta.uid === uid)) {
        return sendError(ws, 'Identitas pemain sudah digunakan. Silakan coba masuk kembali.');
      }

      ws.meta = { roomCode: code, uid, role: 'player' };
      room.clients.add(ws);
      send(ws, { type: 'joined', roomCode: code });
      send(room.host, {
        type: 'player-join',
        player: {
          uid,
          name: String(player.name || 'Pemain').slice(0, 20),
          className: String(player.className || '-').slice(0, 10)
        }
      });
      return;
    }

    const meta = ws.meta;
    if (!meta || !meta.roomCode) return sendError(ws, 'Gabung ke ruang terlebih dahulu.');
    const room = rooms.get(meta.roomCode);
    if (!room) return sendError(ws, 'Ruang sudah tidak tersedia.');

    if (msg.type === 'action') {
      if (meta.role !== 'player') return sendError(ws, 'Hanya pemain yang dapat mengirim aksi.');
      const action = msg.action === 'skip' ? 'skip' : msg.action === 'play' ? 'play' : null;
      if (!action) return;
      send(room.host, {
        type: 'action',
        uid: meta.uid,
        action,
        cardId: Number.isFinite(Number(msg.cardId)) ? Number(msg.cardId) : null,
        side: msg.side === 'left' || msg.side === 'right' ? msg.side : null
      });
      return;
    }

    if (msg.type === 'state') {
      if (meta.role !== 'host') return sendError(ws, 'Hanya host yang dapat membagikan status permainan.');
      // Jangan kirim kembali ke host; hanya sebarkan ke pemain di ruang yang sama.
      for (const client of room.clients) {
        if (client !== ws) send(client, { type: 'state', room: msg.room });
      }
      return;
    }

    if (msg.type === 'leave') {
      removeClient(ws, true);
      ws.meta = { roomCode: null, uid: null, role: null };
      return;
    }

    sendError(ws, 'Perintah tidak didukung.');
  });

  ws.on('close', () => removeClient(ws, true));
  ws.on('error', () => removeClient(ws, true));
});

export default server;
