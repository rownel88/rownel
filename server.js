// =====================================================
// ROWNEL SHARE — Signaling Server
// WebSocket tabanlı oda yönetimi ve WebRTC sinyal sunucusu
// =====================================================

const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const cors = require('cors');

const app = express();
app.use(cors());

const server = http.createServer(app);
const io = new Server(server, {
  cors: {
    origin: '*',
    methods: ['GET', 'POST']
  },
  pingTimeout: 60000,
  pingInterval: 25000
});

// ===== In-Memory Room Storage =====
const rooms = new Map();

// ===== Health Check Endpoint =====
app.get('/', (req, res) => {
  res.json({
    name: 'Rownel Share Server',
    status: 'running',
    activeRooms: rooms.size,
    uptime: Math.floor(process.uptime()),
    timestamp: new Date().toISOString()
  });
});

// ===== Utility Functions =====
function generateRoomCode() {
  const chars = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
  let code = '';
  for (let i = 0; i < 6; i++) {
    code += chars.charAt(Math.floor(Math.random() * chars.length));
  }
  if (rooms.has(code)) return generateRoomCode();
  return code;
}

function getRoomList() {
  const list = [];
  rooms.forEach((room, id) => {
    list.push({
      id: id,
      hostName: room.hostName,
      status: room.status,
      viewerCount: room.viewers.size,
      createdAt: room.createdAt
    });
  });
  // En yeniler üstte
  list.sort((a, b) => b.createdAt - a.createdAt);
  return list;
}

function broadcastRoomList() {
  io.emit('room-list', getRoomList());
}

// ===== Socket.IO Connection Handler =====
io.on('connection', (socket) => {
  console.log(`[+] Bağlandı: ${socket.id}`);

  // Bağlanan kullanıcıya mevcut oda listesini gönder
  socket.emit('room-list', getRoomList());

  // ───── Oda Oluştur ─────
  socket.on('create-room', ({ hostName }, callback) => {
    const roomId = generateRoomCode();

    rooms.set(roomId, {
      id: roomId,
      hostId: socket.id,
      hostName: hostName || 'Anonim',
      status: 'waiting',
      createdAt: Date.now(),
      viewers: new Map()
    });

    socket.join(roomId);
    socket.roomId = roomId;
    socket.role = 'host';

    console.log(`[ROOM] Oda oluşturuldu: ${roomId} (Host: ${hostName})`);
    broadcastRoomList();

    if (callback) callback({ success: true, roomId });
  });

  // ───── Odaya Katıl ─────
  socket.on('join-room', ({ roomId }, callback) => {
    const room = rooms.get(roomId);

    if (!room) {
      if (callback) callback({ success: false, error: 'Oda bulunamadı' });
      return;
    }
    if (room.status === 'ended') {
      if (callback) callback({ success: false, error: 'Bu oda kapatılmış' });
      return;
    }

    socket.join(roomId);
    socket.roomId = roomId;
    socket.role = 'viewer';

    room.viewers.set(socket.id, { joinedAt: Date.now() });

    // Host'a yeni viewer bildir
    io.to(room.hostId).emit('viewer-joined', { viewerId: socket.id });

    console.log(`[ROOM] ${socket.id} odaya katıldı: ${roomId} (${room.viewers.size} izleyici)`);
    broadcastRoomList();

    if (callback) callback({ success: true, hostId: room.hostId, roomStatus: room.status });
  });

  // ───── Ekran Paylaşımı Durumu ─────
  socket.on('start-sharing', () => {
    if (socket.roomId && rooms.has(socket.roomId)) {
      const room = rooms.get(socket.roomId);
      room.status = 'live';
      console.log(`[LIVE] Oda canlı: ${socket.roomId}`);
      broadcastRoomList();

      // Mevcut viewer'lara bildir ki host artık yayında
      socket.to(socket.roomId).emit('host-started-sharing');
    }
  });

  socket.on('stop-sharing', () => {
    if (socket.roomId && rooms.has(socket.roomId)) {
      const room = rooms.get(socket.roomId);
      room.status = 'waiting';
      console.log(`[STOP] Yayın durdu: ${socket.roomId}`);
      broadcastRoomList();

      socket.to(socket.roomId).emit('host-stopped-sharing');
    }
  });

  // ───── Odayı Kapat ─────
  socket.on('end-room', () => {
    if (socket.roomId && socket.role === 'host') {
      const room = rooms.get(socket.roomId);
      if (room) {
        console.log(`[ROOM] Oda kapatıldı: ${socket.roomId}`);
        io.to(socket.roomId).emit('room-ended');
        
        // Tüm socket'ları odadan çıkar
        const roomSockets = io.sockets.adapter.rooms.get(socket.roomId);
        if (roomSockets) {
          for (const sid of roomSockets) {
            const s = io.sockets.sockets.get(sid);
            if (s) {
              s.leave(socket.roomId);
              s.roomId = null;
              s.role = null;
            }
          }
        }
        
        rooms.delete(socket.roomId);
        socket.roomId = null;
        socket.role = null;
        broadcastRoomList();
      }
    }
  });

  // ───── WebRTC Signaling — Offer ─────
  socket.on('offer', ({ targetId, offer }) => {
    io.to(targetId).emit('offer', {
      senderId: socket.id,
      offer: offer
    });
  });

  // ───── WebRTC Signaling — Answer ─────
  socket.on('answer', ({ targetId, answer }) => {
    io.to(targetId).emit('answer', {
      senderId: socket.id,
      answer: answer
    });
  });

  // ───── WebRTC Signaling — ICE Candidate ─────
  socket.on('ice-candidate', ({ targetId, candidate }) => {
    io.to(targetId).emit('ice-candidate', {
      senderId: socket.id,
      candidate: candidate
    });
  });

  // ───── Bağlantı Kopması ─────
  socket.on('disconnect', (reason) => {
    console.log(`[-] Bağlantı kesildi: ${socket.id} (${reason})`);

    if (socket.role === 'host' && socket.roomId) {
      // Host çıktı — odayı kapat
      const room = rooms.get(socket.roomId);
      if (room) {
        io.to(socket.roomId).emit('room-ended');
        rooms.delete(socket.roomId);
        broadcastRoomList();
        console.log(`[ROOM] Host çıktı, oda silindi: ${socket.roomId}`);
      }
    } else if (socket.role === 'viewer' && socket.roomId) {
      // Viewer çıktı — host'a bildir
      const room = rooms.get(socket.roomId);
      if (room) {
        room.viewers.delete(socket.id);
        io.to(room.hostId).emit('viewer-left', { viewerId: socket.id });
        broadcastRoomList();
        console.log(`[ROOM] Viewer çıktı: ${socket.id} (Oda: ${socket.roomId})`);
      }
    }
  });
});

// ===== Server Başlat =====
const PORT = process.env.PORT || 3000;
server.listen(PORT, '0.0.0.0', () => {
  console.log('');
  console.log('╔══════════════════════════════════════════╗');
  console.log('║        ROWNEL SHARE — SERVER             ║');
  console.log('╠══════════════════════════════════════════╣');
  console.log(`║  Port: ${PORT}                              ║`);
  console.log(`║  Status: RUNNING                         ║`);
  console.log('╚══════════════════════════════════════════╝');
  console.log('');
});
