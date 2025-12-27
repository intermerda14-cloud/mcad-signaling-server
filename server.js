/**
 * MCAD Signaling Server
 * Deploy to Koyeb.com (FREE, no credit card)
 * 
 * Features:
 * - Device registration
 * - WebRTC signaling (offer/answer/ICE)
 * - Remote commands
 * - Health check endpoint
 */

const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const cors = require('cors');

const app = express();
app.use(cors());
app.use(express.json());

const server = http.createServer(app);

const io = new Server(server, {
  cors: {
    origin: "*",
    methods: ["GET", "POST"]
  },
  pingTimeout: 60000,
  pingInterval: 25000,
  transports: ['websocket', 'polling']
});

// ============================================
// DATA STORES
// ============================================

const devices = new Map();      // socketId -> deviceInfo
const userDevices = new Map();  // userId -> Set<socketId>

// ============================================
// REST ENDPOINTS
// ============================================

// Root - server info
app.get('/', (req, res) => {
  res.json({
    name: 'MCAD Signaling Server',
    status: 'ok',
    version: '1.0.0',
    uptime: formatUptime(process.uptime()),
    timestamp: new Date().toISOString(),
    stats: {
      connectedDevices: devices.size,
      activeUsers: userDevices.size
    }
  });
});

// Health check (untuk UptimeRobot)
app.get('/health', (req, res) => {
  res.json({ status: 'healthy', devices: devices.size });
});

// Debug: list devices
app.get('/devices', (req, res) => {
  const list = [];
  for (const [socketId, device] of devices) {
    list.push({
      socketId,
      deviceId: device.deviceId,
      deviceName: device.deviceName,
      deviceType: device.deviceType,
      userId: device.userId
    });
  }
  res.json({ devices: list });
});

// ============================================
// SOCKET.IO EVENTS
// ============================================

io.on('connection', (socket) => {
  console.log(`[CONNECT] ${socket.id}`);

  // ----------------------------------------
  // DEVICE REGISTRATION
  // ----------------------------------------
  
  socket.on('register_device', (data) => {
    const { userId, deviceId, deviceName, deviceType, fcmToken } = data;
    
    if (!userId || !deviceId) {
      socket.emit('error', { message: 'Missing userId or deviceId' });
      return;
    }

    const deviceInfo = {
      userId,
      deviceId,
      deviceName: deviceName || 'Unknown',
      deviceType: deviceType || 'android',
      fcmToken,
      socketId: socket.id,
      connectedAt: new Date().toISOString()
    };

    devices.set(socket.id, deviceInfo);

    if (!userDevices.has(userId)) {
      userDevices.set(userId, new Set());
    }
    userDevices.get(userId).add(socket.id);

    socket.join(`user:${userId}`);
    socket.join(`device:${deviceId}`);

    console.log(`[REGISTER] ${deviceName} (${deviceType}) for user ${userId}`);

    socket.emit('device_registered', {
      success: true,
      socketId: socket.id,
      serverTime: new Date().toISOString()
    });

    broadcastDeviceList(userId);
  });

  // Get device list
  socket.on('get_devices', (data) => {
    const deviceInfo = devices.get(socket.id);
    const userId = data?.userId || deviceInfo?.userId;
    
    if (userId) {
      const list = getDeviceListForUser(userId);
      socket.emit('device_list', { devices: list });
    }
  });

  // ----------------------------------------
  // WEBRTC SIGNALING
  // ----------------------------------------

  socket.on('offer', (data) => {
    const { targetDeviceId, offer, from } = data;
    console.log(`[OFFER] ${from} → ${targetDeviceId}`);
    
    io.to(`device:${targetDeviceId}`).emit('offer', {
      offer,
      from,
      fromSocketId: socket.id
    });
  });

  socket.on('answer', (data) => {
    const { targetSocketId, answer, from } = data;
    console.log(`[ANSWER] ${from} → ${targetSocketId}`);
    
    io.to(targetSocketId).emit('answer', { answer, from });
  });

  socket.on('ice_candidate', (data) => {
    const { targetSocketId, targetDeviceId, candidate, from } = data;
    
    const payload = { candidate, from };
    
    if (targetSocketId) {
      io.to(targetSocketId).emit('ice_candidate', payload);
    } else if (targetDeviceId) {
      io.to(`device:${targetDeviceId}`).emit('ice_candidate', payload);
    }
  });

  socket.on('session_end', (data) => {
    const { targetSocketId, targetDeviceId } = data;
    
    const payload = { from: socket.id };
    
    if (targetSocketId) {
      io.to(targetSocketId).emit('session_end', payload);
    } else if (targetDeviceId) {
      io.to(`device:${targetDeviceId}`).emit('session_end', payload);
    }
  });

  // ----------------------------------------
  // REMOTE COMMANDS
  // ----------------------------------------

  socket.on('remote_command', (data) => {
    const { targetDeviceId, command, payload } = data;
    console.log(`[COMMAND] ${command} → ${targetDeviceId}`);
    
    io.to(`device:${targetDeviceId}`).emit('remote_command', {
      command,
      payload,
      fromSocketId: socket.id,
      timestamp: Date.now()
    });
  });

  socket.on('command_response', (data) => {
    const { targetSocketId, response } = data;
    io.to(targetSocketId).emit('command_response', response);
  });

  // ----------------------------------------
  // FEATURE COMMANDS
  // ----------------------------------------

  // Screen
  socket.on('start_screen', (data) => {
    io.to(`device:${data.targetDeviceId}`).emit('start_screen', {
      quality: data.quality || 'medium',
      fromSocketId: socket.id
    });
  });

  socket.on('stop_screen', (data) => {
    io.to(`device:${data.targetDeviceId}`).emit('stop_screen', { fromSocketId: socket.id });
  });

  // Camera
  socket.on('start_camera', (data) => {
    io.to(`device:${data.targetDeviceId}`).emit('start_camera', {
      cameraId: data.cameraId || 'back',
      fromSocketId: socket.id
    });
  });

  socket.on('stop_camera', (data) => {
    io.to(`device:${data.targetDeviceId}`).emit('stop_camera', { fromSocketId: socket.id });
  });

  // Audio
  socket.on('start_audio', (data) => {
    io.to(`device:${data.targetDeviceId}`).emit('start_audio', { fromSocketId: socket.id });
  });

  socket.on('stop_audio', (data) => {
    io.to(`device:${data.targetDeviceId}`).emit('stop_audio', { fromSocketId: socket.id });
  });

  // File transfer
  socket.on('file_request', (data) => {
    io.to(`device:${data.targetDeviceId}`).emit('file_request', {
      ...data,
      fromSocketId: socket.id
    });
  });

  socket.on('file_response', (data) => {
    io.to(data.targetSocketId).emit('file_response', data);
  });

  // ----------------------------------------
  // KEEP-ALIVE
  // ----------------------------------------

  socket.on('ping_server', () => {
    socket.emit('pong_server', { timestamp: Date.now() });
  });

  // ----------------------------------------
  // DISCONNECT
  // ----------------------------------------

  socket.on('disconnect', (reason) => {
    console.log(`[DISCONNECT] ${socket.id} (${reason})`);
    
    const deviceInfo = devices.get(socket.id);
    if (deviceInfo) {
      const { userId } = deviceInfo;
      
      devices.delete(socket.id);
      
      if (userDevices.has(userId)) {
        userDevices.get(userId).delete(socket.id);
        if (userDevices.get(userId).size === 0) {
          userDevices.delete(userId);
        }
      }

      broadcastDeviceList(userId);
    }
  });
});

// ============================================
// HELPER FUNCTIONS
// ============================================

function getDeviceListForUser(userId) {
  const socketIds = userDevices.get(userId) || new Set();
  return Array.from(socketIds)
    .map(id => devices.get(id))
    .filter(Boolean)
    .map(d => ({
      deviceId: d.deviceId,
      deviceName: d.deviceName,
      deviceType: d.deviceType,
      status: 'online',
      connectedAt: d.connectedAt
    }));
}

function broadcastDeviceList(userId) {
  const list = getDeviceListForUser(userId);
  io.to(`user:${userId}`).emit('device_list', { devices: list });
}

function formatUptime(seconds) {
  const d = Math.floor(seconds / 86400);
  const h = Math.floor((seconds % 86400) / 3600);
  const m = Math.floor((seconds % 3600) / 60);
  const s = Math.floor(seconds % 60);
  
  if (d > 0) return `${d}d ${h}h ${m}m`;
  if (h > 0) return `${h}h ${m}m ${s}s`;
  if (m > 0) return `${m}m ${s}s`;
  return `${s}s`;
}

// ============================================
// START SERVER
// ============================================

const PORT = process.env.PORT || 8000;

server.listen(PORT, () => {
  console.log(`
╔═══════════════════════════════════════════════╗
║     MCAD Signaling Server                     ║
║     Running on port ${PORT}                       ║
║     ${new Date().toISOString()}       ║
╚═══════════════════════════════════════════════╝
  `);
});
