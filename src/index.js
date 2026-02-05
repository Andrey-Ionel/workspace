const express = require("express");
const app = express();
const cors = require("cors");

const http = require("http");
const WebSocket = require("ws");
const crypto = require("crypto");
const jwt = require("jsonwebtoken");

app.use(cors());

const server = http.createServer(app);
const wss = new WebSocket.WebSocketServer({ server });

/* ================= JWT ================= */

const JWT_SECRET = "SUPER_SECRET_KEY";

function verifyToken(token) {
  try {
    return jwt.verify(token, JWT_SECRET);
  } catch {
    return null;
  }
}

/* ================= CONSTANTS ================= */

const ONE_HOUR = 60 * 60 * 1000;
const HEARTBEAT_INTERVAL = 30_000;
const MAX_MESSAGES = 1000;
const PORT = process.env.PORT || 8080;
const DEFAULT_ROOM = "global";

/* ================= STATE ================= */

const rooms = new Map();
const messagesByRoom = new Map();

/* ================= HELPERS ================= */

function ensureRoom(roomId) {
  if (!rooms.has(roomId)) {
    rooms.set(roomId, new Set());
    messagesByRoom.set(roomId, []);
  }
}

function joinRoom(ws, roomId) {
  leaveRoom(ws);

  ensureRoom(roomId);

  rooms.get(roomId).add(ws);
  ws.roomId = roomId;

  ws.send(
    JSON.stringify({
      type: "INIT_MESSAGES",
      payload: messagesByRoom.get(roomId),
    })
  );
}

function leaveRoom(ws) {
  if (!ws.roomId) return;

  const room = rooms.get(ws.roomId);
  if (room) {
    room.delete(ws);
    if (room.size === 0) {
      rooms.delete(ws.roomId);
      messagesByRoom.delete(ws.roomId);
    }
  }

  ws.roomId = null;
}

function broadcastToRoom(roomId, message) {
  const room = rooms.get(roomId);
  if (!room) return;

  const data = JSON.stringify(message);

  room.forEach((client) => {
    if (client.readyState === WebSocket.OPEN) {
      client.send(data);
    }
  });
}

function validateIncomingMessage(data) {
  return (
    data &&
    typeof data.message === "string" &&
    data.message.length > 0 &&
    data.message.length <= 500
  );
}

/* ================= WEBSOCKET ================= */

wss.on("connection", (ws, req) => {
  /* 🔐 JWT FROM HANDSHAKE */
  const params = new URLSearchParams(req.url.replace("/?", ""));
  const token = params.get("token");

  const payload = verifyToken(token);
  if (!payload) {
    ws.close(1008, "Invalid token");
    return;
  }

  ws.userId = payload.sub; // ✅ ЕДИНСТВЕННЫЙ источник userId
  ws.isAlive = true;

  ws.messageCount = 0;
  ws.lastMessageTime = Date.now();

  ws.on("pong", () => {
    ws.isAlive = true;
  });

  joinRoom(ws, DEFAULT_ROOM);

  ws.on("message", (raw) => {
    let data;
    try {
      data = JSON.parse(raw.toString());
    } catch {
      return;
    }

    /* JOIN ROOM */
    if (data.type === "JOIN_ROOM") {
      joinRoom(ws, data.payload.roomId);
      return;
    }

    /* NEW MESSAGE */
    if (!validateIncomingMessage(data)) return;

    const now = Date.now();
    if (now - ws.lastMessageTime < 1000) {
      ws.messageCount++;
    } else {
      ws.messageCount = 1;
      ws.lastMessageTime = now;
    }

    if (ws.messageCount > 5) {
      ws.close(1008, "Rate limit exceeded");
      return;
    }

    const message = {
      senderId: ws.userId, // 🔥 НЕ ИЗ КЛИЕНТА
      messageId: crypto.randomUUID(),
      message: data.message,
      date: new Date().toISOString(),
    };

    const roomMessages = messagesByRoom.get(ws.roomId);
    roomMessages.push(message);

    if (roomMessages.length > MAX_MESSAGES) {
      roomMessages.shift();
    }

    broadcastToRoom(ws.roomId, {
      type: "NEW_MESSAGE",
      payload: message,
    });
  });

  ws.on("close", () => {
    leaveRoom(ws);
  });
});

/* ================= REST ================= */

app.delete("/:id", (req, res) => {
  const { id } = req.params;

  for (const [roomId, messages] of messagesByRoom.entries()) {
    const index = messages.findIndex((m) => m.messageId === id);
    if (index !== -1) {
      messages.splice(index, 1);

      broadcastToRoom(roomId, {
        type: "DELETE_MESSAGE",
        payload: id,
      });

      return res.json({ success: true });
    }
  }

  res.status(404).json({ success: false });
});

/* ================= CLEANUP ================= */

setInterval(() => {
  const cutoff = Date.now() - ONE_HOUR;

  for (const [roomId, messages] of messagesByRoom.entries()) {
    const filtered = messages.filter(
      (m) => new Date(m.date).getTime() > cutoff
    );

    if (filtered.length !== messages.length) {
      messagesByRoom.set(roomId, filtered);
      broadcastToRoom(roomId, {
        type: "INIT_MESSAGES",
        payload: filtered,
      });
    }
  }
}, ONE_HOUR);

setInterval(() => {
  wss.clients.forEach((ws) => {
    if (!ws.isAlive) return ws.terminate();
    ws.isAlive = false;
    ws.ping();
  });
}, HEARTBEAT_INTERVAL);

/* ================= START ================= */

server.listen(PORT, () => {
  console.log(`Listening on port ${PORT}`);
});
