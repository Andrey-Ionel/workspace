const express = require("express");
const app = express();
const cors = require("cors");
const http = require("http");
const WebSocket = require("ws");
const { Redis } = require("@upstash/redis");
const crypto = require("crypto");

app.use(cors());

const server = http.createServer(app);
const wss = new WebSocket.WebSocketServer({ server });

const redis = new Redis({
  url: process.env.UPSTASH_REDIS_REST_URL,
  token: process.env.UPSTASH_REDIS_REST_TOKEN,
});

const ONE_WEEK = 7 * 24 * 60 * 60 * 1000;
const ONE_HOUR = 60 * 60 * 1000;
const HEARTBEAT_INTERVAL = 30_000;
const interval = ONE_HOUR;
const MAX_MESSAGES = 1000;
const PORT = process.env.PORT || 8080;
const DEFAULT_ROOM = "global";

const rooms = new Map();

let messagesByRoom = {
  [DEFAULT_ROOM]: [],
};

function joinRoom(ws, roomId) {
  leaveRoom(ws);

  if (!rooms.has(roomId)) {
    rooms.set(roomId, new Set());
    messagesByRoom[roomId] = [];
  }

  rooms.get(roomId).add(ws);
  ws.roomId = roomId;

  ws.send(
    JSON.stringify({
      type: "INIT_MESSAGES",
      payload: messagesByRoom[roomId],
    })
  );
}

function leaveRoom(ws) {
  if (!ws.roomId) return;

  const room = rooms.get(ws.roomId);

  if (room) {
    room.delete(ws);
    if (room.size === 0) rooms.delete(ws.roomId);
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

async function publishEvent(event) {
  await redis.lpush("chat-events", JSON.stringify(event));
}

async function consumeEvents() {
  while (true) {
    const raw = await redis.rpop("chat-events");

    if (raw) {
      const event = JSON.parse(raw);
      handleRedisEvent(event);
    }

    await new Promise((r) => setTimeout(r, 200));
  }
}

function handleRedisEvent(event) {
  const { type, roomId, payload } = event;

  if (!messagesByRoom[roomId]) {
    messagesByRoom[roomId] = [];
  }

  if (type === "NEW_MESSAGE") {
    messagesByRoom[roomId].push(payload);

    if (messagesByRoom[roomId].length > MAX_MESSAGES) {
      messagesByRoom[roomId].shift();
    }
  }

  if (type === "DELETE_MESSAGE") {
    messagesByRoom[roomId] = messagesByRoom[roomId].filter(
      (m) => m.messageId !== payload
    );
  }

  broadcastToRoom(roomId, { type, payload });
}

function validateIncomingMessage(data) {
  if (!data) return false;
  if (typeof data.message !== "string") return false;
  if (data.message.length === 0) return false;
  if (data.message.length > 500) return false;
  return true;
}

wss.on("connection", function connection(ws) {
  ws.isAlive = true;
  ws.clientId = crypto.randomUUID();
  ws.messageCount = 0;
  ws.lastMessageTime = Date.now();

  ws.on("pong", () => {
    ws.isAlive = true;
  });

  joinRoom(ws, DEFAULT_ROOM);

  ws.on("message", function incoming(socketString) {
    let socket;

    try {
      socket = JSON.parse(socketString.toString());
    } catch {
      return;
    }

    if (socket.type === "JOIN_ROOM") {
      joinRoom(ws, socket.payload.roomId);
      return;
    }

    if (!validateIncomingMessage(socket)) return;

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

    const socketMessage = {
      senderId: socket.senderId.toString(),
      messageId: socket.messageId.toString(),
      message: socket.message.toString(),
      date: socket.date.toString(),
    };

    const roomMessages = messagesByRoom[ws.roomId];

    roomMessages.push(socketMessage);

    if (roomMessages.length > MAX_MESSAGES) {
      roomMessages.shift();
    }

    broadcastToRoom(ws.roomId, {
      type: "NEW_MESSAGE",
      payload: socketMessage,
    });
  });

  ws.on("close", () => {
    leaveRoom(ws);
  });
});

app.get("/", (req, res) => {
  res.json(messagesByRoom[DEFAULT_ROOM]);
});

app.get("/users", (req, res) => {
  console.log("GET /users called");
  res.json([
    { id: 1, name: "User 1" },
    { id: 2, name: "User 2" },
  ]);
});

app.delete("/:id", (req, res) => {
  const itemId = req.params.id;

  for (const roomId in messagesByRoom) {
    const messages = messagesByRoom[roomId];
    const index = messages.findIndex((m) => m.messageId === itemId);

    if (index !== -1) {
      messages.splice(index, 1);

      broadcastToRoom(roomId, {
        type: "DELETE_MESSAGE",
        payload: itemId,
      });

      return res.status(200).json({
        success: true,
        message: `Deleted from room ${roomId}`,
      });
    }
  }

  res.status(404).json({
    success: false,
    message: "Message not found",
  });
});

function isMessageOlderThanAWeek(message) {
  const weekAgo = new Date();
  weekAgo.setDate(weekAgo.getDate() - 7);
  return new Date(message.date) < weekAgo;
}

function isMessageOlderThanOneHour(message) {
  const hourAgo = new Date(Date.now() - ONE_HOUR);
  return new Date(message.date) < hourAgo;
}

function removeOldMessages() {
  const cutoff = Date.now() - ONE_HOUR;

  for (const roomId in messagesByRoom) {
    const before = messagesByRoom[roomId].length;

    messagesByRoom[roomId] = messagesByRoom[roomId].filter(
      (m) => new Date(m.date).getTime() > cutoff
    );

    if (messagesByRoom[roomId].length !== before) {
      broadcastToRoom(roomId, {
        type: "INIT_MESSAGES",
        payload: messagesByRoom[roomId],
      });
    }
  }
}

setInterval(removeOldMessages, interval);

setInterval(() => {
  wss.clients.forEach((ws) => {
    if (ws.isAlive === false) {
      return ws.terminate();
    }

    ws.isAlive = false;
    ws.ping();
  });
}, HEARTBEAT_INTERVAL);

function shutdown(signal) {
  console.log(`Received ${signal}. Shutting down gracefully...`);

  server.close(() => {
    console.log("HTTP server closed");
  });

  wss.clients.forEach((ws) => {
    try {
      ws.close(1001, "Server shutdown");
    } catch {}
  });

  setTimeout(() => {
    console.log("Process terminated");
    process.exit(0);
  }, 3000);
}

process.on("SIGINT", () => shutdown("SIGINT"));
process.on("SIGTERM", () => shutdown("SIGTERM"));

server.listen(PORT, () => {
  console.log(`Listening on port ${PORT}`);
});
