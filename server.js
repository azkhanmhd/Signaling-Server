"use strict";

const crypto = require("node:crypto");
const http = require("node:http");
const { WebSocket, WebSocketServer } = require("ws");

const PORT = Number.parseInt(process.env.PORT || "10000", 10);
const HOST = "0.0.0.0";
const SIGNAL_PATH = "/signal";
const MAX_PAYLOAD_BYTES = 64 * 1024;
const MAX_ROOMS = 1000;
const ROOM_CODE_ALPHABET = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789";
const ROOM_CODE_LENGTH = 8;

// Rooms live in memory. This is intentionally a single-process, small-friends-group service.
const rooms = new Map();

const server = http.createServer((request, response) => {
  if (request.method === "GET" && request.url === "/health") {
    response.writeHead(200, { "content-type": "application/json" });
    response.end(JSON.stringify({ ok: true, rooms: rooms.size }));
    return;
  }

  response.writeHead(404, { "content-type": "text/plain" });
  response.end("Not found\n");
});

const wss = new WebSocketServer({
  server,
  path: SIGNAL_PATH,
  maxPayload: MAX_PAYLOAD_BYTES,
  perMessageDeflate: false,
});

function send(socket, message) {
  if (socket.readyState === WebSocket.OPEN) {
    socket.send(JSON.stringify(message));
  }
}

function sendError(socket, message) {
  send(socket, { type: "error", message });
}

function makeRoomCode() {
  let roomCode;
  do {
    roomCode = "";
    for (let index = 0; index < ROOM_CODE_LENGTH; index += 1) {
      roomCode += ROOM_CODE_ALPHABET[crypto.randomInt(ROOM_CODE_ALPHABET.length)];
    }
  } while (rooms.has(roomCode));
  return roomCode;
}

function removeRoom(roomCode, closedSocket) {
  const room = rooms.get(roomCode);
  if (!room) return;

  rooms.delete(roomCode);
  const other = room.host === closedSocket ? room.client : room.host;
  if (other && other.readyState === WebSocket.OPEN) {
    send(other, { type: "room_closed", message: "The other player disconnected." });
    other.close(4001, "Room closed");
  }
  if (room.host) room.host.roomCode = null;
  if (room.client) room.client.roomCode = null;
}

function leaveRoom(socket) {
  const roomCode = socket.roomCode;
  if (!roomCode) return;

  const room = rooms.get(roomCode);
  socket.roomCode = null;
  if (!room) return;

  if (room.host === socket) {
    removeRoom(roomCode, socket);
    return;
  }

  if (room.client === socket) {
    room.client = null;
    if (room.host && room.host.readyState === WebSocket.OPEN) {
      send(room.host, { type: "peer_left" });
    }
  }
}

function createRoom(socket) {
  if (socket.roomCode) {
    sendError(socket, "Leave your current room before creating another.");
    return;
  }
  if (rooms.size >= MAX_ROOMS) {
    sendError(socket, "The server is full. Try again later.");
    return;
  }

  const roomCode = makeRoomCode();
  rooms.set(roomCode, { host: socket, client: null });
  socket.roomCode = roomCode;
  socket.role = "host";
  send(socket, { type: "created", roomCode, peerId: 1 });
}

function joinRoom(socket, message) {
  if (socket.roomCode) {
    sendError(socket, "Leave your current room before joining another.");
    return;
  }
  if (typeof message.roomCode !== "string") {
    sendError(socket, "A room code is required.");
    return;
  }

  const roomCode = message.roomCode.trim().toUpperCase();
  const room = rooms.get(roomCode);
  if (!room) {
    sendError(socket, "Room not found. Ask the host to create a new room.");
    return;
  }
  if (room.client) {
    sendError(socket, "That room already has a friend connected.");
    return;
  }

  room.client = socket;
  socket.roomCode = roomCode;
  socket.role = "client";
  send(socket, { type: "joined", roomCode, peerId: 2, hostPeerId: 1 });
  send(room.host, { type: "peer_joined", peerId: 2 });
}

function relaySignal(socket, message) {
  const room = rooms.get(socket.roomCode);
  if (!room) {
    sendError(socket, "Join a room before sending WebRTC setup messages.");
    return;
  }

  const recipient = socket.role === "host" ? room.client : room.host;
  if (!recipient || recipient.readyState !== WebSocket.OPEN) {
    sendError(socket, "The other player is not connected yet.");
    return;
  }

  if (message.type === "offer" && socket.role !== "host") {
    sendError(socket, "Only the host can send the WebRTC offer.");
    return;
  }
  if (message.type === "answer" && socket.role !== "client") {
    sendError(socket, "Only the joining player can send the WebRTC answer.");
    return;
  }

  let forwarded;
  if (message.type === "offer" || message.type === "answer") {
    if (typeof message.sdp !== "string" || message.sdp.length > 48_000) {
      sendError(socket, "Invalid or oversized session description.");
      return;
    }
    forwarded = { type: message.type, sdp: message.sdp };
  } else if (message.type === "ice_candidate") {
    if (
      typeof message.candidate !== "string"
      || message.candidate.length > 4_000
      || typeof message.mid !== "string"
      || message.mid.length > 256
      || !Number.isInteger(message.index)
      || message.index < 0
    ) {
      sendError(socket, "Invalid ICE candidate.");
      return;
    }
    forwarded = {
      type: "ice_candidate",
      candidate: message.candidate,
      mid: message.mid,
      index: message.index,
    };
  } else {
    sendError(socket, "Unknown message type.");
    return;
  }

  forwarded.from = socket.role;
  send(recipient, forwarded);
}

wss.on("connection", (socket) => {
  socket.roomCode = null;
  socket.role = null;
  socket.isAlive = true;
  socket.on("pong", () => { socket.isAlive = true; });

  socket.on("message", (raw) => {
    let message;
    try {
      message = JSON.parse(raw.toString());
    } catch {
      sendError(socket, "Send a valid JSON message.");
      return;
    }
    if (!message || typeof message !== "object" || Array.isArray(message)) {
      sendError(socket, "Send a JSON object.");
      return;
    }

    switch (message.type) {
      case "create":
        createRoom(socket);
        break;
      case "join":
        joinRoom(socket, message);
        break;
      case "offer":
      case "answer":
      case "ice_candidate":
        relaySignal(socket, message);
        break;
      case "leave":
        leaveRoom(socket);
        send(socket, { type: "left" });
        break;
      default:
        sendError(socket, "Unknown message type.");
    }
  });

  socket.on("close", () => leaveRoom(socket));
  socket.on("error", () => leaveRoom(socket));
});

const heartbeat = setInterval(() => {
  for (const socket of wss.clients) {
    if (!socket.isAlive) {
      socket.terminate();
      continue;
    }
    socket.isAlive = false;
    socket.ping();
  }
}, 30_000);

server.listen(PORT, HOST, () => {
  console.log(`Signaling server listening on ${HOST}:${PORT}; WebSocket path ${SIGNAL_PATH}`);
});

function shutdown() {
  clearInterval(heartbeat);
  for (const socket of wss.clients) socket.close(1001, "Server shutting down");
  server.close(() => process.exit(0));
}

process.on("SIGTERM", shutdown);
process.on("SIGINT", shutdown);
