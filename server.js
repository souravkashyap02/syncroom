const express = require("express");
const http = require("http");
const { Server } = require("socket.io");
const crypto = require("crypto");

const app = express();
const server = http.createServer(app);
const io = new Server(server, {
  cors: { origin: "*" },
  maxHttpBufferSize: 1e6
});

const PORT = process.env.PORT || 3000;
const rooms = new Map();

app.disable("x-powered-by");
app.use(express.static("public", { extensions: ["html"] }));
app.get("/health", (_req, res) => res.json({ ok: true, app: "SyncRoom" }));

function makeCode() {
  let code;
  do {
    code = String(crypto.randomInt(0, 1000000)).padStart(6, "0");
  } while (rooms.has(code));
  return code;
}

function cleanText(value, maxLength = 500) {
  return String(value ?? "").replace(/[\u0000-\u001f\u007f]/g, " ").trim().slice(0, maxLength);
}

function validVideoId(value) {
  const id = cleanText(value, 20);
  return /^[a-zA-Z0-9_-]{11}$/.test(id) ? id : null;
}

function getPlaybackState(room) {
  return {
    videoId: room.videoId,
    currentTime: room.currentTime,
    playing: room.playing,
    updatedAt: room.updatedAt,
    hostId: room.hostId
  };
}

function snapshot(room) {
  return {
    code: room.code,
    ...getPlaybackState(room),
    participants: [...room.members.values()].map(({ id, nickname }) => ({ id, nickname })),
    chat: room.chat.slice(-100),
    reactions: room.reactions.slice(-30),
    notes: room.notes
  };
}

function broadcastMembers(room) {
  io.to(room.code).emit("room:members", [...room.members.values()].map(({ id, nickname }) => ({ id, nickname })));
}

function sendPlaybackState(room, target = room.code) {
  io.to(target).emit("video:sync", getPlaybackState(room));
}

function removeMember(socket) {
  const code = socket.data.roomCode;
  if (!code) return;
  const room = rooms.get(code);
  if (!room) {
    socket.data.roomCode = null;
    return;
  }

  room.members.delete(socket.id);
  socket.leave(code);
  socket.data.roomCode = null;

  if (room.hostId === socket.id) {
    // Map preserves join order, so the earliest remaining member becomes host.
    const nextHost = room.members.keys().next().value || null;
    room.hostId = nextHost;
    room.updatedAt = Date.now();
    io.to(code).emit("room:host", { hostId: nextHost });
    sendPlaybackState(room);
  }

  if (room.members.size === 0) {
    rooms.delete(code);
  } else {
    broadcastMembers(room);
  }
}

io.on("connection", (socket) => {
  socket.on("room:create", ({ nickname } = {}, callback = () => {}) => {
    removeMember(socket);
    const code = makeCode();
    const room = {
      code,
      hostId: socket.id,
      videoId: null,
      currentTime: 0,
      playing: false,
      updatedAt: Date.now(),
      members: new Map(),
      chat: [],
      reactions: [],
      notes: []
    };
    rooms.set(code, room);
    const member = { id: socket.id, nickname: cleanText(nickname, 24) || "Guest" };
    room.members.set(socket.id, member);
    socket.join(code);
    socket.data.roomCode = code;
    callback({ ok: true, code, hostId: socket.id, state: snapshot(room) });
    broadcastMembers(room);
  });

  socket.on("room:join", ({ code, nickname } = {}, callback = () => {}) => {
    removeMember(socket);
    const safeCode = cleanText(code, 6);
    const room = rooms.get(safeCode);
    if (!room) return callback({ ok: false, error: "Room not found. Check the 6-digit code." });

    const member = { id: socket.id, nickname: cleanText(nickname, 24) || "Guest" };
    room.members.set(socket.id, member);
    // Defensive fallback: the first member in a room with no host becomes host.
    if (!room.hostId) room.hostId = socket.id;
    socket.join(safeCode);
    socket.data.roomCode = safeCode;
    callback({ ok: true, code: safeCode, hostId: room.hostId, state: snapshot(room) });
    broadcastMembers(room);
  });

  socket.on("room:leave", () => removeMember(socket));

  socket.on("video:change", ({ videoId } = {}) => {
    const room = rooms.get(socket.data.roomCode);
    if (!room || room.hostId !== socket.id) return;
    const id = validVideoId(videoId);
    if (!id) return;
    room.videoId = id;
    room.currentTime = 0;
    room.playing = false;
    room.updatedAt = Date.now();
    io.to(room.code).emit("video:change", { videoId: id, ...getPlaybackState(room), by: socket.id });
  });

  socket.on("video:control", ({ action, currentTime } = {}) => {
    const room = rooms.get(socket.data.roomCode);
    if (!room) return;

    // Guests can never change playback. If they try, immediately return the
    // authoritative host state to that guest so their player snaps back.
    if (room.hostId !== socket.id) {
      sendPlaybackState(room, socket.id);
      return;
    }

    if (!["play", "pause", "seek"].includes(action)) return;
    const time = Number(currentTime);
    if (!Number.isFinite(time) || time < 0 || time > 86400) return;

    room.currentTime = time;
    if (action === "play") room.playing = true;
    if (action === "pause") room.playing = false;
    // A seek does not alter the current play/pause state.
    room.updatedAt = Date.now();
    sendPlaybackState(room);
  });

  socket.on("video:heartbeat", ({ currentTime, playing } = {}) => {
    const room = rooms.get(socket.data.roomCode);
    if (!room || room.hostId !== socket.id) return;
    const time = Number(currentTime);
    if (!Number.isFinite(time) || time < 0 || time > 86400) return;
    room.currentTime = time;
    room.playing = Boolean(playing);
    room.updatedAt = Date.now();
    // Broadcast every host heartbeat so guests can correct drift gently.
    sendPlaybackState(room);
  });

  socket.on("video:request-resync", () => {
    const room = rooms.get(socket.data.roomCode);
    if (!room || room.hostId === socket.id) return;
    sendPlaybackState(room, socket.id);
  });

  socket.on("chat:send", ({ message } = {}) => {
    const room = rooms.get(socket.data.roomCode);
    if (!room) return;
    const member = room.members.get(socket.id);
    const text = cleanText(message, 500);
    if (!member || !text) return;
    const item = { id: crypto.randomUUID(), nickname: member.nickname, message: text, at: Date.now() };
    room.chat.push(item);
    room.chat = room.chat.slice(-100);
    io.to(room.code).emit("chat:message", item);
  });

  socket.on("reaction:send", ({ emoji } = {}) => {
    const room = rooms.get(socket.data.roomCode);
    if (!room) return;
    const allowed = ["👏", "❤️", "😂", "🔥", "👍", "😮", "💡", "🎯"];
    if (!allowed.includes(emoji)) return;
    const member = room.members.get(socket.id);
    if (!member) return;
    const item = { id: crypto.randomUUID(), emoji, nickname: member.nickname, at: Date.now() };
    room.reactions.push(item);
    room.reactions = room.reactions.slice(-30);
    io.to(room.code).emit("reaction:new", item);
  });

  socket.on("notes:add", ({ text, currentTime } = {}) => {
    const room = rooms.get(socket.data.roomCode);
    const member = room?.members.get(socket.id);
    const noteText = cleanText(text, 1000);
    const time = Number(currentTime);
    if (!room || !member || !noteText || !Number.isFinite(time) || time < 0 || time > 86400) return;
    const note = {
      id: crypto.randomUUID(),
      text: noteText,
      time,
      nickname: member.nickname,
      done: false,
      createdAt: Date.now()
    };
    room.notes.push(note);
    io.to(room.code).emit("notes:added", note);
  });

  socket.on("notes:jump-request", ({ time } = {}) => {
    const room = rooms.get(socket.data.roomCode);
    if (!room || !room.videoId || room.hostId === socket.id) return;
    const target = Number(time);
    if (!Number.isFinite(target) || target < 0 || target > 86400) return;
    // A guest's note click is a request, not authority to seek. The host is
    // notified and may choose to seek; all clients remain host-controlled.
    io.to(room.hostId).emit("notes:jump-requested", { time: target, requester: socket.id });
  });

  socket.on("notes:toggle", ({ id, done } = {}) => {
    const room = rooms.get(socket.data.roomCode);
    if (!room) return;
    const note = room.notes.find((item) => item.id === id);
    if (!note) return;
    note.done = Boolean(done);
    io.to(room.code).emit("notes:updated", note);
  });

  socket.on("disconnect", () => removeMember(socket));
});

server.listen(PORT, () => {
  console.log(`SyncRoom is running on port ${PORT}`);
});
