import express from "express";
import { createServer } from "http";
import { Server } from "socket.io";
import * as mediasoup from "mediasoup";
import { v4 as uuidv4 } from "uuid";
const app = express();
const httpServer = createServer(app);
const io = new Server(httpServer, { cors: { origin: "*", methods: ["GET","POST"] } });

/**
 * Simple in-memory rooms structure:
 * rooms = Map<roomId, { router, peers: Map<socketId, { transports: Map, producers: Map, consumers: Map }> }>
 */
const rooms = new Map();

// mediasoup worker (single for demo)
let worker;
(async () => {
  worker = await mediasoup.createWorker({
    rtcMinPort: 20000,
    rtcMaxPort: 20200,
  });
  worker.on("died", () => {
    console.error("mediasoup worker died, exiting in 2 seconds...");
    setTimeout(() => process.exit(1), 2000);
  });
  console.log("🧠 mediasoup worker created");
})();

// default codecs (audio + video)
const mediaCodecs = [
  { kind: "audio", mimeType: "audio/opus", clockRate: 48000, channels: 2 },
  { kind: "video", mimeType: "video/VP8", clockRate: 90000 },
];

io.on("connection", (socket) => {
  console.log("🔌 socket connected:", socket.id);

  // create room
  socket.on("createRoom", async ({ roomId }, callback) => {
    if (rooms.has(roomId)) return callback({ error: "Room exists" });
    const router = await worker.createRouter({ mediaCodecs });
    rooms.set(roomId, { router, peers: new Map() });
    console.log("Room created:", roomId);
    callback({ ok: true });
  });

  // join room - create peer entry
  socket.on("joinRoom", async ({ roomId }, callback) => {
    const room = rooms.get(roomId);
    if (!room) return callback({ error: "Room not found" });

    const peers = room.peers;
    peers.set(socket.id, { transports: new Map(), producers: new Map(), consumers: new Map() });
    socket.join(roomId);

    // return router RTP capabilities for mediasoup-client Device creation
    callback({ rtpCapabilities: room.router.rtpCapabilities });
    console.log(`${socket.id} joined ${roomId}`);
  });

  // create WebRTC transport on server for this peer
  socket.on("createWebRtcTransport", async ({ roomId }, callback) => {
    try {
      const room = rooms.get(roomId);
      if (!room) return callback({ error: "Room not found" });

      const router = room.router;

      const transport = await router.createWebRtcTransport({
        listenIps: [{ ip: "0.0.0.0", announcedIp: process.env.ANNOUNCED_IP || undefined }],
        enableUdp: true,
        enableTcp: true,
        preferUdp: true,
      });

      // store transport for this peer
      const peer = room.peers.get(socket.id);
      peer.transports.set(transport.id, transport);

      callback({
        id: transport.id,
        iceParameters: transport.iceParameters,
        iceCandidates: transport.iceCandidates,
        dtlsParameters: transport.dtlsParameters,
      });
    } catch (err) {
      console.error(err);
      callback({ error: err.message });
    }
  });

  // client asks server to connect transport (DTLS)
  socket.on("connectTransport", async ({ roomId, transportId, dtlsParameters }, callback) => {
    try {
      const room = rooms.get(roomId);
      if (!room) return callback({ error: "Room not found" });

      const transport = room.peers.get(socket.id).transports.get(transportId);
      if (!transport) return callback({ error: "Transport not found" });

      await transport.connect({ dtlsParameters });
      callback({ ok: true });
    } catch (err) {
      console.error(err);
      callback({ error: err.message });
    }
  });

  // client produces (send track to server)
  socket.on("produce", async ({ roomId, transportId, kind, rtpParameters }, callback) => {
    try {
      const room = rooms.get(roomId);
      if (!room) return callback({ error: "Room not found" });

      const transport = room.peers.get(socket.id).transports.get(transportId);
      if (!transport) return callback({ error: "Transport not found" });

      const producer = await transport.produce({ kind, rtpParameters });
      room.peers.get(socket.id).producers.set(producer.id, producer);

      // notify other peers in room that a new producer exists (so they can consume)
      socket.to(roomId).emit("newProducer", { producerId: producer.id, producerSocketId: socket.id, kind });

      callback({ id: producer.id });
    } catch (err) {
      console.error(err);
      callback({ error: err.message });
    }
  });

  // get list of producers in room (for new joiners)
  socket.on("getProducers", ({ roomId }, callback) => {
    const room = rooms.get(roomId);
    if (!room) return callback({ error: "Room not found" });

    const producers = [];
    for (const [peerId, peer] of room.peers.entries()) {
      for (const [prodId, producer] of peer.producers.entries()) {
        producers.push({ producerId: prodId, producerSocketId: peerId, kind: producer.kind });
      }
    }
    callback({ producers });
  });

  // create consumer on server for this peer (to consume a producer)
  socket.on("consume", async ({ roomId, consumerTransportId, producerId, rtpCapabilities }, callback) => {
    try {
      const room = rooms.get(roomId);
      if (!room) return callback({ error: "Room not found" });

      const router = room.router;
      if (!router.canConsume({ producerId, rtpCapabilities })) {
        return callback({ error: "Can't consume" });
      }

      const transport = room.peers.get(socket.id).transports.get(consumerTransportId);
      if (!transport) return callback({ error: "Transport not found" });

      const consumer = await transport.consume({
        producerId,
        rtpCapabilities,
        paused: false,
      });

      room.peers.get(socket.id).consumers.set(consumer.id, consumer);

      // send back consumer params to client to set up local consumer side
      callback({
        id: consumer.id,
        producerId: consumer.producerId,
        kind: consumer.kind,
        rtpParameters: consumer.rtpParameters,
      });
    } catch (err) {
      console.error(err);
      callback({ error: err.message });
    }
  });

  // client requests to close transport/producer/consumer on leave
  socket.on("disconnect", async () => {
    console.log("Client disconnected:", socket.id);
    for (const [roomId, room] of rooms.entries()) {
      if (room.peers.has(socket.id)) {
        // clean up producers
        const peer = room.peers.get(socket.id);
        for (const [, producer] of peer.producers.entries()) {
          try { await producer.close(); } catch (e) {}
          socket.to(roomId).emit("producerClosed", { producerId: producer.id, producerSocketId: socket.id });
        }
        // close transports
        for (const [, transport] of peer.transports.entries()) {
          try { await transport.close(); } catch (e) {}
        }
        room.peers.delete(socket.id);

        // if room empty, close router and remove room
        if (room.peers.size === 0) {
          try { await room.router.close(); } catch (e) {}
          rooms.delete(roomId);
          console.log("Room closed (empty):", roomId);
        } else {
          socket.to(roomId).emit("peerLeft", { peerId: socket.id });
        }
      }
    }
  });

  // helper: leaveRoom
  socket.on("leaveRoom", async ({ roomId }) => {
    socket.leave(roomId);
    // same cleanup as disconnect
    const room = rooms.get(roomId);
    if (room && room.peers.has(socket.id)) {
      const peer = room.peers.get(socket.id);
      for (const [, producer] of peer.producers.entries()) {
        try { await producer.close(); } catch (e) {}
        socket.to(roomId).emit("producerClosed", { producerId: producer.id, producerSocketId: socket.id });
      }
      for (const [, transport] of peer.transports.entries()) {
        try { await transport.close(); } catch (e) {}
      }
      room.peers.delete(socket.id);
      if (room.peers.size === 0) {
        try { await room.router.close(); } catch (e) {}
        rooms.delete(roomId);
      } else {
        socket.to(roomId).emit("peerLeft", { peerId: socket.id });
      }
    }
  });

});

const PORT = process.env.PORT || 5000;
httpServer.listen(PORT, () => console.log(`🚀 Server running on http://localhost:${PORT}`));
