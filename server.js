
require("dotenv").config();

const express = require("express");
const http = require("http");
const { Server } = require("socket.io");
const mediasoup = require("mediasoup");

const app = express();
const httpServer = http.createServer(app);

const PORT = process.env.PORT || 8870;
const FRONTEND_ORIGIN = process.env.FRONTEND_ORIGIN;
const ANNOUNCED_IP = process.env.MEDIASOUP_ANNOUNCED_IP;

// Configure the public address and frontend origin before starting.
if (!FRONTEND_ORIGIN || !ANNOUNCED_IP) {
  throw new Error(
    "Set FRONTEND_ORIGIN and MEDIASOUP_ANNOUNCED_IP in .env"
  );
}

const io = new Server(httpServer, {
  cors: {
    origin: "*",
    methods: ["GET", "POST"],
  },
});

const ROOM_ID = "dc-conference-room";
const MAX_PARTICIPANTS = 100;

const mediaCodecs = [
  {
    kind: "audio",
    mimeType: "audio/opus",
    clockRate: 48000,
    channels: 2,
  },
  {
    kind: "video",
    mimeType: "video/VP8",
    clockRate: 90000,
    parameters: {},
  },
];

let worker;
let router;

// Each peer: { username, transports, producers, consumers }
const peers = new Map();

async function createMediaServer() {
  worker = await mediasoup.createWorker({
    rtcMinPort: 40000,
    rtcMaxPort: 49999,
  });

  worker.on("died", (error) => {
    console.error("❌ MEDIASOUP WORKER DIED:", error);
  });

  console.log("✅ Mediasoup worker created:", worker.pid);

  router = await worker.createRouter({ mediaCodecs });

  router.on("workerclose", () => {
    console.error("❌ Router closed because its worker closed");
  });

  router.on("close", () => {
    console.error("❌ Mediasoup router closed");
  });

  console.log("✅ Mediasoup router created:", router.id);

  console.log("Mediasoup worker and room router are ready.");
}

function reply(callback, data) {
  if (typeof callback === "function") callback(data);
}

function getPeer(socket) {
  const peer = peers.get(socket.id);
  if (!peer) throw new Error("Join the room first.");
  return peer;
}

function getTransport(socket, transportId) {
  const peer = getPeer(socket);
  const transport = peer.transports.get(transportId);

  if (!transport) throw new Error("Transport not found.");

  return transport;
}

async function createWebRtcTransport(socket) {
  const peer = getPeer(socket);

  const transport = await router.createWebRtcTransport({
    listenInfos: [
      {
        protocol: "udp",
        ip: "0.0.0.0",
        announcedAddress: ANNOUNCED_IP,
        portRange: { min: 40000, max: 49999 },
      },
      {
        protocol: "tcp",
        ip: "0.0.0.0",
        announcedAddress: ANNOUNCED_IP,
        portRange: { min: 40000, max: 49999 },
      },
    ],
    enableUdp: true,
    enableTcp: true,
    preferUdp: true,
    initialAvailableOutgoingBitrate: 1000000,
  });

  peer.transports.set(transport.id, transport);

  transport.on("dtlsstatechange", (state) => {
    if (state === "closed") transport.close();
  });

  transport.on("close", () => {
    peer.transports.delete(transport.id);
  });

  return transport;
}

function removePeer(socketId) {
  const peer = peers.get(socketId);
  if (!peer) return;

  // Tell everyone else to remove this participant's tiles.
  io.to(ROOM_ID).emit("peerLeft", { peerId: socketId });

  for (const consumer of peer.consumers.values()) {
    consumer.close();
  }

  for (const producer of peer.producers.values()) {
    producer.close();
  }

  for (const transport of peer.transports.values()) {
    transport.close();
  }

  peers.delete(socketId);

  console.log(`${peer.username} left the room.`);
}

app.get("/", (_req, res) => {
  res.json({ status: "DC Conference Call signaling server is running" });
});

io.on("connection", (socket) => {
  console.log("Client connected:", socket.id);

  // 1. Join the single conference room.
  socket.on("joinRoom", async (data, callback) => {
    try {
      if (peers.has(socket.id)) {
        throw new Error("Already joined.");
      }

      const username =
        typeof data?.username === "string"
          ? data.username.trim().slice(0, 40)
          : "";

      if (!username) throw new Error("Enter a valid username.");

      if (peers.size >= MAX_PARTICIPANTS) {
        throw new Error("The room is full.");
      }

      peers.set(socket.id, {
        username,
        transports: new Map(),
        producers: new Map(),
        consumers: new Map(),
      });

      await socket.join(ROOM_ID);

      const existingPeers = [...peers.entries()]
        .filter(([id]) => id !== socket.id)
        .map(([peerId, peer]) => ({
          peerId,
          username: peer.username,
          producers: [...peer.producers.values()].map((producer) => ({
            producerId: producer.id,
            kind: producer.kind,
          })),
        }));

      // Tell existing participants about the new participant.
      socket.to(ROOM_ID).emit("peerJoined", {
        peerId: socket.id,
        username,
      });

      reply(callback, {
        ok: true,
        peerId: socket.id,
        routerRtpCapabilities: router.rtpCapabilities,
        peers: existingPeers,
      });

      console.log(`${username} joined the room.`);
    } catch (error) {
      reply(callback, { ok: false, error: error.message });
    }
  });

  // 2. Create a send or receive transport.
  socket.on("createWebRtcTransport", async (payload = {}, callback) => {
    try {
      console.log("📡 Creating WebRTC transport for:", socket.id);
      console.log("Worker closed:", worker.closed);
      console.log("Router closed:", router.closed);
      console.log("Transport direction:", payload.direction);

      if (worker.closed || router.closed) {
        throw new Error("Mediasoup worker or router is closed.");
      }

      const transport = await router.createWebRtcTransport({
        listenInfos: [
          {
            protocol: "udp",
            ip: "0.0.0.0",
            announcedAddress: ANNOUNCED_IP,
          },
          {
            protocol: "tcp",
            ip: "0.0.0.0",
            announcedAddress: ANNOUNCED_IP,
          },
        ],
        enableUdp: true,
        enableTcp: true,
        preferUdp: true,
      });

      const peer = peers.get(socket.id);

      if (!peer) {
        transport.close();
        throw new Error("Join the room before creating a transport.");
      }

      peer.transports.set(transport.id, transport);

      transport.on("dtlsstatechange", (state) => {
        console.log(`Transport ${transport.id} DTLS state:`, state);

        if (state === "closed") {
          transport.close();
        }
      });

      transport.on("close", () => {
        peer.transports.delete(transport.id);
      });

      console.log("✅ WebRTC transport created:", transport.id);

      callback({
        id: transport.id,
        iceParameters: transport.iceParameters,
        iceCandidates: transport.iceCandidates,
        dtlsParameters: transport.dtlsParameters,
        sctpParameters: transport.sctpParameters,
      });
    } catch (error) {
      console.error("❌ createWebRtcTransport failed:", error);

      if (typeof callback === "function") {
        callback({
          ok: false,
          error: error.message,
        });
      }
    }
  });

  // 3. Connect the server transport to the client's DTLS parameters.
  socket.on("connectTransport", async (data, callback) => {
    try {
      const transport = getTransport(socket, data.transportId);

      await transport.connect({
        dtlsParameters: data.dtlsParameters,
      });

      reply(callback, { ok: true });
    } catch (error) {
      reply(callback, { ok: false, error: error.message });
    }
  });

  // 4. Publish microphone or camera media.
  socket.on("produce", async (data, callback) => {
    console.log("🎥 Produce request received:", {
      peerId: socket.id,
      kind: data.kind,
    });
    try {
      const peer = getPeer(socket);
      const transport = getTransport(socket, data.transportId);

      if (!["audio", "video"].includes(data.kind)) {
        throw new Error("Unsupported media kind.");
      }

      const producer = await transport.produce({
        kind: data.kind,
        rtpParameters: data.rtpParameters,
      });

      peer.producers.set(producer.id, producer);

      producer.on("transportclose", () => {
        peer.producers.delete(producer.id);
      });

      producer.on("close", () => {
        peer.producers.delete(producer.id);
        io.to(ROOM_ID).emit("producerClosed", {
          peerId: socket.id,
          producerId: producer.id,
        });
      });

      reply(callback, { ok: true, id: producer.id });

      // Tell other participants they can consume this producer.
      socket.to(ROOM_ID).emit("newProducer", {
        peerId: socket.id,
        username: peer.username,
        producerId: producer.id,
        kind: producer.kind,
      });
    } catch (error) {
      reply(callback, { ok: false, error: error.message });
    }
  });

  socket.on("pauseProducer", async (data, callback) => {
    try {
      const peer = getPeer(socket);
      const producer = peer.producers.get(data.producerId);

      if (!producer) {
        throw new Error("Producer not found.");
      }

      await producer.pause();
      reply(callback, { ok: true });
    } catch (error) {
      reply(callback, { ok: false, error: error.message });
    }
  });

  socket.on("resumeProducer", async (data, callback) => {
    try {
      const peer = getPeer(socket);
      const producer = peer.producers.get(data.producerId);

      if (!producer) {
        throw new Error("Producer not found.");
      }

      await producer.resume();
      reply(callback, { ok: true });
    } catch (error) {
      reply(callback, { ok: false, error: error.message });
    }
  });

  // 5. Receive another participant's media.
  socket.on("consume", async (data, callback) => {
    try {
      const peer = getPeer(socket);
      const transport = getTransport(socket, data.transportId);

      if (!router.canConsume({
        producerId: data.producerId,
        rtpCapabilities: data.rtpCapabilities,
      })) {
        throw new Error("This media cannot be consumed.");
      }

      const consumer = await transport.consume({
        producerId: data.producerId,
        rtpCapabilities: data.rtpCapabilities,
        paused: true,
      });

      peer.consumers.set(consumer.id, consumer);

      consumer.on("transportclose", () => {
        peer.consumers.delete(consumer.id);
      });

      consumer.on("producerclose", () => {
        peer.consumers.delete(consumer.id);

        if (!consumer.closed) consumer.close();

        socket.emit("consumerClosed", {
          consumerId: consumer.id,
          producerId: data.producerId,
        });
      });

      reply(callback, {
        ok: true,
        params: {
          id: consumer.id,
          producerId: consumer.producerId,
          kind: consumer.kind,
          rtpParameters: consumer.rtpParameters,
        },
      });
    } catch (error) {
      reply(callback, { ok: false, error: error.message });
    }
  });

  // 6. Resume only after the client has created its local consumer.
  socket.on("resumeConsumer", async (data, callback) => {
    try {
      const peer = getPeer(socket);
      const consumer = peer.consumers.get(data.consumerId);

      if (!consumer) throw new Error("Consumer not found.");

      await consumer.resume();
      reply(callback, { ok: true });
    } catch (error) {
      reply(callback, { ok: false, error: error.message });
    }
  });

  // 7. Handle intentional leave and unexpected disconnection.
  socket.on("leaveRoom", (callback) => {
    removePeer(socket.id);
    reply(callback, { ok: true });
  });

  socket.on("disconnect", (reason) => {
    removePeer(socket.id);
    console.log("Client disconnected:", socket.id);
    console.log("🔌 Socket disconnected:", socket.id, "Reason:", reason);
  });
});

createMediaServer()
  .then(() => {
    httpServer.listen(PORT, "0.0.0.0", () => {
      console.log(`Signaling server listening on port ${PORT}`);
    });
  })
  .catch((error) => {
    console.error("Failed to start mediasoup:", error);
    process.exit(1);
  });
