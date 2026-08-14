require("dotenv").config();

const express = require("express");
const http = require("http");
const WebSocket = require("ws");
const {
  startUpstoxStream,
  subscribeInstruments,
} = require("./services/upstoxWebSocket");

const app = express();

const server = http.createServer(app);

const wss = new WebSocket.Server({
  server,
  path: "/ws",
});

const PORT = process.env.PORT || 5000;

const UPSTOX_ACCESS_TOKEN = process.env.UPSTOX_ACCESS_TOKEN;

if (!UPSTOX_ACCESS_TOKEN) {
  console.error("UPSTOX_ACCESS_TOKEN is missing");
  process.exit(1);
}

let clients = new Set();

function broadcast(data) {
  const message = JSON.stringify(data);

  for (const client of clients) {
    if (client.readyState === WebSocket.OPEN) {
      client.send(message);
    }
  }
}

wss.on("connection", (client) => {
  console.log("Frontend WebSocket connected");

  clients.add(client);

  client.on("message", (rawMessage) => {
    try {
      const msg = JSON.parse(rawMessage.toString());
      if (msg.type === "subscribe" && Array.isArray(msg.instrument_keys)) {
        console.log(
          `Client requested subscription for ${msg.instrument_keys.length} instruments`,
        );
        subscribeInstruments(msg.instrument_keys, "full");
      }
    } catch (err) {
      console.error("Error parsing client WebSocket message:", err.message);
    }
  });

  client.on("close", () => {
    console.log("Frontend WebSocket disconnected");
    clients.delete(client);
  });

  client.on("error", (error) => {
    console.error("Frontend WebSocket error:", error);
    clients.delete(client);
  });
});

app.get("/", (req, res) => {
  res.json({
    status: "Backend running",
  });
});

server.listen(PORT, () => {
  console.log(`Server running on http://localhost:${PORT}`);
  startUpstoxStream(broadcast);
});
