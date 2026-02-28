require("dotenv").config();
const express = require("express");
const http = require("http");
const WebSocket = require("ws");
const fetch = require("node-fetch");
const path = require("path");

const app = express();
const server = http.createServer(app);
const wss = new WebSocket.Server({ server });

// ─── CONFIG ───
const API_KEY = process.env.YOUTUBE_API_KEY;
const CHANNEL_ID = process.env.YOUTUBE_CHANNEL_ID;
let VIDEO_ID = process.env.YOUTUBE_VIDEO_ID || "";
const PORT = process.env.PORT || 3000;

const YT_API = "https://www.googleapis.com/youtube/v3";

// ─── STATE ───
let liveChatId = null;
let nextPageToken = null;
let pollingInterval = 6000;
let pollTimer = null;
let seenMessages = new Set();
let connectedClients = new Set();
let totalMessages = 0;
let isPolling = false;

// ─── SERVE GAME ───
app.use(express.static(path.join(__dirname, "public")));

app.get("/api/status", (req, res) => {
  res.json({
    connected: liveChatId !== null,
    videoId: VIDEO_ID,
    liveChatId,
    clients: connectedClients.size,
    totalMessages,
    polling: isPolling,
  });
});

// Force restart with a specific video ID
app.get("/api/set-video/:id", (req, res) => {
  VIDEO_ID = req.params.id;
  liveChatId = null;
  nextPageToken = null;
  seenMessages.clear();
  console.log(`\n🔄 Video ID set to: ${VIDEO_ID}`);
  startYouTubeConnection();
  res.json({ ok: true, videoId: VIDEO_ID });
});

// ─── WEBSOCKET ───
wss.on("connection", (ws) => {
  connectedClients.add(ws);
  console.log(`🎮 Game client connected (${connectedClients.size} total)`);

  ws.send(
    JSON.stringify({
      type: "status",
      connected: liveChatId !== null,
      videoId: VIDEO_ID,
    }),
  );

  ws.on("close", () => {
    connectedClients.delete(ws);
    console.log(
      `🎮 Game client disconnected (${connectedClients.size} remaining)`,
    );
  });
});

function broadcast(data) {
  const msg = JSON.stringify(data);
  for (const client of connectedClients) {
    if (client.readyState === WebSocket.OPEN) {
      client.send(msg);
    }
  }
}

// ─── YOUTUBE API ───

async function findActiveLivestream() {
  // Method 1: Direct video ID
  if (VIDEO_ID) {
    console.log(`📺 Using provided Video ID: ${VIDEO_ID}`);
    return VIDEO_ID;
  }

  // Method 2: Search channel for active livestream
  if (!CHANNEL_ID) {
    console.error("❌ No VIDEO_ID or CHANNEL_ID provided in .env");
    return null;
  }

  console.log(`🔍 Searching for active livestream on channel: ${CHANNEL_ID}`);

  try {
    const url = `${YT_API}/search?part=id&channelId=${CHANNEL_ID}&type=video&eventType=live&key=${API_KEY}`;
    const res = await fetch(url);
    const data = await res.json();

    if (data.error) {
      console.error("❌ YouTube API error:", data.error.message);
      return null;
    }

    if (data.items && data.items.length > 0) {
      const vid = data.items[0].id.videoId;
      console.log(`✅ Found active livestream: ${vid}`);
      return vid;
    }

    console.log("⚠️  No active livestream found. Retrying in 30s...");
    return null;
  } catch (err) {
    console.error("❌ Error searching livestream:", err.message);
    return null;
  }
}

async function getLiveChatId(videoId) {
  try {
    const url = `${YT_API}/videos?part=liveStreamingDetails,snippet&id=${videoId}&key=${API_KEY}`;
    const res = await fetch(url);
    const data = await res.json();

    if (data.error) {
      console.error("❌ API error:", data.error.message);
      return null;
    }

    if (!data.items || data.items.length === 0) {
      console.error("❌ Video not found");
      return null;
    }

    const video = data.items[0];
    const chatId = video.liveStreamingDetails?.activeLiveChatId;

    if (!chatId) {
      console.log("⚠️  No active chat found. Stream might not be live yet.");
      return null;
    }

    console.log(`💬 Live Chat ID: ${chatId}`);
    console.log(`📺 Stream: ${video.snippet.title}`);
    return chatId;
  } catch (err) {
    console.error("❌ Error getting chat ID:", err.message);
    return null;
  }
}

async function pollChatMessages() {
  if (!liveChatId || isPolling) return;
  isPolling = true;

  try {
    let url = `${YT_API}/liveChat/messages?part=snippet,authorDetails&liveChatId=${liveChatId}&maxResults=200&key=${API_KEY}`;
    if (nextPageToken) url += `&pageToken=${nextPageToken}`;

    const res = await fetch(url);
    const data = await res.json();

    if (data.error) {
      if (data.error.code === 403) {
        console.error("❌ Chat ended or quota exceeded");
        stopPolling();
        setTimeout(startYouTubeConnection, 30000);
        return;
      }
      console.error("❌ Chat poll error:", data.error.message);
      return;
    }

    nextPageToken = data.nextPageToken;
    pollingInterval = Math.max(3000, data.pollingIntervalMillis || 6000);

    if (data.items) {
      for (const item of data.items) {
        const msgId = item.id;
        if (seenMessages.has(msgId)) continue;
        seenMessages.add(msgId);

        // Keep set manageable
        if (seenMessages.size > 10000) {
          const arr = [...seenMessages];
          seenMessages = new Set(arr.slice(-5000));
        }

        const user = item.authorDetails.displayName;
        const msg = item.snippet.displayMessage;
        const isMod = item.authorDetails.isChatModerator;
        const isOwner = item.authorDetails.isChatOwner;
        const isMember = item.authorDetails.isChatSponsor;
        const pfp = item.authorDetails.profileImageUrl;

        totalMessages++;

        broadcast({
          type: "chat",
          user,
          msg,
          isMod,
          isOwner,
          isMember,
          pfp,
          time: Date.now(),
        });
      }
    }
  } catch (err) {
    console.error("❌ Poll error:", err.message);
  } finally {
    isPolling = false;
  }
}

function startPolling() {
  stopPolling();
  console.log(`🔄 Polling chat every ${pollingInterval}ms`);

  // Initial poll
  pollChatMessages();

  pollTimer = setInterval(() => {
    pollChatMessages();
  }, pollingInterval);
}

function stopPolling() {
  if (pollTimer) {
    clearInterval(pollTimer);
    pollTimer = null;
  }
}

async function startYouTubeConnection() {
  console.log("\n══════════════════════════════════");
  console.log("  🏁 Flag Battle Royale Server");
  console.log("══════════════════════════════════\n");

  // Find livestream
  const videoId = await findActiveLivestream();

  if (!videoId) {
    console.log("⏳ Will retry in 30 seconds...");
    broadcast({
      type: "status",
      connected: false,
      message: "Searching for livestream...",
    });
    setTimeout(startYouTubeConnection, 30000);
    return;
  }

  VIDEO_ID = videoId;

  // Get chat ID
  const chatId = await getLiveChatId(videoId);

  if (!chatId) {
    console.log("⏳ Will retry in 30 seconds...");
    broadcast({
      type: "status",
      connected: false,
      message: "Waiting for stream to go live...",
    });
    setTimeout(startYouTubeConnection, 30000);
    return;
  }

  liveChatId = chatId;
  broadcast({ type: "status", connected: true, videoId: VIDEO_ID });

  // Start polling
  startPolling();
}

// ─── START ───
server.listen(PORT, () => {
  console.log(`\n🌐 Game running at: http://localhost:${PORT}`);
  console.log(`📋 Status page: http://localhost:${PORT}/api/status`);
  console.log(`\n📌 OBS Browser Source URL: http://localhost:${PORT}\n`);
  startYouTubeConnection();
});

// Graceful shutdown
process.on("SIGINT", () => {
  console.log("\n🛑 Shutting down...");
  stopPolling();
  server.close();
  process.exit(0);
});
