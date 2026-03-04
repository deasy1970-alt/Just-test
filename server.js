const express = require('express');
const { WebSocketServer } = require('ws');
const cors = require('cors');
const { WebcastPushConnection } = require('tiktok-live-connector');
const http = require('http');

const app = express();
app.use(cors({ origin: '*' }));
app.use(express.json());

const server = http.createServer(app);
const wss = new WebSocketServer({ server });

const clients = new Set();
let tiktokConn = null;
let currentUsername = '';
let isConnected = false;

function broadcast(data) {
  const msg = JSON.stringify(data);
  for (const ws of clients) {
    if (ws.readyState === 1) ws.send(msg);
  }
}

async function startTikTok(username) {
  if (tiktokConn) { try { tiktokConn.disconnect(); } catch(e) {} tiktokConn = null; }
  currentUsername = username;
  console.log(`[TikTok] Connecting to @${username}...`);
  broadcast({ type: 'status', state: 'connecting', username });

  tiktokConn = new WebcastPushConnection(username, {
    processInitialData: false,
    enableExtendedGiftInfo: true,
    enableWebsocketUpgrade: true,
    requestPollingIntervalMs: 2000,
  });

  tiktokConn.on('gift', (data) => {
    if (data.giftType === 1 && !data.repeatEnd) return;
    const user = data.user || {};
    const gift = {
      type: 'gift',
      username:    user.uniqueId || user.nickname || 'viewer',
      displayName: user.nickname || user.uniqueId || 'viewer',
      locale:      user.locale   || null,
      region:      user.region   || null,
      language:    user.language || null,
      ttRegion:    user.tt_target_region || null,
      giftName:    data.giftName || (data.gift && data.gift.name) || 'Gift',
      diamonds:    data.diamondCount || (data.gift && data.gift.diamondCount) || 1,
      repeat:      data.repeatCount || 1,
      timestamp:   Date.now(),
    };
    console.log(`[Gift] @${gift.username} -> ${gift.giftName} (${gift.diamonds}💎) locale:${gift.locale||'?'}`);
    broadcast(gift);
  });

  tiktokConn.on('connected', (state) => {
    isConnected = true;
    console.log(`[TikTok] Connected! RoomId: ${state.roomId}`);
    broadcast({ type: 'status', state: 'live', username, roomId: state.roomId });
  });

  tiktokConn.on('disconnected', () => {
    isConnected = false;
    broadcast({ type: 'status', state: 'disconnected', username });
  });

  tiktokConn.on('error', (err) => {
    broadcast({ type: 'status', state: 'error', message: err.message || 'Koneksi error' });
  });

  tiktokConn.on('streamEnd', () => {
    isConnected = false;
    broadcast({ type: 'status', state: 'ended', username });
  });

  try {
    await tiktokConn.connect();
  } catch (err) {
    const msg = err.message || '';
    broadcast({
      type: 'status', state: 'error',
      message: msg.includes('not live') ? `@${username} tidak sedang LIVE` : msg
    });
  }
}

function stopTikTok() {
  if (tiktokConn) { try { tiktokConn.disconnect(); } catch(e) {} tiktokConn = null; }
  isConnected = false;
  broadcast({ type: 'status', state: 'disconnected', username: currentUsername });
}

wss.on('connection', (ws) => {
  clients.add(ws);
  console.log(`[WS] Client connected. Total: ${clients.size}`);
  ws.send(JSON.stringify({ type: 'status', state: isConnected ? 'live' : 'idle', username: currentUsername }));

  ws.on('message', (raw) => {
    try {
      const msg = JSON.parse(raw.toString());
      if (msg.type === 'connect' && msg.username) startTikTok(msg.username.replace('@','').trim());
      if (msg.type === 'disconnect') stopTikTok();
    } catch(e) {}
  });

  ws.on('close', () => { clients.delete(ws); });
  ws.on('error', () => clients.delete(ws));
});

app.get('/', (req, res) => res.json({
  status: 'running', tiktok: isConnected ? 'connected' : 'idle',
  username: currentUsername || null, clients: clients.size
}));

app.post('/connect', (req, res) => {
  const { username } = req.body;
  if (!username) return res.status(400).json({ error: 'Username required' });
  startTikTok(username);
  res.json({ ok: true, username });
});

app.post('/disconnect', (req, res) => { stopTikTok(); res.json({ ok: true }); });

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => console.log(`✅ Server running on port ${PORT}`));
