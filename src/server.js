/**
 * TruNotify - Real-Time Notification System
 * Core Server: HTTP API + WebSocket Gateway + Redis Pub/Sub Consumer
 *
 * Run:  node src/server.js
 * Env:  REDIS_HOST, REDIS_PORT, PORT, LOG_LEVEL
 */

'use strict';

const express      = require('express');
const { createServer } = require('http');
const { WebSocketServer, WebSocket } = require('ws');
const Redis        = require('ioredis');
const { randomUUID } = require('crypto');   // built-in — no uuid package needed

// ─── Logger (no pino dep; structured JSON via console) ──────────────────────
const LOG_LEVEL = process.env.LOG_LEVEL || 'info';
const LEVELS    = { debug: 0, info: 1, warn: 2, error: 3, fatal: 4 };
const log = (level, obj, msg) => {
  if (LEVELS[level] < LEVELS[LOG_LEVEL]) return;
  const line = typeof obj === 'string' ? { msg: obj } : { ...obj, msg };
  console[level === 'fatal' || level === 'error' ? 'error' : 'log'](
    JSON.stringify({ level, time: Date.now(), ...line })
  );
};
const logger = {
  debug: (o, m) => log('debug', o, m),
  info:  (o, m) => log('info',  o, m),
  warn:  (o, m) => log('warn',  o, m),
  error: (o, m) => log('error', o, m),
  fatal: (o, m) => log('fatal', o, m),
};

// ─── Redis Connections ───────────────────────────────────────────────────────
// Three separate clients: pub, sub (blocking), commands
const REDIS_OPTS = {
  host:        process.env.REDIS_HOST || '127.0.0.1',
  port:        parseInt(process.env.REDIS_PORT || '6379', 10),
  lazyConnect: true,
  maxRetriesPerRequest: 3,
  enableReadyCheck: false,
};

const redisPub = new Redis(REDIS_OPTS);
const redisSub = new Redis(REDIS_OPTS);
const redisCmd = new Redis(REDIS_OPTS);

// FIX 1: Add error handlers so ioredis never fires "Unhandled error event"
const onRedisError = (name) => (err) =>
  logger.warn({ name, err: err.message }, 'Redis connection error');
redisPub.on('error', onRedisError('redisPub'));
redisSub.on('error', onRedisError('redisSub'));
redisCmd.on('error', onRedisError('redisCmd'));

// ─── WebSocket Connection Registry ──────────────────────────────────────────
// Map<userId, Set<WebSocket>> — supports multiple tabs/devices per user
const connections = new Map();

function registerConnection(userId, ws) {
  if (!connections.has(userId)) connections.set(userId, new Set());
  connections.get(userId).add(ws);
  logger.info({ userId, total: connections.get(userId).size }, 'WS connected');
}

function removeConnection(userId, ws) {
  const sockets = connections.get(userId);
  if (!sockets) return;
  sockets.delete(ws);
  if (sockets.size === 0) connections.delete(userId);
  logger.info({ userId }, 'WS disconnected');
}

function sendToUser(userId, payload) {
  const sockets = connections.get(userId);
  if (!sockets || sockets.size === 0) return 0;
  const msg = JSON.stringify(payload);
  let delivered = 0;
  for (const ws of sockets) {
    if (ws.readyState === WebSocket.OPEN) {
      ws.send(msg);
      delivered++;
    }
  }
  return delivered;
}

// FIX 2: Broadcast to ALL connected users on this node
function broadcastToAll(payload) {
  const msg = JSON.stringify(payload);
  let delivered = 0;
  for (const sockets of connections.values()) {
    for (const ws of sockets) {
      if (ws.readyState === WebSocket.OPEN) {
        ws.send(msg);
        delivered++;
      }
    }
  }
  return delivered;
}

// ─── HTTP + WebSocket Server ─────────────────────────────────────────────────
const app  = express();
app.use(express.json({ limit: '1mb' }));

const httpServer = createServer(app);
const wss        = new WebSocketServer({ server: httpServer, path: '/ws' });

wss.on('connection', (ws, req) => {
  const url    = new URL(req.url, 'http://localhost');
  const userId = url.searchParams.get('userId');

  if (!userId) {
    ws.close(4001, 'userId required');
    return;
  }

  ws.userId  = userId;
  ws.isAlive = true;
  registerConnection(userId, ws);

  // Drain any offline-queued messages immediately on connect
  deliverOfflineQueue(userId, ws);

  ws.on('pong',  () => { ws.isAlive = true; });
  ws.on('close', () => removeConnection(userId, ws));
  ws.on('error', (err) => logger.warn({ userId, err: err.message }, 'WS socket error'));
});

// Heartbeat: ping every 30s, evict dead sockets
const heartbeat = setInterval(() => {
  wss.clients.forEach(ws => {
    if (!ws.isAlive) { ws.terminate(); return; }
    ws.isAlive = false;
    ws.ping();
  });
}, 30_000);
wss.on('close', () => clearInterval(heartbeat));

// ─── Offline Queue ───────────────────────────────────────────────────────────
const OFFLINE_QUEUE_TTL = 60 * 60 * 24; // 24 hours (seconds)

async function enqueueOffline(userId, notification) {
  const key      = `offline:${userId}`;
  const pipeline = redisCmd.pipeline();
  pipeline.lpush(key, JSON.stringify(notification));
  pipeline.ltrim(key, 0, 99);                  // cap at 100 messages
  pipeline.expire(key, OFFLINE_QUEUE_TTL);
  await pipeline.exec();
}

async function deliverOfflineQueue(userId, ws) {
  const key   = `offline:${userId}`;
  const items = await redisCmd.lrange(key, 0, -1);
  if (!items.length) return;
  await redisCmd.del(key);
  for (const item of items.reverse()) {         // oldest first
    if (ws.readyState === WebSocket.OPEN) ws.send(item);
  }
  logger.info({ userId, count: items.length }, 'Offline queue delivered');
}

// ─── Redis Pub/Sub Consumer ──────────────────────────────────────────────────
// FIX 3: Handle broadcast channel separately — don't treat it as a userId
redisSub.on('pmessage', async (pattern, channel, message) => {
  try {
    // notify:broadcast → send to all connected users on this node
    if (channel === 'notify:broadcast') {
      const notification = JSON.parse(message);
      const delivered    = broadcastToAll(notification);
      logger.info({ delivered }, 'Broadcast delivered');
      await redisCmd.hincrby('metrics:delivery', 'broadcast', 1);
      return;
    }

    // notify:<userId> → send to that specific user
    const userId      = channel.split(':').slice(1).join(':'); // supports userIds with colons
    const notification = JSON.parse(message);
    const delivered   = sendToUser(userId, notification);

    if (delivered === 0) {
      await enqueueOffline(userId, notification);
    }

    await redisCmd.hincrby('metrics:delivery', 'total', 1);
    await redisCmd.hincrby('metrics:delivery', delivered > 0 ? 'online' : 'queued', 1);
  } catch (err) {
    logger.error({ err: err.message }, 'pmessage handler error');
  }
});

// ─── REST API ────────────────────────────────────────────────────────────────

/**
 * POST /notify
 * Body: { userIds: string[], type: string, title: string, body?: string, data?: object, priority?: 'high'|'normal' }
 */
app.post('/notify', async (req, res) => {
  const { userIds, type, title, body = '', data = {}, priority = 'normal' } = req.body || {};

  if (!Array.isArray(userIds) || !userIds.length || !type || !title) {
    return res.status(400).json({ error: 'userIds (array), type, and title are required' });
  }

  const notification = {
    id: randomUUID(),
    type,
    title,
    body,
    data,
    priority,
    timestamp: Date.now(),
  };

  const pipeline = redisPub.pipeline();
  for (const userId of userIds) {
    pipeline.publish(`notify:${userId}`, JSON.stringify(notification));
  }
  await pipeline.exec();

  logger.info({ notificationId: notification.id, userCount: userIds.length, priority }, 'Notification published');
  res.json({ notificationId: notification.id, queued: userIds.length });
});

/**
 * POST /notify/broadcast
 * Body: { type: string, title: string, body?: string, data?: object }
 */
app.post('/notify/broadcast', async (req, res) => {
  const { type, title, body = '', data = {} } = req.body || {};
  if (!type || !title) return res.status(400).json({ error: 'type and title are required' });

  const notification = {
    id: randomUUID(),
    type,
    title,
    body,
    data,
    broadcast: true,
    timestamp: Date.now(),
  };

  await redisPub.publish('notify:broadcast', JSON.stringify(notification));
  logger.info({ notificationId: notification.id }, 'Broadcast published');
  res.json({ notificationId: notification.id, broadcast: true });
});

/** GET /health */
app.get('/health', async (req, res) => {
  const redisOk = await redisCmd.ping().then(() => true).catch(() => false);
  res.json({
    status:      redisOk ? 'ok' : 'degraded',
    connections: connections.size,
    uptime:      Math.floor(process.uptime()),
    timestamp:   Date.now(),
    version:     '1.0.0',
  });
});

/** GET /metrics */
app.get('/metrics', async (req, res) => {
  const delivery = await redisCmd.hgetall('metrics:delivery').catch(() => ({})) || {};
  res.json({
    delivery,
    wsConnections: wss.clients.size,
    uniqueUsers:   connections.size,
  });
});

// ─── Graceful Shutdown ───────────────────────────────────────────────────────
function shutdown(signal) {
  logger.info({ signal }, 'Shutting down gracefully…');
  clearInterval(heartbeat);
  wss.close(() => {
    httpServer.close(async () => {
      await Promise.allSettled([redisPub.quit(), redisSub.quit(), redisCmd.quit()]);
      logger.info('Shutdown complete');
      process.exit(0);
    });
  });
  setTimeout(() => process.exit(1), 10_000); // force exit after 10s
}
process.on('SIGTERM', () => shutdown('SIGTERM'));
process.on('SIGINT',  () => shutdown('SIGINT'));

// ─── Startup ─────────────────────────────────────────────────────────────────
async function start() {
  // Connect all Redis clients
  await Promise.all([redisPub.connect(), redisSub.connect(), redisCmd.connect()]);

  // FIX 4: psubscribe patterns separately — single call with both patterns
  await redisSub.psubscribe('notify:*', 'notify:broadcast');
  logger.info('Redis connected; subscribed to notify:* and notify:broadcast');

  const PORT = parseInt(process.env.PORT || '4000', 10);
  httpServer.listen(PORT, () =>
    logger.info({ port: PORT }, `TruNotify server listening on :${PORT}`)
  );
}

// FIX 5: Only auto-start when run directly — not when require()'d in tests
if (require.main === module) {
  start().catch(err => {
    logger.fatal({ err: err.message }, 'Startup failed');
    process.exit(1);
  });
}

module.exports = { app, httpServer, connections, sendToUser, broadcastToAll, start };
