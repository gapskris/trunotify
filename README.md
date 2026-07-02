# TruNotify — Real-Time Notification System

Delivers millions of notifications per minute with sub-5ms latency.
Built on Node.js, Redis Pub/Sub, and WebSockets.

## Quick Start

### Prerequisites
- Node.js ≥ 18
- Redis 7+ (local or cloud)

### 1. Install
```bash
npm install
```

### 2. Start Redis (Docker)
```bash
docker run -d -p 6379:6379 redis:7-alpine
```

### 3. Start the server
```bash
# Development (auto-restart on file change)
npm run dev

# Production
npm start

# With custom config
REDIS_HOST=redis.myhost.com PORT=8080 LOG_LEVEL=warn node src/server.js
```

### 4. Run tests
```bash
npm test
# → 33/33 tests pass (no Redis required for tests)
```

---

## Docker Compose (recommended for local dev)

```bash
docker-compose up
# Starts: Redis + 2 notify nodes + Nginx load balancer
```

Endpoints available at http://localhost (via Nginx):
- `WS  /ws?userId=<id>` — WebSocket client connection
- `POST /notify`         — Send to specific users
- `POST /notify/broadcast` — Send to all connected users
- `GET  /health`         — Health check
- `GET  /metrics`        — Delivery counters

---

## API Reference

### Connect a client (WebSocket)
```javascript
const ws = new WebSocket('ws://localhost:4000/ws?userId=user-123');
ws.onmessage = ({ data }) => console.log(JSON.parse(data));
```

### Send a notification (REST)
```bash
curl -X POST http://localhost:4000/notify \
  -H "Content-Type: application/json" \
  -d '{"userIds":["user-123","user-456"],"type":"order","title":"Order shipped!"}'
```

Response: `{ "notificationId": "uuid", "queued": 2 }`

### Broadcast to all users
```bash
curl -X POST http://localhost:4000/notify/broadcast \
  -H "Content-Type: application/json" \
  -d '{"type":"system","title":"Scheduled maintenance in 10 minutes"}'
```

### Use the Producer SDK (server-side)
```javascript
const { NotificationProducer } = require('./src/producer');

const producer = new NotificationProducer({ host: 'localhost', port: 6379 });
await producer.connect();

// Single user
producer.send('user-123', { type: 'alert', title: 'New message', body: 'You have 3 unread messages' });

// Fan-out to thousands of users
producer.fanOut(userIds, { type: 'promo', title: 'Flash sale — 2 hours only!' });

// System broadcast
producer.broadcast({ type: 'system', title: 'Scheduled maintenance tonight' });

console.log(producer.stats()); // { published: 3, failed: 0, batches: 1, queued: 0 }
await producer.close();
```

### Use Rate Limiter + Dedup (server-side)
```javascript
const Redis = require('ioredis');
const { RateLimiter, DeduplicationFilter } = require('./src/ratelimit');

const redis  = new Redis({ host: 'localhost', port: 6379 });
const rl     = new RateLimiter(redis, { maxPerUser: 100, windowMs: 60_000 });
const dedup  = new DeduplicationFilter(redis, 300_000);

// Rate check
const { allowed, remaining } = await rl.checkUser('user-123');
if (!allowed) throw new Error('Rate limit exceeded');

// Dedup check
const isNew = await dedup.isNew(notificationId);
if (!isNew) return; // already delivered, skip
```

---

## Notification Payload Schema

```json
{
  "id":        "uuid-v4",
  "type":      "order | alert | promo | system | ...",
  "title":     "string (required)",
  "body":      "string (optional)",
  "data":      { "any": "json" },
  "priority":  "high | normal",
  "broadcast": true,
  "timestamp": 1700000000000
}
```

---

## Architecture

```
Client (WebSocket)
     ↓
Nginx (load balancer)
     ↓
WS Node 1..N  ←── psubscribe notify:*
     ↑                    ↑
POST /notify ──── PUBLISH notify:userId
                  (Redis Pub/Sub)
                      ↓
                 Redis Cluster
                 (offline queue, rate limits, dedup)
```

### Horizontal Scaling
- Add WS nodes freely — they all subscribe to the same Redis channel
- Each node delivers only to clients connected to it
- Offline queue ensures delivery even when user is temporarily disconnected
- No sticky sessions needed

---

## File Structure

```
trunotify/
├── src/
│   ├── server.js      # HTTP + WebSocket server, Redis pub/sub consumer
│   ├── producer.js    # NotificationProducer SDK (batched, retrying)
│   └── ratelimit.js   # RateLimiter, DeduplicationFilter, Express middleware
├── tests/
│   └── notify.test.js # 33 tests, zero external dependencies
├── docker-compose.yml # Redis + 2 nodes + Nginx
├── Dockerfile
├── nginx.conf
├── .env.example
└── package.json
```

---

## Environment Variables

| Variable     | Default     | Description                   |
|-------------|-------------|-------------------------------|
| `REDIS_HOST` | `127.0.0.1` | Redis hostname                |
| `REDIS_PORT` | `6379`      | Redis port                    |
| `PORT`       | `4000`      | HTTP/WS server port           |
| `LOG_LEVEL`  | `info`      | Log verbosity: debug/info/warn/error |
