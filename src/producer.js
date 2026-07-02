/**
 * TruNotify - NotificationProducer SDK
 * High-throughput producer: batching, retry, fan-out, broadcast.
 * Used by any backend service to publish notifications.
 *
 * Usage:
 *   const { NotificationProducer } = require('./src/producer');
 *   const producer = new NotificationProducer({ host: 'localhost', port: 6379 });
 *   producer.send('user-123', { type: 'order', title: 'Shipped!' });
 *   await producer.flush();     // optional: force flush now
 *   await producer.close();     // graceful shutdown
 */

'use strict';

const Redis = require('ioredis');
const { randomUUID } = require('crypto');  // built-in — no uuid package needed

const DEFAULTS = {
  batchSize:      500,   // max messages per pipeline flush
  flushIntervalMs: 50,   // auto-flush every 50ms
  maxRetries:       3,   // retry attempts on Redis error
  retryDelayMs:   200,   // base delay between retries (doubles each attempt)
};

class NotificationProducer {
  /**
   * @param {object} redisConfig  ioredis constructor options (host, port, password, tls, etc.)
   * @param {object} options      batchSize, flushIntervalMs, maxRetries, retryDelayMs
   */
  constructor(redisConfig = {}, options = {}) {
    this.options = { ...DEFAULTS, ...options };

    this.redis = new Redis({
      host:        '127.0.0.1',
      port:        6379,
      lazyConnect: true,              // don't connect until .connect() is called
      maxRetriesPerRequest: 3,
      enableReadyCheck: false,
      ...redisConfig,
    });

    // FIX: Attach error handler to prevent "Unhandled error event" crashes
    this.redis.on('error', (err) => {
      console.error('[NotificationProducer] Redis error:', err.message);
    });

    this._queue  = [];
    this._stats  = { published: 0, failed: 0, batches: 0 };
    this._closed = false;

    // Auto-flush timer — unref so it won't prevent process exit
    this._flushTimer = setInterval(
      () => { if (!this._closed) this._flush(); },
      this.options.flushIntervalMs
    );
    this._flushTimer.unref();
  }

  /**
   * Queue a notification for a single user.
   * @param {string} userId
   * @param {{ type: string, title: string, body?: string, data?: object, priority?: string }} notification
   * @returns {string} notificationId (UUID)
   */
  send(userId, notification) {
    const id = randomUUID();
    this._enqueue({
      id,
      channel: `notify:${userId}`,
      message: JSON.stringify({ id, ...notification, timestamp: Date.now() }),
    });
    return id;
  }

  /**
   * Fan-out: send the SAME notification to multiple users in one batch.
   * All recipients share the same notificationId.
   * @param {string[]} userIds
   * @param {{ type: string, title: string, body?: string, data?: object }} notification
   * @returns {string} notificationId shared across all recipients
   */
  fanOut(userIds, notification) {
    const id      = randomUUID();
    const message = JSON.stringify({ id, ...notification, timestamp: Date.now() });
    for (const userId of userIds) {
      this._enqueue({ id, channel: `notify:${userId}`, message });
    }
    return id;
  }

  /**
   * Broadcast a notification to ALL connected users (system-wide).
   * @param {{ type: string, title: string, body?: string, data?: object }} notification
   * @returns {string} notificationId
   */
  broadcast(notification) {
    const id = randomUUID();
    this._enqueue({
      id,
      channel: 'notify:broadcast',
      message: JSON.stringify({ id, ...notification, broadcast: true, timestamp: Date.now() }),
    });
    return id;
  }

  /**
   * Force an immediate flush of all queued notifications.
   * Useful before process shutdown or when zero-latency is needed.
   */
  async flush() {
    await this._flush();
  }

  /**
   * Connect to Redis explicitly (optional — auto-connects on first flush).
   */
  async connect() {
    await this.redis.connect();
  }

  /**
   * Graceful shutdown: flush all pending, stop timer, disconnect Redis.
   */
  async close() {
    this._closed = true;
    clearInterval(this._flushTimer);
    await this._flush();
    await this.redis.quit().catch(() => {}); // ignore if already disconnected
  }

  /**
   * Returns current statistics.
   * @returns {{ published: number, failed: number, batches: number, queued: number }}
   */
  stats() {
    return { ...this._stats, queued: this._queue.length };
  }

  // ── Private helpers ────────────────────────────────────────────────────────

  _enqueue(item) {
    this._queue.push(item);
    // Auto-flush synchronously when batch fills up
    if (this._queue.length >= this.options.batchSize) {
      this._flush();  // fire-and-forget; errors handled inside _flush
    }
  }

  async _flush() {
    if (this._queue.length === 0) return;

    const batch = this._queue.splice(0, this.options.batchSize);

    for (let attempt = 1; attempt <= this.options.maxRetries; attempt++) {
      try {
        const pipeline = this.redis.pipeline();
        for (const item of batch) {
          pipeline.publish(item.channel, item.message);
        }
        await pipeline.exec();
        this._stats.published += batch.length;
        this._stats.batches++;
        return;  // success
      } catch (err) {
        if (attempt === this.options.maxRetries) {
          this._stats.failed += batch.length;
          console.error(
            `[NotificationProducer] Flush failed after ${attempt} attempts:`,
            err.message
          );
        } else {
          await sleep(this.options.retryDelayMs * attempt);  // exponential backoff
        }
      }
    }
  }
}

function sleep(ms) {
  return new Promise(resolve => setTimeout(resolve, ms));
}

module.exports = { NotificationProducer };
