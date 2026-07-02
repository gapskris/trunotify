/**
 * TruNotify - Rate Limiter & Deduplication
 * Protects against notification storms and duplicate sends.
 *
 * RateLimiter:         sliding window per-user and global counters via Redis
 * DeduplicationFilter: exactly-once delivery via Redis SET NX
 * rateLimitMiddleware: Express middleware for API-level rate limiting
 */

'use strict';

class RateLimiter {
  /**
   * @param {import('ioredis').Redis} redis  Shared Redis client (passed in, not created here)
   * @param {object} options
   *   - windowMs:    sliding window size in ms (default 60 000 = 1 minute)
   *   - maxPerUser:  max notifications per user per window (default 100)
   *   - maxGlobal:   max total notifications per window (default 1 000 000)
   */
  constructor(redis, options = {}) {
    this.redis      = redis;
    this.windowMs   = options.windowMs   || 60_000;
    this.maxPerUser = options.maxPerUser || 100;
    this.maxGlobal  = options.maxGlobal  || 1_000_000;
  }

  /**
   * Atomically check and increment the per-user rate limit.
   * @param {string} userId
   * @returns {{ allowed: boolean, count: number, remaining: number, resetAt: number }}
   */
  async checkUser(userId) {
    const now       = Date.now();
    const bucket    = Math.floor(now / this.windowMs);
    const windowKey = `rl:user:${userId}:${bucket}`;

    const pipeline = this.redis.pipeline();
    pipeline.incr(windowKey);
    pipeline.pexpire(windowKey, this.windowMs * 2);  // TTL = 2 windows for clean expiry
    const results = await pipeline.exec();

    const count     = results[0][1];
    const allowed   = count <= this.maxPerUser;
    const remaining = Math.max(0, this.maxPerUser - count);
    const resetAt   = (bucket + 1) * this.windowMs;

    return { allowed, count, remaining, resetAt };
  }

  /**
   * Atomically check and increment the global throughput counter.
   * Call before large fan-outs to ensure system-wide limits are respected.
   * @param {number} [count=1]  Number of notifications being sent
   * @returns {{ allowed: boolean, current: number, max: number }}
   */
  async checkGlobal(count = 1) {
    const now       = Date.now();
    const windowKey = `rl:global:${Math.floor(now / this.windowMs)}`;

    const current = await this.redis.incrby(windowKey, count);
    await this.redis.pexpire(windowKey, this.windowMs * 2);

    return { allowed: current <= this.maxGlobal, current, max: this.maxGlobal };
  }
}

class DeduplicationFilter {
  /**
   * @param {import('ioredis').Redis} redis  Shared Redis client
   * @param {number} ttlMs  How long to remember a notification ID (default 5 minutes)
   */
  constructor(redis, ttlMs = 300_000) {
    this.redis = redis;
    this.ttlMs = ttlMs;
  }

  /**
   * Returns true if this notification ID has NOT been seen before.
   * Atomically marks it as seen — safe for concurrent callers.
   * @param {string} notificationId
   * @returns {Promise<boolean>}  true = new (deliver it), false = duplicate (skip it)
   */
  async isNew(notificationId) {
    const key    = `dedup:${notificationId}`;
    const result = await this.redis.set(key, '1', 'PX', this.ttlMs, 'NX');
    return result === 'OK';
  }

  /**
   * Batch version: returns only the IDs that are NEW (not seen before).
   * Uses a single pipeline for efficiency.
   * @param {string[]} notificationIds
   * @returns {Promise<string[]>}  subset of IDs that are new
   */
  async filterNew(notificationIds) {
    if (!notificationIds.length) return [];

    const pipeline = this.redis.pipeline();
    for (const id of notificationIds) {
      pipeline.set(`dedup:${id}`, '1', 'PX', this.ttlMs, 'NX');
    }
    const results = await pipeline.exec();
    return notificationIds.filter((_, i) => results[i][1] === 'OK');
  }
}

/**
 * Express middleware: rate-limits incoming API requests by client IP.
 * Adds X-RateLimit-* headers and returns 429 when limit is exceeded.
 *
 * @param {import('ioredis').Redis} redis
 * @param {number} [maxReqPerMinute=1000]
 */
function rateLimitMiddleware(redis, maxReqPerMinute = 1000) {
  return async (req, res, next) => {
    try {
      const ip        = req.ip || req.socket?.remoteAddress || 'unknown';
      const bucket    = Math.floor(Date.now() / 60_000);
      const windowKey = `rl:api:${ip}:${bucket}`;

      const count = await redis.incr(windowKey);
      await redis.expire(windowKey, 120);  // 2-minute TTL

      res.set('X-RateLimit-Limit',     String(maxReqPerMinute));
      res.set('X-RateLimit-Remaining', String(Math.max(0, maxReqPerMinute - count)));
      res.set('X-RateLimit-Reset',     String((bucket + 1) * 60_000));

      if (count > maxReqPerMinute) {
        return res.status(429).json({
          error:      'Rate limit exceeded',
          retryAfter: 60,
        });
      }
      next();
    } catch (err) {
      // If Redis is down, fail open — don't block traffic
      console.error('[rateLimitMiddleware] Redis error:', err.message);
      next();
    }
  };
}

module.exports = { RateLimiter, DeduplicationFilter, rateLimitMiddleware };
