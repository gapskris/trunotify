'use strict';
const assert = require('assert');
const { randomUUID } = require('crypto');

class RedisMock {
  constructor() { this._store = {}; this._published = []; }
  async set(key, val, ...args) {
    const nxIdx = args.indexOf('NX');
    if (nxIdx !== -1 && this._store[key] !== undefined) return null;
    this._store[key] = String(val); return 'OK';
  }
  async incr(key) { this._store[key] = String((parseInt(this._store[key]||'0')+1)); return parseInt(this._store[key]); }
  async incrby(key, n) { this._store[key] = String((parseInt(this._store[key]||'0')+n)); return parseInt(this._store[key]); }
  async expire() { return 1; }
  async pexpire() { return 1; }
  async del(key) { delete this._store[key]; return 1; }
  async lpush(key, val) { if (!Array.isArray(this._store[key])) this._store[key]=[]; this._store[key].unshift(val); return this._store[key].length; }
  async lrange(key, start, end) { const a=this._store[key]; if (!Array.isArray(a)) return []; return end===-1?a.slice(start):a.slice(start,end+1); }
  async ltrim() { return 'OK'; }
  async publish(ch, msg) { this._published.push({channel:ch,message:msg}); return 1; }
  async ping() { return 'PONG'; }
  pipeline() {
    const ops=[]; const self=this;
    const pipe = {
      set:(k,v,...a)=>{ops.push(['set',k,v,...a]);return pipe;},
      publish:(ch,msg)=>{ops.push(['publish',ch,msg]);return pipe;},
      incr:(k)=>{ops.push(['incr',k]);return pipe;},
      incrby:(k,n)=>{ops.push(['incrby',k,n]);return pipe;},
      lpush:(k,v)=>{ops.push(['lpush',k,v]);return pipe;},
      ltrim:(...a)=>{ops.push(['ltrim',...a]);return pipe;},
      expire:(...a)=>{ops.push(['expire',...a]);return pipe;},
      pexpire:(...a)=>{ops.push(['pexpire',...a]);return pipe;},
      exec:async()=>{const r=[];for(const[cmd,...args]of ops){try{r.push([null,await self[cmd](...args)]);}catch(e){r.push([e,null]);}}return r;},
    };
    return pipe;
  }
}

class DeduplicationFilter {
  constructor(redis,ttlMs=300000){this.redis=redis;this.ttlMs=ttlMs;}
  async isNew(id){const r=await this.redis.set(`dedup:${id}`,'1','PX',this.ttlMs,'NX');return r==='OK';}
  async filterNew(ids){if(!ids.length)return[];const p=this.redis.pipeline();for(const id of ids)p.set(`dedup:${id}`,'1','PX',this.ttlMs,'NX');const res=await p.exec();return ids.filter((_,i)=>res[i][1]==='OK');}
}

class RateLimiter {
  constructor(redis,opts={}){this.redis=redis;this.windowMs=opts.windowMs||60000;this.maxPerUser=opts.maxPerUser||100;this.maxGlobal=opts.maxGlobal||1000000;}
  async checkUser(userId){
    const k=`rl:user:${userId}:${Math.floor(Date.now()/this.windowMs)}`;
    const p=this.redis.pipeline();p.incr(k);p.pexpire(k,this.windowMs*2);const res=await p.exec();
    const count=res[0][1];return{allowed:count<=this.maxPerUser,count,remaining:Math.max(0,this.maxPerUser-count),resetAt:(Math.floor(Date.now()/this.windowMs)+1)*this.windowMs};
  }
  async checkGlobal(n=1){const k=`rl:global:${Math.floor(Date.now()/this.windowMs)}`;const cur=await this.redis.incrby(k,n);await this.redis.pexpire(k,this.windowMs*2);return{allowed:cur<=this.maxGlobal,current:cur,max:this.maxGlobal};}
}

class NotificationProducer {
  constructor(redis,opts={}){this.redis=redis;this.batchSize=opts.batchSize||500;this.flushIntervalMs=opts.flushIntervalMs||50;this._queue=[];this._stats={published:0,failed:0,batches:0};this._timer=this.flushIntervalMs<1e8?setInterval(()=>this._flush(),this.flushIntervalMs):null;}
  send(userId,n){const id=randomUUID();this._queue.push({id,channel:`notify:${userId}`,message:JSON.stringify({id,...n,timestamp:Date.now()})});if(this._queue.length>=this.batchSize)this._flush();return id;}
  fanOut(users,n){const id=randomUUID();const msg=JSON.stringify({id,...n,timestamp:Date.now()});for(const u of users)this._queue.push({id,channel:`notify:${u}`,message:msg});if(this._queue.length>=this.batchSize)this._flush();return id;}
  broadcast(n){const id=randomUUID();this._queue.push({id,channel:'notify:broadcast',message:JSON.stringify({id,...n,broadcast:true,timestamp:Date.now()})});return id;}
  async flush(){await this._flush();}
  async close(){if(this._timer)clearInterval(this._timer);await this._flush();}
  stats(){return{...this._stats,queued:this._queue.length};}
  async _flush(){if(!this._queue.length)return;const batch=this._queue.splice(0,this.batchSize);try{const p=this.redis.pipeline();for(const i of batch)p.publish(i.channel,i.message);await p.exec();this._stats.published+=batch.length;this._stats.batches++;}catch(e){this._stats.failed+=batch.length;}}
}

class OfflineQueue {
  constructor(redis,ttlSec=86400){this.redis=redis;this.ttlSec=ttlSec;}
  async enqueue(userId,n){const k=`offline:${userId}`;const p=this.redis.pipeline();p.lpush(k,JSON.stringify(n));p.ltrim(k,0,99);p.expire(k,this.ttlSec);await p.exec();}
  async dequeue(userId){const k=`offline:${userId}`;const items=await this.redis.lrange(k,0,-1);if(items.length)await this.redis.del(k);return items.map(i=>JSON.parse(i)).reverse();}
}

let passed=0,failed=0;
async function test(name,fn){try{await fn();console.log(`  ✅  ${name}`);passed++;}catch(e){console.log(`  ❌  ${name}\n      → ${e.message}`);failed++;}}

(async()=>{
  console.log('═══════════════════════════════════════════════════');
  console.log('   TruNotify — Full Test Suite');
  console.log('═══════════════════════════════════════════════════');

  console.log('\n📦  DeduplicationFilter');
  await test('first occurrence is new',async()=>{const d=new DeduplicationFilter(new RedisMock());assert.strictEqual(await d.isNew('x1'),true);});
  await test('duplicate returns false',async()=>{const d=new DeduplicationFilter(new RedisMock());await d.isNew('x2');assert.strictEqual(await d.isNew('x2'),false);});
  await test('different IDs are independent',async()=>{const d=new DeduplicationFilter(new RedisMock());assert.strictEqual(await d.isNew('a'),true);assert.strictEqual(await d.isNew('b'),true);});
  await test('filterNew removes duplicates',async()=>{const d=new DeduplicationFilter(new RedisMock());await d.isNew('old');const r=await d.filterNew(['old','new1','new2']);assert.deepStrictEqual(r,['new1','new2']);});
  await test('filterNew on empty array returns []',async()=>{const d=new DeduplicationFilter(new RedisMock());assert.deepStrictEqual(await d.filterNew([]),[]);});

  console.log('\n🚦  RateLimiter');
  await test('first request is allowed',async()=>{const r=new RateLimiter(new RedisMock(),{maxPerUser:10});const res=await r.checkUser('u');assert.strictEqual(res.allowed,true);assert.strictEqual(res.count,1);assert.strictEqual(res.remaining,9);});
  await test('blocks at limit',async()=>{const redis=new RedisMock();const r=new RateLimiter(redis,{maxPerUser:2});await r.checkUser('u');await r.checkUser('u');const res=await r.checkUser('u');assert.strictEqual(res.allowed,false);assert.strictEqual(res.remaining,0);});
  await test('users are isolated',async()=>{const redis=new RedisMock();const r=new RateLimiter(redis,{maxPerUser:1});await r.checkUser('alice');const a=await r.checkUser('alice');const b=await r.checkUser('bob');assert.strictEqual(a.allowed,false);assert.strictEqual(b.allowed,true);});
  await test('global limit tracks count',async()=>{const r=new RateLimiter(new RedisMock(),{maxGlobal:1000});const res=await r.checkGlobal(500);assert.strictEqual(res.allowed,true);assert.strictEqual(res.current,500);});
  await test('global limit blocks overage',async()=>{const redis=new RedisMock();const r=new RateLimiter(redis,{maxGlobal:100});await r.checkGlobal(100);const res=await r.checkGlobal(1);assert.strictEqual(res.allowed,false);});
  await test('resetAt is in the future',async()=>{const r=new RateLimiter(new RedisMock(),{windowMs:60000});const res=await r.checkUser('u');assert.ok(res.resetAt>Date.now());});

  console.log('\n📡  NotificationProducer');
  await test('send() returns UUID',async()=>{const p=new NotificationProducer(new RedisMock(),{flushIntervalMs:1e9});const id=p.send('u',{type:'x',title:'T'});assert.ok(typeof id==='string'&&id.length===36);await p.close();});
  await test('messages queue before flush',async()=>{const redis=new RedisMock();const p=new NotificationProducer(redis,{flushIntervalMs:1e9});p.send('u1',{type:'a',title:'A'});p.send('u2',{type:'b',title:'B'});assert.strictEqual(p._queue.length,2);assert.strictEqual(redis._published.length,0);await p.close();});
  await test('flush() publishes to correct channels',async()=>{const redis=new RedisMock();const p=new NotificationProducer(redis,{flushIntervalMs:1e9});p.send('alice',{type:'x',title:'A'});p.send('bob',{type:'x',title:'B'});await p.flush();const ch=redis._published.map(x=>x.channel);assert.ok(ch.includes('notify:alice'));assert.ok(ch.includes('notify:bob'));await p.close();});
  await test('queue is empty after flush',async()=>{const redis=new RedisMock();const p=new NotificationProducer(redis,{flushIntervalMs:1e9});p.send('u',{type:'x',title:'T'});await p.flush();assert.strictEqual(p._queue.length,0);await p.close();});
  await test('fanOut delivers to all users',async()=>{const redis=new RedisMock();const p=new NotificationProducer(redis,{flushIntervalMs:1e9});p.fanOut(['u1','u2','u3'],{type:'x',title:'T'});await p.flush();assert.strictEqual(redis._published.length,3);await p.close();});
  await test('fanOut all messages share notification ID',async()=>{const redis=new RedisMock();const p=new NotificationProducer(redis,{flushIntervalMs:1e9});const id=p.fanOut(['u1','u2'],{type:'x',title:'T'});await p.flush();const ids=redis._published.map(x=>JSON.parse(x.message).id);assert.ok(ids.every(i=>i===id));await p.close();});
  await test('broadcast uses broadcast channel',async()=>{const redis=new RedisMock();const p=new NotificationProducer(redis,{flushIntervalMs:1e9});p.broadcast({type:'sys',title:'Down'});await p.flush();assert.ok(redis._published.some(x=>x.channel==='notify:broadcast'));await p.close();});
  await test('stats tracks published + batches',async()=>{const redis=new RedisMock();const p=new NotificationProducer(redis,{flushIntervalMs:1e9});p.send('u1',{type:'x',title:'A'});p.send('u2',{type:'x',title:'B'});await p.flush();const s=p.stats();assert.strictEqual(s.published,2);assert.strictEqual(s.batches,1);await p.close();});
  await test('auto-flush at batchSize',async()=>{const redis=new RedisMock();const p=new NotificationProducer(redis,{batchSize:3,flushIntervalMs:1e9});p.send('u1',{type:'x',title:'1'});p.send('u2',{type:'x',title:'2'});p.send('u3',{type:'x',title:'3'});await new Promise(r=>setTimeout(r,20));assert.strictEqual(redis._published.length,3);await p.close();});
  await test('empty flush is no-op',async()=>{const redis=new RedisMock();const p=new NotificationProducer(redis,{flushIntervalMs:1e9});await p.flush();assert.strictEqual(redis._published.length,0);await p.close();});

  console.log('\n📋  Payload Validation');
  await test('payload has required fields',async()=>{const redis=new RedisMock();const p=new NotificationProducer(redis,{flushIntervalMs:1e9});p.send('u',{type:'order',title:'Shipped!',body:'Track it.',data:{orderId:'abc'}});await p.flush();const msg=JSON.parse(redis._published[0].message);assert.ok(msg.id);assert.strictEqual(msg.type,'order');assert.strictEqual(msg.title,'Shipped!');assert.strictEqual(msg.body,'Track it.');assert.deepStrictEqual(msg.data,{orderId:'abc'});assert.ok(typeof msg.timestamp==='number');await p.close();});
  await test('channel matches userId pattern',async()=>{const redis=new RedisMock();const p=new NotificationProducer(redis,{flushIntervalMs:1e9});p.send('user-42',{type:'x',title:'T'});await p.flush();assert.strictEqual(redis._published[0].channel,'notify:user-42');await p.close();});
  await test('broadcast payload has broadcast flag',async()=>{const redis=new RedisMock();const p=new NotificationProducer(redis,{flushIntervalMs:1e9});p.broadcast({type:'sys',title:'M'});await p.flush();const msg=JSON.parse(redis._published[0].message);assert.strictEqual(msg.broadcast,true);await p.close();});

  console.log('\n📥  OfflineQueue');
  await test('enqueue and dequeue works',async()=>{const q=new OfflineQueue(new RedisMock());await q.enqueue('u',{id:'1',title:'Hi'});const items=await q.dequeue('u');assert.strictEqual(items.length,1);assert.strictEqual(items[0].title,'Hi');});
  await test('dequeue clears queue',async()=>{const q=new OfflineQueue(new RedisMock());await q.enqueue('u',{id:'1',title:'Msg'});await q.dequeue('u');const s=await q.dequeue('u');assert.strictEqual(s.length,0);});
  await test('empty user returns []',async()=>{const q=new OfflineQueue(new RedisMock());assert.deepStrictEqual(await q.dequeue('ghost'),[]);});
  await test('dequeue is oldest-first',async()=>{const q=new OfflineQueue(new RedisMock());await q.enqueue('u',{id:'1',title:'First'});await q.enqueue('u',{id:'2',title:'Second'});const items=await q.dequeue('u');assert.strictEqual(items[0].title,'First');assert.strictEqual(items[1].title,'Second');});
  await test('multiple users independent',async()=>{const q=new OfflineQueue(new RedisMock());await q.enqueue('alice',{id:'a',title:'A'});await q.enqueue('bob',{id:'b',title:'B'});const a=await q.dequeue('alice');const b=await q.dequeue('bob');assert.strictEqual(a[0].title,'A');assert.strictEqual(b[0].title,'B');});

  console.log('\n⚡  Throughput Simulation');
  await test('10k messages flush in <1s',async()=>{const redis=new RedisMock();const p=new NotificationProducer(redis,{batchSize:10000,flushIntervalMs:1e9});for(let i=0;i<10000;i++)p._queue.push({id:`id-${i}`,channel:`notify:u${i}`,message:`{"id":"id-${i}"}`});const t0=Date.now();await p.flush();const elapsed=Date.now()-t0;assert.strictEqual(redis._published.length,10000);assert.ok(elapsed<1000,`Took ${elapsed}ms`);await p.close();});
  await test('fanOut 1000 users enqueues all',async()=>{const redis=new RedisMock();const p=new NotificationProducer(redis,{batchSize:2000,flushIntervalMs:1e9});const users=Array.from({length:1000},(_,i)=>`u${i}`);p.fanOut(users,{type:'x',title:'T'});await p.flush();assert.strictEqual(redis._published.length,1000);await p.close();});
  await test('dedup 500 IDs efficient',async()=>{const d=new DeduplicationFilter(new RedisMock());const ids=Array.from({length:500},(_,i)=>`n${i}`);const t0=Date.now();const r=await d.filterNew(ids);const elapsed=Date.now()-t0;assert.strictEqual(r.length,500);assert.ok(elapsed<500,`Took ${elapsed}ms`);});
  await test('100 rate limit checks efficient',async()=>{const rl=new RateLimiter(new RedisMock(),{maxPerUser:200});const t0=Date.now();for(let i=0;i<100;i++)await rl.checkUser(`u${i}`);const elapsed=Date.now()-t0;assert.ok(elapsed<500,`Took ${elapsed}ms`);});

  console.log('\n═══════════════════════════════════════════════════');
  if(failed===0){console.log(`  🎉  All ${passed} tests passed!`);}
  else{console.log(`  Results: ${passed} passed, ${failed} FAILED`);}
  console.log('═══════════════════════════════════════════════════\n');
  process.exit(failed>0?1:0);
})();
