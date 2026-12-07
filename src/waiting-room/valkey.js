'use strict';

function positive(name, fallback) {
  const n = Number(process.env[name] ?? fallback);
  if (!Number.isSafeInteger(n) || n < 1) throw Error('Invalid ' + name);
  return n;
}

function createClient(settings = {}) {
  const Redis = require('ioredis');
  const host = settings.host || process.env.REDIS_HOST || '127.0.0.1';
  const port = settings.port || positive('REDIS_PORT', 6379);
  const options = {
    tls: process.env.REDIS_TLS === 'true' ? {} : undefined,
    maxRetriesPerRequest: 1, commandTimeout: 3000, connectTimeout: 3000,
  };
  if (settings.cluster ?? (process.env.REDIS_CLUSTER === 'true')) {
    return new Redis.Cluster([{ host, port }], {
      redisOptions: options, dnsLookup: (address, cb) => cb(null, address),
      slotsRefreshTimeout: 3000,
    });
  }
  return new Redis(port, host, options);
}

// All state transitions use the primary's clock and one Cluster hash slot.
const transition = `
local queue, heartbeats, reserved, active, sequence, capacity, channel = unpack(KEYS)
local op, token = ARGV[1], ARGV[2]
local reserveMs, activeMs, queueMs = tonumber(ARGV[3]), tonumber(ARGV[4]), tonumber(ARGV[5])
local clock = redis.call('TIME')
local now = clock[1] * 1000 + math.floor(clock[2] / 1000)
local function trim(key)
  redis.call('ZREMRANGEBYSCORE', key, '-inf', now)
end
trim(active)
trim(reserved)
for _, expired in ipairs(redis.call('ZRANGEBYSCORE', heartbeats, '-inf', now, 'LIMIT', 0, 256)) do
  redis.call('ZREM', queue, expired)
  redis.call('ZREM', heartbeats, expired)
end
local function slots()
  return tonumber(redis.call('GET', capacity) or 0) - redis.call('ZCARD', active) - redis.call('ZCARD', reserved)
end
local function addLease(key, id, ttl)
  redis.call('ZADD', key, now + ttl, id)
  redis.call('PEXPIRE', key, ttl * 2)
end
if op == 'admit' then
  redis.call('SET', capacity, token, 'PX', ARGV[6])
  local available = math.min(slots(), 256)
  local promoted = 0
  if available > 0 then
    for _, id in ipairs(redis.call('ZRANGE', queue, 0, available-1)) do
      local expiry = tonumber(redis.call('ZSCORE', heartbeats, id) or 0)
      redis.call('ZREM', queue, id)
      redis.call('ZREM', heartbeats, id)
      if expiry > now then
        addLease(reserved, id, reserveMs)
        redis.call('PUBLISH', channel, id .. ':' .. now)
        promoted = promoted + 1
      end
    end
  end
  return {promoted,redis.call('ZCARD',queue),redis.call('ZCARD',active),redis.call('ZCARD',reserved)}
end
if redis.call('ZSCORE', active, token) then
  if op == 'touch' then addLease(active, token, activeMs) end
  return {'active',0,now}
end
if redis.call('ZSCORE', reserved, token) then
  if op == 'touch' then
    redis.call('ZREM',reserved,token)
    addLease(active,token,activeMs)
    return {'active',0,now}
  end
  return {'reserved',0,now}
end
local position = redis.call('ZRANK', queue, token)
if position then
  if tonumber(redis.call('ZSCORE',heartbeats,token) or 0) > now then
    addLease(heartbeats,token,queueMs)
    redis.call('PEXPIRE',queue,queueMs * 2)
    redis.call('PEXPIRE',sequence,queueMs * 2)
    return {'queued',position+1,now}
  end
  redis.call('ZREM', queue, token)
  redis.call('ZREM', heartbeats, token)
end
if op ~= 'issue' then return {'missing',0,now} end
local length = redis.call('ZCARD',queue)
if length == 0 and slots() > 0 then
  addLease(reserved, token, reserveMs)
  return {'reserved',0,now}
end
if length >= tonumber(ARGV[7]) then return {'full',0,now} end
local index = redis.call('INCR',sequence)
redis.call('ZADD',queue,index,token)
addLease(heartbeats,token,queueMs)
redis.call('PEXPIRE',queue,queueMs * 2)
redis.call('PEXPIRE',sequence,queueMs * 2)
return {'queued',length+1,now}
`;

function createStore(client, settings = {}) {
  const prefix = (settings.prefix || '') + '{waiting-room}:';
  const keys = ['queue','heartbeats','reserved','active','sequence','capacity','admissions'].map(k => prefix + k);
  const args = [
    settings.reservedTtl ?? positive('RESERVED_TTL_MS', 45000),
    settings.activeTtl ?? positive('ACTIVE_TTL_MS', 120000),
    settings.queueTtl ?? positive('QUEUE_TTL_MS', 90000),
    settings.capacityTtl ?? positive('CAPACITY_TTL_MS', 15000),
    settings.maxQueue ?? positive('MAX_QUEUE_LENGTH', 100000),
  ];
  client.defineCommand('waitingTransition', { numberOfKeys: keys.length, lua: transition });
  const run = (op, value) => client.waitingTransition(...keys, op, value, ...args);
  async function ticket(op, token) {
    const [state, position, version] = await run(op, token);
    return { state, position, version };
  }
  return {
    issue: token => ticket('issue', token), touch: token => ticket('touch', token),
    status: token => ticket('status', token), admit: count => run('admit', count),
    ready: () => client.exists(keys[0]), clear: () => client.del(...keys),
  };
}

const admissionChannel = '{waiting-room}:admissions';
module.exports = { createClient, createStore, positive, admissionChannel };
