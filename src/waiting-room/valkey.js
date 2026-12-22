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
local queue, heartbeats, reserved, active, sequence, admissionOpen, channel, processed, slow, admitLimit, admitCut, admitRound = unpack(KEYS)
local op, token = ARGV[1], ARGV[2]
local reserveMs, activeMs, queueMs = tonumber(ARGV[3]), tonumber(ARGV[4]), tonumber(ARGV[5])
local aimdInitial, aimdMax, aimdStep = tonumber(ARGV[8]), tonumber(ARGV[9]), tonumber(ARGV[10])
local clock = redis.call('TIME')
local now = clock[1] * 1000 + math.floor(clock[2] / 1000)
local function keepQueue()
  redis.call('PEXPIRE', queue, queueMs * 2)
  redis.call('PEXPIRE', sequence, queueMs * 2)
end
if op == 'heartbeat' then
  local renew, stale = {}, {}
  for i = 11, #ARGV do
    local id = ARGV[i]
    if tonumber(redis.call('ZSCORE', heartbeats, id) or 0) > now then
      renew[#renew + 1] = now + queueMs
      renew[#renew + 1] = id
    else
      stale[#stale + 1] = id
    end
  end
  if #renew > 0 then
    redis.call('ZADD', heartbeats, 'XX', unpack(renew))
    redis.call('PEXPIRE', heartbeats, queueMs * 2)
    keepQueue()
  end
  return stale
end
local function processedNumber()
  local first = redis.call('ZRANGE', queue, 0, 0, 'WITHSCORES')
  if first[2] then return tonumber(first[2]) - 1 end
  return tonumber(redis.call('GET', sequence) or 0)
end
local function trim(key)
  redis.call('ZREMRANGEBYSCORE', key, '-inf', now)
end
trim(active)
trim(reserved)
for _, expired in ipairs(redis.call('ZRANGEBYSCORE', heartbeats, '-inf', now, 'LIMIT', 0, 256)) do
  redis.call('ZREM', queue, expired)
  redis.call('ZREM', heartbeats, expired)
end
local function canAdmit()
  return redis.call('EXISTS', admissionOpen) == 1 and redis.call('EXISTS', slow) == 0
end
local function addLease(key, id, ttl)
  redis.call('ZADD', key, now + ttl, id)
  redis.call('PEXPIRE', key, ttl * 2)
end
if op == 'admit' then
  if token == '1' then
    redis.call('SET', admissionOpen, 1, 'PX', ARGV[6])
  else
    redis.call('DEL', admissionOpen)
  end
end
-- AIMD admission: each round admits at most floor(limit) tickets. A fully used round grows the limit by
-- aimdStep; while the gateway reports a slow frontend, admission stops and the limit halves every 5s.
if op == 'admit' then
  -- Every queue-worker replica calls admit; only one round may run per interval or the limit grows per replica.
  if not redis.call('SET', admitRound, 1, 'PX', 1900, 'NX') then return 0 end
  local limit = tonumber(redis.call('GET', admitLimit) or aimdInitial)
  if redis.call('EXISTS', slow) == 1 then
    if redis.call('SET', admitCut, 1, 'PX', 5000, 'NX') then limit = math.max(1, limit / 2) end
  elseif redis.call('EXISTS', admissionOpen) == 1 then
    local budget = math.min(256, math.floor(limit))
    local admitted = 0
    for _, id in ipairs(redis.call('ZRANGE', queue, 0, budget - 1)) do
      local expiry = tonumber(redis.call('ZSCORE', heartbeats, id) or 0)
      redis.call('ZREM', queue, id)
      redis.call('ZREM', heartbeats, id)
      if expiry > now then
        admitted = admitted + 1
        addLease(reserved, id, reserveMs)
        redis.call('PUBLISH', channel, id .. ':' .. now)
      end
    end
    if admitted >= budget then limit = math.min(aimdMax, limit + aimdStep) end
  end
  redis.call('SET', admitLimit, tostring(limit), 'PX', activeMs * 5)
  local progress = tostring(processedNumber())
  if redis.call('GET', processed) ~= progress then redis.call('SET', processed, progress) end
  return 0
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
local index = redis.call('ZSCORE', queue, token)
if index then
  if tonumber(redis.call('ZSCORE',heartbeats,token) or 0) > now then
    addLease(heartbeats,token,queueMs)
    keepQueue()
    local progress = redis.call('GET', processed)
    progress = progress and tonumber(progress) or processedNumber()
    index = tonumber(index)
    return {'queued',math.max(1, index-progress),now,index,progress}
  end
  redis.call('ZREM', queue, token)
  redis.call('ZREM', heartbeats, token)
end
if op ~= 'issue' then return {'missing',0,now} end
local length = redis.call('ZCARD',queue)
if length == 0 and canAdmit() then
  addLease(reserved, token, reserveMs)
  return {'reserved',0,now}
end
if length >= tonumber(ARGV[7]) then return {'full',0,now} end
index = redis.call('INCR',sequence)
if index == 1 then redis.call('SET', processed, 0) end
redis.call('ZADD',queue,index,token)
addLease(heartbeats,token,queueMs)
keepQueue()
return {'queued',length+1,now}
`;

function createStore(client, settings = {}) {
  const prefix = (settings.prefix || '') + '{waiting-room}:';
  const keys = ['queue','heartbeats','reserved','active','sequence','admission-open','admissions','processed','slow',
    'admit-limit','admit-cut','admit-round'].map(k => prefix + k);
  const args = [
    settings.reservedTtl ?? positive('RESERVED_TTL_MS', 45000),
    settings.activeTtl ?? positive('ACTIVE_TTL_MS', 120000),
    settings.queueTtl ?? positive('QUEUE_TTL_MS', 90000),
    settings.admissionOpenTtl ?? positive('ADMISSION_OPEN_TTL_MS', 15000),
    settings.maxQueue ?? positive('MAX_QUEUE_LENGTH', 100000),
    settings.initialLimit ?? positive('ADMISSION_INITIAL_LIMIT', 10),
    settings.maxLimit ?? positive('ADMISSION_MAX_LIMIT', 200),
    settings.limitStep ?? positive('ADMISSION_LIMIT_STEP', 5),
  ];
  client.defineCommand('waitingTransition', { numberOfKeys: keys.length, lua: transition });
  const run = (op, value, ...tickets) => client.waitingTransition(...keys, op, value, ...args, ...tickets);
  async function ticket(op, token) {
    const [state, position, version, sequence, processed] = await run(op, token);
    if (sequence !== undefined) return { state, position, version, sequence, processed };
    return { state, position, version };
  }
  return {
    issue: token => ticket('issue', token), touch: token => ticket('touch', token),
    status: token => ticket('status', token),
    admit: open => run('admit', open ? '1' : '0'),
    pauseAdmissions: recoveryMs => client.set(prefix + 'slow', '1', 'PX', recoveryMs),
    heartbeat: tokens => run('heartbeat', '', ...tokens),
    queueProgress: async () => Number(await client.get(prefix + 'processed')),
    ready: () => client.exists(keys[0]), clear: () => client.del(...keys),
  };
}

const admissionChannel = '{waiting-room}:admissions';
module.exports = { createClient, createStore, positive, admissionChannel };
