// Each operation touches a single service hash slot. Valkey's clock orders all
// request leases, including requests arriving on different pods.
const QUEUE_OWNER_LEASE_MS = 15000;
const script = `
local fifo, deadlines, running, sequence, payload, limitKey, cutKey = unpack(KEYS)
local action, id = ARGV[1], ARGV[2]
local function removeWaiting()
  redis.call('ZREM', fifo, id)
  redis.call('ZREM', deadlines, id)
  return redis.call('DEL', payload)
end
if action == 'cancel' then return removeWaiting() end
local clock = redis.call('TIME')
local now = clock[1] * 1000 + math.floor(clock[2] / 1000)
local slowResponseMs, leaseMs = tonumber(ARGV[3]), tonumber(ARGV[4])
local activeMs, ownerLeaseMs = tonumber(ARGV[6]), tonumber(ARGV[7])
local initialLimit, minLimit, maxLimit = tonumber(ARGV[8]), tonumber(ARGV[9]), tonumber(ARGV[10])
local limit = tonumber(redis.call('GET', limitKey) or initialLimit)
-- AIMD: fast successes add 1/limit (about +1 per full round), slow or failed
-- responses halve it at most once per slowResponseMs. Idle services reset after leaseMs.
local function adjust(ok, elapsed)
  if ok and elapsed < slowResponseMs then
    limit = math.min(maxLimit, limit + 1 / limit)
  elseif redis.call('SET', cutKey, 1, 'PX', slowResponseMs, 'NX') then
    limit = math.max(minLimit, limit / 2)
  end
  redis.call('SET', limitKey, tostring(limit), 'PX', leaseMs)
end
if action == 'release' then
  local score = tonumber(redis.call('ZSCORE', running, id))
  redis.call('ZREM', running, id)
  if score and ARGV[5] ~= '' then adjust(ARGV[5] == '1', now - (score - leaseMs)) end
  return 1
end
-- A failed transport keeps its lease: the upstream may still be executing it.
if action == 'fail' then adjust(false, 0) return 1 end
redis.call('ZREMRANGEBYSCORE', running, '-inf', now)
-- Lease scores are dispatch time plus leaseMs. Only requests still inside the
-- proxy's request deadline count as in flight.
local inFlight = redis.call('ZCOUNT', running, '(' .. (now + leaseMs - activeMs), '+inf')
if action == 'stats' then
  return {redis.call('ZCOUNT', deadlines, '(' .. now, '+inf'), inFlight, math.floor(limit)}
end
local free = math.floor(limit) - inFlight
local expired = redis.call('ZRANGEBYSCORE', deadlines, '-inf', now, 'LIMIT', 0, 128)
if #expired > 0 then
  redis.call('ZREM', fifo, unpack(expired))
  redis.call('ZREM', deadlines, unpack(expired))
end
local function renewOwnerLease()
  redis.call('ZADD', deadlines, now + ownerLeaseMs, id)
  local latest = redis.call('ZREVRANGE', deadlines, 0, 0, 'WITHSCORES')[2]
  for _, key in ipairs({fifo, deadlines, sequence}) do redis.call('PEXPIREAT', key, latest) end
end
local function grant()
  redis.call('ZADD', running, now + leaseMs, id)
  local latest = redis.call('ZREVRANGE', running, 0, 0, 'WITHSCORES')[2]
  redis.call('PEXPIREAT', running, latest)
end
local head = redis.call('ZRANGE', fifo, 0, 0)[1]
if action == 'enqueue' then
  if redis.call('ZSCORE', running, id) then return 'duplicate' end
  if redis.call('ZSCORE', fifo, id) then return 'wait' end
  if not head and free > 0 then
    grant()
    return {'run', ARGV[5]}
  end
  if not head then redis.call('DEL', sequence) end
  redis.call('ZADD', fifo, redis.call('INCR', sequence), id)
  redis.call('SET', payload, ARGV[5], 'PX', ownerLeaseMs)
  renewOwnerLease()
  return 'wait'
end
local ownerUntil = tonumber(redis.call('ZSCORE', deadlines, id) or 0)
if ownerUntil <= now then removeWaiting() return 'expired' end
if ownerUntil - now <= ownerLeaseMs / 2 then
  if redis.call('PEXPIRE', payload, ownerLeaseMs) == 0 then removeWaiting() return 'expired' end
  renewOwnerLease()
end
-- Waiters take free slots in FIFO order, several at once when the limit allows.
local rank = redis.call('ZRANK', fifo, id)
if not rank or rank >= free then return 'wait' end
local data = redis.call('GET', payload)
removeWaiting()
if not data then return 'expired' end
grant()
return {'run', data}
`;

function createQueue(redis) {
  function run(action, target, id = '', data = '') {
    const prefix = '{backend:' + target.name + '}:';
    const keys = ['fifo', 'deadlines', 'running', 'sequence', 'payload:' + id, 'limit', 'cut'].map(key => prefix + key);
    // A lost reply can leave an upstream mutation executing after our timeout.
    const activeMs = target.requestMs;
    const leaseMs = activeMs + 30000;
    return redis.eval(script, keys.length, ...keys, action, id, target.slowResponseMs, leaseMs, data,
      activeMs, QUEUE_OWNER_LEASE_MS, target.initialLimit, target.minLimit, target.maxLimit);
  }
  async function dispatch(action, target, id, data) {
    const result = await run(action, target, id, data);
    return Array.isArray(result) ? { state: result[0], payload: JSON.parse(result[1]) } : { state: result };
  }
  return {
    enqueue: (target, id, data) => dispatch('enqueue', target, id, JSON.stringify(data)),
    claim: (target, id) => dispatch('claim', target, id),
    // ok: true for a finished response under 500, false for 5xx, undefined when never dispatched.
    release: (target, id, ok) => run('release', target, id, ok === undefined ? '' : ok ? '1' : '0'),
    fail: (target, id) => run('fail', target, id),
    cancel: (target, id) => run('cancel', target, id),
    stats: async target => {
      const [waiting, inFlight, limit] = await run('stats', target);
      return { waiting, inFlight, limit };
    },
  };
}

module.exports = { createQueue };
