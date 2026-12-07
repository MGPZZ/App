// Each operation touches a single service hash slot. Valkey's clock orders all
// lease and wait deadlines, including requests arriving on different pods.
const script = `
local fifo, deadlines, running, sequence, payload = unpack(KEYS)
local action, id = ARGV[1], ARGV[2]
if action == 'release' then return redis.call('ZREM', running, id) end
if action == 'cancel' then
  redis.call('ZREM', fifo, id)
  redis.call('ZREM', deadlines, id)
  return redis.call('DEL', payload)
end
local clock = redis.call('TIME')
local now = clock[1] * 1000 + math.floor(clock[2] / 1000)
redis.call('ZREMRANGEBYSCORE', running, '-inf', now)
local expired = redis.call('ZRANGEBYSCORE', deadlines, '-inf', now)
for _, old in ipairs(expired) do redis.call('ZREM', fifo, old) end
redis.call('ZREMRANGEBYSCORE', deadlines, '-inf', now)
local function grant()
  redis.call('ZADD', running, now + ARGV[6], id)
  local latest = redis.call('ZREVRANGE', running, 0, 0, 'WITHSCORES')[2]
  redis.call('PEXPIREAT', running, latest)
end
local hasSlot = redis.call('ZCARD', running) < tonumber(ARGV[3])
local head = redis.call('ZRANGE', fifo, 0, 0)[1]
if action == 'enqueue' then
  if redis.call('ZSCORE', running, id) then return 'duplicate' end
  if redis.call('ZSCORE', fifo, id) then return 'wait' end
  if not head and hasSlot then
    grant()
    return {'run', ARGV[7]}
  end
  if redis.call('ZCARD', fifo) >= tonumber(ARGV[4]) then return 'full' end
  if not head then redis.call('DEL', sequence) end
  redis.call('ZADD', fifo, redis.call('INCR', sequence), id)
  redis.call('ZADD', deadlines, now + ARGV[5], id)
  redis.call('SET', payload, ARGV[7], 'PX', ARGV[5])
  local latest = redis.call('ZREVRANGE', deadlines, 0, 0, 'WITHSCORES')[2]
  for _, key in ipairs({fifo, deadlines, sequence}) do redis.call('PEXPIREAT', key, latest) end
  return 'wait'
end
if not redis.call('ZSCORE', deadlines, id) then return 'expired' end
if head ~= id or not hasSlot then return 'wait' end
local data = redis.call('GET', payload)
if not data then return 'expired' end
redis.call('ZREM', fifo, id)
redis.call('ZREM', deadlines, id)
redis.call('DEL', payload)
grant()
return {'run', data}
`;

function createQueue(redis) {
  function run(action, target, id, data = '') {
    const prefix = '{backend:' + target.name + '}:';
    const keys = ['fifo', 'deadlines', 'running', 'sequence', 'payload:' + id].map(key => prefix + key);
    // A lost reply can leave an upstream mutation executing after our timeout.
    const leaseMs = target.requestMs + target.waitMs + 30000;
    return redis.eval(script, keys.length, ...keys, action, id,
      target.concurrency, target.maxQueued, target.waitMs, leaseMs, data);
  }
  async function dispatch(action, target, id, data) {
    const result = await run(action, target, id, data);
    return Array.isArray(result) ? { state: result[0], payload: JSON.parse(result[1]) } : { state: result };
  }
  return {
    enqueue: (target, id, data) => dispatch('enqueue', target, id, JSON.stringify(data)),
    claim: (target, id) => dispatch('claim', target, id),
    release: (target, id) => run('release', target, id),
    cancel: (target, id) => run('cancel', target, id)
  };
}

module.exports = { createQueue };
