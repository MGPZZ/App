// Needs a local Valkey: docker run -d -p 6399:6379 valkey/valkey:8, then REDIS_CLUSTER=false REDIS_PORT=6399 node --test

const test = require('node:test');
const assert = require('node:assert/strict');
const { once } = require('node:events');
const { connect } = require('./valkey');
const { createQueue } = require('./queue');

test('the limit is ready pods x requestsPerPod and slow or lost requests never change it', async () => {
  const redis = connect();
  await once(redis, 'ready');
  const queue = createQueue(redis);
  const target = { name: 'test-' + process.pid, requestMs: 300, requestsPerPod: 2 };
  const enqueue = async id => (await queue.enqueue(target, id, { id })).state;
  try {
    assert.equal((await queue.stats(target)).limit, 2);
    await queue.setLimit(target, 0);
    assert.equal(await enqueue('a'), 'wait');
    await queue.setLimit(target, 1);
    assert.deepEqual(await queue.claim(target, 'a'), { state: 'run', payload: { id: 'a' } });
    assert.equal(await enqueue('b'), 'run');
    assert.equal(await enqueue('c'), 'wait');
    assert.deepEqual(await queue.stats(target), { waiting: 1, inFlight: 2, limit: 2 });
    await queue.setLimit(target, 2);
    assert.equal((await queue.claim(target, 'c')).state, 'run');
    await queue.release(target, 'a');
    assert.deepEqual(await queue.stats(target), { waiting: 0, inFlight: 2, limit: 4 });
    // 'b' and 'c' are never released, as after a failed transport: their places come back after requestMs.
    await new Promise(resolve => setTimeout(resolve, 350));
    assert.deepEqual(await queue.stats(target), { waiting: 0, inFlight: 0, limit: 4 });
  } finally {
    await redis.del(...['running', 'limit', 'sequence', 'fifo', 'deadlines'].map(key => '{backend:' + target.name + '}:' + key));
    redis.disconnect();
  }
});
