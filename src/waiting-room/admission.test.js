'use strict';
// Needs a local Valkey: docker run -d -p 6399:6379 valkey/valkey:8, then REDIS_PORT=6399 node --test

const test = require('node:test');
const assert = require('node:assert/strict');
const { createClient, createStore } = require('./valkey');
const { createWorker } = require('./admission-worker');
const { createAdmissionGateway } = require('./admission-gateway');

async function withStore(run) {
  const client = createClient();
  const store = createStore(client, { prefix: 'test-' + process.pid + '-' + Math.random() });
  try { await run(store); } finally { await store.clear(); client.disconnect(); }
}
const states = async (store, tokens) => Promise.all(tokens.map(async token => (await store.status(token)).state));

test('people inside never exceed capacity, and extra worker replicas admit nobody more', () => withStore(async store => {
  const tokens = ['a', 'b', 'c', 'd', 'e'];
  for (const token of tokens) assert.equal((await store.issue(token)).state, 'queued');
  await Promise.all([store.admit(2), store.admit(2), store.admit(2)]);
  assert.deepEqual(await states(store, tokens), ['reserved', 'reserved', 'queued', 'queued', 'queued']);
  await store.touch('a');
  await store.admit(3);
  assert.deepEqual(await states(store, tokens), ['active', 'reserved', 'reserved', 'queued', 'queued']);
  await store.admit(1);
  await store.admit(0);
  assert.deepEqual(await store.users(), { queue: 2, reserved: 2, active: 1 });
}));

test('a newcomer walks in only while a place is free', () => withStore(async store => {
  await store.admit(1);
  assert.equal((await store.issue('a')).state, 'reserved');
  assert.equal((await store.issue('b')).state, 'queued');
}));

test('logging out frees the place but still serves the next page', () => withStore(async store => {
  await store.admit(1);
  await store.issue('a');
  await store.touch('a');
  await store.issue('b');
  assert.equal((await store.leave('a')).state, 'active');
  assert.equal((await store.touch('a')).state, 'active');
  await store.admit(1);
  assert.deepEqual(await store.users(), { queue: 0, reserved: 1, active: 0 });
  assert.equal((await store.leave('b')).state, 'reserved');
  assert.equal((await store.leave('unknown')).state, 'missing');
}));

test('a stalled bank pauses admission', () => withStore(async store => {
  await store.issue('a');
  await store.pauseAdmissions(5000);
  await store.admit(5);
  assert.deepEqual(await states(store, ['a']), ['queued']);
}));

test('capacity follows the scarcer service and closes without a ready frontend', async () => {
  const seen = [];
  let targets = [{ pods: ['f1', 'f2'] }, { pods: ['f2', 'f3'] }];
  const routes = { admissionTargets: async () => targets, readyBackendPods: async () => ({ userservice: 2, contacts: 3 }) };
  const limits = [];
  const backend = { services: ['userservice', 'contacts'], setLimits: async pods => limits.push(pods) };
  const worker = createWorker(routes, { admit: async capacity => seen.push(capacity) }, 1000, { frontend: 100, userservice: 40 }, backend);
  await worker.refresh();
  targets = [{ pods: ['f1'] }, { pods: [] }];
  await worker.refresh();
  assert.deepEqual(seen, [80, 0]);
  assert.deepEqual(limits, Array(2).fill({ userservice: 2, contacts: 3 }));
});

test('only a logout request leaves', async () => {
  const ops = [];
  const handler = createAdmissionGateway({ tickets: async op => { ops.push(op); return { state: 'queued' }; }, routes: {} });
  const res = () => ({ setHeader() {}, writeHead() {}, end() {} });
  const headers = { cookie: 'wr_ticket=' + 'x'.repeat(43) };
  for (const [method, url] of [['POST', '/logout'], ['GET', '/logout'], ['POST', '/login']]) await handler({ method, url, headers }, res());
  assert.deepEqual(ops, ['leave', 'touch', 'touch']);
});
