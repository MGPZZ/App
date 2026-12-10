'use strict';

const { setTimeout: sleep } = require('node:timers/promises');
const http = require('node:http');
const { createClient, createStore, positive } = require('./valkey');
const { createRoutes } = require('./kubernetes');

function createWorker(routes, store, ttl, now = Date.now) {
  let readyUntil = 0;
  return {
    ready: () => now() < readyUntil,
    async refresh() {
      const started = now();
      try {
        const targets = await routes.admissionTargets();
        const open = targets.length > 0 && targets.every(target => target.pods.length > 0);
        const more = await store.admit(open);
        readyUntil = started + ttl;
        return more;
      } catch (error) {
        readyUntil = 0;
        await store.admit(false);
        throw error;
      }
    },
  };
}

function createBackendWork(env = process.env) {
  if (!env.BACKEND_TARGETS) return undefined;
  const { settings } = require('../backend-queue/server');
  const { connect } = require('../backend-queue/valkey');
  const { createQueue } = require('../backend-queue/queue');
  const { createWorkerHandler } = require('../backend-queue/worker');
  const config = settings({ ...env, BACKEND_QUEUE_MODE: 'worker' });
  const redis = connect(env);
  const state = { open: 0, draining: false };
  return {
    handle: createWorkerHandler(config.targets, createQueue(redis), state, undefined, config.routerOrigin),
    ready: () => Promise.all(config.targets.map(target => redis.exists('{backend:' + target.name + '}:running'))),
    drain() { state.draining = true; },
    disconnect: () => redis.disconnect(),
  };
}

function createHttpHandler(admissionReady, backend) {
  return async (req, res) => {
    if (backend && req.url.startsWith('/requests/')) return backend.handle(req, res);
    if (req.url !== '/ready' || req.method !== 'GET') {
      res.writeHead(404).end();
      return;
    }
    try {
      if (admissionReady()) {
        if (backend) await backend.ready();
        if (admissionReady()) return res.writeHead(200).end();
      }
    } catch { /* Keep both queue workloads out of service during a Valkey outage. */ }
    res.writeHead(503).end();
  };
}

async function main() {
  const ttl = positive('ADMISSION_OPEN_TTL_MS', 15000);
  const interval = positive('ADMISSION_INTERVAL_MS', 2000);
  const port = positive('PORT', 8080);
  const backend = createBackendWork();
  const client = createClient();
  const store = createStore(client, { admissionOpenTtl: ttl });
  const routes = createRoutes();
  const worker = createWorker(routes, store, ttl);
  let running = true;
  let closed;
  const server = http.createServer(createHttpHandler(() => running && worker.ready(), backend));
  function stop() {
    running = false;
    backend?.drain();
    closed ??= new Promise(resolve => server.close(resolve));
  }
  server.listen(port);
  process.once('SIGTERM', stop);
  process.once('SIGINT', stop);
  let more = false;
  let nextRefresh = 0;
  while (running) {
    try {
      if (!more || Date.now() >= nextRefresh) {
        nextRefresh = Date.now() + interval;
        more = await worker.refresh();
      } else {
        more = await store.drain();
      }
    } catch (error) {
      more = false;
      console.error('Admission refresh failed', error.message);
    }
    if (running && !more) await sleep(interval);
  }
  await closed;
  client.disconnect();
  backend?.disconnect();
}
if (require.main === module) main().catch(error => { console.error(error.message); process.exitCode = 1; });
module.exports = { createWorker, createHttpHandler };
