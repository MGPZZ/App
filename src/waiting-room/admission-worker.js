'use strict';

const { setTimeout: sleep } = require('node:timers/promises');
const http = require('node:http');
const { createClient, createStore, positive } = require('./valkey');
const { createRoutes } = require('./kubernetes');

// usersPerPod: how many visitors one ready pod of each service can hold at once.
function createWorker(routes, store, ttl, usersPerPod, backend, now = Date.now) {
  const services = backend?.services ?? ['userservice'];
  let readyUntil = 0;
  return {
    ready: () => now() < readyUntil,
    async refresh() {
      const started = now();
      try {
        const [targets, backendPods] = await Promise.all([routes.admissionTargets(), routes.readyBackendPods(services)]);
        const open = targets.length > 0 && targets.every(target => target.pods.length > 0);
        const frontendPods = new Set(targets.flatMap(target => target.pods));
        await store.admit(open ? Math.min(frontendPods.size * usersPerPod.frontend,
          backendPods.userservice * usersPerPod.userservice) : 0);
        await backend?.setLimits(backendPods);
        readyUntil = started + ttl;
      } catch (error) {
        readyUntil = 0;
        await store.admit(0);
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
  const queue = createQueue(redis);
  const state = { open: 0, draining: false };
  return {
    services: config.targets.map(target => target.name),
    // A failed write keeps the previous limits and must not close the admission gate.
    setLimits: readyPods => Promise.all(config.targets.map(target => queue.setLimit(target, readyPods[target.name])))
      .catch(error => console.error('Backend limit update failed', error.message)),
    handle: createWorkerHandler(config.targets, queue, state, undefined, config.routerOrigin),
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
  const worker = createWorker(routes, store, ttl, {
    frontend: positive('ADMISSION_USERS_PER_FRONTEND_POD', 100),
    userservice: positive('ADMISSION_USERS_PER_USERSERVICE_POD', 40),
  }, backend);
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
  // One admission round per interval.
  while (running) {
    try {
      await worker.refresh();
    } catch (error) {
      console.error('Admission refresh failed', error.message);
    }
    if (running) await sleep(interval);
  }
  await closed;
  client.disconnect();
  backend?.disconnect();
}
if (require.main === module) main().catch(error => { console.error(error.message); process.exitCode = 1; });
module.exports = { createWorker, createHttpHandler };
