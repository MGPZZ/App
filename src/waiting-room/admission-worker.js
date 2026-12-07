'use strict';

const { setTimeout: sleep } = require('node:timers/promises');
const http = require('node:http');
const { createClient, createStore, positive } = require('./valkey');
const { createRoutes } = require('./kubernetes');

function createWorker(routes, store, perPod, ttl, now = Date.now) {
  let readyUntil = 0;
  return {
    ready: () => now() < readyUntil,
    async refresh() {
      let capacity;
      try {
        capacity = await routes.capacity(perPod);
      } catch (error) {
        readyUntil = 0;
        await store.admit(0);
        throw error;
      }
      const started = now();
      if (capacity <= 0) readyUntil = 0;
      try {
        await store.admit(capacity);
      } catch (error) {
        readyUntil = 0;
        throw error;
      }
      readyUntil = capacity > 0 ? started + ttl : 0;
    },
  };
}

async function main() {
  const client = createClient();
  const store = createStore(client);
  const routes = createRoutes();
  const perPod = positive('SESSIONS_PER_POD', 30);
  const interval = positive('ADMISSION_INTERVAL_MS', 2000);
  const worker = createWorker(routes, store, perPod, positive('CAPACITY_TTL_MS', 15000));
  let running = true;
  const server = http.createServer((req, res) => {
    if (req.url !== '/ready' || req.method !== 'GET') {
      res.writeHead(404).end();
      return;
    }
    res.writeHead(running && worker.ready() ? 200 : 503).end();
  });
  server.listen(positive('PORT', 8080));
  process.on('SIGTERM', () => { running = false; });
  process.on('SIGINT', () => { running = false; });
  while (running) {
    try {
      await worker.refresh();
    } catch (error) { console.error('Admission refresh failed', error.message); }
    if (running) await sleep(interval);
  }
  client.disconnect();
  server.close();
}
if (require.main === module) main().catch(error => { console.error(error.message); process.exitCode = 1; });
module.exports = { createWorker };
