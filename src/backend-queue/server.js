'use strict';

const http = require('node:http');
const { once } = require('node:events');
const { createQueue } = require('./queue');
const { createHandler, createWorkerHandler } = require('./worker');

function integer(value, name, min = 1, max = 2147483647) {
  if (!Number.isSafeInteger(value) || value < min || value > max) throw Error('Invalid ' + name);
  return value;
}

function serviceOrigin(value) {
  const url = new URL(value);
  if (!['http:', 'https:'].includes(url.protocol) || url.username || url.password ||
      url.pathname !== '/' || url.search || url.hash) throw Error('Expected an HTTP service origin');
  return url.origin;
}

function settings(env = process.env) {
  const mode = env.BACKEND_QUEUE_MODE ?? 'proxy';
  if (!['proxy', 'worker'].includes(mode)) throw Error('Invalid BACKEND_QUEUE_MODE');
  const port = integer(Number(env.PORT ?? (mode === 'worker' ? 8086 : 8080)), 'PORT', 1, 65535);
  const ports = new Set([port]);
  const raw = JSON.parse(env.BACKEND_TARGETS || '{}');
  if (!raw || Array.isArray(raw) || typeof raw !== 'object' || !Object.keys(raw).length) throw Error('BACKEND_TARGETS must contain service configurations');
  const targets = Object.entries(raw).map(([name, config]) => {
    if (!/^[a-z][a-z0-9-]{0,62}$/.test(name)) throw Error('Invalid backend name');
    const targetPort = integer(config.port, 'service port', 1, 65535);
    if (ports.has(targetPort)) throw Error('Duplicate listener port ' + targetPort);
    ports.add(targetPort);
    const requestMs = integer(config.requestMs, 'requestMs');
    const minLimit = integer(config.minLimit ?? 1, 'minLimit');
    const maxLimit = integer(config.maxLimit ?? 200, 'maxLimit', minLimit);
    return { name, port: targetPort, url: serviceOrigin(config.url),
      slowResponseMs: integer(config.slowResponseMs ?? Math.min(1500, requestMs), 'slowResponseMs', 1, requestMs),
      initialLimit: integer(config.initialLimit ?? 10, 'initialLimit', minLimit, maxLimit),
      minLimit, maxLimit,
      maxWaitMs: integer(config.maxWaitMs ?? 1500, 'maxWaitMs'),
      requestMs };
  });
  const workerOrigin = mode === 'proxy' ? new URL(serviceOrigin(env.BACKEND_WORKER_URL ??
    'http://queue-worker.waiting-room.svc.cluster.local:8080')) : undefined;
  const routerOrigin = env.BACKEND_ROUTER_URL ? new URL(serviceOrigin(env.BACKEND_ROUTER_URL)) : undefined;
  return { mode, port, targets, workerOrigin, routerOrigin, maxBody: integer(Number(env.MAX_BODY_BYTES ?? 65536), 'MAX_BODY_BYTES', 1, 65536) };
}

function adminHandler(state, readiness, waiting) {
  return async (req, res) => {
    res.setHeader('cache-control', 'no-store');
    if (req.method === 'GET' && req.url === '/metrics') {
      try {
        const queues = await waiting();
        res.setHeader('content-type', 'text/plain; version=0.0.4');
        const series = (name, key) => ['# TYPE ' + name + ' gauge',
          ...queues.map(([backend, stats]) => name + '{backend="' + backend + '"} ' + stats[key])];
        const metrics = [
          '# TYPE backend_queue_open_requests gauge',
          'backend_queue_open_requests ' + state.open,
          ...series('backend_queue_waiting_requests', 'waiting'),
          ...series('backend_queue_inflight_requests', 'inFlight'),
          ...series('backend_queue_concurrency_limit', 'limit'),
        ];
        return res.end(metrics.join('\n') + '\n');
      } catch {
        res.statusCode = 503;
        return res.end('metrics unavailable');
      }
    }
    if (req.method === 'GET' && req.url === '/ready') {
      try { if (!state.draining) { await readiness(); return res.end('ok'); } }
      catch { /* Report temporary Valkey failure through readiness. */ }
      res.statusCode = 503;
      return res.end('unavailable');
    }
    res.statusCode = 404;
    res.end();
  };
}

async function main() {
  const config = settings();
  const redis = require('./valkey').connect();
  const queue = createQueue(redis);
  const state = { open: 0, maxBody: config.maxBody, bodyMs: 5000, draining: false };
  const servers = [];
  function listen(handler, port) {
    const server = http.createServer(handler);
    servers.push(server);
    const ready = once(server, 'listening');
    server.listen(port);
    return ready;
  }
  async function close() {
    state.draining = true;
    await Promise.all(servers.map(server => new Promise(resolve => server.close(resolve))));
    redis.disconnect();
  }
  try {
    const readiness = () => Promise.all(config.targets.map(target => redis.exists('{backend:' + target.name + '}:running')));
    const waiting = () => Promise.all(config.targets.map(async target => [target.name, await queue.stats(target)]));
    const admin = adminHandler(state, readiness, waiting);
    if (config.mode === 'worker') {
      const work = createWorkerHandler(config.targets, queue, state, undefined, config.routerOrigin);
      await listen((req, res) => req.url.startsWith('/requests/') ? work(req, res) : admin(req, res), config.port);
    } else {
      await Promise.all(config.targets.map(target => listen(createHandler(target, queue, state, config.workerOrigin), target.port)));
      await listen(admin, config.port);
    }
  } catch (error) { await close(); throw error; }
  process.once('SIGTERM', close);
  process.once('SIGINT', close);
}
if (require.main === module) main().catch(error => { console.error(error.message); process.exitCode = 1; });
module.exports = { settings, adminHandler };
