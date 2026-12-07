'use strict';

const http = require('node:http');
const { once } = require('node:events');
const { createQueue } = require('./queue');
const { createHandler } = require('./worker');

function integer(value, name, min = 1, max = 2147483647) {
  if (!Number.isSafeInteger(value) || value < min || value > max) throw Error('Invalid ' + name);
  return value;
}

function settings(env = process.env) {
  const port = integer(Number(env.PORT ?? 8080), 'PORT', 1, 65535);
  const ports = new Set([port]);
  const raw = JSON.parse(env.BACKEND_TARGETS || '{}');
  if (!raw || Array.isArray(raw) || typeof raw !== 'object' || !Object.keys(raw).length) throw Error('BACKEND_TARGETS must contain service configurations');
  const targets = Object.entries(raw).map(([name, config]) => {
    if (!/^[a-z][a-z0-9-]{0,62}$/.test(name)) throw Error('Invalid backend name');
    const targetPort = integer(config.port, 'service port', 1, 65535);
    if (ports.has(targetPort)) throw Error('Duplicate listener port ' + targetPort);
    ports.add(targetPort);
    const url = new URL(config.url);
    if (!['http:', 'https:'].includes(url.protocol) || url.username || url.password ||
        url.pathname !== '/' || url.search || url.hash) throw Error('Expected an HTTP service origin');
    return { name, port: targetPort, url: url.origin,
      concurrency: integer(config.concurrency, 'concurrency'), maxQueued: integer(config.maxQueued, 'maxQueued', 0),
      waitMs: integer(config.waitMs, 'waitMs'), requestMs: integer(config.requestMs, 'requestMs') };
  });
  return { port, targets, maxOpen: integer(Number(env.MAX_OPEN_REQUESTS ?? 200), 'MAX_OPEN_REQUESTS'),
    maxBody: integer(Number(env.MAX_BODY_BYTES ?? 65536), 'MAX_BODY_BYTES', 1, 65536) };
}

function adminHandler(state, readiness) {
  return async (req, res) => {
    res.setHeader('cache-control', 'no-store');
    if (req.method === 'GET' && req.url === '/metrics') {
      res.setHeader('content-type', 'text/plain; version=0.0.4');
      return res.end('# TYPE backend_queue_open_requests gauge\nbackend_queue_open_requests ' + state.open + '\n');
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
  const state = { open: 0, maxOpen: config.maxOpen, maxBody: config.maxBody, bodyMs: 5000, draining: false };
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
    await Promise.all(config.targets.map(target => listen(createHandler(target, queue, state), target.port)));
    await listen(adminHandler(state, () => Promise.all(config.targets.map(target => redis.exists('{backend:' + target.name + '}:running')))), config.port);
  } catch (error) { await close(); throw error; }
  process.once('SIGTERM', close);
  process.once('SIGINT', close);
}
if (require.main === module) main().catch(error => { console.error(error.message); process.exitCode = 1; });
module.exports = { settings, adminHandler };
