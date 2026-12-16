const http = require('node:http');
const https = require('node:https');
const { randomUUID } = require('node:crypto');
const { pipeline } = require('node:stream/promises');
const { setTimeout: sleep } = require('node:timers/promises');

function headersForHop(headers) {
  const excluded = new Set(['host', 'connection', 'keep-alive', 'proxy-authenticate',
    'proxy-authorization', 'proxy-connection', 'te', 'trailer', 'transfer-encoding', 'upgrade', 'expect']);
  for (const name of (headers.connection || '').split(',')) excluded.add(name.trim().toLowerCase());
  return Object.fromEntries(Object.entries(headers).filter(([name]) => !excluded.has(name)));
}

function failure(status) {
  return Object.assign(new Error(http.STATUS_CODES[status]), { status });
}

function readBody(req, limit, timeoutMs) {
  if (Number(req.headers['content-length']) > limit) return Promise.reject(failure(413));
  return new Promise((resolve, reject) => {
    const chunks = [];
    let bytes = 0;
    const timer = setTimeout(() => finish(failure(408)), timeoutMs);
    function finish(error) {
      clearTimeout(timer);
      req.off('data', onData);
      req.off('end', onEnd);
      req.off('aborted', onAbort);
      if (error) reject(error);
      else resolve(Buffer.concat(chunks, bytes));
    }
    function onData(chunk) {
      bytes += chunk.length;
      if (bytes > limit) finish(failure(413));
      else chunks.push(chunk);
    }
    function onEnd() { finish(); }
    function onAbort() { finish(failure(400)); }
    req.on('data', onData);
    req.once('end', onEnd);
    req.once('aborted', onAbort);
  });
}

function relay(origin, options, body, res, signal, timeout) {
  const transport = origin.protocol === 'https:' ? https : http;
  return new Promise((resolve, reject) => {
    const outgoing = transport.request(origin, { ...options, signal }, upstream => {
      res.writeHead(upstream.statusCode, headersForHop(upstream.headers));
      pipeline(upstream, res).then(() => resolve(upstream.statusCode), reject);
    });
    outgoing.once('error', () => reject(failure(timeout?.aborted ? 504 : 502)));
    outgoing.end(body);
  });
}

function forward(payload, res, target, signal, routerOrigin) {
  const timeout = AbortSignal.timeout(target.requestMs);
  const origin = routerOrigin ?? new URL(target.url);
  const path = routerOrigin ? '/backends/' + encodeURIComponent(target.name) + payload.path : payload.path;
  return relay(origin, { path, method: payload.method, headers: payload.headers },
    Buffer.from(payload.body, 'base64'), res, AbortSignal.any([signal, timeout]), timeout);
}

function handoff(workerOrigin, target, id, res, signal) {
  const path = '/requests/' + encodeURIComponent(target.name) + '/' + id;
  return relay(workerOrigin, { path, method: 'POST' }, undefined, res, signal);
}

async function serve(req, res, state, handle) {
  // Draining an incomplete upload after a local rejection must not keep a socket alive.
  req.on('error', () => {});
  const client = new AbortController();
  const onClose = () => { if (!res.writableFinished) client.abort(); };
  res.once('close', onClose);
  state.open++;
  try {
    if (state.draining) throw failure(503);
    await handle(client.signal);
  } catch (error) {
    if (res.destroyed || res.writableEnded) return;
    if (res.headersSent) { res.destroy(); return; }
    const status = error.status || 503;
    res.writeHead(status, { 'cache-control': 'no-store', connection: 'close' });
    res.end(http.STATUS_CODES[status]);
  } finally {
    res.off('close', onClose);
    state.open--;
  }
}

async function cleanup(action, target, id, ...args) {
  try { await action(target, id, ...args); }
  catch { /* Leases recover after a Valkey outage. */ }
}

async function dispatchClaim(result, res, target, id, signal, queue, dispatch) {
  let ok;
  if (!signal.aborted && !res.writableEnded && !res.destroyed) {
    try {
      ok = await dispatch(result.payload, res, target, signal) < 500;
    } catch (error) {
      // A failed transport cannot prove a mutation has stopped. Leave its lease to expire.
      await cleanup(queue.fail, target, id);
      throw error;
    }
  }
  await cleanup(queue.release, target, id, ok);
}

function createHandler(target, queue, state, workerOrigin, dispatch = forward) {
  return (req, res) => serve(req, res, state, async signal => {
    if (!req.url.startsWith('/') || req.url.startsWith('//')) throw failure(400);
    const body = await readBody(req, state.maxBody, state.bodyMs);
    const headers = headersForHop(req.headers);
    if (body.length || req.headers['content-length'] !== undefined) headers['content-length'] = body.length;
    if (signal.aborted) return;
    const id = randomUUID();
    const payload = { method: req.method, path: req.url, headers, body: body.toString('base64') };
    let cancel = true;
    try {
      const result = await queue.enqueue(target, id, payload);
      if (result.state === 'run') {
        cancel = false;
        await dispatchClaim(result, res, target, id, signal, queue, dispatch);
      } else if (result.state === 'wait' && !signal.aborted) {
        await handoff(workerOrigin, target, id, res, signal);
        cancel = false;
      } else if (!signal.aborted) {
        throw failure(503);
      }
    } finally {
      if (cancel) await cleanup(queue.cancel, target, id);
    }
  });
}

function createWorkerHandler(targets, queue, state, dispatch = forward, routerOrigin) {
  const byName = new Map(targets.map(target => [target.name, target]));
  const dispatchToBackend = (payload, res, target, signal) => dispatch(payload, res, target, signal, routerOrigin);
  return (req, res) => serve(req, res, state, async signal => {
    const match = /^\/requests\/([a-z][a-z0-9-]{0,62})\/([0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12})$/.exec(req.url);
    if (req.method !== 'POST' || !match || !byName.has(match[1])) throw failure(404);
    req.resume();
    const target = byName.get(match[1]);
    const id = match[2];
    let claimed = false;
    const giveUpAt = Date.now() + target.maxWaitMs;
    try {
      while (!signal.aborted) {
        // Fail fast so callers do not hold their threads while the backend is saturated.
        if (Date.now() > giveUpAt) throw failure(503);
        const result = await queue.claim(target, id);
        if (result.state === 'run') {
          claimed = true;
          await dispatchClaim(result, res, target, id, signal, queue, dispatchToBackend);
          return;
        }
        if (result.state !== 'wait') throw failure(503);
        await sleep(120 + Math.floor(Math.random() * 80), undefined, { signal });
      }
    } finally {
      if (!claimed) await cleanup(queue.cancel, target, id);
    }
  });
}

module.exports = { createHandler, createWorkerHandler };
