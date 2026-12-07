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

function forward(payload, res, target, signal) {
  const origin = new URL(target.url);
  const transport = origin.protocol === 'https:' ? https : http;
  const timeout = AbortSignal.timeout(target.requestMs);
  const combined = AbortSignal.any([signal, timeout]);
  return new Promise((resolve, reject) => {
    const outgoing = transport.request(origin, { path: payload.path, method: payload.method, headers: payload.headers,
      signal: combined }, upstream => {
      res.writeHead(upstream.statusCode, headersForHop(upstream.headers));
      pipeline(upstream, res).then(resolve, reject);
    });
    outgoing.once('error', () => reject(failure(timeout.aborted ? 504 : 502)));
    outgoing.end(Buffer.from(payload.body, 'base64'));
  });
}

function createHandler(target, queue, state, dispatch = forward) {
  return async (req, res) => {
    function send(status) {
      if (res.destroyed || res.writableEnded) return;
      if (res.headersSent) { res.destroy(); return; }
      res.writeHead(status, { 'cache-control': 'no-store', connection: 'close' });
      res.end(http.STATUS_CODES[status]);
    }
    // Draining an incomplete upload after a local rejection must not keep a socket alive.
    req.on('error', () => {});
    if (state.draining || state.open >= state.maxOpen) { send(503); return; }
    state.open++;
    const id = randomUUID();
    const client = new AbortController();
    const onClose = () => { if (!res.writableFinished) client.abort(); };
    res.once('close', onClose);
    let waitTimer, phase = 'reading';
    try {
      if (!req.url.startsWith('/') || req.url.startsWith('//')) throw failure(400);
      const body = await readBody(req, state.maxBody, state.bodyMs);
      const headers = headersForHop(req.headers);
      if (body.length || req.headers['content-length'] !== undefined) headers['content-length'] = body.length;
      if (client.signal.aborted) return;
      const deadline = performance.now() + target.waitMs;
      waitTimer = setTimeout(() => send(503), target.waitMs);
      phase = 'waiting';
      let result = await queue.enqueue(target, id, {
        method: req.method, path: req.url, headers, body: body.toString('base64')
      });
      while (result.state === 'wait' && !client.signal.aborted && performance.now() < deadline) {
        await sleep(Math.min(10, deadline - performance.now()), undefined, { signal: client.signal });
        if (performance.now() >= deadline) break;
        result = await queue.claim(target, id);
      }
      clearTimeout(waitTimer);
      if (result.state === 'run') phase = 'reserved';
      if (result.state !== 'run' || client.signal.aborted || res.writableEnded || performance.now() >= deadline) {
        if (result.state !== 'wait' && result.state !== 'run') phase = 'done';
        throw failure(503);
      }
      // Once dispatched, transport failure cannot prove the bank stopped processing.
      phase = 'forwarding';
      await dispatch(result.payload, res, target, client.signal);
      phase = 'reserved';
    } catch (error) {
      send(error.status || 503);
    } finally {
      clearTimeout(waitTimer);
      res.off('close', onClose);
      try {
        if (phase === 'reserved') await queue.release(target, id);
        if (phase === 'waiting') await queue.cancel(target, id);
      } catch { /* Expiring leases and queue deadlines recover after a Valkey outage. */ }
      state.open--;
    }
  };
}

module.exports = { createHandler };
