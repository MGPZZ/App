'use strict';

const http = require('node:http');
const { readFileSync } = require('node:fs');
const { join } = require('node:path');
const { positive } = require('./valkey');
const { cookieTicket, returnPath, send, fail, cadence, ticketClient } = require('./http');

const page = readFileSync(join(__dirname, 'public/index.html'));
const script = readFileSync(join(__dirname, 'public/waiting.js'));
function createFrontend({ tickets }) {
  return async (req, res) => {
    try {
      if (!req.url.startsWith('/') || req.url.startsWith('//')) return send(res, 400, 'Invalid path');
      const url = new URL(req.url, 'http://local.invalid');
      if (url.pathname === '/ready') {
        await tickets('ready');
        return send(res, 200, 'ok');
      }
      if (url.pathname === '/waiting-room/waiting.js' && req.method === 'GET') {
        return send(res, 200, script, 'application/javascript; charset=utf-8');
      }
      const waiting = url.pathname === '/waiting-room' || url.pathname === '/waiting-room/';
      const status = url.pathname === '/waiting-room/status';
      if (!waiting && !status) return send(res, 404, 'Unknown path');
      if (req.method !== 'GET') return send(res, 405, 'Method not allowed');
      const token = cookieTicket(req.headers.cookie);
      const snapshot = token ? await tickets('status', token) : { state: 'missing' };
      const { state, position } = snapshot;
      if (status) {
        return send(res, 200, JSON.stringify({ ...snapshot, retryMs: cadence(position) }), 'application/json');
      }
      if (['missing', 'active', 'reserved'].includes(state)) {
        res.setHeader('location', returnPath(url.searchParams.get('return')));
        return send(res, 303, '');
      }
      if (state !== 'queued') return fail(res);
      res.setHeader('content-security-policy', "default-src 'self'; script-src 'self'; style-src 'unsafe-inline'; connect-src 'self' wss:; frame-ancestors 'none'; base-uri 'none'");
      return send(res, 200, page, 'text/html; charset=utf-8');
    } catch { return fail(res); }
  };
}

if (require.main === module) {
  const server = http.createServer(createFrontend({ tickets: ticketClient() }));
  server.listen(positive('PORT', 8080));
}
module.exports = { createFrontend };
