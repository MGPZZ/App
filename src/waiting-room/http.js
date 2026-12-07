'use strict';

const { randomBytes } = require('node:crypto');
const cookieName = 'wr_ticket';
const validTicket = value => typeof value === 'string' && /^[A-Za-z0-9_-]{43}$/.test(value);
const newTicket = () => randomBytes(32).toString('base64url');

function cookieTicket(header = '') {
  const item = header.split(';').map(part => part.trim()).find(part => part.startsWith(cookieName + '='));
  const value = item?.slice(cookieName.length + 1);
  return validTicket(value) ? value : undefined;
}

function returnPath(value) {
  try {
    if (typeof value !== 'string' || value.length > 8192 || !value.startsWith('/')) return '/';
    const base = 'http://local.invalid';
    const url = new URL(value, base);
    const path = decodeURIComponent(url.pathname);
    const canonical = new URL(path, base);
    if (url.origin !== base || canonical.origin !== base || canonical.pathname.startsWith('//') ||
        /[\\\x00-\x1f\x7f]/.test(value + path) || /^\/waiting-room(?:\/|$)/i.test(canonical.pathname)) return '/';
    return url.pathname + url.search;
  } catch { return '/'; }
}

function send(res, code, content, type = 'text/plain; charset=utf-8') {
  res.writeHead(code, { 'content-type': type, 'cache-control': 'no-store', 'x-content-type-options': 'nosniff' });
  res.end(content);
}

function fail(res) {
  if (res.headersSent) { res.destroy(); return; }
  res.setHeader('Retry-After', '3');
  send(res, 503, '잠시 후 다시 시도해 주세요.');
}

const cadence = position => position <= 20 ? 2000 : position <= 200 ? 5000 : 12000;

function ticketClient() {
  const origin = process.env.TICKET_API_URL || 'http://waiting-room-ticket-api:8080';
  return async (op, token) => {
    const response = await fetch(new URL('/' + op, origin), {
      method: op === 'ready' ? 'GET' : 'POST',
      headers: token ? { 'x-waiting-room-ticket': token } : {},
      signal: AbortSignal.timeout(3000), redirect: 'error',
    });
    if (!response.ok) throw Error('Ticket API HTTP ' + response.status);
    return op === 'ready' ? response.text() : response.json();
  };
}

module.exports = { cookieName, validTicket, newTicket, cookieTicket, returnPath, send, fail, cadence, ticketClient };
