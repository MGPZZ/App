'use strict';

const http = require('node:http');
const { createRoutes } = require('./kubernetes');
const { positive } = require('./valkey');
const { cookieName, cookieTicket, returnPath, send, fail, ticketClient } = require('./http');

const admitted = state => state === 'active' || state === 'reserved';

// Connection may name additional hop-by-hop fields on either side.
function endToEnd(headers) {
  const result = { ...headers };
  for (const name of ['connection','keep-alive','proxy-authenticate','proxy-authorization','te',
    'trailer','transfer-encoding','upgrade','proxy-connection', ...(headers.connection || '').toLowerCase().split(',')]) {
    delete result[name.trim()];
  }
  return result;
}

function proxy(req, res, target, secure) {
  const headers = endToEnd(req.headers);
  const bankCookies = (headers.cookie || '').split(';').map(c => c.trim()).filter(c => c && !c.startsWith(cookieName + '='));
  if (bankCookies.length) headers.cookie = bankCookies.join('; ');
  else delete headers.cookie;
  headers.host = req.headers.host;
  headers['x-forwarded-host'] = req.headers.host;
  headers['x-forwarded-proto'] = secure ? 'https' : 'http';
  delete headers.forwarded;
  const upstream = http.request(target, { method: req.method, headers, path: req.url }, incoming => {
    const outgoing = endToEnd(incoming.headers);
    // Bank builds absolute redirects using its configured scheme, which defaults to HTTP.
    if (secure && typeof outgoing.location === 'string' && outgoing.location.startsWith('http://')) {
      try {
        const location = new URL(outgoing.location);
        if (location.host === new URL('https://' + headers.host).host && !location.username && !location.password) {
          location.protocol = 'https:';
          outgoing.location = location.href;
        }
      } catch { /* Forward the original Location when it is not a URL. */ }
    }
    const cookie = res.getHeader('set-cookie');
    const bank = (outgoing['set-cookie'] || []).filter(c => !c.startsWith(cookieName + '='));
    if (cookie || bank.length) outgoing['set-cookie'] = [...(cookie ? [cookie] : []), ...bank];
    else delete outgoing['set-cookie'];
    res.writeHead(incoming.statusCode, outgoing);
    incoming.on('error', () => res.destroy());
    incoming.pipe(res);
  });
  upstream.setTimeout(15000, () => upstream.destroy(Error('Bank upstream timeout')));
  upstream.on('error', () => fail(res));
  res.on('close', () => { if (!res.writableFinished) upstream.destroy(); });
  req.on('error', () => upstream.destroy());
  req.pipe(upstream);
}

function createAdmissionGateway({ tickets, routes, settings = {} }) {
  const secure = settings.secureCookie ?? true;
  return async (req, res) => {
    try {
      if (!req.url.startsWith('/') || req.url.startsWith('//')) return send(res, 400, 'Invalid path');
      const url = new URL(req.url, 'http://local.invalid');
      if (url.pathname === '/ready') {
        await Promise.all([tickets('ready'), routes.ready()]);
        return send(res, 200, 'ok');
      }
      if (url.pathname === '/waiting-room' || url.pathname.startsWith('/waiting-room/')) {
        return send(res, 404, 'Unknown path');
      }

      let token = cookieTicket(req.headers.cookie);
      let snapshot = token ? await tickets('touch', token) : { state: 'missing' };
      if (snapshot.state === 'missing') {
        snapshot = await tickets('issue');
        if (snapshot.ticket) {
          token = snapshot.ticket;
          res.setHeader('set-cookie', cookieName + '=' + token + '; Path=/; HttpOnly; SameSite=Lax' + (secure ? '; Secure' : ''));
        }
        if (admitted(snapshot.state)) snapshot = await tickets('touch', token);
      }
      if (snapshot.state === 'full') {
        res.setHeader('Retry-After', '10');
        return send(res, 429, '대기열이 가득 찼습니다. 잠시 후 다시 시도해 주세요.');
      }
      if (admitted(snapshot.state)) return proxy(req, res, await routes.target(token), secure);
      if (snapshot.state !== 'queued') return fail(res);
      if (req.method !== 'GET') {
        res.setHeader('retry-after', '5');
        return send(res, 429, '요청이 전송되지 않았습니다. 대기실에서 입장한 후 다시 제출해 주세요.');
      }
      res.setHeader('location', '/waiting-room?return=' + encodeURIComponent(returnPath(req.url)));
      return send(res, 303, '');
    } catch { return fail(res); }
  };
}

if (require.main === module) {
  const server = http.createServer(createAdmissionGateway({
    tickets: ticketClient(), routes: createRoutes(),
    settings: { secureCookie: process.env.SECURE_COOKIE !== 'false' },
  }));
  server.listen(positive('PORT', 8080));
}
module.exports = { createAdmissionGateway };
