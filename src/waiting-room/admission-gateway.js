'use strict';

const http = require('node:http');
const { createRoutes, createEndpointWatch, createLeastRequests } = require('./kubernetes');
const { createClient, createStore, positive } = require('./valkey');
const { cookieName, cookieTicket, returnPath, send, fail, ticketClient } = require('./http');

const admitted = state => state === 'active' || state === 'reserved';

// Pause new admissions only while at least slowPercent of the responses in the last windowMs were slow,
// so slow logins alone do not close the gate; it is a brake for when most of the bank stalls.
// A request still running at slowResponseMs counts as slow.
function createResponseDelayTracker(pauseAdmissions, slowResponseMs, recoveryMs,
  { windowMs = 10000, minSamples = 20, slowPercent = 50, now = Date.now } = {}) {
  const renewalMs = Math.max(1, Math.min(1000, Math.floor(recoveryMs / 3)));
  const samples = [];
  let slowSamples = 0;
  let lastPause = -Infinity;

  function record(slow) {
    const time = now();
    samples.push([time, slow]);
    if (slow) slowSamples += 1;
    while (samples[0][0] <= time - windowMs) if (samples.shift()[1]) slowSamples -= 1;
    if (samples.length < minSamples || slowSamples * 100 < samples.length * slowPercent) return;
    if (time - lastPause < renewalMs) return;
    lastPause = time;
    pauseAdmissions(recoveryMs).catch(error => console.error('Unable to pause new admissions:', error.message));
  }

  return () => {
    let recorded = false;
    const timeout = setTimeout(() => {
      recorded = true;
      record(true);
    }, slowResponseMs).unref();
    return () => {
      clearTimeout(timeout);
      if (recorded) return;
      recorded = true;
      record(false);
    };
  };
}

// Connection may name additional hop-by-hop fields on either side.
function endToEnd(headers) {
  const result = { ...headers };
  for (const name of ['connection','keep-alive','proxy-authenticate','proxy-authorization','te',
    'trailer','transfer-encoding','upgrade','proxy-connection', ...(headers.connection || '').toLowerCase().split(',')]) {
    delete result[name.trim()];
  }
  return result;
}

function forward(req, res, target, { headers, path, trackResponse, updateResponseHeaders }) {
  let responseStarted = false;
  let stopTracking;
  const upstream = http.request(target, { method: req.method, headers, path }, incoming => {
    responseStarted = true;
    stopTracking?.();
    const outgoing = endToEnd(incoming.headers);
    updateResponseHeaders?.(outgoing);
    res.writeHead(incoming.statusCode, outgoing);
    incoming.on('error', () => res.destroy());
    incoming.pipe(res);
  });
  upstream.once('finish', () => {
    if (!responseStarted) stopTracking = trackResponse?.();
  });
  upstream.once('close', () => stopTracking?.());
  upstream.setTimeout(15000, () => upstream.destroy(Error('Bank upstream timeout')));
  upstream.on('error', () => fail(res));
  res.on('close', () => { if (!res.writableFinished) upstream.destroy(); });
  req.on('error', () => upstream.destroy());
  req.pipe(upstream);
}

function proxyFrontend(req, res, target, secure, trackResponse) {
  const headers = endToEnd(req.headers);
  const bankCookies = (headers.cookie || '').split(';').map(c => c.trim()).filter(c => c && !c.startsWith(cookieName + '='));
  if (bankCookies.length) headers.cookie = bankCookies.join('; ');
  else delete headers.cookie;
  headers.host = req.headers.host;
  headers['x-forwarded-host'] = req.headers.host;
  headers['x-forwarded-proto'] = secure ? 'https' : 'http';
  delete headers.forwarded;
  const updateResponseHeaders = outgoing => {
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
  };
  return forward(req, res, target, { headers, path: req.url, trackResponse, updateResponseHeaders });
}

function trackRequest(res, release) {
  if (res.destroyed || res.writableEnded) {
    release();
    return false;
  }
  res.once('finish', release);
  res.once('close', release);
  return true;
}

function createBackendGateway(services, endpoints) {
  const allowed = new Set(services);
  const claim = createLeastRequests(endpoints);
  return (req, res) => {
    try {
      const match = /^\/backends\/([a-z][a-z0-9-]{0,62})(\/.*)$/.exec(req.url);
      if (!match || !allowed.has(match[1])) return send(res, 404, 'Unknown backend');
      const [, service, path] = match;
      if (path.startsWith('//')) return send(res, 400, 'Invalid path');
      const { url: target, release } = claim(service);
      if (!trackRequest(res, release)) return;
      const headers = endToEnd(req.headers);
      delete headers.host;
      return forward(req, res, target, { headers, path });
    } catch { return fail(res); }
  };
}

function createAdmissionGateway({ tickets, routes, trackResponse, settings = {} }) {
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
      const op = req.method === 'POST' && url.pathname === '/logout' ? 'leave' : 'touch';
      let snapshot = token ? await tickets(op, token) : { state: 'missing' };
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
      if (admitted(snapshot.state)) {
        const { url: target, release } = await routes.target(token);
        if (!trackRequest(res, release)) return;
        return proxyFrontend(req, res, target, secure, trackResponse);
      }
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
  const controller = new AbortController();
  const endpoints = createEndpointWatch();
  const client = createClient();
  const store = createStore(client);
  const trackResponse = createResponseDelayTracker(store.pauseAdmissions,
    positive('ADMISSION_SLOW_RESPONSE_MS', 1500), positive('ADMISSION_RECOVERY_MS', 5000));
  const server = http.createServer(createAdmissionGateway({
    tickets: ticketClient(), routes: createRoutes(undefined, undefined, endpoints), trackResponse,
    settings: { secureCookie: process.env.SECURE_COOKIE !== 'false' },
  }));
  server.listen(positive('PORT', 8080));
  endpoints.run(controller.signal);
  const services = (process.env.BACKEND_SERVICES || '').split(',').filter(Boolean);
  let backendServer;
  if (services.length) {
    const backendEndpoints = createEndpointWatch({ namespace: process.env.BACKEND_NAMESPACE || 'backend', services });
    backendServer = http.createServer(createBackendGateway(services, backendEndpoints));
    backendServer.listen(positive('BACKEND_ROUTER_PORT', 8087));
    backendEndpoints.run(controller.signal);
  }
  const stop = () => {
    controller.abort();
    backendServer?.close();
    server.close(() => client.disconnect());
  };
  process.once('SIGTERM', stop);
  process.once('SIGINT', stop);
}
module.exports = { createAdmissionGateway, createBackendGateway, createResponseDelayTracker };
