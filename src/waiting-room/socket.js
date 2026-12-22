'use strict';

const http = require('node:http');
const { positive, createClient, createStore, admissionChannel } = require('./valkey');
const { cookieTicket, validTicket, send, fail, cadence, ticketClient } = require('./http');

const waitingRoom = 'waiting';

function createSocketServer(tickets, subscriber, store) {
  const { Server } = require('socket.io');
  const server = http.createServer(async (req, res) => {
    if (req.method === 'GET' && req.url === '/metrics') {
      let metrics = '# TYPE waiting_room_socket_connections gauge\nwaiting_room_socket_connections ' + io.of('/').sockets.size + '\n';
      try {
        // Every replica reports the same shared count, so queries must take max, not sum, across pods.
        const users = Object.entries(await store.users()).map(([state, count]) => `waiting_room_users{state="${state}"} ${count}\n`);
        metrics += '# TYPE waiting_room_users gauge\n' + users.join('');
      } catch { /* Without Valkey only the shared count is missing. */ }
      return send(res, 200, metrics, 'text/plain; version=0.0.4; charset=utf-8');
    }
    if (req.method === 'GET' && req.url === '/ready') {
      try {
        if (!subscriberReady()) return fail(res);
        await tickets('ready');
        return send(res, 200, 'ok');
      } catch { return fail(res); }
    }
    return send(res, 404, 'Not found');
  });
  const io = new Server(server, {
    path: '/waiting-room/socket.io', transports: ['websocket'], maxHttpBufferSize: 4096,
    allowRequest(req, done) {
      try {
        const sameOrigin = !req.headers.origin || new URL(req.headers.origin).host === req.headers.host;
        done(null, Boolean(sameOrigin && cookieTicket(req.headers.cookie)));
      } catch { done(null, false); }
    },
  });
  let lastProgress;
  io.on('connection', async socket => {
    const token = cookieTicket(socket.handshake.headers.cookie);
    socket.join(token);
    try {
      const snapshot = await tickets('status', token);
      if (!socket.connected) return;
      socket.emit('status', { ...snapshot, retryMs: cadence(snapshot.position) });
      if (snapshot.state === 'queued') {
        socket.data.ticket = token;
        socket.join(waitingRoom);
        if (lastProgress !== undefined) socket.emit('progress', lastProgress);
      }
    } catch {
      if (socket.connected) socket.disconnect(true);
    }
  });
  repeat(12000, async () => {
    const processed = await store.queueProgress();
    if (processed === lastProgress) return;
    lastProgress = processed;
    io.to(waitingRoom).emit('progress', processed);
  });
  const heartbeatMs = Math.min(20000, Math.max(1, Math.floor(positive('QUEUE_TTL_MS', 90000) / 3)));
  repeat(heartbeatMs, async () => {
    const tokens = new Set();
    for (const socket of io.sockets.sockets.values()) {
      if (socket.rooms.has(waitingRoom)) tokens.add(socket.data.ticket);
    }
    const queued = [...tokens];
    for (let i = 0; i < queued.length; i += 256) {
      const stale = await store.heartbeat(queued.slice(i, i + 256));
      for (const token of stale) io.in(token).disconnectSockets(true);
    }
  });
  const subscriberReady = subscribeAdmissions(subscriber, io);
  return { server, io };

  function repeat(delay, run) {
    let running = false;
    const timer = setInterval(async () => {
      if (running) return;
      running = true;
      try {
        await run();
      } catch (error) {
        console.error('Waiting-room refresh failed', error.message);
      } finally {
        running = false;
      }
    }, delay);
    server.once('close', () => clearInterval(timer));
  }
}

function subscribeAdmissions(client, io) {
  let subscribed = false;
  client.on('close', () => { subscribed = false; });
  client.on('ready', () => {
    client.subscribe(admissionChannel).then(() => { subscribed = true; }).catch(error => {
      console.error('Admission channel subscription failed', error.message);
      // Restarting restores a failed initial subscription even if the Redis connection stayed healthy.
      process.exit(1);
    });
  });
  client.on('message', (channel, message) => {
    if (channel !== admissionChannel) return;
    const [token, time] = message.split(':');
    if (!validTicket(token) || !Number.isSafeInteger(Number(time))) return;
    io.to(token).emit('status', { state: 'reserved', position: 0, version: Number(time), retryMs: 2000 });
    io.in(token).socketsLeave(waitingRoom);
  });
  return () => subscribed && client.status === 'ready';
}

if (require.main === module) {
  const subscriber = createClient();
  const client = createClient();
  const { server, io } = createSocketServer(ticketClient(), subscriber, createStore(client));
  server.listen(positive('PORT', 8080));
  process.on('SIGTERM', () => { subscriber.disconnect(); client.disconnect(); io.close(); });
}
module.exports = { createSocketServer, subscribeAdmissions };
