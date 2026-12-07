'use strict';

const http = require('node:http');
const { positive, createClient, admissionChannel } = require('./valkey');
const { cookieTicket, validTicket, send, fail, cadence, ticketClient } = require('./http');

function createSocketServer(tickets, subscriber) {
  const { Server } = require('socket.io');
  const server = http.createServer(async (req, res) => {
    if (req.method === 'GET' && req.url === '/metrics') {
      return send(res, 200, '# TYPE waiting_room_socket_connections gauge\nwaiting_room_socket_connections ' + io.of('/').sockets.size + '\n',
        'text/plain; version=0.0.4; charset=utf-8');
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
  io.on('connection', socket => {
    const token = cookieTicket(socket.handshake.headers.cookie);
    socket.join(token);
    let timer;
    socket.on('disconnect', () => clearTimeout(timer));
    async function update() {
      try {
        const { state, position, version } = await tickets('status', token);
        if (!socket.connected) return;
        const retryMs = cadence(position);
        socket.emit('status', { state, position, version, retryMs });
        if (state === 'queued') timer = setTimeout(update, retryMs);
      } catch {
        if (socket.connected) socket.disconnect(true);
      }
    }
    update();
  });
  const subscriberReady = subscribeAdmissions(subscriber, io);
  return { server, io };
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
  });
  return () => subscribed && client.status === 'ready';
}

if (require.main === module) {
  const subscriber = createClient();
  const { server, io } = createSocketServer(ticketClient(), subscriber);
  server.listen(positive('PORT', 8080));
  process.on('SIGTERM', () => { subscriber.disconnect(); io.close(); });
}
module.exports = { createSocketServer, subscribeAdmissions };
