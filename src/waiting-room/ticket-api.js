'use strict';

const http = require('node:http');
const { createClient, createStore, positive } = require('./valkey');
const { validTicket, newTicket, send, fail } = require('./http');

function createTicketApi(store) {
  let requests = 0;
  return async (req, res) => {
    try {
      if (req.url === '/ready' && req.method === 'GET') {
        await store.ready();
        return send(res, 200, 'ok');
      }
      if (req.url === '/metrics' && req.method === 'GET') {
        return send(res, 200, '# TYPE waiting_room_ticket_requests_total counter\nwaiting_room_ticket_requests_total ' + requests + '\n', 'text/plain; version=0.0.4; charset=utf-8');
      }
      const op = { '/issue': 'issue', '/status': 'status', '/touch': 'touch', '/leave': 'leave' }[req.url];
      if (!op || req.method !== 'POST') return send(res, 404, 'Unknown operation');
      requests++;
      const token = op === 'issue' ? newTicket() : req.headers['x-waiting-room-ticket'];
      if (!validTicket(token)) return send(res, 400, 'Invalid ticket');
      const snapshot = await store[op](token);
      if (op === 'issue' && snapshot.state !== 'full') snapshot.ticket = token;
      return send(res, 200, JSON.stringify(snapshot), 'application/json');
    } catch { fail(res); }
  };
}

if (require.main === module) {
  const client = createClient();
  const server = http.createServer(createTicketApi(createStore(client)));
  server.listen(positive('PORT', 8080));
  process.on('SIGTERM', () => server.close(() => client.disconnect()));
}
module.exports = { createTicketApi };
