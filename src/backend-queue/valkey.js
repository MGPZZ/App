const Redis = require('ioredis');

function connect(env = process.env) {
  const host = env.REDIS_HOST || '127.0.0.1';
  const port = Number(env.REDIS_PORT || 6379);
  const opts = {
    tls: /^(true|1)$/i.test(env.REDIS_TLS || '') ? {} : undefined,
    enableOfflineQueue: false, autoResendUnfulfilledCommands: false,
    maxRetriesPerRequest: 0, connectTimeout: 3000, commandTimeout: 1000 };
  if (!/^(true|1)$/i.test(env.REDIS_CLUSTER || 'true')) return new Redis(port, host, opts);
  return new Redis.Cluster([{host, port}], {
    enableOfflineQueue: false, redisOptions: opts,
    // Keep the managed endpoint hostname for TLS certificate verification.
    dnsLookup: (address, callback) => callback(null, address)
  });
}

module.exports = { connect };
