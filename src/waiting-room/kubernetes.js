'use strict';

const https = require('node:https');
const { readFile } = require('node:fs/promises');
const { createHash } = require('node:crypto');
const { positive } = require('./valkey');

const config = {
  namespace: process.env.FRONTEND_NAMESPACE || 'frontend',
  stable: process.env.FRONTEND_STABLE_SERVICE || 'mak-app-active',
  canary: process.env.FRONTEND_CANARY_SERVICE || 'mak-app-preview',
  port: positive('FRONTEND_SERVICE_PORT', 80),
  route: process.env.UPSTREAM_HTTP_ROUTE_NAME || 'bank-frontend-upstreams',
};

async function kubeGet(path) {
  const directory = '/var/run/secrets/kubernetes.io/serviceaccount/';
  const [ca, token] = await Promise.all([readFile(directory + 'ca.crt'), readFile(directory + 'token','utf8')]);
  return new Promise((resolve, reject) => {
    const req = https.get({
      hostname: 'kubernetes.default.svc', path, ca, headers: { authorization: 'Bearer ' + token.trim() },
      signal: AbortSignal.timeout(3500),
    }, res => {
      if (res.statusCode !== 200) {
        res.resume();
        return reject(Error('Kubernetes HTTP ' + res.statusCode));
      }
      let body = '';
      res.setEncoding('utf8').on('data', chunk => { body += chunk; });
      res.on('error', reject).on('end', () => {
        try { resolve(JSON.parse(body)); } catch (err) { reject(err); }
      });
    });
    req.on('error', reject);
  });
}

function routeWeights(route, cfg) {
  const rules = route.spec?.rules;
  if (rules?.length !== 1 || !rules[0].backendRefs?.length) throw Error('Expected a single weighted HTTPRoute rule');
  const weights = { stable: 0, canary: 0 };
  for (const ref of rules[0].backendRefs) {
    const side = ['stable', 'canary'].find(side => cfg[side] === ref.name);
    const weight = ref.weight ?? 1;
    if (!side || ref.port !== cfg.port || (ref.namespace && ref.namespace !== cfg.namespace)
      || (ref.kind && ref.kind !== 'Service') || ref.group || !Number.isSafeInteger(weight) || weight < 0) {
      throw Error('Unexpected upstream reference');
    }
    weights[side] += weight;
  }
  if (!weights.stable && !weights.canary) throw Error('No positive upstream weight');
  return weights;
}

function podIds(slices) {
  const ids = new Set();
  for (const slice of slices) {
    for (const e of slice.endpoints) {
      if (e.conditions?.ready === true && !e.conditions.terminating && e.targetRef?.kind === 'Pod' && e.targetRef.uid) {
        ids.add(e.targetRef.uid);
      }
    }
  }
  return ids;
}
const readyPods = slices => podIds(slices).size;

function rolloutCapacity(weights, counts, perPod) {
  const total = weights.stable + weights.canary;
  return Math.min(...['stable','canary'].filter(side => weights[side])
    .map(side => Math.floor(counts[side] * perPod * total / weights[side])));
}

function selectService(weights, token) {
  const hash = createHash('sha256').update(token).digest().readUInt32BE();
  return hash / 2 ** 32 * (weights.stable + weights.canary) < weights.stable ? 'stable' : 'canary';
}

function createRoutes(cfg = config, get = kubeGet) {
  const ns = encodeURIComponent(cfg.namespace);
  const path = '/apis/gateway.networking.k8s.io/v1/namespaces/' + ns + '/httproutes/' + encodeURIComponent(cfg.route);
  let cached, inflight, until = 0;
  async function weights() {
    if (cached && Date.now() < until) return cached;
    if (!inflight) inflight = get(path).then(route => {
      cached = routeWeights(route, cfg);
      until = Date.now() + 2000;
      return cached;
    }).finally(() => { inflight = undefined; });
    return inflight;
  }
  async function endpoints(service) {
    const selector = encodeURIComponent('kubernetes.io/service-name=' + service);
    const list = await get('/apis/discovery.k8s.io/v1/namespaces/' + ns + '/endpointslices?labelSelector=' + selector);
    return podIds(list.items);
  }
  return {
    ready: weights,
    async target(token) {
      const side = selectService(await weights(), token);
      return new URL('http://' + cfg[side] + '.' + cfg.namespace + '.svc:' + cfg.port);
    },
    async capacity(perPod) {
      const [w, stable, canary] = await Promise.all([weights(), endpoints(cfg.stable), endpoints(cfg.canary)]);
      const unique = new Set([...(w.stable ? stable : []), ...(w.canary ? canary : [])]);
      return Math.min(unique.size * perPod, rolloutCapacity(w, { stable: stable.size, canary: canary.size }, perPod));
    },
  };
}
module.exports = { readyPods, rolloutCapacity, routeWeights, selectService, createRoutes };
