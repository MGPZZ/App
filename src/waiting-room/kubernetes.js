'use strict';

const https = require('node:https');
const { readFile } = require('node:fs/promises');
const { createHash } = require('node:crypto');
const { isIP } = require('node:net');
const { setTimeout: sleep } = require('node:timers/promises');
const { positive } = require('./valkey');

const config = {
  namespace: process.env.FRONTEND_NAMESPACE || 'frontend',
  stable: process.env.FRONTEND_STABLE_SERVICE || 'mak-app-active',
  canary: process.env.FRONTEND_CANARY_SERVICE || 'mak-app-preview',
  port: positive('FRONTEND_SERVICE_PORT', 80),
  route: process.env.UPSTREAM_HTTP_ROUTE_NAME || 'bank-frontend-upstreams',
  backendNamespace: process.env.BACKEND_NAMESPACE || 'backend',
};

async function kubeRequest(path, signal) {
  const directory = '/var/run/secrets/kubernetes.io/serviceaccount/';
  const [ca, token] = await Promise.all([readFile(directory + 'ca.crt'), readFile(directory + 'token','utf8')]);
  return new Promise((resolve, reject) => {
    const req = https.get({
      hostname: 'kubernetes.default.svc', path, ca, headers: { authorization: 'Bearer ' + token.trim() },
      signal,
    }, res => {
      if (res.statusCode !== 200) {
        res.resume();
        return reject(Error('Kubernetes HTTP ' + res.statusCode));
      }
      resolve(res.setEncoding('utf8'));
    });
    req.on('error', reject);
  });
}

async function kubeGet(path, signal) {
  const timeout = AbortSignal.timeout(3500);
  const response = await kubeRequest(path, signal ? AbortSignal.any([signal, timeout]) : timeout);
  let body = '';
  for await (const chunk of response) body += chunk;
  return JSON.parse(body);
}

async function kubeWatch(path, onEvent, signal) {
  const response = await kubeRequest(path, AbortSignal.any([signal, AbortSignal.timeout(310000)]));
  let pending = '';
  for await (const chunk of response) {
    pending += chunk;
    let end;
    while ((end = pending.indexOf('\n')) !== -1) {
      const line = pending.slice(0, end).trim();
      pending = pending.slice(end + 1);
      if (line) onEvent(JSON.parse(line));
    }
  }
  if (pending.trim()) onEvent(JSON.parse(pending));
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

function isReadyPod(endpoint) {
  return endpoint.conditions?.ready === true && !endpoint.conditions.terminating
    && endpoint.targetRef?.kind === 'Pod' && Boolean(endpoint.targetRef.name);
}

function readyPodNames(slices) {
  const names = new Set();
  for (const slice of slices) {
    for (const e of slice.endpoints) {
      if (isReadyPod(e)) names.add(e.targetRef.name);
    }
  }
  return [...names];
}

function endpointSlicesPath(namespace, selector) {
  return '/apis/discovery.k8s.io/v1/namespaces/' + encodeURIComponent(namespace) + '/endpointslices?'
    + new URLSearchParams({ labelSelector: selector });
}

const serviceLabel = 'kubernetes.io/service-name';

function createEndpointWatch(cfg = config, get = kubeGet, watch = kubeWatch) {
  const services = new Set(cfg.services || [cfg.stable, cfg.canary]);
  const path = endpointSlicesPath(cfg.namespace, serviceLabel + ' in (' + [...services].join(',') + ')');
  let slices = new Map();
  let targets = new Map();

  function updateTargets() {
    const ready = new Map([...services].map(service => [service, new Map()]));
    const unavailable = new Set();
    for (const slice of slices.values()) {
      const candidates = ready.get(slice.metadata.labels?.[serviceLabel]);
      const ports = slice.ports?.filter(port => !port.protocol || port.protocol === 'TCP');
      const port = ports?.length === 1 ? ports[0].port : undefined;
      if (!candidates || !Number.isInteger(port) || port < 1 || port > 65535) continue;
      for (const endpoint of slice.endpoints) {
        const id = endpoint.targetRef?.uid || endpoint.targetRef?.name;
        if (!id) continue;
        if (!isReadyPod(endpoint)) {
          unavailable.add(id);
          continue;
        }
        const address = endpoint.addresses.find(address => isIP(address));
        if (!address) continue;
        const host = isIP(address) === 6 ? '[' + address + ']' : address;
        if (!candidates.has(id)) candidates.set(id, { id, url: new URL('http://' + host + ':' + port) });
      }
    }
    targets = new Map([...ready].map(([service, candidates]) => [
      service, [...candidates.values()].filter(target => !unavailable.has(target.id)),
    ]));
  }

  function update(event) {
    if (event.type === 'ERROR') throw Error('EndpointSlice watch: ' + (event.object?.message || event.object?.code));
    if (event.type === 'BOOKMARK') return;
    const name = event.object.metadata.name;
    if (event.type === 'DELETED') slices.delete(name);
    if (event.type === 'ADDED' || event.type === 'MODIFIED') slices.set(name, event.object);
    updateTargets();
  }

  return {
    targets: service => targets.get(service) || [],
    async run(signal) {
      let delay = 1000;
      while (!signal.aborted) {
        try {
          const list = await get(path, signal);
          const resourceVersion = list.metadata?.resourceVersion;
          if (!resourceVersion) throw Error('Missing EndpointSlice list resourceVersion');
          slices = new Map(list.items.map(slice => [slice.metadata.name, slice]));
          updateTargets();
          const query = new URLSearchParams({ watch: 'true', resourceVersion, timeoutSeconds: '300' });
          await watch(path + '&' + query, update, signal);
          delay = 1000;
        } catch (error) {
          slices.clear();
          updateTargets();
          if (signal.aborted) break;
          console.warn('EndpointSlice watch reconnecting:', error.message);
        }
        if (!signal.aborted) await sleep(delay, undefined, { signal }).catch(() => {});
        delay = Math.min(delay * 2, 10000);
      }
    },
  };
}

function createLeastRequests(endpointWatch) {
  const active = new Map();
  const nextIndex = new Map();
  return service => {
    const candidates = endpointWatch.targets(service);
    if (!candidates.length) throw Error('No ready endpoints for ' + service);
    const start = (nextIndex.get(service) || 0) % candidates.length;
    let bestIndex = start;
    let lowest = active.get(candidates[start].id) || 0;
    for (let offset = 1; offset < candidates.length && lowest > 0; offset++) {
      const index = (start + offset) % candidates.length;
      const requests = active.get(candidates[index].id) || 0;
      if (requests < lowest) {
        bestIndex = index;
        lowest = requests;
      }
    }
    nextIndex.set(service, (bestIndex + 1) % candidates.length);
    const { id, url } = candidates[bestIndex];
    active.set(id, lowest + 1);
    let released = false;
    return {
      url,
      release() {
        if (released) return;
        released = true;
        const count = active.get(id);
        if (count > 1) active.set(id, count - 1);
        else active.delete(id);
      },
    };
  };
}

function selectService(weights, token) {
  const hash = createHash('sha256').update(token).digest().readUInt32BE();
  return hash / 2 ** 32 * (weights.stable + weights.canary) < weights.stable ? 'stable' : 'canary';
}

function createRoutes(cfg = config, get = kubeGet, endpointWatch) {
  const ns = encodeURIComponent(cfg.namespace);
  const path = '/apis/gateway.networking.k8s.io/v1/namespaces/' + ns + '/httproutes/' + encodeURIComponent(cfg.route);
  let cached, inflight, until = 0;
  const claim = endpointWatch && createLeastRequests(endpointWatch);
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
    const list = await get(endpointSlicesPath(cfg.namespace, serviceLabel + '=' + service));
    return readyPodNames(list.items);
  }
  return {
    async ready() {
      const current = await weights();
      if (endpointWatch && !Object.entries(current).some(([side, weight]) => weight > 0 && endpointWatch.targets(cfg[side]).length)) {
        throw Error('No ready bank frontend endpoints');
      }
      return current;
    },
    async target(token) {
      const side = selectService(await weights(), token);
      return claim(cfg[side]);
    },
    async readyBackendPods(services) {
      const { items } = await get(endpointSlicesPath(cfg.backendNamespace, serviceLabel + ' in (' + services.join(',') + ')'));
      return Object.fromEntries(services.map(service => [
        service, readyPodNames(items.filter(slice => slice.metadata.labels[serviceLabel] === service)).length,
      ]));
    },
    async admissionTargets() {
      const w = await weights();
      return Promise.all(Object.entries(w).filter(([, weight]) => weight > 0).map(async ([side, weight]) => ({
        weight,
        pods: await endpoints(cfg[side]),
      })));
    },
  };
}
module.exports = { routeWeights, selectService, createRoutes, createEndpointWatch, createLeastRequests };
