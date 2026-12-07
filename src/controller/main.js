import { createServer } from 'node:http';
import { createLogger, httpJson, num, readBody, sendJson } from '../shared/util.js';
import { ConfigStore } from './config-store.js';
import { Cluster } from './cluster.js';

const log = createLogger('controller');

const config = {
  port: num(process.env.PORT, 7600),
  host: process.env.HOST || '0.0.0.0',
  nodeUrls: (process.env.NODES || '')
    .split(',')
    .map((url) => url.trim())
    .filter(Boolean),
  serviceName: process.env.SERVICE_NAME || 'payload',
  serviceConfigSource: process.env.SERVICE_CONFIG || './configs/payload-service.json',
  defaultReplicas: num(process.env.DEFAULT_REPLICAS, 2),
  minReplicas: num(process.env.MIN_REPLICAS, 1),
  maxReplicas: num(process.env.MAX_REPLICAS, 8),
  autoscaling: (process.env.AUTOSCALING || '0') === '1',
  rpsPerReplica: num(process.env.RPS_PER_REPLICA, 8),
  cooldownMs: num(process.env.SCALE_COOLDOWN_MS, 5000),
  reconcileMs: num(process.env.RECONCILE_MS, 1000),
  autoscaleIntervalMs: num(process.env.AUTOSCALE_INTERVAL_MS, 2000),
  healthTimeoutMs: num(process.env.HEALTH_TIMEOUT_MS, 1500),
  failureThreshold: num(process.env.FAILURE_THRESHOLD, 3),
  rebalance: (process.env.REBALANCE || '1') === '1',
};

const store = new ConfigStore(config.serviceConfigSource, { log });
const cluster = new Cluster({ config, store, log });
const startedAt = Date.now();

async function readJsonBody(req) {
  const raw = await readBody(req);
  if (!raw.length) return {};
  try {
    return JSON.parse(raw.toString('utf8'));
  } catch {
    const error = new Error('body must be valid JSON');
    error.status = 400;
    throw error;
  }
}

function forwardHeaders(headers) {
  const result = {};
  for (const key of ['content-type', 'accept', 'user-agent']) {
    if (headers[key]) result[key] = headers[key];
  }
  return result;
}

async function proxyRequest(req, res, body) {
  const hasBody = req.method !== 'GET' && req.method !== 'HEAD';
  let lastError = null;
  for (let attempt = 0; attempt < 2; attempt += 1) {
    const replica = cluster.pickReplica();
    if (!replica) break;
    const node = cluster.nodes.get(replica.nodeId);
    if (!node) continue;
    try {
      const response = await fetch(`${node.url}/proxy/${encodeURIComponent(replica.id)}${req.url}`, {
        method: req.method,
        headers: forwardHeaders(req.headers),
        body: hasBody ? body : undefined,
        signal: AbortSignal.timeout(15000),
      });
      const data = Buffer.from(await response.arrayBuffer());
      cluster.recordProxy(response.ok);
      res.writeHead(response.status, {
        'content-type': response.headers.get('content-type') || 'application/octet-stream',
        'content-length': data.length,
        'x-lxp-replica': replica.id,
        'x-lxp-node': replica.nodeId,
      });
      res.end(data);
      return;
    } catch (error) {
      cluster.recordProxy(false);
      lastError = error;
    }
  }
  sendJson(res, 503, {
    error: 'no healthy replicas available',
    desiredReplicas: cluster.desired,
    detail: lastError ? lastError.message : null,
  });
}

const server = createServer(async (req, res) => {
  const url = new URL(req.url || '/', `http://127.0.0.1:${config.port}`);
  const pathname = url.pathname;

  try {
    if (req.method === 'GET' && pathname === '/health') {
      sendJson(res, 200, { status: 'ok', service: 'controller', uptimeSec: Math.round((Date.now() - startedAt) / 1000) });
      return;
    }

    if (req.method === 'GET' && pathname === '/status') {
      sendJson(res, 200, cluster.status());
      return;
    }

    if (req.method === 'POST' && (pathname === '/deploy' || pathname === '/scale')) {
      const body = await readJsonBody(req);
      const replicas = body.replicas ?? body.desiredReplicas;
      cluster.setDesired(replicas, body.reason || 'deploy');
      sendJson(res, 200, cluster.status());
      return;
    }

    if (req.method === 'GET' && pathname === '/nodes') {
      sendJson(res, 200, [...cluster.nodes.values()]);
      return;
    }

    if (req.method === 'POST' && pathname === '/nodes') {
      const body = await readJsonBody(req);
      if (!body.url) {
        const error = new Error('node url is required');
        error.status = 400;
        throw error;
      }
      const node = cluster.addNode({ id: body.id, url: body.url });
      sendJson(res, 201, node);
      return;
    }

    const nodeMatch = pathname.match(/^\/nodes\/([^/]+)$/);
    if (nodeMatch && req.method === 'DELETE') {
      const removed = cluster.removeNode(decodeURIComponent(nodeMatch[1]));
      sendJson(res, removed ? 200 : 404, { removed, nodeId: decodeURIComponent(nodeMatch[1]) });
      return;
    }

    if (req.method === 'GET' && pathname === '/events') {
      sendJson(res, 200, cluster.events);
      return;
    }

    if (req.method === 'GET' && pathname === '/config') {
      const service = cluster.serviceConfig;
      sendJson(res, 200, {
        source: config.serviceConfigSource,
        available: Boolean(service),
        error: cluster.configError,
        service: service
          ? {
              name: service.name,
              command: service.command,
              args: service.args || [],
              portRange: service.portRange || null,
              healthPath: service.healthPath || '/health',
              readyTimeoutMs: service.readyTimeoutMs || 6000,
            }
          : null,
      });
      return;
    }

    if (req.method === 'GET' && pathname === '/metrics') {
      cluster.trimProxyWindow(Date.now());
      sendJson(res, 200, {
        rps: Math.round((cluster.proxy.window.length / 5) * 100) / 100,
        proxyRequests: cluster.proxy.total,
        proxyErrors: cluster.proxy.errors,
        desiredReplicas: cluster.desired,
        autoscaling: cluster.autoscaling,
      });
      return;
    }

    if (req.method === 'POST' && pathname === '/autoscaling') {
      const body = await readJsonBody(req);
      cluster.setAutoscaling(Boolean(body.enabled));
      sendJson(res, 200, cluster.status());
      return;
    }

    if (req.method === 'GET' && (pathname === '/' || pathname === '/info')) {
      sendJson(res, 200, {
        service: 'deployment-controller',
        endpoints: [
          'GET /status',
          'POST /deploy {"replicas":N}',
          'POST /scale {"replicas":N}',
          'GET /nodes',
          'POST /nodes {"id":"node-3","url":"http://10.0.0.12:7610"}',
          'DELETE /nodes/:id',
          'GET /events',
          'GET /metrics',
          'POST /autoscaling {"enabled":true}',
          'ANY /*: проксирование на живую реплику payload',
        ],
        example: 'curl -s http://127.0.0.1:7600/work?ms=50',
      });
      return;
    }

    if (pathname === '/favicon.ico') {
      res.writeHead(204).end();
      return;
    }

    const hasBody = req.method !== 'GET' && req.method !== 'HEAD';
    const body = hasBody ? await readBody(req) : undefined;
    await proxyRequest(req, res, body);
  } catch (error) {
    const status = error.status || 500;
    if (status >= 500) log.error('request failed', { method: req.method, path: pathname, error: error.message });
    sendJson(res, status, { error: error.message });
  }
});

async function main() {
  try {
    await store.load();
  } catch (error) {
    log.error('service config is not available at startup', { source: config.serviceConfigSource, error: error.message });
  }
  cluster.start();
  server.listen(config.port, config.host, () => {
    log.info('controller listening', {
      port: config.port,
      nodes: config.nodeUrls,
      defaultReplicas: config.defaultReplicas,
      autoscaling: config.autoscaling,
      serviceConfig: config.serviceConfigSource,
    });
  });
}

function shutdown(signal) {
  log.info('shutting down', { signal });
  cluster.stop();
  server.close(() => process.exit(0));
  setTimeout(() => process.exit(0), 3000).unref();
}

process.on('SIGINT', () => shutdown('SIGINT'));
process.on('SIGTERM', () => shutdown('SIGTERM'));

main().catch((error) => {
  log.error('controller failed to start', { error: error.stack || error.message });
  process.exit(1);
});
