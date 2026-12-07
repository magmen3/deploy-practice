import { createServer } from 'node:http';
import { createLogger, num, sendJson } from '../shared/util.js';

const replicaId = process.env.REPLICA_ID || `local-${process.env.PORT || 0}`;
const nodeId = process.env.NODE_ID || 'local';
const log = createLogger(`payload:${replicaId}`);

const config = {
  port: num(process.env.PORT, 7100),
  host: process.env.HOST || '127.0.0.1',
  workMs: num(process.env.WORK_MS, 0),
};

const startedAt = Date.now();
const stats = {
  requestsTotal: 0,
  errors: 0,
  active: 0,
  window: [],
  latencySum: 0,
  latencyCount: 0,
  lastCpu: process.cpuUsage(),
  lastCpuAt: Date.now(),
};

function burnCpu(ms) {
  const end = Date.now() + ms;
  let acc = 0;
  while (Date.now() < end) acc += Math.sqrt(acc + 1);
  return acc;
}

// немного фоновой нагрузки, чтобы реплика не простаивала
if (config.workMs > 0) {
  const timer = setInterval(() => burnCpu(config.workMs), Math.max(config.workMs * 5, 50));
  timer.unref();
}

function trimWindow(now) {
  const cutoff = now - 5000;
  while (stats.window.length && stats.window[0] < cutoff) stats.window.shift();
}

function collectMetrics() {
  const now = Date.now();
  trimWindow(now);
  const cpu = process.cpuUsage(stats.lastCpu);
  const elapsedMs = Math.max(1, now - stats.lastCpuAt);
  const cpuPercent = Math.min(100, Math.round(((cpu.user + cpu.system) / 1000 / elapsedMs) * 100));
  stats.lastCpu = process.cpuUsage();
  stats.lastCpuAt = now;
  const rps = stats.window.length / 5;
  const latencyAvgMs = stats.latencyCount
    ? Math.round((stats.latencySum / stats.latencyCount) * 100) / 100
    : 0;
  return {
    replicaId,
    nodeId,
    uptimeSec: Math.round((now - startedAt) / 1000),
    requestsTotal: stats.requestsTotal,
    activeRequests: stats.active,
    rps: Math.round(rps * 100) / 100,
    latencyAvgMs,
    cpuPercent,
    loadScore: Math.min(1, Math.round((stats.active / 8 + rps / 80 + cpuPercent / 100) * 100) / 100),
  };
}

const server = createServer(async (req, res) => {
  const url = new URL(req.url || '/', `http://127.0.0.1:${config.port}`);
  try {
    if (req.method === 'GET' && url.pathname === '/health') {
      sendJson(res, 200, { status: 'ok', replicaId, nodeId, uptimeSec: Math.round((Date.now() - startedAt) / 1000) });
      return;
    }

    if (req.method === 'GET' && url.pathname === '/metrics') {
      sendJson(res, 200, collectMetrics());
      return;
    }

    if (req.method === 'GET' && url.pathname === '/work') {
      const ms = Math.min(1000, Math.max(0, num(url.searchParams.get('ms'), 25)));
      const started = Date.now();
      stats.active += 1;
      stats.requestsTotal += 1;
      stats.window.push(started);
      try {
        burnCpu(ms);
        sendJson(res, 200, { ok: true, replicaId, nodeId, ms });
      } finally {
        stats.active -= 1;
        stats.latencySum += Date.now() - started;
        stats.latencyCount += 1;
      }
      return;
    }

    if (req.method === 'GET' && (url.pathname === '/' || url.pathname === '/info')) {
      sendJson(res, 200, {
        service: 'payload',
        replicaId,
        nodeId,
        uptimeSec: Math.round((Date.now() - startedAt) / 1000),
        endpoints: ['/health', '/metrics', '/work?ms=50'],
      });
      return;
    }

    sendJson(res, 404, { error: 'not found', path: url.pathname });
  } catch (error) {
    stats.errors += 1;
    sendJson(res, 500, { error: error.message });
  }
});

server.listen(config.port, config.host, () => {
  log.info('payload replica started', { port: config.port, host: config.host, nodeId });
});

function shutdown(signal) {
  log.info('shutting down', { signal });
  server.close(() => process.exit(0));
  setTimeout(() => process.exit(0), 2000).unref();
}

process.on('SIGINT', () => shutdown('SIGINT'));
process.on('SIGTERM', () => shutdown('SIGTERM'));
