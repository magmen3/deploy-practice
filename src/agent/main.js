import { createServer } from 'node:http';
import { spawn } from 'node:child_process';
import os from 'node:os';
import {
  createLogger,
  findFreePort,
  httpError,
  httpJson,
  num,
  parseRange,
  readBody,
  sendJson,
  sleep,
  waitFor,
} from '../shared/util.js';

const config = {
  port: num(process.env.PORT, 7610),
  host: process.env.HOST || '0.0.0.0',
  nodeId: process.env.NODE_ID || `${os.hostname()}-${num(process.env.PORT, 7610)}`,
  publicUrl: (process.env.AGENT_PUBLIC_URL || '').replace(/\/+$/, ''),
  controllerUrl: (process.env.CONTROLLER_URL || '').replace(/\/+$/, ''),
  portRange: parseRange(process.env.PORT_RANGE || ''),
  healthIntervalMs: num(process.env.REPLICA_HEALTH_INTERVAL_MS, 2000),
  registerIntervalMs: num(process.env.REGISTER_INTERVAL_MS, 5000),
};

const log = createLogger(`agent:${config.nodeId}`);
const startedAt = Date.now();
const replicas = new Map();
let registered = false;

function pickAddress() {
  for (const entries of Object.values(os.networkInterfaces())) {
    for (const entry of entries || []) {
      if (!entry.internal && entry.family === 'IPv4') return entry.address;
    }
  }
  return '127.0.0.1';
}

function publicUrl() {
  return config.publicUrl || `http://${pickAddress()}:${config.port}`;
}

function logLines(replicaId, chunk, stream) {
  for (const line of String(chunk).split(/\r?\n/)) {
    if (!line.trim()) continue;
    if (stream === 'stderr') log.warn(`[${replicaId}] ${line}`);
    else log.info(`[${replicaId}] ${line}`);
  }
}

function runCommand(command, args) {
  return new Promise((resolve, reject) => {
    const child = spawn(command, args, { stdio: 'ignore' });
    child.once('error', reject);
    child.once('exit', (code) => resolve(code));
  });
}

async function replicaHealthy(rec) {
  try {
    await httpJson(`http://127.0.0.1:${rec.port}${rec.healthPath}`, { timeoutMs: 1000 });
    rec.lastError = null;
    return true;
  } catch (error) {
    return false;
  }
}

async function stopProcess(rec) {
  const child = rec.child;
  if (!child || child.exitCode !== null) return;
  try {
    child.kill('SIGTERM');
  } catch {
    // ignore
  }
  if (process.platform === 'win32') {
    await runCommand('taskkill', ['/pid', String(rec.pid), '/T', '/F']).catch(() => {});
    return;
  }
  try {
    process.kill(-rec.pid, 'SIGTERM');
  } catch {
    // ignore
  }
  await sleep(700);
  try {
    if (child.exitCode === null) process.kill(-rec.pid, 'SIGKILL');
  } catch {
    // ignore
  }
  await sleep(100);
}

async function createReplica(replicaId, service) {
  if (replicas.has(replicaId)) return replicas.get(replicaId);
  if (typeof replicaId !== 'string' || !/^[A-Za-z0-9._-]{1,64}$/.test(replicaId)) {
    throw httpError(400, 'invalid replicaId');
  }
  if (!service || typeof service.command !== 'string' || !service.command.trim()) {
    throw httpError(400, 'service.command is required');
  }

  const args = Array.isArray(service.args) ? service.args.map(String) : [];
  const range = config.portRange
    || (Array.isArray(service.portRange) && service.portRange.length === 2 ? service.portRange : [7100, 7199]);
  const used = new Set([...replicas.values()].map((rec) => rec.port).filter(Boolean));
  const port = await findFreePort(range[0], range[1], used);

  const env = {
    ...process.env,
    ...(service.env || {}),
    PORT: String(port),
    REPLICA_ID: replicaId,
    NODE_ID: config.nodeId,
    SERVICE_NAME: service.name || 'payload',
  };

  const child = spawn(service.command, args, {
    cwd: service.cwd || process.cwd(),
    env,
    stdio: ['ignore', 'pipe', 'pipe'],
    detached: process.platform !== 'win32',
  });

  const rec = {
    id: replicaId,
    state: 'starting',
    pid: child.pid,
    port,
    child,
    startedAt: new Date().toISOString(),
    exitCode: null,
    lastError: null,
    healthy: null,
    lastCheck: null,
    healthFails: 0,
    healthPath: service.healthPath || '/health',
    serviceName: service.name || 'payload',
  };
  replicas.set(replicaId, rec);

  child.stdout.on('data', (chunk) => logLines(replicaId, chunk, 'stdout'));
  child.stderr.on('data', (chunk) => logLines(replicaId, chunk, 'stderr'));
  child.on('error', (error) => {
    rec.state = 'failed';
    rec.lastError = error.message;
    log.warn(`replica ${replicaId} spawn error`, { error: error.message });
  });
  child.on('exit', (code, signal) => {
    rec.exitCode = code;
    if (rec.state !== 'stopping') rec.state = 'exited';
    rec.healthy = false;
    log.info(`replica ${replicaId} exited`, { code, signal, state: rec.state });
  });

  log.info(`replica ${replicaId} starting`, { port, command: service.command, args });
  try {
    await waitFor(async () => {
      if (rec.state !== 'starting') return false;
      return replicaHealthy(rec);
    }, { timeoutMs: num(service.readyTimeoutMs, 6000), intervalMs: 200, label: `replica ${replicaId} readiness` });
    rec.state = 'running';
    rec.healthy = true;
    rec.lastCheck = new Date().toISOString();
    log.info(`replica ${replicaId} ready`, { port });
  } catch (error) {
    rec.state = rec.state === 'starting' ? 'failed' : rec.state;
    rec.lastError = error.message;
    rec.healthy = false;
    log.warn(`replica ${replicaId} not ready`, { error: error.message });
    await stopProcess(rec);
    if (replicas.get(replicaId) === rec) replicas.delete(replicaId);
    throw httpError(502, `replica failed to start: ${error.message}`);
  }

  return rec;
}

async function deleteReplica(replicaId) {
  const rec = replicas.get(replicaId);
  if (!rec) return false;
  rec.state = 'stopping';
  replicas.delete(replicaId);
  await stopProcess(rec);
  log.info(`replica ${replicaId} deleted`);
  return true;
}

async function healthLoop() {
  for (const rec of [...replicas.values()]) {
    if (rec.state !== 'running' && rec.state !== 'unhealthy') continue;
    const ok = await replicaHealthy(rec);
    rec.healthy = ok;
    rec.lastCheck = new Date().toISOString();
    if (ok) {
      rec.healthFails = 0;
      if (rec.state === 'unhealthy') rec.state = 'running';
    } else {
      rec.healthFails += 1;
      if (rec.healthFails >= 3 && rec.state === 'running') {
        rec.state = 'unhealthy';
        rec.lastError = 'health check failed';
        log.warn(`replica ${rec.id} unhealthy`);
      }
    }
  }
}

function replicaView(rec) {
  return {
    id: rec.id,
    state: rec.state,
    pid: rec.pid,
    port: rec.port,
    startedAt: rec.startedAt,
    uptimeSec: Math.max(0, Math.round((Date.now() - Date.parse(rec.startedAt)) / 1000)),
    healthy: rec.healthy,
    exitCode: rec.exitCode,
    lastError: rec.lastError,
    service: rec.serviceName,
    lastCheck: rec.lastCheck,
  };
}

async function handleProxy(req, res, replicaId, suffix) {
  const rec = replicas.get(replicaId);
  if (!rec || !rec.port) {
    sendJson(res, 404, { error: 'replica not found', replicaId });
    return;
  }
  const hasBody = req.method !== 'GET' && req.method !== 'HEAD';
  const body = hasBody ? await readBody(req) : undefined;
  const headers = {};
  for (const key of ['content-type', 'accept', 'user-agent']) {
    if (req.headers[key]) headers[key] = req.headers[key];
  }
  try {
    const response = await fetch(`http://127.0.0.1:${rec.port}${suffix}`, {
      method: req.method,
      headers,
      body: hasBody ? body : undefined,
      signal: AbortSignal.timeout(15000),
    });
    const data = Buffer.from(await response.arrayBuffer());
    res.writeHead(response.status, {
      'content-type': response.headers.get('content-type') || 'application/octet-stream',
      'content-length': data.length,
      'x-lxp-replica': rec.id,
    });
    res.end(data);
  } catch (error) {
    sendJson(res, 502, { error: 'replica unreachable', replicaId, detail: error.message });
  }
}

async function registerWithController() {
  if (!config.controllerUrl) return;
  try {
    await httpJson(`${config.controllerUrl}/nodes`, {
      method: 'POST',
      body: { id: config.nodeId, url: publicUrl() },
      timeoutMs: 3000,
    });
    if (!registered) {
      registered = true;
      log.info('registered with controller', { url: publicUrl() });
    }
  } catch (error) {
    if (registered) log.warn('controller registration failed', { error: error.message });
    registered = false;
  }
}

const server = createServer(async (req, res) => {
  const rawUrl = req.url || '/';
  const pathname = rawUrl.split('?')[0];
  try {
    if (req.method === 'GET' && pathname === '/health') {
      sendJson(res, 200, {
        status: 'ok',
        nodeId: config.nodeId,
        url: publicUrl(),
        uptimeSec: Math.round((Date.now() - startedAt) / 1000),
        replicas: replicas.size,
      });
      return;
    }

    if (req.method === 'GET' && pathname === '/info') {
      sendJson(res, 200, {
        nodeId: config.nodeId,
        url: publicUrl(),
        uptimeSec: Math.round((Date.now() - startedAt) / 1000),
        controller: config.controllerUrl || null,
        portRange: config.portRange,
      });
      return;
    }

    if (req.method === 'GET' && pathname === '/replicas') {
      sendJson(res, 200, [...replicas.values()].map(replicaView));
      return;
    }

    if (req.method === 'POST' && pathname === '/replicas') {
      const body = JSON.parse((await readBody(req)).toString('utf8') || '{}');
      if (!body.replicaId) throw httpError(400, 'replicaId is required');
      const rec = await createReplica(body.replicaId, body.service);
      sendJson(res, 201, replicaView(rec));
      return;
    }

    const replicaMatch = pathname.match(/^\/replicas\/([^/]+)$/);
    if (replicaMatch && req.method === 'GET') {
      const rec = replicas.get(decodeURIComponent(replicaMatch[1]));
      if (!rec) {
        sendJson(res, 404, { error: 'replica not found' });
        return;
      }
      sendJson(res, 200, replicaView(rec));
      return;
    }

    if (replicaMatch && req.method === 'DELETE') {
      const removed = await deleteReplica(decodeURIComponent(replicaMatch[1]));
      sendJson(res, removed ? 200 : 404, { removed, replicaId: decodeURIComponent(replicaMatch[1]) });
      return;
    }

    if (pathname.startsWith('/proxy/')) {
      const rest = rawUrl.slice('/proxy/'.length);
      const slash = rest.search(/[/?]/);
      const id = slash === -1 ? rest : rest.slice(0, slash);
      const suffix = slash === -1 ? '/' : rest.slice(slash);
      await handleProxy(req, res, decodeURIComponent(id), suffix);
      return;
    }

    sendJson(res, 404, { error: 'not found', path: pathname });
  } catch (error) {
    const status = error.status || 500;
    log.warn('request failed', { method: req.method, path: pathname, error: error.message });
    sendJson(res, status, { error: error.message });
  }
});

const healthTimer = setInterval(() => { healthLoop().catch(() => {}); }, config.healthIntervalMs);
const registerTimer = setInterval(() => { registerWithController(); }, config.registerIntervalMs);

server.listen(config.port, config.host, () => {
  log.info('agent listening', {
    port: config.port,
    nodeId: config.nodeId,
    controller: config.controllerUrl || null,
    publicUrl: publicUrl(),
  });
  registerWithController();
});

async function shutdown(signal) {
  log.info('shutting down', { signal, replicas: replicas.size });
  clearInterval(healthTimer);
  clearInterval(registerTimer);
  await Promise.all([...replicas.values()].map((rec) => stopProcess(rec)));
  replicas.clear();
  server.close(() => process.exit(0));
  setTimeout(() => process.exit(0), 3000).unref();
}

process.on('SIGINT', () => shutdown('SIGINT'));
process.on('SIGTERM', () => shutdown('SIGTERM'));
