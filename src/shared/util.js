import net from 'node:net';
import { setTimeout as delay } from 'node:timers/promises';

export const sleep = (ms) => delay(ms);

export function num(value, fallback) {
  const n = Number(value);
  return Number.isFinite(n) ? n : fallback;
}

export function parseRange(text) {
  const match = String(text ?? '').match(/^\s*(\d{2,5})\s*-\s*(\d{2,5})\s*$/);
  if (!match) return null;
  const start = Number(match[1]);
  const end = Number(match[2]);
  return start <= end ? [start, end] : null;
}

export function nowIso() {
  return new Date().toISOString();
}

export function createLogger(scope) {
  const write = (level, message, extra) => {
    let suffix = '';
    if (extra !== undefined) {
      try {
        suffix = ` ${JSON.stringify(extra)}`;
      } catch {
        suffix = ` ${String(extra)}`;
      }
    }
    console.log(`${nowIso()} ${level.padEnd(5)} [${scope}] ${message}${suffix}`);
  };
  return {
    info: (message, extra) => write('INFO', message, extra),
    warn: (message, extra) => write('WARN', message, extra),
    error: (message, extra) => write('ERROR', message, extra),
  };
}

export function httpError(status, message) {
  const error = new Error(message);
  error.status = status;
  return error;
}

export async function httpJson(url, options = {}) {
  const { method = 'GET', body, headers = {}, timeoutMs = 3000 } = options;
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  timer.unref?.();
  try {
    const response = await fetch(url, {
      method,
      headers: {
        accept: 'application/json',
        ...(body === undefined ? {} : { 'content-type': 'application/json' }),
        ...headers,
      },
      body: body === undefined ? undefined : JSON.stringify(body),
      signal: controller.signal,
    });
    const text = await response.text();
    let data = text;
    try {
      data = text ? JSON.parse(text) : null;
    } catch {
      // keep raw text
    }
    if (!response.ok) {
      const error = new Error(`HTTP ${response.status} ${method} ${url}`);
      error.status = response.status;
      error.data = data;
      throw error;
    }
    return data;
  } catch (error) {
    if (error.name === 'AbortError') {
      throw new Error(`timeout after ${timeoutMs} ms: ${method} ${url}`);
    }
    throw error;
  } finally {
    clearTimeout(timer);
  }
}

export function readBody(req, limitBytes = 2 * 1024 * 1024) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    let size = 0;
    req.on('data', (chunk) => {
      size += chunk.length;
      if (size > limitBytes) {
        reject(httpError(413, 'request body too large'));
        req.destroy();
        return;
      }
      chunks.push(chunk);
    });
    req.on('end', () => resolve(Buffer.concat(chunks)));
    req.on('error', reject);
  });
}

export function sendJson(res, status, data) {
  const body = JSON.stringify(data, null, 2);
  res.writeHead(status, {
    'content-type': 'application/json; charset=utf-8',
    'content-length': Buffer.byteLength(body),
  });
  res.end(body);
}

export async function waitFor(check, { timeoutMs = 15000, intervalMs = 250, label = 'condition' } = {}) {
  const startedAt = Date.now();
  let lastError;
  while (Date.now() - startedAt < timeoutMs) {
    try {
      const value = await check();
      if (value) return value;
    } catch (error) {
      lastError = error;
    }
    await sleep(intervalMs);
  }
  const reason = lastError ? `: ${lastError.message}` : '';
  throw new Error(`timeout waiting for ${label} (${timeoutMs} ms)${reason}`);
}

export function isPortFree(port, host = '127.0.0.1') {
  return new Promise((resolve) => {
    const server = net.createServer();
    server.unref();
    server.once('error', () => resolve(false));
    server.once('listening', () => server.close(() => resolve(true)));
    server.listen(port, host);
  });
}

export async function findFreePort(start, end, used = new Set()) {
  for (let port = start; port <= end; port += 1) {
    if (used.has(port)) continue;
    if (await isPortFree(port)) return port;
  }
  throw new Error(`no free port in range ${start}-${end}`);
}
