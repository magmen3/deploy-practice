#!/usr/bin/env node
/**
 * Демонстрация работы кластера на одной машине:
 * контроллер + 3 агента + реплики сервиса полезной нагрузки.
 * Прогоняет все сценарии из задания и проверяет состояние через /status.
 */
import { spawn } from 'node:child_process';
import { readFile } from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { httpJson, sleep, waitFor } from '../src/shared/util.js';

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const CTRL_PORT = 7600;
const CTRL = `http://127.0.0.1:${CTRL_PORT}`;
const NODES = {
  'node-1': { port: 7611, range: '7100-7129' },
  'node-2': { port: 7612, range: '7130-7159' },
  'node-3': { port: 7613, range: '7160-7189' },
};

const children = new Map();
const verbose = process.env.DEMO_VERBOSE === '1';

function section(title) {
  console.log(`\n=== ${title} ===`);
}

function assert(condition, message) {
  if (!condition) throw new Error(`Проверка не пройдена: ${message}`);
}

function prefix(name, stream, chunk) {
  for (const line of String(chunk).split(/\r?\n/)) {
    if (line.trim()) stream.write(`[${name}] ${line}\n`);
  }
}

function startProcess(name, script, env) {
  const child = spawn(process.execPath, [path.join(root, script)], {
    cwd: root,
    env: { ...process.env, ...env },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  child.stdout.on('data', (chunk) => {
    if (verbose) prefix(name, process.stdout, chunk);
  });
  child.stderr.on('data', (chunk) => prefix(name, process.stderr, chunk));
  child.on('exit', (code, signal) => {
    if (verbose) console.log(`[${name}] процесс завершён (code=${code}, signal=${signal})`);
  });
  children.set(name, child);
  return child;
}

function startController() {
  return startProcess('controller', 'src/controller/main.js', {
    PORT: String(CTRL_PORT),
    HOST: '127.0.0.1',
    NODES: `http://127.0.0.1:${NODES['node-1'].port},http://127.0.0.1:${NODES['node-2'].port}`,
    DEFAULT_REPLICAS: '2',
    MIN_REPLICAS: '2',
    MAX_REPLICAS: '6',
    AUTOSCALING: '0',
    RPS_PER_REPLICA: '8',
    SCALE_COOLDOWN_MS: '2500',
    RECONCILE_MS: '700',
    AUTOSCALE_INTERVAL_MS: '1500',
    HEALTH_TIMEOUT_MS: '800',
    FAILURE_THRESHOLD: '2',
    REBALANCE: '1',
    SERVICE_CONFIG: path.join(root, 'configs/payload-service.json'),
  });
}

function startAgent(name) {
  const node = NODES[name];
  return startProcess(`agent-${name}`, 'src/agent/main.js', {
    PORT: String(node.port),
    HOST: '0.0.0.0',
    NODE_ID: name,
    AGENT_PUBLIC_URL: `http://127.0.0.1:${node.port}`,
    CONTROLLER_URL: CTRL,
    PORT_RANGE: node.range,
    REPLICA_HEALTH_INTERVAL_MS: '1500',
    REGISTER_INTERVAL_MS: '2000',
  });
}

function killPid(pid) {
  if (!pid) return;
  try {
    if (process.platform === 'win32') {
      spawn('taskkill', ['/pid', String(pid), '/T', '/F'], { stdio: 'ignore' });
    } else {
      process.kill(pid, 'SIGKILL');
    }
  } catch {
    // процесс мог уже завершиться
  }
}

async function stopChild(name) {
  const child = children.get(name);
  if (!child || child.exitCode !== null) return;
  if (process.platform === 'win32') {
    spawn('taskkill', ['/pid', String(child.pid), '/T', '/F'], { stdio: 'ignore' });
  } else {
    try {
      process.kill(-child.pid, 'SIGKILL');
    } catch {
      try {
        child.kill('SIGKILL');
      } catch {
        // ignore
      }
    }
  }
  await sleep(300);
}

async function stopAll() {
  for (const name of [...children.keys()].reverse()) {
    await stopChild(name);
  }
  children.clear();
}

async function killReplicas() {
  for (const node of Object.values(NODES)) {
    try {
      const list = await httpJson(`http://127.0.0.1:${node.port}/replicas`, { timeoutMs: 1000 });
      for (const replica of list) killPid(replica.pid);
    } catch {
      // агент уже недоступен
    }
  }
  await sleep(300);
}

async function status() {
  return httpJson(`${CTRL}/status`);
}

async function waitStatus(predicate, label, timeoutMs = 25000) {
  return waitFor(async () => {
    const current = await status();
    return (await predicate(current)) ? current : null;
  }, { timeoutMs, intervalMs: 400, label });
}

async function deploy(replicas) {
  return httpJson(`${CTRL}/deploy`, { method: 'POST', body: { replicas }, timeoutMs: 5000 });
}

function distribution(clusterStatus) {
  const counts = {};
  for (const replica of clusterStatus.replicas) {
    if (replica.state !== 'running') continue;
    counts[replica.nodeId] = (counts[replica.nodeId] || 0) + 1;
  }
  return counts;
}

function printStatus(clusterStatus, title) {
  const counts = distribution(clusterStatus);
  const nodes = clusterStatus.nodes.map((node) => `${node.id}:${node.state}/${counts[node.id] || 0}`).join(' ');
  console.log(`  ${title || 'status'}: desired=${clusterStatus.desiredReplicas} running=${clusterStatus.summary.replicas.running} | ноды: ${nodes}`);
  for (const replica of clusterStatus.replicas) {
    console.log(`    - ${replica.id} @ ${replica.nodeId} ${replica.state} uptime=${replica.uptimeSec}s${replica.discovered ? ' (discovered)' : ''}`);
  }
}

async function loadFor(concurrency, ms, durationMs) {
  let stop = false;
  const startedAt = Date.now();
  const workers = [];
  for (let index = 0; index < concurrency; index += 1) {
    workers.push((async () => {
      while (!stop) {
        try {
          await httpJson(`${CTRL}/work?ms=${ms}`, { timeoutMs: 5000 });
        } catch {
          await sleep(50);
        }
      }
    })());
  }
  return async () => {
    stop = true;
    await Promise.allSettled(workers);
    return Date.now() - startedAt;
  };
}

async function main() {
  section('Шаг 0. Запуск контроллера и двух нод, состояние по умолчанию');
  startController();
  startAgent('node-1');
  startAgent('node-2');
  await waitFor(() => httpJson(`${CTRL}/health`, { timeoutMs: 1000 }).catch(() => null), {
    timeoutMs: 15000, label: 'старт контроллера',
  });
  let clusterStatus = await waitStatus(
    (state) => state.summary.nodes.online === 2 && state.summary.replicas.running === 2,
    'кластер развернул 2 реплики по умолчанию',
  );
  printStatus(clusterStatus);
  assert(Object.values(distribution(clusterStatus)).every((count) => count === 1), 'по одной реплике на ноду');

  section('Шаг 1. Увеличение количества реплик до 4');
  await deploy(4);
  clusterStatus = await waitStatus(
    (state) => state.desiredReplicas === 4 && state.summary.replicas.running === 4,
    'масштабирование до 4 реплик',
  );
  printStatus(clusterStatus);
  const spread = Object.values(distribution(clusterStatus));
  assert(Math.max(...spread) - Math.min(...spread) <= 1, 'реплики распределены между нодами');

  section('Шаг 2. Уменьшение количества реплик до 2');
  await deploy(2);
  clusterStatus = await waitStatus(
    (state) => state.desiredReplicas === 2 && state.summary.replicas.running === 2,
    'масштабирование до 2 реплик',
  );
  printStatus(clusterStatus);

  section('Шаг 3. Аварийная остановка реплики сервиса полезной нагрузки');
  const victim = clusterStatus.replicas.find((replica) => replica.nodeId === 'node-1' && replica.state === 'running');
  assert(victim, 'на node-1 есть запущенная реплика');
  const agentOne = await httpJson(`http://127.0.0.1:${NODES['node-1'].port}/replicas`);
  const victimProcess = agentOne.find((replica) => replica.id === victim.id);
  assert(victimProcess && victimProcess.pid, 'агент знает PID реплики');
  console.log(`  убиваем процесс ${victim.id} (pid=${victimProcess.pid})`);
  killPid(victimProcess.pid);
  clusterStatus = await waitStatus(
    (state) => state.summary.replicas.running === 2
      && !state.replicas.some((replica) => replica.id === victim.id)
      && state.replicas.some((replica) => replica.id !== victim.id && replica.state === 'running'),
    'кластер поднял замену упавшей реплике',
  );
  printStatus(clusterStatus);
  const sawCrash = clusterStatus.events.some((event) => event.replicaId === victim.id
    && ['replica-unhealthy', 'replica-lost', 'replica-stopped'].includes(event.type));
  assert(sawCrash, 'падение реплики отражено в состоянии кластера');

  section('Шаг 4. Остановка хоста node-2 (агент и его реплики)');
  const nodeTwoReplicas = await httpJson(`http://127.0.0.1:${NODES['node-2'].port}/replicas`).catch(() => []);
  for (const replica of nodeTwoReplicas) killPid(replica.pid);
  await stopChild('agent-node-2');
  clusterStatus = await waitStatus(
    (state) => state.nodes.find((node) => node.id === 'node-2')?.state === 'offline'
      && state.summary.replicas.running === 2
      && state.replicas.every((replica) => replica.nodeId === 'node-1'),
    'нода node-2 недоступна, реплики перенесены на node-1',
  );
  printStatus(clusterStatus);
  assert(clusterStatus.nodes.find((node) => node.id === 'node-2').state === 'offline', 'node-2 помечена offline');

  section('Шаг 5. Ввод в эксплуатацию node-3 и масштабирование до 4');
  startAgent('node-3');
  clusterStatus = await waitStatus(
    (state) => state.nodes.find((node) => node.id === 'node-3')?.state === 'online',
    'node-3 подключилась и зарегистрировалась',
  );
  await deploy(4);
  clusterStatus = await waitStatus(
    (state) => state.summary.replicas.running === 4,
    'реплики развёрнуты на новой ноде',
  );
  printStatus(clusterStatus);
  const afterJoin = distribution(clusterStatus);
  assert((afterJoin['node-3'] || 0) >= 1, 'на новой ноде запущены реплики');
  assert(!(afterJoin['node-2'] > 0), 'на недоступной ноде реплик нет');

  section('Шаг 6. Обнаружение сервиса, запущенного в обход контроллера');
  await deploy(0);
  await waitStatus((state) => state.summary.replicas.running === 0, 'кластер остановил все реплики');
  const serviceConfig = JSON.parse(await readFile(path.join(root, 'configs/payload-service.json'), 'utf8'));
  await httpJson(`http://127.0.0.1:${NODES['node-3'].port}/replicas`, {
    method: 'POST',
    body: { replicaId: 'manual-777', service: serviceConfig },
    timeoutMs: 15000,
  });
  clusterStatus = await waitStatus(
    (state) => state.events.some((event) => event.type === 'replica-discovered' && event.replicaId === 'manual-777'),
    'контроллер обнаружил реплику на объявленном хосте',
    10000,
  );
  console.log('  контроллер обнаружил manual-777 и взял её под управление');
  await waitStatus((state) => state.summary.replicas.running === 0, 'лишняя реплика остановлена контроллером', 15000);

  section('Шаг 7. Автоматическое масштабирование под нагрузкой');
  await deploy(2);
  await waitStatus((state) => state.summary.replicas.running === 2, 'возврат к 2 репликам');
  await httpJson(`${CTRL}/autoscaling`, { method: 'POST', body: { enabled: true } });
  const stopLoad = await loadFor(6, 20, 8000);
  clusterStatus = await waitStatus(
    (state) => state.desiredReplicas >= 5 && state.summary.replicas.running >= 5,
    'автоскейлер увеличил количество реплик под нагрузкой',
    20000,
  );
  const peak = clusterStatus.desiredReplicas;
  printStatus(clusterStatus, `под нагрузкой (desired=${peak})`);
  assert(peak >= 5, 'под нагрузкой реплик стало больше');
  console.log('  снимаем нагрузку...');
  await stopLoad();
  clusterStatus = await waitStatus(
    (state) => state.desiredReplicas === 2 && state.summary.replicas.running === 2,
    'автоскейлер вернул количество реплик к минимуму',
    30000,
  );
  printStatus(clusterStatus);

  section('Шаг 8. Финальное состояние кластера (КСК)');
  clusterStatus = await status();
  printStatus(clusterStatus, 'final');
  console.log(`  событий в журнале: ${clusterStatus.events.length}`);
  for (const event of clusterStatus.events.slice(0, 8)) {
    console.log(`    - ${event.ts} ${event.type} ${JSON.stringify({ ...event, ts: undefined, type: undefined })}`);
  }

  console.log('\nГотово, все сценарии прошли.');
}

main()
  .catch((error) => {
    console.error(`\nДемонстрация прервана: ${error.message}`);
    process.exitCode = 1;
  })
  .finally(async () => {
    await killReplicas();
    await stopAll();
  });
