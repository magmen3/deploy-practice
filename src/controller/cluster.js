import { randomUUID } from 'node:crypto';
import { httpJson } from '../shared/util.js';

const ACTIVE_STATES = new Set(['running', 'starting']);
const BAD_STATES = new Set(['exited', 'failed', 'unhealthy', 'stopped']);

function nodeIdFromUrl(url) {
  try {
    const parsed = new URL(url);
    return parsed.port ? `${parsed.hostname}:${parsed.port}` : parsed.hostname;
  } catch {
    return url;
  }
}

/**
 * Кластер хранит ноды и реплики, размещает новые реплики, следит за здоровьем,
 * скейлит, балансирует и собирает /status.
 */
export class Cluster {
  constructor({ config, store, log }) {
    this.cfg = config;
    this.store = store;
    this.log = log;

    this.nodes = new Map();
    this.replicas = new Map();
    this.deleted = new Map();
    this.events = [];
    this.desired = config.defaultReplicas;
    this.generation = 0;
    this.seq = 0;
    this.startedAt = Date.now();

    this.serviceConfig = null;
    this.configError = null;

    this.autoscaling = config.autoscaling;
    this.lastScaleAt = 0;

    this.proxy = { total: 0, errors: 0, window: [], cursor: 0 };

    this.busy = false;
    this.timers = [];
    this.closed = false;
  }

  start() {
    for (const url of this.cfg.nodeUrls) this.addNode({ url });
    this.timers.push(setInterval(() => { this.reconcile(); }, this.cfg.reconcileMs));
    this.timers.push(setInterval(() => { this.autoscale(); }, this.cfg.autoscaleIntervalMs));
    this.reconcile();
    this.log.info('cluster started', {
      desired: this.desired,
      nodes: [...this.nodes.keys()],
      autoscaling: this.autoscaling,
    });
  }

  stop() {
    this.closed = true;
    for (const timer of this.timers) clearInterval(timer);
    this.timers = [];
  }

  addNode({ id, url }) {
    const normalized = String(url || '').replace(/\/+$/, '');
    if (!/^https?:\/\/[^/]+/i.test(normalized)) {
      const error = new Error(`invalid node url: ${url}`);
      error.status = 400;
      throw error;
    }
    let node = [...this.nodes.values()].find((item) => item.url === normalized);
    if (!node) {
      const nodeId = id || nodeIdFromUrl(normalized);
      node = { id: nodeId, url: normalized, state: 'unknown', lastSeen: null, misses: 0, addedAt: Date.now() };
      this.nodes.set(nodeId, node);
      this.event('node-added', { nodeId, url: normalized });
      return node;
    }
    if (id && node.id !== id) {
      const oldId = node.id;
      this.nodes.delete(oldId);
      node.id = id;
      this.nodes.set(id, node);
      for (const replica of this.replicas.values()) {
        if (replica.nodeId === oldId) replica.nodeId = id;
      }
      this.event('node-renamed', { from: oldId, to: id });
    }
    return node;
  }

  removeNode(id) {
    const node = this.nodes.get(id);
    if (!node) return false;
    let removed = 0;
    for (const replica of [...this.replicas.values()]) {
      if (replica.nodeId !== id) continue;
      this.replicas.delete(replica.id);
      removed += 1;
    }
    this.nodes.delete(id);
    this.event('node-removed', { nodeId: id, replicas: removed });
    return true;
  }

  event(type, data = {}) {
    const event = { ts: new Date().toISOString(), type, ...data };
    this.events.unshift(event);
    if (this.events.length > 50) this.events.length = 50;
    this.generation += 1;
    this.log.info(`event:${type}`, data);
  }

  setDesired(replicas, reason = 'manual') {
    const value = Number(replicas);
    if (!Number.isInteger(value) || value < 0 || value > this.cfg.maxReplicas) {
      const error = new Error(`replicas must be an integer between 0 and ${this.cfg.maxReplicas}`);
      error.status = 400;
      throw error;
    }
    this.desired = value;
    this.lastScaleAt = Date.now();
    this.event('desired-changed', { desired: value, reason });
  }

  setAutoscaling(enabled) {
    this.autoscaling = Boolean(enabled);
    this.lastScaleAt = Date.now();
    this.event('autoscaling-changed', { enabled: this.autoscaling });
  }

  countActive() {
    let total = 0;
    for (const replica of this.replicas.values()) if (ACTIVE_STATES.has(replica.state)) total += 1;
    return total;
  }

  runningByNode() {
    const counts = new Map();
    for (const node of this.nodes.values()) counts.set(node.id, 0);
    for (const replica of this.replicas.values()) {
      if (replica.state === 'running' && counts.has(replica.nodeId)) {
        counts.set(replica.nodeId, counts.get(replica.nodeId) + 1);
      }
    }
    return counts;
  }

  chooseNode() {
    const online = [...this.nodes.values()].filter((node) => node.state === 'online');
    if (!online.length) return null;
    const counts = this.runningByNode();
    const active = new Map(online.map((node) => [node.id, counts.get(node.id) || 0]));
    for (const replica of this.replicas.values()) {
      if (ACTIVE_STATES.has(replica.state) && active.has(replica.nodeId)) {
        active.set(replica.nodeId, active.get(replica.nodeId) + 1);
      }
    }
    online.sort((a, b) => active.get(a.id) - active.get(b.id) || String(a.id).localeCompare(String(b.id)));
    return online[0];
  }

  async createReplicaOn(node) {
    if (!this.serviceConfig) return null;
    const id = `rep-${String(++this.seq).padStart(3, '0')}-${randomUUID().slice(0, 4)}`;
    const record = {
      id,
      nodeId: node.id,
      state: 'starting',
      startedAt: Date.now(),
      discovered: false,
      port: null,
      healthy: null,
      lastError: null,
    };
    this.replicas.set(id, record);
    try {
      const result = await httpJson(`${node.url}/replicas`, {
        method: 'POST',
        body: { replicaId: id, service: this.serviceConfig },
        timeoutMs: Number(this.serviceConfig.readyTimeoutMs || 6000) + 4000,
      });
      const current = this.replicas.get(id);
      if (!current) return null;
      current.state = result.state || 'running';
      current.port = result.port ?? null;
      current.healthy = result.healthy ?? null;
      if (current.state === 'running') {
        this.event('replica-created', { replicaId: id, nodeId: node.id, port: current.port });
      } else {
        this.event('replica-start-failed', { replicaId: id, nodeId: node.id, state: current.state });
      }
      return current;
    } catch (error) {
      const current = this.replicas.get(id);
      if (current) {
        current.state = 'failed';
        current.lastError = error.message;
      }
      this.event('replica-create-error', { replicaId: id, nodeId: node.id, error: error.message });
      return null;
    }
  }

  async stopReplica(replica, reason) {
    if (!this.replicas.has(replica.id)) return;
    this.replicas.delete(replica.id);
    this.deleted.set(replica.id, Date.now());
    const node = this.nodes.get(replica.nodeId);
    if (node && node.state === 'online') {
      try {
        await httpJson(`${node.url}/replicas/${encodeURIComponent(replica.id)}`, { method: 'DELETE', timeoutMs: 5000 });
      } catch {
        // агент мог уже удалить реплику сам, это нормально
      }
    }
    this.event('replica-stopped', { replicaId: replica.id, nodeId: replica.nodeId, reason });
  }

  async probeAll() {
    const now = Date.now();
    await Promise.all([...this.nodes.values()].map(async (node) => {
      try {
        const [health, list] = await Promise.all([
          httpJson(`${node.url}/health`, { timeoutMs: this.cfg.healthTimeoutMs }),
          httpJson(`${node.url}/replicas`, { timeoutMs: this.cfg.healthTimeoutMs }),
        ]);
        if (node.state !== 'online') this.event('node-online', { nodeId: node.id, url: node.url });
        node.state = 'online';
        node.misses = 0;
        node.lastSeen = now;
        this.syncNode(node, Array.isArray(list) ? list : [], health);
      } catch (error) {
        node.misses += 1;
        if (node.misses >= this.cfg.failureThreshold && node.state !== 'offline') {
          node.state = 'offline';
          this.event('node-offline', { nodeId: node.id, misses: node.misses, error: error.message });
          for (const replica of [...this.replicas.values()]) {
            if (replica.nodeId !== node.id) continue;
            this.replicas.delete(replica.id);
            this.event('replica-evicted', { replicaId: replica.id, nodeId: node.id, reason: 'node-offline' });
          }
        }
      }
    }));
  }

  syncNode(node, list, health) {
    const seen = new Set(list.map((item) => item.id));
    for (const item of list) {
      if (this.deleted.has(item.id)) continue;
      let replica = this.replicas.get(item.id);
      if (!replica) {
        const startedAt = item.startedAt ? Date.parse(item.startedAt) : Date.now() - (item.uptimeSec || 0) * 1000;
        replica = {
          id: item.id,
          nodeId: node.id,
          state: item.state || 'running',
          startedAt: Number.isFinite(startedAt) ? startedAt : Date.now(),
          discovered: true,
          port: item.port || null,
          healthy: item.healthy ?? null,
          lastError: item.lastError || null,
        };
        this.replicas.set(item.id, replica);
        this.event('replica-discovered', { replicaId: item.id, nodeId: node.id, state: replica.state });
      } else {
        replica.nodeId = node.id;
        if (item.state) replica.state = item.state;
        if (item.port) replica.port = item.port;
        if (item.healthy !== undefined) replica.healthy = item.healthy;
        if (item.lastError) replica.lastError = item.lastError;
      }
    }
    for (const replica of [...this.replicas.values()]) {
      if (replica.nodeId !== node.id) continue;
      if (!seen.has(replica.id)) {
        this.replicas.delete(replica.id);
        this.event('replica-lost', { replicaId: replica.id, nodeId: node.id });
      }
    }
    node.replicaCount = Number(health?.replicas ?? list.length);
  }

  async syncConfig() {
    try {
      this.serviceConfig = await this.store.load();
      this.configError = null;
    } catch (error) {
      if (this.configError !== error.message) {
        this.configError = error.message;
        this.event('config-error', { error: error.message });
      }
    }
  }

  async cleanupUnhealthy() {
    let changed = false;
    for (const replica of [...this.replicas.values()]) {
      if (!BAD_STATES.has(replica.state)) continue;
      changed = true;
      this.event('replica-unhealthy', {
        replicaId: replica.id,
        nodeId: replica.nodeId,
        state: replica.state,
        error: replica.lastError || null,
      });
      await this.stopReplica(replica, `state-${replica.state}`);
    }
    return changed;
  }

  async enforceDesired() {
    let changed = false;
    const active = this.countActive();
    if (active < this.desired) {
      const need = this.desired - active;
      for (let index = 0; index < need; index += 1) {
        const node = this.chooseNode();
        if (!node) {
          this.event('no-online-nodes', { desired: this.desired });
          break;
        }
        if (!this.serviceConfig) {
          this.event('no-service-config', { desired: this.desired, error: this.configError });
          break;
        }
        const replica = await this.createReplicaOn(node);
        if (!replica) break;
        changed = true;
      }
    } else if (active > this.desired) {
      const excess = active - this.desired;
      const counts = this.runningByNode();
      const victims = [...this.replicas.values()]
        .filter((replica) => ACTIVE_STATES.has(replica.state))
        .sort((a, b) => (counts.get(b.nodeId) || 0) - (counts.get(a.nodeId) || 0) || b.startedAt - a.startedAt)
        .slice(0, excess);
      if (victims.length) {
        changed = true;
        await Promise.all(victims.map((replica) => this.stopReplica(replica, 'scale-down')));
      }
    }
    return changed;
  }

  async rebalance() {
    if (!this.cfg.rebalance || this.nodes.size < 2) return;
    const online = [...this.nodes.values()].filter((node) => node.state === 'online');
    if (online.length < 2) return;
    const counts = this.runningByNode();
    const pairs = online.map((node) => [node.id, counts.get(node.id) || 0]).sort((a, b) => b[1] - a[1]);
    const [maxId, maxCount] = pairs[0];
    const [minId, minCount] = pairs[pairs.length - 1];
    if (maxCount - minCount < 2) return;
    const victim = [...this.replicas.values()]
      .filter((replica) => replica.nodeId === maxId && replica.state === 'running')
      .sort((a, b) => a.startedAt - b.startedAt)[0];
    if (!victim) return;
    await this.stopReplica(victim, 'rebalance');
    const target = this.nodes.get(minId);
    if (target) await this.createReplicaOn(target);
  }

  async reconcile() {
    if (this.busy || this.closed) return;
    this.busy = true;
    try {
      await this.probeAll();
      await this.syncConfig();
      let changed = await this.cleanupUnhealthy();
      changed = (await this.enforceDesired()) || changed;
      if (!changed && this.countActive() === this.desired) await this.rebalance();
      const cutoff = Date.now() - 30000;
      for (const [id, ts] of this.deleted) if (ts < cutoff) this.deleted.delete(id);
    } catch (error) {
      this.log.error('reconcile failed', { error: error.message });
    } finally {
      this.busy = false;
    }
  }

  trimProxyWindow(now) {
    const cutoff = now - 5000;
    while (this.proxy.window.length && this.proxy.window[0] < cutoff) this.proxy.window.shift();
  }

  autoscale() {
    if (!this.autoscaling || this.closed) return;
    const now = Date.now();
    this.trimProxyWindow(now);
    if (now - this.lastScaleAt < this.cfg.cooldownMs) return;
    const rps = this.proxy.window.length / 5;
    const target = Math.max(
      this.cfg.minReplicas,
      Math.min(this.cfg.maxReplicas, Math.ceil(rps / this.cfg.rpsPerReplica)),
    );
    if (target === this.desired) return;
    this.desired = target;
    this.lastScaleAt = now;
    this.event('autoscale', { rps: Math.round(rps * 100) / 100, desired: target });
  }

  recordProxy(ok) {
    this.proxy.total += 1;
    if (!ok) this.proxy.errors += 1;
    this.proxy.window.push(Date.now());
  }

  proxyCandidates() {
    return [...this.replicas.values()].filter((replica) => {
      const node = this.nodes.get(replica.nodeId);
      return replica.state === 'running' && node && node.state === 'online';
    });
  }

  pickReplica() {
    const candidates = this.proxyCandidates();
    if (!candidates.length) return null;
    const replica = candidates[this.proxy.cursor % candidates.length];
    this.proxy.cursor += 1;
    return replica;
  }

  status() {
    const now = Date.now();
    this.trimProxyWindow(now);
    const replicas = [...this.replicas.values()]
      .map((replica) => ({
        id: replica.id,
        nodeId: replica.nodeId,
        state: replica.state,
        port: replica.port,
        discovered: Boolean(replica.discovered),
        startedAt: new Date(replica.startedAt).toISOString(),
        uptimeSec: Math.max(0, Math.round((now - replica.startedAt) / 1000)),
        healthy: replica.healthy ?? null,
        lastError: replica.lastError || null,
      }))
      .sort((a, b) => String(a.nodeId).localeCompare(String(b.nodeId)) || a.startedAt.localeCompare(b.startedAt));

    const nodes = [...this.nodes.values()]
      .map((node) => ({
        id: node.id,
        url: node.url,
        state: node.state,
        lastSeen: node.lastSeen ? new Date(node.lastSeen).toISOString() : null,
        replicas: replicas.filter((replica) => replica.nodeId === node.id && replica.state === 'running').length,
      }))
      .sort((a, b) => String(a.id).localeCompare(String(b.id)));

    const running = replicas.filter((replica) => replica.state === 'running').length;
    return {
      cluster: 'lxp-practice',
      service: this.serviceConfig?.name || this.cfg.serviceName,
      timestamp: new Date(now).toISOString(),
      generation: this.generation,
      desiredReplicas: this.desired,
      autoscaling: {
        enabled: this.autoscaling,
        min: this.cfg.minReplicas,
        max: this.cfg.maxReplicas,
        rpsPerReplica: this.cfg.rpsPerReplica,
        rps: Math.round((this.proxy.window.length / 5) * 100) / 100,
      },
      summary: {
        replicas: {
          total: replicas.length,
          running,
          desired: this.desired,
          starting: replicas.filter((replica) => replica.state === 'starting').length,
          unhealthy: replicas.filter((replica) => replica.state === 'unhealthy').length,
        },
        nodes: {
          total: nodes.length,
          online: nodes.filter((node) => node.state === 'online').length,
          offline: nodes.filter((node) => node.state !== 'online').length,
        },
        proxy: { total: this.proxy.total, errors: this.proxy.errors },
      },
      nodes,
      replicas,
      events: this.events.slice(0, 25),
    };
  }
}
