import { readFile } from 'node:fs/promises';

/**
 * Читает конфиг payload из файла или S3-совместимого хранилища.
 * Кеширует его в памяти контроллера и отдаёт агенту в каждом запросе на запуск.
 */
export class ConfigStore {
  constructor(source, { cacheMs = 10000, log } = {}) {
    this.source = source;
    this.cacheMs = cacheMs;
    this.log = log;
    this.cached = null;
    this.cachedAt = 0;
  }

  isRemote() {
    return /^https?:\/\//i.test(this.source);
  }

  async load() {
    if (this.cached && Date.now() - this.cachedAt < this.cacheMs) return this.cached;
    const raw = this.isRemote() ? await this.fetchRemote() : await readFile(this.source, 'utf8');
    let parsed;
    try {
      parsed = JSON.parse(raw);
    } catch (error) {
      throw new Error(`service config is not valid JSON (${this.source}): ${error.message}`);
    }
    this.validate(parsed);
    this.cached = parsed;
    this.cachedAt = Date.now();
    this.log?.info('service config loaded', {
      source: this.isRemote() ? 'remote' : 'file',
      name: parsed.name,
      command: parsed.command,
    });
    return parsed;
  }

  async fetchRemote() {
    const response = await fetch(this.source, { signal: AbortSignal.timeout(5000) });
    if (!response.ok) {
      throw new Error(`cannot fetch service config: HTTP ${response.status} ${this.source}`);
    }
    return response.text();
  }

  validate(config) {
    if (!config || typeof config !== 'object') throw new Error('service config must be an object');
    if (typeof config.command !== 'string' || !config.command.trim()) {
      throw new Error('service config: "command" is required');
    }
    if (config.args !== undefined && !Array.isArray(config.args)) {
      throw new Error('service config: "args" must be an array');
    }
    if (config.portRange !== undefined) {
      const range = config.portRange;
      if (!Array.isArray(range) || range.length !== 2 || !range.every(Number.isInteger) || range[0] > range[1]) {
        throw new Error('service config: "portRange" must be [start, end]');
      }
    }
    if (config.healthPath !== undefined && !String(config.healthPath).startsWith('/')) {
      throw new Error('service config: "healthPath" must start with "/"');
    }
  }
}
