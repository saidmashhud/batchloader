import { pLimit, type Limiter } from "./limit.js";
import type {
  BatchFn,
  BatchLoaderOptions,
  CacheKeyFn,
  CacheMap,
  CacheStore,
  SettledResult,
} from "./types.js";

interface Pending<K, V> {
  key: K;
  resolve: (value: V) => void;
  reject: (reason: unknown) => void;
}

const identity = <K>(key: K): unknown => key;

export class BatchLoader<K, V> {
  private readonly batchFn: BatchFn<K, V>;
  private readonly maxBatchSize: number;
  private readonly cacheEnabled: boolean;
  private readonly cacheKeyFn: CacheKeyFn<K>;
  private readonly cache: CacheMap<unknown, V>;
  private readonly l2: CacheStore<V> | undefined;
  private readonly l2TtlMs: number | undefined;
  private readonly limiter: Limiter;
  private readonly signal: AbortSignal | undefined;

  private queue: Array<Pending<K, V>> = [];
  private scheduled = false;
  private readonly inflight = new Set<Pending<K, V>>();

  constructor(batchFn: BatchFn<K, V>, options: BatchLoaderOptions<K, V> = {}) {
    if (typeof batchFn !== "function") {
      throw new TypeError("batchFn must be a function");
    }
    this.batchFn = batchFn;
    this.maxBatchSize = options.maxBatchSize ?? Infinity;
    if (this.maxBatchSize < 1) {
      throw new TypeError("maxBatchSize must be >= 1");
    }
    this.cacheEnabled = options.cache ?? true;
    this.cacheKeyFn = options.cacheKeyFn ?? identity;
    this.cache = options.cacheMap ?? new DefaultCacheMap<V>();
    this.l2 = options.l2;
    this.l2TtlMs = options.l2TtlMs;
    this.limiter = pLimit(options.maxConcurrentBatches ?? Infinity);
    this.signal = options.signal;
    if (this.signal) {
      this.signal.addEventListener("abort", () => this.onAbort(), { once: true });
    }
  }

  load(key: K): Promise<V> {
    if (this.signal?.aborted) {
      return Promise.reject(abortError(this.signal));
    }

    const cacheKey = this.cacheKeyFn(key);
    if (this.cacheEnabled) {
      const cached = this.cache.get(cacheKey);
      if (cached !== undefined) return cached;
    }

    const promise = this.l2 ? this.loadViaL2(key, cacheKey) : this.enqueue(key);

    if (this.cacheEnabled) {
      this.cache.set(cacheKey, promise);
    }

    return promise;
  }

  private enqueue(key: K): Promise<V> {
    return new Promise<V>((resolve, reject) => {
      const pending: Pending<K, V> = { key, resolve, reject };
      this.inflight.add(pending);
      this.queue.push(pending);
      this.schedule();
    });
  }

  private async loadViaL2(key: K, cacheKey: unknown): Promise<V> {
    const store = this.l2!;
    const l2Key = String(cacheKey);
    const hit = await store.get(l2Key);
    if (hit !== undefined) return hit;

    const value = await this.enqueue(key);
    try {
      await store.set(l2Key, value, this.l2TtlMs);
    } catch {
      void 0;
    }
    return value;
  }

  loadMany(keys: readonly K[]): Promise<Array<SettledResult<V>>> {
    return Promise.all(
      keys.map((key) =>
        this.load(key).then(
          (value): SettledResult<V> => ({ status: "fulfilled", value }),
          (reason): SettledResult<V> => ({ status: "rejected", reason }),
        ),
      ),
    );
  }

  clear(key: K): this {
    const cacheKey = this.cacheKeyFn(key);
    this.cache.delete(cacheKey);
    if (this.l2) {
      void this.l2.delete(String(cacheKey)).catch(() => undefined);
    }
    return this;
  }

  clearAll(): this {
    this.cache.clear();
    return this;
  }

  prime(key: K, value: V): this {
    if (!this.cacheEnabled) return this;
    const cacheKey = this.cacheKeyFn(key);
    if (this.cache.get(cacheKey) === undefined) {
      this.cache.set(cacheKey, Promise.resolve(value));
    }
    return this;
  }

  private schedule(): void {
    if (this.scheduled) return;
    this.scheduled = true;
    queueMicrotask(() => {
      this.scheduled = false;
      this.dispatch();
    });
  }

  private dispatch(): void {
    const queue = this.queue;
    this.queue = [];
    if (queue.length === 0) return;

    for (let i = 0; i < queue.length; i += this.maxBatchSize) {
      const chunk = queue.slice(i, i + this.maxBatchSize);
      void this.limiter(() => this.runBatch(chunk));
    }
  }

  private async runBatch(chunk: Array<Pending<K, V>>): Promise<void> {
    if (this.signal?.aborted) {
      const err = abortError(this.signal);
      for (const item of chunk) this.fail(item, err);
      return;
    }

    const keys = chunk.map((item) => item.key);
    let results: ReadonlyArray<V | Error>;
    try {
      results = await this.batchFn(keys);
    } catch (error) {
      for (const item of chunk) this.fail(item, error);
      return;
    }

    if (!Array.isArray(results) || results.length !== chunk.length) {
      const error = new TypeError(
        `batchFn must resolve to an array of the same length as keys (got ${
          Array.isArray(results) ? results.length : typeof results
        }, expected ${chunk.length})`,
      );
      for (const item of chunk) this.fail(item, error);
      return;
    }

    for (let i = 0; i < chunk.length; i++) {
      const item = chunk[i]!;
      const value = results[i]!;
      if (value instanceof Error) {
        this.fail(item, value);
      } else {
        this.fulfil(item, value as V);
      }
    }
  }

  private fulfil(item: Pending<K, V>, value: V): void {
    if (!this.inflight.delete(item)) return;
    item.resolve(value);
  }

  private fail(item: Pending<K, V>, reason: unknown): void {
    if (!this.inflight.delete(item)) return;
    if (this.cacheEnabled) this.cache.delete(this.cacheKeyFn(item.key));
    item.reject(reason);
  }

  private onAbort(): void {
    const err = abortError(this.signal!);
    for (const item of [...this.inflight]) this.fail(item, err);
    this.queue = [];
  }
}

class DefaultCacheMap<V> implements CacheMap<unknown, V> {
  private readonly map = new Map<unknown, Promise<V>>();
  get(cacheKey: unknown): Promise<V> | undefined {
    return this.map.get(cacheKey);
  }
  set(cacheKey: unknown, value: Promise<V>): void {
    this.map.set(cacheKey, value);
  }
  delete(cacheKey: unknown): void {
    this.map.delete(cacheKey);
  }
  clear(): void {
    this.map.clear();
  }
}

function abortError(signal: AbortSignal): unknown {
  return signal.reason ?? new DOMException("The operation was aborted.", "AbortError");
}
