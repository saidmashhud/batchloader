export type BatchFn<K, V> = (keys: readonly K[]) => Promise<ReadonlyArray<V | Error>>;

export type CacheKeyFn<K> = (key: K) => unknown;

export interface CacheMap<C, V> {
  get(cacheKey: C): Promise<V> | undefined;
  set(cacheKey: C, value: Promise<V>): void;
  delete(cacheKey: C): void;
  clear(): void;
}

export interface CacheStore<V> {
  get(key: string): Promise<V | undefined>;
  set(key: string, value: V, ttlMs?: number): Promise<void>;
  delete(key: string): Promise<void>;
}

export interface BatchLoaderOptions<K, V> {
  maxBatchSize?: number;
  maxConcurrentBatches?: number;
  cache?: boolean;
  cacheKeyFn?: CacheKeyFn<K>;
  cacheMap?: CacheMap<unknown, V>;
  l2?: CacheStore<V>;
  l2TtlMs?: number;
  signal?: AbortSignal;
}

export type SettledResult<V> =
  | { status: "fulfilled"; value: V }
  | { status: "rejected"; reason: unknown };
