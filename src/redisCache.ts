import type { Redis } from "ioredis";
import type { CacheStore } from "./types.js";

export interface RedisCacheOptions<V> {
  client: Redis;
  prefix?: string;
  serialize?: (value: V) => string;
  deserialize?: (raw: string) => V;
}

export class RedisCache<V> implements CacheStore<V> {
  private readonly client: Redis;
  private readonly prefix: string;
  private readonly serialize: (value: V) => string;
  private readonly deserialize: (raw: string) => V;

  constructor(options: RedisCacheOptions<V>) {
    this.client = options.client;
    this.prefix = options.prefix ?? "";
    this.serialize = options.serialize ?? ((value) => JSON.stringify(value));
    this.deserialize = options.deserialize ?? ((raw) => JSON.parse(raw) as V);
  }

  async get(key: string): Promise<V | undefined> {
    const raw = await this.client.get(this.prefix + key);
    if (raw === null) return undefined;
    return this.deserialize(raw);
  }

  async set(key: string, value: V, ttlMs?: number): Promise<void> {
    const payload = this.serialize(value);
    if (ttlMs !== undefined) {
      await this.client.set(this.prefix + key, payload, "PX", ttlMs);
    } else {
      await this.client.set(this.prefix + key, payload);
    }
  }

  async delete(key: string): Promise<void> {
    await this.client.del(this.prefix + key);
  }
}
