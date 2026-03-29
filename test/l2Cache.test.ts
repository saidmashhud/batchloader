import { describe, expect, it, vi } from "vitest";
import { BatchLoader } from "../src/index.js";
import type { CacheStore } from "../src/index.js";

const tick = () => new Promise<void>((r) => setTimeout(r, 0));
const identityBatch = <K>(keys: readonly K[]): Promise<K[]> =>
  Promise.resolve([...keys]);

interface SetCall<V> {
  key: string;
  value: V;
  ttlMs: number | undefined;
}

class FakeStore<V> implements CacheStore<V> {
  readonly map = new Map<string, V>();
  readonly setCalls: Array<SetCall<V>> = [];
  readonly getCalls: string[] = [];
  readonly deleteCalls: string[] = [];

  async get(key: string): Promise<V | undefined> {
    this.getCalls.push(key);
    return this.map.get(key);
  }

  async set(key: string, value: V, ttlMs?: number): Promise<void> {
    this.setCalls.push({ key, value, ttlMs });
    this.map.set(key, value);
  }

  async delete(key: string): Promise<void> {
    this.deleteCalls.push(key);
    this.map.delete(key);
  }
}

describe("BatchLoader L2 cache", () => {
  it("returns an L2 hit without calling batchFn", async () => {
    const batchFn = vi.fn(identityBatch<number>);
    const l2 = new FakeStore<number>();
    l2.map.set("5", 555);
    const loader = new BatchLoader(batchFn, { l2 });

    const value = await loader.load(5);

    expect(value).toBe(555);
    expect(batchFn).not.toHaveBeenCalled();
  });

  it("populates L2 on a miss after running batchFn once", async () => {
    const batchFn = vi.fn(identityBatch<number>);
    const l2 = new FakeStore<number>();
    const loader = new BatchLoader(batchFn, { l2 });

    const value = await loader.load(7);

    expect(value).toBe(7);
    expect(batchFn).toHaveBeenCalledTimes(1);
    expect(l2.map.get("7")).toBe(7);
    expect(l2.setCalls).toHaveLength(1);
  });

  it("hits L1 on a later tick and does not touch L2 again", async () => {
    const batchFn = vi.fn(identityBatch<number>);
    const l2 = new FakeStore<number>();
    const loader = new BatchLoader(batchFn, { l2 });

    await loader.load(3);
    await tick();
    const gets = l2.getCalls.length;
    const second = await loader.load(3);

    expect(second).toBe(3);
    expect(batchFn).toHaveBeenCalledTimes(1);
    expect(l2.getCalls.length).toBe(gets);
  });

  it("clear(key) evicts from L2", async () => {
    const batchFn = vi.fn(identityBatch<number>);
    const l2 = new FakeStore<number>();
    const loader = new BatchLoader(batchFn, { l2 });

    await loader.load(9);
    expect(l2.map.has("9")).toBe(true);

    loader.clear(9);
    await tick();

    expect(l2.deleteCalls).toContain("9");
    expect(l2.map.has("9")).toBe(false);
  });

  it("passes l2TtlMs through to store.set", async () => {
    const batchFn = vi.fn(identityBatch<number>);
    const l2 = new FakeStore<number>();
    const loader = new BatchLoader(batchFn, { l2, l2TtlMs: 1500 });

    await loader.load(1);

    expect(l2.setCalls[0]?.ttlMs).toBe(1500);
  });
});
