import { describe, expect, it, vi } from "vitest";
import { BatchLoader } from "../src/index.js";

const tick = () => new Promise<void>((r) => setTimeout(r, 0));
const identityBatch = <K>(keys: readonly K[]): Promise<K[]> =>
  Promise.resolve([...keys]);

describe("BatchLoader batching", () => {
  it("coalesces loads in one tick into a single batchFn call", async () => {
    const batchFn = vi.fn(identityBatch<number>);
    const loader = new BatchLoader(batchFn);

    const results = await Promise.all([loader.load(1), loader.load(2), loader.load(3)]);

    expect(results).toEqual([1, 2, 3]);
    expect(batchFn).toHaveBeenCalledTimes(1);
    expect(batchFn).toHaveBeenCalledWith([1, 2, 3]);
  });

  it("loads across ticks produce multiple batches", async () => {
    const batchFn = vi.fn(identityBatch<number>);
    const loader = new BatchLoader(batchFn, { cache: false });

    await loader.load(1);
    await loader.load(2);

    expect(batchFn).toHaveBeenCalledTimes(2);
    expect(batchFn).toHaveBeenNthCalledWith(1, [1]);
    expect(batchFn).toHaveBeenNthCalledWith(2, [2]);
  });

  it("splits oversized batches by maxBatchSize", async () => {
    const batchFn = vi.fn(identityBatch<number>);
    const loader = new BatchLoader(batchFn, { maxBatchSize: 2 });

    const keys = [1, 2, 3, 4, 5];
    const results = await Promise.all(keys.map((k) => loader.load(k)));

    expect(results).toEqual(keys);
    expect(batchFn).toHaveBeenCalledTimes(3);
    expect(batchFn.mock.calls.map((c) => c[0])).toEqual([[1, 2], [3, 4], [5]]);
  });
});

describe("BatchLoader dedup and cache", () => {
  it("deduplicates the same key within a tick", async () => {
    const batchFn = vi.fn(identityBatch<number>);
    const loader = new BatchLoader(batchFn);

    const [a, b] = await Promise.all([loader.load(7), loader.load(7)]);

    expect(a).toBe(7);
    expect(b).toBe(7);
    expect(batchFn).toHaveBeenCalledTimes(1);
    expect(batchFn).toHaveBeenCalledWith([7]);
  });

  it("memoizes resolved values across ticks", async () => {
    const batchFn = vi.fn(identityBatch<number>);
    const loader = new BatchLoader(batchFn);

    await loader.load(5);
    await loader.load(5);

    expect(batchFn).toHaveBeenCalledTimes(1);
  });

  it("clear forces a refetch", async () => {
    const batchFn = vi.fn(identityBatch<number>);
    const loader = new BatchLoader(batchFn);

    await loader.load(5);
    loader.clear(5);
    await loader.load(5);

    expect(batchFn).toHaveBeenCalledTimes(2);
  });

  it("clearAll drops the whole cache", async () => {
    const batchFn = vi.fn(identityBatch<number>);
    const loader = new BatchLoader(batchFn);

    await Promise.all([loader.load(1), loader.load(2)]);
    loader.clearAll();
    await Promise.all([loader.load(1), loader.load(2)]);

    expect(batchFn).toHaveBeenCalledTimes(2);
  });

  it("disables caching when cache: false", async () => {
    const batchFn = vi.fn(identityBatch<number>);
    const loader = new BatchLoader(batchFn, { cache: false });

    await loader.load(9);
    await loader.load(9);

    expect(batchFn).toHaveBeenCalledTimes(2);
  });

  it("uses cacheKeyFn for non-primitive keys", async () => {
    const batchFn = vi.fn((keys: readonly { id: number }[]) =>
      Promise.resolve(keys.map((k) => k.id)),
    );
    const loader = new BatchLoader(batchFn, { cacheKeyFn: (k) => k.id });

    const first = await loader.load({ id: 1 });
    const second = await loader.load({ id: 1 });

    expect(first).toBe(1);
    expect(second).toBe(1);
    expect(batchFn).toHaveBeenCalledTimes(1);
  });

  it("prime seeds the cache without calling batchFn", async () => {
    const batchFn = vi.fn(identityBatch<number>);
    const loader = new BatchLoader(batchFn);

    loader.prime(42, 4200);
    const value = await loader.load(42);

    expect(value).toBe(4200);
    expect(batchFn).not.toHaveBeenCalled();
  });
});

describe("BatchLoader error isolation", () => {
  it("rejects only the keys that returned an Error", async () => {
    const batchFn = vi.fn((keys: readonly number[]) =>
      Promise.resolve(keys.map((k) => (k === 2 ? new Error("bad 2") : k))),
    );
    const loader = new BatchLoader(batchFn);

    const good = loader.load(1);
    const bad = loader.load(2);
    const alsoGood = loader.load(3);

    await expect(good).resolves.toBe(1);
    await expect(bad).rejects.toThrow("bad 2");
    await expect(alsoGood).resolves.toBe(3);
  });

  it("does not poison the cache for a per-key error (retry works)", async () => {
    let call = 0;
    const batchFn = vi.fn((keys: readonly number[]) => {
      call++;
      return Promise.resolve(keys.map((k) => (call === 1 ? new Error("transient") : k)));
    });
    const loader = new BatchLoader(batchFn);

    await expect(loader.load(1)).rejects.toThrow("transient");
    await expect(loader.load(1)).resolves.toBe(1);
    expect(batchFn).toHaveBeenCalledTimes(2);
  });

  it("rejects all keys when batchFn throws, without poisoning the cache", async () => {
    let call = 0;
    const batchFn = vi.fn((keys: readonly number[]) => {
      call++;
      if (call === 1) throw new Error("whole batch down");
      return Promise.resolve([...keys]);
    });
    const loader = new BatchLoader(batchFn);

    const a = loader.load(1);
    const b = loader.load(2);
    await expect(a).rejects.toThrow("whole batch down");
    await expect(b).rejects.toThrow("whole batch down");

    await expect(loader.load(1)).resolves.toBe(1);
    expect(batchFn).toHaveBeenCalledTimes(2);
  });

  it("rejects all keys on a length mismatch", async () => {
    const batchFn = vi.fn((_keys: readonly number[]) => Promise.resolve([1]));
    const loader = new BatchLoader(batchFn);

    const a = loader.load(1);
    const b = loader.load(2);
    await expect(a).rejects.toThrow(/same length/);
    await expect(b).rejects.toThrow(/same length/);
  });
});

describe("BatchLoader.loadMany", () => {
  it("returns settled results mixing values and errors", async () => {
    const batchFn = (keys: readonly number[]) =>
      Promise.resolve(keys.map((k) => (k === 2 ? new Error("nope") : k * 10)));
    const loader = new BatchLoader(batchFn);

    const settled = await loader.loadMany([1, 2, 3]);

    expect(settled[0]).toEqual({ status: "fulfilled", value: 10 });
    expect(settled[1]?.status).toBe("rejected");
    expect(settled[2]).toEqual({ status: "fulfilled", value: 30 });
  });
});

describe("BatchLoader concurrency", () => {
  it("bounds concurrent batches with maxConcurrentBatches", async () => {
    let running = 0;
    let peak = 0;
    const batchFn = async (keys: readonly number[]) => {
      running++;
      peak = Math.max(peak, running);
      await new Promise((r) => setTimeout(r, 10));
      running--;
      return [...keys];
    };
    const loader = new BatchLoader(batchFn, {
      maxBatchSize: 1,
      maxConcurrentBatches: 2,
      cache: false,
    });

    await Promise.all(Array.from({ length: 10 }, (_, i) => loader.load(i)));
    expect(peak).toBeLessThanOrEqual(2);
    expect(peak).toBe(2);
  });
});

describe("BatchLoader abort", () => {
  it("rejects pending loads when the signal aborts before dispatch", async () => {
    const controller = new AbortController();
    const batchFn = vi.fn(identityBatch<number>);
    const loader = new BatchLoader(batchFn, { signal: controller.signal });

    const pending = loader.load(1);
    controller.abort();
    await expect(pending).rejects.toMatchObject({ name: "AbortError" });
    await tick();
    expect(batchFn).not.toHaveBeenCalled();
  });

  it("rejects immediately when the signal is already aborted", async () => {
    const controller = new AbortController();
    controller.abort();
    const loader = new BatchLoader(identityBatch<number>, { signal: controller.signal });
    await expect(loader.load(1)).rejects.toMatchObject({ name: "AbortError" });
  });

  it("rejects queued loads with a custom abort reason", async () => {
    const controller = new AbortController();
    const loader = new BatchLoader(identityBatch<number>, { signal: controller.signal });
    const pending = loader.load(1);
    controller.abort(new Error("cancelled by user"));
    await expect(pending).rejects.toThrow("cancelled by user");
  });
});
