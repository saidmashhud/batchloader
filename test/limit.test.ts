import { describe, expect, it } from "vitest";
import { pLimit } from "../src/index.js";

const defer = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));

describe("pLimit", () => {
  it("never exceeds the configured concurrency", async () => {
    const limit = pLimit(3);
    let running = 0;
    let peak = 0;

    const task = () =>
      limit(async () => {
        running++;
        peak = Math.max(peak, running);
        await defer(10);
        running--;
        return running;
      });

    await Promise.all(Array.from({ length: 20 }, task));
    expect(peak).toBeLessThanOrEqual(3);
    expect(peak).toBe(3);
  });

  it("preserves FIFO start order", async () => {
    const limit = pLimit(1);
    const order: number[] = [];
    const tasks = Array.from({ length: 6 }, (_, i) =>
      limit(async () => {
        order.push(i);
        await defer(1);
      }),
    );
    await Promise.all(tasks);
    expect(order).toEqual([0, 1, 2, 3, 4, 5]);
  });

  it("propagates rejection without blocking the queue", async () => {
    const limit = pLimit(1);
    const a = limit(async () => {
      throw new Error("boom");
    });
    const b = limit(async () => "ok");
    await expect(a).rejects.toThrow("boom");
    await expect(b).resolves.toBe("ok");
  });

  it("exposes active and pending counts", async () => {
    const limit = pLimit(2);
    let release: () => void = () => {};
    const ready = new Promise<void>((r) => (release = r));
    const make = () => limit(() => ready);
    const tasks = [make(), make(), make(), make()];
    await defer(0);
    expect(limit.activeCount).toBe(2);
    expect(limit.pendingCount).toBe(2);
    release();
    await Promise.all(tasks);
    expect(limit.activeCount).toBe(0);
    expect(limit.pendingCount).toBe(0);
  });

  it("rejects invalid concurrency", () => {
    expect(() => pLimit(0)).toThrow(TypeError);
    expect(() => pLimit(1.5)).toThrow(TypeError);
  });
});
