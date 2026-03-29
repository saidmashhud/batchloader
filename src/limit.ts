export interface Limiter {
  <T>(fn: () => Promise<T>): Promise<T>;
  readonly activeCount: number;
  readonly pendingCount: number;
}

interface Job {
  run: () => void;
}

export function pLimit(concurrency: number): Limiter {
  if (concurrency === Infinity) {
    const passthrough = <T>(fn: () => Promise<T>): Promise<T> => Promise.resolve().then(fn);
    Object.defineProperties(passthrough, {
      activeCount: { get: () => 0 },
      pendingCount: { get: () => 0 },
    });
    return passthrough as Limiter;
  }
  if (!Number.isInteger(concurrency) || concurrency < 1) {
    throw new TypeError("concurrency must be an integer >= 1");
  }

  const queue: Job[] = [];
  let active = 0;

  const next = (): void => {
    if (active >= concurrency) return;
    const job = queue.shift();
    if (job === undefined) return;
    active++;
    job.run();
  };

  const limit = <T>(fn: () => Promise<T>): Promise<T> =>
    new Promise<T>((resolve, reject) => {
      const run = (): void => {
        Promise.resolve()
          .then(fn)
          .then(resolve, reject)
          .finally(() => {
            active--;
            next();
          });
      };
      queue.push({ run });
      next();
    });

  Object.defineProperties(limit, {
    activeCount: { get: () => active },
    pendingCount: { get: () => queue.length },
  });

  return limit as Limiter;
}
