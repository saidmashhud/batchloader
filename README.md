# batchloader

Чтобы не слать сто запросов вместо одного. Отдельные `load(key)`, сделанные за один тик, собираются в общий батч, одинаковые ключи дедупятся, результат кэшируется. По мотивам DataLoader.

```ts
import { BatchLoader } from "batchloader";

const users = new BatchLoader<number, User>(async (ids) => {
  const rows = await db.users.byIds([...ids]);
  const map = new Map(rows.map((r) => [r.id, r]));
  return ids.map((id) => map.get(id) ?? new Error(`no user ${id}`));
});

// оба load уедут в batchFn одним запросом
const [u1, u2] = await Promise.all([users.load(1), users.load(2)]);
```

Главное правило: `batchFn` возвращает массив той же длины и в том же порядке, что и ключи. Вернул `Error` на месте ключа — отклонится только этот load, остальные доедут. Упал весь батч — отклонятся все его ключи, но кэш не отравится, при следующем `load` будет новая попытка.

Сверх этого: `loadMany`, отмена через `AbortSignal`, `clear` / `clearAll` / `prime`, опции `maxBatchSize`, `maxConcurrentBatches`, `cacheKeyFn`, `cache: false`. Ограничитель конкурентности `pLimit(n)` (FIFO, с backpressure) лежит отдельным экспортом — полезен и сам по себе.

## L2-кэш (Redis)

Помимо in-memory L1, можно подключить второй уровень — любой `CacheStore` (`get`/`set`/`delete`, ключи строковые). Порядок проверки: in-flight / L1 → L2 → `batchFn`, после чего значение пишется в L2. `clear` чистит и L2. Без опции `l2` поведение прежнее. Готовый адаптер `RedisCache` на `ioredis`, значения сериализуются в JSON (сериализатор можно переопределить).

```ts
import Redis from "ioredis";
import { BatchLoader, RedisCache } from "batchloader";

const l2 = new RedisCache<User>({ client: new Redis(), prefix: "user:" });

const users = new BatchLoader<number, User>(batchFn, { l2, l2TtlMs: 60_000 });
```

`pnpm test`, сборка `pnpm build`.
