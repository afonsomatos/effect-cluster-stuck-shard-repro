# `@effect/cluster` stuck ClusterCron reproduction

Minimal reproduction for `@effect/cluster@0.58.2`. Two healthy runners use
PostgreSQL advisory locks. During rebalance, runner A starts releasing the only
shard but an entity finalizer never completes. A keeps refreshing the lock while
the hash ring assigns the shard to B, so a persisted `ClusterCron` stops.

```bash
npm install
npm run repro
```

The npm lifecycle starts and removes an isolated PostgreSQL 16 container. The
TypeScript runners execute locally; there is no Dockerfile or production access.

The cron is the production pattern, accelerated to five seconds:

```ts
ClusterCron.make({
  name: "Alive",
  cron: Cron.unsafeParse("*/5 * * * * *"),
  execute: Effect.logInfo("i'm alive")
})
```

The repro uses Effect defaults, including the 15-second
`entityTerminationTimeout`. The only sharding overrides are the two local
addresses and `shardsPerGroup: 1` to isolate the failure.

After waiting beyond the termination timeout, it asserts:

- both runner heartbeats are fresh;
- PostgreSQL lock `1000001` is still owned by runner A;
- the overdue `ClusterCron/Alive` message remains `processed=false`.

Expected: the termination timeout bounds the complete shard drain, or the old
runner stops retaining the lock.

Actual: `releaseShard` waits indefinitely for `interruptShard`, while the
refresh loop continues refreshing `releasingShards`. Both runners stay healthy,
but the shard has no active processor.
