# Experimental `@effect/cluster` shard-drain patch

This branch applies an experimental `patch-package` fix to
`@effect/cluster@0.58.2`. It bounds the complete shard drain with
`entityTerminationTimeout`, releases the advisory lock after that deadline, and
verifies that the persisted `ClusterCron` resumes on runner B.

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

The test uses Effect defaults, including the 15-second
`entityTerminationTimeout`. The only sharding overrides are the two local
addresses and `shardsPerGroup: 1`.

It asserts:

- both runner heartbeats are fresh;
- PostgreSQL lock `1000001` transfers to runner B;
- runner B emits `"i'm alive"`;
- no overdue `ClusterCron/Alive` message remains unprocessed.

The generated patch is
[`patches/@effect+cluster+0.58.2.patch`](patches/@effect+cluster+0.58.2.patch)
and is applied by `patch-package` during `npm install`.

## Safety warning

This proves the availability fix works for a blocked cleanup finalizer. It is
not yet an upstream-safe general solution: the timed-out cleanup continues in a
detached fiber, so an uninterruptible handler or finalizer could overlap with
work on runner B. A production-quality fix should add fencing or fail/terminate
the old runner when the drain deadline expires.
