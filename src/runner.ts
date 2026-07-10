import * as ClusterCron from "@effect/cluster/ClusterCron"
import * as Entity from "@effect/cluster/Entity"
import * as RunnerAddress from "@effect/cluster/RunnerAddress"
import { NodeClusterSocket, NodeRuntime } from "@effect/platform-node"
import * as PgClient from "@effect/sql-pg/PgClient"
import * as Rpc from "@effect/rpc/Rpc"
import * as Cron from "effect/Cron"
import * as Effect from "effect/Effect"
import * as Layer from "effect/Layer"
import * as Option from "effect/Option"
import * as Redacted from "effect/Redacted"
import * as Schema from "effect/Schema"

const role = process.env.RUNNER_ROLE as "a" | "b"
const port = role === "a" ? 34431 : 34432
const address = RunnerAddress.make("127.0.0.1", port)

const Blocker = Entity.make("Blocker", [
  Rpc.make("Prime", { success: Schema.Void })
])

const BlockerLive = Blocker.toLayer(Effect.gen(function*() {
  yield* Effect.addFinalizer(() =>
    role === "a"
      ? Effect.logInfo("BLOCKED_FINALIZER_STARTED").pipe(Effect.andThen(Effect.never))
      : Effect.void
  )
  return Blocker.of({ Prime: () => Effect.void })
}))

const Alive = ClusterCron.make({
  name: "Alive",
  cron: Cron.unsafeParse("*/5 * * * * *"),
  execute: Effect.logInfo("i'm alive")
})

const ClusterLive = NodeClusterSocket.layer({
  storage: "sql",
  shardingConfig: {
    runnerAddress: Option.some(address),
    runnerListenAddress: Option.some(address),
    shardsPerGroup: 1
  }
}).pipe(Layer.provide(PgClient.layer({
  url: Redacted.make("postgresql://postgres:postgres@127.0.0.1:55432/effect_cluster_repro"),
  applicationName: `runner-${role}`
})))

const Ready = Layer.effectDiscard(Effect.gen(function*() {
  if (role === "a") {
    const client = yield* Blocker.client
    yield* client("blocker").Prime()
  }
  yield* Effect.logInfo(`RUNNER_${role.toUpperCase()}_READY`)
}))

const App = Layer.mergeAll(BlockerLive, Alive, Ready).pipe(Layer.provide(ClusterLive))

NodeRuntime.runMain(Layer.launch(App), { disablePrettyLogger: true })
