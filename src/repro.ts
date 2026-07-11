import { spawn, type ChildProcess } from "node:child_process"
import pg from "pg"

const pool = new pg.Pool({
  connectionString: "postgresql://postgres:postgres@127.0.0.1:55432/effect_cluster_repro"
})
const children: Array<ChildProcess> = []

const start = (role: "a" | "b") => {
  const child = spawn(process.execPath, ["--import", "tsx", "src/runner.ts"], {
    env: { ...process.env, RUNNER_ROLE: role },
    stdio: ["ignore", "pipe", "inherit"]
  })
  children.push(child)
  let output = ""
  child.stdout!.on("data", (chunk) => {
    output += chunk
    process.stdout.write(chunk)
  })
  return { child, output: () => output }
}

const waitFor = async (description: string, check: () => Promise<boolean>, timeout = 30_000) => {
  const deadline = Date.now() + timeout
  while (Date.now() < deadline) {
    if (await check()) return
    await new Promise((resolve) => setTimeout(resolve, 100))
  }
  throw new Error(`Timed out waiting for ${description}`)
}

try {
  const a = start("a")
  await waitFor("runner A", async () => a.output().includes("RUNNER_A_READY"))

  const b = start("b")
  await waitFor("runner B", async () => b.output().includes("RUNNER_B_READY"))
  await waitFor("A's blocked shard finalizer", async () =>
    a.output().includes("BLOCKED_FINALIZER_STARTED")
  )

  // The patch bounds the complete drain with the default 15 second timeout.
  await waitFor("ClusterCron to resume on runner B", async () =>
    b.output().includes("i'm alive")
  )

  const runners = await pool.query(`
    SELECT count(*)::int AS count,
           max(extract(epoch FROM now() - last_heartbeat)) AS oldest_heartbeat_seconds
    FROM cluster_runners
  `)
  const lock = await pool.query(`
    SELECT application_name
    FROM pg_locks JOIN pg_stat_activity USING (pid)
    WHERE locktype = 'advisory' AND granted AND objid = 1000001
  `)
  const overdue = await pool.query(`
    SELECT count(*)::int AS count
    FROM cluster_messages
    WHERE entity_type = 'ClusterCron/Alive'
      AND tag = 'run'
      AND processed = false
      AND entity_id::timestamptz < now() - interval '2 seconds'
  `)

  if (
    runners.rows[0].count !== 2 ||
    Number(runners.rows[0].oldest_heartbeat_seconds) > 15 ||
    lock.rows[0]?.application_name !== "runner-b" ||
    overdue.rows[0].count !== 0
  ) {
    throw new Error("Expected recovered shard state was not observed")
  }

  console.log("\nPATCH VERIFIED")
  console.log("- both runners are healthy")
  console.log("- default:1 transferred to runner B after the bounded drain timeout")
  console.log("- ClusterCron resumed with no overdue unprocessed heartbeat")
} finally {
  for (const child of children) child.kill("SIGKILL")
  await pool.end()
}
