export * as Database from "./database.js"

import { EffectDrizzleSqlite } from "./drizzle.js"
import { sqliteLayer } from "#sqlite"
import { Context, Effect, Layer, Schedule, Schema, Semaphore } from "effect"
import { SqlClient } from "effect/sql"
import { Global } from "@opencode/util/global"
import { closeSync, existsSync, openSync } from "node:fs"
import { chmod, mkdir, realpath, stat } from "node:fs/promises"
import { basename, dirname, join, resolve } from "path"
import { DatabaseMigration } from "./migration.js"
import { makeGlobalNode } from "@opencode/util/effect/app-node"

const makeDatabase = EffectDrizzleSqlite.makeWithDefaults()
type DatabaseShape = Effect.Success<typeof makeDatabase>

export interface Interface {
  db: DatabaseShape
  credentials?: { db: DatabaseShape; locks: string }
}

export const Options = Schema.Struct({
  path: Schema.optional(Schema.String),
  credentialPath: Schema.optional(Schema.String),
})
export type Options = typeof Options.Type

export class Service extends Context.Service<Service, Interface>()("@opencode/storage/Database") {}

// The bootstrap lock is scoped to the database being built, never to this
// module: on workerd every Durable Object in an isolate shares module state, and
// releasing a shared semaphore resumes the waiting object's fiber inside the
// releasing object's I/O context, where its first storage call is rejected as
// cross-object I/O.
// Only a database file the user opens imports their legacy auth.json; in-memory and injected databases belong to
// embedders and tests, which must not pick up the user's credentials.
const databaseLayer = (
  lock: Effect.Effect<Semaphore.Semaphore>,
  legacyCredentials = false,
  credentials?: Interface["credentials"],
) =>
  Layer.effect(
    Service,
    Effect.gen(function* () {
      const db = yield* makeDatabase
      // Durable Object SQLite rejects tuning pragmas and `PRAGMA foreign_keys` (which it enforces by default).
      if (!EffectDrizzleSqlite.managesTransactionsNatively(db.$client)) {
        yield* db.run("PRAGMA journal_mode = WAL")
        yield* db.run("PRAGMA synchronous = NORMAL")
        yield* db.run("PRAGMA busy_timeout = 5000")
        yield* db.run("PRAGMA cache_size = -64000")
        yield* db.run("PRAGMA foreign_keys = ON")
      }
      const semaphore = yield* lock
      yield* semaphore.withPermit(DatabaseMigration.apply(db, { legacyCredentials }))

      return { db, credentials }
    }).pipe(Effect.orDie),
  )

// Two instances over one file bootstrap the same schema, so file databases
// share a lock per path. Each in-memory database is its own connection.
const locks = new Map<string, Semaphore.Semaphore>()

function lockFor(filename: string) {
  const existing = locks.get(filename)
  if (existing) return existing
  const lock = Semaphore.makeUnsafe(1)
  locks.set(filename, lock)
  return lock
}

export function layer(options: Options = { path: ":memory:" }) {
  return Layer.unwrap(
    Effect.gen(function* () {
      const global = yield* Global.Service
      const file = options.path ?? ":memory:"
      const filename = file === ":memory:" ? file : resolve(global.data, file)
      const credentials = yield* openCredentials(options.credentialPath, global.data, filename)
      const memory = filename === ":memory:"
      if (!memory) yield* Effect.promise(() => restrictToOwner(filename))
      const lock = memory ? Semaphore.make(1) : Effect.succeed(lockFor(filename))
      return databaseLayer(lock, !memory && !credentials, credentials).pipe(Layer.provide(sqliteLayer({ filename })))
    }),
  )
}

// SQLite owns these names and can truncate or unlink them as connections open and close.
async function overlaps(history: string, credentials: string) {
  if (history === ":memory:") return false
  const canonical = async (file: string) =>
    existsSync(file) ? realpath(file) : join(await realpath(dirname(file)), basename(file))
  const paths = await Promise.all([canonical(history), canonical(credentials)])
  const [a, b] = process.platform === "linux" ? paths : paths.map((file) => file.toLowerCase())
  return ["", "-wal", "-shm", "-journal"].some((suffix) => a + suffix === b || b + suffix === a)
}

// This file can be shared by workers with private histories. Never bootstrap the
// session schema or import a worker's legacy auth.json into the shared file.
const openCredentials = Effect.fnUntraced(function* (path: string | undefined, data: string, history: string) {
  if (path === undefined) return
  const filename = resolve(data, path)
  if (!path || path === ":memory:" || (yield* Effect.promise(() => overlaps(history, filename))))
    return yield* Effect.die(new Error("Expected a separate credential database file"))
  if (existsSync(filename) && !(yield* Effect.promise(() => stat(filename))).isFile())
    return yield* Effect.die(new Error("Expected a credential database file"))
  yield* Effect.promise(() => restrictToOwner(filename))
  const client = yield* Layer.build(sqliteLayer({ filename }))
  const db = yield* makeDatabase.pipe(Effect.provide(client))
  const other = yield* db
    .get(
      "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT GLOB 'sqlite_*' AND name <> 'credential' LIMIT 1",
    )
    .pipe(Effect.orDie)
  if (other) return yield* Effect.die(new Error("Expected a database containing only credentials"))
  yield* db
    .run(
      `CREATE TABLE IF NOT EXISTS credential (
          id text PRIMARY KEY,
          integration_id text,
          label text NOT NULL,
          value text NOT NULL,
          connector_id text,
          method_id text,
          active integer,
          time_created integer NOT NULL,
          time_updated integer NOT NULL
        )`,
    )
    .pipe(Effect.orDie)
  // Workers may have different state directories or reach this file through different symlinks.
  const canonical = yield* Effect.promise(() => realpath(filename))
  return { db, locks: canonical + ".locks" }
})

// A heartbeat can expire while an admitted worker is paused. SQLite shared/exclusive file locks
// survive a pause, let concurrent workers overlap, and release on exit. A separate empty file per
// login keeps network waits off the credential store.
export const credentialGate = Effect.fnUntraced(function* (dir: string, key: string, mode: "shared" | "exclusive") {
  yield* Effect.promise(() => mkdir(dir, { recursive: true, mode: 0o700 }))
  const sql = Context.get(
    yield* Layer.build(sqliteLayer({ filename: join(dir, key + ".gate"), disableWAL: true, busyTimeout: 0 })),
    SqlClient.SqlClient,
  )
  // Closing the scoped connection rolls back the empty transaction. Never block the JS thread
  // waiting for a second connection in this process to release its lock.
  if (mode === "shared") yield* sql.unsafe("BEGIN DEFERRED")
  yield* sql.unsafe(mode === "shared" ? "SELECT 1 FROM sqlite_master LIMIT 1" : "BEGIN EXCLUSIVE").pipe(
    Effect.retry({
      while: (error) => error.reason._tag === "LockTimeoutError",
      schedule: Schedule.spaced("20 millis"),
      times: 1500,
    }),
    Effect.mapError(() => new Error("Could not coordinate access to this login. Try again.")),
  )
})

// SQLite creates new sidecars with the database's mode, but does not tighten existing sidecars.
// Windows relies on the user profile directory's inherited ACLs instead of POSIX modes.
async function restrictToOwner(filename: string) {
  if (process.platform === "win32") return
  // Opening and closing an existing database can release another connection's POSIX locks.
  // Create missing files synchronously so another fiber cannot open one before it is restricted.
  if (!existsSync(filename)) closeSync(openSync(filename, "a", 0o600))
  await chmod(filename, 0o600)
  await Promise.all(
    [`${filename}-wal`, `${filename}-shm`].map((file) =>
      chmod(file, 0o600).catch((error: NodeJS.ErrnoException) => {
        if (error.code !== "ENOENT") throw error
      }),
    ),
  )
}

// The database service over an injected SqlClient, for runtimes that receive
// database storage instead of opening a filesystem path. Any client provided
// here still goes through the pragma guards and migrations; Global is required
// because migrations may read it (the v1 import). The lock is created per build
// because every Durable Object builds this layer over its own storage.
export const layerFromClient: Layer.Layer<Service, never, SqlClient.SqlClient | Global.Service> = databaseLayer(
  Semaphore.make(1),
)

export function configured(options?: Options) {
  return makeGlobalNode({ service: Service, layer: layer(options), deps: [Global.node] })
}

/** `configured`, but over an injected SqlClient layer instead of a filesystem path. */
export function configuredClient(client: Layer.Layer<SqlClient.SqlClient>) {
  return makeGlobalNode({
    service: Service,
    layer: layerFromClient.pipe(Layer.provide(client)),
    deps: [Global.node],
  })
}

export const node = configured({ path: ":memory:" })
