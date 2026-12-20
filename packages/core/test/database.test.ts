import { describe, expect, test } from "bun:test"
import { chmod, readdir, stat, writeFile } from "node:fs/promises"
import path from "path"
import { sql } from "drizzle-orm"
import legacyCredentials from "@opencode/core/database/migration/20260805200742_import_legacy_credentials"
import { Effect, Layer } from "effect"
import { Database } from "@opencode/core/database/database"
import { Global } from "@opencode/util/global"
import { tmpdir } from "./fixture/tmpdir"

// Read while the connection is open: SQLite may remove the sidecars on close.
const openModes = (filename: string, options: Database.Options = { path: filename }) =>
  Effect.runPromise(
    Effect.gen(function* () {
      yield* Layer.build(Database.layer(options))
      return yield* Effect.promise(() =>
        Promise.all(["", "-wal", "-shm"].map(async (suffix) => (await stat(filename + suffix)).mode & 0o777)),
      )
    }).pipe(Effect.scoped, Effect.provideService(Global.Service, Global.make({ data: path.dirname(filename) }))),
  )

describe.skipIf(process.platform === "win32")("Database file permissions", () => {
  test("creates the database and sidecars readable only by the owner", async () => {
    await using tmp = await tmpdir()

    expect(await openModes(path.join(tmp.path, "opencode.db"))).toEqual([0o600, 0o600, 0o600])
  })

  test("also restricts a separate credential database and its sidecars", async () => {
    await using tmp = await tmpdir()
    const credentialPath = path.join(tmp.path, "credentials.db")
    expect(await openModes(credentialPath, { credentialPath })).toEqual([0o600, 0o600, 0o600])
  })

  test("tightens an existing database and sidecars", async () => {
    await using tmp = await tmpdir()
    const filename = path.join(tmp.path, "opencode.db")
    await Promise.all(
      ["", "-wal", "-shm"].map(async (suffix) => {
        await writeFile(filename + suffix, "")
        await chmod(filename + suffix, 0o644)
      }),
    )

    expect(await openModes(filename)).toEqual([0o600, 0o600, 0o600])
  })
})

const open = (data: string, options: Database.Options) =>
  Effect.runPromise(
    Database.Service.pipe(
      Effect.provide(Database.layer(options)),
      Effect.provideService(Global.Service, Global.make({ data })),
    ),
  )

test("rejects a session database as a shared credential file", async () => {
  await using tmp = await tmpdir()
  await open(tmp.path, { path: "history.db" })
  await expect(open(tmp.path, { path: "other.db", credentialPath: "history.db" })).rejects.toThrow("credential")
})

test("a private history never imports legacy credentials while a separate store is configured", async () => {
  await using tmp = await tmpdir()
  await writeFile(path.join(tmp.path, "auth.json"), JSON.stringify({ example: { type: "api", key: "synthetic" } }))
  const run = <A, E>(action: Effect.Effect<A, E, Database.Service>) =>
    Effect.runPromise(
      action.pipe(
        Effect.provide(Database.layer({ path: "history.db", credentialPath: "credentials.db" })),
        Effect.provideService(Global.Service, Global.make({ data: tmp.path })),
      ),
    )
  await run(
    Database.Service.use((database) =>
      Effect.gen(function* () {
        expect(yield* database.db.all("SELECT id FROM credential")).toEqual([])
        if (!database.credentials) throw new Error("Missing credential store")
        const shared = database.credentials.db
        expect(yield* shared.all("SELECT id FROM credential")).toEqual([])
        expect(yield* shared.all("SELECT name FROM sqlite_master WHERE type = 'table'")).toEqual([
          { name: "credential" },
        ])
        const columns = "PRAGMA table_info(credential)"
        expect(yield* shared.all(columns)).toEqual(yield* database.db.all(columns))
        // Reopen with the legacy import still pending, as on an upgrade from an earlier release.
        yield* database.db.run(sql`DELETE FROM migration WHERE id = ${legacyCredentials.id}`)
      }),
    ),
  )
  expect(await run(Database.Service.use((database) => database.db.all("SELECT id FROM credential")))).toEqual([])
})

test("rejects overlapping history and credential SQLite files before creating them", async () => {
  await using tmp = await tmpdir()
  const file = "history.db"
  for (const suffix of ["", "-wal", "-shm", "-journal"]) {
    const sidecar = file + suffix
    await expect(open(tmp.path, { path: file, credentialPath: sidecar })).rejects.toThrow("separate credential")
    await expect(open(tmp.path, { path: sidecar, credentialPath: file })).rejects.toThrow("separate credential")
  }
  expect(await readdir(tmp.path)).toEqual([])
})
