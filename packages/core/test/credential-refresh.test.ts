import { describe, expect, test } from "bun:test"
import path from "node:path"
import { readdir } from "node:fs/promises"
import { Database } from "@opencode/core/database/database"
import { Global } from "@opencode/util/global"
import { tmpdirScoped } from "./fixture/tmpdir"
import { Context, Deferred, Effect, Fiber, Layer, Option } from "effect"
import { Credential } from "@opencode/core/credential"
import { Integration } from "@opencode/schema/integration"
import { LayerNode } from "@opencode/util/effect/layer-node"
import { testEffect } from "./lib/effect"

const it = testEffect(LayerNode.compile(Credential.node))
const oauth = (access: string, refresh: string, expires: number) =>
  Credential.OAuth.make({ type: "oauth", methodID: Integration.MethodID.make("oauth"), access, refresh, expires })
const create = Effect.gen(function* () {
  const credentials = yield* Credential.Service
  const created = yield* credentials.create({
    integrationID: Integration.ID.make("test"),
    value: oauth("old-access", "old-refresh", 1),
  })
  return created.id
})
const always = () => true

describe("Credential.refresh", () => {
  it.live("refuses to replay a rotating grant after losing the reply and reopening the store", () =>
    Effect.gen(function* () {
      const tmp = yield* tmpdirScoped()
      const worker = () =>
        Layer.fresh(
          LayerNode.compile(Credential.node, {
            replacements: [Database.node.replace(Database.configured({ path: path.join(tmp.path, "opencode.db") }))],
          }),
        )
      const id = yield* create.pipe(Effect.provide(worker()))
      const spent = new Set<string>()
      const attempts: string[] = []
      const exchange = Credential.Service.use((credentials) =>
        credentials.refresh(id, {
          rotating: true,
          stale: always,
          refresh: (current) =>
            Effect.gen(function* () {
              attempts.push(current.refresh)
              if (spent.has(current.refresh)) return yield* Effect.fail(new Error("invalid_grant"))
              spent.add(current.refresh)
              if (current.refresh === "old-refresh") return yield* Effect.fail(new Error("lost reply"))
              return oauth("new-access", "new-refresh", 2)
            }),
        }),
      )
      expect(yield* exchange.pipe(Effect.flip, Effect.provide(worker()))).toHaveProperty("message", "lost reply")
      const failure = yield* exchange.pipe(Effect.flip, Effect.provide(worker()))
      expect(attempts).toEqual(["old-refresh"])
      expect(failure).toHaveProperty("message", expect.stringContaining("Sign in again"))
      yield* Credential.Service.use((credentials) =>
        credentials.update(id, { value: oauth("signed-in", "replacement", 1) }),
      ).pipe(Effect.provide(worker()))
      expect(yield* exchange.pipe(Effect.provide(worker()))).toEqual(oauth("new-access", "new-refresh", 2))
      const current = yield* Credential.Service.use((credentials) =>
        credentials.refresh(id, { rotating: true, stale: () => false, refresh: () => Effect.die("unexpected replay") }),
      ).pipe(Effect.provide(worker()))
      expect(current).toEqual(oauth("new-access", "new-refresh", 2))
      expect(attempts).toEqual(["old-refresh", "replacement"])
    }),
  )

  it.effect("a rotating issuer must return a replacement grant before another exchange", () =>
    Effect.gen(function* () {
      const credentials = yield* Credential.Service
      const id = yield* create
      const failure = yield* credentials
        .refresh(id, {
          rotating: true,
          stale: always,
          refresh: (current) => Effect.succeed({ ...current, access: "updated" }),
        })
        .pipe(Effect.flip)
      expect(failure).toHaveProperty("message", expect.stringContaining("Sign in again"))
      expect((yield* credentials.get(id))?.value).toMatchObject({ refresh: "" })
    }),
  )

  it.live("keeps the refresh lock beside shared credentials across private state directories", () =>
    Effect.gen(function* () {
      const tmp = yield* tmpdirScoped()
      const credentialPath = path.join(tmp.path, "credentials.db")
      const worker = (name: string) =>
        Layer.fresh(
          LayerNode.compile(Credential.node, {
            replacements: [
              Global.node.replace(Global.layerWith({ state: path.join(tmp.path, name) })),
              Database.node.replace(Database.configured({ credentialPath })),
            ],
          }),
        )
      const id = yield* create.pipe(Effect.provide(worker("first")))
      const value = oauth("new-access", "new-refresh", 2)
      let calls = 0
      const refresh = Credential.Service.use((credentials) =>
        credentials.refresh(id, {
          stale: (current) => current.access === "old-access",
          refresh: () =>
            Effect.gen(function* () {
              calls++
              const locks = yield* Effect.promise(() => readdir(credentialPath + ".locks"))
              expect(locks.filter((name) => name.endsWith(".lock"))).toHaveLength(1)
              return value
            }),
        }),
      )
      const results = yield* Effect.all(
        ["first", "second"].map((name) => refresh.pipe(Effect.provide(worker(name)))),
        { concurrency: 2 },
      )
      expect(results).toEqual([value, value])
      expect(calls).toBe(1)
    }),
  )

  it.live(
    "runs admitted operations concurrently, drains them before spending the grant, and refuses stale calls after renewal",
    () =>
      Effect.gen(function* () {
        const tmp = yield* tmpdirScoped()
        const credentialPath = path.join(tmp.path, "credentials.db")
        const worker = () =>
          Layer.fresh(
            LayerNode.compile(Credential.node, {
              replacements: [Database.node.replace(Database.configured({ credentialPath }))],
            }),
          )
        const credentials = Context.get(yield* Layer.build(worker()), Credential.Service)
        const sibling = Context.get(yield* Layer.build(worker()), Credential.Service)
        const renewer = Context.get(yield* Layer.build(worker()), Credential.Service)
        const id = yield* create.pipe(Effect.provideService(Credential.Service, credentials))
        const original = oauth("old-access", "old-refresh", 1)
        const grantA = yield* credentials.admission({ integrationID: Integration.ID.make("test"), id, value: original })
        const grantB = yield* sibling.admission({ integrationID: Integration.ID.make("test"), id, value: original })
        const enteredA = yield* Deferred.make<void>()
        const enteredB = yield* Deferred.make<void>()
        const finishA = yield* Deferred.make<void>()
        const finishB = yield* Deferred.make<void>()
        const events: string[] = []
        const operationA = yield* Effect.gen(function* () {
          yield* grantA.enter
          events.push("admitted-a")
          yield* Deferred.succeed(enteredA, undefined)
          yield* Deferred.await(finishA)
          events.push("settled-a")
        }).pipe(Effect.scoped, Effect.forkScoped)
        yield* Deferred.await(enteredA)
        const operationB = yield* Effect.gen(function* () {
          yield* grantB.enter
          events.push("admitted-b")
          yield* Deferred.succeed(enteredB, undefined)
          yield* Deferred.await(finishB)
          events.push("settled-b")
        }).pipe(Effect.scoped, Effect.forkScoped)
        expect(Option.isSome(yield* Deferred.await(enteredB).pipe(Effect.timeoutOption("1 second")))).toBe(true)
        const next = oauth("new-access", "replacement", Number.MAX_SAFE_INTEGER)
        const competing = yield* Deferred.make<void>()
        const renewal = yield* renewer
          .refresh(id, {
            rotating: true,
            stale: () => {
              Deferred.doneUnsafe(competing, Effect.void)
              return true
            },
            refresh: () =>
              Effect.sync(() => {
                events.push("exchange")
                return next
              }),
          })
          .pipe(Effect.forkScoped({ startImmediately: true }))
        yield* Deferred.await(competing)
        yield* grantA.check
        yield* Deferred.succeed(finishA, undefined)
        yield* Fiber.join(operationA)
        expect(events).not.toContain("exchange")
        yield* Deferred.succeed(finishB, undefined)
        yield* Fiber.join(operationB)
        yield* Fiber.join(renewal)
        expect(events).toEqual(["admitted-a", "admitted-b", "settled-a", "settled-b", "exchange"])
        expect(yield* grantA.enter.pipe(Effect.scoped, Effect.flip)).toBeInstanceOf(Error)
        const fresh = yield* credentials.admission({ integrationID: Integration.ID.make("test"), id, value: next })
        yield* fresh.enter.pipe(Effect.scoped)
      }),
  )

  it.effect("saves the refreshed value", () =>
    Effect.gen(function* () {
      const credentials = yield* Credential.Service
      const id = yield* create
      const value = oauth("new-access", "new-refresh", Number.MAX_SAFE_INTEGER)
      expect(yield* credentials.refresh(id, { stale: always, refresh: () => Effect.succeed(value) })).toEqual(value)
      expect((yield* credentials.get(id))?.value).toEqual(value)
    }),
  )

  it.effect("returns the stored row when another caller already refreshed it", () =>
    Effect.gen(function* () {
      const credentials = yield* Credential.Service
      const id = yield* create
      let calls = 0
      const result = yield* credentials.refresh(id, {
        stale: () => false,
        refresh: () => Effect.sync(() => calls++).pipe(Effect.as(oauth("new-access", "new-refresh", 2))),
      })
      expect(result?.access).toBe("old-access")
      expect(calls).toBe(0)
    }),
  )

  it.effect("keeps a row that changed while the refresh ran", () =>
    Effect.gen(function* () {
      const credentials = yield* Credential.Service
      const id = yield* create
      const replaced = oauth("other-access", "other-refresh", 3)
      const result = yield* credentials.refresh(id, {
        stale: always,
        refresh: () =>
          credentials.update(id, { value: replaced }).pipe(Effect.as(oauth("new-access", "new-refresh", 2))),
      })
      expect(result).toEqual(replaced)
      expect((yield* credentials.get(id))?.value).toEqual(replaced)
    }),
  )

  it.effect("a later sign-in wins over a rotating exchange that completes late", () =>
    Effect.gen(function* () {
      const credentials = yield* Credential.Service
      const id = yield* create
      const replacement = oauth("replacement", "replacement-grant", 3)
      const result = yield* credentials.refresh(id, {
        rotating: true,
        stale: always,
        refresh: () =>
          Effect.gen(function* () {
            expect((yield* credentials.get(id))?.value).toMatchObject({ access: "", refresh: "" })
            yield* credentials.update(id, { value: replacement })
            return oauth("late-access", "late-grant", 2)
          }),
      })
      expect(result).toEqual(replacement)
      expect((yield* credentials.get(id))?.value).toEqual(replacement)
    }),
  )

  it.effect("resolves undefined for a missing credential", () =>
    Effect.gen(function* () {
      const credentials = yield* Credential.Service
      const result = yield* credentials.refresh(Credential.ID.make("cred_missing"), {
        stale: always,
        refresh: () => Effect.die("unreachable"),
      })
      expect(result).toBeUndefined()
    }),
  )

  it.effect("shares failures but allows a later refresh", () =>
    Effect.gen(function* () {
      const credentials = yield* Credential.Service
      const id = yield* create
      const entered = yield* Deferred.make<void>()
      const release = yield* Deferred.make<void>()
      const error = new Error("token endpoint unavailable")
      let calls = 0
      const failing = {
        stale: always,
        refresh: () =>
          Effect.gen(function* () {
            calls++
            yield* Deferred.succeed(entered, undefined)
            yield* Deferred.await(release)
            return yield* Effect.fail(error)
          }),
      }
      const first = yield* credentials.refresh(id, failing).pipe(Effect.flip, Effect.forkScoped)
      yield* Deferred.await(entered)
      const second = yield* credentials.refresh(id, failing).pipe(Effect.flip, Effect.forkScoped)
      yield* Effect.yieldNow
      yield* Deferred.succeed(release, undefined)
      expect(yield* Fiber.join(first)).toBe(error)
      expect(yield* Fiber.join(second)).toBe(error)
      expect(calls).toBe(1)
      const value = oauth("new-access", "new-refresh", 2)
      expect(yield* credentials.refresh(id, { stale: always, refresh: () => Effect.succeed(value) })).toEqual(value)
    }),
  )
})

describe("Credential.expiring", () => {
  const now = 1_000_000_000
  test("is due within five minutes of expiry", () => {
    expect(Credential.expiring(oauth("a", "r", now + 4 * 60_000), now)).toBe(true)
    expect(Credential.expiring(oauth("a", "r", now + 6 * 60_000), now)).toBe(false)
  })
  test("never expires a token without a lifetime", () => {
    expect(Credential.expiring(oauth("a", "r", 0), now)).toBe(false)
  })
})
