import path from "node:path"
import { Effect } from "effect"
import { App } from "@opencode/core/app"
import { Credential } from "@opencode/core/credential"
import { Database } from "@opencode/core/database/database"
import { Integration } from "@opencode/core/integration"
import { refresh } from "@opencode/core/plugin/provider/chatgpt"
import { LayerNode } from "@opencode/util/effect/layer-node"
import { Global } from "@opencode/util/global"

const [dir, url] = process.argv.slice(2)
const layer = LayerNode.compile(LayerNode.group([Credential.node, Integration.node]), {
  replacements: [
    Global.node.replace(Global.layerWith({ state: dir })),
    Database.node.replace(Database.configured({ path: path.join(dir, "opencode.db") })),
  ],
})

await Effect.runPromise(
  Effect.gen(function* () {
    const credentials = yield* Credential.Service
    const integrations = yield* Integration.Service
    const integrationID = Integration.ID.make("openai")
    const methodID = Integration.MethodID.make("chatgpt-token-sharing")
    yield* integrations.transform((editor) =>
      editor.method.update({
        integrationID,
        method: { id: methodID, type: "oauth", label: "Test" },
        authorize: () => Effect.die("unused"),
        rotatingRefresh: true,
        refresh: (value) => refresh(value, App.make(), url),
      }),
    )
    const saved =
      (yield* credentials.list(integrationID))[0] ??
      (yield* credentials.create({
        integrationID,
        value: Credential.OAuth.make({
          type: "oauth",
          methodID,
          access: "old",
          refresh: "single-use",
          expires: 1,
          metadata: { clientID: "test" },
        }),
      }))
    const result = yield* integrations.connection
      .resolve({ type: "credential", id: saved.id, label: saved.label, method: "oauth" })
      .pipe(Effect.match({ onFailure: (error) => error.message, onSuccess: () => "renewed" }))
    console.log(result)
  }).pipe(Effect.scoped, Effect.provide(layer)),
)
