import { expect, test } from "bun:test"
import { Schema } from "effect"
import { Connection } from "../src/connection.js"
import { Credential } from "../src/credential.js"

test("Copilot status encodes only available public fields and keeps older credentials valid", () => {
  const saved = { type: "credential", id: Credential.ID.make("cred_example"), label: "Work", method: "oauth" } as const
  const encode = Schema.encodeSync(Connection.CredentialInfo)
  const decode = Schema.decodeUnknownSync(Connection.CredentialInfo)
  expect(encode(decode(saved))).toStrictEqual(saved)
  expect(
    encode({
      ...saved,
      experimental: { copilot: { state: "unknown", domain: undefined, apiEndpoint: undefined } },
    }),
  ).toStrictEqual({ ...saved, experimental: { copilot: { state: "unknown" } } })
  const rejected: Connection.CredentialInfo = {
    ...saved,
    status: { status: "needs_auth", message: "Sign in again." },
    experimental: { copilot: { state: "rejected", domain: "company.ghe.com", apiEndpoint: "https://api.example.com" } },
  }
  expect(encode(decode(rejected))).toStrictEqual(rejected)
})

test("an interrupted renewal reports the condition without exposing the stored claim", () => {
  const saved = { type: "credential", id: Credential.ID.make("cred_example"), label: "Work", method: "oauth" } as const
  const wire = Schema.encodeSync(Connection.CredentialInfo)
  const read = Schema.decodeUnknownSync(Connection.CredentialInfo)
  const pending = {
    ...saved,
    experimental: { renewal: "pending" as const },
    status: { status: "needs_auth" as const, message: "Sign in again." },
  }
  expect(wire(read({ ...pending, refreshPending: "private marker" }))).toStrictEqual(pending)
  expect(wire({ ...saved, experimental: { renewal: undefined } })).toStrictEqual({ ...saved, experimental: {} })
})
