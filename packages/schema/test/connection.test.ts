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
