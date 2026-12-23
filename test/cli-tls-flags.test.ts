import assert from "node:assert/strict";
import { it } from "node:test";
import { resolveTlsConfig } from "../src/cli.ts";

it("refuses TLS flags without a value instead of starting without TLS", () => {
  const cwd = import.meta.dirname;
  for (const argv of [
    ["--tls-cert=", "--tls-key="],
    ["--tls-cert", "", "--tls-key", ""],
    ["--tls-cert= ", "--tls-key=key.pem"],
    ["--tls-key"],
  ]) {
    assert.throws(() => resolveTlsConfig({ argv, env: {}, cwd }), /--tls-(cert|key) needs the path/, argv.join(" "));
  }
  // Empty environment variables still count as not set.
  assert.equal(resolveTlsConfig({ argv: [], env: { SLIPSTREAM_TLS_CERT: "", SLIPSTREAM_TLS_KEY: "" }, cwd }), undefined);
});
