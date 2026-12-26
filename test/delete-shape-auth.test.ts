/**
 * `onDelete` must judge the shape that is deleted. The handle picks that shape, so a
 * caller could name another tenant's handle next to a definition of its own and have the
 * hook approve the definition.
 */

import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { defineConfig, type SlipstreamDeleteAuthContext } from "../src/http/auth.ts";
import { startServer } from "../src/http/server.ts";
import type { RelationInfo } from "../src/types.ts";

const relation: RelationInfo = {
  oid: 7201,
  schema: "public",
  table: "items",
  replicaIdentity: "d",
  columns: [
    { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
    { name: "tenant", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
  ],
};

const tenantOf = (request: Request) => request.headers.get("x-tenant") ?? "";

async function withServer(
  fn: (ctx: {
    request: (tenant: string, query: string, method?: string) => Promise<Response>;
    seen: Array<SlipstreamDeleteAuthContext["shape"]>;
  }) => Promise<void>
) {
  const seen: Array<SlipstreamDeleteAuthContext["shape"]> = [];
  const server = await startServer({
    listenHttp: false,
    port: 0,
    snapshotProvider: {
      async queryTableSnapshot() {
        return { relation, lsn: 100n, rows: [] };
      },
    },
    auth: defineConfig({
      shape: ({ request }) => ({ where: "tenant = $1", params: [tenantOf(request)] }),
      onDelete: ({ request, shape }) => {
        seen.push(structuredClone(shape));
        const allowed = shape?.params?.["1"] === tenantOf(request);
        // A hook that changes what it was given must not change the live shape.
        if (shape?.params) shape.params["1"] = "changed by the hook";
        return allowed;
      },
    }),
  });
  try {
    await fn({
      seen,
      request: (tenant, query, method = "GET") =>
        server.handler(
          new Request(`http://localhost/v1/shape?${query}`, {
            method,
            headers: { "x-tenant": tenant },
          })
        ),
    });
  } finally {
    await server.stop();
  }
}

const own = (tenant: string) =>
  `table=items&where=${encodeURIComponent("tenant = $1")}&params[1]=${tenant}`;

describe("DELETE /v1/shape authorization", () => {
  it("refuses another tenant's handle whatever definition comes with it", async () => {
    await withServer(async ({ request, seen }) => {
      const created = await request("a", "table=items&offset=-1");
      assert.equal(created.status, 200);
      const handle = created.headers.get("electric-handle")!;

      for (const query of [`${own("b")}&handle=${handle}`, `table=items&handle=${handle}`, `handle=${handle}`]) {
        assert.equal((await request("b", query, "DELETE")).status, 403, query);
        assert.deepEqual(seen.at(-1), {
          schema: "public",
          table: "items",
          where: "tenant = $1",
          params: { "1": "a" },
          columns: undefined,
          replica: "default",
        });
      }
      const still = await request(
        "a",
        `table=items&handle=${handle}&offset=${created.headers.get("electric-offset")}`
      );
      assert.equal(still.status, 200, "the refused deletes left the shape alone");
    });
  });

  it("lets the owner delete by handle, with or without a table", async () => {
    await withServer(async ({ request }) => {
      for (const prefix of ["", "table=items&", `${own("a")}&`]) {
        const created = await request("a", "table=items&offset=-1");
        const handle = created.headers.get("electric-handle")!;
        assert.equal((await request("a", `${prefix}handle=${handle}`, "DELETE")).status, 202, prefix);
        const gone = await request("a", `table=items&handle=${handle}&offset=0_0`);
        assert.equal(gone.status, 409);
      }
    });
  });

  it("still judges the requested definition when no known handle is given", async () => {
    await withServer(async ({ request }) => {
      await request("a", "table=items&offset=-1");
      assert.equal((await request("b", own("a"), "DELETE")).status, 403);
      assert.equal((await request("b", `${own("b")}&handle=unknown`, "DELETE")).status, 404);
      assert.equal((await request("a", own("a"), "DELETE")).status, 202);
    });
  });
});
