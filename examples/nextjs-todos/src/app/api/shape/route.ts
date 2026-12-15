import { ELECTRIC_PROTOCOL_QUERY_PARAMS } from "@electric-sql/client";

export const dynamic = "force-dynamic";
export const maxDuration = 60;

/**
 * Production-ready Next.js proxy route for `electric-ts` `/v1/shape`.
 *
 * Keeps `ELECTRIC_SECRET` and table/WHERE scoping on the server while streaming
 * `electric-ts` shape responses (including SSE & long-polling) to the browser.
 */
export async function GET(request: Request) {
  const incomingUrl = new URL(request.url);
  const electricBaseUrl =
    process.env.ELECTRIC_URL ??
    process.env.NEXT_PUBLIC_ELECTRIC_URL ??
    "http://127.0.0.1:3001";

  const originUrl = new URL("/v1/shape", electricBaseUrl);

  incomingUrl.searchParams.forEach((value, key) => {
    if (ELECTRIC_PROTOCOL_QUERY_PARAMS.includes(key)) {
      originUrl.searchParams.set(key, value);
    }
  });

  // Pin the server-authorized shape table here
  originUrl.searchParams.set("table", "todos");
  originUrl.searchParams.set("txid_progress", "true");

  if (process.env.ELECTRIC_SECRET) {
    originUrl.searchParams.set("secret", process.env.ELECTRIC_SECRET);
  }

  const response = await fetch(originUrl, {
    signal: request.signal,
    cache: "no-store",
  });

  const headers = new Headers(response.headers);
  headers.delete("content-encoding");
  headers.delete("content-length");
  if ((headers.get("content-type") ?? "").includes("text/event-stream")) {
    headers.set("x-accel-buffering", "no");
  }

  return new Response(response.body, {
    status: response.status,
    statusText: response.statusText,
    headers,
  });
}
