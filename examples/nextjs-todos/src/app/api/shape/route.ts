import { ELECTRIC_PROTOCOL_QUERY_PARAMS } from "@electric-sql/client";

export const dynamic = "force-dynamic";
export const maxDuration = 60;

/**
 * Production-ready Next.js proxy route for `slipstream-ts` `/v1/shape`.
 *
 * Keeps `SLIPSTREAM_SECRET` and table/WHERE scoping on the server while streaming
 * `slipstream-ts` shape responses (including SSE & long-polling) to the browser.
 */
export async function GET(request: Request) {
  const incomingUrl = new URL(request.url);
  const slipstreamBaseUrl =
    process.env.SLIPSTREAM_URL ??
    process.env.NEXT_PUBLIC_SLIPSTREAM_URL ??
    "http://127.0.0.1:3001";

  const originUrl = new URL("/v1/shape", slipstreamBaseUrl);

  incomingUrl.searchParams.forEach((value, key) => {
    if (ELECTRIC_PROTOCOL_QUERY_PARAMS.includes(key)) {
      originUrl.searchParams.set(key, value);
    }
  });

  // Pin the server-authorized shape table here
  originUrl.searchParams.set("table", "todos");

  if (process.env.SLIPSTREAM_SECRET) {
    originUrl.searchParams.set("secret", process.env.SLIPSTREAM_SECRET);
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
