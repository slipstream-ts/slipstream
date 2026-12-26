/**
 * The three ways a client reaches the server, behind one interface, so the same workload
 * can be measured over each: plain HTTP/1.1, HTTP/1.1 over TLS (what `fetch` in Node and
 * most server-side clients speak) and HTTP/2 over TLS (what a browser speaks).
 */

import http from "node:http";
import http2 from "node:http2";
import https from "node:https";

export interface Reply {
  /** 0 when the request got no answer at all (refused, reset, connection lost). */
  status: number;
  headers: Record<string, string | string[] | undefined>;
  body: string;
}

export interface Transport {
  readonly name: string;
  /**
   * GET. Never rejects. `lane` picks the connection on a transport that shares
   * connections between requests; the others ignore it.
   */
  get(path: string, params?: Record<string, string>, lane?: number): Promise<Reply>;
  /** Connections opened so far (a reconnect counts again). */
  connections(): number;
  close(): void;
}

const NO_ANSWER: Reply = { status: 0, headers: {}, body: "" };

function target(path: string, params: Record<string, string> | undefined): string {
  const query = params ? new URLSearchParams(params).toString() : "";
  return query ? `${path}?${query}` : path;
}

function overAgent(name: string, lib: typeof http | typeof https, agent: http.Agent, port: number): Transport {
  let opened = 0;
  return {
    name,
    get(path, params) {
      return new Promise((resolve) => {
        const req = lib.get({ host: "127.0.0.1", port, path: target(path, params), agent }, (res) => {
          const chunks: Buffer[] = [];
          res.on("data", (chunk: Buffer) => chunks.push(chunk));
          res.on("end", () => resolve({ status: res.statusCode ?? 0, headers: res.headers, body: Buffer.concat(chunks).toString() }));
          res.on("error", () => resolve(NO_ANSWER));
        });
        req.on("socket", (socket) => {
          if (socket.connecting) opened++;
        });
        req.on("error", () => resolve(NO_ANSWER));
      });
    },
    connections: () => opened,
    close: () => agent.destroy(),
  };
}

/** One keep-alive connection per request in flight, unencrypted. */
export function plainTransport(port: number): Transport {
  return overAgent("HTTP/1.1", http, new http.Agent({ keepAlive: true, maxSockets: Infinity }), port);
}

/** One keep-alive TLS connection per request in flight, certificate checked against `ca`. */
export function tlsTransport(port: number, ca: Buffer): Transport {
  return overAgent("HTTP/1.1 over TLS", https, new https.Agent({ keepAlive: true, maxSockets: Infinity, ca, ALPNProtocols: ["http/1.1"] }), port);
}

/**
 * Every request is a stream on one of `lanes` HTTP/2 connections (a browser tab uses one
 * per origin). A connection the server closed, or announced it will close, is replaced on
 * the next request.
 */
export function h2Transport(port: number, ca: Buffer, lanes = 1): Transport {
  const sessions: Array<http2.ClientHttp2Session | undefined> = Array.from({ length: lanes }, () => undefined);
  let opened = 0;
  let closed = false;
  const sessionFor = (lane: number): http2.ClientHttp2Session => {
    const existing = sessions[lane];
    if (existing && !existing.closed && !existing.destroyed) return existing;
    opened++;
    const session = http2.connect(`https://127.0.0.1:${port}`, { ca });
    const retire = (): void => {
      if (sessions[lane] === session) sessions[lane] = undefined;
    };
    session.on("error", retire);
    session.on("close", retire);
    // After GOAWAY the server accepts no new stream on this connection.
    session.on("goaway", retire);
    sessions[lane] = session;
    return session;
  };
  return {
    name: lanes === 1 ? "HTTP/2, one connection" : `HTTP/2, ${lanes} connections`,
    get(path, params, lane = 0) {
      return new Promise((resolve) => {
        if (closed) return resolve(NO_ANSWER);
        let settled = false;
        const finish = (reply: Reply): void => {
          if (settled) return;
          settled = true;
          resolve(reply);
        };
        let stream: http2.ClientHttp2Stream;
        try {
          stream = sessionFor(lane % lanes).request({ ":path": target(path, params) });
        } catch {
          return finish(NO_ANSWER);
        }
        let status = 0;
        let headers: Reply["headers"] = {};
        const chunks: Buffer[] = [];
        stream.on("response", (h) => {
          status = Number(h[":status"] ?? 0);
          headers = h as Reply["headers"];
        });
        stream.on("data", (chunk: Buffer) => chunks.push(chunk));
        stream.on("end", () => finish(status ? { status, headers, body: Buffer.concat(chunks).toString() } : NO_ANSWER));
        stream.on("error", () => finish(NO_ANSWER));
        stream.on("close", () => finish(NO_ANSWER));
        stream.end();
      });
    },
    connections: () => opened,
    close() {
      closed = true;
      for (const session of sessions) session?.destroy();
    },
  };
}
