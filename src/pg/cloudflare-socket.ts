/**
 * Cloudflare `cloudflare:sockets` (`connect()` + `startTls()`) adapter implementing
 * `PgTransportStream` (`node:stream` `Duplex`) so `PostgresWireClient`,
 * `PostgresSnapshotProvider`, and `PublicationManager` run unchanged over Web Streams.
 */

import { Duplex } from "node:stream";
import { parsePostgresUrl, type PgTransportStream } from "./wire.ts";

export interface CloudflareSocketAddress {
  hostname: string;
  port: number;
}

export interface CloudflareSocketOptions {
  secureTransport?: "off" | "on" | "starttls";
  allowHalfOpen?: boolean;
}

export interface CloudflareSocket {
  readonly readable: ReadableStream<Uint8Array>;
  readonly writable: WritableStream<Uint8Array>;
  readonly opened: Promise<{ remoteAddress?: string; localAddress?: string }>;
  readonly closed: Promise<void>;
  close(): Promise<void>;
  startTls(options?: { expectedServerHostname?: string }): CloudflareSocket;
}

export type CloudflareConnectFn = (
  address: CloudflareSocketAddress | string,
  options?: CloudflareSocketOptions
) => CloudflareSocket;

const PG_SSL_REQUEST_PACKET = new Uint8Array([
  0x00, 0x00, 0x00, 0x08, 0x04, 0xd2, 0x16, 0x2f,
]);

/**
 * Wraps a Web-Streams `CloudflareSocket` as a real `Duplex` (`PgTransportStream`).
 */
export class CloudflareSocketStreamAdapter extends Duplex {
  private readonly cfSocket: CloudflareSocket;
  private writer: WritableStreamDefaultWriter<Uint8Array> | null;
  private reader: ReadableStreamDefaultReader<Uint8Array> | null = null;
  private pumping = false;

  constructor(cfSocket: CloudflareSocket, initialExtraBytes?: Uint8Array) {
    super();
    this.cfSocket = cfSocket;
    this.writer = cfSocket.writable.getWriter();
    if (initialExtraBytes && initialExtraBytes.byteLength > 0) {
      this.push(Buffer.from(initialExtraBytes));
    }
  }

  override _read(): void {
    if (this.pumping || this.destroyed) return;
    this.pumping = true;
    void this.pumpReadable();
  }

  private async pumpReadable(): Promise<void> {
    try {
      if (!this.reader) {
        this.reader = this.cfSocket.readable.getReader();
      }
      while (!this.destroyed) {
        const { done, value } = await this.reader.read();
        if (done) {
          this.push(null);
          break;
        }
        if (value && value.byteLength > 0) {
          const canContinue = this.push(Buffer.from(value));
          if (!canContinue) break;
        }
      }
    } catch (err) {
      if (!this.destroyed) {
        this.destroy(err instanceof Error ? err : new Error(String(err)));
      }
    } finally {
      this.pumping = false;
    }
  }

  override _write(
    chunk: Buffer | Uint8Array,
    _encoding: BufferEncoding,
    callback: (error?: Error | null) => void
  ): void {
    if (this.destroyed || !this.writer) {
      callback(new Error("Socket is closed"));
      return;
    }
    const bytes =
      chunk instanceof Uint8Array ? new Uint8Array(chunk) : Buffer.from(chunk);
    this.writer.write(bytes).then(
      () => callback(null),
      (err) => callback(err instanceof Error ? err : new Error(String(err)))
    );
  }

  override _final(callback: (error?: Error | null) => void): void {
    const w = this.writer;
    this.writer = null;
    if (!w) {
      callback(null);
      return;
    }
    w.close().then(
      () => callback(null),
      () => callback(null)
    );
  }

  override _destroy(
    error: Error | null,
    callback: (error: Error | null) => void
  ): void {
    const w = this.writer;
    const r = this.reader;
    this.writer = null;
    this.reader = null;
    Promise.allSettled([
      w?.releaseLock(),
      r?.cancel(),
      this.cfSocket.close(),
    ]).finally(() => callback(error));
  }
}

export function stripSslModeFromPostgresUrl(databaseUrl: string): string {
  const parsed = new URL(databaseUrl);
  parsed.searchParams.delete("sslmode");
  parsed.searchParams.delete("ssl");
  parsed.searchParams.set("sslmode", "disable");
  return parsed.toString();
}

export function createCloudflarePgStreamFactory(
  databaseUrl: string,
  connectFn: CloudflareConnectFn
): () => Promise<PgTransportStream> {
  const cfg = parsePostgresUrl(databaseUrl);
  const mode = cfg.sslMode ?? "disable";

  return async (): Promise<PgTransportStream> => {
    const wantsTls = mode !== "disable";
    let sock = connectFn(
      { hostname: cfg.host, port: cfg.port },
      { secureTransport: wantsTls ? "starttls" : "off" }
    );
    await sock.opened;

    let trailingPlainBytes: Uint8Array | undefined;

    if (wantsTls) {
      const writer = sock.writable.getWriter();
      await writer.write(PG_SSL_REQUEST_PACKET);
      writer.releaseLock();

      const reader = sock.readable.getReader();
      const { done, value } = await reader.read();
      reader.releaseLock();

      if (done || !value || value.byteLength === 0) {
        await sock.close().catch(() => {});
        throw new Error("PostgreSQL closed connection during SSLRequest");
      }

      const reply = value[0]!;
      if (value.byteLength > 1) {
        trailingPlainBytes = value.slice(1);
      }

      if (reply === 0x53 /* 'S' */) {
        sock = sock.startTls({ expectedServerHostname: cfg.host });
        await sock.opened;
        trailingPlainBytes = undefined;
      } else if (reply === 0x4e /* 'N' */) {
        if (mode !== "prefer" && mode !== "allow") {
          await sock.close().catch(() => {});
          throw new Error(
            `PostgreSQL server refused SSL connection (sslmode=${mode})`
          );
        }
      } else {
        await sock.close().catch(() => {});
        throw new Error(
          `Unexpected byte 0x${reply.toString(16)} in response to PostgreSQL SSLRequest`
        );
      }
    }

    return new CloudflareSocketStreamAdapter(sock, trailingPlainBytes);
  };
}
