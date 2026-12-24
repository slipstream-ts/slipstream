/**
 * A TCP stand-in between the server and Postgres that can stop carrying bytes without
 * closing anything, which is what a dropped NAT mapping, a frozen database host or a
 * fail-over to an unanswered address looks like from the client side.
 *
 * - `freeze()`: every connection stays open, no byte moves in either direction, and
 *   new connections are accepted and then ignored. Closes are not passed on either.
 * - `thaw()`: bytes held while frozen are delivered (`hold`, the default, like a host
 *   that was paused) or were thrown away (`drop`, like a network that lost them).
 * - `sever()`: close every connection, as a proper outage does.
 */
import net from "node:net";

interface Pair {
  client: net.Socket;
  upstream: net.Socket;
  heldToUpstream: Buffer[];
  heldToClient: Buffer[];
  clientEnded: boolean;
  upstreamEnded: boolean;
  /** Bytes were thrown away while frozen in `drop` mode. */
  lostBytes: boolean;
}

export class PgFreezeProxy {
  private readonly server: net.Server;
  private readonly pairs = new Set<Pair>();
  private frozen = false;
  private dropWhileFrozen = false;
  port = 0;
  /** Connections accepted since the proxy started. */
  accepted = 0;

  private readonly targetHost: string;
  private readonly targetPort: number;

  constructor(targetHost: string, targetPort: number) {
    this.targetHost = targetHost;
    this.targetPort = targetPort;
    this.server = net.createServer((client) => this.onConnection(client));
  }

  async listen(): Promise<number> {
    await new Promise<void>((resolve, reject) => {
      this.server.once("error", reject);
      this.server.listen(0, "127.0.0.1", () => resolve());
    });
    this.port = (this.server.address() as net.AddressInfo).port;
    return this.port;
  }

  get isFrozen(): boolean {
    return this.frozen;
  }

  get openConnections(): number {
    return this.pairs.size;
  }

  freeze(mode: "hold" | "drop" = "hold"): void {
    this.frozen = true;
    this.dropWhileFrozen = mode === "drop";
  }

  thaw(): void {
    this.frozen = false;
    for (const pair of [...this.pairs]) {
      if (this.dropWhileFrozen) {
        // The bytes are gone, so the two ends no longer agree on the stream. A real
        // network recovers from that with a reset.
        if (pair.clientEnded || pair.upstreamEnded || pair.lostBytes) {
          this.destroyPair(pair);
        }
        continue;
      }
      for (const chunk of pair.heldToUpstream.splice(0)) {
        if (!pair.upstream.destroyed) pair.upstream.write(chunk);
      }
      for (const chunk of pair.heldToClient.splice(0)) {
        if (!pair.client.destroyed) pair.client.write(chunk);
      }
      if (pair.clientEnded || pair.upstreamEnded) this.destroyPair(pair);
    }
  }

  sever(): void {
    for (const pair of [...this.pairs]) this.destroyPair(pair);
  }

  async close(): Promise<void> {
    this.sever();
    await new Promise<void>((resolve) => this.server.close(() => resolve()));
  }

  private destroyPair(pair: Pair): void {
    this.pairs.delete(pair);
    pair.client.destroy();
    pair.upstream.destroy();
  }

  private onConnection(client: net.Socket): void {
    this.accepted++;
    const upstream = net.createConnection({
      host: this.targetHost,
      port: this.targetPort,
    });
    client.setNoDelay(true);
    upstream.setNoDelay(true);
    const pair: Pair = {
      client,
      upstream,
      heldToUpstream: [],
      heldToClient: [],
      clientEnded: false,
      upstreamEnded: false,
      lostBytes: false,
    };
    this.pairs.add(pair);

    client.on("data", (chunk) => {
      if (this.frozen) {
        if (this.dropWhileFrozen) pair.lostBytes = true;
        else pair.heldToUpstream.push(chunk);
        return;
      }
      upstream.write(chunk);
    });
    upstream.on("data", (chunk) => {
      if (this.frozen) {
        if (this.dropWhileFrozen) pair.lostBytes = true;
        else pair.heldToClient.push(chunk);
        return;
      }
      client.write(chunk);
    });

    const onEnd = (side: "client" | "upstream") => {
      if (side === "client") pair.clientEnded = true;
      else pair.upstreamEnded = true;
      // A frozen link does not carry the close either.
      if (!this.frozen) this.destroyPair(pair);
    };
    client.on("close", () => onEnd("client"));
    upstream.on("close", () => onEnd("upstream"));
    client.on("error", () => {});
    upstream.on("error", () => {});
  }
}
