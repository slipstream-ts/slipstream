/**
 * A stand-in for "Postgres behind TLS" that the tests fully control.
 *
 * It listens like a Postgres server, answers the SSLRequest the way the chosen
 * behaviour says, and forwards whatever session results to the real local Postgres in
 * plaintext. It records what the client did, in particular whether a session's startup
 * message (user, database, and then the password exchange) ever crossed in the clear.
 */

import net from "node:net";
import tls from "node:tls";

export type TlsBehaviour =
  /**
   * Answer 'S' and complete a TLS handshake with the given certificate, like a server with
   * `hostssl` lines only: a session that is not encrypted is refused.
   */
  | {
      kind: "tls";
      key: string;
      cert: string;
      /** Ask the client for a certificate (it stays optional). */
      requestClientCert?: boolean;
      /** Offer nothing newer than this protocol version. */
      maxVersion?: tls.SecureVersion;
      /** Bytes sent in the clear right behind the 'S', before the handshake (an attacker in the path). */
      injectAfterS?: Buffer;
      /**
       * Do not relay. Ask for the password in clear text inside the TLS session and hang up,
       * as a server that only wants to collect credentials would.
       */
      askForCleartextPassword?: boolean;
    }
  /**
   * Answer 'N' and accept plaintext sessions. This is both an honest server without TLS and
   * an attacker in the path who strips TLS to read the password and the data: a client that
   * was told to encrypt must hang up instead of carrying on.
   */
  | { kind: "no-tls" }
  /** Answer the SSLRequest with something that is neither 'S' nor 'N'. */
  | { kind: "garbage"; reply: Buffer }
  /** Accept the connection and never say anything (a firewall that drops packets, a frozen host). */
  | { kind: "silent" }
  /** Close every connection as soon as it opens (the port is open, nothing is behind it). */
  | { kind: "hangup" };

export interface TlsProxyStats {
  /** TCP connections accepted. */
  connections: number;
  /** TLS handshakes completed. */
  tlsSessions: number;
  /** TLS handshakes the client abandoned (it did not like the certificate). */
  tlsFailures: number;
  /** Startup messages received without encryption: credentials in the clear. */
  plaintextStartups: number;
  /** Sessions relayed to the real Postgres. */
  relayed: number;
  /** Subject common names of client certificates presented. */
  clientCertificates: string[];
  /** Passwords the client sent in clear text because the server asked for them. */
  passwordsHandedOver: string[];
}

export interface TlsProxy {
  port: number;
  stats(): TlsProxyStats;
  /** Changes how new connections are answered. Open sessions are left alone. */
  become(behaviour: TlsBehaviour): void;
  /** Cuts every open session, as a failover or a network fault would. */
  dropSessions(): void;
  /**
   * Stops carrying bytes in either direction without closing anything, and leaves new
   * connections unanswered: what a client sees when a firewall starts dropping packets or
   * the database host freezes. Nothing tells the client; only its own timeouts can.
   */
  freeze(): void;
  close(): Promise<void>;
}

const SSL_REQUEST = 80877103;
const GSSENC_REQUEST = 80877104;

export async function startTlsProxy(upstreamUrl: string, initial: TlsBehaviour): Promise<TlsProxy> {
  let current = initial;
  const upstream = new URL(upstreamUrl);
  const upstreamPort = Number(upstream.port || 5432);
  const stats: TlsProxyStats = { connections: 0, tlsSessions: 0, tlsFailures: 0, plaintextStartups: 0, relayed: 0, clientCertificates: [], passwordsHandedOver: [] };
  const sockets = new Set<net.Socket>();
  const pairs = new Set<[net.Socket | tls.TLSSocket, net.Socket]>();

  /** Pipes an established client stream (plain or decrypted) to the real Postgres. */
  const relay = (client: net.Socket | tls.TLSSocket, first?: Buffer): void => {
    stats.relayed++;
    const backend = net.createConnection({ host: upstream.hostname, port: upstreamPort });
    sockets.add(backend);
    pairs.add([client, backend]);
    if (first?.length) backend.write(first);
    client.pipe(backend);
    backend.pipe(client);
    const closeBoth = (): void => {
      client.destroy();
      backend.destroy();
    };
    client.on("close", closeBoth);
    backend.on("close", closeBoth);
    client.on("error", closeBoth);
    backend.on("error", closeBoth);
  };

  /** Plays a server that answers the startup message with AuthenticationCleartextPassword. */
  const collectPassword = (client: tls.TLSSocket): void => {
    let seen: Buffer = Buffer.alloc(0);
    let asked = false;
    client.on("data", (chunk: Buffer) => {
      seen = Buffer.concat([seen, chunk]);
      if (!asked) {
        if (seen.length < 4 || seen.length < seen.readInt32BE(0)) return;
        seen = seen.subarray(seen.readInt32BE(0));
        asked = true;
        const request = Buffer.alloc(9);
        request.write("R");
        request.writeInt32BE(8, 1);
        request.writeInt32BE(3, 5);
        client.write(request);
      }
      // PasswordMessage: 'p', int32 length, the password, NUL.
      if (seen.length >= 5 && seen[0] === 0x70 && seen.length >= 1 + seen.readInt32BE(1)) {
        stats.passwordsHandedOver.push(seen.subarray(5, seen.readInt32BE(1)).toString());
        client.destroy();
      }
    });
  };

  const server = net.createServer((sock) => {
    stats.connections++;
    sockets.add(sock);
    const behaviour = current;
    if (behaviour.kind === "hangup") {
      sock.destroy();
      return;
    }
    if (behaviour.kind === "silent") {
      sock.resume();
      return;
    }
    sock.on("error", () => {});
    sock.on("close", () => sockets.delete(sock));
    let buffered: Buffer = Buffer.alloc(0);
    const onData = (chunk: Buffer): void => {
      buffered = Buffer.concat([buffered, chunk]);
      if (buffered.length < 8) return;
      const length = buffered.readInt32BE(0);
      const code = buffered.readInt32BE(4);
      if (code === GSSENC_REQUEST) {
        sock.write("N");
        buffered = buffered.subarray(length);
        return;
      }
      if (code === SSL_REQUEST) {
        buffered = buffered.subarray(length);
        if (behaviour.kind === "tls") {
          sock.off("data", onData);
          sock.pause();
          const answer = Buffer.concat([Buffer.from("S"), behaviour.injectAfterS ?? Buffer.alloc(0)]);
          const legacy = behaviour.maxVersion === "TLSv1" || behaviour.maxVersion === "TLSv1.1";
          sock.write(answer, () => {
            const secure = new tls.TLSSocket(sock, {
              isServer: true,
              secureContext: tls.createSecureContext({
                key: behaviour.key,
                cert: behaviour.cert,
                ...(behaviour.maxVersion ? { maxVersion: behaviour.maxVersion, minVersion: "TLSv1" as const } : {}),
                // OpenSSL 3 only speaks the retired versions at security level 0.
                ...(legacy ? { ciphers: "DEFAULT:@SECLEVEL=0" } : {}),
              }),
              requestCert: behaviour.requestClientCert ?? false,
              rejectUnauthorized: false,
            });
            let established = false;
            secure.on("error", () => {});
            secure.once("secure", () => {
              established = true;
              stats.tlsSessions++;
              const cn = secure.getPeerCertificate()?.subject?.CN;
              if (cn) stats.clientCertificates.push(...(Array.isArray(cn) ? cn : [cn]));
              if (behaviour.askForCleartextPassword) collectPassword(secure);
              else relay(secure);
            });
            secure.once("close", () => {
              if (!established) stats.tlsFailures++;
            });
            sock.resume();
          });
          return;
        }
        if (behaviour.kind === "garbage") {
          sock.write(behaviour.reply);
          return;
        }
        // No TLS here; what the client does next is the test.
        sock.write("N");
        return;
      }
      // A startup message that is not wrapped in TLS.
      if (buffered.length < length) return;
      sock.off("data", onData);
      stats.plaintextStartups++;
      if (behaviour.kind !== "no-tls") {
        // Like `hostssl` in pg_hba.conf: no encryption, no session.
        sock.destroy();
        return;
      }
      relay(sock, buffered);
    };
    sock.on("data", onData);
  });

  await new Promise<void>((resolve, reject) => {
    server.once("error", reject);
    server.listen(0, "127.0.0.1", resolve);
  });

  return {
    port: (server.address() as net.AddressInfo).port,
    stats: () => ({
      ...stats,
      clientCertificates: [...stats.clientCertificates],
      passwordsHandedOver: [...stats.passwordsHandedOver],
    }),
    become: (behaviour) => {
      current = behaviour;
    },
    dropSessions: () => {
      for (const sock of sockets) sock.destroy();
    },
    freeze: () => {
      current = { kind: "silent" };
      for (const [client, backend] of pairs) {
        client.unpipe(backend);
        backend.unpipe(client);
        client.pause();
        backend.pause();
      }
    },
    close: async () => {
      for (const sock of sockets) sock.destroy();
      if (!server.listening) return;
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
}
