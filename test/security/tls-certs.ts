/**
 * Certificates for the TLS matrix, made with `openssl` when the tests start.
 * Nothing is checked in: every run gets fresh keys that are thrown away with the directory.
 */

import { execFileSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";

export interface KeyPair {
  key: string;
  cert: string;
  keyPath: string;
  certPath: string;
}

export interface TestCertificates {
  dir: string;
  /** The authority the server under test is told to trust. */
  caPath: string;
  /** Another authority. It signed `untrusted`; nothing is told to trust it unless a test says so. */
  rogueCaPath: string;
  /** Signed by the trusted authority, valid for `localhost` and 127.0.0.1. */
  good: KeyPair;
  /** Signed by the trusted authority, valid for `localhost` only (no IP address). */
  nameOnly: KeyPair;
  /** Signed by the trusted authority, valid for 127.0.0.1 only (no host name). */
  addressOnly: KeyPair;
  /** Signed by the trusted authority, but for another host name. */
  wrongHost: KeyPair;
  /** Right names, signed by an authority nobody trusts. */
  untrusted: KeyPair;
  /** Right names, self-signed. */
  selfSigned: KeyPair;
  /** Right names, right authority, expired yesterday. */
  expired: KeyPair;
  /** A client certificate signed by the trusted authority, CN `electric-client`. */
  client: KeyPair;
  cleanup(): void;
}

export function opensslAvailable(): boolean {
  try {
    execFileSync("openssl", ["version"], { stdio: "ignore" });
    return true;
  } catch {
    return false;
  }
}

export function makeCertificates(): TestCertificates {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "slipstream-sec-tls-"));
  const run = (...args: string[]): void => {
    execFileSync("openssl", args, { cwd: dir, stdio: ["ignore", "ignore", "pipe"] });
  };
  const newKey = ["-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes"];

  const authority = (name: string): void => {
    run(
      "req", "-x509", ...newKey, "-keyout", `${name}.key`, "-out", `${name}.crt`, "-days", "2",
      "-subj", `/CN=electric-ts test ${name}`,
      "-addext", "basicConstraints=critical,CA:TRUE", "-addext", "keyUsage=critical,keyCertSign,cRLSign"
    );
    // `openssl ca` (the only way to backdate a certificate with OpenSSL 3.0) wants a small database.
    fs.mkdirSync(path.join(dir, `${name}.db`));
    fs.writeFileSync(path.join(dir, `${name}.db`, "index.txt"), "");
    fs.writeFileSync(
      path.join(dir, `${name}.cnf`),
      [
        "[ ca ]", "default_ca = this_ca",
        "[ this_ca ]",
        `dir = ${dir}`,
        `database = ${dir}/${name}.db/index.txt`,
        `new_certs_dir = ${dir}/${name}.db`,
        `certificate = ${dir}/${name}.crt`,
        `private_key = ${dir}/${name}.key`,
        "default_md = sha256", "policy = any_policy", "rand_serial = yes", "unique_subject = no",
        "copy_extensions = none",
        "[ any_policy ]", "commonName = supplied",
        "",
      ].join("\n")
    );
  };

  const read = (name: string): KeyPair => ({
    key: fs.readFileSync(path.join(dir, `${name}.key`), "utf8"),
    cert: fs.readFileSync(path.join(dir, `${name}.crt`), "utf8"),
    keyPath: path.join(dir, `${name}.key`),
    certPath: path.join(dir, `${name}.crt`),
  });

  const leaf = (
    name: string,
    signer: string,
    opts: { cn: string; san?: string; usage: "serverAuth" | "clientAuth"; expired?: boolean }
  ): KeyPair => {
    run("req", "-new", ...newKey, "-keyout", `${name}.key`, "-out", `${name}.csr`, "-subj", `/CN=${opts.cn}`);
    const ext = [`extendedKeyUsage=${opts.usage}`, "basicConstraints=CA:FALSE"];
    if (opts.san) ext.push(`subjectAltName=${opts.san}`);
    fs.writeFileSync(path.join(dir, `${name}.ext`), ext.join("\n") + "\n");
    const day = 86_400_000;
    const stamp = (ms: number): string => new Date(ms).toISOString().replace(/[-:T]/g, "").slice(0, 14) + "Z";
    const from = opts.expired ? Date.now() - 3 * day : Date.now() - 60_000 * 5;
    const until = opts.expired ? Date.now() - day : Date.now() + 2 * day;
    run(
      "ca", "-batch", "-config", `${signer}.cnf`, "-notext", "-in", `${name}.csr`, "-out", `${name}.crt`,
      "-startdate", stamp(from), "-enddate", stamp(until), "-extfile", `${name}.ext`
    );
    return read(name);
  };

  authority("ca");
  authority("rogue-ca");
  const local = "DNS:localhost,IP:127.0.0.1";

  const good = leaf("good", "ca", { cn: "localhost", san: local, usage: "serverAuth" });
  const nameOnly = leaf("name-only", "ca", { cn: "localhost", san: "DNS:localhost", usage: "serverAuth" });
  const addressOnly = leaf("address-only", "ca", { cn: "database", san: "IP:127.0.0.1", usage: "serverAuth" });
  const wrongHost = leaf("wrong-host", "ca", { cn: "db.internal.example", san: "DNS:db.internal.example,IP:192.0.2.10", usage: "serverAuth" });
  const untrusted = leaf("untrusted", "rogue-ca", { cn: "localhost", san: local, usage: "serverAuth" });
  const expired = leaf("expired", "ca", { cn: "localhost", san: local, usage: "serverAuth", expired: true });
  const client = leaf("client", "ca", { cn: "electric-client", usage: "clientAuth" });

  run(
    "req", "-x509", ...newKey, "-keyout", "self-signed.key", "-out", "self-signed.crt", "-days", "2",
    "-subj", "/CN=localhost", "-addext", `subjectAltName=${local}`
  );
  const selfSigned = read("self-signed");

  return {
    dir,
    caPath: path.join(dir, "ca.crt"),
    rogueCaPath: path.join(dir, "rogue-ca.crt"),
    good, nameOnly, addressOnly, wrongHost, untrusted, selfSigned, expired, client,
    cleanup: () => fs.rmSync(dir, { recursive: true, force: true }),
  };
}
