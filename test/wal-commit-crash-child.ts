/**
 * Run by `wal-commit-atomicity.test.ts`:
 * `node wal-commit-crash-child.ts <db> <point> [<live query state file>]`.
 *
 * Starts a server on `<db>`, lets one client per subscription sync, applies the first
 * transaction, prints what each client now holds, and then kills its own process with
 * SIGKILL at `<point>` while the second transaction is being stored:
 *
 *   before-live   shapes and position written, live queries not yet
 *   mid-live      the first live query has applied the transaction, the others not
 *   after-live    everything written, store transaction not committed
 *   committed     the store transaction has committed
 *
 * `creating:<n>` is a different crash: the first transaction commits while live query
 * `<n>` of `SUBSCRIPTIONS` takes its first snapshot (so it is buffered, and behind the
 * saved position), and the process dies after the snapshot has been stored, just
 * before the buffered transaction is applied to it.
 */

import fs from "node:fs";
import { applyWalCommit, LiveQueryInstance, LiveQueryManager } from "../src/index.ts";
import {
  catchUp,
  newClient,
  snapshotProvider,
  startServer,
  SUBSCRIPTIONS,
  TRANSACTIONS,
} from "./wal-commit-fixture.ts";

const [dbFile, point, ivmFile] = process.argv.slice(2) as [string, string, string?];

const die = (): never => {
  process.kill(process.pid, "SIGKILL");
  // Never return into the store, whenever the signal lands.
  for (;;);
};

const provider = snapshotProvider(() => 0);
const { server } = await startServer(dbFile, provider, ivmFile);

if (point.startsWith("creating:")) {
  const sub = SUBSCRIPTIONS[Number(point.split(":")[1])]!;
  provider.afterRead = async () => {
    provider.afterRead = undefined;
    await applyWalCommit(server.shapeManager, server.liveQueryManager, TRANSACTIONS[0]!);
  };
  (
    LiveQueryManager.prototype as unknown as { replayBufferedWalOnInstance: () => void }
  ).replayBufferedWalOnInstance = die;
  await catchUp(server.url, newClient(sub.name));
  fs.writeSync(2, `the server did not die at "${point}"\n`);
  process.exit(3);
}

const clients = SUBSCRIPTIONS.map((s) => newClient(s.name));
for (const client of clients) await catchUp(server.url, client);

await applyWalCommit(server.shapeManager, server.liveQueryManager, TRANSACTIONS[0]!);
for (const client of clients) await catchUp(server.url, client);
fs.writeSync(1, JSON.stringify(clients) + "\n");

const live = server.liveQueryManager;
const applyLive = live.applyTransactionInStoreTx.bind(live);
if (point === "before-live") {
  live.applyTransactionInStoreTx = die;
} else if (point === "after-live") {
  live.applyTransactionInStoreTx = (tx) => {
    applyLive(tx);
    die();
  };
} else if (point === "mid-live") {
  const applyOne = LiveQueryInstance.prototype.applyTransaction;
  let applied = 0;
  LiveQueryInstance.prototype.applyTransaction = function (...args) {
    if (applied++ === 1) die();
    return applyOne.apply(this, args);
  };
}

await applyWalCommit(server.shapeManager, server.liveQueryManager, TRANSACTIONS[1]!);
if (point === "committed") die();

fs.writeSync(2, `the server did not die at "${point}"\n`);
process.exit(3);
