/**
 * Run by `creation-crash.test.ts`:
 * `node creation-crash-child.ts <db> <scenario> <subscription index> <point> [<live query state file>]`.
 *
 * Starts a server on `<db>` and kills its own process with SIGKILL while one
 * subscription of `SUBSCRIPTIONS` loads a snapshot, with a commit arriving during
 * that snapshot. The server holds such a commit in memory and applies it once the
 * snapshot is stored; by then the saved replication position is past it.
 *
 * Scenarios:
 *
 *   create   the subscription is new: its first snapshot. The first two
 *            transactions commit during the snapshot.
 *   wake     the subscription exists, a client is in sync with it, and it was put to
 *            sleep. The first transaction commits while it sleeps, so it wakes with
 *            a snapshot, and the second transaction commits during that snapshot.
 *            The client's state from before is printed on stdout.
 *
 * Points:
 *
 *   mid-snapshot      the rows are read and stored, the snapshot is not completed
 *   snapshot-stored   the snapshot is complete, the held commit not applied
 *   replay-applied    the held commit is applied, its store transaction not committed
 *   replay-committed  that store transaction has committed
 */

import fs from "node:fs";
import { LiveQueryInstance, LiveQueryManager } from "../src/index.ts";
import {
  catchUp,
  newClient,
  snapshotProvider,
  startServer,
  SUBSCRIPTIONS,
  TRANSACTIONS,
} from "./creation-crash-fixture.ts";

const [dbFile, scenario, subIndex, point, ivmFile] = process.argv.slice(2) as [
  string,
  "create" | "wake",
  string,
  "mid-snapshot" | "snapshot-stored" | "replay-applied" | "replay-committed",
  string?,
];

const die = (): never => {
  process.kill(process.pid, "SIGKILL");
  // Never return into the store, whenever the signal lands.
  for (;;);
};

const sub = SUBSCRIPTIONS[Number(subIndex)]!;
const snapshotsAt = { txCount: 0 };
const provider = snapshotProvider(() => snapshotsAt.txCount);
const { server, store } = await startServer(dbFile, provider, ivmFile);
const live = server.liveQueryManager;
const client = newClient(sub.name);

/** The commits that arrive during the snapshot. */
let during = [TRANSACTIONS[0]!, TRANSACTIONS[1]!];
if (scenario === "wake") {
  await catchUp(server.url, client);
  fs.writeSync(1, JSON.stringify(client) + "\n");
  if (!live.hibernateQuery(client.handle!)) {
    fs.writeSync(2, `could not put "${sub.name}" to sleep\n`);
    process.exit(3);
  }
  live.applyTransaction(TRANSACTIONS[0]!);
  snapshotsAt.txCount = 1;
  during = [TRANSACTIONS[1]!];
}

// Arm the crash only once the snapshot is being read, so nothing before it trips it.
const arm = () => {
  type ManagerInternals = {
    replayBufferedWalOnInstance: (...args: unknown[]) => void;
  };
  const manager = LiveQueryManager.prototype as unknown as ManagerInternals;
  const replay = manager.replayBufferedWalOnInstance;
  if (point === "mid-snapshot") {
    LiveQueryInstance.prototype.completeStreamingInit = die;
    LiveQueryInstance.prototype.completeStreamingRehydrate = die;
  } else if (point === "snapshot-stored") {
    manager.replayBufferedWalOnInstance = die;
  } else if (point === "replay-applied") {
    // The last write of the replay's store transaction.
    const setRebuilding = store.setShapeRebuilding.bind(store);
    store.setShapeRebuilding = (handle, rebuilding) => {
      setRebuilding(handle, rebuilding);
      if (!rebuilding) die();
    };
  } else {
    manager.replayBufferedWalOnInstance = function (this: unknown, ...args) {
      replay.apply(this, args);
      die();
    };
  }
};

let armed = false;
provider.afterRead = () => {
  // A join reads two tables; the commits arrive once, during the first read.
  if (armed) return;
  armed = true;
  for (const tx of during) live.applyTransaction(tx);
  arm();
};

await catchUp(server.url, client);
fs.writeSync(2, `the server did not die at "${scenario} ${point}"\n`);
process.exit(3);
