import assert from "node:assert/strict";
import { test } from "node:test";
import { darwinLevel, linuxMemory, memoryGroups } from "../src/live/memory-pressure.ts";

const MiB = 1024 * 1024;
const mount = "1 0 0:1 /tenant /cg rw - cgroup2 cgroup rw";
const groups = memoryGroups("0::/tenant/app", mount);
const host = { "/proc/meminfo": "MemAvailable:  1048576 kB" };
function probe(files: Record<string, string>, hierarchy = groups) {
  return linuxMemory(hierarchy, path => files[path], 2048 * MiB);
}

test("match visible cgroup ancestors and reject paths outside the mount", () => {
  assert.deepEqual(groups, { v1: false, paths: ["/cg/app", "/cg"] });
  assert.deepEqual(memoryGroups("0::/", mount)?.paths, ["/cg"]);
  assert.equal(memoryGroups("0::/tenant2", mount), undefined);
  assert.equal(memoryGroups("0::/tenant/../other", mount), undefined);
  assert.deepEqual(memoryGroups("0::/tenant/app", mount.replace("/cg ", "/my\\040cg/ "))?.paths,
    ["/my cg/app", "/my cg"]);
});

test("parent usage includes siblings even with an unlimited leaf", () => {
  const files = { ...host, "/cg/app/memory.max": "max", "/cg/memory.max": String(256 * MiB),
    "/cg/memory.current": String(192 * MiB) };
  assert.deepEqual(probe(files), { source: "cgroup", level: "critical", availableMemoryBytes: 64 * MiB });
  assert.equal(probe({ ...files, "/cg/memory.current": "0" })?.level, "normal");
  assert.equal(probe({ ...files, "/cg/memory.current": "0", "/proc/meminfo": "MemAvailable: 1024 kB" })?.source, "host");
});

test("only credit clean inactive file pages at the limiting group", () => {
  const files = { ...host, "/cg/memory.max": "100", "/cg/memory.current": "90" };
  const withStat = (stat: string) => probe({ ...files, "/cg/memory.stat": stat });
  assert.equal(probe(files)?.level, "critical");
  assert.equal(withStat("inactive_file 40")?.level, "normal");
  assert.equal(withStat("inactive_file 40\nfile_dirty 20")?.level, "high");
  assert.equal(withStat("inactive_file 40\nfile_dirty 20\nfile_writeback 5")?.level, "critical");
  assert.equal(withStat("shmem 80")?.level, "critical");
});

test("memory.high warns without making it a hard cap", () => {
  const files = { ...host, "/cg/memory.max": "max", "/cg/memory.high": "50", "/cg/memory.current": "60" };
  assert.equal(probe(files)?.level, "high");
  assert.equal(probe({ ...files, "/cg/memory.high": "max" })?.level, "normal");
});

test("hybrid hosts use v1 memory and aggregate cache counters", () => {
  const v1 = memoryGroups("0::/tenant/app\n4:cpu,memory:/x", mount + "\n2 0 0:2 / /v1 rw - cgroup none rw,cpu,memory");
  assert.deepEqual(v1, { v1: true, paths: ["/v1/x", "/v1"] });
  const files = { ...host, "/v1/x/memory.limit_in_bytes": "100", "/v1/x/memory.usage_in_bytes": "80" };
  assert.equal(probe(files, v1)?.level, "critical");
  assert.equal(probe({ ...files, "/v1/x/memory.stat": "total_inactive_file 30\ntotal_dirty 10" }, v1)?.level, "normal");
});

test("restricted controller falls back to runtime while retaining host pressure", () => {
  const fallback = () => ({ source: "runtime", level: "high" } as const);
  assert.equal(linuxMemory(groups, () => undefined, MiB, fallback)?.level, "high");
  assert.equal(linuxMemory(undefined, () => "MemAvailable: 10 kB", MiB, fallback)?.level, "critical");
});

test("macOS pressure flags reject unknown values", () => {
  assert.deepEqual(["1", "2", "4", "0", ""].map(darwinLevel), ["normal", "high", "critical", undefined, undefined]);
});
