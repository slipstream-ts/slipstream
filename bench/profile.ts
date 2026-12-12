import { runLoad } from "./load.ts";
import { writeFileSync } from "node:fs";
const target = Number(process.env.TARGET);
const steps = process.env.PROFILE?.startsWith("history") ? [100,250,500,1000,2500,target] : [target];
for (const clients of steps) {
  if (clients === target && process.env.PROFILE === "history-rest") await new Promise(r=>setTimeout(r,60000));
  const report = await runLoad({
    clients, shapes:100, seedRows:10000, rate:50, rowsPerTx:3, transport:"sse",
    durationS:clients===target?180:30, targetUrl:process.env.PROBE_TARGET ?? "http://127.0.0.1:3001",
    slotName:"electric_ts_slot_parity", slo:{maxP99Ms:500, maxWalLagMb:64,maxWalLagGrowthMbPerMin:1,minAchievedRateRatio:.95}
  });
  writeFileSync("bench-results/load-"+clients+".json",JSON.stringify(report));
}
