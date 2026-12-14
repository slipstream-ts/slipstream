import { readFileSync } from "node:fs";
const LIVE_PG_URL = process.env.DATABASE_URL;
const peak = () => Math.round(Number(readFileSync("/sys/fs/cgroup/memory.peak","utf8"))/1048576);
import { startElectricServer,PostgresWireClient } from "./src/index.ts";
import assert from "node:assert/strict";
const schema = "bulkcheck_"+Date.now().toString(36);
const slotName=schema+"_slot",publicationName=schema+"_pub";
const db=PostgresWireClient.fromUrl(LIVE_PG_URL);
await db.connect();
const start=()=>startElectricServer({databaseUrl:LIVE_PG_URL,slotName,publicationName,listenHttp:false,sqlitePath:"/data/"+schema+".db",maxTransactionBytes:8*1024*1024,snapshotBatchSize:250});
let srv;
const max={anon:0,file:0};
function measure() {
  const stat=readFileSync('/sys/fs/cgroup/memory.stat','utf8');
  for(const k of Object.keys(max)) max[k]=Math.max(max[k], Math.round(Number(stat.match(new RegExp('^'+k+' ([0-9]+)','m'))[1])/1048576));
}
const memTimer=setInterval(measure,100);
memTimer.unref();
async function wait(fn){const t=performance.now();while(!fn()){if(performance.now()-t>180000)throw new Error("timeout");await new Promise(r=>setTimeout(r,10))}}
const shape=(table)=>srv.shapeManager.getOrCreateShape({schema,table,replica:"default"});
try{
 await db.query(`CREATE SCHEMA ${schema}; CREATE TABLE ${schema}.bulk (id integer primary key, body text); CREATE TABLE ${schema}.quiet (id integer primary key)`);
 srv=await start();
 const a=await shape('bulk'), b=await shape('quiet');
 console.log("initial", process.memoryUsage().rss/1048576, process.resourceUsage().maxRSS/1024, "peak MiB",peak());
 const t=performance.now();
 const n = 1000000;
 let last=performance.now(),maxGap=0;
 const timer=setInterval(()=>{const now=performance.now();maxGap=Math.max(maxGap,now-last);last=now;},10);timer.unref();
 await db.query(`INSERT INTO ${schema}.bulk SELECT i,repeat('x',200) FROM generate_series(1,${n}) i`);
 await wait(()=>srv.store.getShapeStats(a.handle)?.rowCount===n);
 measure();console.log('ingest sampled peaks MiB',max);
 console.log('max ingest timer gap',maxGap); maxGap=0;
 console.log('overflow',n, Math.round(performance.now()-t), process.resourceUsage().maxRSS/1024, "peak MiB",peak());
 await db.query(`INSERT INTO ${schema}.quiet VALUES (1)`);
 await wait(()=>srv.store.getShapeStats(b.handle).rowCount===1);
 await srv.stop(); srv=await start();
 assert.ok(srv.shapeManager.getShapeByHandle(a.handle));
 assert.ok(srv.shapeManager.getShapeByHandle(b.handle));
 const replacement=await shape('bulk');
 assert.equal(replacement.handle,a.handle);
 assert.equal(srv.store.getShapeStats(replacement.handle).rowCount,n);
 await db.query(`INSERT INTO ${schema}.bulk VALUES (${n+1},'later')`);
 await wait(()=>srv.store.getShapeStats(replacement.handle).rowCount===n+1);
 measure();console.log('through recovery sampled peaks MiB',max);
 console.log('max recovery timer gap',maxGap); clearInterval(timer);
 console.log('resumed', n+1,Math.round(performance.now()-t),process.resourceUsage().maxRSS/1024, "peak MiB",peak());
 const verify=srv.store.getSharedSqliteHandle().db.prepare("SELECT count(*) n, count(distinct cast(json_extract(row_json,'$.id') as integer)) distinct_ids, sum(cast(json_extract(row_json,'$.id') as integer)) ids, sum(length(json_extract(row_json,'$.body'))) bodies FROM shape_rows WHERE handle=?").get(replacement.handle);
 assert.equal(verify.n,n+1);
 assert.equal(verify.distinct_ids,n+1);
 assert.equal(verify.ids,(n+1)*(n+2)/2);
 assert.equal(verify.bodies,n*200+5);
 console.log("verified",verify,"final cgroup peak MiB",peak());
}finally{
 clearInterval(memTimer);
 await srv?.stop();
 await db.query(`DROP SCHEMA ${schema} CASCADE`);
 await db.query(`SELECT pg_drop_replication_slot('${slotName}')`).catch(()=>{});
 await db.query(`DROP PUBLICATION IF EXISTS ${publicationName}`);
 await db.close();
}
