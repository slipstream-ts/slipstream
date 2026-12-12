import { appendFileSync } from "node:fs";
setInterval(() => {
  const {rss,heapTotal,heapUsed,external,arrayBuffers} = process.memoryUsage();
  const sockets = process.getActiveResourcesInfo().filter(x=>x==="TCPSocketWrap").length;
  appendFileSync("/tmp/profile.txt", [Date.now(),rss,heapTotal,heapUsed,external,arrayBuffers,sockets].join(" ")+"\n");
},250).unref();
import { PerformanceObserver, monitorEventLoopDelay } from 'node:perf_hooks';
let gcMs=0, major=0;
new PerformanceObserver(list=>{
  for(const item of list.getEntries()){
    gcMs+=item.duration;
    if(item.detail.kind===4) major++;
  }
}).observe({entryTypes:['gc']});
const loop=monitorEventLoopDelay({resolution:20});
loop.enable();
setInterval(()=>{
  appendFileSync('/tmp/profile.txt',[Date.now(),'gc',gcMs.toFixed(1),major,Math.round(loop.max/1e6)].join(' ')+'\n');
  loop.reset();
},1000).unref();
