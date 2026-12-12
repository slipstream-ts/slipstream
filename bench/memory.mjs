import { appendFileSync } from "node:fs";
setInterval(() => {
  const {rss,heapTotal,heapUsed,external,arrayBuffers} = process.memoryUsage();
  const sockets = process.getActiveResourcesInfo().filter(x=>x==="TCPSocketWrap").length;
  appendFileSync("/tmp/profile.txt", [Date.now(),rss,heapTotal,heapUsed,external,arrayBuffers,sockets].join(" ")+"\n");
},250).unref();
