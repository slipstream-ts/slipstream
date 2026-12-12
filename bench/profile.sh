set -eu
id=$(docker compose ps -q electric-ts)
docker exec "$id" sh -c '
cd /sys/fs/cgroup
while true; do
  echo $(date +%s%3N) $(cat memory.current memory.peak) $(grep -E "^(anon|file|sock|kernel) " memory.stat | cut -d" " -f2) $(grep -E "^(usage_usec|throttled_usec) " cpu.stat | cut -d" " -f2) $(grep -E "^(RssAnon|VmRSS):" /proc/1/status | awk "{print \$2}")
  sleep .5
done' >bench-results/resources.txt &
sleep 3
ulimit -n; cat /proc/sys/net/ipv4/ip_local_port_range; node bench/profile.ts >bench-results/progress.txt 2>bench-results/client-errors.txt &
pid=$!
while kill -0 "$pid" 2>/dev/null; do
  if [ "$(docker inspect -f '{{.State.Running}}' "$id")" = false ]; then
    kill "$pid" || true
    break
  fi
  sleep 2
done
wait "$pid" || echo "Load stopped"
sleep 10
for file in bench-results/load-*.json; do
  node -e 'const r=require("./"+process.argv[1]); const v=r.results;console.log("RESULT",r.config.clients,v.initialSyncMs,v.latencyMs.p99,v.achievedTxPerSec,v.converged,v.sloFailures,v.anomalies)' "$file"
done
node -e 'const r=require("./bench-results/load-"+process.env.TARGET+".json");if (!r.results.converged || r.results.sloFailures.length || r.results.writeErrors || r.results.droppedOverload)process.exit(1)'
