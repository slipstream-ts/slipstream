set -eu
id=$(docker compose ps -q electric-ts)
docker exec "$id" sh -c '
cd /sys/fs/cgroup
while true; do
  echo $(date +%s%3N) $(cat memory.current memory.peak) $(grep -E "^(anon|file|sock|kernel) " memory.stat | cut -d" " -f2) $(grep -E "^(usage_usec|throttled_usec) " cpu.stat | cut -d" " -f2) $(grep -E "^(RssAnon|VmRSS):" /proc/1/status | awk "{print \$2}")
  sleep .5
done' >bench-results/resources.txt &
sleep 3
ip=$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$id")
direct=http://$ip:3000
port=http://127.0.0.1:3001
ulimit -n
cat /proc/sys/net/ipv4/ip_local_port_range
probe() {
  while true; do
    printf '%s ' "$(date +%s%3N)"
    curl --noproxy '*' --max-time 2 -o /dev/null -s -w '%{http_code} %{time_connect} %{time_total} %{exitcode}\n' "$1/v1/health" || true
    sleep 1
  done
}
probe "$direct" >bench-results/direct.txt &
probe "$port" >bench-results/port.txt &
if [[ "$PROFILE" == *direct* ]]; then
  export PROBE_TARGET=$direct
fi
if [[ "$PROFILE" == *direct* ]] && ! curl --noproxy '*' -fsS --max-time 3 "$direct/v1/health"; then
  echo "using sibling container" >bench-results/fallback.txt
  docker run --rm --network "$(docker inspect -f '{{range $k,$v := .NetworkSettings.Networks}}{{$k}}{{end}}' "$id")" -v "$PWD:/app" -w /app -e TARGET -e PROFILE -e PROBE_TARGET=http://electric-ts:3000 -e DATABASE_URL=postgresql://postgres:password@postgres:5432/electric --entrypoint node "$(docker inspect -f '{{.Image}}' "$id")" bench/profile.ts >bench-results/progress.txt 2>bench-results/client-errors.txt &
else
  node bench/profile.ts >bench-results/progress.txt 2>bench-results/client-errors.txt &
fi
pid=$!
while kill -0 "$pid" 2>/dev/null; do
  if [ "$(docker inspect -f '{{.State.Running}}' "$id")" = false ]; then
    kill "$pid" || true
    break
  fi
  {
    echo "$(date +%s%3N)" "$(grep oom_kill /proc/vmstat)" "$(grep VmRSS /proc/$pid/status || true)"
    ss -lntp 'sport = :3001' || true
    ps -C docker-proxy -o pid,rss,nlwp || true
    ss -s | head -2 || true
  } >>bench-results/listener.txt 2>&1
  sleep 2
done
wait "$pid" || echo "Load stopped"
sleep 10
for file in bench-results/load-*.json; do
  node -e 'const r=require("./"+process.argv[1]); const v=r.results;console.log("RESULT",r.config.clients,v.initialSyncMs,v.latencyMs.p99,v.achievedTxPerSec,v.converged,v.sloFailures,v.anomalies)' "$file"
done
node -e 'const r=require("./bench-results/load-"+process.env.TARGET+".json");if (!r.results.converged || r.results.sloFailures.length || r.results.writeErrors || r.results.droppedOverload)process.exit(1)'
