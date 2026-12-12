from pathlib import Path
import sys
p=Path("src/http/server.ts")
s=p.read_text()
variant=sys.argv[1].split('-')[1]
if variant=='short':
 s=s.replace('config.headersTimeoutMs ?? 66_000','config.headersTimeoutMs ?? 5_000').replace('config.keepAliveTimeoutMs ?? 65_000','config.keepAliveTimeoutMs ?? 4_000')
elif variant.startswith('limit') or variant.startswith('late'):
 s=s.replace('  const handleNodeRequest = async (','''  let initial = 0;
  const queue: Array<() => void> = [];
  const handleNodeRequest = async (''')
 s=s.replace('    let cleanupAbortListeners:', '    let acquired = false;\n    let cleanupAbortListeners:')
 s=s.replace('      const plan = await coreHandler({','''      if (method === "GET" && parsedUrl.searchParams.get("offset") === "-1") {
        if (initial >= 32) await new Promise<void>(resolve => queue.push(resolve));
        else initial++;
        acquired = true;
        if (isResponseDestroyed(res)) return;
      }
      const plan = await coreHandler({''')
 s=s.replace('      if (cleanupAbortListeners) {','''      if (acquired) {
        const next = queue.shift();
        if (next) next();
        else initial--;
      }
      if (cleanupAbortListeners) {''')
 if variant.startswith('late'):
  a=s.index('      if (method === "GET" && parsedUrl.searchParams.get("offset")')
  b=s.index('      const plan = await coreHandler',a)
  guard=s[a:b]
  s=s[:a]+s[b:]
  s=s.replace('          const { rawItems, trailingJson } = plan.body;',guard+'          const { rawItems, trailingJson } = plan.body;')
elif variant=='small':
 s=s.replace('gzipAsyncFn(rawBuf, { level: 4 })','gzipAsyncFn(rawBuf, { level: 4, memLevel: 5, windowBits: 13 })')
elif variant=='gzip':
 s=s.replace('  const gzipAsync = promisify(zlib.gzip);','''  const compress = promisify(zlib.gzip);
  let active = 0;
  const queue: Array<() => void> = [];
  const gzipAsync = async (buf: zlib.InputType, opts?: zlib.ZlibOptions) => {
    if (active >= 8) await new Promise<void>(resolve => queue.push(resolve));
    else active++;
    try { return await compress(buf, opts); }
    finally {
      const next = queue.shift();
      if (next) next();
      else active--;
    }
  };''')
elif variant!='base': raise ValueError(variant)
p.write_text(s)
