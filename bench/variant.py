from pathlib import Path
import os
p=Path('src/http/sync-protocol.ts')
key=os.environ['PROFILE']
if 'base' not in key:
 width=25 if 'wide' in key else 15
 p.write_text(p.read_text().replace('    sseTimeoutMs,\n    isDraining,','    sseTimeoutMs: maximum,\n    isDraining,').replace('  const computeSseUpToDateLsn',f'  const sseTimeoutMs = maximum - 1000 * Math.floor(Math.random() * {width+1});\n  const computeSseUpToDateLsn'))
