from pathlib import Path
import os
if 'stagger' in os.environ['PROFILE']:
 for name in ['src/http/handler.ts','src/live/http-handler.ts','src/http/sync-protocol.ts']:
  p=Path(name)
  p.write_bytes(Path('bench/spread/'+p.name+'.txt').read_bytes())
