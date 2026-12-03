import contextlib
import importlib.util
import sys
import time
from pathlib import Path

handler_path = Path(sys.argv[1]).resolve()
manifest_path = Path(sys.argv[2]).resolve()

inputs = [manifest_path.parent / line.strip()
          for line in manifest_path.read_text().splitlines()
          if line.strip()]

sys.path.insert(0, str(handler_path.parent))
spec = importlib.util.spec_from_file_location("inference", handler_path)
module = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = module

with contextlib.redirect_stdout(sys.stderr):
    spec.loader.exec_module(module)
    infer = module.load()
    for path in inputs[:10]:
        infer(path)

print("READY", flush = True)

for line in sys.stdin:
    path = inputs[int(line)]
    with contextlib.redirect_stdout(sys.stderr):
        start = time.perf_counter_ns()
        infer(path)
        duration = max(1, time.perf_counter_ns() - start)
    print(duration, flush = True)
