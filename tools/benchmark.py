import sys,time,tracemalloc,json,statistics,platform
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from ipc import Decoder
P=Path(__file__).resolve().parents[1]
raw=(P/'fixtures/nested.arrows').read_bytes()
def work():
    values=[]
    for _ in range(100):
        d=Decoder(credits=100);d.feed(raw);d.finish()
        while True:
            b=d.poll()
            if b is None:break
            values.append(b.to_pydict());d.release(b)
    return values
work();times=[]
for _ in range(5):
    start=time.perf_counter();out=work();times.append(time.perf_counter()-start)
tracemalloc.start();out=work();current,peak=tracemalloc.get_traced_memory();tracemalloc.stop()
print(json.dumps({'platform':platform.platform(),'python':platform.python_version(),'streams':100,'batches':len(out),'seconds':times,'median':statistics.median(times),'tracemalloc_peak':peak,'scope':'100 streams decode+materialize outputs retained; prebuilt raw excluded; one warmup,5 timing,1 separate peak'},indent=2))
