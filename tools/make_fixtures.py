"""PyArrow is an independent writer/oracle, never imported by ipc/."""
from pathlib import Path
import json
import pyarrow as pa
import pyarrow.ipc as ipc
P=Path(__file__).resolve().parents[1]/'fixtures';P.mkdir(exist_ok=True)
def write(name,batches,compression=None,delta=False):
    sink=pa.BufferOutputStream()
    opts=ipc.IpcWriteOptions(compression=compression,emit_dictionary_deltas=delta)
    with ipc.new_stream(sink,batches[0].schema,options=opts) as writer:
        for b in batches:writer.write_batch(b)
    raw=sink.getvalue().to_pybytes();(P/(name+'.arrows')).write_bytes(raw)
    (P/(name+'.json')).write_text(json.dumps([b.to_pydict() for b in batches],ensure_ascii=False))
base=pa.record_batch([
    pa.array([1,None,-4,9],type=pa.int32()),pa.array([True,False,None,True]),
    pa.array(['中文',None,'','xyz']),
    pa.array([[1,None],None,[],[9]],type=pa.list_(pa.int64())),
    pa.array([{'x':1},{'x':None},None,{'x':4}],type=pa.struct([('x',pa.int32())]))
],names=['integer','flag','text','items','object'])
write('nested',[base,base]);write('lz4',[base,base],'lz4');write('zstd',[base,base],'zstd')
def dictionary(values):
    return pa.record_batch([pa.DictionaryArray.from_arrays(pa.array([0,1,None,0],type=pa.int32()),pa.array(values))],names=['label'])
write('replacement',[dictionary(['old','blue']),dictionary(['new','green'])])
write('delta',[dictionary(['old','blue']),dictionary(['old','blue','more'])],delta=True)
print('pyarrow',pa.__version__,'fixtures',list(P.glob('*.arrows')))
