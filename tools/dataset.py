"""Fixed-shape batch construction shared by the tests and the benchmark.

PyArrow is only used to build inputs and as an independent oracle; the ``ipc``
package never imports it.  The shape is fixed by the acceptance brief: 16
batches of 4096 rows, four variable-length columns and two levels of nesting.
"""
import random

ROWS = 4096
BATCHES = 16
NAMES = ('text', 'blob', 'items', 'nested')


def text_value(i):
    if i % 17 == 0:
        return None
    return ('value-%d-' % i) + ('abcdefgh' * (i % 5)) + ('中文' if i % 3 == 0 else '')


def blob_value(i):
    if i % 19 == 0:
        return None
    return ('bin%d-' % i).encode() * ((i % 4) + 1)


def items_value(i):
    if i % 23 == 0:
        return None
    return [None if j % 5 == 0 else i * 7 + j for j in range(i % 6)]


def nested_value(i):
    if i % 29 == 0:
        return None
    return [None if j % 4 == 0 else [(i + j) % 13, None, i % 11]
            for j in range(i % 4)]


def python_batches(seed=2024):
    """Deterministic list-of-dicts data, JSON-safe (blob is hex-encoded)."""
    rng = random.Random(seed)
    out = []
    for _ in range(BATCHES):
        offset = rng.randrange(1 << 20)
        out.append({
            'text': [text_value(offset + i) for i in range(ROWS)],
            'blob': [None if blob_value(offset + i) is None
                     else blob_value(offset + i).hex() for i in range(ROWS)],
            'items': [items_value(offset + i) for i in range(ROWS)],
            'nested': [nested_value(offset + i) for i in range(ROWS)],
        })
    return out


def arrow_batches():
    import pyarrow as pa
    batches = []
    for b in python_batches():
        batches.append(pa.record_batch([
            pa.array([None if v is None else v for v in b['text']], type=pa.utf8()),
            pa.array([None if v is None else bytes.fromhex(v) for v in b['blob']],
                     type=pa.binary()),
            pa.array(b['items'], type=pa.list_(pa.int32())),
            pa.array(b['nested'], type=pa.list_(pa.list_(pa.int32()))),
        ], names=list(NAMES)))
    return batches


def stream(compression=None):
    """Return ``(stream_bytes, expected_python_batches)`` written by PyArrow."""
    import pyarrow as pa
    import pyarrow.ipc as ipc
    batches = arrow_batches()
    sink = pa.BufferOutputStream()
    with ipc.new_stream(sink, batches[0].schema,
                        options=ipc.IpcWriteOptions(compression=compression)) as writer:
        for b in batches:
            writer.write_batch(b)
    return sink.getvalue().to_pybytes(), python_batches()


def oracle(raw):
    """Independently decode a stream with PyArrow and return Python batches."""
    import pyarrow as pa
    import pyarrow.ipc as ipc
    reader = ipc.open_stream(pa.BufferReader(raw))
    out = []
    for b in reader:
        d = b.to_pydict()
        d['blob'] = [None if v is None else v.hex() for v in d['blob']]
        out.append(d)
    return out
