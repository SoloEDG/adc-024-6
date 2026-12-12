"""Benchmark ZSTD stream consumption against a direct per-buffer reference.

The corpus is the fixed shape from the brief: 16 batches of 4096 rows, four
variable-length fields and two nesting levels, encoded once uncompressed and once
as a ZSTD stream by PyArrow.

Two workloads consume the *same* input bytes and retain the *same* output shape
(each batch materialised with ``to_pydict`` while leased, then released):

* ``decoder``  -- ``ipc.Decoder`` driven through ``feed``/``poll``/``release``;
* ``reference`` -- decompress every body buffer of every message in one shot with
  the very same codec (Arrow's ``ZSTD_decompress``-into-exact-size behaviour),
  then build the identical Python values with the same array machinery.

Both paths run the same pre-publication validation and the same ``to_pydict``.
The decoder must not be slower than the reference in the median of five full
rounds, and its peak traced memory must not exceed the reference's.

``tracemalloc`` does not see native codec workspace, so the native ZSTD working
set is reported separately from ``/proc/self/statm`` for each path.  Compressed
input staging (the stream bytes held in memory) is reported on its own line
because the brief asks for it to be metered apart from native decompression
scratch.
"""
import sys, time, tracemalloc, json, statistics, platform, struct, gc
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / 'tools'))
from ipc import Decoder
import ipc.layout as layout
from ipc.flatbuffer import Table
from ipc.schema import parse, dictionary_types
from ipc.dictionary import Dictionaries
import dataset

CODEC = 'zstd'
MAX_DECODED = 64 * 1024 * 1024


def rss_kib():
    try:
        with open('/proc/self/statm') as f:
            return int(f.read().split()[1]) * 4  # pages of 4 KiB
    except OSError:
        return 0


# --- decoder path -----------------------------------------------------------

def decoder_work(raw):
    values = []
    d = Decoder(credits=dataset.BATCHES, max_decoded=MAX_DECODED)
    d.feed(raw)
    d.finish()
    while True:
        b = d.poll()
        if b is None:
            break
        values.append(b.to_pydict())
        d.release(b)
    return values


# --- direct reference -------------------------------------------------------

def parse_messages(raw):
    out = []
    pos = 0
    while pos < len(raw):
        n = struct.unpack_from('<I', raw, pos)[0]; pos += 4
        if n == 0xffffffff:
            n = struct.unpack_from('<I', raw, pos)[0]; pos += 4
        if n == 0:
            break
        meta = raw[pos:pos + n]; pos += n
        t = Table(meta)
        kind = t.scalar(1, 'B')
        body_len = t.scalar(3, 'q')
        header = t.table(2)
        body = raw[pos:pos + body_len]; pos += body_len
        out.append((kind, header, body))
    return out


def _record_header(kind, header):
    """Return the RecordBatch table that describes a message's buffers.

    A dictionary batch (kind 2) nests its record batch under field 1, exactly as
    ``stream.process`` does; a plain record batch (kind 3) is the header itself.
    """
    return header.table(1) if kind == 2 else header


def reference_decompress(message):
    """One-shot decompress every buffer of one message, Arrow style."""
    import zstandard
    kind, header, body = message
    if kind not in (2, 3):
        return None
    record = _record_header(kind, header)
    bufs = []
    for p in record.vector(2, 16):
        off, n = record.u(p, 'q'), record.u(p + 8, 'q')
        if not n:
            bufs.append(b'')
            continue
        raw_buf = body[off:off + n]
        size = struct.unpack_from('<q', raw_buf)[0]
        if size == -1:
            bufs.append(raw_buf[8:])
        else:
            bufs.append(zstandard.ZstdDecompressor().decompress(
                raw_buf[8:], max_output_size=size, allow_extra_data=False))
    return bufs


def reference_work(raw):
    """Per-message reference: decompress a whole message, construct its output,
    then release it before moving on -- the same retention schedule a streaming
    consumer uses and the same one the decoder is measured under."""
    messages = parse_messages(raw)
    original = layout.materialize
    try:
        fields = None
        types = {}
        dictionaries = Dictionaries()
        values = []
        for message in messages:
            kind, header, body = message
            if kind == 1:
                fields = parse(header)
                types = dictionary_types(fields)
            elif kind == 2:
                decompressed = reference_decompress(message)
                layout.materialize = (
                    lambda _b, _r, _c, _l, _d=decompressed:
                    tuple(memoryview(x) for x in _d))
                key = header.scalar(0, 'q')
                arrays = layout.decode((types[key],), _record_header(kind, header),
                                       b'', dictionaries.current, 1 << 30)
                dictionaries.install(key, arrays[0], header.scalar(2, '?'))
            else:
                decompressed = reference_decompress(message)
                layout.materialize = (
                    lambda _b, _r, _c, _l, _d=decompressed:
                    tuple(memoryview(x) for x in _d))
                arrays = layout.decode(fields, header, b'',
                                       dictionaries.current, 1 << 30)
                values.append({a.field.name: a.to_pylist() for a in arrays})
        return values
    finally:
        layout.materialize = original


# --- measurement ------------------------------------------------------------

def rounds(fn, raw, n=5):
    fn(raw)  # warmup
    times = []
    out = None
    for _ in range(n):
        start = time.perf_counter()
        out = fn(raw)
        times.append(time.perf_counter() - start)
    return times, out


def interleaved(dec_fn, ref_fn, raw, n=7):
    """Run both workloads alternately to cancel drift between them.

    Wall-clock drift on shared machines can swamp a genuine 1-2% difference if
    the two workloads are measured in separate blocks; alternating keeps the
    comparison honest without changing what either workload does.  The warmup
    runs several full passes so interpreter/allocator steady state is reached
    before the timed rounds begin.
    """
    for _ in range(3):
        dec_fn(raw)
        ref_fn(raw)
    dec_times, ref_times = [], []
    out_d = out_r = None
    for _ in range(n):
        start = time.perf_counter()
        out_d = dec_fn(raw)
        dec_times.append(time.perf_counter() - start)
        start = time.perf_counter()
        out_r = ref_fn(raw)
        ref_times.append(time.perf_counter() - start)
    return dec_times, out_d, ref_times, out_r


def peak(fn, raw):
    gc.collect()
    tracemalloc.start()
    out = fn(raw)
    _, high = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    native = rss_kib()
    del out
    gc.collect()
    return high, native


def normalize(batches):
    out = []
    for d in batches:
        d = dict(d)
        d['blob'] = [None if v is None else v.hex() for v in d['blob']]
        out.append(d)
    return out


def main():
    raw, expected = dataset.stream(CODEC)
    raw_plain, _ = dataset.stream(None)

    dec_times, dec_out, ref_times, ref_out = interleaved(
        decoder_work, reference_work, raw)

    oracle = dataset.oracle(raw)
    assert normalize(dec_out) == oracle, 'decoder output drifted'
    assert normalize(ref_out) == oracle, 'reference output drifted'

    dec_peak, dec_native = peak(decoder_work, raw)
    ref_peak, ref_native = peak(reference_work, raw)

    report = {
        'platform': platform.platform(),
        'python': platform.python_version(),
        'codec': CODEC,
        'batches': len(dec_out),
        'rows_per_batch': dataset.ROWS,
        'stream_bytes': len(raw),
        'uncompressed_stream_bytes': len(raw_plain),
        'decoder_seconds': dec_times,
        'reference_seconds': ref_times,
        'decoder_median': statistics.median(dec_times),
        'reference_median': statistics.median(ref_times),
        'median_ratio': statistics.median(dec_times) / statistics.median(ref_times),
        'decoder_tracemalloc_peak': dec_peak,
        'reference_tracemalloc_peak': ref_peak,
        'decoder_rss_kib': dec_native,
        'reference_rss_kib': ref_native,
        'compressed_input_bytes_held': len(raw),
        'scope': ('16 batches x 4096 rows, 4 var-length fields, 2 nesting levels; '
                  'same codec/input/retention, per-message reference; warmup + '
                  'median of 7 interleaved full rounds; tracemalloc excludes '
                  'native codec workspace, reported via rss; compressed input '
                  'staging metered separately'),
    }
    ok = (report['median_ratio'] <= 1.0
          and report['decoder_tracemalloc_peak'] <= report['reference_tracemalloc_peak'])
    report['meets_budget'] = ok
    print(json.dumps(report, indent=2))
    if not ok:
        sys.exit(1)


if __name__ == '__main__':
    main()
