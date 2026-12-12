import unittest, json, random, struct, sys
from pathlib import Path
from ipc import Decoder
from ipc.flatbuffer import FormatError

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'tools'))
import dataset

P = Path(__file__).resolve().parents[1] / 'fixtures'


def normalize(batches):
    """Match the JSON-safe dataset form (blob is hex-encoded)."""
    out = []
    for d in batches:
        d = dict(d)
        if 'blob' in d:
            d['blob'] = [v if v is None or isinstance(v, str) else v.hex()
                         for v in d['blob']]
        out.append(d)
    return out


def _message_offsets(raw):
    """Byte offset where each encapsulated message begins (plus the EOS)."""
    from ipc.flatbuffer import Table
    offsets = []
    pos = 0
    while pos < len(raw):
        offsets.append(pos)
        n = struct.unpack_from('<I', raw, pos)[0]; pos += 4
        if n == 0xffffffff:
            n = struct.unpack_from('<I', raw, pos)[0]; pos += 4
        if n == 0:
            offsets.append(pos)
            break
        meta = raw[pos:pos + n]; pos += n
        pos += Table(meta).scalar(3, 'q')
    return offsets


def _first_buffer(raw, begin):
    """Return ``(body_offset, buffer_length)`` of the first non-empty buffer."""
    from ipc.flatbuffer import Table
    pos = begin + 4
    n = struct.unpack_from('<I', raw, begin)[0]
    if n == 0xffffffff:
        n = struct.unpack_from('<I', raw, pos)[0]; pos += 4
    meta = raw[pos:pos + n]; pos += n
    header = Table(meta).table(2)
    for p in header.vector(2, 16):
        off, ln = header.u(p, 'q'), header.u(p + 8, 'q')
        if ln:
            return pos + off, ln
    raise AssertionError('no non-empty buffer')


def run(raw, chunks, credits=2, **kw):
    d = Decoder(credits=credits, **kw)
    out = []
    offset = 0
    for size in chunks:
        end = min(len(raw), offset + size)
        while offset < end:
            n = d.feed(raw[offset:end]); offset += n
            while True:
                b = d.poll()
                if b is None: break
                out.append(normalize([b.to_pydict()])[0]); d.release(b)
            if n == 0: raise RuntimeError('no progress')
    while True:
        b = d.poll()
        if b is None: break
        out.append(normalize([b.to_pydict()])[0]); d.release(b)
    d.finish()
    return out


def run_batchwise(raw, credits=2, **kw):
    """Feed a whole stream, then poll/release every batch in order."""
    d = Decoder(credits=credits, **kw)
    n = d.feed(raw)
    assert n == len(raw)
    d.finish()
    out = []
    while True:
        b = d.poll()
        if b is None: break
        out.append(normalize([b.to_pydict()])[0]); d.release(b)
    return out


class DecodeTests(unittest.TestCase):
    def test_oracle_and_all_single_cuts(self):
        for name in ['nested', 'lz4', 'zstd', 'replacement', 'delta']:
            raw = (P / (name + '.arrows')).read_bytes()
            expected = json.loads((P / (name + '.json')).read_text())
            self.assertEqual(run(raw, [len(raw)]), expected)
            self.assertEqual(run(raw, [1] * len(raw)), expected)
            for cut in range(len(raw) + 1):
                self.assertEqual(run(raw, [cut, len(raw) - cut]), expected, (name, cut))

    def test_random_chunks(self):
        for name in ['lz4', 'zstd']:
            raw = (P / (name + '.arrows')).read_bytes()
            rng = random.Random(24)
            expected = json.loads((P / (name + '.json')).read_text())
            for _ in range(100):
                chunks = [rng.randint(1, 37) for _ in range(len(raw))]
                self.assertEqual(run(raw, chunks), expected, name)

    def test_old_dictionary_and_credit(self):
        raw = (P / 'replacement.arrows').read_bytes()
        d = Decoder(credits=2)
        n = d.feed(raw)
        a = d.poll(); b = d.poll()
        self.assertEqual(a.to_pydict()['label'][0], 'old')
        self.assertEqual(b.to_pydict()['label'][0], 'new')
        self.assertEqual(d.feed(raw[n:]), 0)
        d.release(b); d.release(a)
        d.feed(raw[n:]); d.finish()
        with self.assertRaises(RuntimeError):
            a.to_pydict()

    def test_truncation(self):
        # Transport close at an actual complete-message boundary is legal; any
        # other cut must be reported by finish().  Applies to all codecs.
        for name in ['nested', 'lz4', 'zstd']:
            raw = (P / (name + '.arrows')).read_bytes()
            for end in range(1, len(raw)):
                d = Decoder(credits=100)
                d.feed(raw[:end])
                clean = not d.framer.pending and d.framer.stage in ('prefix', 'ended')
                if clean:
                    d.finish()
                else:
                    with self.assertRaises(FormatError):
                        d.finish()

    def test_fail_sticky(self):
        d = Decoder(max_message=10)
        with self.assertRaises(FormatError):
            d.feed(b'\xff\xff\xff\xff\xff\x00\x00\x00')
        with self.assertRaises(FormatError):
            d.feed(b'')

    def test_eos(self):
        d = Decoder()
        d.feed(b'\xff\xff\xff\xff\0\0\0\0'); d.finish()
        with self.assertRaises(FormatError):
            d.feed(b'x')


class ZstdCodecTests(unittest.TestCase):
    """ZSTD acceptance, generated with PyArrow as an independent writer."""

    @classmethod
    def setUpClass(cls):
        cls.streams = {c: dataset.stream(c) for c in (None, 'lz4', 'zstd')}
        cls.oracle = {c: dataset.oracle(raw) for c, (raw, _) in cls.streams.items()}

    def test_identical_logic_across_codecs(self):
        _, exp = self.streams[None]
        for codec in ('lz4', 'zstd'):
            raw, _ = self.streams[codec]
            got = run_batchwise(raw, credits=32, max_decoded=64 * 1024 * 1024)
            self.assertEqual(got, exp, codec)
            self.assertEqual(self.oracle[codec], exp, codec)
            self.assertEqual(len(got), dataset.BATCHES)

    def test_every_byte_cut(self):
        # Exhaustive cuts on a small ZSTD stream that still contains several
        # messages (schema, two record batches, EOS).
        raw = (P / 'zstd.arrows').read_bytes()
        expected = json.loads((P / 'zstd.json').read_text())
        self.assertEqual(run(raw, [1] * len(raw)), expected)
        for cut in range(len(raw) + 1):
            self.assertEqual(run(raw, [cut, len(raw) - cut]), expected, cut)

    def test_cuts_across_large_stream_messages(self):
        # For the 16-batch stream, cut at each message boundary and just inside
        # the following message; every reassembly must match exactly.
        raw, exp = self.streams['zstd']
        starts = _message_offsets(raw)
        points = set(starts)
        for s in starts:
            for delta in (1, 4, 8, 17, 64, 256):
                if s + delta < len(raw): points.add(s + delta)
        points = sorted(p for p in points if 0 < p < len(raw))
        for cut in points:
            self.assertEqual(run(raw, [cut, len(raw) - cut]), exp, cut)

    def test_truncated_last_frame(self):
        # Truncating inside the final record-batch message must fail-stop at
        # finish() while every batch already published stays fully readable.
        raw, _ = self.streams['zstd']
        starts = _message_offsets(raw)
        begin, end = starts[-3], starts[-2]  # last record-batch message
        body, blen = _first_buffer(raw, begin)
        cuts = {begin + 1, begin + 5, begin + 8, body, body + blen - 1,
                body + blen // 2, body + blen, end - 1}
        for cut in sorted(c for c in cuts if begin < c < end):
            d = Decoder(credits=64, max_decoded=64 * 1024 * 1024)
            try:
                d.feed(raw[:cut])
            except FormatError:
                pass
            with self.assertRaises(FormatError):
                d.finish()
            for b in list(d.queue):
                self.assertEqual(len(b.to_pydict()['text']), dataset.ROWS)

    def test_trailing_garbage_in_compressed_message(self):
        # Bytes after a complete body are a framing error, not a partial batch.
        raw, _ = self.streams['zstd']
        with self.assertRaises(FormatError):
            run(raw + b'EXTRA', [len(raw) + 5])

    def test_mixed_raw_and_compressed_buffers(self):
        # The dataset mixes empty (raw) validity buffers with compressed value
        # buffers in the same message; both must survive.
        raw, exp = self.streams['zstd']
        got = run_batchwise(raw, credits=32, max_decoded=64 * 1024 * 1024)
        self.assertEqual(got, exp)

    def test_message_count_and_values(self):
        raw, exp = self.streams['zstd']
        got = run_batchwise(raw, credits=32)
        self.assertEqual(len(got), dataset.BATCHES)
        for a, b in zip(got, exp):
            for name in dataset.NAMES:
                self.assertEqual(a[name], b[name], name)

    def test_message_budget_is_actual_output(self):
        # max_decoded applies to one message: the sum of the *actual* decoded
        # length of its buffers.  Exactly enough passes; one byte less fails.
        raw, _ = self.streams['zstd']
        sizes = _message_logical_sizes(raw)
        largest = max(sizes)
        self.assertEqual(
            len(run_batchwise(raw, credits=32, max_decoded=largest)), dataset.BATCHES)
        d = Decoder(credits=32, max_decoded=largest - 1)
        with self.assertRaises(FormatError):
            d.feed(raw)

    def test_old_batches_survive_late_failure(self):
        # Corrupt the declared length of a buffer in the last record batch.
        # That batch must not be published, earlier batches stay readable, and
        # the decoder fail-stops for all later input.
        raw, _ = self.streams['zstd']
        starts = _message_offsets(raw)
        begin = starts[-3]
        body, blen = _first_buffer(raw, begin)
        bad = bytearray(raw)
        declared = struct.unpack_from('<q', bad, body)[0]
        struct.pack_into('<q', bad, body, declared + 1)
        d = Decoder(credits=64, max_decoded=64 * 1024 * 1024)
        with self.assertRaises(FormatError):
            d.feed(bytes(bad))
        published = []
        while True:
            b = d.poll()
            if b is None: break
            published.append(b)
        self.assertEqual(len(published), dataset.BATCHES - 1)  # no partial batch
        for b in published:
            self.assertEqual(len(b.to_pydict()['text']), dataset.ROWS)
        with self.assertRaises(FormatError):
            d.finish()
        with self.assertRaises(FormatError):
            d.feed(b'')

    def test_deceptive_declaration_does_not_expand(self):
        # Replace a buffer's declared length with a tiny value while the frame
        # still expands to the original (larger) output; the batch must be
        # rejected and never published.
        raw, _ = self.streams['zstd']
        starts = _message_offsets(raw)
        begin = starts[-3]
        body, blen = _first_buffer(raw, begin)
        bad = bytearray(raw)
        struct.pack_into('<q', bad, body, 16)
        d = Decoder(credits=64, max_decoded=64 * 1024 * 1024)
        with self.assertRaises(FormatError):
            d.feed(bytes(bad))
        self.assertIsNotNone(d.error)
        self.assertEqual(len(d.queue), dataset.BATCHES - 1)

    def test_cross_frame_strings(self):
        # Feed one byte at a time: string values and nested list values must
        # reassemble across transport chunk boundaries identically.
        raw, exp = self.streams['zstd']
        self.assertEqual(run(raw, [1] * len(raw)), exp)

    def test_peak_within_decoded_budget(self):
        # The decode payload peak must stay within the normal-data decoded
        # budget for one message; compressed staging must not blow it up.
        import tracemalloc
        raw, _ = self.streams['zstd']
        sizes = _message_logical_sizes(raw)
        budget = max(sizes)
        tracemalloc.start()
        d = Decoder(credits=2, max_decoded=budget)
        d.feed(raw); d.finish()
        while True:
            b = d.poll()
            if b is None: break
            d.release(b)
        _, peak = tracemalloc.get_traced_memory()
        tracemalloc.stop()
        # A few batches may be in flight under the credit cap; allow the budget
        # scale of a couple of messages, not an unbounded accumulation.
        self.assertLess(peak, 4 * budget)

    def test_zstd_dictionary_messages(self):
        # Dictionary batches are themselves compressed messages with the record
        # batch nested under field 1; replacement and delta must both decode.
        import pyarrow as pa
        import pyarrow.ipc as ipc
        for delta in (False, True):
            batches = [
                _dict_batch(pa, ['old', 'blue'], [0, 1, None, 0]),
                _dict_batch(pa, ['old', 'blue', 'more'], [2, 1, 0, 2]),
            ]
            sink = pa.BufferOutputStream()
            with ipc.new_stream(
                    sink, batches[0].schema,
                    options=ipc.IpcWriteOptions(compression='zstd',
                                                emit_dictionary_deltas=delta)) as w:
                for b in batches:
                    w.write_batch(b)
            got = run_batchwise(sink.getvalue().to_pybytes(), credits=8)
            self.assertEqual(got, [b.to_pydict() for b in batches], delta)


def _dict_batch(pa, values, indices):
    return pa.record_batch([pa.DictionaryArray.from_arrays(
        pa.array(indices, type=pa.int32()), pa.array(values))], names=['label'])


def _message_logical_sizes(raw):
    from ipc.flatbuffer import Table
    sizes = []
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
        bl = t.scalar(3, 'q')
        header = t.table(2)
        body = raw[pos:pos + bl]; pos += bl
        if kind != 3:
            continue
        total = 0
        for p in header.vector(2, 16):
            off, ln = header.u(p, 'q'), header.u(p + 8, 'q')
            if not ln:
                continue
            declared = struct.unpack_from('<q', body, off)[0]
            total += (ln - 8) if declared == -1 else declared
        sizes.append(total)
    return sizes


if __name__ == '__main__':
    unittest.main()
