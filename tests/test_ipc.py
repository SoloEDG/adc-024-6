import unittest,json,random
from pathlib import Path
from ipc import Decoder
from ipc.flatbuffer import FormatError
P=Path(__file__).resolve().parents[1]/'fixtures'
def run(raw,chunks,credits=2):
    d=Decoder(credits=credits);out=[];offset=0
    for size in chunks:
        end=min(len(raw),offset+size)
        while offset<end:
            n=d.feed(raw[offset:end]);offset+=n
            while True:
                b=d.poll()
                if b is None:break
                out.append(b.to_pydict());d.release(b)
            if n==0:raise RuntimeError('no progress')
    while True:
        b=d.poll()
        if b is None:break
        out.append(b.to_pydict());d.release(b)
    d.finish();return out
class DecodeTests(unittest.TestCase):
    def test_oracle_and_all_single_cuts(self):
        for name in ['nested','lz4','replacement','delta']:
            raw=(P/(name+'.arrows')).read_bytes();expected=json.loads((P/(name+'.json')).read_text())
            self.assertEqual(run(raw,[len(raw)]),expected)
            self.assertEqual(run(raw,[1]*len(raw)),expected)
            for cut in range(len(raw)+1):self.assertEqual(run(raw,[cut,len(raw)-cut]),expected,(name,cut))
    def test_random_chunks(self):
        raw=(P/'lz4.arrows').read_bytes();rng=random.Random(24)
        for _ in range(100):self.assertEqual(run(raw,[rng.randint(1,37) for _ in range(len(raw))]),json.loads((P/'lz4.json').read_text()))
    def test_old_dictionary_and_credit(self):
        raw=(P/'replacement.arrows').read_bytes();d=Decoder(credits=2);n=d.feed(raw);a=d.poll();b=d.poll()
        self.assertEqual(a.to_pydict()['label'][0],'old');self.assertEqual(b.to_pydict()['label'][0],'new')
        self.assertEqual(d.feed(raw[n:]),0)
        d.release(b);d.release(a);d.feed(raw[n:]);d.finish()
        with self.assertRaises(RuntimeError):a.to_pydict()
    def test_truncation(self):
        raw=(P/'nested.arrows').read_bytes()
        # Transport close at an actual complete-message boundary is legal.
        for end in range(1,len(raw)):
            d=Decoder(credits=100);d.feed(raw[:end])
            clean=not d.framer.pending and d.framer.stage in ('prefix','ended')
            if clean:d.finish()
            else:
                with self.assertRaises(FormatError):d.finish()
    def test_fail_sticky(self):
        d=Decoder(max_message=10)
        with self.assertRaises(FormatError):d.feed(b'\xff\xff\xff\xff\xff\x00\x00\x00')
        with self.assertRaises(FormatError):d.feed(b'')
    def test_eos(self):
        d=Decoder();d.feed(b'\xff\xff\xff\xff\0\0\0\0');d.finish()
        with self.assertRaises(FormatError):d.feed(b'x')
if __name__=='__main__':unittest.main()
