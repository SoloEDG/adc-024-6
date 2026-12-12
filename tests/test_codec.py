"""Direct tests for the bounded ZSTD/LZ4 per-buffer decoders.

These exercise the guarantees the brief calls out: a declaration is never
trusted, a small declaration backed by a large frame stops at the bound instead
of expanding the whole buffer, trailing data and truncation are rejected, and a
declared length of zero is verified rather than short-circuited.
"""
import struct
import unittest

import lz4.frame as lz4f
import zstandard as zstd

from ipc.codec import decompress_lz4, decompress_zstd
from ipc.flatbuffer import FormatError


def zstd_frame(data, **kw):
    return zstd.ZstdCompressor(**kw).compress(data)


def lz4_frame(data, store_size=False):
    return lz4f.compress(data, store_size=store_size)


def lying_content_size_frame(actual, declared):
    """Build a zstd frame for ``actual`` bytes whose header claims ``declared``.

    Only single-segment frames with a 4-byte content-size field are supported,
    so ``actual`` must be large enough for zstd to choose that encoding.
    """
    frame = bytearray(zstd_frame(b'A' * actual))
    fhd = frame[4]
    p = 5
    if not ((fhd >> 5) & 1):
        p += 1
    p += (0, 1, 2, 4)[fhd & 3]
    fcs_flag = fhd >> 6
    assert fcs_flag == 2, 'helper only supports 4-byte content sizes'
    struct.pack_into('<I', frame, p, declared)
    return bytes(frame)


class ZstdDecoderTests(unittest.TestCase):
    def test_roundtrip_sizes(self):
        for n in (0, 1, 4, 819, 5000, 16388, 65536, 100260, 262144):
            for kw in ({}, {'write_content_size': False}, {'write_checksum': True}):
                data = (b'abcdefgh \n' * ((n // 9) + 1))[:n]
                frame = zstd_frame(data, **kw)
                self.assertEqual(bytes(decompress_zstd(frame, n)), data, (n, kw))

    def test_trailing_data_rejected(self):
        data = b'hello world ' * 100
        frame = zstd_frame(data)
        for extra in (b'X', b'GARBAGE', frame):
            with self.assertRaises(FormatError):
                decompress_zstd(frame + extra, len(data))

    def test_truncation_rejected(self):
        data = b'hello world ' * 100
        frame = zstd_frame(data)
        for drop in range(1, 12):
            with self.assertRaises(FormatError):
                decompress_zstd(frame[:-drop], len(data))

    def test_size_mismatch_rejected(self):
        data = b'hello world ' * 100
        frame = zstd_frame(data)
        with self.assertRaises(FormatError):
            decompress_zstd(frame, len(data) - 1)
        with self.assertRaises(FormatError):
            decompress_zstd(frame, len(data) + 1)

    def test_zero_declaration_is_verified(self):
        empty = zstd_frame(b'')
        self.assertEqual(bytes(decompress_zstd(empty, 0)), b'')
        self.assertEqual(bytes(decompress_zstd(zstd_frame(b'', write_content_size=False), 0)), b'')
        # An empty frame followed by bytes is trailing data, not a valid empty value.
        for bad in (empty + b'X', empty + empty):
            with self.assertRaises(FormatError):
                decompress_zstd(bad, 0)
        # A frame that claims zero but expands must not pass the zero path.
        lie = lying_content_size_frame(100000, 0)
        with self.assertRaises(FormatError):
            decompress_zstd(lie, 0)

    def test_small_declaration_does_not_expand(self):
        # 4 MiB of zeros compresses to a few KiB.  A 16-byte declaration must be
        # rejected without materialising the 4 MiB expansion.
        big = b'\0' * (4 * 1024 * 1024)
        for frame in (zstd_frame(big), zstd_frame(big, write_content_size=False)):
            with self.assertRaises(FormatError):
                decompress_zstd(frame, 16)

    def test_skippable_frame_rejected(self):
        skip = struct.pack('<II', 0x184D2A50, 4) + b'ABCD'
        with self.assertRaises(FormatError):
            decompress_zstd(skip, 0)

    def test_garbage_rejected(self):
        for payload in (b'', b'\x00\x01\x02\x03', b'\x28\xb5\x2f\xfd'):
            with self.assertRaises(FormatError):
                decompress_zstd(payload, 4)


class Lz4DecoderTests(unittest.TestCase):
    def test_roundtrip_sizes(self):
        for n in (0, 1, 4, 819, 5000, 16388, 65536, 100260, 262144):
            data = (b'abcdefgh \n' * ((n // 9) + 1))[:n]
            for store in (True, False):
                frame = lz4_frame(data, store_size=store)
                self.assertEqual(bytes(decompress_lz4(frame, n)), data, (n, store))

    def test_trailing_data_rejected(self):
        data = b'hello world ' * 100
        frame = lz4_frame(data)
        for extra in (b'X', b'GARBAGE', frame):
            with self.assertRaises(FormatError):
                decompress_lz4(frame + extra, len(data))

    def test_truncation_rejected(self):
        data = b'hello world ' * 100
        frame = lz4_frame(data)
        for drop in range(1, 6):
            with self.assertRaises(FormatError):
                decompress_lz4(frame[:-drop], len(data))

    def test_size_mismatch_rejected(self):
        data = b'hello world ' * 100
        frame = lz4_frame(data)
        with self.assertRaises(FormatError):
            decompress_lz4(frame, len(data) - 1)
        with self.assertRaises(FormatError):
            decompress_lz4(frame, len(data) + 1)

    def test_zero_declaration(self):
        self.assertEqual(bytes(decompress_lz4(lz4_frame(b''), 0)), b'')
        with self.assertRaises(FormatError):
            decompress_lz4(b'', 0)  # empty payload is not a frame

    def test_small_declaration_does_not_expand(self):
        big = b'\0' * (4 * 1024 * 1024)
        with self.assertRaises(FormatError):
            decompress_lz4(lz4_frame(big), 16)


if __name__ == '__main__':
    unittest.main()
