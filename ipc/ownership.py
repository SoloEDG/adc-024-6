"""Decoded immutable storage, including per-buffer compressed representations.

Body buffers are turned into immutable owners, either as a zero-copy
``memoryview`` into the message body (verbatim buffers) or as the freshly
allocated ``bytes`` returned by the bounded decoders in :mod:`ipc.codec`.
Keeping compressed output as plain ``bytes`` matches what a one-shot decode of
the same buffer produces and avoids an extra ``memoryview`` indirection on every
value read.

The decoded budget covers the *actual* output of every buffer in one message,
compressed or not.  Each buffer is checked against the remaining budget before
its decompressor is allowed to run, and each decoder is itself capped at the
declared length, so a buffer whose declaration exceeds the budget never expands.
Declarations are additionally cross-checked against the produced length, so a
truthful declaration is never taken as proof of the output size.
"""
import struct
from .flatbuffer import FormatError
from .codec import decompress_lz4, decompress_zstd

_CODECS = {0: 'lz4', 1: 'zstd'}


def materialize(body, ranges, compression, max_decoded):
    codec = None
    if compression is not None:
        code = compression.scalar(0, 'b')
        method = compression.scalar(1, 'b')
        if code not in _CODECS or method != 0:
            raise FormatError('unsupported codec')
        codec = _CODECS[code]
    output = []
    decoded = 0
    for off, n in ranges:
        if min(off, n) < 0 or off + n > len(body) or off % 8:
            raise FormatError('body range')
        raw = memoryview(body)[off:off + n]
        if codec is not None and n:
            if n < 8:
                raise FormatError('compressed length prefix')
            size = struct.unpack_from('<q', raw)[0]
            if size == -1:
                raw = raw[8:]
            elif size < 0:
                raise FormatError('decompressed size')
            else:
                if size > max_decoded - decoded:
                    raise FormatError('decoded limit')
                if codec == 'lz4':
                    raw = decompress_lz4(raw[8:], size)
                else:
                    raw = decompress_zstd(raw[8:], size)
        decoded += len(raw)
        if decoded > max_decoded:
            raise FormatError('decoded limit')
        output.append(raw)
    return tuple(output)
