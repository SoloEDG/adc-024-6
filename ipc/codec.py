"""Bounded per-buffer decompression for the compressed body codecs.

Only the codecs the stream format admits are implemented: LZ4_FRAME and ZSTD.
Each helper receives the payload that follows Arrow's 8-byte little-endian
uncompressed-length prefix (``-1`` is handled by the caller as verbatim storage)
and the declared uncompressed length.

The declaration is checked against the frame header before any large allocation,
each decoder is capped at the declared length, and the produced length must equal
the declaration.  The compressed payload must be exactly one complete frame with
no trailing bytes.  Anything else is a hard ``FormatError``.

The helpers return the freshly allocated ``bytes`` produced by the native
decompressor (the verbatim ``-1`` case stays a zero-copy view in the ownership
layer), so the ownership layer can treat compressed and verbatim buffers
uniformly while value reads avoid an extra ``memoryview`` indirection.
"""
import struct
from .flatbuffer import FormatError

ZSTD_MAGIC = 0xFD2FB528
ZSTD_MAGIC_MASK = 0xFFFFFFF0
ZSTD_SKIPPABLE = 0x184D2A50


def _zstd_parameters(payload):
    """Return ``(skippable, content_size_or_None)`` for a zstd payload.

    ``content_size_or_None`` is ``None`` when the frame header omits the size.
    The header decode is a bounded read; it never expands the frame.
    """
    import zstandard
    if len(payload) < 5:
        raise FormatError('invalid ZSTD')
    magic = int.from_bytes(payload[0:4], 'little')
    if magic & ZSTD_MAGIC_MASK == ZSTD_SKIPPABLE:
        return True, None
    if magic != ZSTD_MAGIC:
        raise FormatError('invalid ZSTD')
    try:
        params = zstandard.get_frame_parameters(payload)
    except Exception as e:
        raise FormatError('invalid ZSTD') from e
    size = params.content_size
    if size in (zstandard.CONTENTSIZE_UNKNOWN, zstandard.CONTENTSIZE_ERROR):
        return False, None
    return False, size


def _zstd_frame_length(payload):
    """Return the byte length of the single zstd frame starting at ``payload``."""
    n = len(payload)
    if n < 5:
        raise FormatError('invalid ZSTD')
    fhd = payload[4]
    fcs_flag = fhd >> 6
    single = (fhd >> 5) & 1
    checksum = (fhd >> 2) & 1
    dict_flag = fhd & 3
    if fhd & 0x08 or dict_flag == 3 or (fcs_flag == 3 and not single):
        raise FormatError('invalid ZSTD')
    p = 5
    if not single:
        if p >= n:
            raise FormatError('invalid ZSTD')
        p += 1
    p += (0, 1, 2, 4)[dict_flag]
    fcs_len = (1 if single else 0) if fcs_flag == 0 else (0, 2, 4, 8)[fcs_flag]
    p += fcs_len
    while True:
        if p + 3 > n:
            raise FormatError('invalid ZSTD')
        header = payload[p] | payload[p + 1] << 8 | payload[p + 2] << 16
        p += 3
        last = header & 1
        block_type = (header >> 1) & 3
        size = header >> 3
        if block_type == 3:
            raise FormatError('invalid ZSTD')
        p += 1 if block_type == 1 else size
        if p > n:
            raise FormatError('invalid ZSTD')
        if last:
            break
    if checksum:
        p += 4
    if p > n:
        raise FormatError('invalid ZSTD')
    return p


class _BytesSource:
    """Minimal binary source for ``stream_reader`` without an extra copy."""
    __slots__ = ('_data', '_pos')

    def __init__(self, data):
        self._data = data
        self._pos = 0

    def read(self, size=-1):
        if size is None or size < 0:
            size = len(self._data) - self._pos
        end = min(self._pos + size, len(self._data))
        out = self._data[self._pos:end]
        self._pos = end
        return out


def _zstd_check_empty(payload):
    """Prove that a zstd payload expands to exactly zero bytes.

    ``ZstdDecompressor.decompress`` returns ``b''`` for any frame whose header
    declares zero content, without looking at the blocks, and treats a zero
    ``max_output_size`` as unbounded when the size is unknown.  Both cases would
    let a deceptive frame pass here, so the empty case is verified through the
    streaming path, which reads at most one byte of workspace.
    """
    import zstandard
    if _zstd_frame_length(payload) != len(payload):
        raise FormatError('compressed trailing data')
    try:
        reader = zstandard.ZstdDecompressor().stream_reader(
            _BytesSource(payload), read_across_frames=False, closefd=False)
        try:
            produced = reader.read(1)
        finally:
            reader.close()
    except Exception as e:
        raise FormatError('invalid ZSTD') from e
    if produced:
        raise FormatError('decompressed size')


def decompress_zstd(payload, declared):
    """Decompress one zstd frame into exactly ``declared`` bytes."""
    if declared < 0:
        raise FormatError('decompressed size')
    skippable, content = _zstd_parameters(payload)
    if skippable:
        raise FormatError('invalid ZSTD')
    if content is not None and content != declared:
        # Checked before allocating; a frame that declares a different size than
        # the budget-backed declaration never expands.  This also covers a frame
        # whose header claims a positive size while the caller declared zero.
        raise FormatError('decompressed size')
    if declared == 0:
        _zstd_check_empty(payload)
        return b''
    import zstandard
    try:
        # With a known content size this allocates exactly the already
        # budget-checked declaration; with an omitted size the bound keeps the
        # allocation at the declaration and errors if the frame expands past it.
        out = zstandard.ZstdDecompressor().decompress(
            payload, max_output_size=declared, allow_extra_data=False)
    except Exception as e:
        raise FormatError('invalid ZSTD') from e
    if len(out) != declared:
        raise FormatError('decompressed size')
    return out


def decompress_lz4(payload, declared):
    """Decompress one LZ4 frame into exactly ``declared`` bytes."""
    if declared < 0:
        raise FormatError('decompressed size')
    import lz4.frame
    decoder = lz4.frame.LZ4FrameDecompressor()
    try:
        # ``max_length`` caps the native output buffer at the declaration, so a
        # frame that expands past it is cut off rather than fully materialised.
        out = decoder.decompress(payload, max_length=declared)
    except Exception as e:
        raise FormatError('invalid LZ4') from e
    if not decoder.eof:
        # Truncated frame, or output larger than the declaration.
        raise FormatError('decompressed size')
    if decoder.unused_data:
        raise FormatError('compressed trailing data')
    if len(out) != declared:
        raise FormatError('decompressed size')
    return out
