"""Decoded immutable storage, including per-buffer compressed representations."""
import struct
from .flatbuffer import FormatError

def materialize(body,ranges,compression,max_decoded):
    codec=None
    if compression:
        codec=compression.scalar(0,'b')
        if codec!=0 or compression.scalar(1,'b')!=0:raise FormatError('unsupported codec')
    output=[];decoded=0
    for off,n in ranges:
        if min(off,n)<0 or off+n>len(body) or off%8:raise FormatError('body range')
        raw=memoryview(body)[off:off+n]
        if codec is not None and n:
            if n<8:raise FormatError('compressed length prefix')
            size=struct.unpack_from('<q',raw)[0]
            if size==-1:raw=raw[8:]
            else:
                if size<0 or decoded+size>max_decoded:raise FormatError('decoded limit')
                import lz4.frame
                try:
                    content,consumed=lz4.frame.decompress(raw[8:],return_bytes_read=True)
                except Exception as e:raise FormatError('invalid LZ4') from e
                if consumed!=len(raw)-8 or len(content)!=size:raise FormatError('decompressed size')
                raw=memoryview(content)
        decoded+=len(raw)
        if decoded>max_decoded:raise FormatError('decoded limit')
        output.append(raw)
    return tuple(output)
