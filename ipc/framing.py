import struct
from .flatbuffer import Table,FormatError
class Framer:
    """Complete-message accumulation with explicit accepted byte count upstream."""
    def __init__(self,limit=16*1024*1024):
        self.pending=bytearray();self.stage='prefix';self.want=4;self.meta=None;self.limit=limit;self.ended=False
    def append(self,data):
        if self.ended and data:raise FormatError('bytes after EOS')
        n=min(len(data),self.want-len(self.pending));self.pending.extend(data[:n]);return n
    def ready(self):return len(self.pending)==self.want
    def advance(self):
        if not self.ready():return None
        b=bytes(self.pending);self.pending.clear()
        if self.stage in ('prefix','length'):
            n=struct.unpack('<I',b)[0]
            if self.stage=='prefix' and n==0xffffffff:self.stage='length';self.want=4;return None
            if n==0:self.ended=True;self.stage='ended';self.want=0;return None
            if n>self.limit:raise FormatError('metadata limit')
            self.stage='metadata';self.want=n;return None
        if self.stage=='metadata':
            t=Table(b)
            if t.scalar(0,'h')!=4:raise FormatError('metadata V5 required')
            n=t.scalar(3,'q')
            if n<0 or n>self.limit:raise FormatError('body limit')
            self.meta=b;self.stage='body';self.want=n;return None
        if self.stage=='body':
            out=(self.meta,b);self.meta=None;self.stage='prefix';self.want=4;return out
        raise FormatError('ended')
    def finish(self):
        if self.pending or self.stage not in ('prefix','ended'):raise FormatError('truncated '+self.stage)
