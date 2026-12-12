"""Immutable column views keep each body's Python bytes owner alive."""
from dataclasses import dataclass
import struct
from .flatbuffer import FormatError
@dataclass(frozen=True)
class Array:
    field:object
    length:int
    validity:object
    buffers:tuple
    children:tuple=()
    dictionary:object=None
    def __len__(self):return self.length
    def valid(self,i):return not len(self.validity) or bool(self.validity[i//8] & (1<<(i%8)))
    def value(self,i):
        if not 0<=i<self.length:raise IndexError(i)
        if not self.valid(i):return None
        k=self.field.kind
        if self.field.dictionary is not None:
            key=struct.unpack_from('<i',self.buffers[0],i*4)[0]
            if self.dictionary is None or key<0 or key>=len(self.dictionary):raise FormatError('dictionary index')
            return self.dictionary.value(key)
        if k in ('i32','i64'):return struct.unpack_from('<i' if k=='i32' else '<q',self.buffers[0],i*(4 if k=='i32' else 8))[0]
        if k=='bool':return bool(self.buffers[0][i//8] & (1<<(i%8)))
        if k in ('utf8','binary','list'):
            a,b=struct.unpack_from('<ii',self.buffers[0],i*4)
            if k=='list':return [self.children[0].value(j) for j in range(a,b)]
            raw=bytes(self.buffers[1][a:b]);return raw.decode('utf8') if k=='utf8' else raw
        return {c.field.name:c.value(i) for c in self.children}
    def to_pylist(self):return [self.value(i) for i in range(self.length)]

@dataclass(frozen=True)
class Concat:
    parts:tuple
    def __len__(self):return sum(len(a) for a in self.parts)
    def value(self,i):
        for a in self.parts:
            if i<len(a):return a.value(i)
            i-=len(a)
        raise IndexError(i)
