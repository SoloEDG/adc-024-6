"""Bounds-checked FlatBuffers read primitives; no generated reader dependency."""
import struct
class FormatError(ValueError):pass
class Table:
    def __init__(self,b,pos=None):
        self.b=b
        self.pos=self.u(0,'I') if pos is None else pos
        self.v=self.pos-self.u(self.pos,'i')
        self.size=self.u(self.v,'H')
        if self.size<4 or self.v<0:raise FormatError('vtable')
        self.need(self.v,self.size)
        self.need(self.pos,self.u(self.v+2,'H'))
    def need(self,p,n):
        if p<0 or n<0 or p+n>len(self.b):raise FormatError('metadata bounds')
    def u(self,p,fmt):
        n=struct.calcsize('<'+fmt);self.need(p,n);return struct.unpack_from('<'+fmt,self.b,p)[0]
    def field(self,i):
        off=self.u(self.v+4+2*i,'H') if 4+2*i<self.size else 0
        return self.pos+off if off else None
    def scalar(self,i,fmt,default=0):
        p=self.field(i);return default if p is None else self.u(p,fmt)
    def target(self,i):
        p=self.field(i)
        if p is None:return None
        return p+self.u(p,'I')
    def table(self,i):
        p=self.target(i);return None if p is None else Table(self.b,p)
    def vector(self,i,width):
        p=self.target(i)
        if p is None:return ()
        n=self.u(p,'I');self.need(p+4,n*width);return tuple(p+4+j*width for j in range(n))
    def tables(self,i):return tuple(Table(self.b,p+self.u(p,'I')) for p in self.vector(i,4))
    def string(self,i):
        p=self.target(i)
        if p is None:return ''
        n=self.u(p,'I');self.need(p+4,n+1)
        if self.b[p+4+n]!=0:raise FormatError('string terminator')
        try:return bytes(self.b[p+4:p+4+n]).decode('utf8')
        except UnicodeError as e:raise FormatError('metadata utf8') from e
